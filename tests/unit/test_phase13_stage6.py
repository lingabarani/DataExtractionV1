"""Phase 13 Stage 6 unit tests: gating, idempotency, partial-failure recovery & reconciliation."""

from __future__ import annotations

import io
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

import duckdb
import pyarrow.parquet as pq
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from packages.agents.stage_6_publication import (
    DuckLakeCommitResult,
    Stage6PublicationService,
)
from packages.core.exceptions import PublicationError
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    BusinessContact,
    CanonicalOrganization,
    MasterCompanyRecord,
    OrganizationSourceLink,
    PublicationManifest,
    PublicationOperationLedger,
    PublicationOutboxEvent,
    RawObservation,
    SourceDefinition,
    ValidationResult,
)
from packages.integrations.s3 import LocalFilesystemObjectStore
from packages.services.publication import MasterSnapshotBundle


@pytest.fixture()
def sqlite_session() -> Iterator[Session]:
    schema_map = {schema_name: None for schema_name in ALL_DOMAINS}
    engine = create_engine("sqlite:///:memory:").execution_options(
        schema_translate_map=schema_map
    )
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield session
        session.commit()
    finally:
        session.close()
        engine.dispose()


def _seed_validated_org(
    session: Session,
    *,
    tag: str,
    name: str,
    domain: str,
    approved: bool,
) -> CanonicalOrganization:
    src = session.scalar(
        select(SourceDefinition).where(SourceDefinition.source_key == "google_maps_places")
    )
    if src is None:
        src = SourceDefinition(
            source_key="google_maps_places",
            channel="google_maps",
            display_name="Google Maps Places",
            connector_class="tests.StubConnector",
            base_url="https://maps.example",
            enabled=True,
        )
        session.add(src)
        session.flush()

    obs = RawObservation(
        source_id=src.id,
        source_key=src.source_key,
        source_channel=src.channel,
        run_id=f"run-{tag}",
        external_record_id=f"ext-{tag}",
        country_code="US",
        state_code="TX",
        payload_sha256=f"sha-{tag}",
        payload_json={"business_name": name},
    )
    session.add(obs)
    session.flush()

    org = CanonicalOrganization(
        canonical_org_id=f"canon-{tag}",
        canonical_name=name,
        normalized_name=name.lower(),
        primary_domain=domain,
        normalized_phone="+15125550199",
        country_code="US",
        state_code="TX",
        city="Austin",
        postal_code="78701",
        primary_industry="Enterprise Software & SaaS",
        taxonomy_code="541511",
        status="active",
        source_count=1,
        confidence_score=0.95,
    )
    session.add(org)
    session.flush()

    session.add(
        OrganizationSourceLink(
            canonical_org_uuid=org.id,
            observation_id=obs.id,
            source_id=src.id,
            source_key=src.source_key,
            source_channel=src.channel,
            external_record_id=obs.external_record_id,
        )
    )
    session.add(
        BusinessContact(
            canonical_org_uuid=org.id,
            source_observation_id=obs.id,
            contact_key=uuid.uuid4().hex,
            contact_type="email",
            raw_value=f"sales@{domain}",
            normalized_value=f"sales@{domain}",
            value_sha256=uuid.uuid4().hex,
            email_domain=domain,
            domain_matches_org=True,
            syntax_valid=True,
            mx_valid=True,
            validation_status="verified",
            validation_method="email_validator+dns_mx",
            confidence_score=0.95,
        )
    )
    session.add(
        ValidationResult(
            canonical_org_uuid=org.id,
            run_id=f"val-{tag}",
            validation_version="5.0.0",
            decision="approved" if approved else "quarantined",
            approved_for_publication=approved,
            quality_score=0.94 if approved else 0.42,
            field_score=0.95,
            provenance_score=0.90,
            freshness_score=1.0,
            contact_score=0.90,
            duplicate_check_passed=True,
            freshness_passed=approved,
            provenance_passed=True,
            failed_rules_json=[] if approved else ["RULE_FRESHNESS_EXPIRED"],
            validated_at=datetime.now(timezone.utc),
        )
    )
    session.commit()
    return org


class _SandboxDuckDBLakeAdapter:
    """In-workspace DuckDB adapter implementing LakePublisherProtocol without extension downloads."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._snapshot = 0

    def publish_bundle(
        self,
        bundle: MasterSnapshotBundle,
        *,
        publication_version: str,
    ) -> DuckLakeCommitResult:
        self._snapshot += 1
        con = duckdb.connect(str(self.db_path))
        try:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS master_organizations (
                    canonical_org_id VARCHAR,
                    publication_version VARCHAR,
                    record_sha256 VARCHAR
                )
                """
            )
            org_ids = [o.canonical_org_id for o in bundle.organizations]
            if org_ids:
                placeholders = ", ".join(["?"] * len(org_ids))
                con.execute(
                    f"DELETE FROM master_organizations WHERE canonical_org_id IN ({placeholders})",
                    org_ids,
                )
                con.executemany(
                    "INSERT INTO master_organizations VALUES (?, ?, ?)",
                    [
                        (o.canonical_org_id, publication_version, o.record_sha256)
                        for o in bundle.organizations
                    ],
                )
        finally:
            con.close()
        return DuckLakeCommitResult(
            snapshot_id=self._snapshot,
            org_rows_written=len(bundle.organizations),
            contact_rows_written=len(bundle.contacts),
            catalog_path=str(self.db_path),
        )

    def fetch_published_org_hashes(self, canonical_org_ids: list[str]) -> dict[str, str]:
        if not canonical_org_ids or not self.db_path.exists():
            return {}
        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            placeholders = ", ".join(["?"] * len(canonical_org_ids))
            rows = con.execute(
                f"SELECT canonical_org_id, record_sha256 FROM master_organizations WHERE canonical_org_id IN ({placeholders})",
                canonical_org_ids,
            ).fetchall()
            return {str(r[0]): str(r[1]) for r in rows}
        finally:
            con.close()


def _build_stage6_service(tmp_path: Path) -> tuple[Stage6PublicationService, LocalFilesystemObjectStore]:
    store = LocalFilesystemObjectStore(tmp_path / "object_store", bucket_name="dex-unit")
    lake = _SandboxDuckDBLakeAdapter(tmp_path / "sandbox_lake.duckdb")
    return Stage6PublicationService(object_store=store, ducklake_adapter=lake), store


def test_stage6_publishes_only_approved_and_enforces_idempotency(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    approved_org = _seed_validated_org(
        sqlite_session,
        tag="app1",
        name="Pacific Bay Cloud Corp",
        domain="pacificbay.example",
        approved=True,
    )
    quarantined_org = _seed_validated_org(
        sqlite_session,
        tag="quar1",
        name="Blocked Quarantine Co",
        domain="blockedq.example",
        approved=False,
    )

    service, store = _build_stage6_service(tmp_path)
    summary1 = service.publish_trusted_master(
        sqlite_session,
        run_id="stage6-unit-1",
        canonical_org_uuids=[approved_org.id, quarantined_org.id],
    )
    assert summary1.approved_org_count == 1
    assert summary1.published_org_count == 1
    assert summary1.published_contact_count == 1
    assert summary1.idempotent_replay is False
    assert summary1.reconciled is True
    assert summary1.publication_version is not None

    master_rows = list(sqlite_session.scalars(select(MasterCompanyRecord)).all())
    assert [m.canonical_org_id for m in master_rows] == [approved_org.canonical_org_id]

    # Verify Parquet artifact decodes cleanly with exact canonical_org_id
    orgs_key = f"published/master/{summary1.publication_version}/organizations.parquet"
    table = pq.read_table(io.BytesIO(store.get_bytes(orgs_key)))
    assert table.column("canonical_org_id").to_pylist() == [approved_org.canonical_org_id]

    # Second identical execution replays idempotently without creating duplicate manifests/rows
    summary2 = service.publish_trusted_master(
        sqlite_session,
        run_id="stage6-unit-2",
        canonical_org_uuids=[approved_org.id, quarantined_org.id],
    )
    assert summary2.idempotent_replay is True
    assert summary2.manifest_id == summary1.manifest_id
    assert summary2.publication_version == summary1.publication_version
    assert len(list(sqlite_session.scalars(select(PublicationManifest)).all())) == 1


def test_stage6_partial_failure_recovery_and_drift_reconciliation(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    approved_org = _seed_validated_org(
        sqlite_session,
        tag="rec1",
        name="Lone Star Robotics Inc",
        domain="lonestar-robotics.example",
        approved=True,
    )
    service, store = _build_stage6_service(tmp_path)

    with pytest.raises(PublicationError, match="commit_ducklake"):
        service.publish_trusted_master(
            sqlite_session,
            run_id="stage6-fail-1",
            canonical_org_uuids=[approved_org.id],
            publication_version="v1-recovery-test",
            fail_on_step="commit_ducklake",
        )

    manifest = sqlite_session.scalar(
        select(PublicationManifest).where(
            PublicationManifest.publication_version == "v1-recovery-test"
        )
    )
    assert manifest is not None
    assert manifest.status == "partial_failed"

    # Prior completed steps survived failure without losing canonical org identity
    master_after_fail = sqlite_session.scalar(
        select(MasterCompanyRecord).where(
            MasterCompanyRecord.canonical_org_uuid == approved_org.id
        )
    )
    assert master_after_fail is not None
    assert master_after_fail.canonical_org_id == approved_org.canonical_org_id

    outbox_rows = list(
        sqlite_session.scalars(
            select(PublicationOutboxEvent).where(PublicationOutboxEvent.manifest_id == manifest.id)
        ).all()
    )
    assert any(ob.status == "failed" and ob.target_sink == "ducklake" for ob in outbox_rows)
    assert any(ob.status == "dispatched" and ob.event_type == "master_snapshot_parquet" for ob in outbox_rows)

    # Resume execution cleanly -> completes only remaining steps and reconciles
    resumed_summary = service.publish_trusted_master(
        sqlite_session,
        run_id="stage6-resume-2",
        canonical_org_uuids=[approved_org.id],
        publication_version="v1-recovery-test",
    )
    assert resumed_summary.resumed_from_partial is True
    assert resumed_summary.idempotent_replay is False
    assert resumed_summary.reconciled is True
    assert resumed_summary.published_org_count == 1
    assert len(list(sqlite_session.scalars(select(MasterCompanyRecord)).all())) == 1

    ledger_steps = {
        op.step_name: op.status
        for op in sqlite_session.scalars(
            select(PublicationOperationLedger).where(
                PublicationOperationLedger.manifest_id == manifest.id
            )
        ).all()
    }
    assert ledger_steps["commit_ducklake"] == "succeeded"
    assert ledger_steps["upload_manifest"] == "succeeded"
    assert ledger_steps["reconcile"] == "reconciled"

    # Simulate missing Parquet object in S3/MinIO -> reconciliation detects exact discrepancy
    store.delete_object("published/master/v1-recovery-test/organizations.parquet")
    drift_report = service.reconcile_version(
        sqlite_session,
        publication_version="v1-recovery-test",
        run_id="stage6-drift-check",
    )
    assert drift_report.consistent is False
    assert "missing_parquet_orgs_object" in drift_report.discrepancies
