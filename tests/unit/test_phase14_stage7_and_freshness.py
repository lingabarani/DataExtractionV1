"""Phase 14 Stage 7 & Freshness unit tests: projections, caching, tenant isolation, chat, freshness."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator

import duckdb
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from apps.api.app.dependencies import get_db_session
from apps.api.app.main import create_app
from packages.agents.stage_4_contacts import PrivacyPolicyEngine
from packages.agents.stage_6_publication import DuckLakeCommitResult
from packages.agents.stage_7_serving import (
    AIChatAndLiveQueryService,
    CompanySearchParams,
    ContactSearchParams,
    InMemorySearchCache,
    LeadAndExportService,
    PostgresSearchService,
    Stage7ProjectionService,
)
from packages.core.config import PlatformSettings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    BusinessContact,
    CanonicalOrganization,
    ChangeDetectionEvent,
    ContactSearchProjection,
    MasterCompanyRecord,
    OrganizationSourceLink,
    PublicationManifest,
    RawObservation,
    SourceDefinition,
    SourcePolicy,
    ValidationResult,
)
from packages.database.repositories import SuppressionRepository
from packages.integrations.s3 import LocalFilesystemObjectStore
from packages.services.freshness import ContinuousFreshnessService
from packages.services.publication import MasterSnapshotBundle


@pytest.fixture()
def sqlite_engine_and_session():
    schema_map = {schema_name: None for schema_name in ALL_DOMAINS}
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
    ).execution_options(schema_translate_map=schema_map)
    # Keep a single connection for :memory: across FastAPI TestClient calls
    connection = engine.connect()
    Base.metadata.create_all(connection)
    factory = sessionmaker(bind=connection, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield factory, session
    finally:
        session.close()
        connection.close()
        engine.dispose()


@pytest.fixture()
def sqlite_session(sqlite_engine_and_session) -> Iterator[Session]:
    _, session = sqlite_engine_and_session
    yield session


def _seed_master_entity(
    session: Session,
    *,
    tag: str,
    name: str,
    domain: str,
    country_code: str = "US",
    state_code: str = "TX",
    city: str = "Austin",
    industry: str = "Enterprise Software & SaaS",
    taxonomy_code: str = "541511",
    quality_score: float = 0.94,
    contact_email: str | None = None,
) -> tuple[CanonicalOrganization, MasterCompanyRecord, BusinessContact | None]:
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
        session.add(
            SourcePolicy(
                source_id=src.id,
                policy_version=f"v1-{tag}",
                approved=True,
                allowed_countries=["US", "MX"],
                retention_days=365,
                allow_live_collection=False,
            )
        )
        session.flush()

    obs = RawObservation(
        source_id=src.id,
        source_key=src.source_key,
        source_channel=src.channel,
        run_id=f"run-{tag}",
        external_record_id=f"ext-{tag}",
        country_code=country_code,
        state_code=state_code,
        payload_sha256=f"sha-{tag}",
        payload_json={"business_name": name},
        collected_at=datetime.now(timezone.utc) - timedelta(days=2),
    )
    session.add(obs)
    session.flush()

    org = CanonicalOrganization(
        canonical_org_id=f"canon-{tag}",
        canonical_name=name,
        normalized_name=name.lower(),
        primary_domain=domain,
        normalized_phone="+15125550199",
        country_code=country_code,
        state_code=state_code,
        city=city,
        postal_code="78701" if country_code == "US" else "06600",
        primary_industry=industry,
        taxonomy_code=taxonomy_code,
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

    contact: BusinessContact | None = None
    if contact_email:
        contact = BusinessContact(
            canonical_org_uuid=org.id,
            source_observation_id=obs.id,
            contact_key=uuid.uuid4().hex,
            contact_type="email",
            raw_value=contact_email,
            normalized_value=contact_email,
            value_sha256=SuppressionRepository.hash_identifier(contact_email),
            email_domain=domain,
            domain_matches_org=True,
            normalized_role="Sales Desk",
            department="sales",
            seniority_level="corporate_desk",
            is_role_based_contact=True,
            syntax_valid=True,
            mx_valid=True,
            validation_status="verified",
            validation_method="email_validator+dns_mx",
            confidence_score=0.95,
        )
        session.add(contact)

    session.add(
        ValidationResult(
            canonical_org_uuid=org.id,
            run_id=f"val-{tag}",
            validation_version="5.0.0",
            decision="approved",
            approved_for_publication=True,
            quality_score=quality_score,
            field_score=0.95,
            provenance_score=0.95,
            freshness_score=1.0,
            contact_score=0.90,
            duplicate_check_passed=True,
            freshness_passed=True,
            provenance_passed=True,
        )
    )

    manifest = session.scalar(
        select(PublicationManifest).where(
            PublicationManifest.publication_version == f"v-init-{tag}"
        )
    )
    if manifest is None:
        manifest = PublicationManifest(
            publication_version=f"v-init-{tag}",
            idempotency_key=f"idem-init-{tag}",
            run_id=f"pub-{tag}",
            status="completed",
            approved_org_count=1,
            published_org_count=1,
            published_contact_count=1 if contact_email else 0,
            snapshot_sha256=uuid.uuid4().hex,
        )
        session.add(manifest)
        session.flush()

    master = MasterCompanyRecord(
        canonical_org_uuid=org.id,
        canonical_org_id=org.canonical_org_id,
        latest_manifest_id=manifest.id,
        latest_publication_version=manifest.publication_version,
        canonical_name=org.canonical_name,
        primary_domain=org.primary_domain,
        normalized_phone=org.normalized_phone,
        country_code=org.country_code,
        state_code=org.state_code,
        city=org.city,
        postal_code=org.postal_code,
        primary_industry=org.primary_industry,
        taxonomy_code=org.taxonomy_code,
        quality_score=quality_score,
        validation_version="5.0.0",
        record_sha256=uuid.uuid4().hex,
        approved_contacts_count=1 if contact_email else 0,
        publication_status="active",
        profile_json={"source_keys": ["google_maps_places"]},
    )
    session.add(master)
    session.commit()
    return org, master, contact


async def test_stage7_projection_search_cache_suppression_purge_and_ai_chat(
    sqlite_session: Session,
) -> None:
    org_us, _, _ = _seed_master_entity(
        sqlite_session,
        tag="us1",
        name="Pacific Bay Cloud Corp",
        domain="pacificbay.example",
        country_code="US",
        state_code="TX",
        city="Austin",
        contact_email="sales@pacificbay.example",
    )
    _seed_master_entity(
        sqlite_session,
        tag="mx1",
        name="Grupo Industrial Reforma SA de CV",
        domain="reforma-ind.mx",
        country_code="MX",
        state_code="CMX",
        city="Ciudad de Mexico",
        industry="Industrial Manufacturing",
        taxonomy_code="332710",
        contact_email="ventas@reforma-ind.mx",
    )

    cache = InMemorySearchCache()
    proj_svc = Stage7ProjectionService(cache=cache)
    proj_summary = proj_svc.project_from_master(sqlite_session, run_id="s7-unit-1")
    sqlite_session.commit()
    assert proj_summary.companies_projected == 2
    assert proj_summary.contacts_projected == 2

    search = PostgresSearchService(cache=cache)
    res1 = search.search_companies(
        sqlite_session,
        CompanySearchParams(query="Pacifik Bay", fuzzy=True, country_code="US"),
        tenant_id="tenant_alpha",
    )
    assert res1["total"] == 1
    assert res1["cache_hit"] is False
    assert res1["items"][0]["canonical_org_id"] == org_us.canonical_org_id

    # Repeat search hits cache cleanly
    res2 = search.search_companies(
        sqlite_session,
        CompanySearchParams(query="Pacifik Bay", fuzzy=True, country_code="US"),
        tenant_id="tenant_alpha",
    )
    assert res2["cache_hit"] is True

    # Verify verified contacts search returns contact before suppression, purges after opt-out
    ct_before = search.search_contacts(
        sqlite_session,
        ContactSearchParams(department="sales"),
        tenant_id="tenant_alpha",
    )
    assert ct_before["total"] == 2

    PrivacyPolicyEngine().register_and_apply_suppression(
        sqlite_session,
        identifier="sales@pacificbay.example",
        identifier_type="email",
        reason="opt_out",
    )
    purge_summary = proj_svc.project_from_master(sqlite_session, run_id="s7-unit-purge")
    sqlite_session.commit()
    assert purge_summary.suppressed_contacts_purged == 1
    assert purge_summary.cache_version > proj_summary.cache_version

    # Cache invalidated by bump -> fresh query returns cache_hit=False and excludes purged contact
    ct_after = search.search_contacts(
        sqlite_session,
        ContactSearchParams(canonical_org_id=org_us.canonical_org_id),
        tenant_id="tenant_alpha",
    )
    assert ct_after["total"] == 0
    assert (
        sqlite_session.scalar(
            select(ContactSearchProjection).where(
                ContactSearchProjection.canonical_org_id == org_us.canonical_org_id
            )
        )
        is None
    )

    # Grounded AI Chat & Live Query never invents ungrounded companies
    assistant = AIChatAndLiveQueryService(search_service=search, ollama_client=None)
    chat_res = await assistant.chat(
        sqlite_session,
        question="Find Pacific Bay companies in Texas",
        tenant_id="tenant_alpha",
    )
    assert org_us.canonical_org_id in chat_res["cited_canonical_org_ids"]
    assert "Pacific Bay Cloud Corp" in chat_res["answer"]

    empty_res = await assistant.chat(
        sqlite_session,
        question="Find quantum teleportation companies in Antarctica",
        tenant_id="tenant_alpha",
    )
    assert empty_res["cited_canonical_org_ids"] == []
    assert empty_res["total_matches"] == 0


def test_tenant_isolation_across_leads_exports_and_api(
    sqlite_engine_and_session,
    tmp_path: Path,
) -> None:
    factory, session = sqlite_engine_and_session
    org, _, _ = _seed_master_entity(
        session,
        tag="iso1",
        name="Tenant Shared Master Corp",
        domain="sharedmaster.example",
        contact_email="info@sharedmaster.example",
    )
    proj_svc = Stage7ProjectionService()
    proj_svc.project_from_master(session, run_id="s7-iso-1")
    # Also create a tenant_a-private projection invisible to tenant_b
    org_priv, _, _ = _seed_master_entity(
        session,
        tag="privA",
        name="Alpha Secret Subsidiary LLC",
        domain="alphasecret.example",
    )
    proj_svc.project_from_master(
        session,
        run_id="s7-iso-priv",
        canonical_org_uuids=[org_priv.id],
        tenant_id="tenant_a",
    )
    session.commit()

    settings = PlatformSettings(
        environment="test",
        auth_secret_key="unit-test-secret-with-safe-length-123456",
        ollama_enabled=False,
    )
    app = create_app(settings)

    def _override_db():
        s = factory()
        try:
            yield s
        finally:
            s.close()

    app.dependency_overrides[get_db_session] = _override_db
    client = TestClient(app)

    # Tenant A sees private projection; Tenant B does NOT
    resp_a = client.get(
        "/api/v1/companies/search",
        params={"q": "Alpha Secret"},
        headers={"X-Tenant-ID": "tenant_a"},
    )
    assert resp_a.status_code == 200
    assert resp_a.json()["total"] == 1

    resp_b = client.get(
        "/api/v1/companies/search",
        params={"q": "Alpha Secret"},
        headers={"X-Tenant-ID": "tenant_b"},
    )
    assert resp_b.status_code == 200
    assert resp_b.json()["total"] == 0

    assert (
        client.get(
            f"/api/v1/companies/{org_priv.canonical_org_id}",
            headers={"X-Tenant-ID": "tenant_b"},
        ).status_code
        == 404
    )

    # Tenant A lead list & export isolation
    list_res = client.post(
        "/api/v1/leads/lists",
        json={"name": "Alpha Q4 Targets"},
        headers={"X-Tenant-ID": "tenant_a"},
    )
    assert list_res.status_code == 200
    list_id = list_res.json()["id"]

    add_res = client.post(
        f"/api/v1/leads/lists/{list_id}/items",
        json={"canonical_org_id": org.canonical_org_id, "lead_status": "qualified"},
        headers={"X-Tenant-ID": "tenant_a"},
    )
    assert add_res.status_code == 200

    assert (
        client.get(
            f"/api/v1/leads/lists/{list_id}",
            headers={"X-Tenant-ID": "tenant_b"},
        ).status_code
        == 404
    )

    exp_res = LeadAndExportService(exports_root=tmp_path).create_export(
        session,
        tenant_id="tenant_a",
        export_format="csv",
        search_params=CompanySearchParams(query="Tenant Shared"),
    )
    session.commit()
    assert exp_res.file_path.exists()
    assert "Tenant Shared Master Corp" in exp_res.file_path.read_text(encoding="utf-8")
    assert (
        client.get(
            f"/api/v1/exports/{exp_res.job.id}/download",
            headers={"X-Tenant-ID": "tenant_b"},
        ).status_code
        == 404
    )


class _SandboxLakeAdapter:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._snap = 0

    def publish_bundle(self, bundle: MasterSnapshotBundle, *, publication_version: str) -> DuckLakeCommitResult:
        self._snap += 1
        con = duckdb.connect(str(self.db_path))
        try:
            con.execute(
                "CREATE TABLE IF NOT EXISTS master_organizations (canonical_org_id VARCHAR, publication_version VARCHAR, record_sha256 VARCHAR)"
            )
            for o in bundle.organizations:
                con.execute(
                    "DELETE FROM master_organizations WHERE canonical_org_id = ?",
                    [o.canonical_org_id],
                )
                con.execute(
                    "INSERT INTO master_organizations VALUES (?, ?, ?)",
                    [o.canonical_org_id, publication_version, o.record_sha256],
                )
        finally:
            con.close()
        return DuckLakeCommitResult(
            snapshot_id=self._snap,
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


def test_continuous_freshness_change_detection_and_controlled_republication(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    org, master, _ = _seed_master_entity(
        sqlite_session,
        tag="fresh1",
        name="Delta Logistics LLC",
        domain="deltalogistics-old.example",
        contact_email="dispatch@deltalogistics-old.example",
    )
    # Initial Stage 7 projection
    proj = Stage7ProjectionService()
    proj.project_from_master(sqlite_session, run_id="s7-fresh-init")
    sqlite_session.commit()

    # Simulate upstream field change detected later (rebrand / new corporate domain)
    org.primary_domain = "deltalogistics-new.example"
    org.canonical_name = "Delta Robotics & Logistics LLC"
    sqlite_session.commit()

    freshness = ContinuousFreshnessService(
        object_store=LocalFilesystemObjectStore(tmp_path / "obj", bucket_name="dex-fresh"),
        ducklake_adapter=_SandboxLakeAdapter(tmp_path / "fresh_lake.duckdb"),
        projection_service=proj,
    )
    summary = freshness.scan_and_reconcile_changes(
        sqlite_session,
        run_id="fresh-unit-1",
        trigger_controlled_republication=True,
    )
    sqlite_session.commit()

    assert summary.monitors_evaluated == 1
    assert summary.changes_detected_count == 1
    assert summary.revalidated_approved_count == 1
    assert summary.republished_version is not None

    changes = list(sqlite_session.scalars(select(ChangeDetectionEvent)).all())
    assert len(changes) == 1
    assert changes[0].republished_version == summary.republished_version
    assert any(d["field"] == "primary_domain" for d in changes[0].changed_fields_json)

    # Master and Search Projection both updated cleanly with new domain & name
    updated_master = sqlite_session.scalar(
        select(MasterCompanyRecord).where(MasterCompanyRecord.canonical_org_uuid == org.id)
    )
    assert updated_master is not None
    assert updated_master.primary_domain == "deltalogistics-new.example"
    assert updated_master.latest_publication_version == summary.republished_version

    search_res = PostgresSearchService().search_companies(
        sqlite_session,
        CompanySearchParams(query="Delta Robotics"),
        tenant_id="default",
    )
    assert search_res["total"] == 1
    assert search_res["items"][0]["primary_domain"] == "deltalogistics-new.example"
