"""Phase 13 live integration tests: Alembic 0006, Postgres, MinIO, DuckLake, Temporal Stage 6."""

from __future__ import annotations

import io
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from sqlalchemy import delete, select
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_6_publication import (
    DuckLakePublicationAdapter,
    Stage6PublicationService,
)
from packages.core.config import reload_settings
from packages.database.models import (
    AuditEvent,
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
from packages.database.session import reset_engine, session_scope
from packages.integrations.ducklake import DuckLakeClient
from packages.integrations.s3 import build_object_store
from packages.integrations.temporal import connect_temporal_client
from packages.workflows import (
    Stage6PublicationWorkflow,
    StageExecutionInput,
    StageName,
    stage_task_queue,
)
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_temporal_stage6_publication_minio_ducklake_and_reconcile(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    client = await connect_temporal_client(settings)
    object_store = build_object_store(settings)
    object_store.ensure_bucket()

    tag = uuid.uuid4().hex[:8]
    run_id = f"p13-live-{tag}"
    pub_version = f"v-live-{tag}"
    idem_key = f"idem-live-{tag}"
    obs_ids = []
    org_uuids = []
    manifest_id = None

    lake_catalog = tmp_path / "p13_ducklake.duckdb"
    lake_data = tmp_path / "p13_ducklake_data"

    try:
        with session_scope(settings) as session:
            sync_builtin_stage1_sources(session, approved_policy=True)
            gm_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
            )
            assert gm_src is not None

            obs_ok = RawObservation(
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=f"us-pub-{tag}",
                country_code="US",
                state_code="CA",
                payload_sha256=f"sha-pub-ok-{tag}",
                payload_json={"business_name": f"Pacific Bay Cloud {tag} LLC"},
            )
            obs_blocked = RawObservation(
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=f"mx-quar-{tag}",
                country_code="MX",
                state_code="CMX",
                payload_sha256=f"sha-pub-quar-{tag}",
                payload_json={"business_name": f"Quarantined Corp {tag}"},
            )
            session.add_all([obs_ok, obs_blocked])
            session.flush()
            obs_ids = [obs_ok.id, obs_blocked.id]

            org_ok = CanonicalOrganization(
                canonical_org_id=f"org-pub-{tag}",
                canonical_name=f"Pacific Bay Cloud {tag} LLC",
                normalized_name=f"pacific bay cloud {tag}",
                primary_domain=f"pacificbay-{tag}.example",
                normalized_phone="+14158904120",
                country_code="US",
                state_code="CA",
                city="San Francisco",
                postal_code="94104",
                primary_industry="Enterprise Software & SaaS",
                taxonomy_code="541511",
                status="active",
                source_count=1,
                confidence_score=0.95,
            )
            org_quar = CanonicalOrganization(
                canonical_org_id=f"org-quar-{tag}",
                canonical_name=f"Quarantined Corp {tag}",
                normalized_name=f"quarantined corp {tag}",
                country_code="MX",
                state_code="CMX",
                status="active",
                source_count=1,
                confidence_score=0.40,
            )
            session.add_all([org_ok, org_quar])
            session.flush()
            org_uuids = [org_ok.id, org_quar.id]

            session.add_all(
                [
                    OrganizationSourceLink(
                        canonical_org_uuid=org_ok.id,
                        observation_id=obs_ok.id,
                        source_id=gm_src.id,
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        external_record_id=obs_ok.external_record_id,
                    ),
                    OrganizationSourceLink(
                        canonical_org_uuid=org_quar.id,
                        observation_id=obs_blocked.id,
                        source_id=gm_src.id,
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        external_record_id=obs_blocked.external_record_id,
                    ),
                    BusinessContact(
                        canonical_org_uuid=org_ok.id,
                        source_observation_id=obs_ok.id,
                        contact_key=uuid.uuid4().hex,
                        contact_type="email",
                        raw_value=f"info@pacificbay-{tag}.example",
                        normalized_value=f"info@pacificbay-{tag}.example",
                        value_sha256=uuid.uuid4().hex,
                        email_domain=f"pacificbay-{tag}.example",
                        domain_matches_org=True,
                        syntax_valid=True,
                        mx_valid=True,
                        validation_status="verified",
                        validation_method="email_validator+dns_mx",
                        confidence_score=0.95,
                    ),
                    ValidationResult(
                        canonical_org_uuid=org_ok.id,
                        run_id=run_id,
                        validation_version="5.0.0",
                        decision="approved",
                        approved_for_publication=True,
                        quality_score=0.95,
                        field_score=1.0,
                        provenance_score=0.9,
                        freshness_score=1.0,
                        contact_score=0.9,
                        duplicate_check_passed=True,
                        freshness_passed=True,
                        provenance_passed=True,
                        validated_at=datetime.now(timezone.utc),
                    ),
                    ValidationResult(
                        canonical_org_uuid=org_quar.id,
                        run_id=run_id,
                        validation_version="5.0.0",
                        decision="quarantined",
                        approved_for_publication=False,
                        quality_score=0.45,
                        field_score=0.45,
                        provenance_score=0.8,
                        freshness_score=1.0,
                        contact_score=0.0,
                        duplicate_check_passed=True,
                        freshness_passed=True,
                        provenance_passed=True,
                        failed_rules_json=["RULE_QUALITY_BELOW_THRESHOLD"],
                        validated_at=datetime.now(timezone.utc),
                    ),
                ]
            )

        prefix = f"dex-p13-{tag}"
        workers = build_workers_for_roles(
            client,
            roles=["stage_6"],
            task_queue_prefix=prefix,
            settings=settings,
        )
        workflow_id = f"stage6-live-{tag}"
        async with run_workers_in_background(workers):
            result = await client.execute_workflow(
                Stage6PublicationWorkflow.run,
                StageExecutionInput(
                    run_id=run_id,
                    stage=StageName.STAGE_6_PUBLICATION.value,
                    dry_run=False,
                    metadata={
                        "canonical_org_uuids": [str(u) for u in org_uuids],
                        "idempotency_key": idem_key,
                        "publication_version": pub_version,
                        "ducklake_catalog_override": str(lake_catalog),
                        "ducklake_data_override": str(lake_data),
                    },
                ),
                id=workflow_id,
                task_queue=stage_task_queue(StageName.STAGE_6_PUBLICATION.value, prefix),
            )
            assert result.status == "completed"
            assert result.records_processed == 1
            assert result.metadata["idempotent_replay"] is False
            assert result.metadata["reconciled"] is True
            manifest_id = uuid.UUID(str(result.metadata["manifest_id"]))

            history = await client.get_workflow_handle(workflow_id).fetch_history()
            await Replayer(workflows=[Stage6PublicationWorkflow]).replay_workflow(history)

            # Second Temporal run with identical idempotency_key replays without duplicating rows
            replay_res = await client.execute_workflow(
                Stage6PublicationWorkflow.run,
                StageExecutionInput(
                    run_id=f"{run_id}-replay",
                    stage=StageName.STAGE_6_PUBLICATION.value,
                    dry_run=False,
                    metadata={
                        "canonical_org_uuids": [str(u) for u in org_uuids],
                        "idempotency_key": idem_key,
                        "publication_version": pub_version,
                        "ducklake_catalog_override": str(lake_catalog),
                        "ducklake_data_override": str(lake_data),
                    },
                ),
                id=f"{workflow_id}-replay",
                task_queue=stage_task_queue(StageName.STAGE_6_PUBLICATION.value, prefix),
            )
            assert replay_res.metadata["idempotent_replay"] is True
            assert replay_res.metadata["manifest_id"] == str(manifest_id)

        # Verify MinIO Parquet artifact, Postgres MasterCompanyRecord, DuckLake parity & reconcile
        orgs_key = f"published/master/{pub_version}/organizations.parquet"
        assert object_store.object_exists(orgs_key)
        table = pq.read_table(io.BytesIO(object_store.get_bytes(orgs_key)))
        assert table.column("canonical_org_id").to_pylist() == [f"org-pub-{tag}"]

        lake_client = DuckLakeClient(catalog_path=lake_catalog, data_path=lake_data, settings=settings)
        service = Stage6PublicationService(
            object_store=object_store,
            ducklake_adapter=DuckLakePublicationAdapter(lake_client),
        )
        with session_scope(settings) as session:
            master_rows = list(
                session.scalars(
                    select(MasterCompanyRecord).where(
                        MasterCompanyRecord.canonical_org_uuid.in_(org_uuids)
                    )
                ).all()
            )
            assert [m.canonical_org_id for m in master_rows] == [f"org-pub-{tag}"]
            report = service.reconcile_version(
                session,
                publication_version=pub_version,
                run_id=f"{run_id}-rec",
            )
            assert report.consistent is True
            assert report.ducklake_matched_count == 1
    finally:
        for obj_key in object_store.list_prefix(f"published/master/{pub_version}/"):
            object_store.delete_object(obj_key)
        with session_scope(settings) as session:
            if org_uuids:
                session.execute(
                    delete(MasterCompanyRecord).where(
                        MasterCompanyRecord.canonical_org_uuid.in_(org_uuids)
                    )
                )
                session.execute(
                    delete(ValidationResult).where(
                        ValidationResult.canonical_org_uuid.in_(org_uuids)
                    )
                )
                session.execute(
                    delete(BusinessContact).where(
                        BusinessContact.canonical_org_uuid.in_(org_uuids)
                    )
                )
                session.execute(
                    delete(OrganizationSourceLink).where(
                        OrganizationSourceLink.canonical_org_uuid.in_(org_uuids)
                    )
                )
                session.execute(
                    delete(CanonicalOrganization).where(CanonicalOrganization.id.in_(org_uuids))
                )
            if manifest_id is not None:
                session.execute(
                    delete(PublicationOperationLedger).where(
                        PublicationOperationLedger.manifest_id == manifest_id
                    )
                )
                session.execute(
                    delete(PublicationOutboxEvent).where(
                        PublicationOutboxEvent.manifest_id == manifest_id
                    )
                )
                session.execute(
                    delete(PublicationManifest).where(PublicationManifest.id == manifest_id)
                )
            if obs_ids:
                session.execute(delete(RawObservation).where(RawObservation.id.in_(obs_ids)))
            session.execute(
                delete(AuditEvent).where(
                    AuditEvent.correlation_id.in_([run_id, f"{run_id}-replay", f"{run_id}-rec"])
                )
            )
