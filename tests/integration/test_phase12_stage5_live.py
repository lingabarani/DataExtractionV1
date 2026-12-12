"""Phase 12 live integration tests: Alembic 0005, Postgres, Temporal Stage 5, Quarantine."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import delete, select
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.core.config import reload_settings
from packages.database.models import (
    AuditEvent,
    BusinessContact,
    CanonicalOrganization,
    OrganizationSourceLink,
    QuarantineRecord,
    RawObservation,
    SourceDefinition,
    ValidationResult,
)
from packages.database.session import reset_engine, session_scope
from packages.integrations.temporal import connect_temporal_client
from packages.workflows import (
    Stage5ValidationWorkflow,
    StageExecutionInput,
    StageName,
    stage_task_queue,
)
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_temporal_stage5_validation_quarantine_and_revalidation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    client = await connect_temporal_client(settings)

    tag = uuid.uuid4().hex[:8]
    run_id = f"p12-live-{tag}"
    now = datetime.now(timezone.utc)
    obs_ids = []
    org_uuids = []

    try:
        with session_scope(settings) as session:
            sync_builtin_stage1_sources(session, approved_policy=True)
            gm_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
            )
            assert gm_src is not None

            # 1. Valid US organization ready for Stage 5 approval
            obs_ok = RawObservation(
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=f"us-ok-{tag}",
                country_code="US",
                state_code="TX",
                payload_sha256=f"sha-ok-{tag}",
                payload_json={"business_name": f"Lone Star Precision {tag} LLC"},
                collected_at=now - timedelta(days=3),
            )
            # 2. Stale Mexico organization initially exceeding freshness SLA -> quarantined
            obs_stale = RawObservation(
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=f"mx-stale-{tag}",
                country_code="MX",
                state_code="CMX",
                payload_sha256=f"sha-stale-{tag}",
                payload_json={"business_name": f"Industrias Reforma {tag} S.A. de C.V."},
                collected_at=now - timedelta(days=240),
            )
            session.add_all([obs_ok, obs_stale])
            session.flush()
            obs_ids = [obs_ok.id, obs_stale.id]

            org_ok = CanonicalOrganization(
                canonical_org_id=f"org-ok-{tag}",
                canonical_name=f"Lone Star Precision {tag} LLC",
                normalized_name=f"lone star precision {tag}",
                primary_domain=f"lonestar-{tag}.example",
                normalized_phone="+15125550141",
                country_code="US",
                state_code="TX",
                city="Austin",
                postal_code="78701",
                taxonomy_code="332710",
                status="active",
                source_count=1,
                confidence_score=0.95,
            )
            org_stale = CanonicalOrganization(
                canonical_org_id=f"org-stale-{tag}",
                canonical_name=f"Industrias Reforma {tag} S.A. de C.V.",
                normalized_name=f"industrias reforma {tag}",
                primary_domain=f"reforma-{tag}.example",
                normalized_phone="+525541628800",
                country_code="MX",
                state_code="CMX",
                city="Ciudad de Mexico",
                postal_code="06600",
                taxonomy_code="332710",
                status="active",
                source_count=1,
                confidence_score=0.90,
            )
            session.add_all([org_ok, org_stale])
            session.flush()
            org_uuids = [org_ok.id, org_stale.id]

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
                        canonical_org_uuid=org_stale.id,
                        observation_id=obs_stale.id,
                        source_id=gm_src.id,
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        external_record_id=obs_stale.external_record_id,
                    ),
                    BusinessContact(
                        canonical_org_uuid=org_ok.id,
                        source_observation_id=obs_ok.id,
                        contact_key=uuid.uuid4().hex,
                        contact_type="email",
                        raw_value=f"sales@lonestar-{tag}.example",
                        normalized_value=f"sales@lonestar-{tag}.example",
                        value_sha256=uuid.uuid4().hex,
                        email_domain=f"lonestar-{tag}.example",
                        domain_matches_org=True,
                        syntax_valid=True,
                        mx_valid=True,
                        validation_status="verified",
                        validation_method="email_validator+dns_mx",
                        confidence_score=0.94,
                    ),
                ]
            )

        prefix = f"dex-p12-{tag}"
        workers = build_workers_for_roles(
            client,
            roles=["stage_5"],
            task_queue_prefix=prefix,
            settings=settings,
        )
        workflow_id = f"stage5-live-{tag}"
        async with run_workers_in_background(workers):
            result = await client.execute_workflow(
                Stage5ValidationWorkflow.run,
                StageExecutionInput(
                    run_id=run_id,
                    stage=StageName.STAGE_5_VALIDATION.value,
                    dry_run=False,
                    metadata={
                        "canonical_org_uuids": [str(uid) for uid in org_uuids],
                        "staging_root_override": str(tmp_path / "staging"),
                        "quarantine_root_override": str(tmp_path / "quarantine"),
                    },
                ),
                id=workflow_id,
                task_queue=stage_task_queue(StageName.STAGE_5_VALIDATION.value, prefix),
            )
            assert result.status == "completed"
            assert result.metadata["approved_count"] == 1
            assert result.metadata["quarantined_count"] == 1

            history = await client.get_workflow_handle(workflow_id).fetch_history()
            await Replayer(workflows=[Stage5ValidationWorkflow]).replay_workflow(history)

            # Remediate the stale observation date in PostgreSQL, then run revalidation workflow
            with session_scope(settings) as session:
                stale_obs_row = session.scalar(
                    select(RawObservation).where(RawObservation.id == obs_ids[1])
                )
                assert stale_obs_row is not None
                stale_obs_row.collected_at = now - timedelta(days=1)

            reval_res = await client.execute_workflow(
                Stage5ValidationWorkflow.run,
                StageExecutionInput(
                    run_id=f"{run_id}-reval",
                    stage=StageName.STAGE_5_VALIDATION.value,
                    dry_run=False,
                    metadata={
                        "revalidate_only": True,
                        "canonical_org_uuids": [str(org_uuids[1])],
                        "staging_root_override": str(tmp_path / "staging"),
                        "quarantine_root_override": str(tmp_path / "quarantine"),
                    },
                ),
                id=f"{workflow_id}-reval",
                task_queue=stage_task_queue(StageName.STAGE_5_VALIDATION.value, prefix),
            )
            assert reval_res.status == "completed"
            assert reval_res.metadata["approved_count"] == 1
            assert reval_res.metadata["quarantined_count"] == 0

        with session_scope(settings) as session:
            val_rows = list(
                session.scalars(
                    select(ValidationResult).where(ValidationResult.canonical_org_uuid.in_(org_uuids))
                ).all()
            )
            assert len(val_rows) == 2
            assert all(v.approved_for_publication is True for v in val_rows)

            q_row = session.scalar(
                select(QuarantineRecord).where(
                    QuarantineRecord.canonical_org_uuid == org_uuids[1]
                )
            )
            assert q_row is not None
            assert q_row.status == "revalidated_approved"
            assert q_row.revalidation_attempts == 1
    finally:
        with session_scope(settings) as session:
            if org_uuids:
                session.execute(
                    delete(QuarantineRecord).where(
                        QuarantineRecord.canonical_org_uuid.in_(org_uuids)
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
            if obs_ids:
                session.execute(delete(RawObservation).where(RawObservation.id.in_(obs_ids)))
            session.execute(
                delete(AuditEvent).where(
                    AuditEvent.correlation_id.in_([run_id, f"{run_id}-reval"])
                )
            )
