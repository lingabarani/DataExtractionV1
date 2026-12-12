"""Phase 11 live integration tests: Alembic 0004, PostgreSQL, Temporal Stage 4, Suppression."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import delete, select
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_4_contacts import PrivacyPolicyEngine
from packages.core.config import reload_settings
from packages.database.models import (
    AuditEvent,
    BusinessContact,
    CanonicalOrganization,
    EnrichedCompanyObservation,
    FieldProvenance,
    OrganizationSourceLink,
    RawObservation,
    SourceDefinition,
    SuppressionEntry,
)
from packages.database.repositories import SuppressionRepository
from packages.database.session import reset_engine, session_scope
from packages.integrations.temporal import connect_temporal_client
from packages.workflows import (
    Stage4ContactsWorkflow,
    StageExecutionInput,
    StageName,
    stage_task_queue,
)
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_temporal_stage4_contacts_and_suppression_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    client = await connect_temporal_client(settings)

    tag = uuid.uuid4().hex[:8]
    run_id = f"p11-live-{tag}"
    suppressed_email = f"donotcontact-{tag}@reforma-ind.mx"
    obs_id = None
    org_uuid = None

    try:
        with session_scope(settings) as session:
            sync_builtin_stage1_sources(session, approved_policy=True)
            gm_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
            )
            assert gm_src is not None

            SuppressionRepository(session).register_suppression(
                identifier=suppressed_email,
                identifier_type="email",
                reason="live_test_opt_out",
            )

            obs = RawObservation(
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=f"mx-live-{tag}",
                country_code="MX",
                state_code="CMX",
                payload_sha256=f"sha-mx-{tag}",
                payload_json={
                    "extracted": {
                        "business_name": f"Grupo Industrial Reforma {tag} S.A. de C.V.",
                        "phone": "55-4162-8800",
                        "website": "https://reforma-ind.mx",
                    }
                },
            )
            session.add(obs)
            session.flush()
            obs_id = obs.id

            enr = EnrichedCompanyObservation(
                observation_id=obs.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                extraction_version="2.0.0",
                canonical_domain="reforma-ind.mx",
                website_url="https://reforma-ind.mx",
                website_verified=True,
                company_name=f"Grupo Industrial Reforma {tag} S.A. de C.V.",
                business_contacts_json=[
                    {"contact_type": "email", "value": "ventas@reforma-ind.mx", "label": "Ventas"},
                    {"contact_type": "email", "value": suppressed_email, "label": "Opt-Out"},
                ],
                leadership_cues_json=[
                    {
                        "name": "Carlos Mendoza",
                        "role_title": "Director General",
                        "source_url": "https://reforma-ind.mx/equipo",
                    }
                ],
            )
            session.add(enr)
            session.flush()

            org = CanonicalOrganization(
                canonical_org_id=f"org-mx-{tag}",
                canonical_name=f"Grupo Industrial Reforma {tag} S.A. de C.V.",
                normalized_name=f"grupo industrial reforma {tag}",
                primary_domain="reforma-ind.mx",
                normalized_phone="+525541628800",
                country_code="MX",
                state_code="CMX",
                status="active",
                source_count=1,
                confidence_score=0.92,
            )
            session.add(org)
            session.flush()
            org_uuid = org.id

            session.add(
                OrganizationSourceLink(
                    canonical_org_uuid=org.id,
                    observation_id=obs.id,
                    enriched_observation_id=enr.id,
                    source_id=gm_src.id,
                    source_key=GOOGLE_MAPS_SOURCE_KEY,
                    source_channel="google_maps",
                    external_record_id=obs.external_record_id,
                )
            )

        prefix = f"dex-p11-{tag}"
        workers = build_workers_for_roles(
            client,
            roles=["stage_4"],
            task_queue_prefix=prefix,
            settings=settings,
        )
        workflow_id = f"stage4-live-{tag}"
        async with run_workers_in_background(workers):
            result = await client.execute_workflow(
                Stage4ContactsWorkflow.run,
                StageExecutionInput(
                    run_id=run_id,
                    stage=StageName.STAGE_4_CONTACTS.value,
                    dry_run=False,
                    metadata={
                        "canonical_org_uuids": [str(org_uuid)],
                        "check_mx": False,
                        "staging_root_override": str(tmp_path),
                    },
                ),
                id=workflow_id,
                task_queue=stage_task_queue(StageName.STAGE_4_CONTACTS.value, prefix),
            )
            assert result.status == "completed"
            assert result.records_processed == 3
            assert result.metadata["suppressed_blocked_count"] == 1

            history = await client.get_workflow_handle(workflow_id).fetch_history()
            await Replayer(workflows=[Stage4ContactsWorkflow]).replay_workflow(history)

        with session_scope(settings) as session:
            rows = list(
                session.scalars(
                    select(BusinessContact).where(BusinessContact.canonical_org_uuid == org_uuid)
                ).all()
            )
            assert len(rows) == 3
            norm_vals = {r.normalized_value for r in rows}
            assert "ventas@reforma-ind.mx" in norm_vals
            assert "+525541628800" in norm_vals
            assert "carlos mendoza|director general" in norm_vals
            assert suppressed_email not in norm_vals

            sales_row = next(r for r in rows if r.normalized_value == "ventas@reforma-ind.mx")
            assert sales_row.is_role_based_contact is True
            assert sales_row.department == "sales"
            assert sales_row.domain_matches_org is True
            assert sales_row.validation_status == "syntax_valid_no_mx"

            impacted = PrivacyPolicyEngine().register_and_apply_suppression(
                session,
                identifier="ventas@reforma-ind.mx",
                identifier_type="email",
                reason="live_post_suppression",
            )
            assert impacted == 1

            updated_sales = session.scalar(
                select(BusinessContact).where(BusinessContact.id == sales_row.id)
            )
            assert updated_sales is not None
            assert updated_sales.is_suppressed is True
            assert updated_sales.raw_value == "[SUPPRESSED]"
    finally:
        with session_scope(settings) as session:
            if org_uuid is not None:
                contact_ids = [
                    str(cid)
                    for cid in session.scalars(
                        select(BusinessContact.id).where(
                            BusinessContact.canonical_org_uuid == org_uuid
                        )
                    ).all()
                ]
                if contact_ids:
                    session.execute(
                        delete(FieldProvenance).where(
                            FieldProvenance.entity_type == "business_contact",
                            FieldProvenance.entity_id.in_(contact_ids),
                        )
                    )
                session.execute(
                    delete(BusinessContact).where(BusinessContact.canonical_org_uuid == org_uuid)
                )
                session.execute(
                    delete(OrganizationSourceLink).where(
                        OrganizationSourceLink.canonical_org_uuid == org_uuid
                    )
                )
                session.execute(
                    delete(CanonicalOrganization).where(CanonicalOrganization.id == org_uuid)
                )
            if obs_id is not None:
                session.execute(
                    delete(EnrichedCompanyObservation).where(
                        EnrichedCompanyObservation.observation_id == obs_id
                    )
                )
                session.execute(delete(RawObservation).where(RawObservation.id == obs_id))
            session.execute(delete(AuditEvent).where(AuditEvent.correlation_id == run_id))
            for email in (suppressed_email, "ventas@reforma-ind.mx"):
                session.execute(
                    delete(SuppressionEntry).where(
                        SuppressionEntry.hashed_identifier
                        == SuppressionRepository.hash_identifier(email)
                    )
                )
