"""Phase 10 live integration tests: Alembic 0003, Postgres, Splink+NetworkX, Temporal, Unmerge."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import select
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_1_discovery.open_directories.connectors import SEC_EDGAR_SOURCE_KEY
from packages.agents.stage_3_identity import Stage3ResolutionService
from packages.core.config import reload_settings
from packages.database.models import (
    AuditEvent,
    CanonicalOrganization,
    EnrichedCompanyObservation,
    EntityMergeHistory,
    FieldProvenance,
    OrganizationSourceLink,
    RawObservation,
    SourceDefinition,
)
from packages.database.session import reset_engine, session_scope
from packages.integrations.temporal import connect_temporal_client
from packages.workflows import (
    Stage3ResolutionWorkflow,
    StageExecutionInput,
    StageName,
    stage_task_queue,
)
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_temporal_stage3_resolution_and_unmerge_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    client = await connect_temporal_client(settings)

    tag = uuid.uuid4().hex[:8]
    run_id = f"p10-live-{tag}"
    obs_ids = []
    created_org_uuids = []

    try:
        with session_scope(settings) as session:
            sync_builtin_stage1_sources(session, approved_policy=True)
            gm_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
            )
            sec_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == SEC_EDGAR_SOURCE_KEY)
            )
            assert gm_src is not None and sec_src is not None

            obs_gm = RawObservation(
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=f"gm-live-{tag}",
                country_code="US",
                state_code="CA",
                payload_sha256=f"sha-gm-{tag}",
                payload_json={
                    "raw": {"business_name": "Pacific Bay Enterprise Software LLC"},
                    "extracted": {
                        "business_name": "Pacific Bay Enterprise Software LLC",
                        "address": "520 Market St, San Francisco, CA 94104",
                        "city": "San Francisco",
                        "state": "CA",
                        "postal_code": "94104",
                        "country": "US",
                        "phone": "+1-415-555-0118",
                        "website": "https://pacificbaysoft.example",
                    },
                },
            )
            obs_sec = RawObservation(
                source_id=sec_src.id,
                source_key=SEC_EDGAR_SOURCE_KEY,
                source_channel="open_directory",
                run_id=run_id,
                external_record_id=f"sec-live-{tag}",
                country_code="US",
                state_code="CA",
                payload_sha256=f"sha-sec-{tag}",
                payload_json={
                    "raw": {"company_name": "Pacific Bay Enterprise Software Inc"},
                    "extracted": {
                        "business_name": "Pacific Bay Enterprise Software Inc",
                        "address": "520 Market Street, San Francisco, CA",
                        "city": "San Francisco",
                        "state": "CA",
                        "postal_code": "94104",
                        "country": "US",
                        "website": "https://pacificbaysoft.example",
                    },
                },
            )
            obs_other = RawObservation(
                source_id=sec_src.id,
                source_key=SEC_EDGAR_SOURCE_KEY,
                source_channel="open_directory",
                run_id=run_id,
                external_record_id=f"sec-other-{tag}",
                country_code="US",
                state_code="WA",
                payload_sha256=f"sha-other-{tag}",
                payload_json={
                    "raw": {"company_name": "Cascade Biotech Diagnostics Inc"},
                    "extracted": {
                        "business_name": "Cascade Biotech Diagnostics Inc",
                        "address": "400 Terry Ave N, Seattle, WA 98109",
                        "city": "Seattle",
                        "state": "WA",
                        "postal_code": "98109",
                        "country": "US",
                        "website": "https://cascadebiotech.example",
                    },
                },
            )
            session.add_all([obs_gm, obs_sec, obs_other])
            session.flush()
            obs_ids = [obs_gm.id, obs_sec.id, obs_other.id]

            enr_gm = EnrichedCompanyObservation(
                observation_id=obs_gm.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                extraction_version="2.0.0",
                canonical_domain="pacificbaysoft.example",
                website_url="https://pacificbaysoft.example/",
                website_verified=True,
                company_name="Pacific Bay Enterprise Software LLC",
                primary_industry="Enterprise Software & SaaS",
                taxonomy_code="541511",
                overall_confidence=0.91,
            )
            session.add(enr_gm)

        prefix = f"dex-p10-{tag}"
        workers = build_workers_for_roles(
            client,
            roles=["stage_3"],
            task_queue_prefix=prefix,
            settings=settings,
        )
        async with run_workers_in_background(workers):
            handle = await client.start_workflow(
                Stage3ResolutionWorkflow.run,
                StageExecutionInput(
                    run_id=run_id,
                    stage=StageName.STAGE_3_RESOLUTION.value,
                    dry_run=False,
                    metadata={
                        "observation_ids": [str(oid) for oid in obs_ids],
                        "staging_root_override": str(tmp_path),
                    },
                ),
                id=f"{run_id}-wf",
                task_queue=stage_task_queue(StageName.STAGE_3_RESOLUTION.value, prefix),
            )
            wf_res = await handle.result()
            assert wf_res.status == "completed"
            assert wf_res.records_processed == 2
            assert wf_res.metadata["cross_source_clusters_count"] == 1

            await Replayer(workflows=[Stage3ResolutionWorkflow]).replay_workflow(
                await handle.fetch_history()
            )

        with session_scope(settings) as session:
            links = session.scalars(
                select(OrganizationSourceLink).where(
                    OrganizationSourceLink.observation_id.in_(obs_ids)
                )
            ).all()
            assert len(links) == 3
            created_org_uuids = list({lnk.canonical_org_uuid for lnk in links})
            assert len(created_org_uuids) == 2

            # Perform live unmerge on SEC Pacific Bay record in PostgreSQL
            svc = Stage3ResolutionService(staging_root=tmp_path)
            old_org, new_org = svc.unmerge_source_observation(
                session,
                observation_id=obs_ids[1],
                reason="Live Phase 10 unmerge acceptance probe",
                actor="phase10_live_test",
            )
            created_org_uuids.append(new_org.id)
            assert old_org.source_count == 1
            assert new_org.source_count == 1

            hist_ops = session.scalars(
                select(EntityMergeHistory).where(EntityMergeHistory.target_org_uuid == new_org.id)
            ).all()
            assert any(h.operation == "unmerge" for h in hist_ops)
    finally:
        with session_scope(settings) as session:
            for prov in session.scalars(
                select(FieldProvenance).where(FieldProvenance.observation_id.in_(obs_ids))
            ).all():
                session.delete(prov)
            for evt in session.scalars(
                select(AuditEvent).where(AuditEvent.actor == "phase10_live_test")
            ).all():
                session.delete(evt)
            if created_org_uuids:
                for hist in session.scalars(
                    select(EntityMergeHistory).where(
                        EntityMergeHistory.target_org_uuid.in_(created_org_uuids)
                    )
                ).all():
                    session.delete(hist)
                for lnk in session.scalars(
                    select(OrganizationSourceLink).where(
                        OrganizationSourceLink.observation_id.in_(obs_ids)
                    )
                ).all():
                    session.delete(lnk)
                session.flush()
                for org in session.scalars(
                    select(CanonicalOrganization).where(
                        CanonicalOrganization.id.in_(created_org_uuids)
                    )
                ).all():
                    session.delete(org)
            for enr in session.scalars(
                select(EnrichedCompanyObservation).where(
                    EnrichedCompanyObservation.observation_id.in_(obs_ids)
                )
            ).all():
                session.delete(enr)
            for obs_del in session.scalars(
                select(RawObservation).where(RawObservation.id.in_(obs_ids))
            ).all():
                session.delete(obs_del)
            session.flush()
            for src_del in session.scalars(
                select(SourceDefinition).where(
                    SourceDefinition.source_key.in_(
                        (GOOGLE_MAPS_SOURCE_KEY, SEC_EDGAR_SOURCE_KEY)
                    )
                )
            ).all():
                has_obs = session.scalar(
                    select(RawObservation.id).where(RawObservation.source_id == src_del.id).limit(1)
                )
                if has_obs is None:
                    session.delete(src_del)
        reset_engine()
