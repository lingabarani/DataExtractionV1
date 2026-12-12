"""Phase 14 live integration tests: Alembic 0007, GIN index EXPLAIN, Redis, Temporal, Ollama."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import delete, select, text
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_7_serving import (
    AIChatAndLiveQueryService,
    CompanySearchParams,
    PostgresSearchService,
    RedisSearchCache,
)
from packages.core.config import reload_settings
from packages.database.models import (
    AuditEvent,
    BusinessContact,
    CanonicalOrganization,
    ChangeDetectionEvent,
    CompanySearchProjection,
    ContactSearchProjection,
    FreshnessMonitorPolicy,
    MasterCompanyRecord,
    OrganizationSourceLink,
    PublicationManifest,
    RawObservation,
    SourceDefinition,
    ValidationResult,
)
from packages.database.session import reset_engine, session_scope
from packages.integrations.llm import OllamaClient
from packages.integrations.temporal import connect_temporal_client
from packages.services.freshness import ContinuousFreshnessService
from packages.workflows import (
    Stage7ServingWorkflow,
    StageExecutionInput,
    StageName,
    stage_task_queue,
)
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_stage7_postgres_gin_fts_trgm_redis_temporal_ollama_and_freshness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    client = await connect_temporal_client(settings)

    tag = uuid.uuid4().hex[:8]
    run_id = f"p14-live-{tag}"
    obs_id = None
    org_uuid = None
    manifest_id = None

    try:
        with session_scope(settings) as session:
            sync_builtin_stage1_sources(session, approved_policy=True)
            gm_src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
            )
            assert gm_src is not None

            obs = RawObservation(
                source_id=gm_src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=f"s7-live-{tag}",
                country_code="US",
                state_code="TX",
                payload_sha256=f"sha-s7-{tag}",
                payload_json={"business_name": f"Quicksilver Robotics {tag} LLC"},
            )
            session.add(obs)
            session.flush()
            obs_id = obs.id

            org = CanonicalOrganization(
                canonical_org_id=f"org-s7-{tag}",
                canonical_name=f"Quicksilver Robotics {tag} LLC",
                normalized_name=f"quicksilver robotics {tag}",
                primary_domain=f"quicksilver-{tag}.example",
                normalized_phone="+15125550177",
                country_code="US",
                state_code="TX",
                city="Austin",
                postal_code="78701",
                primary_industry="Industrial Robotics & Automation",
                taxonomy_code="332710",
                status="active",
                source_count=1,
                confidence_score=0.96,
            )
            session.add(org)
            session.flush()
            org_uuid = org.id

            session.add_all(
                [
                    OrganizationSourceLink(
                        canonical_org_uuid=org.id,
                        observation_id=obs.id,
                        source_id=gm_src.id,
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        external_record_id=obs.external_record_id,
                    ),
                    BusinessContact(
                        canonical_org_uuid=org.id,
                        source_observation_id=obs.id,
                        contact_key=uuid.uuid4().hex,
                        contact_type="email",
                        raw_value=f"sales@quicksilver-{tag}.example",
                        normalized_value=f"sales@quicksilver-{tag}.example",
                        value_sha256=uuid.uuid4().hex,
                        email_domain=f"quicksilver-{tag}.example",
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
                    ),
                    ValidationResult(
                        canonical_org_uuid=org.id,
                        run_id=run_id,
                        validation_version="5.0.0",
                        decision="approved",
                        approved_for_publication=True,
                        quality_score=0.96,
                        field_score=1.0,
                        provenance_score=0.95,
                        freshness_score=1.0,
                        contact_score=0.90,
                        duplicate_check_passed=True,
                        freshness_passed=True,
                        provenance_passed=True,
                        validated_at=datetime.now(timezone.utc),
                    ),
                ]
            )
            manifest = PublicationManifest(
                publication_version=f"v-s7-{tag}",
                idempotency_key=f"idem-s7-{tag}",
                run_id=run_id,
                status="completed",
                approved_org_count=1,
                published_org_count=1,
                published_contact_count=1,
                snapshot_sha256=uuid.uuid4().hex,
            )
            session.add(manifest)
            session.flush()
            manifest_id = manifest.id

            session.add(
                MasterCompanyRecord(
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
                    quality_score=0.96,
                    validation_version="5.0.0",
                    record_sha256=uuid.uuid4().hex,
                    approved_contacts_count=1,
                    publication_status="active",
                    profile_json={"source_keys": [GOOGLE_MAPS_SOURCE_KEY]},
                )
            )

        prefix = f"dex-p14-{tag}"
        workers = build_workers_for_roles(
            client,
            roles=["stage_7"],
            task_queue_prefix=prefix,
            settings=settings,
        )
        workflow_id = f"stage7-live-{tag}"
        async with run_workers_in_background(workers):
            wf_res = await client.execute_workflow(
                Stage7ServingWorkflow.run,
                StageExecutionInput(
                    run_id=run_id,
                    stage=StageName.STAGE_7_SERVING.value,
                    dry_run=False,
                    metadata={"canonical_org_uuids": [str(org_uuid)]},
                ),
                id=workflow_id,
                task_queue=stage_task_queue(StageName.STAGE_7_SERVING.value, prefix),
            )
            assert wf_res.status == "completed"
            assert wf_res.records_processed == 1

            history = await client.get_workflow_handle(workflow_id).fetch_history()
            await Replayer(workflows=[Stage7ServingWorkflow]).replay_workflow(history)

        cache = RedisSearchCache(settings)
        search_svc = PostgresSearchService(cache=cache)

        with session_scope(settings) as session:
            # Verify PostgreSQL planner uses GIN indexes for FTS and pg_trgm (enable_seqscan=off)
            session.execute(text("SET LOCAL enable_seqscan = off"))
            fts_plan = "\n".join(
                row[0]
                for row in session.execute(
                    text(
                        "EXPLAIN SELECT canonical_org_id FROM search_projections.company_search_projections "
                        "WHERE search_tsv @@ plainto_tsquery('simple', 'Quicksilver Robotics')"
                    )
                ).fetchall()
            )
            assert "ix_srch_co_tsv_gin" in fts_plan

            trgm_plan = "\n".join(
                row[0]
                for row in session.execute(
                    text(
                        "EXPLAIN SELECT canonical_org_id FROM search_projections.company_search_projections "
                        "WHERE canonical_name % 'Quicksylver'"
                    )
                ).fetchall()
            )
            assert "ix_srch_co_name_trgm_gin" in trgm_plan

            # Reset seqscan inside transaction and run live search + Redis cache roundtrip
            session.execute(text("SET LOCAL enable_seqscan = on"))
            res1 = search_svc.search_companies(
                session,
                CompanySearchParams(query=f"Quicksylver {tag}", fuzzy=True, country_code="US"),
                tenant_id="live_tenant",
            )
            assert res1["search_backend"] == "postgresql_fts_pg_trgm"
            assert res1["total"] == 1
            assert res1["cache_hit"] is False

            res2 = search_svc.search_companies(
                session,
                CompanySearchParams(query=f"Quicksylver {tag}", fuzzy=True, country_code="US"),
                tenant_id="live_tenant",
            )
            assert res2["cache_hit"] is True

            # Live Ollama + PostgreSQL grounded AI Chat
            chat_svc = AIChatAndLiveQueryService(
                search_service=search_svc,
                ollama_client=OllamaClient(settings) if settings.ollama_enabled else None,
            )
            chat_res = await chat_svc.chat(
                session,
                question=f"Find Quicksilver {tag} companies in Texas",
                tenant_id="live_tenant",
            )
            assert chat_res["total_matches"] >= 1
            assert f"org-s7-{tag}" in chat_res["cited_canonical_org_ids"]

            # Live Continuous Freshness monitor scan
            fresh_summary = ContinuousFreshnessService().scan_and_reconcile_changes(
                session,
                run_id=f"{run_id}-fresh",
                trigger_controlled_republication=False,
            )
            assert fresh_summary.monitors_evaluated >= 1
    finally:
        with session_scope(settings) as session:
            if org_uuid is not None:
                session.execute(
                    delete(ChangeDetectionEvent).where(
                        ChangeDetectionEvent.canonical_org_uuid == org_uuid
                    )
                )
                session.execute(
                    delete(FreshnessMonitorPolicy).where(
                        FreshnessMonitorPolicy.canonical_org_uuid == org_uuid
                    )
                )
                session.execute(
                    delete(ContactSearchProjection).where(
                        ContactSearchProjection.canonical_org_uuid == org_uuid
                    )
                )
                session.execute(
                    delete(CompanySearchProjection).where(
                        CompanySearchProjection.canonical_org_uuid == org_uuid
                    )
                )
                session.execute(
                    delete(MasterCompanyRecord).where(
                        MasterCompanyRecord.canonical_org_uuid == org_uuid
                    )
                )
                session.execute(
                    delete(ValidationResult).where(ValidationResult.canonical_org_uuid == org_uuid)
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
            if manifest_id is not None:
                session.execute(
                    delete(PublicationManifest).where(PublicationManifest.id == manifest_id)
                )
            if obs_id is not None:
                session.execute(delete(RawObservation).where(RawObservation.id == obs_id))
            session.execute(
                delete(AuditEvent).where(
                    AuditEvent.correlation_id.in_([run_id, f"{run_id}-fresh"])
                )
            )
