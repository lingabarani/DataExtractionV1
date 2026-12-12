"""Phase 5 database integration tests: Alembic migrations, ownership, and repositories."""

from __future__ import annotations

import uuid

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text

from packages.core.config import REPO_ROOT, reload_settings
from packages.database import (
    ALL_DOMAINS,
    ping_database,
    reset_engine,
    session_scope,
)
from packages.database.repositories import (
    AuditProvenanceRepository,
    CheckpointRepository,
    DeadLetterRepository,
    PipelineRunRepository,
    RawObservationRepository,
    SourceRegistryRepository,
    SuppressionRepository,
)
from packages.integrations.postgres import check_postgres_health


@pytest.fixture
def live_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    reset_engine()
    settings = reload_settings()
    yield settings
    reset_engine()


def test_alembic_roundtrip_and_schema_domains(live_settings) -> None:
    alembic_cfg = Config(str(REPO_ROOT / "alembic.ini"))
    alembic_cfg.set_main_option("sqlalchemy.url", live_settings.postgres_dsn(masked=False))

    command.upgrade(alembic_cfg, "head")
    command.check(alembic_cfg)
    command.downgrade(alembic_cfg, "base")
    command.upgrade(alembic_cfg, "head")
    command.check(alembic_cfg)

    assert ping_database(live_settings) is True
    health = check_postgres_health(live_settings)
    assert health["ok"] is True
    assert health["pg_trgm_enabled"] is True
    assert health["owners"][live_settings.postgres_db]["owner"] == live_settings.postgres_user
    assert (
        health["owners"][live_settings.temporal_postgres_db]["owner"]
        == live_settings.temporal_postgres_user
    )

    with session_scope(live_settings) as session:
        schemas = {
            row[0]
            for row in session.execute(
                text("SELECT schema_name FROM information_schema.schemata")
            ).fetchall()
        }
        for domain in ALL_DOMAINS:
            assert domain in schemas


def test_repositories_crud_isolation_and_provenance(live_settings) -> None:
    suffix = uuid.uuid4().hex[:8]
    gmaps_key = f"test_gmaps_{suffix}"
    dir_key = f"test_dir_{suffix}"
    run_id = f"run_{suffix}"
    suppressed_email = f"optout_{suffix}@example.com"

    try:
        with session_scope(live_settings) as session:
            src_repo = SourceRegistryRepository(session)
            raw_repo = RawObservationRepository(session)
            chk_repo = CheckpointRepository(session)
            run_repo = PipelineRunRepository(session)
            dlq_repo = DeadLetterRepository(session)
            audit_repo = AuditProvenanceRepository(session)
            sup_repo = SuppressionRepository(session)

            # 1. Source registry & policy (independent sources)
            gmaps_src = src_repo.upsert_source(
                source_key=gmaps_key,
                display_name="Google Maps Places Fixture",
                channel="google_maps",
                connector_class="GoogleMapsConnector",
                country_scope=["US", "MX"],
                auth_mode="api_key",
                rate_limit_rps=2.0,
            )
            dir_src = src_repo.upsert_source(
                source_key=dir_key,
                display_name="Open Directory Registry",
                channel="open_directories",
                connector_class="SecEdgarConnector",
                country_scope=["US"],
                auth_mode="user_agent",
                rate_limit_rps=5.0,
            )
            policy = src_repo.upsert_policy(
                source_key=dir_key,
                policy_version="v1",
                approved=True,
                approved_by="phase5-test",
                allowed_countries=["US"],
                retention_days=365,
                allow_live_collection=False,
            )
            assert policy.approved is True
            assert gmaps_src.channel != dir_src.channel

            # 2. Raw observations (immutable + idempotent + channel isolated)
            obs1, created1 = raw_repo.append_observation(
                source_id=gmaps_src.id,
                source_key=gmaps_key,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id="place_001",
                country_code="US",
                state_code="CA",
                payload_json={"name": "Acme Clinic", "rating": 4.8},
            )
            obs1_dup, created1_dup = raw_repo.append_observation(
                source_id=gmaps_src.id,
                source_key=gmaps_key,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id="place_001",
                country_code="US",
                state_code="CA",
                payload_json={"rating": 4.8, "name": "Acme Clinic"},
            )
            assert created1 is True
            assert created1_dup is False
            assert obs1.id == obs1_dup.id

            obs2, created2 = raw_repo.append_observation(
                source_id=dir_src.id,
                source_key=dir_key,
                source_channel="open_directories",
                run_id=run_id,
                external_record_id="cik_0001",
                country_code="US",
                state_code="CA",
                payload_json={"legal_name": "Acme Clinic Inc"},
            )
            assert created2 is True
            assert obs1.id != obs2.id

            # 3. Checkpoints, runs, and DLQ
            chk = chk_repo.upsert_checkpoint(
                source_key=gmaps_key,
                source_channel="google_maps",
                job_key="US:CA:clinic",
                status="completed",
                region_code="US-CA",
                records_collected=1,
            )
            assert chk.status == "completed"
            assert chk.completed_at is not None

            run = run_repo.start_run(run_id=run_id, stage_name="stage_1_discovery", source_key=gmaps_key)
            assert run.status == "running"
            finished = run_repo.finish_run(run_id=run_id, status="completed", metrics_json={"rows": 2})
            assert finished.status == "completed"

            dlq = dlq_repo.record_failure(
                stage_name="stage_1_discovery",
                source_key=dir_key,
                run_id=run_id,
                error_type="TimeoutError",
                error_message="Simulated transient timeout",
            )
            assert dlq.status == "pending"

            # 4. Audit, provenance, and suppression
            evt = audit_repo.record_event(
                actor="phase5-test",
                action="raw.collected",
                resource_type="raw_observation",
                resource_id=str(obs1.id),
                tenant_id="tenant_demo",
            )
            assert evt.id is not None

            prov = audit_repo.record_provenance(
                entity_type="organization",
                entity_id=f"org_{suffix}",
                field_name="name",
                source_key=gmaps_key,
                observation_id=obs1.id,
                confidence=0.95,
            )
            assert prov.observation_id == obs1.id
            assert len(audit_repo.list_provenance(entity_type="organization", entity_id=f"org_{suffix}")) == 1

            sup_repo.register_suppression(
                identifier=suppressed_email,
                identifier_type="email",
                reason="GDPR_OPT_OUT",
                tenant_id="tenant_demo",
            )
            assert sup_repo.is_suppressed(identifier=suppressed_email.upper(), identifier_type="email") is True
    finally:
        # Clean up test records so the DB remains pristine.
        with session_scope(live_settings) as cleanup:
            cleanup.execute(
                text(
                    "DELETE FROM audit_compliance.field_provenance WHERE source_key IN (:k1, :k2)"
                ),
                {"k1": gmaps_key, "k2": dir_key},
            )
            cleanup.execute(
                text("DELETE FROM audit_compliance.audit_events WHERE actor = 'phase5-test'")
            )
            cleanup.execute(
                text(
                    "DELETE FROM audit_compliance.suppression_entries WHERE hashed_identifier = :h"
                ),
                {"h": SuppressionRepository.hash_identifier(suppressed_email)},
            )
            cleanup.execute(
                text("DELETE FROM staging_extraction.dead_letter_records WHERE run_id = :r"),
                {"r": run_id},
            )
            cleanup.execute(
                text("DELETE FROM staging_extraction.pipeline_runs WHERE run_id = :r"),
                {"r": run_id},
            )
            cleanup.execute(
                text(
                    "DELETE FROM raw_extraction.collection_checkpoints WHERE source_key IN (:k1, :k2)"
                ),
                {"k1": gmaps_key, "k2": dir_key},
            )
            cleanup.execute(
                text("DELETE FROM raw_extraction.raw_observations WHERE source_key IN (:k1, :k2)"),
                {"k1": gmaps_key, "k2": dir_key},
            )
            cleanup.execute(
                text("DELETE FROM source_registry.sources WHERE source_key IN (:k1, :k2)"),
                {"k1": gmaps_key, "k2": dir_key},
            )
