"""Phase 9 live integration tests: Alembic 0002, Postgres, live Ollama, SearXNG, & Temporal."""

from __future__ import annotations

import uuid
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_2_enrichment import (
    AICompanyExtractor,
    SafeWebsiteCrawler,
    Stage2EnrichmentService,
    WebsiteDiscoveryService,
)
from packages.core.config import reload_settings
from packages.database.models import (
    EnrichedCompanyObservation,
    FieldProvenance,
    RawObservation,
    SourceDefinition,
    WebsiteCrawlEvidence,
)
from packages.database.session import reset_engine, session_scope
from packages.integrations.llm import OllamaClient
from packages.integrations.searxng import SearXNGClient
from packages.integrations.temporal import connect_temporal_client
from packages.workflows import (
    Stage2EnrichmentWorkflow,
    StageExecutionInput,
    StageName,
    stage_task_queue,
)
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_ollama_searxng_and_postgres_stage2_enrichment(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()

    # 1. Verify live SearXNG + live local Ollama runtime health
    searxng = SearXNGClient(settings)
    sx_hits = await searxng.search("example.com", limit=3)
    assert isinstance(sx_hits, list)

    ollama = OllamaClient(settings, timeout_seconds=90.0)
    llm_health = await ollama.health_check()
    assert llm_health["ok"] is True

    tag = uuid.uuid4().hex[:8]
    run_id = f"p9-s2-live-{tag}"
    ext_id = f"p9-obs-{tag}"

    _html = """<!doctype html>
    <html>
    <head>
      <title>Brazos Cloud Logistics Inc</title>
      <meta name="description" content="Enterprise freight and cloud logistics across Texas and Mexico.">
      <script src="https://cdn.example.com/_next/static/chunk.js"></script>
    </head>
    <body>
      <h1>Brazos Cloud Logistics Inc</h1>
      <p>Founded in Houston, Texas. Contact sales@brazoslogistics.example.</p>
    </body>
    </html>"""

    mock_web = httpx.MockTransport(
        lambda req: (
            httpx.Response(200, text="User-agent: *\nAllow: /\n")
            if req.url.path == "/robots.txt"
            else httpx.Response(200, text=_html, headers={"content-type": "text/html"})
        )
    )

    try:
        with session_scope(settings) as session:
            sync_builtin_stage1_sources(session, approved_policy=True)
            src = session.scalar(
                select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
            )
            assert src is not None
            obs = RawObservation(
                source_id=src.id,
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                run_id=run_id,
                external_record_id=ext_id,
                country_code="US",
                state_code="TX",
                payload_sha256=f"sha-{tag}",
                payload_json={
                    "raw": {"business_name": "Brazos Cloud Logistics Inc"},
                    "extracted": {
                        "business_name": "Brazos Cloud Logistics Inc",
                        "category": "logistics",
                        "city": "Houston",
                        "state": "TX",
                        "country": "US",
                        "website": "https://brazoslogistics.example",
                    },
                },
            )
            session.add(obs)
            session.flush()
            obs_id = obs.id

        # Run Stage 2 enrichment calling live Ollama (llama3.1:8b) and writing to live PostgreSQL
        with session_scope(settings) as session:
            obs_row = session.scalar(select(RawObservation).where(RawObservation.id == obs_id))
            assert obs_row is not None
            service = Stage2EnrichmentService(
                settings=settings,
                discovery=WebsiteDiscoveryService(http_transport=mock_web),
                crawler=SafeWebsiteCrawler(http_transport=mock_web),
                extractor=AICompanyExtractor(
                    ollama_client=ollama,
                    allow_deterministic_fallback=False,
                ),
                staging_root=tmp_path,
            )
            result = await service.enrich_observation(
                session,
                obs_row,
                run_id=run_id,
                verify_website=True,
            )
            assert result.llm_used is True
            assert result.llm_model == settings.ollama_model
            assert result.website_verified is True
            assert result.profile.taxonomy_code == "484110"
            assert "Next.js" in result.profile.tech_stack

        # Verify persisted PostgreSQL rows in staging_extraction & audit_compliance
        with session_scope(settings) as session:
            enriched = session.scalar(
                select(EnrichedCompanyObservation).where(
                    EnrichedCompanyObservation.observation_id == obs_id
                )
            )
            evidence = session.scalar(
                select(WebsiteCrawlEvidence).where(WebsiteCrawlEvidence.observation_id == obs_id)
            )
            prov_rows = session.scalars(
                select(FieldProvenance).where(FieldProvenance.observation_id == obs_id)
            ).all()
            assert enriched is not None
            assert evidence is not None
            assert enriched.canonical_domain == "brazoslogistics.example"
            assert len(prov_rows) >= 4
    finally:
        with session_scope(settings) as session:
            for prov in session.scalars(
                select(FieldProvenance).where(FieldProvenance.observation_id == obs_id)
            ).all():
                session.delete(prov)
            for enr in session.scalars(
                select(EnrichedCompanyObservation).where(
                    EnrichedCompanyObservation.observation_id == obs_id
                )
            ).all():
                session.delete(enr)
            for ev in session.scalars(
                select(WebsiteCrawlEvidence).where(WebsiteCrawlEvidence.observation_id == obs_id)
            ).all():
                session.delete(ev)
            for obs_del in session.scalars(
                select(RawObservation).where(RawObservation.id == obs_id)
            ).all():
                session.delete(obs_del)
            session.flush()
            for src_del in session.scalars(
                select(SourceDefinition).where(
                    SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY
                )
            ).all():
                has_obs = session.scalar(
                    select(RawObservation.id).where(RawObservation.source_id == src_del.id).limit(1)
                )
                if has_obs is None:
                    session.delete(src_del)
        reset_engine()


async def test_live_temporal_stage2_workflow_batch_execution(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify Stage2EnrichmentWorkflow executes real non-dry-run DB batch cleanly on Temporal."""
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    client = await connect_temporal_client(settings)

    prefix = f"dex-p9-{uuid.uuid4().hex[:8]}"
    run_id = f"p9-wf-{uuid.uuid4().hex[:8]}"
    workers = build_workers_for_roles(
        client,
        roles=["stage_2"],
        task_queue_prefix=prefix,
        settings=settings,
    )

    async with run_workers_in_background(workers):
        handle = await client.start_workflow(
            Stage2EnrichmentWorkflow.run,
            StageExecutionInput(
                run_id=run_id,
                stage=StageName.STAGE_2_ENRICHMENT.value,
                source_key="__none_pending_probe__",
                dry_run=False,
                metadata={
                    "staging_root_override": str(tmp_path),
                    "batch_limit": 5,
                    "verify_website": False,
                    "state_codes": ["__NONE__"],
                },
            ),
            id=f"{run_id}-wf",
            task_queue=stage_task_queue(StageName.STAGE_2_ENRICHMENT.value, prefix),
        )
        res = await handle.result()
        assert res.status == "completed"
        assert res.stage == StageName.STAGE_2_ENRICHMENT.value
        await Replayer(workflows=[Stage2EnrichmentWorkflow]).replay_workflow(
            await handle.fetch_history()
        )
    reset_engine()
