"""Task 6 tests: Stage 2 checkpoint recovery, idempotency, rollback safety, and Temporal retries."""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import httpx
import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from temporalio.testing import ActivityEnvironment

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_2_enrichment import (
    AICompanyExtractor,
    SafeWebsiteCrawler,
    Stage2EnrichmentService,
    WebsiteDiscoveryService,
)
from packages.agents.stage_2_enrichment.schemas import Stage2OrganizationInput
from packages.core.config import PlatformSettings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    DeadLetterRecord,
    EnrichedCompanyObservation,
    FieldProvenance,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    RawObservation,
    SourceDefinition,
    Stage2OrganizationCheckpoint,
    Stage2QueryResultLink,
    Stage2SearchQuery,
    Stage2SearchResult,
)
from packages.integrations.searxng import SearXNGClient
from packages.workflows.activities import stage_activities
from packages.workflows.contracts import StageExecutionInput, StageName
from packages.workflows.policies import build_stage_retry_policy, get_stage_timeout_policy


@pytest.fixture()
def sqlite_session() -> Iterator[Session]:
    schema_map = {schema_name: None for schema_name in ALL_DOMAINS}
    engine = create_engine("sqlite:///:memory:").execution_options(schema_translate_map=schema_map)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield session
        session.commit()
    finally:
        session.close()
        engine.dispose()


def _seed_orgs(session: Session, count: int = 3) -> list[GoogleMapsDiscoveredBusiness]:
    sync_builtin_stage1_sources(session, approved_policy=True)
    src = session.scalar(
        select(SourceDefinition).where(SourceDefinition.source_key == GOOGLE_MAPS_SOURCE_KEY)
    )
    assert src is not None
    tile = GoogleMapsGeoTile(
        tile_id="US-TX-R0",
        country_code="US",
        state_code="TX",
        state_name="Texas",
        row_idx=0,
        col_idx=0,
        min_lat=29.0,
        max_lat=30.0,
        min_lon=-98.0,
        max_lon=-97.0,
        center_lat=29.5,
        center_lon=-97.5,
        radius_km=40.0,
        overlap_km=5.0,
        boundary_method="polygon_grid",
    )
    session.add(tile)
    session.flush()
    task = GoogleMapsScrapeTask(
        run_id="r-rec",
        task_key="US:TX:CAT001:SUB001:t0",
        source_id=src.id,
        geo_tile_uuid=tile.id,
        country_code="US",
        state_code="TX",
        state_name="Texas",
        category_id="CAT001",
        category_name="Manufacturing",
        subcategory_id="SUB001",
        subcategory_name="Machine shop",
        tile_id=tile.tile_id,
        search_query="machine shop",
        search_language="en",
        status="completed",
    )
    session.add(task)
    session.flush()

    orgs: list[GoogleMapsDiscoveredBusiness] = []
    for i in range(1, count + 1):
        obs = RawObservation(
            source_id=src.id,
            source_key=GOOGLE_MAPS_SOURCE_KEY,
            source_channel="google_maps",
            run_id="r-rec",
            external_record_id=f"rec-obs-{i}",
            country_code="US",
            state_code="TX",
            payload_sha256=uuid.uuid4().hex + uuid.uuid4().hex,
            payload_json={
                "extracted": {
                    "business_name": f"Recovery CNC {i}",
                    "category": "Machine shop",
                    "website": f"https://recoverycnc{i}.example/",
                }
            },
        )
        session.add(obs)
        session.flush()
        biz = GoogleMapsDiscoveredBusiness(
            raw_observation_id=obs.id,
            task_id=task.id,
            source_id=src.id,
            run_id="r-rec",
            country_code="US",
            state_code="TX",
            state_name="Texas",
            category_id="CAT001",
            category_name="Manufacturing",
            subcategory_id="SUB001",
            subcategory_name="Machine shop",
            tile_id=tile.tile_id,
            place_id=f"place-rec-{i}",
            business_name=f"Recovery CNC {i}",
            primary_category="Machine shop",
            city="Austin",
            website=f"https://recoverycnc{i}.example/",
        )
        session.add(biz)
        orgs.append(biz)
    session.commit()
    return orgs


async def test_reexecution_is_idempotent_across_all_stage2_tables(
    sqlite_session: Session,
    tmp_path: Path,
) -> None:
    orgs = _seed_orgs(sqlite_session, count=1)
    biz = orgs[0]

    html = (
        "<html><head><title>Recovery CNC 1</title></head>"
        "<body>Recovery CNC 1 is ISO 9001 certified.</body></html>"
    )
    mock_web = httpx.MockTransport(
        lambda req: (
            httpx.Response(200, text="User-agent: *\nAllow: /\n")
            if req.url.path == "/robots.txt"
            else httpx.Response(200, text=html, headers={"content-type": "text/html"})
        )
    )
    mock_sx = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            json={
                "results": [
                    {
                        "url": "https://recoverycnc1.example/",
                        "title": "Recovery CNC 1",
                        "content": "Machine shop",
                    }
                ]
            },
        )
    )
    settings = PlatformSettings(environment="development", ollama_enabled=False, _env_file=None)
    service = Stage2EnrichmentService(
        settings=settings,
        discovery=WebsiteDiscoveryService(
            searxng_client=SearXNGClient(settings, http_transport=mock_sx),
            http_transport=mock_web,
        ),
        crawler=SafeWebsiteCrawler(http_transport=mock_web, max_subpages=0),
        extractor=AICompanyExtractor(ollama_client=None),
        staging_root=tmp_path,
    )
    org_in = Stage2OrganizationInput(
        organization_id=biz.id,
        raw_observation_id=biz.raw_observation_id,
        company_name=biz.business_name,
        country="US",
        state="TX",
        city="Austin",
        business_category="Machine shop",
        website=biz.website,
    )

    r1 = await service.enrich_organization(
        sqlite_session, org_in, run_id="r-idem-1", max_queries_per_org=3, verify_website=True
    )
    sqlite_session.commit()
    r2 = await service.enrich_organization(
        sqlite_session, org_in, run_id="r-idem-2", max_queries_per_org=3, verify_website=True
    )
    sqlite_session.commit()

    assert r1.enriched_record_id == r2.enriched_record_id
    assert sqlite_session.scalar(select(func.count(EnrichedCompanyObservation.id))) == 1
    assert sqlite_session.scalar(select(func.count(Stage2OrganizationCheckpoint.id))) == 1
    assert sqlite_session.scalar(select(func.count(Stage2SearchQuery.id))) == 3
    assert sqlite_session.scalar(select(func.count(Stage2SearchResult.id))) == 1
    assert sqlite_session.scalar(select(func.count(Stage2QueryResultLink.id))) == 3
    prov_count = sqlite_session.scalar(
        select(func.count(FieldProvenance.id)).where(
            FieldProvenance.entity_id == str(r1.enriched_record_id)
        )
    )
    assert prov_count == 7  # No duplicate FieldProvenance rows on re-run


async def test_partial_batch_failure_rolls_back_cleanly_and_resumes_only_failed_org(
    sqlite_session: Session,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    orgs = _seed_orgs(sqlite_session, count=3)

    html = "<html><head><title>Recovery CNC</title></head><body>Machine shop</body></html>"
    mock_web = httpx.MockTransport(
        lambda req: (
            httpx.Response(200, text="User-agent: *\nAllow: /\n")
            if req.url.path == "/robots.txt"
            else httpx.Response(200, text=html, headers={"content-type": "text/html"})
        )
    )
    settings = PlatformSettings(environment="development", ollama_enabled=False, _env_file=None)
    service = Stage2EnrichmentService(
        settings=settings,
        discovery=WebsiteDiscoveryService(http_transport=mock_web),
        crawler=SafeWebsiteCrawler(http_transport=mock_web, max_subpages=0),
        extractor=AICompanyExtractor(ollama_client=None),
        staging_root=tmp_path,
    )

    orig_enrich = service.enrich_organization
    fail_once = {"triggered": False}

    async def _flaky_enrich(session, org, **kwargs):  # type: ignore[no-untyped-def]
        if org.company_name == "Recovery CNC 2" and not fail_once["triggered"]:
            fail_once["triggered"] = True
            raise RuntimeError("simulated worker crash on org 2")
        return await orig_enrich(session, org, **kwargs)

    monkeypatch.setattr(service, "enrich_organization", _flaky_enrich)

    s1 = await service.enrich_pending_organizations(
        sqlite_session, run_id="r-resume-1", limit=10, verify_website=True
    )
    assert s1.observations_targeted == 3
    assert s1.enriched_count == 2
    assert s1.failed_count == 1
    assert sqlite_session.scalar(select(func.count(DeadLetterRecord.id))) == 1
    chk2 = sqlite_session.scalar(
        select(Stage2OrganizationCheckpoint).where(
            Stage2OrganizationCheckpoint.organization_id == orgs[1].id
        )
    )
    assert chk2 is not None and chk2.status == "failed"

    # Resume: only Recovery CNC 2 is pending; completed orgs 1 & 3 are skipped
    s2 = await service.enrich_pending_organizations(
        sqlite_session, run_id="r-resume-2", limit=10, verify_website=True
    )
    assert s2.observations_targeted == 1
    assert s2.enriched_count == 1
    assert s2.failed_count == 0
    assert sqlite_session.scalar(select(func.count(EnrichedCompanyObservation.id))) == 3


async def test_temporal_retry_policy_and_activity_env_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    policy = get_stage_timeout_policy(StageName.STAGE_2_ENRICHMENT.value)
    assert policy.heartbeat_timeout.total_seconds() == 120
    assert policy.start_to_close_timeout.total_seconds() == 1800

    retry_pol = build_stage_retry_policy()
    assert "SSRFSecurityError" in retry_pol.non_retryable_error_types
    assert "ConnectorError" not in retry_pol.non_retryable_error_types

    @contextmanager
    def _empty_scope(_settings):  # type: ignore[no-untyped-def]
        yield None

    async def _fake_batch(self, session, **kwargs):  # type: ignore[no-untyped-def]
        from packages.agents.stage_2_enrichment.pipeline import Stage2BatchSummary

        if kwargs.get("heartbeat_cb"):
            kwargs["heartbeat_cb"](1, 1)
        return Stage2BatchSummary(
            run_id=kwargs["run_id"],
            extraction_version="2.0.0",
            observations_targeted=1,
            enriched_count=1,
            blocked_or_unverified_count=0,
            failed_count=0,
            llm_used_count=0,
        )

    monkeypatch.setattr("packages.database.session.session_scope", _empty_scope)
    monkeypatch.setattr(Stage2EnrichmentService, "enrich_pending_organizations", _fake_batch)
    monkeypatch.setattr(
        "packages.core.config.get_settings",
        lambda: PlatformSettings(environment="development", ollama_enabled=False, _env_file=None),
    )

    env = ActivityEnvironment()
    res = await env.run(
        stage_activities.run_stage_2_enrichment_activity,
        StageExecutionInput(
            run_id="r-act-env",
            stage=StageName.STAGE_2_ENRICHMENT.value,
            dry_run=False,
            metadata={"staging_root_override": str(tmp_path)},
        ),
    )
    assert res.status == "completed"
    assert res.records_processed == 1
