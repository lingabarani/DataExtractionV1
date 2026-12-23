"""Phase 2 integration tests: multi-query SearXNG, M2M links, org identity, prioritized crawl, 15-category extraction."""

from __future__ import annotations

import uuid
from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from packages.agents.stage_2_enrichment import (
    AICompanyExtractor,
    SafeWebsiteCrawler,
    SearXNGMultiQueryExecutor,
    Stage2EnrichmentService,
    Stage2OrganizationInputLoader,
    WebsiteDiscoveryService,
    prioritize_internal_links,
)
from packages.agents.stage_2_enrichment.query_generator import DynamicSearXNGQueryGenerator
from packages.core.config import PlatformSettings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    EnrichedCompanyObservation,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    RawObservation,
    Stage2OrganizationCheckpoint,
    Stage2QueryResultLink,
    Stage2SearchQuery,
    Stage2SearchResult,
)
from packages.database.repositories import SourceRegistryRepository
from packages.integrations.searxng import SearXNGClient


def _create_sqlite_session() -> Session:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with engine.begin() as conn:
        for dom in ALL_DOMAINS:
            conn.exec_driver_sql(f"ATTACH DATABASE ':memory:' AS {dom}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    return factory()


def _seed_two_orgs_shared_obs(session: Session) -> tuple[GoogleMapsDiscoveredBusiness, GoogleMapsDiscoveredBusiness]:
    src = SourceRegistryRepository(session).upsert_source(
        source_key="google_maps_places",
        display_name="Google Maps",
        channel="google_maps",
        connector_class="packages.agents.stage_1_discovery.google_maps.GoogleMapsConnector",
        country_scope=["US", "MX"],
    )
    tile = GoogleMapsGeoTile(
        tile_id="US_RI_R000_C000",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        row_idx=0,
        col_idx=0,
        min_lat=41.1,
        max_lat=42.0,
        min_lon=-71.9,
        max_lon=-71.1,
        center_lat=41.55,
        center_lon=-71.5,
        radius_km=40.0,
        overlap_km=5.0,
        boundary_method="polygon_grid",
    )
    session.add(tile)
    session.flush()
    task = GoogleMapsScrapeTask(
        run_id="run-s2p2",
        task_key="US:RI:CAT001:SUB001:t0",
        source_id=src.id,
        geo_tile_uuid=tile.id,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT001",
        category_name="Manufacturing",
        subcategory_id="SUB001",
        subcategory_name="Manufacturing",
        tile_id=tile.tile_id,
        search_query="manufacturing",
        search_language="en",
        status="completed",
    )
    session.add(task)
    session.flush()

    shared_obs = RawObservation(
        source_id=src.id,
        source_key="google_maps_places",
        source_channel="google_maps",
        run_id="run-s2p2",
        external_record_id="page-1-shared",
        country_code="US",
        state_code="RI",
        payload_sha256=uuid.uuid4().hex + uuid.uuid4().hex,
        payload_json={"extracted": {"business_name": "Shared Page Org"}},
        raw_storage_uri="file:///tmp/shared.json",
    )
    session.add(shared_obs)
    session.flush()

    b1 = GoogleMapsDiscoveredBusiness(
        raw_observation_id=shared_obs.id,
        task_id=task.id,
        source_id=src.id,
        run_id="run-s2p2",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT001",
        category_name="Manufacturing",
        subcategory_id="SUB001",
        subcategory_name="Manufacturing",
        tile_id=tile.tile_id,
        place_id="ChIJ_org_1",
        business_name="Acme Precision Mfg",
        primary_category="Industrial Equipment Manufacturer",
        city="Providence",
        website=None,
    )
    b2 = GoogleMapsDiscoveredBusiness(
        raw_observation_id=shared_obs.id,
        task_id=task.id,
        source_id=src.id,
        run_id="run-s2p2",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT001",
        category_name="Manufacturing",
        subcategory_id="SUB001",
        subcategory_name="Manufacturing",
        tile_id=tile.tile_id,
        place_id="ChIJ_org_2",
        business_name="Beacon BioLabs",
        primary_category="Hospital",
        city="Providence",
        website="https://beaconbiolabs.com",
    )
    session.add_all([b1, b2])
    session.commit()
    return b1, b2


def test_prioritize_internal_links_orders_b2b_pages_first() -> None:
    links = [
        "https://acme.com/privacy-policy",
        "https://acme.com/contact",
        "https://acme.com/products/cnc",
        "https://acme.com/about",
    ]
    ordered = prioritize_internal_links(links)
    assert ordered[0].endswith("/about")
    assert ordered[-1].endswith("/privacy-policy")


@pytest.mark.asyncio
async def test_multi_query_dedupe_m2m_links_and_checkpoint_resume() -> None:
    session = _create_sqlite_session()
    b1, _b2 = _seed_two_orgs_shared_obs(session)
    org = Stage2OrganizationInputLoader(session).load_batch(batch_size=10)[0]
    queries = DynamicSearXNGQueryGenerator(max_queries_per_org=3).generate_for_organization(org)
    assert len(queries) == 3

    calls = 0

    def _searx_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        q_str = request.url.params.get("q", "")
        if calls == 2 and "services" in q_str.lower():
            return httpx.Response(503, text="Upstream busy")
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "url": "https://acmeprecision.com/?utm_source=searx",
                        "title": "Acme Precision Mfg - Home",
                        "content": "ISO 9001 certified industrial manufacturer.",
                        "engine": "duckduckgo",
                    },
                    {
                        "url": "https://www.prnewswire.com/acme-expansion",
                        "title": "Acme Precision Expands Plant",
                        "content": "New robotics line announced.",
                        "engine": "bing",
                    },
                ]
            },
        )

    client = SearXNGClient(http_transport=httpx.MockTransport(_searx_handler))
    executor = SearXNGMultiQueryExecutor(client, max_concurrency=1, rate_limit_rps=50.0, max_retries=0)

    out1 = await executor.execute_for_organization(
        session,
        organization_id=org.organization_id,
        raw_observation_id=org.raw_observation_id,
        run_id="run-q-1",
        queries=queries,
    )
    assert out1.queries_completed >= 2
    # Deduplicated URLs: acmeprecision.com (utm stripped) + prnewswire.com = 2 unique Stage2SearchResult rows
    sr_rows = list(session.scalars(select(Stage2SearchResult)).all())
    assert len(sr_rows) == 2
    assert any(r.normalized_url == "https://acmeprecision.com/" for r in sr_rows)
    # Multiple queries link to the same deduplicated URL
    links = list(session.scalars(select(Stage2QueryResultLink)).all())
    assert len(links) >= 4

    # Resume: only failed query is re-executed
    calls_before_resume = calls
    out2 = await executor.execute_for_organization(
        session,
        organization_id=org.organization_id,
        raw_observation_id=org.raw_observation_id,
        run_id="run-q-1",
        queries=queries,
    )
    assert out2.queries_failed == 0
    assert calls - calls_before_resume <= 1


@pytest.mark.asyncio
async def test_integrated_pipeline_preserves_shared_obs_org_identity_and_15_categories(
    tmp_path: Path,
) -> None:
    session = _create_sqlite_session()
    b1, b2 = _seed_two_orgs_shared_obs(session)

    def _searx_handler(request: httpx.Request) -> httpx.Response:
        q = request.url.params.get("q", "")
        if "Acme" in q:
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "url": "https://acmeprecision.com",
                            "title": "Acme Precision Mfg",
                            "content": "Official site",
                            "engine": "duckduckgo",
                        },
                        {
                            "url": "https://www.reuters.com/acme-news",
                            "title": "Acme Wins Award",
                            "content": "Manufacturing news",
                            "engine": "google",
                        },
                    ]
                },
            )
        return httpx.Response(200, json={"results": []})

    def _site_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/robots.txt"):
            return httpx.Response(200, text="User-agent: *\nAllow: /")
        if request.url.path in ("/", ""):
            html = (
                "<html><head><meta name='description' content='Precision CNC and ISO 9001 plant.'></head>"
                "<body><a href='/about'>About</a><a href='/privacy'>Privacy</a>"
                "<p>Contact info@acmeprecision.com. Certified ISO 9001.</p></body></html>"
            )
            return httpx.Response(200, text=html, headers={"content-type": "text/html"})
        return httpx.Response(200, text="<html><body><p>Leadership: Jane Doe CEO</p></body></html>")

    settings = PlatformSettings(DEX_SKIP_DOTENV="true", GOOGLE_MAPS_MAX_CONCURRENCY=2, GOOGLE_MAPS_RATE_LIMIT_RPS=50.0)
    service = Stage2EnrichmentService(
        settings=settings,
        discovery=WebsiteDiscoveryService(
            searxng_client=SearXNGClient(http_transport=httpx.MockTransport(_searx_handler)),
            http_transport=httpx.MockTransport(_site_handler),
        ),
        crawler=SafeWebsiteCrawler(
            http_transport=httpx.MockTransport(_site_handler),
            max_subpages=1,
        ),
        extractor=AICompanyExtractor(allow_deterministic_fallback=True),
        staging_root=tmp_path / "staging",
    )

    summary = await service.enrich_pending_organizations(
        session,
        run_id="run-s2-int-1",
        limit=10,
        max_queries_per_org=4,
        max_subpages=1,
        verify_website=True,
    )
    session.commit()

    assert summary.observations_targeted == 2
    assert summary.enriched_count == 2
    assert summary.failed_count == 0

    enriched_rows = list(session.scalars(select(EnrichedCompanyObservation)).all())
    assert len(enriched_rows) == 2
    assert {r.organization_id for r in enriched_rows} == {b1.id, b2.id}

    acme_row = next(r for r in enriched_rows if r.organization_id == b1.id)
    assert acme_row.canonical_domain == "acmeprecision.com"
    assert acme_row.website_verified is True
    assert "ISO 9001" in acme_row.enriched_payload_json["certifications"]
    assert len(acme_row.enriched_payload_json["news_highlights"]) == 1

    chks = list(session.scalars(select(Stage2OrganizationCheckpoint)).all())
    assert len(chks) == 2
    assert all(c.status == "completed" for c in chks)
    assert session.scalar(select(Stage2SearchQuery)) is not None
