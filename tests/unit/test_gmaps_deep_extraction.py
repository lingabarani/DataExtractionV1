"""Comprehensive unit and API tests for Stage 1 Google Maps deep extraction."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from apps.api.app.dependencies import get_db_session
from apps.api.app.main import create_app
from packages.agents.stage_1_discovery.base_connector import CollectionMode
from packages.agents.stage_1_discovery.google_maps.connector import (
    GOOGLE_MAPS_METADATA,
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsConnector,
)
from packages.agents.stage_1_discovery.google_maps.csv_exporter import GoogleMapsCsvExporter
from packages.agents.stage_1_discovery.google_maps.deep_extractor import (
    enrich_discovered_business_deep,
)
from packages.agents.stage_1_discovery.google_maps.geography import (
    prepare_and_persist_state_tiles,
)
from packages.agents.stage_1_discovery.google_maps.orchestrator import (
    execute_category_across_tiles,
)
from packages.agents.stage_1_discovery.google_maps.parser import (
    parse_business_detail_payload,
    parse_reviews_page_payload,
)
from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
from packages.agents.stage_1_discovery.google_maps.taxonomy import (
    MainCategoryExecutionGroup,
    TaxonomySearchTarget,
)
from packages.core.config import PlatformSettings
from packages.core.exceptions import BlockedAccessError
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    FieldProvenance,
    GoogleMapsBusinessAttribute,
    GoogleMapsBusinessMedia,
    GoogleMapsBusinessProduct,
    GoogleMapsBusinessReview,
    GoogleMapsBusinessService,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsSectionCheckpoint,
    RawObservation,
)
from packages.database.repositories import GoogleMapsStage1Repository, SourceRegistryRepository


def _create_sqlite_session(tmp_path: Path) -> tuple[sessionmaker[Session], Session]:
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
    return factory, factory()


def _seed_source_and_business(
    session: Session,
    *,
    place_id: str = "ChIJAlaHosp001",
    name: str = "Alabama Regional Medical Center",
    review_count: int = 4,
    run_id: str = "run-deep-1",
) -> tuple[Any, GoogleMapsDiscoveredBusiness]:
    repo = SourceRegistryRepository(session)
    src = repo.upsert_source(
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        display_name=GOOGLE_MAPS_METADATA.display_name,
        channel="google_maps",
        connector_class=GOOGLE_MAPS_METADATA.connector_class,
        country_scope=["US", "MX"],
    )
    raw_obs = RawObservation(
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        source_channel="google_maps",
        run_id=run_id,
        external_record_id=place_id,
        country_code="US",
        state_code="AL",
        payload_sha256=f"sha-{place_id}-{run_id}",
        payload_json={"place_id": place_id, "business_name": name},
    )
    session.add(raw_obs)
    session.flush()

    gm_repo = GoogleMapsStage1Repository(session)
    task, _ = gm_repo.get_or_create_task(
        run_id=run_id,
        task_key="US:AL:CAT001:SUB001:L2:US-AL-0-0",
        source_id=src.id,
        taxonomy_entry_id=None,
        geo_tile_uuid=None,
        country_code="US",
        state_code="AL",
        state_name="Alabama",
        category_id="CAT001",
        category_name="Hospitals",
        subcategory_id="SUB001",
        subcategory_name="Hospitals",
        level_3_id=None,
        tile_id="US-AL-0-0",
        search_query="Hospitals in Alabama, USA",
        search_language="en",
    )
    biz, _ = gm_repo.upsert_discovered_business(
        raw_observation_id=raw_obs.id,
        task_id=task.id,
        taxonomy_entry_id=None,
        source_id=src.id,
        run_id=run_id,
        country_code="US",
        state_code="AL",
        state_name="Alabama",
        category_id="CAT001",
        category_name="Hospitals",
        subcategory_id="SUB001",
        subcategory_name="Hospitals",
        level_3_id=None,
        tile_id="US-AL-0-0",
        place_id=place_id,
        cid=None,
        ftid=None,
        business_name=name,
        primary_category="General Hospital",
        additional_categories=[],
        address="1500 University Blvd, Birmingham, AL 35233",
        city="Birmingham",
        postal_code=None,
        latitude=33.5042,
        longitude=-86.8031,
        phone="(205) 555-0100",
        international_phone=None,
        website="https://alabamaregional.example.org",
        listing_url=f"https://www.google.com/maps/place/?q=place_id:{place_id}",
        rating=4.6,
        review_count=review_count,
        business_status=None,
        description=None,
        opening_hours=None,
        price_info=None,
        services=[],
        attributes={},
        metadata={},
    )
    session.commit()
    return src, biz


def test_parse_detail_json_ld_and_block_signal() -> None:
    html = """
    <html><head>
    <script type="application/ld+json">
    {
      "@context": "https://schema.org",
      "@type": "Hospital",
      "name": "Metro Care Hospital",
      "description": "Acute inpatient medical center.",
      "telephone": "+1-205-555-0122",
      "url": "https://metrocare.example.org",
      "address": {
        "@type": "PostalAddress",
        "streetAddress": "400 Medical Plaza Dr",
        "addressLocality": "Mobile",
        "addressRegion": "AL",
        "postalCode": "36604",
        "addressCountry": "US"
      },
      "geo": {"@type": "GeoCoordinates", "latitude": 30.691, "longitude": -88.062},
      "openingHoursSpecification": [
        {"dayOfWeek": ["Monday", "Tuesday"], "opens": "08:00", "closes": "18:00"}
      ],
      "aggregateRating": {"ratingValue": 4.4, "reviewCount": 89},
      "photo": [{"url": "https://cdn.metrocare.example.org/ext.jpg", "category": "exterior"}]
    }
    </script>
    </head><body></body></html>
    """
    parsed = parse_business_detail_payload(html, place_id="ChIJMetro01")
    assert parsed.business_name == "Metro Care Hospital"
    assert parsed.street_number == "400"
    assert parsed.street_name == "Medical Plaza Dr"
    assert parsed.postal_code == "36604"
    assert parsed.emails == []
    assert parsed.opening_hours == {
        "days": {
            "Monday": [{"opens": "08:00", "closes": "18:00"}],
            "Tuesday": [{"opens": "08:00", "closes": "18:00"}],
        }
    }
    assert len(parsed.media) == 1
    assert parsed.media[0].photo_category == "exterior"

    with pytest.raises(BlockedAccessError):
        parse_business_detail_payload(
            "<html><body>Our systems have detected unusual traffic /recaptcha/</body></html>",
            place_id="ChIJBlocked",
        )

    rev_page = parse_reviews_page_payload(
        {
            "total_available_reviews": 2,
            "next_page_token": None,
            "reviews": [
                {
                    "review_id": "r1",
                    "reviewer_name": "Alex",
                    "review_text": "Clean clinic",
                    "star_rating": 5,
                    "likes_count": 2,
                    "owner_response": "Thanks!",
                }
            ],
        },
        place_id="ChIJMetro01",
    )
    assert len(rev_page.reviews) == 1
    assert rev_page.reviews[0].owner_response == "Thanks!"


@pytest.mark.asyncio
async def test_deep_extraction_pagination_resume_dedupe_and_partial(tmp_path: Path) -> None:
    _, session = _create_sqlite_session(tmp_path)
    _, biz = _seed_source_and_business(session, place_id="ChIJAlaHosp001", run_id="run-deep-1")
    connector = GoogleMapsConnector()
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")
    settings = PlatformSettings(DEX_SKIP_DOTENV="true")

    # Pass 1: Limit review pages to 1 -> forces partial reviews checkpoint with cursor
    out1 = await enrich_discovered_business_deep(
        session,
        business=biz,
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_review_pages=1,
    )
    assert out1.detail_status == "partial"
    assert out1.reviews_inserted == 2
    assert out1.reviews_total == 2
    assert out1.services_count == 2
    assert out1.photos_count == 3

    rev_chk = session.scalar(
        select(GoogleMapsSectionCheckpoint).where(
            GoogleMapsSectionCheckpoint.discovered_business_id == biz.id,
            GoogleMapsSectionCheckpoint.section_name == "reviews",
        )
    )
    assert rev_chk is not None
    assert rev_chk.status == "partial"
    assert rev_chk.next_cursor_token == "rev_cursor_ala_p2"

    # Pass 2: Resume with max_review_pages=5 -> fetches page 2, completes all 4 reviews, no duplicates
    out2 = await enrich_discovered_business_deep(
        session,
        business=biz,
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_review_pages=5,
    )
    assert out2.detail_status == "completed"
    assert out2.completeness_percent == 100.0
    assert out2.reviews_inserted == 2
    assert out2.reviews_total == 4

    # Verify normalized child tables + raw JSONL + provenance
    reviews = list(session.scalars(select(GoogleMapsBusinessReview)).all())
    assert len(reviews) == 4
    assert len(list(session.scalars(select(GoogleMapsBusinessService)).all())) == 2
    assert len(list(session.scalars(select(GoogleMapsBusinessProduct)).all())) == 1
    assert len(list(session.scalars(select(GoogleMapsBusinessAttribute)).all())) >= 4
    assert len(list(session.scalars(select(GoogleMapsBusinessMedia)).all())) == 3
    prov = list(
        session.scalars(
            select(FieldProvenance).where(FieldProvenance.entity_id == str(biz.id))
        ).all()
    )
    assert len(prov) >= 5
    deep_jsonl = list((tmp_path / "raw" / "google_maps").rglob("*.jsonl"))
    assert len(deep_jsonl) >= 3

    # Business with zero reviews/photos reports honest partial status
    _, biz_partial = _seed_source_and_business(
        session,
        place_id="gmaps_us_tx_002",
        name="Brazos Cloud Logistics Inc",
        review_count=0,
        run_id="run-deep-1",
    )
    out_p = await enrich_discovered_business_deep(
        session,
        business=biz_partial,
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
    )
    assert out_p.detail_status == "partial"
    assert out_p.completeness_percent < 100.0
    assert biz_partial.section_statuses_json["reviews"] == "not_available"


@pytest.mark.asyncio
async def test_deep_extraction_retries_transient_503_and_isolates_blocked(tmp_path: Path) -> None:
    _, session = _create_sqlite_session(tmp_path)
    _, biz_retry = _seed_source_and_business(
        session, place_id="ChIJRetry01", name="Retry Clinic", run_id="run-retry"
    )
    _, biz_block = _seed_source_and_business(
        session, place_id="ChIJBlocked01", name="Blocked Clinic", run_id="run-block"
    )

    attempts = {"ChIJRetry01": 0}

    def _handler(request: httpx.Request) -> httpx.Response:
        if "ChIJBlocked01" in str(request.url):
            return httpx.Response(200, text="<html>/recaptcha/ unusual traffic</html>")
        if "listentitiesreviews" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "total_available_reviews": 1,
                    "next_page_token": None,
                    "reviews": [{"review_id": "r_http_1", "review_text": "Recovered", "star_rating": 5}],
                },
            )
        attempts["ChIJRetry01"] += 1
        if attempts["ChIJRetry01"] == 1:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(
            200,
            json={
                "business_name": "Retry Clinic",
                "description": "Recovered after 503",
                "business_status": "OPERATIONAL",
                "address": "10 Main St, Mobile, AL 36602",
                "phone": "+1-251-555-0100",
                "review_count": 1,
                "rating": 5.0,
                "services": [{"service_name": "Urgent Care"}],
            },
        )

    connector = GoogleMapsConnector(http_transport=httpx.MockTransport(_handler))
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")
    settings = PlatformSettings(DEX_SKIP_DOTENV="true", GOOGLE_MAPS_MAX_RETRIES=2)

    out_ok = await enrich_discovered_business_deep(
        session,
        business=biz_retry,
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.SEARCH_RPC,
    )
    assert attempts["ChIJRetry01"] == 2
    assert out_ok.reviews_total == 1
    assert not out_ok.failed

    out_blk = await enrich_discovered_business_deep(
        session,
        business=biz_block,
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.SEARCH_RPC,
    )
    assert out_blk.blocked is True
    assert out_blk.detail_status == "blocked"
    await connector.close()


@pytest.mark.asyncio
async def test_orchestrator_auto_deep_extraction_and_api_profile_endpoint(tmp_path: Path) -> None:
    factory, session = _create_sqlite_session(tmp_path)
    src = SourceRegistryRepository(session).upsert_source(
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        display_name=GOOGLE_MAPS_METADATA.display_name,
        channel="google_maps",
        connector_class=GOOGLE_MAPS_METADATA.connector_class,
        country_scope=["US", "MX"],
    )
    session.commit()

    tiles = prepare_and_persist_state_tiles(
        session,
        country_code="US",
        state_code="TX",
        cell_step_km=600.0,
        max_grid_axis=3,
    )
    session.commit()

    group = MainCategoryExecutionGroup(
        category_id="CAT010",
        category_name="Manufacturing",
        targets=(
            TaxonomySearchTarget(
                entry_id=None,
                category_id="CAT010",
                category_name="Manufacturing",
                subcategory_id="manufacturing",
                subcategory_name="Manufacturing",
                level_3_id=None,
                level_3_name=None,
                is_general_search=True,
                primary_query="Manufacturing in Texas, USA",
                alternative_queries=(),
                search_query_template=None,
                search_query_es=None,
                search_language="en",
                google_places_type=None,
                country_applicability=("US",),
            ),
        ),
    )

    connector = GoogleMapsConnector()
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")
    csv_exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")
    settings = PlatformSettings(DEX_SKIP_DOTENV="true", GOOGLE_MAPS_MAX_CONCURRENCY=1)
    outcome = await execute_category_across_tiles(
        session,
        run_id="run-auto-deep",
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        connector=connector,
        settings=settings,
        raw_store=raw_store,
        country_code="US",
        state_code="TX",
        state_name="Texas",
        category_group=group,
        tiles=tiles,
        mode=CollectionMode.FIXTURE,
        strict_fixture_category=True,
        collect_deep_details=True,
        max_review_pages=5,
        csv_exporter=csv_exporter,
    )
    assert outcome.businesses_discovered >= 1
    assert outcome.businesses_with_details >= 1
    assert outcome.reviews_collected >= 3

    tx_biz = session.scalar(
        select(GoogleMapsDiscoveredBusiness).where(
            GoogleMapsDiscoveredBusiness.run_id == "run-auto-deep",
            GoogleMapsDiscoveredBusiness.place_id == "gmaps_us_tx_001",
        )
    )
    assert tx_biz is not None
    assert tx_biz.detail_extraction_status in {"completed", "partial"}
    assert tx_biz.street_number == "1420"
    assert tx_biz.plus_code == "66F4+JC Austin, Texas"

    app = create_app(settings)

    def _override_db():
        s = factory()
        try:
            yield s
        finally:
            s.close()

    app.dependency_overrides[get_db_session] = _override_db
    client = TestClient(app)

    stor_resp = client.get("/api/v1/google-maps/storage", params={"run_id": "run-auto-deep"})
    assert stor_resp.status_code == 200
    stor = stor_resp.json()
    assert stor["deep_counters"]["businesses_discovered"] >= 1
    assert stor["deep_counters"]["businesses_with_details"] >= 1
    assert stor["deep_counters"]["reviews_collected"] >= 3

    detail_resp = client.get(f"/api/v1/google-maps/businesses/{tx_biz.id}")
    assert detail_resp.status_code == 200
    prof = detail_resp.json()
    assert prof["business_name"] == "Lone Star Precision Manufacturing LLC"
    assert len(prof["reviews"]) == 3
    assert len(prof["services"]) == 2
    assert len(prof["attributes"]) >= 3
    assert len(prof["media"]) == 2
    assert len(prof["section_checkpoints"]) == 10
    assert len(prof["provenance"]) >= 5
