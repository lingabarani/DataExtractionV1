"""Tests verifying Stage 1 Google Maps rearrangement: Option A, 7 CSVs, tile reuse, resume, upload, and Temporal delegation."""

from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool
from temporalio import workflow as temporal_workflow

from apps.api.app.dependencies import get_db_session
from apps.api.app.main import create_app
from packages.agents.stage_1_discovery.base_connector import (
    CollectionMode,
    DiscoveryPageResult,
    DiscoverySearchQuery,
    RawListingRecord,
    SourceChannel,
)
from packages.agents.stage_1_discovery.google_maps.connector import (
    GOOGLE_MAPS_METADATA,
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsConnector,
)
from packages.agents.stage_1_discovery.google_maps.csv_exporter import (
    CSV_FILENAMES,
    GoogleMapsCsvExporter,
)
from packages.agents.stage_1_discovery.google_maps.deep_extractor import (
    enrich_discovered_business_deep,
)
from packages.agents.stage_1_discovery.google_maps.geography import (
    load_persisted_state_tiles,
    prepare_and_persist_state_tiles,
)
from packages.agents.stage_1_discovery.google_maps.orchestrator import (
    execute_category_across_tiles,
)
from packages.agents.stage_1_discovery.google_maps.playwright_client import (
    GoogleMapsPlaywrightClient,
    PlaywrightRenderedPlace,
)
from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
from packages.agents.stage_1_discovery.google_maps.taxonomy import (
    MainCategoryExecutionGroup,
    TaxonomySearchTarget,
)
from packages.agents.stage_1_discovery.google_maps.workflow import (
    GOOGLE_MAPS_WORKFLOW_NAME,
    GoogleMapsWorkflowOutput,
)
from packages.core.config import PlatformSettings
from packages.core.exceptions import BlockedAccessError
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    GoogleMapsBusinessAttribute,
    GoogleMapsBusinessMedia,
    GoogleMapsBusinessProduct,
    GoogleMapsBusinessReview,
    GoogleMapsBusinessService,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    RawObservation,
)
from packages.database.repositories import GoogleMapsStage1Repository, SourceRegistryRepository
from packages.workflows import (
    Stage1DiscoveryWorkflow,
    StageExecutionInput,
    StageName,
)


def _create_sqlite_session() -> tuple[sessionmaker[Session], Session]:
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


def _seed_source(session: Session) -> Any:
    repo = SourceRegistryRepository(session)
    src = repo.upsert_source(
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        display_name=GOOGLE_MAPS_METADATA.display_name,
        channel="google_maps",
        connector_class=GOOGLE_MAPS_METADATA.connector_class,
        country_scope=["US", "MX"],
    )
    session.commit()
    return src


def _seed_task_and_business(
    session: Session,
    *,
    src: Any,
    run_id: str,
    place_id: str,
    business_name: str,
    country_code: str = "US",
    state_code: str = "RI",
    state_name: str = "Rhode Island",
    category_id: str = "CAT001",
    category_name: str = "Hospitals",
    subcategory_id: str = "hospital_general",
    subcategory_name: str = "Hospitals",
    tile_id: str = "US-RI-0-0",
    geo_tile_uuid: Any = None,
    cid: str | None = "777888",
    listing_url: str | None = None,
    review_count: int = 3,
    task_status: str = "pending",
) -> tuple[Any, GoogleMapsDiscoveredBusiness, RawObservation]:
    obs = RawObservation(
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        source_channel="google_maps",
        run_id=run_id,
        external_record_id=place_id,
        country_code=country_code,
        state_code=state_code,
        payload_sha256=f"sha-{run_id}-{place_id}",
        payload_json={"place_id": place_id, "business_name": business_name},
    )
    session.add(obs)
    session.flush()

    gm_repo = GoogleMapsStage1Repository(session)
    task, _ = gm_repo.get_or_create_task(
        run_id=run_id,
        task_key=f"{country_code}:{state_code}:{category_id}:{subcategory_id}:L2:{tile_id}",
        source_id=src.id,
        taxonomy_entry_id=None,
        geo_tile_uuid=geo_tile_uuid,
        country_code=country_code,
        state_code=state_code,
        state_name=state_name,
        category_id=category_id,
        category_name=category_name,
        subcategory_id=subcategory_id,
        subcategory_name=subcategory_name,
        level_3_id=None,
        tile_id=tile_id,
        search_query=f"{category_name} in {state_name}, USA",
        search_language="en",
    )
    task.status = task_status
    biz, _ = gm_repo.upsert_discovered_business(
        raw_observation_id=obs.id,
        task_id=task.id,
        taxonomy_entry_id=None,
        source_id=src.id,
        run_id=run_id,
        country_code=country_code,
        state_code=state_code,
        state_name=state_name,
        category_id=category_id,
        category_name=category_name,
        subcategory_id=subcategory_id,
        subcategory_name=subcategory_name,
        level_3_id=None,
        tile_id=tile_id,
        place_id=place_id,
        cid=cid,
        ftid=None,
        business_name=business_name,
        primary_category=category_name,
        additional_categories=[],
        address=f"100 Main St, {state_code}",
        city="Providence",
        postal_code="02903",
        latitude=41.82,
        longitude=-71.41,
        phone=None,
        international_phone=None,
        website=None,
        listing_url=listing_url or (f"https://www.google.com/maps?cid={cid}" if cid else None),
        rating=4.5,
        review_count=review_count,
        business_status="OPERATIONAL",
        description=None,
        opening_hours=None,
        price_info=None,
        services=[],
        attributes={},
        metadata={},
    )
    session.commit()
    return task, biz, obs


def _single_target_group(
    category_id: str = "CAT001", name: str = "Hospitals"
) -> MainCategoryExecutionGroup:
    return MainCategoryExecutionGroup(
        category_id=category_id,
        category_name=name,
        targets=(
            TaxonomySearchTarget(
                entry_id=None,
                category_id=category_id,
                category_name=name,
                subcategory_id="hospital_general",
                subcategory_name="Hospitals",
                level_3_id=None,
                level_3_name=None,
                is_general_search=True,
                primary_query=f"{name} in Rhode Island, USA",
                alternative_queries=(),
                search_query_template=None,
                search_query_es=None,
                search_language="en",
                google_places_type=None,
                country_applicability=("US",),
            ),
        ),
    )


@pytest.mark.asyncio
async def test_option_a_sequential_order_and_exact_max_businesses_cap(tmp_path: Path) -> None:
    _, session = _create_sqlite_session()
    src = _seed_source(session)
    tiles = prepare_and_persist_state_tiles(
        session,
        country_code="US",
        state_code="RI",
        cell_step_km=250.0,
        max_grid_axis=2,
    )
    session.commit()

    events: list[str] = []

    class _OptionATrackingConnector(GoogleMapsConnector):
        async def fetch_page(
            self,
            query: DiscoverySearchQuery,
            *,
            settings: PlatformSettings,
        ) -> DiscoveryPageResult:
            records = []
            for i in range(1, 6):
                pid = f"ChIJ_RI_{i}"
                payload = {
                    "place_id": pid,
                    "cid": f"1000{i}",
                    "business_name": f"RI Clinic {i}",
                    "primary_category": "Hospital",
                    "address": f"{i} Hope St, Providence, RI 02903, USA",
                    "city": "Providence",
                    "postal_code": "02903",
                    "country": "US",
                    "state": "RI",
                    "latitude": 41.824 + (i * 0.001),
                    "longitude": -71.412,
                    "phone": f"+1-401-555-010{i}",
                    "website": f"https://clinic{i}.example.com",
                    "listing_url": f"https://www.google.com/maps?cid=1000{i}",
                    "rating": 4.5,
                    "review_count": 1,
                }
                records.append(
                    RawListingRecord(
                        external_record_id=pid,
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel=SourceChannel.GOOGLE_MAPS.value,
                        raw_payload=payload,
                        extracted_fields=payload,
                        country_code="US",
                        state_code="RI",
                    )
                )
            return DiscoveryPageResult(
                records=records,
                raw_response_payload={"places": [r.raw_payload for r in records]},
                page_number=1,
                next_cursor=None,
                has_more=False,
                metadata={"endpoint": "mock_rpc", "http_status": 200},
            )

        async def fetch_raw_business_details(
            self,
            place_id: str,
            *,
            base_extracted: dict[str, Any] | None = None,
            listing_url: str | None = None,
            mode: CollectionMode = CollectionMode.FIXTURE,
            settings: PlatformSettings | None = None,
        ) -> tuple[dict[str, Any] | str, str, int]:
            events.append(f"detail:{place_id}")
            payload = {
                "place_id": place_id,
                "name": f"Detail {place_id}",
                "formatted_phone_number": "+1-401-555-0199",
                "website": "https://clinic.example.com",
                "services": [{"service_name": "Urgent Care", "service_category": "Medical"}],
                "attributes": [
                    {
                        "attribute_group": "Amenities",
                        "attribute_key": "Parking",
                        "attribute_value": "Yes",
                    }
                ],
                "media": [
                    {
                        "photo_id": f"ph_{place_id}",
                        "photo_url": "https://img.example.com/1.jpg",
                        "photo_category": "exterior",
                    }
                ],
            }
            return payload, "httpx", 200

        async def fetch_raw_reviews_page(
            self,
            place_id: str,
            *,
            cursor_token: str | None = None,
            page_number: int = 1,
            reviews_url: str | None = None,
            mode: CollectionMode = CollectionMode.FIXTURE,
            settings: PlatformSettings | None = None,
        ) -> tuple[dict[str, Any] | str, str, int]:
            events.append(f"reviews:{place_id}")
            return (
                {
                    "place_id": place_id,
                    "reviews": [
                        {
                            "review_id": f"rev_{place_id}_1",
                            "reviewer_name": "Pat",
                            "review_text": "Clean facility",
                            "star_rating": 5,
                        }
                    ],
                    "next_page_token": None,
                },
                "httpx",
                200,
            )

    connector = _OptionATrackingConnector()
    csv_exporter = GoogleMapsCsvExporter(output_root=tmp_path / "processed")
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")
    settings = PlatformSettings(
        DEX_SKIP_DOTENV="true",
        GOOGLE_MAPS_COLLECTION_MODE="search_rpc",
        GOOGLE_MAPS_MAX_CONCURRENCY=1,
    )

    outcome = await execute_category_across_tiles(
        session,
        run_id="run-option-a-cap",
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        connector=connector,
        settings=settings,
        raw_store=raw_store,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_group=_single_target_group(),
        tiles=tiles[:1],
        mode=CollectionMode.SEARCH_RPC,
        max_businesses=2,
        enable_playwright_fallback=False,
        write_csv=True,
        csv_exporter=csv_exporter,
    )

    assert outcome.businesses_discovered == 2
    assert outcome.businesses_with_details == 2
    assert events == [
        "detail:ChIJ_RI_1",
        "reviews:ChIJ_RI_1",
        "detail:ChIJ_RI_2",
        "reviews:ChIJ_RI_2",
    ]
    persisted_count = int(
        session.scalar(
            select(func.count())
            .select_from(GoogleMapsDiscoveredBusiness)
            .where(GoogleMapsDiscoveredBusiness.run_id == "run-option-a-cap")
        )
        or 0
    )
    assert persisted_count == 2

    cat_dir = tmp_path / "processed" / "US" / "RI" / "CAT001"
    for fname in CSV_FILENAMES:
        assert (cat_dir / fname).exists()
    with (cat_dir / "businesses.csv").open("r", encoding="utf-8", newline="") as fh:
        biz_rows = list(csv.DictReader(fh))
    assert len(biz_rows) == 2


@pytest.mark.asyncio
async def test_raw_first_persistence_on_parse_error_and_http_404(tmp_path: Path) -> None:
    _, session = _create_sqlite_session()
    src = _seed_source(session)
    tiles = prepare_and_persist_state_tiles(
        session,
        country_code="US",
        state_code="RI",
        cell_step_km=250.0,
        max_grid_axis=2,
    )
    session.commit()
    tile_spec, tile_row = tiles[0]
    _task, biz, _obs = _seed_task_and_business(
        session,
        src=src,
        run_id="run-raw-first",
        place_id="ChIJ_RAW_FAIL",
        business_name="Unparseable Html Hospital",
        tile_id=tile_spec.tile_id,
        geo_tile_uuid=tile_row.id,
        cid="777888",
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        if "listentitiesreviews" in str(request.url):
            return httpx.Response(404, text="reviews endpoint 404 body")
        return httpx.Response(200, text="<html><body><title>Shell page</title></body></html>")

    connector = GoogleMapsConnector(http_transport=httpx.MockTransport(_handler))
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")
    settings = PlatformSettings(
        DEX_SKIP_DOTENV="true",
        GOOGLE_MAPS_COLLECTION_MODE="search_rpc",
    )
    try:
        out = await enrich_discovered_business_deep(
            session,
            business=biz,
            connector=connector,
            raw_store=raw_store,
            settings=settings,
            mode=CollectionMode.SEARCH_RPC,
            max_retries=0,
            enable_playwright_fallback=False,
        )
    finally:
        await connector.close()

    session.refresh(biz)
    assert out.failed or biz.section_statuses_json.get("business_details") == "failed"
    assert biz.section_statuses_json.get("business_details") == "failed"
    assert biz.section_statuses_json.get("reviews") == "failed"
    raw_rows = list(
        session.scalars(select(RawObservation).where(RawObservation.run_id == "run-raw-first"))
    )
    detail_obs = [r for r in raw_rows if r.external_record_id.startswith("ChIJ_RAW_FAIL:business_details")]
    rev_obs = [r for r in raw_rows if r.external_record_id.startswith("ChIJ_RAW_FAIL:reviews")]
    assert detail_obs and "Shell page" in str(detail_obs[0].payload_json.get("raw_text"))
    assert rev_obs and "reviews endpoint 404 body" in str(rev_obs[0].payload_json.get("raw_text"))


@pytest.mark.asyncio
async def test_csv_exporter_seven_files_and_idempotent_dedupe(tmp_path: Path) -> None:
    _, session = _create_sqlite_session()
    src = _seed_source(session)
    task, biz, obs = _seed_task_and_business(
        session,
        src=src,
        run_id="run-csv-1",
        place_id="ChIJ_CSV_1",
        business_name="Alabama Export Care",
        country_code="US",
        state_code="AL",
        state_name="Alabama",
        tile_id="US-AL-r00-c00",
    )
    rev = GoogleMapsBusinessReview(
        discovered_business_id=biz.id,
        source_id=src.id,
        task_id=task.id,
        run_id="run-csv-1",
        place_id="ChIJ_CSV_1",
        review_id="rev-1",
        reviewer_name="Alex",
        review_text="Great",
        star_rating=5,
        page_number=1,
        raw_observation_id=obs.id,
    )
    svc = GoogleMapsBusinessService(
        discovered_business_id=biz.id,
        source_id=src.id,
        task_id=task.id,
        run_id="run-csv-1",
        place_id="ChIJ_CSV_1",
        service_name="Emergency Care",
        service_category="Medical",
        raw_observation_id=obs.id,
    )
    prod = GoogleMapsBusinessProduct(
        discovered_business_id=biz.id,
        source_id=src.id,
        task_id=task.id,
        run_id="run-csv-1",
        place_id="ChIJ_CSV_1",
        product_name="Checkup Package",
        product_category="Diagnostics",
        price_text="$99",
        raw_observation_id=obs.id,
    )
    attr = GoogleMapsBusinessAttribute(
        discovered_business_id=biz.id,
        source_id=src.id,
        task_id=task.id,
        run_id="run-csv-1",
        place_id="ChIJ_CSV_1",
        attribute_group="Accessibility",
        attribute_key="Wheelchair accessible",
        attribute_value="True",
        raw_observation_id=obs.id,
    )
    med = GoogleMapsBusinessMedia(
        discovered_business_id=biz.id,
        source_id=src.id,
        task_id=task.id,
        run_id="run-csv-1",
        place_id="ChIJ_CSV_1",
        photo_id="ph-1",
        photo_url="https://img.example.com/a.jpg",
        photo_category="exterior",
        source_name=GOOGLE_MAPS_SOURCE_KEY,
        raw_observation_id=obs.id,
    )
    session.add_all([rev, svc, prod, attr, med])
    session.commit()

    exporter = GoogleMapsCsvExporter(output_root=tmp_path / "processed")
    first = await exporter.export_business_bundle(
        business=biz,
        reviews=[rev],
        services=[svc],
        products=[prod],
        attributes=[attr],
        media=[med],
    )
    second = await exporter.export_business_bundle(
        business=biz,
        reviews=[rev],
        services=[svc],
        products=[prod],
        attributes=[attr],
        media=[med],
    )

    assert first.rows_written == 7
    assert second.rows_written == 0
    for fname in CSV_FILENAMES:
        fpath = first.output_dir / fname
        assert fpath.exists()
        with fpath.open("r", encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
        assert len(rows) == 1
        assert rows[0]["business_id"] == str(biz.id)
        assert rows[0]["tile_id"] == "US-AL-r00-c00"
        assert rows[0]["collection_run_id"] == "run-csv-1"


@pytest.mark.asyncio
async def test_completed_tile_resumes_incomplete_businesses_and_reuses_state_tiles(
    tmp_path: Path,
) -> None:
    _, session = _create_sqlite_session()
    src = _seed_source(session)

    tiles_cat1 = prepare_and_persist_state_tiles(
        session,
        country_code="US",
        state_code="RI",
        cell_step_km=250.0,
        max_grid_axis=2,
    )
    session.commit()
    tiles_cat2 = load_persisted_state_tiles(
        session,
        country_code="US",
        state_code="RI",
        cell_step_km=250.0,
        max_grid_axis=2,
    )
    assert [spec.tile_id for spec, _row in tiles_cat1] == [spec.tile_id for spec, _row in tiles_cat2]
    total_root_tiles = int(
        session.scalar(
            select(func.count())
            .select_from(GoogleMapsGeoTile)
            .where(GoogleMapsGeoTile.country_code == "US", GoogleMapsGeoTile.state_code == "RI")
        )
        or 0
    )
    assert total_root_tiles == len(tiles_cat1)

    tile_spec, tile_row = tiles_cat1[0]
    _task, biz, _obs = _seed_task_and_business(
        session,
        src=src,
        run_id="run-resume-incomplete",
        place_id="gmaps_us_tx_001",
        business_name="Resumed RI Hospital",
        tile_id=tile_spec.tile_id,
        geo_tile_uuid=tile_row.id,
        cid="100001",
        task_status="completed",
    )
    biz.detail_extraction_status = "partial"
    biz.csv_export_status = "pending"
    session.commit()

    csv_exporter = GoogleMapsCsvExporter(output_root=tmp_path / "processed")
    connector = GoogleMapsConnector()
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")
    settings = PlatformSettings(DEX_SKIP_DOTENV="true", GOOGLE_MAPS_MAX_CONCURRENCY=1)

    outcome = await execute_category_across_tiles(
        session,
        run_id="run-resume-incomplete",
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        connector=connector,
        settings=settings,
        raw_store=raw_store,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_group=_single_target_group(),
        tiles=tiles_cat1[:1],
        mode=CollectionMode.FIXTURE,
        collect_deep_details=True,
        write_csv=True,
        csv_exporter=csv_exporter,
    )

    session.refresh(biz)
    assert outcome.skipped_resumed_tasks == 1
    assert outcome.businesses_with_details == 1
    assert biz.detail_extraction_status in {"completed", "partial"}
    assert biz.csv_export_status == "completed"


@pytest.mark.asyncio
async def test_playwright_fallback_and_block_propagation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _, session = _create_sqlite_session()
    src = _seed_source(session)
    _task, biz, _obs = _seed_task_and_business(
        session,
        src=src,
        run_id="run-pw-fallback",
        place_id="ChIJ_PW_01",
        business_name="Playwright Fallback Care",
        cid="999001",
        review_count=1,
    )

    def _httpx_shell(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html><body>No JSON-LD here</body></html>")

    pw_client = GoogleMapsPlaywrightClient(rate_limit_rps=10.0)
    connector = GoogleMapsConnector(
        http_transport=httpx.MockTransport(_httpx_shell),
        playwright_client=pw_client,
    )

    async def _fake_pw(**_kwargs: Any) -> PlaywrightRenderedPlace:
        return PlaywrightRenderedPlace(
            raw_html="<html><body><h1>Playwright Fallback Care</h1></body></html>",
            final_url="https://www.google.com/maps/place/Playwright+Fallback+Care",
            structured_payload={
                "business_name": "Playwright Fallback Care",
                "address": "50 Benefit St, Providence, RI 02903, USA",
                "phone": "+1-401-555-0222",
                "website": "https://pw-care.example.com",
                "reviews": [
                    {
                        "review_id": "pw_rev_1",
                        "reviewer_name": "Jordan",
                        "review_text": "Fast intake",
                        "star_rating": 5,
                    }
                ],
                "services": [{"service_name": "Primary Care", "service_category": "Clinic"}],
                "attributes": [],
                "media": [],
            },
        )

    monkeypatch.setattr(pw_client, "fetch_rendered_place", _fake_pw)

    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")
    settings = PlatformSettings(
        DEX_SKIP_DOTENV="true",
        GOOGLE_MAPS_COLLECTION_MODE="search_rpc",
    )
    try:
        out = await enrich_discovered_business_deep(
            session,
            business=biz,
            connector=connector,
            raw_store=raw_store,
            settings=settings,
            mode=CollectionMode.SEARCH_RPC,
            max_retries=0,
            enable_playwright_fallback=True,
        )
        assert out.reviews_inserted == 1
        assert out.services_count == 1
        session.refresh(biz)
        assert biz.phone == "+1-401-555-0222"

        async def _fake_blocked(**_kwargs: Any) -> PlaywrightRenderedPlace:
            raise BlockedAccessError("CAPTCHA gate encountered", source_name=GOOGLE_MAPS_SOURCE_KEY)

        monkeypatch.setattr(pw_client, "fetch_rendered_place", _fake_blocked)
        with pytest.raises(BlockedAccessError):
            await connector.fetch_playwright_fallback_details(place_id="ChIJ_PW_01")
    finally:
        await connector.close()


def test_custom_taxonomy_zip_upload_and_unified_runs_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory, _session = _create_sqlite_session()
    settings = PlatformSettings(DEX_SKIP_DOTENV="true")
    app = create_app(settings)

    def _override_db():
        s = factory()
        try:
            yield s
        finally:
            s.close()

    app.dependency_overrides[get_db_session] = _override_db
    client = TestClient(app)

    csv_body = (
        "category_id,category_name,subcategory_id,subcategory_name,level_3_id,level_3_name,"
        "primary_search_query,country_applicability,search_language,parent_category_id,is_active,"
        "search_query_es\n"
        "CAT900,Custom Logistics,CAT900_GEN,Custom Logistics General,,,"
        "Freight Terminal,US;MX,en,CAT900,true,Terminal de carga\n"
        "CAT900,Custom Logistics,CAT900_SUB1,Cold Storage,,,"
        "Cold Storage Warehouse,US;MX,en,CAT900,true,Almacen refrigerado\n"
    )
    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("custom_taxonomy.csv", csv_body.encode("utf-8"))

    up_resp = client.post(
        "/api/v1/google-maps/taxonomy/upload",
        data={"version_label": "v3-custom-zip"},
        files={"file": ("custom_taxonomy.zip", zip_buf.getvalue(), "application/zip")},
    )
    assert up_resp.status_code == 200
    up_data = up_resp.json()
    assert up_data["version_label"] == "v3-custom-zip"
    assert up_data["main_categories_count"] == 1
    assert up_data["total_rows"] == 2
    assert up_data["already_imported"] is False
    version_id = up_data["version_id"]

    dup_resp = client.post(
        "/api/v1/google-maps/taxonomy/upload",
        files={"file": ("custom_taxonomy.zip", zip_buf.getvalue(), "application/zip")},
    )
    assert dup_resp.status_code == 200
    assert dup_resp.json()["already_imported"] is True

    captured_calls: list[dict[str, Any]] = []

    class _FakeTemporalClient:
        async def start_workflow(self, fn: Any, arg: Any, **kwargs: Any) -> None:
            captured_calls.append({"fn": fn, "arg": arg, "kwargs": kwargs})

    monkeypatch.setattr(
        "apps.api.app.api.v1.endpoints.google_maps.connect_temporal_client",
        AsyncMock(return_value=_FakeTemporalClient()),
    )

    run_resp = client.post(
        "/api/v1/google-maps/runs",
        json={
            "run_id": "run-api-unified-01",
            "country_sequence": ["US"],
            "state_codes_by_country": {"US": ["RI"]},
            "category_ids": ["CAT900"],
            "max_businesses": 25,
            "mode": "search_rpc",
            "taxonomy_version_id": version_id,
            "enable_playwright_fallback": True,
            "write_csv": True,
        },
    )
    assert run_resp.status_code == 200
    run_data = run_resp.json()
    assert run_data["run_id"] == "run-api-unified-01"
    assert run_data["workflow_id"] == "stage-1-discovery-run-api-unified-01"
    assert run_data["taxonomy_version_id"] == version_id
    assert len(captured_calls) == 1
    wf_arg = captured_calls[0]["arg"]
    assert isinstance(wf_arg, StageExecutionInput)
    assert wf_arg.dry_run is False
    assert wf_arg.metadata["max_businesses"] == 25
    assert wf_arg.metadata["taxonomy_version_id"] == version_id


@pytest.mark.asyncio
async def test_stage1_discovery_workflow_delegates_to_google_maps_child_workflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_child: dict[str, Any] = {}

    async def _fake_execute_child(wf_name: Any, arg: Any, **kwargs: Any) -> GoogleMapsWorkflowOutput:
        captured_child["name"] = wf_name
        captured_child["arg"] = arg
        captured_child["kwargs"] = kwargs
        return GoogleMapsWorkflowOutput(
            source_key=arg.source_key,
            run_id=arg.run_id,
            job_key=f"stub:{arg.run_id}",
            pages_fetched=1,
            records_inserted=5,
            duplicates_skipped=0,
            completed=True,
            states_completed=["US-RI"],
            categories_completed=1,
            businesses_discovered=5,
            businesses_with_details=5,
            csv_rows_written=15,
        )

    monkeypatch.setattr(
        temporal_workflow,
        "info",
        lambda: SimpleNamespace(task_queue="custompx-stage-1-discovery"),
    )
    monkeypatch.setattr(temporal_workflow, "execute_child_workflow", _fake_execute_child)
    monkeypatch.setattr("packages.workflows.stage_1_discovery.log_workflow_event", lambda *_a, **_kw: None)

    wf = Stage1DiscoveryWorkflow()
    res = await wf.run(
        StageExecutionInput(
            run_id="run-wf-delegation",
            stage=StageName.STAGE_1_DISCOVERY.value,
            dry_run=False,
            country_scope=["US"],
            metadata={
                "mode": "search_rpc",
                "country_sequence": ["US"],
                "state_codes_by_country": {"US": ["RI"]},
                "max_businesses": 5,
            },
        )
    )

    assert captured_child["name"] == GOOGLE_MAPS_WORKFLOW_NAME
    assert captured_child["kwargs"]["task_queue"] == "custompx-stage-1-google-maps"
    assert captured_child["arg"].max_businesses == 5
    assert res.status == "completed"
    assert res.records_processed == 5
    assert res.metadata["states_completed"] == ["US-RI"]
    assert res.metadata["csv_rows_written"] == 15
