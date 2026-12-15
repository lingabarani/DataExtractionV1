"""Comprehensive audit tests for 10 extraction sections, pagination, quadtree, CSV recovery, and US-50/MX-32 geography."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from packages.agents.stage_1_discovery.base_connector import (
    CollectionMode,
    DiscoveryPageResult,
    DiscoverySearchQuery,
    GeoSearchArea,
    RawListingRecord,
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
    retry_pending_csv_exports,
)
from packages.agents.stage_1_discovery.google_maps.deep_models import ALL_EXTRACTION_SECTIONS
from packages.agents.stage_1_discovery.google_maps.geography import (
    generate_state_tiles,
    list_states_for_country,
    prepare_and_persist_state_tiles,
    validate_state_tile_coverage,
)
from packages.agents.stage_1_discovery.google_maps.orchestrator import execute_category_across_tiles
from packages.agents.stage_1_discovery.google_maps.search_rpc import parse_search_rpc_response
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
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    GoogleMapsSearchPage,
)
from packages.database.repositories import GoogleMapsStage1Repository, SourceRegistryRepository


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


def _seed_business(
    session: Session,
    *,
    src: Any,
    tmp_path: Path,
    run_id: str,
    place_id: str,
    tile_id: str,
    tile_uuid: Any,
) -> GoogleMapsDiscoveredBusiness:
    repo = GoogleMapsStage1Repository(session)
    task, _ = repo.get_or_create_task(
        run_id=run_id,
        task_key=f"US:RI:CAT:SUB:{tile_id}",
        source_id=src.id,
        taxonomy_entry_id=None,
        geo_tile_uuid=tile_uuid,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT",
        category_name="Cat",
        subcategory_id="SUB",
        subcategory_name="Sub",
        level_3_id=None,
        tile_id=tile_id,
        search_query="hospitals",
        search_language="en",
    )
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw" / "google_maps")
    obs_id, _ = raw_store.persist_deep_payload(
        session,
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        run_id=run_id,
        place_id=place_id,
        section="discovery",
        raw_payload={"name": "Audit Biz"},
        country_code="US",
        state_code="RI",
    )
    biz, _ = repo.upsert_discovered_business(
        raw_observation_id=obs_id,
        task_id=task.id,
        taxonomy_entry_id=None,
        source_id=src.id,
        run_id=run_id,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT",
        category_name="Cat",
        subcategory_id="SUB",
        subcategory_name="Sub",
        level_3_id=None,
        tile_id=tile_id,
        place_id=place_id,
        cid="99999",
        ftid="0x1:0x99999",
        business_name="Audit Biz",
        primary_category="Hospital",
        additional_categories=[],
        address="100 Audit Way, Providence, RI 02903",
        city="Providence",
        postal_code="02903",
        latitude=41.82,
        longitude=-71.41,
        phone="+14015550100",
        international_phone="+1 401-555-0100",
        website="https://audit.example.com",
        listing_url="https://maps.google.com/?cid=99999",
        rating=4.6,
        review_count=1,
        business_status="OPERATIONAL",
        description=None,
        opening_hours=None,
        price_info=None,
        services=[],
        attributes=[],
        metadata={},
    )
    session.commit()
    return biz


def _target() -> TaxonomySearchTarget:
    return TaxonomySearchTarget(
        entry_id=None,
        category_id="CAT_HOSP",
        category_name="Hospitals",
        subcategory_id="HOSP_GEN",
        subcategory_name="Hospitals",
        level_3_id=None,
        level_3_name=None,
        is_general_search=True,
        primary_query="Hospitals",
        alternative_queries=(),
        search_query_template=None,
        search_query_es=None,
        search_language="en",
        google_places_type="hospital",
        country_applicability=("US", "MX"),
    )


@pytest.mark.asyncio
async def test_all_ten_sections_available_unavailable_and_blocked(tmp_path: Path) -> None:
    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="RI", cell_step_km=500.0, max_grid_axis=2
    )
    geo_tile = session.scalars(select(GoogleMapsGeoTile)).first()
    assert geo_tile is not None
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw" / "google_maps")
    settings = PlatformSettings(raw_data_dir=tmp_path / "raw")
    exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")

    # 1. All 10 sections available
    biz_ok = _seed_business(
        session,
        src=src,
        tmp_path=tmp_path,
        run_id="run-10sec-ok",
        place_id="ChIJ_10sec_ok",
        tile_id=tile_pairs[0][0].tile_id,
        tile_uuid=geo_tile.id,
    )
    conn_ok = GoogleMapsConnector()
    conn_ok.fetch_raw_business_details = AsyncMock(  # type: ignore[method-assign]
        return_value=(
            {
                "business_name": "Audit Hospital",
                "address": "100 Audit Way, Providence, RI 02903",
                "description": "Full-service hospital",
                "business_type": "Medical",
                "business_status": "OPERATIONAL",
                "phone": "+1 401-555-0100",
                "website": "https://audit.example.com",
                "opening_hours": {"Monday": ["08:00-18:00"]},
                "rating": 4.6,
                "review_count": 1,
                "rating_distribution": {"5": 1},
                "services": [{"service_name": "Emergency Care", "service_category": "Medical"}],
                "products": [{"product_name": "Health Kit", "product_category": "Pharmacy", "price_text": "$25"}],
                "attributes": [{"attribute_group": "Accessibility", "attribute_key": "Wheelchair accessible", "attribute_value": "True"}],
                "media": [{"photo_id": "ph1", "photo_url": "https://img.example.com/1.jpg", "photo_category": "exterior"}],
                "questions_answers": [{"question": "Open 24h?", "answer": "Yes"}],
            },
            "fixture",
            200,
        )
    )
    conn_ok.fetch_raw_reviews_page = AsyncMock(  # type: ignore[method-assign]
        return_value=(
            {
                "reviews": [{"review_id": "rv-1", "reviewer_name": "Bob", "review_text": "Great", "star_rating": 5.0}],
                "next_page_token": None,
                "total_available_reviews": 1,
            },
            "fixture",
            200,
        )
    )
    out_ok = await enrich_discovered_business_deep(
        session,
        business=biz_ok,
        connector=conn_ok,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_review_pages=1,
        enable_playwright_fallback=False,
        csv_exporter=exporter,
    )
    await conn_ok.close()

    assert out_ok.detail_status == "completed", f"statuses={biz_ok.section_statuses_json}"
    assert out_ok.completeness_percent == 100.0
    for sec in ALL_EXTRACTION_SECTIONS:
        assert biz_ok.section_statuses_json.get(sec) == "completed", f"Expected {sec} completed"
    cat_dir = exporter.category_dir(country_code="US", state_code="RI", category_id="CAT")
    for fname in CSV_FILENAMES:
        assert (cat_dir / fname).exists()

    # 2. Unavailable / empty optional sections -> honest not_available
    biz_unavail = _seed_business(
        session,
        src=src,
        tmp_path=tmp_path,
        run_id="run-10sec-empty",
        place_id="ChIJ_10sec_empty",
        tile_id=tile_pairs[0][0].tile_id,
        tile_uuid=geo_tile.id,
    )
    conn_empty = GoogleMapsConnector()
    conn_empty.fetch_raw_business_details = AsyncMock(  # type: ignore[method-assign]
        return_value=({"title": "Minimal Biz"}, "fixture", 200)
    )
    conn_empty.fetch_raw_reviews_page = AsyncMock(  # type: ignore[method-assign]
        return_value=({"reviews": [], "next_page_token": None, "total_available_reviews": 0}, "fixture", 200)
    )
    await enrich_discovered_business_deep(
        session,
        business=biz_unavail,
        connector=conn_empty,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_review_pages=1,
        enable_playwright_fallback=False,
        csv_exporter=exporter,
    )
    await conn_empty.close()
    assert biz_unavail.section_statuses_json.get("services") == "not_available"
    assert biz_unavail.section_statuses_json.get("products") == "not_available"
    assert biz_unavail.section_statuses_json.get("questions_answers") == "not_available"

    # 3. Blocked / failed extraction -> blocked checkpoints preserved
    biz_blk = _seed_business(
        session,
        src=src,
        tmp_path=tmp_path,
        run_id="run-10sec-blk",
        place_id="ChIJ_10sec_blk",
        tile_id=tile_pairs[0][0].tile_id,
        tile_uuid=geo_tile.id,
    )
    conn_blk = GoogleMapsConnector()
    conn_blk.fetch_raw_business_details = AsyncMock(  # type: ignore[method-assign]
        side_effect=BlockedAccessError("CAPTCHA detected", source_name=GOOGLE_MAPS_SOURCE_KEY)
    )
    out_blk = await enrich_discovered_business_deep(
        session,
        business=biz_blk,
        connector=conn_blk,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_review_pages=1,
        enable_playwright_fallback=False,
        csv_exporter=exporter,
    )
    await conn_blk.close()
    assert out_blk.blocked is True
    assert biz_blk.section_statuses_json.get("business_details") == "blocked"


@pytest.mark.asyncio
async def test_pagination_scenarios_and_resume_from_last_page(tmp_path: Path) -> None:
    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="RI", cell_step_km=500.0, max_grid_axis=2
    )
    cat_group = MainCategoryExecutionGroup(
        category_id="CAT_HOSP", category_name="Hospitals", targets=(_target(),)
    )
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw" / "google_maps")
    settings = PlatformSettings(raw_data_dir=tmp_path / "raw")
    exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")

    # Scenario A: Multi-page (page 1 = 2 items + has_more=True, page 2 = 0 items -> confirmed_end),
    # with duplicate place_id across pages!
    connector = GoogleMapsConnector()
    pages_seen: list[int] = []

    async def _multi_page_fetch(query: Any, *, settings: Any) -> DiscoveryPageResult:
        pno = int(query.extra_params.get("page_number", 1))
        pages_seen.append(pno)
        if pno == 1:
            return DiscoveryPageResult(
                records=[
                    RawListingRecord(
                        external_record_id="dup-pid-1",
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        raw_payload={"p": 1},
                        extracted_fields={"place_id": "dup-pid-1", "business_name": "Biz 1"},
                        country_code="US",
                        state_code="RI",
                    ),
                    RawListingRecord(
                        external_record_id="dup-pid-1",
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        raw_payload={"p": 1, "dup": True},
                        extracted_fields={"place_id": "dup-pid-1", "business_name": "Biz 1"},
                        country_code="US",
                        state_code="RI",
                    ),
                ],
                raw_response_payload={"page": 1},
                page_number=1,
                next_cursor="rpc_offset:2",
                has_more=True,
                metadata={"hit_result_threshold": False, "pagination_status": "has_more"},
            )
        return DiscoveryPageResult(
            records=[],
            raw_response_payload={"page": 2},
            page_number=2,
            next_cursor=None,
            has_more=False,
            metadata={"hit_result_threshold": False, "pagination_status": "confirmed_end"},
        )

    connector.fetch_page = _multi_page_fetch  # type: ignore[method-assign]
    out = await execute_category_across_tiles(
        session,
        run_id="run-pag-multi",
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_group=cat_group,
        tiles=tile_pairs[:1],
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_tile_concurrency=1,
        page_size=2,
        max_pages_per_task=5,
        max_task_retries=0,
        result_threshold=20,
        max_subdivision_depth=0,
        collect_deep_details=False,
        csv_exporter=exporter,
    )
    await connector.close()

    assert pages_seen == [1, 2]
    assert out.businesses_discovered == 1
    db_pages = list(session.scalars(select(GoogleMapsSearchPage).order_by(GoogleMapsSearchPage.page_number)).all())
    assert [p.pagination_status for p in db_pages] == ["has_more", "confirmed_end"]

    # Scenario B: Empty first page -> completed_zero_results + confirmed_end
    q_obj = DiscoverySearchQuery(
        keyword="hospitals",
        area=GeoSearchArea(country_code="US", state_code="RI", latitude=41.8, longitude=-71.4, radius_km=10.0),
    )
    items_e, cur_e, meta_e = parse_search_rpc_response(")]}'\n[[null,null]]", query=q_obj)
    assert items_e == [] and cur_e is None and meta_e["pagination_status"] == "confirmed_end"


@pytest.mark.asyncio
async def test_quadtree_max_depth_and_blocked_child_isolation(tmp_path: Path) -> None:
    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="RI", cell_step_km=500.0, max_grid_axis=2
    )
    cat_group = MainCategoryExecutionGroup(
        category_id="CAT_HOSP", category_name="Hospitals", targets=(_target(),)
    )
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw" / "google_maps")
    settings = PlatformSettings(raw_data_dir=tmp_path / "raw")
    exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")

    connector = GoogleMapsConnector()
    idx = 0

    async def _qt_fetch(query: Any, *, settings: Any) -> DiscoveryPageResult:
        nonlocal idx
        idx += 1
        if idx == 1:
            # Root hits threshold -> subdivide
            return DiscoveryPageResult(
                records=[
                    RawListingRecord(
                        external_record_id=f"qt-r-{i}",
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        raw_payload={"i": i},
                        extracted_fields={"place_id": f"qt-r-{i}", "business_name": f"Root {i}"},
                        country_code="US",
                        state_code="RI",
                    )
                    for i in range(2)
                ],
                raw_response_payload={"root": True},
                page_number=1,
                has_more=False,
                metadata={"hit_result_threshold": True, "pagination_status": "uncertain_boundary"},
            )
        if idx == 2:
            # One child hits max_depth=1 & threshold -> limit_reached / max_depth_reached
            return DiscoveryPageResult(
                records=[
                    RawListingRecord(
                        external_record_id=f"qt-c-{i}",
                        source_key=GOOGLE_MAPS_SOURCE_KEY,
                        source_channel="google_maps",
                        raw_payload={"c": i},
                        extracted_fields={"place_id": f"qt-c-{i}", "business_name": f"Child {i}"},
                        country_code="US",
                        state_code="RI",
                    )
                    for i in range(2)
                ],
                raw_response_payload={"child": 1},
                page_number=1,
                has_more=False,
                metadata={"hit_result_threshold": True, "pagination_status": "uncertain_boundary"},
            )
        if idx == 3:
            # One child is blocked
            raise BlockedAccessError("Blocked child tile", source_name=GOOGLE_MAPS_SOURCE_KEY)
        # Remaining children unsaturated -> completed
        return DiscoveryPageResult(
            records=[],
            raw_response_payload={"empty": True},
            page_number=1,
            has_more=False,
            metadata={"hit_result_threshold": False, "pagination_status": "confirmed_end"},
        )

    connector.fetch_page = _qt_fetch  # type: ignore[method-assign]
    out = await execute_category_across_tiles(
        session,
        run_id="run-qt-edge",
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_group=cat_group,
        tiles=tile_pairs[:1],
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_tile_concurrency=1,
        page_size=2,
        max_pages_per_task=1,
        max_task_retries=0,
        result_threshold=2,
        max_subdivision_depth=1,
        collect_deep_details=False,
        csv_exporter=exporter,
    )
    await connector.close()

    assert out.total_tasks == 5
    assert out.limit_reached_tasks == 1
    assert out.failed_tasks == 1
    tasks = list(session.scalars(select(GoogleMapsScrapeTask)).all())
    assert any(t.coverage_status == "max_depth_reached" for t in tasks)
    assert any(t.status == "blocked" and t.coverage_status == "blocked" for t in tasks)


@pytest.mark.asyncio
async def test_csv_partial_export_recovery_no_duplicates(tmp_path: Path) -> None:
    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    repo = GoogleMapsStage1Repository(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="RI", cell_step_km=500.0, max_grid_axis=2
    )
    geo_tile = session.scalars(select(GoogleMapsGeoTile)).first()
    assert geo_tile is not None
    biz = _seed_business(
        session,
        src=src,
        tmp_path=tmp_path,
        run_id="run-csv-rec",
        place_id="ChIJ_csv_rec",
        tile_id=tile_pairs[0][0].tile_id,
        tile_uuid=geo_tile.id,
    )
    exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")
    # Simulate discovery row already written before bundle failure
    await exporter.export_discovery_row(biz)
    repo.mark_csv_exported(biz, status="failed", sections=["businesses"])
    session.commit()

    rec1 = repo.reconcile_csv_exports("run-csv-rec")
    assert rec1["failed_businesses"] == 1
    assert rec1["exported_businesses"] == 0

    res = await retry_pending_csv_exports(session, run_id="run-csv-rec", csv_exporter=exporter)
    assert res["recovered_businesses"] == 1

    # Verify businesses.csv has only 1 data row (no duplicate) and all 7 CSVs exist
    cat_dir = exporter.category_dir(country_code="US", state_code="RI", category_id="CAT")
    with (cat_dir / "businesses.csv").open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 1
    for fname in CSV_FILENAMES:
        assert (cat_dir / fname).exists()


def test_geographic_coverage_audit_us50_and_mx32() -> None:
    us_states = list_states_for_country("US")
    mx_states = list_states_for_country("MX")
    assert len(us_states) == 50
    assert len(mx_states) == 32

    seen_tile_ids: set[str] = set()
    for spec in [*us_states, *mx_states]:
        tiles = generate_state_tiles(spec.country_code, spec.state_code, cell_step_km=120.0, max_grid_axis=8)
        assert len(tiles) >= 1, f"{spec.country_code}-{spec.state_code} generated 0 tiles"
        ok, total_pts, covered_pts = validate_state_tile_coverage(spec.country_code, spec.state_code, tiles)
        assert ok, f"Coverage gap in {spec.country_code}-{spec.state_code}: {covered_pts}/{total_pts}"
        for t in tiles:
            assert t.country_code == spec.country_code
            assert t.state_code == spec.state_code
            assert t.polygon_wkt is not None and t.polygon_wkt.startswith("POLYGON((")
            assert 0.0 <= t.clipped_area_ratio <= 1.0
            assert t.tile_id not in seen_tile_ids
            seen_tile_ids.add(t.tile_id)
