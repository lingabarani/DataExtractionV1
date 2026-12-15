"""P0 reliability tests: pagination ledger, quadtree coverage statuses, atomic reservation, partial_reason, and CSV export recovery."""

from __future__ import annotations

import json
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
from packages.agents.stage_1_discovery.google_maps.geography import prepare_and_persist_state_tiles
from packages.agents.stage_1_discovery.google_maps.orchestrator import execute_category_across_tiles
from packages.agents.stage_1_discovery.google_maps.search_rpc import parse_search_rpc_response
from packages.agents.stage_1_discovery.google_maps.storage import GoogleMapsRawStore
from packages.agents.stage_1_discovery.google_maps.taxonomy import (
    MainCategoryExecutionGroup,
    TaxonomySearchTarget,
    build_localized_search_query,
)
from packages.core.config import PlatformSettings
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    GoogleMapsCsvExportLedger,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsScrapeTask,
    GoogleMapsSearchPage,
    GoogleMapsSectionCheckpoint,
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


def _make_place_node(idx: int) -> list[Any]:
    # Matches parse_search_rpc_response entry[14] tuple shape (len >= 19)
    p: list[Any] = [None] * 25
    p[10] = f"0x89e4:0x{idx:x}"
    p[11] = f"Test Business {idx}"
    p[13] = ["Hospital"]
    p[14] = f"ChIJ_test_{idx}"
    p[2] = ["100 Main St", "Providence, RI 02903"]
    p[9] = [None, None, 41.824 + idx * 0.001, -71.412 + idx * 0.001]
    p[4] = [None, None, None, None, None, None, None, 4.5, 12]
    p[7] = [None, f"https://biz{idx}.example.com"]
    p[18] = "100 Main St, Providence, RI 02903"
    entry: list[Any] = [None] * 14 + [p]
    return entry


def test_search_rpc_pagination_statuses() -> None:
    q = DiscoverySearchQuery(
        keyword="hospitals",
        area=GeoSearchArea(
            country_code="US",
            state_code="RI",
            latitude=41.824,
            longitude=-71.412,
            radius_km=25.0,
            tile_id="US-RI-d0-r0-c0",
        ),
    )
    empty_payload = ")]}'\n" + json.dumps([[[None]]])
    items_0, cur_0, meta_0 = parse_search_rpc_response(
        empty_payload, query=q, offset=0, page_size=20, result_threshold=20
    )
    assert items_0 == []
    assert cur_0 is None
    assert meta_0["pagination_status"] == "confirmed_end"
    assert meta_0["has_more"] is False

    partial_payload = ")]}'\n" + json.dumps([[None, ["meta", _make_place_node(1), _make_place_node(2)]]])
    items_2, cur_2, meta_2 = parse_search_rpc_response(
        partial_payload, query=q, offset=0, page_size=20, result_threshold=20
    )
    assert len(items_2) == 2
    assert cur_2 is None
    assert meta_2["pagination_status"] == "uncertain_boundary"
    assert meta_2["has_more"] is False

    full_payload = ")]}'\n" + json.dumps([[None, ["meta", *[_make_place_node(i) for i in range(1, 21)]]]])
    items_20, cur_20, meta_20 = parse_search_rpc_response(
        full_payload, query=q, offset=0, page_size=20, result_threshold=20
    )
    assert len(items_20) == 20
    assert cur_20 == "rpc_offset:20"
    assert meta_20["pagination_status"] == "has_more"
    assert meta_20["has_more"] is True


def test_mx_spanish_general_query_selection() -> None:
    target = TaxonomySearchTarget(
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
    q_mx, lang_mx = build_localized_search_query(
        target, country_code="MX", state_name="Jalisco"
    )
    assert lang_mx == "es"
    assert "Jalisco" in q_mx
    assert "en " in q_mx


def test_atomic_business_reservation_budget_and_idempotency() -> None:
    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    repo = GoogleMapsStage1Repository(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="RI", cell_step_km=50.0, max_grid_axis=4
    )
    tiles = [t for t, _ in tile_pairs]
    tile = session.scalars(select(GoogleMapsDiscoveredBusiness)).first()
    assert tile is None
    from packages.database.models import GoogleMapsGeoTile

    geo_tile = session.scalars(select(GoogleMapsGeoTile)).first()
    assert geo_tile is not None
    task, _ = repo.get_or_create_task(
        run_id="run-budget-1",
        task_key="US:RI:CAT:SUB:t1",
        source_id=src.id,
        taxonomy_entry_id=None,
        geo_tile_uuid=geo_tile.id,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT",
        category_name="Cat",
        subcategory_id="SUB",
        subcategory_name="Sub",
        level_3_id=None,
        tile_id=tiles[0].tile_id,
        search_query="hospitals",
        search_language="en",
    )
    session.commit()

    for idx in range(3):
        ok, res = repo.reserve_business_atomically(
            run_id="run-budget-1",
            country_code="US",
            state_code="RI",
            category_id="CAT",
            place_id=f"pid-{idx}",
            cid=None,
            task_id=task.id,
            max_businesses=3,
        )
        assert ok is True
        assert res is not None

    # Idempotent re-reservation of pid-1 should succeed without exceeding budget 3
    ok_dup, res_dup = repo.reserve_business_atomically(
        run_id="run-budget-1",
        country_code="US",
        state_code="RI",
        category_id="CAT",
        place_id="pid-1",
        cid=None,
        task_id=task.id,
        max_businesses=3,
    )
    assert ok_dup is True
    assert res_dup is not None

    # 4th distinct place_id must be rejected by atomic DB budget
    ok_over, res_over = repo.reserve_business_atomically(
        run_id="run-budget-1",
        country_code="US",
        state_code="RI",
        category_id="CAT",
        place_id="pid-overflow",
        cid=None,
        task_id=task.id,
        max_businesses=3,
    )
    assert ok_over is False
    assert res_over is None

    repo.update_reservation_status(
        run_id="run-budget-1", category_id="CAT", place_id="pid-0", status="exported"
    )
    session.commit()
    counters = repo.get_run_reservation_counters("run-budget-1")
    assert counters["total_reserved"] == 3
    assert counters["unique_places"] == 3
    assert counters["exported"] == 1
    assert counters["reserved"] == 2


@pytest.mark.asyncio
async def test_orchestrator_search_pages_and_quadtree_statuses(tmp_path: Path) -> None:
    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="RI", cell_step_km=500.0, max_grid_axis=2
    )
    tiles = [t for t, _ in tile_pairs]
    assert len(tiles) >= 1

    target = TaxonomySearchTarget(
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
    cat_group = MainCategoryExecutionGroup(
        category_id="CAT_HOSP",
        category_name="Hospitals",
        targets=(target,),
    )

    connector = GoogleMapsConnector()
    call_count = 0

    async def _fake_fetch_page(query: Any, *, settings: Any) -> DiscoveryPageResult:
        nonlocal call_count
        call_count += 1
        # Root tile (first call) returns 2 items matching threshold=2 -> triggers subdivision at depth 0
        if call_count == 1:
            recs = [
                RawListingRecord(
                    external_record_id=f"pid-root-{i}",
                    source_key=GOOGLE_MAPS_SOURCE_KEY,
                    source_channel="google_maps",
                    raw_payload={"id": i},
                    extracted_fields={"place_id": f"pid-root-{i}", "business_name": f"Root Biz {i}"},
                    country_code="US",
                    state_code="RI",
                )
                for i in range(2)
            ]
            return DiscoveryPageResult(
                records=recs,
                raw_response_payload={"items": len(recs)},
                page_number=1,
                has_more=False,
                metadata={"hit_result_threshold": True, "pagination_status": "uncertain_boundary"},
            )
        # Child tiles return 1 item (< threshold=2) with uncertain_boundary
        recs = [
            RawListingRecord(
                external_record_id=f"pid-child-{call_count}",
                source_key=GOOGLE_MAPS_SOURCE_KEY,
                source_channel="google_maps",
                raw_payload={"id": call_count},
                extracted_fields={
                    "place_id": f"pid-child-{call_count}",
                    "business_name": f"Child Biz {call_count}",
                },
                country_code="US",
                state_code="RI",
            )
        ]
        return DiscoveryPageResult(
            records=recs,
            raw_response_payload={"items": 1},
            page_number=1,
            has_more=False,
            metadata={"hit_result_threshold": False, "pagination_status": "uncertain_boundary"},
        )

    connector.fetch_page = _fake_fetch_page  # type: ignore[method-assign]
    settings = PlatformSettings(raw_data_dir=tmp_path / "raw")
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw" / "google_maps")
    csv_exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")

    outcome = await execute_category_across_tiles(
        session,
        run_id="run-qt-1",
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
        max_tile_concurrency=2,
        page_size=2,
        max_pages_per_task=1,
        max_task_retries=0,
        result_threshold=2,
        max_subdivision_depth=1,
        collect_deep_details=False,
        csv_exporter=csv_exporter,
    )
    await connector.close()

    assert outcome.total_tasks == 5  # 1 root + 4 children
    pages = list(session.scalars(select(GoogleMapsSearchPage)).all())
    assert len(pages) == 5
    assert all(p.pagination_status == "uncertain_boundary" for p in pages)

    tasks = list(session.scalars(select(GoogleMapsScrapeTask)).all())
    root_tasks = [t for t in tasks if t.parent_task_id is None]
    child_tasks = [t for t in tasks if t.parent_task_id is not None]
    assert len(root_tasks) == 1
    assert len(child_tasks) == 4
    assert root_tasks[0].coverage_status == "children_processing"
    assert root_tasks[0].subdivision_reason == "result_threshold_reached"
    assert all(c.coverage_status == "coverage_uncertain" for c in child_tasks)


@pytest.mark.asyncio
async def test_reviews_partial_reason_and_csv_ledger_recovery(tmp_path: Path) -> None:
    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    repo = GoogleMapsStage1Repository(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="RI", cell_step_km=500.0, max_grid_axis=2
    )
    tiles = [t for t, _ in tile_pairs]
    from packages.database.models import GoogleMapsGeoTile

    geo_tile = session.scalars(select(GoogleMapsGeoTile)).first()
    assert geo_tile is not None
    task, _ = repo.get_or_create_task(
        run_id="run-rec-1",
        task_key="US:RI:CAT:SUB:t1",
        source_id=src.id,
        taxonomy_entry_id=None,
        geo_tile_uuid=geo_tile.id,
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT",
        category_name="Cat",
        subcategory_id="SUB",
        subcategory_name="Sub",
        level_3_id=None,
        tile_id=tiles[0].tile_id,
        search_query="hospitals",
        search_language="en",
    )
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw" / "google_maps")
    obs_id, _ = raw_store.persist_deep_payload(
        session,
        source_id=src.id,
        source_key=GOOGLE_MAPS_SOURCE_KEY,
        run_id="run-rec-1",
        place_id="ChIJ_rec_1",
        section="discovery",
        raw_payload={"name": "Recovery Biz"},
        country_code="US",
        state_code="RI",
    )
    biz, _ = repo.upsert_discovered_business(
        raw_observation_id=obs_id,
        task_id=task.id,
        taxonomy_entry_id=None,
        source_id=src.id,
        run_id="run-rec-1",
        country_code="US",
        state_code="RI",
        state_name="Rhode Island",
        category_id="CAT",
        category_name="Cat",
        subcategory_id="SUB",
        subcategory_name="Sub",
        level_3_id=None,
        tile_id=tiles[0].tile_id,
        place_id="ChIJ_rec_1",
        cid="12345",
        ftid="0x1:0x2",
        business_name="Recovery Biz",
        primary_category="Hospital",
        additional_categories=[],
        address="10 Main St",
        city="Providence",
        postal_code="02903",
        latitude=41.8,
        longitude=-71.4,
        phone="+14015551234",
        international_phone="+1 401-555-1234",
        website="https://recovery.example.com",
        listing_url="https://maps.google.com/?cid=12345",
        rating=4.5,
        review_count=50,
        business_status="OPERATIONAL",
        description=None,
        opening_hours=None,
        price_info=None,
        services=[],
        attributes=[],
        metadata={},
    )
    session.commit()

    connector = GoogleMapsConnector()
    connector.fetch_raw_business_detail = AsyncMock(  # type: ignore[method-assign]
        return_value=({"title": "Recovery Biz"}, "fixture", 200)
    )
    connector.fetch_raw_reviews_page = AsyncMock(  # type: ignore[method-assign]
        return_value=(
            {
                "reviews": [
                    {
                        "review_id": "rev-1",
                        "reviewer_name": "Alice",
                        "review_text": "Great care",
                        "star_rating": 5.0,
                    }
                ],
                "next_page_token": "cursor-page-2",
                "total_available_reviews": 50,
            },
            "fixture",
            200,
        )
    )

    real_exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")
    failing_exporter = GoogleMapsCsvExporter(output_root=tmp_path / "csv")
    failing_exporter.export_business_bundle = AsyncMock(side_effect=OSError("disk full"))  # type: ignore[method-assign]

    settings = PlatformSettings(raw_data_dir=tmp_path / "raw")
    await enrich_discovered_business_deep(
        session,
        business=biz,
        connector=connector,
        raw_store=raw_store,
        settings=settings,
        mode=CollectionMode.FIXTURE,
        max_review_pages=1,
        enable_playwright_fallback=False,
        csv_exporter=failing_exporter,
    )
    await connector.close()

    rev_chk = session.scalar(
        select(GoogleMapsSectionCheckpoint).where(
            GoogleMapsSectionCheckpoint.discovered_business_id == biz.id,
            GoogleMapsSectionCheckpoint.section_name == "reviews",
        )
    )
    assert rev_chk is not None
    assert rev_chk.status == "partial"
    assert rev_chk.partial_reason == "result_cap"

    assert biz.csv_export_status == "failed"
    failed_ledger = list(
        session.scalars(
            select(GoogleMapsCsvExportLedger).where(
                GoogleMapsCsvExportLedger.discovered_business_id == biz.id
            )
        ).all()
    )
    assert len(failed_ledger) == len(CSV_FILENAMES)
    assert all(row.status == "failed" for row in failed_ledger)

    # Now recover CSV exports strictly from PostgreSQL without re-scraping
    rec_res = await retry_pending_csv_exports(
        session, run_id="run-rec-1", csv_exporter=real_exporter
    )
    assert rec_res["recovered_businesses"] == 1
    assert rec_res["failed_businesses"] == 0

    reconcile = repo.reconcile_csv_exports("run-rec-1")
    assert reconcile["total_businesses_in_db"] == 1
    assert reconcile["exported_businesses"] == 1
    assert reconcile["failed_businesses"] == 0


def test_p1_polygon_wkt_clipped_ratio_and_p2_api_endpoints(tmp_path: Path) -> None:
    from fastapi.testclient import TestClient

    from apps.api.app.dependencies import get_db_session
    from apps.api.app.main import create_app
    from packages.agents.stage_1_discovery.google_maps.geography import (
        validate_category_coverage,
    )
    from packages.database.models import GoogleMapsGeoTile

    _factory, session = _create_sqlite_session()
    src = _seed_source(session)
    repo = GoogleMapsStage1Repository(session)
    tile_pairs = prepare_and_persist_state_tiles(
        session, country_code="US", state_code="TX", cell_step_km=400.0, max_grid_axis=3
    )
    assert len(tile_pairs) >= 1
    for g_tile, db_tile in tile_pairs:
        assert g_tile.polygon_wkt is not None
        assert g_tile.polygon_wkt.startswith("POLYGON((")
        assert 0.0 < g_tile.clipped_area_ratio <= 1.0
        assert db_tile.polygon_wkt == g_tile.polygon_wkt
        assert db_tile.clipped_area_ratio == g_tile.clipped_area_ratio

    geo_tile = session.scalars(select(GoogleMapsGeoTile)).first()
    assert geo_tile is not None
    task, _ = repo.get_or_create_task(
        run_id="run-p2-1",
        task_key="US:TX:CAT:SUB:t1",
        source_id=src.id,
        taxonomy_entry_id=None,
        geo_tile_uuid=geo_tile.id,
        country_code="US",
        state_code="TX",
        state_name="Texas",
        category_id="CAT",
        category_name="Cat",
        subcategory_id="SUB",
        subcategory_name="Sub",
        level_3_id=None,
        tile_id=geo_tile.tile_id,
        search_query="hospitals",
        search_language="en",
    )
    repo.mark_task_status(
        task,
        status="completed",
        pages_fetched=1,
        records_discovered=0,
        pagination_status="confirmed_end",
        coverage_status="completed",
    )
    session.commit()

    cov = validate_category_coverage(
        session, run_id="run-p2-1", country_code="US", state_code="TX", category_id="CAT"
    )
    assert cov["valid"] is True
    assert cov["completed"] == 1

    app = create_app()
    app.dependency_overrides[get_db_session] = lambda: session
    client = TestClient(app)

    prog = client.get("/api/v1/google-maps/runs/run-p2-1/progress")
    assert prog.status_code == 200
    body = prog.json()
    assert body["search_coverage"]["total_tasks"] == 1
    assert body["search_coverage"]["search_coverage_percent"] == 100.0
    assert body["extraction_completeness"]["total_businesses"] == 0
    assert body["storage_completeness"]["total_businesses_in_db"] == 0

    cov_resp = client.get("/api/v1/google-maps/runs/run-p2-1/coverage")
    assert cov_resp.status_code == 200
    assert cov_resp.json()["root_tasks"] == 1

    rec_resp = client.get("/api/v1/google-maps/runs/run-p2-1/reconcile-csv")
    assert rec_resp.status_code == 200
    assert rec_resp.json()["total_businesses_in_db"] == 0

