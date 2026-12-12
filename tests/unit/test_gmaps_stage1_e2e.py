"""Comprehensive Stage 1 Google Maps tests: taxonomy, geography, parsing, order, recovery, API."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Iterator

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from apps.api.app.dependencies import get_db_session
from apps.api.app.main import create_app
from packages.agents.stage_1_discovery.base_connector import (
    CollectionMode,
    DiscoverySearchQuery,
    GeoSearchArea,
)
from packages.agents.stage_1_discovery.google_maps import (
    DEFAULT_TAXONOMY_CSV_PATH,
    GOOGLE_MAPS_METADATA,
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsConnector,
    GoogleMapsParseError,
    GoogleMapsRawStore,
    build_category_execution_plan,
    build_localized_search_query,
    build_search_pb,
    build_search_rpc_params,
    execute_full_google_maps_pipeline,
    generate_state_tiles,
    import_taxonomy_file,
    list_states_for_country,
    parse_search_rpc_response,
    strip_google_xssi_prefix,
    subdivide_geo_tile,
    validate_state_tile_coverage,
    validate_taxonomy_csv_rows,
)
from packages.agents.stage_1_discovery.google_maps.fixtures import (
    GOOGLE_MAPS_RPC_SAMPLE_TEXT,
    build_rpc_place_entry,
    build_rpc_response_text,
)
from packages.agents.stage_1_discovery.source_registry import SourceRegistryService
from packages.core.config import PlatformSettings
from packages.core.exceptions import ValidationError
from packages.database.base import Base
from packages.database.domains import ALL_DOMAINS
from packages.database.models import (
    CollectionCheckpoint,
    DeadLetterRecord,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    RawObservation,
    TaxonomyEntry,
)
from packages.database.repositories import GoogleMapsStage1Repository


@pytest.fixture()
def sqlite_factory_and_session():
    schema_map = {schema_name: None for schema_name in ALL_DOMAINS}
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
    ).execution_options(schema_translate_map=schema_map)
    connection = engine.connect()
    Base.metadata.create_all(connection)
    factory = sessionmaker(bind=connection, autoflush=False, expire_on_commit=False)
    session = factory()
    try:
        yield factory, session
    finally:
        session.close()
        connection.close()
        engine.dispose()


@pytest.fixture()
def sqlite_session(sqlite_factory_and_session) -> Iterator[Session]:
    _, session = sqlite_factory_and_session
    yield session


def test_taxonomy_csv_import_validation_and_inactive_filtering(sqlite_session: Session) -> None:
    report = import_taxonomy_file(sqlite_session, source_path=DEFAULT_TAXONOMY_CSV_PATH)
    assert report.total_rows == 2052
    assert report.main_categories_count == 80
    assert report.general_rows_count == 80
    assert report.level3_rows_count == 602
    assert report.active_rows_count == 2052
    assert report.already_imported is False

    # Re-importing the exact CSV is idempotent (zero duplicate rows)
    report2 = import_taxonomy_file(sqlite_session, source_path=DEFAULT_TAXONOMY_CSV_PATH)
    assert report2.already_imported is True
    assert report2.version_id == report.version_id

    # Mark one subcategory inactive and validate execution plan skips it cleanly
    first_sub = sqlite_session.scalar(
        select(TaxonomyEntry).where(
            TaxonomyEntry.category_id == "CAT027",
            TaxonomyEntry.is_general_search.is_(False),
        )
    )
    assert first_sub is not None
    first_sub.is_active = False
    sqlite_session.flush()

    repo = GoogleMapsStage1Repository(sqlite_session)
    entries = repo.list_active_entries_for_country(
        version_id=report.version_id,  # type: ignore[arg-type]
        country_code="MX",
        category_ids=["CAT027"],
    )
    assert all(e.id != first_sub.id for e in entries)
    plan = build_category_execution_plan(entries, country_code="MX")
    assert len(plan) == 1
    assert plan[0].targets[0].is_general_search is True

    # Verify Spanish bilingual query selection vs English fallback
    l3_target = next(t for t in plan[0].targets if t.search_query_es)
    q_es, lang_es = build_localized_search_query(
        l3_target, country_code="MX", state_name="Jalisco", language_preference="es"
    )
    assert lang_es == "es"
    assert "Jalisco" in q_es

    q_en, lang_en = build_localized_search_query(
        l3_target, country_code="US", state_name="Alabama", language_preference="en"
    )
    assert lang_en == "en"
    assert "Alabama" in q_en

    # Reject invalid parent_category_id or duplicate keys cleanly
    with pytest.raises(ValidationError, match="Duplicate taxonomy key"):
        row = {
            "category_id": "CAT1",
            "category_name": "Cat 1",
            "subcategory_id": "CAT1_GEN",
            "subcategory_name": "Gen",
            "level_3_id": "",
            "level_3_name": "",
            "primary_search_query": "test",
            "country_applicability": "US",
            "search_language": "en",
            "parent_category_id": "CAT1",
            "is_active": "true",
        }
        validate_taxonomy_csv_rows([row, row])


def test_us_50_states_mexico_32_entities_and_full_tile_coverage() -> None:
    us_states = list_states_for_country("US")
    mx_states = list_states_for_country("MX")
    assert len(us_states) == 50
    assert len(mx_states) == 32

    for spec in [*us_states, *mx_states]:
        tiles = generate_state_tiles(spec.country_code, spec.state_code, cell_step_km=160.0)
        assert len(tiles) >= 1
        ok, total_pts, covered_pts = validate_state_tile_coverage(
            spec.country_code, spec.state_code, tiles
        )
        assert ok is True, f"Coverage gap in {spec.country_code}-{spec.state_code}: {covered_pts}/{total_pts}"

        # Deterministic regeneration matches tile IDs cleanly
        tiles2 = generate_state_tiles(spec.country_code, spec.state_code, cell_step_km=160.0)
        assert [t.tile_id for t in tiles] == [t.tile_id for t in tiles2]


def test_search_rpc_request_parser_fixtures_zero_results_and_errors() -> None:
    pb = build_search_pb(lat=33.5042, lng=-86.8031, span_meters=15000, num_results=20, offset=20)
    assert pb == "!4m8!1m3!1d15000!2d-86.8031!3d33.5042!3m2!1i1024!2i768!4f13.1!7i20!8i20!10b1"

    params = build_search_rpc_params(
        query_text="Hospitales in Aguascalientes",
        lat=21.88,
        lng=-102.29,
        span_meters=12000,
        num_results=20,
        offset=0,
        hl="es",
        gl="mx",
    )
    assert params["tbm"] == "map"
    assert params["hl"] == "es"
    assert params["gl"] == "mx"
    assert strip_google_xssi_prefix(")]}'\n[[1]]") == "[[1]]"

    query = DiscoverySearchQuery(
        keyword="hospitals in Alabama",
        area=GeoSearchArea(country_code="US", state_code="AL", tile_id="US_AL_R000_C000"),
    )
    parsed, next_tok, meta = parse_search_rpc_response(
        GOOGLE_MAPS_RPC_SAMPLE_TEXT,
        query,
        offset=0,
        page_size=20,
    )
    assert len(parsed) == 1
    assert next_tok is None
    assert meta["zero_results"] is False
    assert meta["parser_version"] == "gmaps_search_rpc_v1"
    item = parsed[0]
    assert item["place_id"] == "ChIJAlaHosp001"
    assert item["ftid"] == "0x8889123456789abc:0x1b2c3d4e5f607182"
    assert item["cid"] == str(0x1B2C3D4E5F607182)
    assert item["business_name"] == "Alabama Regional Medical Center"
    assert item["address"] == "1500 University Blvd, Birmingham, AL 35233"
    assert item["latitude"] == pytest.approx(33.5042)
    assert item["longitude"] == pytest.approx(-86.8031)
    assert item["website"] == "https://alabamaregional.example.org"
    assert item["phone"] == "(205) 555-0100"
    assert item["international_phone"] == "+12055550100"
    assert item["primary_category"] == "General Hospital"
    assert item["rating"] == pytest.approx(4.6)
    assert item["review_count"] == 318
    # Unverified fields from RPC search stub stay None (never fabricated)
    assert item["postal_code"] is None
    assert item["business_status"] is None
    assert item["opening_hours"] is None

    # APP_INITIALIZATION_STATE HTML fallback extraction
    html_fallback = f"<html><script>window.APP_INITIALIZATION_STATE = [null, null, null, [null, {json.dumps(GOOGLE_MAPS_RPC_SAMPLE_TEXT)}]];</script></html>"
    html_parsed, _, _ = parse_search_rpc_response(html_fallback, query, offset=0, page_size=20)
    assert len(html_parsed) == 1
    assert html_parsed[0]["place_id"] == "ChIJAlaHosp001"

    # Valid empty response -> zero_results=True without errors
    empty_parsed, empty_next, empty_meta = parse_search_rpc_response(
        ")]}'\n[[null, [\"meta\"]]]", query, offset=0, page_size=20
    )
    assert empty_parsed == []
    assert empty_next is None
    assert empty_meta["zero_results"] is True

    # Malformed payload -> raises GoogleMapsParseError (never silently empty!)
    with pytest.raises(GoogleMapsParseError, match="expected root array container"):
        parse_search_rpc_response(")]}'\n{\"error\": \"unexpected\"}", query)


async def test_e2e_sequential_al_ak_category_order_resumption_errors_and_storage_api(
    sqlite_factory_and_session,
    tmp_path: Path,
) -> None:
    factory, session = sqlite_factory_and_session
    execution_trace: list[str] = []
    call_counter = {"transient_failures": 0}

    def _mock_transport(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/search"
        assert request.url.params.get("tbm") == "map"
        assert "x-goog-api-key" not in {k.lower() for k in request.headers.keys()}

        text_q = request.url.params.get("q", "")
        pb = request.url.params.get("pb", "")
        lat_m = re.search(r"!3d([-\d.]+)", pb)
        lat = float(lat_m.group(1)) if lat_m else 0.0
        off_m = re.search(r"!8i(\d+)", pb)
        offset = int(off_m.group(1)) if off_m else 0
        execution_trace.append(text_q)

        # Simulate deterministic malformed RPC response for CAT029 in Alaska (northern tile)
        if "Alaska" in text_q and "General dentists" in text_q and offset == 0 and lat > 60:
            return httpx.Response(200, text=")]}'\n[[null, [\"meta\", {\"broken_missing_id\": true}]]]")

        # Simulate valid empty zero-results for CAT027 subcategory in Alabama
        if "Alabama" in text_q and "home health care" in text_q.lower():
            return httpx.Response(200, text=")]}'\n[[null, [\"meta\"]]]")

        # Simulate transient 503 retry recovery once on Alabama Healthcare general search
        if (
            "Alabama" in text_q
            and "Healthcare providers" in text_q
            and call_counter["transient_failures"] == 0
        ):
            call_counter["transient_failures"] += 1
            return httpx.Response(503, text="temporary overload")

        state_code = "AL" if "Alabama" in text_q else "AK"
        slug = "hosp" if "Healthcare" in text_q or "hospital" in text_q.lower() else "dental"
        place_num = 1 if offset == 0 else 2
        entry = build_rpc_place_entry(
            name=f"{state_code} {slug.upper()} Center {place_num}",
            ftid=f"0x8889:0x555{place_num}",
            place_id=f"pid_{state_code}_{slug}_{place_num}",
            street_address=f"100 Main St, {state_code} 35004",
            latitude=lat,
            longitude=-86.5,
            phone="(205) 555-0199",
            categories=[slug],
            rating=4.5,
            review_count=12,
        )
        # Return 1 record when page_size=1 on page 1 so offset pagination advances only for AL hosp
        if offset == 0 and slug == "hosp" and state_code == "AL":
            body_text = build_rpc_response_text([entry])
        elif offset > 0 and slug == "hosp" and state_code == "AL":
            # Page 2 returns 2nd business; page_size=2 avoids triggering page 3 or threshold
            entry2 = build_rpc_place_entry(
                name=f"{state_code} {slug.upper()} Center 2",
                ftid="0x8889:0x5552",
                place_id=f"pid_{state_code}_{slug}_2",
                street_address=f"200 Main St, {state_code} 35004",
                latitude=lat,
                longitude=-86.5,
            )
            return httpx.Response(200, text=build_rpc_response_text([entry2]))
        else:
            body_text = build_rpc_response_text([entry])
        return httpx.Response(200, text=body_text)

    transport = httpx.MockTransport(_mock_transport)
    registry = SourceRegistryService()
    registry.register_connector(
        GOOGLE_MAPS_METADATA,
        lambda: GoogleMapsConnector(http_transport=transport),
    )
    registry.sync_to_database(
        session,
        GOOGLE_MAPS_SOURCE_KEY,
        approved_policy=True,
        allow_live_collection=True,
    )
    session.commit()

    settings = PlatformSettings(
        environment="test",
        google_maps_collection_mode="search_rpc",
        google_maps_result_threshold=20,
        google_maps_max_subdivision_depth=2,
    )
    raw_store = GoogleMapsRawStore(raw_root=tmp_path / "raw")

    # Run 1: Interrupt right after Alabama completes first category (CAT027) -> verify resume skips completed tasks!
    stop_flag = {"stop": False}

    def _stop_after_first_cat() -> bool:
        cat27_tasks = list(
            session.scalars(
                select(GoogleMapsScrapeTask).where(
                    GoogleMapsScrapeTask.run_id == "run-seq-e2e",
                    GoogleMapsScrapeTask.state_code == "AL",
                    GoogleMapsScrapeTask.category_id == "CAT027",
                )
            ).all()
        )
        if cat27_tasks and all(
            t.status in {"completed", "completed_zero_results", "limit_reached", "failed"}
            for t in cat27_tasks
        ):
            stop_flag["stop"] = True
        return stop_flag["stop"]

    summary_part1 = await execute_full_google_maps_pipeline(
        session,
        run_id="run-seq-e2e",
        registry=registry,
        settings=settings,
        raw_store=raw_store,
        country_sequence=("US",),
        state_codes_by_country={"US": ["AL", "AK"]},
        category_ids=["CAT027", "CAT029"],
        max_subcategories_per_category=1,
        mode=CollectionMode.SEARCH_RPC,
        cell_step_km=400.0,
        max_grid_axis=2,
        page_size=2,
        max_tile_concurrency=2,
        result_threshold=20,
        collect_deep_details=False,
        stop_check=_stop_after_first_cat,
    )
    assert summary_part1.stopped_early is True
    assert len(summary_part1.outcomes) == 1
    assert summary_part1.outcomes[0].category_id == "CAT027"

    # Run 2: Resume cleanly -> AL CAT027 tasks skipped via checkpoint, AL CAT029 + AK CAT027 + AK CAT029 execute
    summary_part2 = await execute_full_google_maps_pipeline(
        session,
        run_id="run-seq-e2e",
        registry=registry,
        settings=settings,
        raw_store=raw_store,
        country_sequence=("US",),
        state_codes_by_country={"US": ["AL", "AK"]},
        category_ids=["CAT027", "CAT029"],
        max_subcategories_per_category=1,
        mode=CollectionMode.SEARCH_RPC,
        cell_step_km=400.0,
        max_grid_axis=2,
        page_size=2,
        max_tile_concurrency=2,
        result_threshold=20,
        collect_deep_details=False,
    )
    assert summary_part2.stopped_early is False
    assert summary_part2.states_processed == ("US-AL", "US-AK")
    # First outcome on resume (AL CAT027) had all tasks skipped cleanly via checkpoint
    assert summary_part2.outcomes[0].skipped_resumed_tasks == summary_part2.outcomes[0].total_tasks
    assert [
        (o.state_code, o.category_id) for o in summary_part2.outcomes
    ] == [
        ("AL", "CAT027"),
        ("AL", "CAT029"),
        ("AK", "CAT027"),
        ("AK", "CAT029"),
    ]

    # Verify zero-result & parser-failure distinction + DLQ preservation
    tasks = list(
        session.scalars(
            select(GoogleMapsScrapeTask).where(GoogleMapsScrapeTask.run_id == "run-seq-e2e")
        ).all()
    )
    assert any(t.status == "completed_zero_results" and t.zero_result_flag for t in tasks)
    assert any(
        t.status == "failed" and t.error_type == "GoogleMapsParseError" for t in tasks
    )
    dlq_rows = list(session.scalars(select(DeadLetterRecord)).all())
    assert any(d.error_type == "GoogleMapsParseError" for d in dlq_rows)

    # Verify RawObservations & DiscoveredBusinesses preserved without tile folders
    assert len(list(session.scalars(select(RawObservation)).all())) >= 2
    assert len(list(session.scalars(select(GoogleMapsDiscoveredBusiness)).all())) >= 2
    assert len(list(session.scalars(select(GoogleMapsGeoTile)).all())) >= 2
    assert not any("tile" in p.name.lower() for p in (tmp_path / "raw").rglob("*") if p.is_dir())

    # Verify FastAPI Progress & Country->State->Category Storage APIs omit tiles
    app = create_app(settings)

    def _override_db():
        s = factory()
        try:
            yield s
        finally:
            s.close()

    app.dependency_overrides[get_db_session] = _override_db
    client = TestClient(app)

    prog = client.get("/api/v1/google-maps/runs/run-seq-e2e/progress")
    assert prog.status_code == 200
    p_json = prog.json()
    assert p_json["countries"][0]["country_code"] == "US"
    assert p_json["countries"][0]["completed_states"] >= 1

    stor = client.get("/api/v1/google-maps/storage", params={"run_id": "run-seq-e2e"})
    assert stor.status_code == 200
    s_json = stor.json()
    assert s_json["total_businesses"] >= 2
    serialized_tree = json.dumps(s_json["countries"]).lower()
    assert "tile" not in serialized_tree
    assert s_json["countries"][0]["country_name"] == "USA"


async def test_adaptive_subdivision_depth_limit_reached_and_occurrence_preservation(
    sqlite_factory_and_session,
    tmp_path: Path,
) -> None:
    factory, session = sqlite_factory_and_session

    # 1. Verify direct quadtree subdivision on compact (MX-AGU) & large/multipolygon (US-AK)
    root_agu = generate_state_tiles("MX", "AGU", cell_step_km=120.0, max_grid_axis=4)[0]
    assert root_agu.depth == 0
    children_agu = subdivide_geo_tile(root_agu)
    assert len(children_agu) == 4
    assert all(c.parent_tile_id == root_agu.tile_id and c.depth == 1 for c in children_agu)

    # 2. High-density tile triggering threshold=1 up to max_subdivision_depth=1 -> leaf hits limit_reached
    duplicate_entry = build_rpc_place_entry(
        name="Dense Overlapping Hospital",
        ftid="0x8889:0x9911",
        place_id="pid_dense_overlap_001",
        street_address="900 Central Ave, Providence, RI 02903",
        latitude=41.82,
        longitude=-71.41,
        categories=["Hospital"],
    )
    transport = httpx.MockTransport(
        lambda _req: httpx.Response(200, text=build_rpc_response_text([duplicate_entry]))
    )
    registry = SourceRegistryService()
    registry.register_connector(
        GOOGLE_MAPS_METADATA,
        lambda: GoogleMapsConnector(http_transport=transport),
    )
    registry.sync_to_database(
        session,
        GOOGLE_MAPS_SOURCE_KEY,
        approved_policy=True,
        allow_live_collection=True,
    )
    session.commit()

    settings = PlatformSettings(
        environment="test",
        google_maps_collection_mode="search_rpc",
        google_maps_max_subdivision_depth=1,
        google_maps_result_threshold=1,
    )
    summary = await execute_full_google_maps_pipeline(
        session,
        run_id="run-subdiv-e2e",
        registry=registry,
        settings=settings,
        raw_store=GoogleMapsRawStore(raw_root=tmp_path / "raw_sub"),
        country_sequence=("US",),
        state_codes_by_country={"US": ["RI"]},
        category_ids=["CAT027"],
        include_subcategories=False,
        mode=CollectionMode.SEARCH_RPC,
        cell_step_km=200.0,
        max_grid_axis=1,
        page_size=2,
        max_pages_per_task=1,
        max_tile_concurrency=2,
        result_threshold=1,
        max_subdivision_depth=1,
        collect_deep_details=False,
    )
    assert summary.limit_reached_tasks == 4
    assert summary.total_businesses_discovered == 5

    # All occurrences from overlapping parent + child tiles stay preserved cleanly per task_id
    biz_rows = list(
        session.scalars(
            select(GoogleMapsDiscoveredBusiness).where(
                GoogleMapsDiscoveredBusiness.run_id == "run-subdiv-e2e"
            )
        ).all()
    )
    assert len(biz_rows) == 5

    app = create_app(settings)

    def _override_db():
        s = factory()
        try:
            yield s
        finally:
            s.close()

    app.dependency_overrides[get_db_session] = _override_db
    with TestClient(app) as client:
        p = client.get("/api/v1/google-maps/runs/run-subdiv-e2e/progress")
        assert p.status_code == 200
        cat_prog = p.json()["countries"][0]["states"][0]["categories"][0]
        assert cat_prog["limit_reached_tasks"] == 4
        assert cat_prog["total_tasks"] == 5

    # Verify parent marked subdivided, 4 child tiles registered, and child checkpoints persisted
    tasks_sub = list(
        session.scalars(
            select(GoogleMapsScrapeTask).where(GoogleMapsScrapeTask.run_id == "run-subdiv-e2e")
        ).all()
    )
    parent_tasks = [t for t in tasks_sub if (t.response_metadata_json or {}).get("subdivided")]
    child_tasks = [t for t in tasks_sub if t.status == "limit_reached"]
    assert len(parent_tasks) == 1
    assert parent_tasks[0].response_metadata_json["child_tiles_count"] == 4
    assert len(child_tasks) == 4
    child_tile_ids = [c.tile_id for c in child_tasks]
    child_geo_rows = list(
        session.scalars(
            select(GoogleMapsGeoTile).where(GoogleMapsGeoTile.tile_id.in_(child_tile_ids))
        ).all()
    )
    assert len(child_geo_rows) == 4
    assert all((g.metadata_json or {}).get("parent_tile_id") == parent_tasks[0].tile_id for g in child_geo_rows)
    child_cps = list(
        session.scalars(
            select(CollectionCheckpoint).where(
                CollectionCheckpoint.job_key.like("run-subdiv-e2e:%"),
                CollectionCheckpoint.tile_id.in_(child_tile_ids),
            )
        ).all()
    )
    assert len(child_cps) == 4 and all(cp.status == "completed" for cp in child_cps)

    # Re-run with same run_id -> parent + all 4 child limit_reached tasks skip cleanly via checkpoint
    call_count_before = {"calls": 0}

    def _counting_handler(req: httpx.Request) -> httpx.Response:
        call_count_before["calls"] += 1
        return transport.handler(req)  # type: ignore[arg-type,return-value]

    resumed_reg = SourceRegistryService()
    resumed_reg.register_connector(
        GOOGLE_MAPS_METADATA,
        lambda: GoogleMapsConnector(http_transport=httpx.MockTransport(_counting_handler)),
    )
    summary_resumed = await execute_full_google_maps_pipeline(
        session,
        run_id="run-subdiv-e2e",
        registry=resumed_reg,
        settings=settings,
        raw_store=GoogleMapsRawStore(raw_root=tmp_path / "raw_sub"),
        country_sequence=("US",),
        state_codes_by_country={"US": ["RI"]},
        category_ids=["CAT027"],
        include_subcategories=False,
        mode=CollectionMode.SEARCH_RPC,
        cell_step_km=200.0,
        max_grid_axis=1,
        page_size=2,
        max_pages_per_task=1,
        max_tile_concurrency=2,
        result_threshold=1,
        max_subdivision_depth=1,
        collect_deep_details=False,
    )
    assert call_count_before["calls"] == 0
    assert summary_resumed.outcomes[0].skipped_resumed_tasks == 5


async def test_retry_telemetry_accuracy_and_dashboard_progress(
    sqlite_factory_and_session,
    tmp_path: Path,
) -> None:
    """Verify retry_count and dashboard retried_tasks count ONLY actual scheduled retries."""
    factory, session = sqlite_factory_and_session
    seen_counts: dict[str, int] = {}

    def _retry_transport(request: httpx.Request) -> httpx.Response:
        text_q = request.url.params.get("q", "")
        pb = request.url.params.get("pb", "")
        lat_m = re.search(r"!3d([-\d.]+)", pb)
        lat = float(lat_m.group(1)) if lat_m else 0.0
        key = f"{text_q}|{pb}"
        seen_counts[key] = seen_counts.get(key, 0) + 1
        attempt_idx = seen_counts[key]

        # 1) CAT029 Dental: first-attempt success (retry_count == 0)
        if "Dental" in text_q:
            return httpx.Response(
                200,
                text=build_rpc_response_text(
                    [
                        build_rpc_place_entry(
                            name="Alaska First-Attempt Dental",
                            ftid="0x8889:0x202",
                            place_id="pid_ak_first_ok",
                            street_address="20 Arctic Way, AK",
                            latitude=lat,
                            longitude=-149.9,
                        )
                    ]
                ),
            )
        # 2) CAT027 Healthcare providers northern tile (lat > 63): 1 transient 503 then success (retry_count == 1)
        if "Healthcare providers" in text_q and lat > 63:
            if attempt_idx == 1:
                return httpx.Response(503, text="transient overload")
            return httpx.Response(
                200,
                text=build_rpc_response_text(
                    [
                        build_rpc_place_entry(
                            name="Alaska Retry Success Clinic",
                            ftid="0x8889:0x101",
                            place_id="pid_ak_retry_ok",
                            street_address="10 Arctic Way, AK",
                            latitude=lat,
                            longitude=-149.9,
                        )
                    ]
                ),
            )
        # 3) CAT027 Healthcare providers southern tile (lat <= 63): persistent 503 exhausting max_retries=2 (retry_count == 2, failed)
        if "Healthcare providers" in text_q and lat <= 63:
            return httpx.Response(503, text="persistent upstream 503")
        # 4) CAT027 Home health northern tile (lat > 63): first-attempt parse failure (retry_count == 0, failed)
        if "home health care" in text_q.lower() and lat > 63:
            return httpx.Response(200, text=")]}'\n[[null, [\"meta\", {\"bad\": true}]]]")
        # 5) CAT027 Home health southern tile (lat <= 63): first-attempt empty zero-results (retry_count == 0)
        return httpx.Response(200, text=")]}'\n[[null, [\"meta\"]]]")

    registry = SourceRegistryService()
    registry.register_connector(
        GOOGLE_MAPS_METADATA,
        lambda: GoogleMapsConnector(http_transport=httpx.MockTransport(_retry_transport)),
    )
    registry.sync_to_database(
        session,
        GOOGLE_MAPS_SOURCE_KEY,
        approved_policy=True,
        allow_live_collection=True,
    )
    session.commit()

    settings = PlatformSettings(
        environment="test",
        google_maps_collection_mode="search_rpc",
        google_maps_max_retries=2,
        google_maps_result_threshold=20,
        google_maps_max_subdivision_depth=2,
    )
    await execute_full_google_maps_pipeline(
        session,
        run_id="run-retry-audit",
        registry=registry,
        settings=settings,
        raw_store=GoogleMapsRawStore(raw_root=tmp_path / "raw_retry"),
        country_sequence=("US",),
        state_codes_by_country={"US": ["AK"]},
        category_ids=["CAT027", "CAT029"],
        max_subcategories_per_category=1,
        mode=CollectionMode.SEARCH_RPC,
        cell_step_km=600.0,
        max_grid_axis=2,
        page_size=5,
        max_pages_per_task=1,
        max_task_retries=2,
        collect_deep_details=False,
    )

    tasks = list(
        session.scalars(
            select(GoogleMapsScrapeTask).where(GoogleMapsScrapeTask.run_id == "run-retry-audit")
        ).all()
    )
    cat27_tasks = [t for t in tasks if t.category_id == "CAT027"]
    cat29_tasks = [t for t in tasks if t.category_id == "CAT029"]

    first_ok_tasks = [t for t in cat29_tasks if t.status == "completed"]
    retry_ok_tasks = [t for t in cat27_tasks if t.status == "completed"]
    zero_tasks = [t for t in cat27_tasks if t.status == "completed_zero_results"]
    parse_failed_tasks = [
        t for t in cat27_tasks if t.status == "failed" and t.error_type == "GoogleMapsParseError"
    ]
    exhausted_tasks = [
        t for t in cat27_tasks if t.status == "failed" and t.error_type == "ConnectorError"
    ]

    assert len(first_ok_tasks) >= 1 and all(t.retry_count == 0 for t in first_ok_tasks)
    assert len(retry_ok_tasks) >= 1 and all(t.retry_count == 1 for t in retry_ok_tasks)
    assert len(zero_tasks) >= 1 and all(t.retry_count == 0 for t in zero_tasks)
    assert len(parse_failed_tasks) >= 1 and all(t.retry_count == 0 for t in parse_failed_tasks)
    assert len(exhausted_tasks) >= 1 and all(t.retry_count == 2 for t in exhausted_tasks)

    app = create_app(settings)

    def _override_db():
        s = factory()
        try:
            yield s
        finally:
            s.close()

    app.dependency_overrides[get_db_session] = _override_db
    with TestClient(app) as client:
        prog = client.get("/api/v1/google-maps/runs/run-retry-audit/progress")
        assert prog.status_code == 200
        cats_by_id = {c["category_id"]: c for c in prog.json()["countries"][0]["states"][0]["categories"]}
        assert cats_by_id["CAT029"]["retried_tasks"] == 0
        assert cats_by_id["CAT029"]["successful_tasks"] == len(first_ok_tasks)
        cat27 = cats_by_id["CAT027"]
        assert cat27["successful_tasks"] == len(retry_ok_tasks)
        assert cat27["zero_result_tasks"] == len(zero_tasks)
        assert cat27["failed_tasks"] == len(parse_failed_tasks) + len(exhausted_tasks)
        # retried_tasks includes ONLY transient-retried tasks (retry_count > 0), NOT first-attempt parse failures!
        assert cat27["retried_tasks"] == len(retry_ok_tasks) + len(exhausted_tasks)
        assert cat27["limit_reached_tasks"] == 0
