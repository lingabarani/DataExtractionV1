"""PostgreSQL integration test for atomic cross-worker business reservation concurrency."""

from __future__ import annotations

import os
import uuid
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import text

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps.connector import GOOGLE_MAPS_SOURCE_KEY
from packages.agents.stage_1_discovery.google_maps.geography import prepare_and_persist_state_tiles
from packages.core.config import reload_settings
from packages.database.repositories import GoogleMapsStage1Repository, SourceRegistryRepository
from packages.database.session import reset_engine, session_scope


def test_postgres_atomic_reservation_concurrent_workers() -> None:
    os.environ["DEX_SKIP_DOTENV"] = "false"
    settings = reload_settings()
    reset_engine()
    run_id = f"pg-conc-{uuid.uuid4().hex[:8]}"

    with session_scope(settings) as session:
        sync_builtin_stage1_sources(session, approved_policy=False)
        src_repo = SourceRegistryRepository(session)
        src = src_repo.get_by_key(GOOGLE_MAPS_SOURCE_KEY)
        assert src is not None
        tile_pairs = prepare_and_persist_state_tiles(
            session, country_code="US", state_code="RI", cell_step_km=120.0, max_grid_axis=4
        )
        geo_tile_id = tile_pairs[0][1].id
        tile_id_str = tile_pairs[0][0].tile_id
        repo = GoogleMapsStage1Repository(session)
        task, _ = repo.get_or_create_task(
            run_id=run_id,
            task_key=f"US:RI:CAT001:SUB001:{tile_id_str}",
            source_id=src.id,
            taxonomy_entry_id=None,
            geo_tile_uuid=geo_tile_id,
            country_code="US",
            state_code="RI",
            state_name="Rhode Island",
            category_id="CAT001",
            category_name="Agriculture",
            subcategory_id="SUB001",
            subcategory_name="Agriculture",
            level_3_id=None,
            tile_id=tile_id_str,
            search_query="agriculture",
            search_language="en",
        )
        task_id = task.id
        session.commit()

    # 8 concurrent workers racing to reserve 10 unique place_ids + duplicates under max_businesses=5
    candidates = [f"pg_place_{i % 7}" for i in range(16)]

    def _worker(idx: int) -> bool:
        pid = candidates[idx]
        with session_scope(settings) as worker_sess:
            w_repo = GoogleMapsStage1Repository(worker_sess)
            ok, _res = w_repo.reserve_business_atomically(
                run_id=run_id,
                country_code="US",
                state_code="RI",
                category_id="CAT001",
                place_id=pid,
                cid=None,
                task_id=task_id,
                max_businesses=5,
                scope_key="global",
                worker_id=f"worker-{idx}",
            )
            worker_sess.commit()
            return ok

    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(_worker, range(len(candidates))))

        assert any(results)
        with session_scope(settings) as verify_sess:
            v_repo = GoogleMapsStage1Repository(verify_sess)
            counters = v_repo.get_run_reservation_counters(run_id)
            assert counters["total_reserved"] == 5
            assert counters["unique_places"] == 5

            # Retry an already-reserved place_id should still succeed idempotently
            first_pid = verify_sess.execute(
                text(
                    "SELECT place_id FROM raw_extraction.gmaps_business_reservations "
                    "WHERE run_id = :r LIMIT 1"
                ),
                {"r": run_id},
            ).scalar_one()
            ok_retry, _ = v_repo.reserve_business_atomically(
                run_id=run_id,
                country_code="US",
                state_code="RI",
                category_id="CAT001",
                place_id=str(first_pid),
                cid=None,
                task_id=task_id,
                max_businesses=5,
            )
            assert ok_retry is True
            v_repo.update_reservation_status(
                run_id=run_id,
                category_id="CAT001",
                place_id=str(first_pid),
                status="exported",
            )
            verify_sess.commit()
            counters_after = v_repo.get_run_reservation_counters(run_id)
            assert counters_after["total_reserved"] == 5
            assert counters_after["exported"] == 1
    finally:
        with session_scope(settings) as cleanup_sess:
            cleanup_sess.execute(
                text("DELETE FROM raw_extraction.gmaps_business_reservations WHERE run_id = :r"),
                {"r": run_id},
            )
            cleanup_sess.execute(
                text("DELETE FROM raw_extraction.gmaps_run_budgets WHERE run_id = :r"),
                {"r": run_id},
            )
            cleanup_sess.execute(
                text("DELETE FROM raw_extraction.gmaps_scrape_tasks WHERE run_id = :r"),
                {"r": run_id},
            )
            cleanup_sess.commit()
