"""Live integration test: Alembic 0008, Postgres 2,052-row taxonomy, orchestrated Temporal Stage 1."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest
from sqlalchemy import delete, select
from temporalio.worker import Replayer

from packages.agents.stage_1_discovery.bootstrap import sync_builtin_stage1_sources
from packages.agents.stage_1_discovery.google_maps import (
    GOOGLE_MAPS_SOURCE_KEY,
    GoogleMapsDiscoveryWorkflow,
    GoogleMapsWorkflowInput,
    google_maps_task_queue,
    import_taxonomy_file,
)
from packages.core.config import reload_settings
from packages.database.models import (
    CollectionCheckpoint,
    GoogleMapsDiscoveredBusiness,
    GoogleMapsGeoTile,
    GoogleMapsScrapeTask,
    RawObservation,
)
from packages.database.session import reset_engine, session_scope
from packages.integrations.temporal import connect_temporal_client
from packages.workflows.workers import build_workers_for_roles, run_workers_in_background


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_live_temporal_orchestrated_google_maps_us_mx_workflow(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    client = await connect_temporal_client(settings)

    tag = uuid.uuid4().hex[:8]
    run_id = f"gmaps-live-{tag}"

    try:
        with session_scope(settings) as session:
            sync_builtin_stage1_sources(session, approved_policy=True)
            report = import_taxonomy_file(session)
            assert report.total_rows == 2052
            assert report.main_categories_count == 80

        prefix = f"dex-gm-{tag}"
        workers = build_workers_for_roles(
            client,
            roles=["stage_1_google_maps"],
            task_queue_prefix=prefix,
            settings=settings,
        )
        wf_id = f"gmaps-orch-{tag}"
        async with run_workers_in_background(workers):
            result = await client.execute_workflow(
                GoogleMapsDiscoveryWorkflow.run,
                GoogleMapsWorkflowInput(
                    run_id=run_id,
                    source_key=GOOGLE_MAPS_SOURCE_KEY,
                    mode="fixture",
                    orchestrated=True,
                    country_sequence=["US", "MX"],
                    state_codes_by_country={"US": ["AL", "AK"], "MX": ["CMX"]},
                    category_ids=["CAT010", "CAT027"],
                    max_subcategories_per_category=1,
                    cell_step_km=400.0,
                    max_grid_axis=2,
                    max_tile_concurrency=2,
                    raw_root_override=str(tmp_path / "raw"),
                    strict_fixture_category=False,
                ),
                id=wf_id,
                task_queue=google_maps_task_queue(prefix),
            )

            assert result.completed is True
            assert result.states_completed == ["US-AL", "US-AK", "MX-CMX"]
            assert result.categories_completed == 6
            assert result.records_inserted >= 1

            history = await client.get_workflow_handle(wf_id).fetch_history()
            await Replayer(workflows=[GoogleMapsDiscoveryWorkflow]).replay_workflow(history)

        with session_scope(settings) as session:
            tasks = list(
                session.scalars(
                    select(GoogleMapsScrapeTask).where(GoogleMapsScrapeTask.run_id == run_id)
                ).all()
            )
            assert len(tasks) > 0
            assert all(t.status in {"completed", "completed_zero_results"} for t in tasks)

            tiles = list(
                session.scalars(
                    select(GoogleMapsGeoTile).where(
                        GoogleMapsGeoTile.state_code.in_(["AL", "AK", "CMX"])
                    )
                ).all()
            )
            assert len(tiles) >= 3

            mx_biz = list(
                session.scalars(
                    select(GoogleMapsDiscoveredBusiness).where(
                        GoogleMapsDiscoveredBusiness.run_id == run_id,
                        GoogleMapsDiscoveredBusiness.country_code == "MX",
                    )
                ).all()
            )
            assert len(mx_biz) >= 1
    finally:
        with session_scope(settings) as session:
            session.execute(
                delete(GoogleMapsDiscoveredBusiness).where(
                    GoogleMapsDiscoveredBusiness.run_id == run_id
                )
            )
            session.execute(
                delete(GoogleMapsScrapeTask).where(GoogleMapsScrapeTask.run_id == run_id)
            )
            session.execute(delete(RawObservation).where(RawObservation.run_id == run_id))
            session.execute(
                delete(CollectionCheckpoint).where(
                    CollectionCheckpoint.job_key.like(f"{run_id}:%")
                )
            )
