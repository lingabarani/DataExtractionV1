"""Stage 1 ownership, source receipts, failure paths and offline planning."""
import asyncio
from datetime import date
import logging
from pathlib import Path
import threading
from unittest.mock import Mock

import pytest

from packages.agents.stage_1_discovery.planning import build_geospatial_plan, registry_activity_config
from packages.agents.stage_1_discovery.selection import resolve_registry_sources, resolve_geospatial_sources
from packages.core.exceptions import ConfigurationError
from packages.database.repositories import staging_writer, gmaps_writer, gmaps_checkpoints
from packages.integrations.open_directories.registry import SCRIPTS, build_registry_invocation
from packages.integrations.open_directories import runner
from packages.integrations.openstreetmap.normalization import resolve_osm_region, _build_osm_canonical_rows
from packages.integrations.openstreetmap.planning import generate_state_chunks


def test_stage1_compatibility_exports_have_single_implementation():
    from packages.infrastructure import staging_writer as old_staging
    from packages.scrapers.google_maps import postgres_writer as old_gmaps
    from packages.temporal.activities import gmaps_activities
    from packages.temporal.workflows import w1_registry_workflow, w2_geospatial_workflow
    assert old_staging.bulk_upsert_staging_records is staging_writer.bulk_upsert_staging_records
    assert old_gmaps.upsert_gmaps_places_to_postgres is gmaps_writer.upsert_gmaps_places_to_postgres
    assert gmaps_activities.PgGmapsTileCheckpointStore is gmaps_checkpoints.PgGmapsTileCheckpointStore
    assert w1_registry_workflow.resolve_registry_sources is resolve_registry_sources
    assert w2_geospatial_workflow.resolve_geospatial_sources is resolve_geospatial_sources


def test_scoped_planning_preserves_operator_exclusions_and_activity_contract():
    assert resolve_registry_sources({"registry_sources": True, "sec": False}, ["fdic", "sec_edgar"], ["fdic", "sec_edgar"]) == ["fdic"]
    assert resolve_registry_sources(None, ["fdic"], [], strict=True) == []
    assert resolve_geospatial_sources({"geospatial": True, "gmaps": False}) == ["openstreetmap"]
    cfg = {"scope_id": "r1", "data_count": 7, "fdic_default_source": "fdic", "fdic": {"limit": 3}}
    assert registry_activity_config(cfg, "fdic", "incremental") == {"limit": 3, "mode": "incremental", "scope_id": "r1", "source": "fdic"}
    assert cfg["fdic"] == {"limit": 3}
    result = build_geospatial_plan(cfg, {"default_batch_limit": 20, "gmaps_categories": ["a", "b"]}, ["US-CA"], ["CA", "MX-CMX"], True, True)
    assert result.tile_config == {"limit": 3, "scope_id": "r1"}
    assert result.osm_config == {"limit": 3, "scope_id": "r1"}
    assert result.gmaps_categories == ["a", "b"]


def test_registry_invocation_uses_injected_configuration():
    cfg = {"cms_default_limit": 30, "sec_default_mode": "tickers", "sec_form_types": ["8-K"], "fdic_default_source": "fdic"}
    assert build_registry_invocation("cms_npi", {}, cfg).arguments == ("--limit", "30", "--mode", "incremental")
    assert build_registry_invocation("sec_edgar", {"limit": 2}, cfg).arguments == ("--form-types", "8-K", "--mode", "tickers", "--limit", "2")
    assert build_registry_invocation("fdic", {}, cfg).arguments[1] == "fdic"
    assert build_registry_invocation("usaspending", {}, cfg, today=date(2025, 1, 1)).arguments[1] == "2025"
    with pytest.raises(ConfigurationError):
        build_registry_invocation("../other", {}, cfg)


@pytest.mark.parametrize("payload", [
    {}, {"status": "SUCCESS", "source": "FDIC", "inserted_count": -1, "error_count": 0},
    {"status": "SUCCESS", "source": "OTHER", "inserted_count": 0, "error_count": 0},
    {"status": "SUCCESS", "source": "FDIC", "inserted_count": True, "error_count": 0},
    {"status": "SKIPPED", "source": "FDIC", "inserted_count": 1, "error_count": 0},
    {"status": "SUCCESS", "source": "FDIC"},
])
def test_invalid_registry_receipts_fail_closed(payload):
    with pytest.raises(runner.RegistryResultError):
        runner.validate_receipt(SCRIPTS["fdic"], payload)


def test_invalid_runner_config_fails_closed():
    with pytest.raises(ConfigurationError):
        runner.RegistryProcessConfig(1, float("nan"), 10)
    with pytest.raises(ConfigurationError):
        runner.RegistryProcessConfig(1, 1, 0)


def test_real_child_receipt_scope_and_redaction(tmp_path, monkeypatch):
    script = tmp_path / SCRIPTS["fdic"]
    script.write_text(
        'import os,json\n'
        'assert os.environ.get("DEX_COLLECTION_SCOPE_ID") == "run-123"\n'
        'print("secret-not-for-telemetry")\n'
        'print("ACTIVITY_RESULT_JSON:" + json.dumps({"status":"SUCCESS","source":"FDIC","inserted_count":2,"error_count":0,"reason":"secret-not-for-telemetry"}))\n'
    )
    monkeypatch.setenv("DEX_COLLECTION_SCOPE_ID", "stale")
    heartbeats = []
    result = runner.run_scraper(script.name, [], config=runner.RegistryProcessConfig(10, 0.5, 5),
                               heartbeat=heartbeats.append, scope_id="run-123", scraper_dir=tmp_path)
    assert result["inserted_count"] == 2 and result["stdout_tail"] == "" and result["reason"] is None
    assert len(heartbeats) >= 2
    assert "secret-not-for-telemetry" not in repr(result)


def test_legacy_count_without_receipt_is_not_success(tmp_path):
    (tmp_path / SCRIPTS["fdic"]).write_text('print("Inserted: 5")\n')
    with pytest.raises(runner.RegistryResultError):
        runner.run_scraper(SCRIPTS["fdic"], [], config=runner.RegistryProcessConfig(10, .5, 5),
                           heartbeat=lambda _: None, scraper_dir=tmp_path)


def test_real_child_timeout_and_cancellation(tmp_path):
    (tmp_path / SCRIPTS["fdic"]).write_text("import time\ntime.sleep(30)\n")
    with pytest.raises(TimeoutError):
        runner.run_scraper(SCRIPTS["fdic"], [], config=runner.RegistryProcessConfig(1, .5, 5),
                           heartbeat=lambda _: None, scraper_dir=tmp_path)
    cancel = threading.Event()
    def heartbeat(message):
        if message.startswith("Running"):
            cancel.set()
    with pytest.raises(runner.RegistryExecutionError, match="cancelled"):
        runner.run_scraper(SCRIPTS["fdic"], [], config=runner.RegistryProcessConfig(10, .5, 5),
                           heartbeat=heartbeat, cancel_event=cancel, scraper_dir=tmp_path)


def test_osm_region_normalization_and_plan_have_no_database_dependency():
    us, mx = [("California", "CA")], [("Ciudad de Mexico", "CMX")]
    assert resolve_osm_region("MX-CDMX", us_states=us, mexico_entities=mx) == ("Ciudad de Mexico", "CMX", "Mexico", "MX")
    assert resolve_osm_region("US-CA", us_states=us, mexico_entities=mx)[3] == "US"
    assert resolve_osm_region("XX-invalid", us_states=us, mexico_entities=mx) is None
    assert len(generate_state_chunks("California", {"California": (0., 0., 1., 1.)}, .5)) == 4
    with pytest.raises(ValueError):
        generate_state_chunks("California", {"California": (0., 0., 1., 1.)}, 0)
    rows, locations, links = _build_osm_canonical_rows(
        [{"osm_id": 7, "osm_type": "node", "name": "Clinic", "email": "contact@example.com"},
         {"osm_id": 7, "osm_type": "way", "name": "Clinic"}],
        "California", "CA", "United States", "US", lambda _: None,
    )
    assert {r["id"] for r in rows} == {"osm_node_7", "osm_way_7"}
    assert rows[0]["company_email"] == "contact@example.com" and "email" not in rows[0]
    assert not locations and not links


def test_osm_dry_run_does_not_initialize_collector_or_database():
    from packages.integrations.openstreetmap.collection import collect_openstreetmap
    forbidden = Mock(side_effect=AssertionError("dry run must not use external resources"))
    outcome = asyncio.run(collect_openstreetmap(
        "CA", {"dry_run": True}, geo_cfg={}, act_logger=logging.getLogger(__name__),
        heartbeat=lambda _: None, get_connection=forbidden, release_connection=forbidden,
        collector_factory=forbidden, workspace_dir=Path("."),
        resolve_region=lambda _: ("California", "CA", "United States", "US"),
        plan_chunks=lambda _: [{"chunk_id": "c1"}],
    ))
    assert outcome["mode"] == "dry_run" and outcome["postgres_inserted"] == 0
    forbidden.assert_not_called()


def test_scoped_checkpoint_never_acknowledges_unavailable_db():
    store = gmaps_checkpoints.PgGmapsTileCheckpointStore(lambda: None, lambda _: None, scoped_run_id="r1")
    with pytest.raises(RuntimeError):
        store.load_tiles("US", "CA", "health")
    with pytest.raises(RuntimeError):
        store.upsert_tiles([{"tile_id": "t1"}], "r1")


def test_legacy_osm_checkpoint_import_resolves_to_repository():
    from packages.scrapers.open_map.src.checkpoint import EnterpriseCheckpointManager as legacy
    from packages.database.repositories.osm_checkpoints import EnterpriseCheckpointManager as canonical
    assert legacy is canonical


def test_open_directory_bulk_rejects_unknown_source_and_workflow_credentials(tmp_path):
    from packages.integrations.open_directories.acquisition import AcquisitionContext, durable_bulk_acquisition
    forbidden = Mock(side_effect=AssertionError("no DB or network allowed"))
    ctx = AcquisitionContext(logging.getLogger(__name__), forbidden, forbidden, forbidden)
    with pytest.raises(ConfigurationError, match="Unsupported"):
        durable_bulk_acquisition({"source_id": "unimplemented"}, ctx)
    with pytest.raises(ConfigurationError, match="worker"):
        durable_bulk_acquisition({"source_id": "sec_edgar", "url": "https://example.com",
                                  "dest_path": str(tmp_path / "archive"), "db_dsn": "not-a-real-dsn"}, ctx)
    forbidden.assert_not_called()


def test_open_directory_missing_database_raises_not_success():
    from packages.core.exceptions import DatabaseUnavailableError
    from packages.integrations.open_directories.acquisition import AcquisitionContext
    ctx = AcquisitionContext(logging.getLogger(__name__), lambda _: None, lambda: None, lambda _: None)
    with pytest.raises(DatabaseUnavailableError):
        ctx.require_db()


def test_open_data_and_bulk_workflows_prepare_in_temporal_sandbox():
    from temporalio import workflow
    from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner
    from packages.temporal.workflows.open_data_ingestion_workflow import OpenDataIngestionWorkflow
    from packages.temporal.workflows.durable_bulk_workflow import DurableBulkAcquisitionWorkflow
    async def check():
        for cls in (OpenDataIngestionWorkflow, DurableBulkAcquisitionWorkflow):
            SandboxedWorkflowRunner().prepare_workflow(workflow._Definition.must_from_class(cls))
    asyncio.run(check())


def test_stage_agents_import_does_not_eagerly_load_legacy_supervisor():
    import subprocess
    import sys
    proc = subprocess.run([sys.executable, "-c",
                           "import sys; import packages.agents.stage_1_discovery.selection; "
                           "assert 'packages.supervisor.base_supervisor' not in sys.modules; "
                           "from packages.agents import BaseAgent; assert BaseAgent is not None"],
                          capture_output=True, text=True, timeout=10)
    assert proc.returncode == 0, proc.stderr
