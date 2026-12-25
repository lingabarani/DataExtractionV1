"""Scoped Stage 1–3 contracts and failure behavior without external services."""
from __future__ import annotations

from unittest.mock import AsyncMock, patch
import asyncio

import pytest
from temporalio import workflow
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

from packages.agents.stage_3_identity import candidate_budget, compute_candidates, prepare_records
from packages.database.repositories.pipeline_runs import scope_predicate, record_membership, STAGING_TABLE
from packages.temporal.workflows.w1_registry_workflow import resolve_registry_sources, Agent1RegistryWorkflow
from packages.temporal.workflows.w2_geospatial_workflow import resolve_geospatial_sources, Agent2GeospatialWorkflow
from packages.temporal.workflows.w3_identity_workflow import Agent3IdentityWorkflow
from packages.temporal.workflows.w8_website_intelligence_workflow import Agent8WebsiteIntelligenceWorkflow
from packages.temporal.workflows.master_orchestrator import MasterOrchestrator
from packages.api.routers.orchestration_router import _normalize_saga_status_for_ui, StartSagaRequest


def test_no_source_expansion_of_explicit_empty_configuration():
    assert resolve_registry_sources("registry_sources", ["fdic"], []) == []
    assert resolve_geospatial_sources("geospatial", configured_defaults=[]) == []
    assert resolve_registry_sources({"registry_sources": True, "fdic": False}, ["fdic", "sec_edgar"]) == ["sec_edgar"]
    assert resolve_geospatial_sources({"geospatial": True, "gmaps": False}) == ["openstreetmap"]


def test_scope_sql_is_parameterized_and_forbids_other_tables():
    sql, params = scope_predicate(STAGING_TABLE, "x' OR true --")
    assert "%s" in sql and "OR true" not in sql and params == ("x' OR true --",)
    with pytest.raises(ValueError):
        scope_predicate("public.companies", "run")
    with pytest.raises(ValueError):
        record_membership(None, "", "FDIC", ["a"])


def test_country_and_tax_format_not_verification():
    records, counts = prepare_records([
        {"id": "a", "name": "Example LLC", "country": "United States", "ein": "00-0000000"},
        {"id": "b", "name": "Example LLC", "country": "México", "rfc": "XAXX010101000"},
        {"id": "c", "name": "Unknown", "country": None},
    ])
    assert [r["country_key"] for r in records] == ["US", "MX"]
    assert counts["ineligible"] == 1
    assert records[0]["statutory_tax_id"] is None
    assert candidate_budget(records) == 0
    assert compute_candidates(records, threshold=.7, max_pairs=1)[0] == []


def test_dense_block_fails_before_splink():
    rows, _ = prepare_records([{"id": str(i), "name": "Shared Name", "country": "US", "domain": "shared.example"} for i in range(1000)])
    assert candidate_budget(rows) == 499500
    with pytest.raises(ValueError, match="budget"):
        compute_candidates(rows, threshold=.7, max_pairs=1000, linker_factory=lambda: pytest.fail("must not run"))


def test_candidate_is_not_a_merge_and_wrong_id_fails():
    rows, _ = prepare_records([{"id": i, "name": "Example", "country": "US", "domain": "example.com"} for i in ("a","b")])
    class Linker:
        def link_records(self, records, **kwargs):
            return [{"source_id": "b", "target_id": "a", "match_probability": .99}]
    matches, estimate = compute_candidates(rows, threshold=.7, max_pairs=1, linker_factory=Linker)
    assert estimate == 1
    assert matches == [{"left_id": "a", "right_id": "b", "probability": .99, "country": "US", "decision": "CANDIDATE_ONLY"}]
    class Invalid:
        def link_records(self, records, **kwargs):
            return [{"source_id": "outsider", "target_id": "a", "match_probability": .99}]
    with pytest.raises(ValueError, match="Invalid"):
        compute_candidates(rows, threshold=.7, max_pairs=1, linker_factory=Invalid)


def test_required_identity_failure_blocks_next_step():
    async def exercise():
        with patch("temporalio.workflow.logger"), patch("temporalio.workflow.patched", return_value=True),              patch("temporalio.workflow.wait_condition", new=AsyncMock()),              patch("temporalio.workflow.execute_activity", new=AsyncMock(return_value={"status": "FAILED"})) as execute:
            outcome = await Agent3IdentityWorkflow().run({})
        assert outcome["status"] == "FAILED"
        assert execute.await_count == 1
    asyncio.run(exercise())


def test_scoped_identity_never_dispatches_legacy_global_activities():
    async def exercise():
        with patch("temporalio.workflow.wait_condition", new=AsyncMock()),              patch("temporalio.workflow.execute_activity", new=AsyncMock(return_value={"status": "PARTIAL"})) as execute:
            outcome = await Agent3IdentityWorkflow().run({"scope_id": "real-run-id", "batch_size": 100})
        assert outcome["status"] == "PARTIAL"
        assert execute.await_count == 1
        assert execute.call_args.kwargs["args"] == ["real-run-id", 100]
        assert execute.call_args.args[0].__name__ == "qualify_scoped_identity_activity"
    asyncio.run(exercise())


def test_partial_ui_status_is_not_promoted_or_imputed():
    result = _normalize_saga_status_for_ui({"status": "PARTIAL", "phase": "PARTIAL", "results": {
        "REGISTRY_INGESTION": {"status": "COMPLETED_WITH_ERRORS"},
        "IDENTITY_RESOLUTION": {"status": "BLOCKED"},
    }})
    assert result["stages"]["REGISTRY_INGESTION"]["status"] == "PARTIAL"
    assert result["stages"]["IDENTITY_RESOLUTION"]["status"] == "BLOCKED"
    assert result["stages"]["WEBSITE_INTELLIGENCE"]["status"] == "PENDING"


@pytest.mark.parametrize("workflow_class", [
    MasterOrchestrator, Agent1RegistryWorkflow, Agent2GeospatialWorkflow,
    Agent3IdentityWorkflow, Agent8WebsiteIntelligenceWorkflow
])
def test_temporal_workflow_sandbox_load(workflow_class):
    async def exercise():
        SandboxedWorkflowRunner().prepare_workflow(workflow._Definition.must_from_class(workflow_class))
    asyncio.run(exercise())


def test_start_payload_bounds():
    with pytest.raises(ValueError):
        StartSagaRequest(data_count=0)
    with pytest.raises(ValueError):
        StartSagaRequest(pipeline_scope="unknown")


def test_master_scoped_path_executes_only_four_children():
    async def exercise():
        results = [{"status":"COMPLETED","organizations_processed":2},
                   {"status":"COMPLETED","postgres_inserted":2},
                   {"status":"PARTIAL","domains_crawled":1},
                   {"status":"PARTIAL","candidate_pairs":1,"organizations_staged":0}]
        from types import SimpleNamespace
        from datetime import datetime, timezone
        with patch("temporalio.workflow.info", return_value=SimpleNamespace(workflow_id="wf",run_id="scope-run")), \
             patch("temporalio.workflow.now", return_value=datetime(2026,1,1,tzinfo=timezone.utc)), \
             patch("temporalio.workflow.logger"), patch("temporalio.workflow.wait_condition", new=AsyncMock()), \
             patch("temporalio.workflow.execute_child_workflow", new=AsyncMock(side_effect=results)) as execute:
            outcome = await MasterOrchestrator().run({"pipeline_scope":"STAGES_1_3","identity_scope_limit":100})
        assert outcome["status"] == "PARTIAL" and outcome["scope_id"] == "scope-run"
        assert execute.await_count == 4
        assert all(call.kwargs["args"][0]["scope_id"] == "scope-run" for call in execute.call_args_list)
        assert execute.call_args_list[-1].kwargs["args"][0]["batch_size"] == 100
    asyncio.run(exercise())


def test_full_pipeline_stops_after_required_identity_failure():
    async def exercise():
        from types import SimpleNamespace
        from datetime import datetime, timezone
        results = [{"status":"COMPLETED"},{"status":"COMPLETED"},{"status":"COMPLETED"},{"status":"FAILED"}]
        with patch("temporalio.workflow.info", return_value=SimpleNamespace(workflow_id="wf",run_id="scope-run")), \
             patch("temporalio.workflow.now", return_value=datetime(2026,1,1,tzinfo=timezone.utc)), \
             patch("temporalio.workflow.patched", return_value=True), \
             patch("temporalio.workflow.logger"), patch("temporalio.workflow.wait_condition", new=AsyncMock()), \
             patch("temporalio.workflow.execute_child_workflow", new=AsyncMock(side_effect=results)) as execute:
            outcome = await MasterOrchestrator().run({})
        assert outcome["status"] == "PARTIAL" and execute.await_count == 4
    asyncio.run(exercise())
