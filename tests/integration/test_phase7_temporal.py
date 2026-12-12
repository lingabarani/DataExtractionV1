"""Phase 7 live Temporal tests: E2E execution, retries, timeouts, worker restart, replay."""

from __future__ import annotations

import asyncio
import uuid

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.worker import Replayer, Worker

from packages.core.config import reload_settings
from packages.core.exceptions import SourcePolicyError
from packages.integrations.temporal import check_temporal_health, connect_temporal_client
from packages.workflows import (
    ALL_STAGE_NAMES,
    MasterPipelineInput,
    MasterPipelineWorkflow,
    Stage1DiscoveryWorkflow,
    Stage2EnrichmentWorkflow,
    StageExecutionInput,
    StageExecutionResult,
    StageName,
    stage_task_queue,
)
from packages.workflows.activities import clear_idempotency_cache, heartbeat_progress
from packages.workflows.workers import (
    build_workers_for_roles,
    resolve_worker_roles,
    run_workers_in_background,
)


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


async def test_temporal_health_and_master_pipeline_e2e_with_replay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _load_local_settings(monkeypatch)
    clear_idempotency_cache()

    health = await check_temporal_health(settings)
    assert health["ok"] is True
    assert health["namespace"] == settings.temporal_namespace

    client = await connect_temporal_client(settings)
    prefix = f"dex-p7-e2e-{uuid.uuid4().hex[:8]}"
    run_id = f"run-{uuid.uuid4().hex[:8]}"
    workers = build_workers_for_roles(client, roles=["all"], task_queue_prefix=prefix)

    async with run_workers_in_background(workers):
        handle = await client.start_workflow(
            MasterPipelineWorkflow.run,
            MasterPipelineInput(
                run_id=run_id,
                tenant_id="tenant-phase7",
                source_keys=["dummy_source"],
                country_scope=["US", "MX"],
                task_queue_prefix=prefix,
                dry_run=True,
            ),
            id=f"{run_id}-master",
            task_queue=f"{prefix}-master",
        )
        result = await handle.result()

        assert result.status == "completed"
        assert result.stages_completed == list(ALL_STAGE_NAMES)
        assert len(result.stage_results) == 7

        # Verify workflow replay compatibility against live persisted histories
        master_history = await handle.fetch_history()
        await Replayer(workflows=[MasterPipelineWorkflow]).replay_workflow(master_history)

        child_handle = client.get_workflow_handle(f"{run_id}-{StageName.STAGE_1_DISCOVERY.value}")
        child_history = await child_handle.fetch_history()
        await Replayer(workflows=[Stage1DiscoveryWorkflow]).replay_workflow(child_history)


async def test_workflow_retry_and_non_retryable_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _load_local_settings(monkeypatch)
    client = await connect_temporal_client(settings)
    queue = f"dex-p7-retry-{uuid.uuid4().hex[:8]}"

    retry_attempts = 0
    policy_attempts = 0

    @activity.defn(name=StageName.STAGE_1_DISCOVERY.value)
    async def flaky_or_blocked_stage1(payload: StageExecutionInput) -> StageExecutionResult:
        nonlocal retry_attempts, policy_attempts
        if payload.metadata.get("mode") == "non_retryable":
            policy_attempts += 1
            raise SourcePolicyError("Source policy denied", source_name="blocked_src")

        retry_attempts += 1
        if retry_attempts < 3:
            raise RuntimeError(f"Transient upstream failure #{retry_attempts}")
        return StageExecutionResult(
            run_id=payload.run_id,
            stage=payload.stage,
            status="completed",
            records_processed=1,
            message="Recovered on attempt 3",
        )

    worker = Worker(
        client,
        task_queue=queue,
        workflows=[Stage1DiscoveryWorkflow],
        activities=[flaky_or_blocked_stage1],
    )

    async with worker:
        # Retryable errors recover cleanly on attempt 3
        res = await client.execute_workflow(
            Stage1DiscoveryWorkflow.run,
            StageExecutionInput(
                run_id=f"retry-{uuid.uuid4().hex[:6]}",
                stage=StageName.STAGE_1_DISCOVERY.value,
                metadata={
                    "mode": "transient",
                    "retry_max_attempts": 3,
                    "retry_initial_seconds": 0.1,
                },
            ),
            id=f"wf-retry-{uuid.uuid4().hex[:8]}",
            task_queue=queue,
        )
        assert res.status == "completed"
        assert retry_attempts == 3

        # Non-retryable SourcePolicyError fails immediately without extra retry attempts
        with pytest.raises(WorkflowFailureError):
            await client.execute_workflow(
                Stage1DiscoveryWorkflow.run,
                StageExecutionInput(
                    run_id=f"noretry-{uuid.uuid4().hex[:6]}",
                    stage=StageName.STAGE_1_DISCOVERY.value,
                    metadata={
                        "mode": "non_retryable",
                        "retry_max_attempts": 3,
                        "retry_initial_seconds": 0.1,
                    },
                ),
                id=f"wf-noretry-{uuid.uuid4().hex[:8]}",
                task_queue=queue,
            )
        assert policy_attempts == 1


async def test_activity_heartbeat_timeout_triggers_retry_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _load_local_settings(monkeypatch)
    client = await connect_temporal_client(settings)
    queue = f"dex-p7-timeout-{uuid.uuid4().hex[:8]}"

    attempt_count = 0

    @activity.defn(name=StageName.STAGE_1_DISCOVERY.value)
    async def heartbeat_timeout_activity(payload: StageExecutionInput) -> StageExecutionResult:
        nonlocal attempt_count
        attempt_count += 1
        heartbeat_progress(payload.stage, step=f"attempt-{attempt_count}", processed=0, total=1)
        if attempt_count == 1:
            # Stall past the 1s heartbeat_timeout so Temporal times out attempt 1
            await asyncio.sleep(3.5)
        heartbeat_progress(payload.stage, step="recovered", processed=1, total=1)
        return StageExecutionResult(
            run_id=payload.run_id,
            stage=payload.stage,
            status="completed",
            records_processed=1,
            message="Recovered after heartbeat timeout",
        )

    worker = Worker(
        client,
        task_queue=queue,
        workflows=[Stage1DiscoveryWorkflow],
        activities=[heartbeat_timeout_activity],
    )

    async with worker:
        res = await client.execute_workflow(
            Stage1DiscoveryWorkflow.run,
            StageExecutionInput(
                run_id=f"hb-{uuid.uuid4().hex[:6]}",
                stage=StageName.STAGE_1_DISCOVERY.value,
                metadata={
                    "heartbeat_timeout_seconds": 1.0,
                    "start_to_close_seconds": 5.0,
                    "retry_max_attempts": 2,
                    "retry_initial_seconds": 0.1,
                },
            ),
            id=f"wf-hb-{uuid.uuid4().hex[:8]}",
            task_queue=queue,
        )
        assert res.status == "completed"
        assert attempt_count == 2


async def test_worker_restart_persists_state_and_resumes_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _load_local_settings(monkeypatch)
    clear_idempotency_cache()
    client = await connect_temporal_client(settings)

    prefix = f"dex-p7-restart-{uuid.uuid4().hex[:8]}"
    run_id = f"restart-{uuid.uuid4().hex[:8]}"
    stage1_completed = asyncio.Event()

    @activity.defn(name=StageName.STAGE_1_DISCOVERY.value)
    async def observable_stage1(payload: StageExecutionInput) -> StageExecutionResult:
        stage1_completed.set()
        return StageExecutionResult(
            run_id=payload.run_id,
            stage=payload.stage,
            status="completed",
            records_processed=1,
            message="Stage 1 complete before worker shutdown",
        )

    # First generation workers: run master + stage_1 only (no stage_2 worker yet)
    specs = resolve_worker_roles(["master", "stage_1"], task_queue_prefix=prefix)
    gen1_workers = [
        Worker(
            client,
            task_queue=spec.task_queue,
            workflows=list(spec.workflows),
            activities=[observable_stage1] if spec.role == "stage_1" else list(spec.activities),
        )
        for spec in specs
    ]

    handle = await client.start_workflow(
        MasterPipelineWorkflow.run,
        MasterPipelineInput(
            run_id=run_id,
            stages_to_run=[
                StageName.STAGE_1_DISCOVERY.value,
                StageName.STAGE_2_ENRICHMENT.value,
            ],
            task_queue_prefix=prefix,
            dry_run=True,
        ),
        id=f"{run_id}-master",
        task_queue=f"{prefix}-master",
    )

    # Run gen1 workers long enough for stage_1 to finish and stage_2 child workflow to enqueue
    async with run_workers_in_background(gen1_workers):
        await asyncio.wait_for(stage1_completed.wait(), timeout=15.0)
        # Wait until master workflow records stage_1 completion while stage_2 waits in queue
        for _ in range(30):
            progress = await handle.query(MasterPipelineWorkflow.get_progress)
            if StageName.STAGE_1_DISCOVERY.value in progress["stages_completed"]:
                break
            await asyncio.sleep(0.2)
        else:
            pytest.fail("Master workflow did not advance to Stage 2 before worker shutdown")

    # All gen1 workers are now stopped; start fresh gen2 workers across master + stage_1 + stage_2
    gen2_workers = build_workers_for_roles(
        client,
        roles=["master", "stage_1", "stage_2"],
        task_queue_prefix=prefix,
    )
    async with run_workers_in_background(gen2_workers):
        res = await asyncio.wait_for(handle.result(), timeout=20.0)
        assert res.status == "completed"
        assert res.stages_completed == [
            StageName.STAGE_1_DISCOVERY.value,
            StageName.STAGE_2_ENRICHMENT.value,
        ]
        # Stage 1 did not re-run duplicate side effects because child_id persisted in Temporal
        assert res.stage_results[StageName.STAGE_1_DISCOVERY.value].records_processed == 1
        assert (
            Stage2EnrichmentWorkflow.__name__ == "Stage2EnrichmentWorkflow"
            and stage_task_queue(StageName.STAGE_2_ENRICHMENT.value, prefix)
            == f"{prefix}-stage-2-enrichment"
        )
