"""Sandbox-safe shared execution helper for individual Temporal stage workflows."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName
from packages.workflows.logging import log_workflow_event
from packages.workflows.policies import build_stage_retry_policy, get_stage_timeout_policy


async def run_stage_workflow_body(
    payload: StageExecutionInput,
    *,
    stage: StageName,
    stage_label: str,
) -> StageExecutionResult:
    """Dispatch a single stage's activity with bounded timeouts, heartbeats, and retry policy."""
    normalized_input = StageExecutionInput(
        run_id=payload.run_id,
        stage=stage.value,
        tenant_id=payload.tenant_id,
        source_key=payload.source_key,
        country_scope=list(payload.country_scope),
        dry_run=payload.dry_run,
        metadata=dict(payload.metadata),
    )

    timeouts = get_stage_timeout_policy(stage.value)
    max_attempts = int(payload.metadata.get("retry_max_attempts", 3))
    initial_retry_seconds = float(payload.metadata.get("retry_initial_seconds", 1.0))
    start_to_close_seconds = payload.metadata.get("start_to_close_seconds")
    heartbeat_seconds = payload.metadata.get("heartbeat_timeout_seconds")

    start_to_close = (
        timedelta(seconds=float(start_to_close_seconds))
        if start_to_close_seconds is not None
        else timeouts.start_to_close_timeout
    )
    heartbeat_timeout = (
        timedelta(seconds=float(heartbeat_seconds))
        if heartbeat_seconds is not None
        else timeouts.heartbeat_timeout
    )
    retry_policy = build_stage_retry_policy(
        max_attempts=max(1, max_attempts),
        initial_seconds=max(0.1, initial_retry_seconds),
    )

    log_workflow_event(
        f"Starting {stage_label} workflow",
        stage=stage.value,
        run_id=normalized_input.run_id,
        source_key=normalized_input.source_key,
        dry_run=normalized_input.dry_run,
    )

    result: StageExecutionResult = await workflow.execute_activity(
        stage.value,
        normalized_input,
        result_type=StageExecutionResult,
        start_to_close_timeout=start_to_close,
        schedule_to_close_timeout=timeouts.schedule_to_close_timeout,
        heartbeat_timeout=heartbeat_timeout,
        retry_policy=retry_policy,
    )

    log_workflow_event(
        f"Completed {stage_label} workflow",
        stage=stage.value,
        run_id=normalized_input.run_id,
        status=result.status,
        records_processed=result.records_processed,
    )
    return result
