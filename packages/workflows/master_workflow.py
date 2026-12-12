"""Master Temporal pipeline workflow orchestrating Stages 1-7 across dedicated queues."""

from __future__ import annotations

from typing import Any

from temporalio import workflow
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError

from packages.workflows.contracts import (
    ALL_STAGE_NAMES,
    MasterPipelineInput,
    MasterPipelineResult,
    StageExecutionInput,
    StageExecutionResult,
    stage_task_queue,
)
from packages.workflows.logging import log_workflow_event
from packages.workflows.policies import (
    build_child_workflow_retry_policy,
    get_stage_timeout_policy,
)


@workflow.defn(name="master_pipeline")
class MasterPipelineWorkflow:
    """Orchestrates staged B2B pipeline execution across dedicated stage task queues."""

    def __init__(self) -> None:
        self._current_stage: str | None = None
        self._stages_completed: list[str] = []
        self._stage_results: dict[str, StageExecutionResult] = {}
        self._stop_requested: bool = False

    @workflow.signal
    def request_stop(self) -> None:
        """Gracefully halt before advancing to the next pipeline stage."""
        self._stop_requested = True
        log_workflow_event("Stop requested via signal", stage=self._current_stage)

    @workflow.query
    def get_progress(self) -> dict[str, Any]:
        """Expose current stage progression and stop flag to observers."""
        return {
            "current_stage": self._current_stage,
            "stages_completed": list(self._stages_completed),
            "stop_requested": self._stop_requested,
            "total_records_processed": sum(
                res.records_processed for res in self._stage_results.values()
            ),
        }

    @workflow.run
    async def run(self, payload: MasterPipelineInput) -> MasterPipelineResult:
        requested_stages = (
            list(payload.stages_to_run) if payload.stages_to_run else list(ALL_STAGE_NAMES)
        )
        known_stages = set(ALL_STAGE_NAMES)
        unknown = [s for s in requested_stages if s not in known_stages]
        if unknown:
            raise ApplicationError(
                f"Unknown pipeline stage(s): {unknown}",
                type="ValidationError",
                non_retryable=True,
            )

        log_workflow_event(
            "Master pipeline started",
            run_id=payload.run_id,
            stages_count=len(requested_stages),
            dry_run=payload.dry_run,
        )

        final_status = "completed"
        for stage_name in requested_stages:
            if self._stop_requested:
                final_status = "stopped"
                log_workflow_event(
                    "Master pipeline stopped before next stage",
                    run_id=payload.run_id,
                    stage=stage_name,
                )
                break

            self._current_stage = stage_name
            target_queue = stage_task_queue(stage_name, payload.task_queue_prefix)
            timeouts = get_stage_timeout_policy(stage_name)
            source_key = payload.source_keys[0] if len(payload.source_keys) == 1 else None
            child_metadata = {**payload.metadata, "source_keys": list(payload.source_keys)}

            child_input = StageExecutionInput(
                run_id=payload.run_id,
                stage=stage_name,
                tenant_id=payload.tenant_id,
                source_key=source_key,
                country_scope=list(payload.country_scope),
                dry_run=payload.dry_run,
                metadata=child_metadata,
            )

            log_workflow_event(
                "Dispatching child stage workflow",
                run_id=payload.run_id,
                stage=stage_name,
                task_queue=target_queue,
            )

            child_result: StageExecutionResult = await workflow.execute_child_workflow(
                stage_name,
                child_input,
                id=f"{payload.run_id}-{stage_name}",
                task_queue=target_queue,
                result_type=StageExecutionResult,
                execution_timeout=timeouts.workflow_execution_timeout,
                retry_policy=build_child_workflow_retry_policy(),
                id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
            )

            self._stage_results[stage_name] = child_result
            self._stages_completed.append(stage_name)

        self._current_stage = None
        total_records = sum(res.records_processed for res in self._stage_results.values())
        log_workflow_event(
            "Master pipeline finished",
            run_id=payload.run_id,
            status=final_status,
            stages_completed=len(self._stages_completed),
            total_records_processed=total_records,
        )
        return MasterPipelineResult(
            run_id=payload.run_id,
            status=final_status,
            stages_completed=list(self._stages_completed),
            stage_results=dict(self._stage_results),
            total_records_processed=total_records,
        )
