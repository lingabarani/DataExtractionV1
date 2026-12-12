"""Stage 5 Temporal workflow interface: Unified Validation and Quality."""

from __future__ import annotations

from temporalio import workflow

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName


@workflow.defn(name=StageName.STAGE_5_VALIDATION.value)
class Stage5ValidationWorkflow:
    """Orchestrates Stage 5 data quality validation on its dedicated task queue."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        return await run_stage_workflow_body(
            payload,
            stage=StageName.STAGE_5_VALIDATION,
            stage_label="Stage 5 Unified Validation",
        )
