"""Stage 3 Temporal workflow interface: Entity Resolution and Deduplication."""

from __future__ import annotations

from temporalio import workflow

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName


@workflow.defn(name=StageName.STAGE_3_RESOLUTION.value)
class Stage3ResolutionWorkflow:
    """Orchestrates Stage 3 entity resolution on its dedicated task queue."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        return await run_stage_workflow_body(
            payload,
            stage=StageName.STAGE_3_RESOLUTION,
            stage_label="Stage 3 Entity Resolution",
        )
