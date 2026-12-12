"""Stage 7 Temporal workflow interface: Search Projection and Serving."""

from __future__ import annotations

from temporalio import workflow

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName


@workflow.defn(name=StageName.STAGE_7_SERVING.value)
class Stage7ServingWorkflow:
    """Orchestrates Stage 7 PostgreSQL search projection updates on its dedicated task queue."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        return await run_stage_workflow_body(
            payload,
            stage=StageName.STAGE_7_SERVING,
            stage_label="Stage 7 Search Projection",
        )
