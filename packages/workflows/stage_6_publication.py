"""Stage 6 Temporal workflow interface: Trusted Master Publication."""

from __future__ import annotations

from temporalio import workflow

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName


@workflow.defn(name=StageName.STAGE_6_PUBLICATION.value)
class Stage6PublicationWorkflow:
    """Orchestrates Stage 6 outbox/manifest publication on its dedicated task queue."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        return await run_stage_workflow_body(
            payload,
            stage=StageName.STAGE_6_PUBLICATION,
            stage_label="Stage 6 Master Publication",
        )
