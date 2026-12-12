"""Stage 2 Temporal workflow interface: Company Enrichment and AI Intelligence."""

from __future__ import annotations

from temporalio import workflow

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName


@workflow.defn(name=StageName.STAGE_2_ENRICHMENT.value)
class Stage2EnrichmentWorkflow:
    """Orchestrates Stage 2 company website enrichment on its dedicated task queue."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        return await run_stage_workflow_body(
            payload,
            stage=StageName.STAGE_2_ENRICHMENT,
            stage_label="Stage 2 Company Enrichment",
        )
