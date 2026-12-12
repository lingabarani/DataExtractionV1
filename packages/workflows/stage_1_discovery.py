"""Stage 1 Temporal workflow interface: Multi-Source Business Discovery."""

from __future__ import annotations

from temporalio import workflow

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName


@workflow.defn(name=StageName.STAGE_1_DISCOVERY.value)
class Stage1DiscoveryWorkflow:
    """Orchestrates Stage 1 multi-source discovery on its dedicated task queue."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        return await run_stage_workflow_body(
            payload,
            stage=StageName.STAGE_1_DISCOVERY,
            stage_label="Stage 1 Multi-Source Discovery",
        )
