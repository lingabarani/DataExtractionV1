"""Stage 4 Temporal workflow interface: Contact Intelligence and Verification."""

from __future__ import annotations

from temporalio import workflow

from packages.workflows._base import run_stage_workflow_body
from packages.workflows.contracts import StageExecutionInput, StageExecutionResult, StageName


@workflow.defn(name=StageName.STAGE_4_CONTACTS.value)
class Stage4ContactsWorkflow:
    """Orchestrates Stage 4 contact verification on its dedicated task queue."""

    @workflow.run
    async def run(self, payload: StageExecutionInput) -> StageExecutionResult:
        return await run_stage_workflow_body(
            payload,
            stage=StageName.STAGE_4_CONTACTS,
            stage_label="Stage 4 Contact Intelligence",
        )
