"""
DataExtraction — PipelineCoordinatorAgent
==========================================
Monitors workflow completion events and automatically triggers downstream
enrichment and deduplication pipelines when upstream extractions finish.

Guards against competing orchestration: If MasterOrchestrationWorkflow is
active or managing the execution, this coordinator yields to the master saga.
"""

import logging
from typing import Any

from packages.agents.base_agent import AgentDecision, BaseAgent
from packages.agents.tools.temporal_tool import list_active_workflows, list_completed_workflows

logger = logging.getLogger("dataextraction.agents.pipeline_coordinator")


class PipelineCoordinatorAgent(BaseAgent):
    """
    Orchestrates automated chaining between extraction workflows and downstream processing.
    Ensures that when a federal or regional extraction completes, the LeadEnrichmentWorkflow
    or deduplication phase is queued safely without duplicate executions.
    """

    def __init__(self, config: dict[str, Any] | None = None):
        super().__init__(name="pipeline-coordinator", config=config or {})
        self._processed_runs: set = set()

    async def observe(self) -> dict[str, Any]:
        """
        Observes completed workflows, currently active workflows, and master orchestrator status.
        """
        completed_federal = await list_completed_workflows("FederalIngestionWorkflow", limit=20)
        completed_gmaps = await list_completed_workflows("GMapsExtractionWorkflow", limit=20)
        active_enrichment = await list_active_workflows("LeadEnrichmentWorkflow")
        active_master = await list_active_workflows("MasterOrchestrator")

        return {
            "completed_federal_ids": [wf["id"] for wf in completed_federal],
            "completed_gmaps_ids": [wf["id"] for wf in completed_gmaps],
            "active_enrichment_count": len(active_enrichment),
            "has_active_master_saga": len(active_master) > 0,
        }

    async def decide(self, observations: dict[str, Any]) -> AgentDecision:
        """
        Determines if any newly completed extraction workflow needs downstream enrichment.
        Yields to MasterOrchestrationWorkflow if active to avoid duplicate execution.
        """
        if observations.get("has_active_master_saga", False):
            return AgentDecision(
                action="noop",
                rationale="MasterOrchestrationWorkflow is managing downstream phases natively.",
                confidence=1.0,
            )

        active_count = observations.get("active_enrichment_count", 0)
        if active_count > 0:
            return AgentDecision(
                action="noop",
                rationale=f"Downstream enrichment already active ({active_count} running).",
                confidence=1.0,
            )

        # Check for untriggered federal extractions
        completed_federal = observations.get("completed_federal_ids", [])
        for wf_id in completed_federal:
            if wf_id not in self._processed_runs:
                self._processed_runs.add(wf_id)
                return AgentDecision(
                    action="start_workflow",
                    workflow_type="LeadEnrichmentWorkflow",
                    workflow_task_queue="data-pipeline",
                    payload={"trigger_source": wf_id, "mode": "incremental"},
                    rationale=f"Triggering lead enrichment for completed federal run: {wf_id}",
                    confidence=0.95,
                    requires_human_approval=self.config.get("require_human_approval", False),
                )

        # Check for untriggered gmaps extractions (only if auto_enrich_scrapes is explicitly enabled)
        completed_gmaps = observations.get("completed_gmaps_ids", [])
        if self.config.get("auto_enrich_scrapes", False):
            for wf_id in completed_gmaps:
                if wf_id not in self._processed_runs:
                    self._processed_runs.add(wf_id)
                    return AgentDecision(
                        action="start_workflow",
                        workflow_type="LeadEnrichmentWorkflow",
                        workflow_task_queue="data-pipeline",
                        payload={"trigger_source": wf_id, "mode": "gmaps_enrichment"},
                        rationale=f"Triggering lead enrichment for completed gmaps run: {wf_id}",
                        confidence=0.95,
                        requires_human_approval=self.config.get("require_human_approval", False),
                    )
        elif completed_gmaps:
            for wf_id in completed_gmaps:
                self._processed_runs.add(wf_id)

        return AgentDecision(
            action="noop",
            rationale="All completed extraction runs have been enriched or already queued.",
            confidence=1.0,
        )
