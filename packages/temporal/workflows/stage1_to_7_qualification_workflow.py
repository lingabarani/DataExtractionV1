"""
DataExtraction — Stage 1-7 Enterprise Qualification Temporal Workflow
=====================================================================
Deterministic Temporal workflow orchestrating Stage 4-7 lifecycle activities
with explicit retry policies, timeouts, and controlled master publication.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List

from temporalio import workflow
from temporalio.common import RetryPolicy


@workflow.defn(name="Stage1To7QualificationWorkflow")
class Stage1To7QualificationWorkflow:
    """Deterministic Temporal workflow for Stage 4-7 qualification & publication."""

    @workflow.run
    async def run(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        run_id = str(payload.get("run_id") or "qual-run")
        pub_version = str(payload.get("publication_version") or "2026.12.24-qual")
        contacts: List[Dict[str, Any]] = list(payload.get("contacts") or [])
        candidates: List[Dict[str, Any]] = list(payload.get("candidates") or [])
        snapshot_dir = str(payload.get("snapshot_dir") or "data/lakehouse_snapshots")

        retry = RetryPolicy(
            initial_interval=timedelta(seconds=1),
            maximum_interval=timedelta(seconds=10),
            maximum_attempts=3,
        )

        s4 = await workflow.execute_activity(
            "run_stage4_contact_verification",
            args=[run_id, contacts],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=retry,
        )

        s5 = await workflow.execute_activity(
            "run_stage5_quality_gate",
            args=[run_id, candidates],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=retry,
        )

        accepted = list(s5.get("accepted") or [])
        s6 = await workflow.execute_activity(
            "run_stage6_controlled_publication",
            args=[run_id, pub_version, accepted, snapshot_dir],
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=retry,
        )

        s7 = await workflow.execute_activity(
            "run_stage7_search_projection_sync",
            args=[run_id, pub_version, accepted],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=retry,
        )

        freshness = await workflow.execute_activity(
            "run_freshness_reprocessing",
            args=[run_id],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=retry,
        )

        return {
            "run_id": run_id,
            "publication_version": pub_version,
            "stage4": {"verified": s4["verified"], "unverified": s4["unverified"]},
            "stage5": {"accepted": s5["accepted_count"], "quarantined": s5["quarantined_count"]},
            "stage6": {"published": s6["published"]},
            "stage7": {"synced": s7["synced"]},
            "freshness_days": freshness["stale_days_threshold"],
        }
