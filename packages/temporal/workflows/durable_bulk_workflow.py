"""
DataExtraction — Durable Bulk Acquisition Workflow
====================================================
Coordinates long-running multi-GB archive downloads & streaming PostgreSQL
ingestions independently of interactive sessions with heartbeats, retries,
and persistent Range checkpoints.
"""

from datetime import timedelta
from typing import Any, Dict

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from packages.temporal.activities.open_data_activities import (
        run_durable_bulk_acquisition_activity,
    )

DURABLE_BULK_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=30),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=10),
    maximum_attempts=5,
)


@workflow.defn(name="DurableBulkAcquisitionWorkflow")
class DurableBulkAcquisitionWorkflow:
    @workflow.run
    async def run(self, args: Dict[str, Any]) -> Dict[str, Any]:
        return await workflow.execute_activity(
            run_durable_bulk_acquisition_activity,
            args=[args],
            start_to_close_timeout=timedelta(hours=6),
            heartbeat_timeout=timedelta(minutes=5),
            retry_policy=DURABLE_BULK_RETRY,
        )
