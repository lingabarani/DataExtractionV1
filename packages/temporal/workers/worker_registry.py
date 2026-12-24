"""
DataExtraction — Worker 1: Official Registry Intelligence
=========================================================
Queue: registry-ingestion-queue
Handles: Agent 1 Official Registry Ingestion activities and workflows.
Run with: python -m packages.temporal.workers.worker_registry
"""

import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

from temporalio.worker import Worker

REPO_ROOT = Path(__file__).resolve().parents[3]
for p in [str(REPO_ROOT), str(REPO_ROOT / "packages"), str(REPO_ROOT / "packages" / "infrastructure")]:
    if p not in sys.path:
        sys.path.insert(0, p)

from packages.temporal.client import get_temporal_client
from packages.temporal.config import QUEUE_REGISTRY, WORKER_MAX_ACTIVITIES
from packages.temporal.activities.federal_activities import (
    run_cms_npi_activity,
    run_sec_edgar_activity,
    run_fdic_activity,
    run_usaspending_activity,
    run_propublica_activity,
    run_sam_gov_activity,
    enrich_gleif_lei_activity,
)
from packages.temporal.activities.open_data_activities import (
    run_sam_gov_extraction_activity,
    run_census_cbp_extraction_activity,
    run_openfda_extraction_activity,
    run_bls_extraction_activity,
    run_bea_extraction_activity,
    run_eia_extraction_activity,
    run_usgs_extraction_activity,
    run_datagov_extraction_activity,
    run_bulk_download_activity,
    run_denue_bulk_ingestion_activity,
    run_mcp_lookup_activity,
    run_mcp_enrichment_activity,
    run_mcp_health_check_activity,
    run_durable_bulk_acquisition_activity,
)
from packages.temporal.activities.pipeline_activities import normalize_batch_activity
from packages.temporal.activities.storage_activities import (
    ingest_kg_observation_activity,
    storage_query_activity,
)
from packages.temporal.workflows.w1_registry_workflow import Agent1RegistryWorkflow
from packages.temporal.workflows.federal_ingestion_workflow import FederalIngestionWorkflow
from packages.temporal.workflows.open_data_ingestion_workflow import OpenDataIngestionWorkflow
from packages.temporal.workflows.durable_bulk_workflow import DurableBulkAcquisitionWorkflow
from packages.temporal.workflows.master_orchestrator import MasterOrchestrator

logging.basicConfig(
    level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")),
    format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
)
logger = logging.getLogger("dataextraction.worker.registry")

TASK_QUEUE = QUEUE_REGISTRY
LEGACY_QUEUE = "federal-ingestion"
MAX_ACTIVITIES = WORKER_MAX_ACTIVITIES.get(QUEUE_REGISTRY, 6)


async def run_worker():
    client = await get_temporal_client()
    logger.info("Starting Worker 1 (Registry Intelligence) on queues: %s, %s", TASK_QUEUE, LEGACY_QUEUE)

    activities = [
        run_cms_npi_activity,
        run_sec_edgar_activity,
        run_fdic_activity,
        run_usaspending_activity,
        run_propublica_activity,
        run_sam_gov_activity,
        enrich_gleif_lei_activity,
        run_sam_gov_extraction_activity,
        run_census_cbp_extraction_activity,
        run_openfda_extraction_activity,
        run_bls_extraction_activity,
        run_bea_extraction_activity,
        run_eia_extraction_activity,
        run_usgs_extraction_activity,
        run_datagov_extraction_activity,
        run_bulk_download_activity,
        run_denue_bulk_ingestion_activity,
        run_mcp_lookup_activity,
        run_mcp_enrichment_activity,
        run_mcp_health_check_activity,
        run_durable_bulk_acquisition_activity,
        normalize_batch_activity,
        ingest_kg_observation_activity,
        storage_query_activity,
    ]
    workflows = [
        MasterOrchestrator,
        Agent1RegistryWorkflow,
        FederalIngestionWorkflow,
        OpenDataIngestionWorkflow,
        DurableBulkAcquisitionWorkflow,
    ]

    primary_worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=workflows,
        activities=activities,
        max_concurrent_activities=MAX_ACTIVITIES,
    )

    legacy_worker = Worker(
        client,
        task_queue=LEGACY_QUEUE,
        workflows=workflows,
        activities=activities,
        max_concurrent_activities=MAX_ACTIVITIES,
    )

    logger.info("Worker 1 is online and polling tasks.")
    await asyncio.gather(primary_worker.run(), legacy_worker.run())


def main():
    try:
        asyncio.run(run_worker())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Worker 1 shutdown requested. Exiting cleanly.")


if __name__ == "__main__":
    main()

