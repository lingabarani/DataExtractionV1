"""
OneExtraction — Federal & Open Data Temporal Activities
========================================================
Production-grade Temporal activities for executing bulk extractions
across US Federal and Open Data registries (SAM.gov, Census CBP, openFDA,
BLS, BEA, EIA, USGS, Data.gov) with direct OneExtraction PostgreSQL persistence.

Standards:
  - Active heartbeats to prevent Temporal activity timeouts
  - Direct persistence into PostgreSQL `businesses` and `people`
  - Circuit-breaker protected execution and rate limiting
  - Non-destructive `dry_run` support for pipeline simulation
"""

import asyncio
import logging
import sys
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

from temporalio import activity

PACKAGES_DIR = Path(__file__).resolve().parents[2]
ROOT_DIR = PACKAGES_DIR.parent
US_ENRICH_DIR = PACKAGES_DIR / "scrapers" / "us_enrichment"
INFRA_DIR = PACKAGES_DIR / "infrastructure"

for p in [str(ROOT_DIR), str(PACKAGES_DIR), str(US_ENRICH_DIR), str(INFRA_DIR)]:
    if p not in sys.path:
        sys.path.insert(0, p)

logger = logging.getLogger("dataextraction.activities.open_data")


def _safe_heartbeat(msg: str):
    """Safely issues a Temporal heartbeat if running within an activity context."""
    try:
        activity.heartbeat(msg)
    except Exception:
        pass


def _get_activity_logger():
    """Returns the Temporal activity logger if in context, otherwise standard logger."""
    try:
        return activity.logger
    except Exception:
        return logger


def _get_pg_conn():
    """Acquires a PostgreSQL connection from the central pool."""
    try:
        from packages.infrastructure.db_connector import get_connection
        return get_connection()
    except Exception as exc:
        logger.warning("PostgreSQL connection could not be acquired: %s", exc)
        return None


def _release_pg_conn(conn):
    """Releases a PostgreSQL connection back to the pool."""
    if not conn:
        return
    try:
        from packages.infrastructure.db_connector import release_connection
        release_connection(conn)
    except Exception as exc:
        logger.warning("Error releasing PostgreSQL connection: %s", exc)


async def _execute_acquisition(operation, args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import AcquisitionContext
    from packages.core.exceptions import DataExtractionError

    cancelled = threading.Event()

    def ensure_running():
        if cancelled.is_set():
            raise DataExtractionError("Open-directory operation cancelled")

    def heartbeat(message):
        ensure_running()
        _safe_heartbeat(message)

    def acquire():
        ensure_running()
        return _get_pg_conn()

    context = AcquisitionContext(
        logger=_get_activity_logger(), heartbeat=heartbeat,
        acquire=acquire, release=_release_pg_conn,
    )
    # Existing dry-run clients are local input planning, not network requests.
    if args.get("dry_run"):
        return operation(args, context)
    task = asyncio.create_task(asyncio.to_thread(operation, args, context))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        # Stop at the next source heartbeat or connection boundary. Do not
        # acknowledge cancellation until the thread has released its resources.
        cancelled.set()
        try:
            await asyncio.shield(task)
        except Exception:
            pass
        raise


# ── Activity 1: SAM.gov Entity Registry ──────────────────────────────────────

@activity.defn(name="run_sam_gov_extraction")
async def run_sam_gov_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import sam_gov_extraction
    return await _execute_acquisition(sam_gov_extraction, args)


@activity.defn(name="run_census_cbp_extraction")
async def run_census_cbp_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import census_cbp_extraction
    return await _execute_acquisition(census_cbp_extraction, args)


@activity.defn(name="run_openfda_extraction")
async def run_openfda_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import openfda_extraction
    return await _execute_acquisition(openfda_extraction, args)


@activity.defn(name="run_bls_extraction")
async def run_bls_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import bls_extraction
    return await _execute_acquisition(bls_extraction, args)


@activity.defn(name="run_bea_extraction")
async def run_bea_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import bea_extraction
    return await _execute_acquisition(bea_extraction, args)


@activity.defn(name="run_eia_extraction")
async def run_eia_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import eia_extraction
    return await _execute_acquisition(eia_extraction, args)


@activity.defn(name="run_usgs_extraction")
async def run_usgs_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import usgs_extraction
    return await _execute_acquisition(usgs_extraction, args)


@activity.defn(name="run_datagov_extraction")
async def run_datagov_extraction_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import datagov_extraction
    return await _execute_acquisition(datagov_extraction, args)


@activity.defn(name="run_bulk_download")
async def run_bulk_download_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import bulk_download
    return await _execute_acquisition(bulk_download, args)


@activity.defn(name="run_denue_bulk_ingestion")
async def run_denue_bulk_ingestion_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import denue_bulk_ingestion
    return await _execute_acquisition(denue_bulk_ingestion, args)


@activity.defn(name="run_mcp_lookup")
async def run_mcp_lookup_activity(args: dict) -> dict:
    """
    Executes a targeted MCP tool lookup inside a Temporal activity, normalizes
    the response to the canonical raw observation contract, and records DLQ on failure.
    """
    from packages.mcp_integration.client import get_mcp_client_manager
    from packages.mcp_integration.contracts import McpInvocationRequest, normalize_mcp_to_raw_observation

    server_id = str(args["server_id"])
    tool_name = str(args["tool_name"])
    external_id = str(args["external_id"])
    arguments = dict(args.get("arguments") or {})
    tenant_id = str(args.get("tenant_id", "default"))

    if bool(args.get("dry_run", False)):
        return {"server_id": server_id, "tool_name": tool_name, "mode": "dry_run", "status": "SUCCESS"}

    _safe_heartbeat(f"Invoking MCP {server_id}.{tool_name}")
    mgr = get_mcp_client_manager()
    conn = _get_pg_conn()
    try:
        res = await mgr.invoke(
            McpInvocationRequest(
                server_id=server_id,
                tool_name=tool_name,
                arguments=arguments,
                tenant_id=tenant_id,
                actor_id=args.get("actor_id"),
                trace_id=args.get("trace_id"),
            ),
            conn=conn,
        )
        obs = normalize_mcp_to_raw_observation(
            result=res,
            external_id=external_id,
            classification_system=args.get("classification_system"),
            classification_code=args.get("classification_code"),
        )
        return {
            "status": "SUCCESS",
            "server_id": server_id,
            "tool_name": tool_name,
            "trace_id": res.trace_id,
            "latency_ms": res.latency_ms,
            "observation": obs,
        }
    except Exception as exc:
        try:
            from packages.infrastructure.dead_letter_queue import record_dead_letter
            record_dead_letter(
                source_name=f"MCP:{server_id}",
                raw_payload={"tool_name": tool_name, "arguments": arguments, "external_id": external_id},
                error_message=str(exc),
            )
        except Exception:
            pass
        raise
    finally:
        _release_pg_conn(conn)


@activity.defn(name="run_mcp_enrichment")
async def run_mcp_enrichment_activity(args: dict) -> dict:
    """
    Deterministic Stage 2 MCP attribute enrichment activity (does not require an LLM).
    Routes targeted lookups when an approved MCP server is enabled.
    """
    from packages.mcp_integration.acquisition_router import AcquisitionContext, AcquisitionStrategyRouter
    from packages.mcp_integration.contracts import AcquisitionStrategy

    router = AcquisitionStrategyRouter()
    strategy = router.select(
        AcquisitionContext(
            source_id=str(args.get("source_id", "SEC_EDGAR")),
            operation="targeted_lookup",
            estimated_records=1,
            mcp_server_id=args.get("server_id"),
            has_direct_api=bool(args.get("has_direct_api", True)),
        )
    )
    if strategy != AcquisitionStrategy.MCP_TOOL:
        return {"status": "ROUTED_TO_DIRECT_API", "strategy": strategy.value}
    return await run_mcp_lookup_activity(args)


@activity.defn(name="run_mcp_health_check")
async def run_mcp_health_check_activity(args: dict) -> dict:
    """Checks MCP server connectivity and allowlisted tool discovery."""
    from packages.mcp_integration.client import get_mcp_client_manager

    server_id = str(args["server_id"])
    _safe_heartbeat(f"Checking MCP health for {server_id}")
    return await get_mcp_client_manager().check_health(server_id)


# ── Activity 14: Durable Full-Archive Bulk Acquisition + Watermark ──────────

@activity.defn(name="run_durable_bulk_acquisition")
async def run_durable_bulk_acquisition_activity(args: dict) -> dict:
    from packages.integrations.open_directories.acquisition import durable_bulk_acquisition
    return await _execute_acquisition(durable_bulk_acquisition, args)
