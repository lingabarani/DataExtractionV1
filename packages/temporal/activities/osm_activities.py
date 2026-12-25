"""
DataExtraction — OSM Extraction Activities
===========================================
Temporal activity wrappers for OpenStreetMap / open_map operations.
Executes bounded Overpass queries for US & Mexico regions with incremental
chunk-streaming persistence into:
  - staging_dataextraction.staging_companies (source = 'OPENSTREETMAP')
  - master_dataextraction.locations (osm_place_id + coordinates)
  - master_dataextraction.organization_locations
  - kg_observation / MinIO (with PostgreSQL outbox failover)
"""

import logging
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from temporalio import activity

# Inject open_map and infrastructure paths cleanly
PACKAGES_DIR = Path(__file__).resolve().parents[2]
OSM_PATH = PACKAGES_DIR / "scrapers" / "open_map"
OSM_SRC = OSM_PATH / "src"
INFRA_DIR = PACKAGES_DIR / "infrastructure"

for p in [str(OSM_SRC), str(OSM_PATH), str(INFRA_DIR), str(PACKAGES_DIR)]:
    if p not in sys.path:
        sys.path.insert(0, p)

logger = logging.getLogger("dataextraction.activities.osm")


def _safe_heartbeat(payload: Any) -> None:
    """Safely issues a Temporal heartbeat if running within an activity context."""
    try:
        activity.heartbeat(payload)
    except Exception:
        pass


def _get_activity_logger():
    """Returns the Temporal activity logger if in context, otherwise standard logger."""
    try:
        return activity.logger
    except Exception:
        return logger


from packages.integrations.openstreetmap.normalization import (
    resolve_osm_region,
    _build_osm_canonical_rows,
)


def _resolve_osm_region(region_code: str):
    """Compatibility binding to the collector's authoritative geography reference."""
    from src.osm_state_collector import US_STATES, MEXICO_ENTITIES
    return resolve_osm_region(region_code, us_states=US_STATES, mexico_entities=MEXICO_ENTITIES)


@activity.defn(name="run_osm_state_extraction")
async def run_osm_state_extraction_activity(
    state_code: str,
    config: Optional[Dict[str, Any]] = None,
) -> dict:
    """Adapt the existing activity contract to the Stage 1 OSM integration."""
    from src.osm_state_collector import OSMStateCollector, STATE_BOUNDING_BOXES
    from src.config import default_config
    from packages.integrations.openstreetmap.planning import generate_state_chunks
    from packages.infrastructure.config_manager import config_manager
    from packages.infrastructure.db_connector import get_connection, release_connection
    from packages.integrations.openstreetmap.collection import collect_openstreetmap

    return await collect_openstreetmap(
        state_code, config, geo_cfg=config_manager.get_geospatial_config(),
        act_logger=_get_activity_logger(), heartbeat=_safe_heartbeat,
        get_connection=get_connection, release_connection=release_connection,
        collector_factory=OSMStateCollector, workspace_dir=OSM_PATH,
        resolve_region=_resolve_osm_region,
        plan_chunks=lambda name: generate_state_chunks(name, STATE_BOUNDING_BOXES, default_config.chunk_size_deg),
    )


@activity.defn(name="run_osm_checkpoint_recovery")
async def run_osm_checkpoint_recovery_activity(state_code: str) -> dict:
    """
    Recovers an interrupted OSM extraction from its PostgreSQL checkpoint
    (reclaiming expired worker leases and syncing legacy JSON snapshots).
    """
    _get_activity_logger().info("OSM checkpoint recovery: state=%s", state_code)

    from packages.database.repositories.osm_checkpoints import EnterpriseCheckpointManager

    restored = False
    checkpoint_file = ""
    reclaimed = 0
    try:
        mgr = EnterpriseCheckpointManager(str(OSM_PATH))
        resolved = _resolve_osm_region(state_code)
        if resolved:
            state_name = resolved[0]
            from src.osm_state_collector import FIELDS_TAXONOMY  # type: ignore
            for f_meta in FIELDS_TAXONOMY:
                reclaimed += mgr.reclaim_expired_leases(state_name, f_meta["field"])
        mgr.sync_legacy_json()
        restored = True
        checkpoint_file = str(mgr.legacy_json_path)
    except Exception as e:
        _get_activity_logger().warning("OSM checkpoint recovery notice: %s", e)

    return {
        "state": state_code,
        "checkpoint_restored": restored,
        "reclaimed_leases": reclaimed,
        "resumed_from": checkpoint_file,
        "status": "SUCCESS",
    }


@activity.defn(name="run_osm_circuit_breaker_reset")
async def run_osm_circuit_breaker_reset_activity(state_code: str) -> dict:
    """
    Resets the circuit breaker for Overpass endpoints.
    Called to re-enable failed states or mirrors.
    """
    _get_activity_logger().info("OSM circuit breaker reset: state=%s", state_code)

    from src.circuit_breaker import EndpointCircuitBreaker  # type: ignore
    from src.config import default_config  # type: ignore

    reset_ok = False
    try:
        cb = EndpointCircuitBreaker(list(default_config.fallback_endpoints))
        cb.reset_all()
        reset_ok = True
    except Exception as e:
        _get_activity_logger().warning("OSM circuit breaker reset notice: %s", e)

    return {
        "state": state_code,
        "reset": reset_ok,
        "status": "SUCCESS",
    }
