"""Pure activity input planning; preserves historical scheduling parameters."""
from dataclasses import dataclass
from typing import Any


def registry_activity_config(config: dict[str, Any], source_name: str, default_mode: str) -> dict[str, Any]:
    """Build a registry activity input without mutating its caller's configuration."""
    source_cfg = dict(config.get(source_name, {"mode": default_mode}))
    source_cfg.setdefault("mode", default_mode)
    if config.get("scope_id"):
        source_cfg["scope_id"] = config["scope_id"]
    if "data_count" in config and "limit" not in source_cfg:
        source_cfg["limit"] = config["data_count"]
    if source_name == "sec_edgar" and "sec_default_mode" in config and "mode" not in config.get(source_name, {}):
        source_cfg["mode"] = config["sec_default_mode"]
    if source_name == "fdic" and "fdic_default_source" in config and "source" not in source_cfg:
        source_cfg["source"] = config["fdic_default_source"]
    return source_cfg

@dataclass(frozen=True)
class GeospatialPlan:
    tile_config: dict[str, Any]
    osm_config: dict[str, Any]
    gmaps_categories: list[str]


def build_geospatial_plan(
    config: dict[str, Any],
    geo_defaults: dict[str, Any],
    active_regions: list[str],
    osm_regions: list[str],
    run_gmaps: bool,
    run_osm: bool,
) -> GeospatialPlan:
    """Build the existing collection task arguments without I/O or side effects."""
    # Derive per-task limit from data_count & central defaults
    default_limit = int(geo_defaults.get("default_batch_limit", 50) or 50)
    raw_data_count = config.get("data_count")
    task_slots = (len(active_regions) if run_gmaps else 0) + (len(osm_regions) if run_osm else 0)
    per_task_limit = default_limit
    if raw_data_count is not None:
        try:
            dc_int = int(raw_data_count)
            if dc_int > 0 and task_slots > 0:
                per_task_limit = max(1, min(default_limit, (dc_int + task_slots - 1) // task_slots))
        except (TypeError, ValueError):
            pass

    tile_config = dict(config.get("tile_config") or {})
    tile_config.setdefault("limit", per_task_limit)
    if config.get("dry_run") is not None:
        tile_config.setdefault("dry_run", bool(config["dry_run"]))

    osm_config = dict(config.get("osm_config") or {})
    if config.get("scope_id"):
        tile_config["scope_id"] = config["scope_id"]
        osm_config["scope_id"] = config["scope_id"]
    osm_config.setdefault("limit", per_task_limit)
    if "target_fields" not in osm_config and "fields" not in osm_config and geo_defaults.get("osm_fields"):
        osm_config["target_fields"] = geo_defaults["osm_fields"]
    if "max_chunks_per_field" not in osm_config and geo_defaults.get("osm_max_chunks_per_field"):
        osm_config["max_chunks_per_field"] = geo_defaults["osm_max_chunks_per_field"]
    if config.get("dry_run") is not None:
        osm_config.setdefault("dry_run", bool(config["dry_run"]))

    raw_categories = config.get("categories") or geo_defaults.get("gmaps_categories")
    if raw_categories and isinstance(raw_categories, (list, tuple)) and len(raw_categories) > 1:
        gmaps_categories = [str(c).strip() for c in raw_categories if str(c).strip()]
    else:
        gmaps_categories = [str(config.get("category") or geo_defaults.get("gmaps_category") or "commercial")]

    return GeospatialPlan(tile_config, osm_config, gmaps_categories)
