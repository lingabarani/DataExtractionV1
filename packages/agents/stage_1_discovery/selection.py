"""Replay-safe Stage 1 source and region selection. Legacy defaults are retained for existing workflow histories."""
from typing import Any, Dict, List, Optional, Sequence

GROUP_SOURCE_ALIASES = {
    "registry_sources",
    "federal",
    "federal_sources",
    "official_registries",
    "all",
    "*",
}

SOURCE_ALIASES = {
    "cms": "cms_npi",
    "npi": "cms_npi",
    "sec": "sec_edgar",
    "edgar": "sec_edgar",
    "fdic_ncua": "fdic",
    "fdic_banks": "fdic",
    "usa_spending": "usaspending",
    "propublica_990": "propublica",
    "sam": "sam_gov",
}


def resolve_registry_sources(
    raw_sources: Any,
    all_supported: List[str],
    configured_defaults: List[str] | None = None,
    *, strict: bool = True,
) -> List[str]:
    """
    Expands UI/API source groups (e.g. 'registry_sources') into concrete
    Agent 1 scraper keys while preserving operator exclusions.
    """
    defaults = [s for s in (configured_defaults if strict and configured_defaults is not None else configured_defaults or all_supported) if s in all_supported]
    if not defaults and not strict:
        defaults = list(all_supported)

    if raw_sources is None:
        return defaults

    if isinstance(raw_sources, dict):
        requested = [str(k).strip().lower() for k, enabled in raw_sources.items() if enabled]
    elif isinstance(raw_sources, str):
        requested = [s.strip().lower() for s in raw_sources.split(",") if s.strip()]
    else:
        requested = [str(s).strip().lower() for s in raw_sources if str(s).strip()]

    excluded = {SOURCE_ALIASES.get(str(k).strip().lower(), str(k).strip().lower())
                for k, enabled in raw_sources.items() if not enabled} if strict and isinstance(raw_sources, dict) else set()
    resolved: List[str] = []
    for item in requested:
        canonical = SOURCE_ALIASES.get(item, item)
        if canonical in GROUP_SOURCE_ALIASES:
            for src in defaults:
                if src not in resolved and src not in excluded:
                    resolved.append(src)
        elif canonical in all_supported and canonical not in resolved and canonical not in excluded:
            resolved.append(canonical)
    return resolved


SUPPORTED_GEOSPATIAL_SOURCES: Sequence[str] = ("google_maps", "openstreetmap")

GEOSPATIAL_SOURCE_ALIASES: Dict[str, str] = {
    "google_maps": "google_maps",
    "gmaps": "google_maps",
    "google_places": "google_maps",
    "maps": "google_maps",
    "openstreetmap": "openstreetmap",
    "osm": "openstreetmap",
    "overpass": "openstreetmap",
}

GEOSPATIAL_GROUP_ALIASES = {"geospatial", "geospatial_sources", "spatial", "both", "all"}


def resolve_geospatial_sources(
    raw_sources: Any,
    all_supported: Sequence[str] = SUPPORTED_GEOSPATIAL_SOURCES,
    configured_defaults: Optional[Sequence[str]] = None,
    *, strict: bool = True,
) -> List[str]:
    """
    Resolves UI/API source selections or aliases into canonical Agent 2 channels.
    Ignores unrelated sources (e.g. 'sec_edgar', 'registry_sources').
    When raw_sources is None, uses configured_defaults or all_supported.
    When an explicit list excluding any geospatial source is given, returns [].
    """
    defaults = [s for s in (configured_defaults if strict and configured_defaults is not None else configured_defaults or all_supported) if s in all_supported]
    if not defaults and not strict:
        defaults = list(all_supported)

    if raw_sources is None:
        return list(defaults)

    if isinstance(raw_sources, dict):
        selected = [k for k, v in raw_sources.items() if v]
    elif isinstance(raw_sources, str):
        selected = [s.strip() for s in raw_sources.split(",") if s.strip()]
    elif isinstance(raw_sources, (list, tuple, set)):
        selected = [str(s).strip() for s in raw_sources if str(s).strip()]
    else:
        return list(defaults)

    excluded = {GEOSPATIAL_SOURCE_ALIASES.get(str(k).lower().replace("-", "_").replace(" ", "_"))
                for k, enabled in raw_sources.items() if not enabled} if strict and isinstance(raw_sources, dict) else set()
    resolved: List[str] = []
    seen = set()
    for item in selected:
        key = item.lower().replace("-", "_").replace(" ", "_")
        if key in GEOSPATIAL_GROUP_ALIASES:
            for src in defaults:
                if src not in seen and src not in excluded:
                    seen.add(src)
                    resolved.append(src)
            continue
        mapped = GEOSPATIAL_SOURCE_ALIASES.get(key)
        if mapped and mapped in all_supported and mapped not in seen and mapped not in excluded:
            seen.add(mapped)
            resolved.append(mapped)

    return resolved


def _resolve_regions_and_states(
    config: Dict[str, Any],
    geo_defaults: Dict[str, Any],
    cancelled_regions: set[str],
) -> tuple[List[str], List[str]]:
    """
    Derives active GMaps regions and OSM two-letter US states from workflow config,
    countries selection, and centralized geospatial_defaults.
    Preserves explicit config['regions'] / config['states'] when supplied.
    """
    us_defaults = list(geo_defaults.get("us_regions") or ["US-CA", "US-TX", "US-NY"])
    mx_defaults = list(geo_defaults.get("mx_regions") or ["MX-CMX", "MX-JAL", "MX-NLE"])

    if "regions" in config and config["regions"] is not None:
        raw_regions = list(config["regions"])
    else:
        raw_countries = config.get("countries") or geo_defaults.get("default_countries") or ["US"]
        raw_regions = []
        for c in raw_countries:
            cu = str(c).strip().upper()
            if cu in ("US", "USA", "UNITED STATES", "GLOBAL"):
                for r in us_defaults:
                    if r not in raw_regions:
                        raw_regions.append(r)
            if cu in ("MX", "MEXICO", "GLOBAL"):
                for r in mx_defaults:
                    if r not in raw_regions:
                        raw_regions.append(r)
        if not raw_regions and not config.get("scope_id"):
            raw_regions = list(us_defaults)

    active_regions = [r for r in raw_regions if str(r).upper() not in cancelled_regions]

    if "states" in config and config["states"] is not None:
        raw_states = list(config["states"])
    else:
        raw_states = []
        for r in active_regions:
            ru = str(r).strip().upper()
            if ru.startswith("US-") and len(ru) > 3:
                st = ru.split("-", 1)[1]
                if st not in raw_states:
                    raw_states.append(st)

    active_states = [
        s for s in raw_states
        if str(s).upper() not in cancelled_regions and f"US-{str(s).upper()}" not in cancelled_regions
    ]
    return active_regions, active_states


def resolve_osm_regions(
    config: Dict[str, Any],
    geo_defaults: Dict[str, Any],
    cancelled_regions: set[str],
    active_regions: Optional[List[str]] = None,
) -> List[str]:
    """
    Resolves OSM target regions covering BOTH US states (two-letter codes)
    and Mexican federal entities (MX-XXX ISO codes).
    Honors explicit config['states'] or config['osm_regions'] when supplied.
    """
    _, us_states = _resolve_regions_and_states(config, geo_defaults, cancelled_regions)
    osm_targets: List[str] = list(us_states)

    if config.get("osm_regions") is not None:
        raw_osm = list(config["osm_regions"])
        return [
            str(r).strip() for r in raw_osm
            if str(r).strip() and str(r).strip().upper() not in cancelled_regions
        ]

    # Add Mexico entities from explicit regions or countries=['MX', 'GLOBAL']
    region_pool = active_regions if active_regions is not None else _resolve_regions_and_states(config, geo_defaults, cancelled_regions)[0]
    for r in region_pool:
        ru = str(r).strip().upper()
        if ru.startswith("MX-") and ru not in cancelled_regions and ru not in osm_targets:
            osm_targets.append(ru)

    return osm_targets
