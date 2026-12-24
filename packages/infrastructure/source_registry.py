"""
DataExtraction — Authoritative Unified Runtime Source Registry
==============================================================
Single runtime source registry and fail-closed activation guard aggregating:
  1. `packages/scrapers/us_enrichment/config/sources.py` (`US_SOURCES`)
  2. `services/discovery/.../adapters/connectors/registry.py` (`USA_OPEN_SOURCES`)
  3. `config/mexico_sources.yaml` (default-deny Mexico open-data catalog)

Design constraints:
  - Default-deny: unknown, draft, catalog-only, or disabled sources MUST raise
    `SourceNotFoundError` / `SourceNotEnabledError` before live collection.
  - Preserves each underlying registry's `enabled` flag and approval metadata.
  - Lazy imports keep dependency direction acyclic.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
MEXICO_SOURCES_YAML = REPO_ROOT / "config" / "mexico_sources.yaml"


class SourceRegistryError(PermissionError):
    """Base error for source-registry enforcement failures."""


class SourceNotFoundError(SourceRegistryError):
    """Raised when an acquisition request targets an unregistered source."""


class SourceNotEnabledError(SourceRegistryError):
    """Raised when an acquisition request targets a disabled/unapproved source."""


# Canonical alias map from short API/router trigger names to registry source IDs.
SOURCE_ALIASES: Dict[str, str] = {
    "sec": "SEC_EDGAR",
    "edgar": "SEC_EDGAR",
    "src-us-002": "SEC_EDGAR",
    "sam": "SAM_GOV",
    "src-us-003": "SAM_GOV",
    "usaspending": "USASPENDING",
    "src-us-004": "USASPENDING",
    "propublica": "PROPUBLICA_990",
    "src-us-007": "PROPUBLICA_990",
    "cms": "SRC-US-008",
    "fdic": "SRC-US-010",
    "osm": "OSM_OVERPASS",
    "open_map": "OSM_OVERPASS",
    "openstreetmap": "OSM_OVERPASS",
    "fda": "OPENFDA",
    "openfda": "OPENFDA",
    "src-us-015": "OPENFDA",
    "bls": "BLS",
    "src-us-011": "BLS",
    "bea": "BEA",
    "eia": "EIA",
    "usgs": "USGS",
    "datagov": "DATA_GOV",
    "src-us-001": "DATA_GOV",
    "census": "CENSUS_CBP",
    "src-us-005": "CENSUS_CBP",
    "opencorporates": "OPENCORPORATES",
    "gmaps": "GOOGLE_MAPS_PLACES",
    "google_maps": "GOOGLE_MAPS_PLACES",
    "denue": "MX:denue",
    "denue_bulk": "MX:denue_bulk",
    "siem": "MX:siem",
}

# Discovery inventory IDs superseded by canonical US_SOURCES entries
_DUPLICATE_DISCOVERY_IDS: Dict[str, str] = {
    "SRC-US-001": "DATA_GOV",
    "SRC-US-002": "SEC_EDGAR",
    "SRC-US-003": "SAM_GOV",
    "SRC-US-004": "USASPENDING",
    "SRC-US-005": "CENSUS_CBP",
    "SRC-US-007": "PROPUBLICA_990",
    "SRC-US-011": "BLS",
    "SRC-US-015": "OPENFDA",
}


@dataclass(frozen=True)
class UnifiedSourceEntry:
    source_id: str
    name: str
    country: str
    channel: str  # "api", "file", "scraping", "inventory"
    enabled: bool
    approval_status: str  # "default_deny", "catalog_only", "prohibited_bulk", "existing_adapter_requires_review", "enabled"
    registry_origin: str
    base_url: Optional[str] = None
    requires_key: bool = False
    api_key_env: Optional[str] = None
    rate_limit_rps: Optional[float] = None
    description: str = ""
    approval_reference: Optional[str] = None
    source_classification: str = "business_discovery"


_SOURCE_CLASSIFICATIONS: Dict[str, str] = {
    "CENSUS_CBP": "statistical_reference",
    "BLS": "statistical_reference",
    "BEA": "statistical_reference",
    "EIA": "statistical_reference",
    "USGS": "statistical_reference",
    "MX:banxico_sie": "statistical_reference",
    "MX:sepomex": "statistical_reference",
    "MX:datos_gob": "statistical_reference",
    "USASPENDING": "company_enrichment",
    "PROPUBLICA_990": "company_enrichment",
    "OPENFDA": "compliance_regulatory",
    "MX:sat": "restricted_unsupported",
    "MX:rpc": "restricted_unsupported",
    "OPENCORPORATES": "entity_resolution_reference",
}


def resolve_credential_status(entry: UnifiedSourceEntry) -> Dict[str, object]:
    """
    Checks credential presence without ever returning raw secret values.
    Supports CENSUS_API_KEY / CENSUS_DATA_API_KEY backward compatibility
    and SEC_USER_AGENT explicit config_manager fallback.
    """
    import os

    env_name = entry.api_key_env
    if not env_name:
        return {"credential_env": None, "configured": not entry.requires_key, "masked": None}

    candidates = [env_name]
    if env_name in ("CENSUS_API_KEY", "CENSUS_DATA_API_KEY"):
        candidates = ["CENSUS_API_KEY", "CENSUS_DATA_API_KEY"]

    val = ""
    for cand in candidates:
        v = (os.getenv(cand) or "").strip()
        if v:
            val = v
            break

    if not val and env_name == "SEC_USER_AGENT":
        from packages.infrastructure.config_manager import config_manager
        val = config_manager.get_sec_user_agent()

    if not val:
        return {"credential_env": env_name, "configured": False, "masked": None}
    masked = "****" if len(val) <= 4 else f"****{val[-4:]}"
    if env_name == "SEC_USER_AGENT":
        masked = "CONFIGURED_IDENTITY"
    return {"credential_env": env_name, "configured": True, "masked": masked}


def _load_us_enrichment_sources() -> List[UnifiedSourceEntry]:
    from packages.scrapers.us_enrichment.config.sources import US_SOURCES

    entries: List[UnifiedSourceEntry] = []
    for src in US_SOURCES:
        entries.append(
            UnifiedSourceEntry(
                source_id=src.key,
                name=src.name,
                country="US",
                channel="api",
                enabled=bool(src.enabled),
                approval_status="enabled" if src.enabled else "default_deny",
                registry_origin="packages/scrapers/us_enrichment/config/sources.py",
                base_url=src.base_url,
                requires_key=bool(src.requires_key),
                api_key_env=src.api_key_env,
                rate_limit_rps=src.rate_limit_rps,
                description=src.description,
                source_classification=_SOURCE_CLASSIFICATIONS.get(src.key, "business_discovery"),
            )
        )
    return entries


def _load_discovery_inventory() -> List[UnifiedSourceEntry]:
    import sys

    discovery_src = str(REPO_ROOT / "services" / "discovery" / "src")
    added = False
    if discovery_src not in sys.path:
        sys.path.insert(0, discovery_src)
        added = True
    try:
        from dataextraction_discovery.adapters.connectors.registry import USA_OPEN_SOURCES
    finally:
        if added and discovery_src in sys.path:
            sys.path.remove(discovery_src)

    entries: List[UnifiedSourceEntry] = []
    for entry in USA_OPEN_SOURCES:
        if entry.source_id in _DUPLICATE_DISCOVERY_IDS:
            continue
        entries.append(
            UnifiedSourceEntry(
                source_id=entry.source_id,
                name=entry.name,
                country=entry.country,
                channel="inventory",
                enabled=bool(entry.enabled),
                approval_status="enabled" if entry.enabled else "default_deny",
                registry_origin="services/discovery/src/dataextraction_discovery/adapters/connectors/registry.py",
                approval_reference=entry.approval_reference,
            )
        )
    return entries


def _load_mexico_sources(config_path: Path = MEXICO_SOURCES_YAML) -> List[UnifiedSourceEntry]:
    if not config_path.exists():
        return []
    with config_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}

    entries: List[UnifiedSourceEntry] = []
    for key, cfg in (data.get("sources") or {}).items():
        if not isinstance(cfg, dict):
            continue
        enabled = bool(cfg.get("enabled", False))
        status = str(cfg.get("integration_status") or ("enabled" if enabled else "default_deny"))
        entries.append(
            UnifiedSourceEntry(
                source_id=f"MX:{key}",
                name=str(cfg.get("name", key)),
                country="MX",
                channel=str(cfg.get("type", cfg.get("category", "api"))),
                enabled=enabled,
                approval_status=status,
                registry_origin="config/mexico_sources.yaml",
                base_url=cfg.get("url") or cfg.get("base_url"),
                requires_key=bool(cfg.get("token_env")),
                api_key_env=cfg.get("token_env"),
                rate_limit_rps=cfg.get("rate_limit_per_second"),
                description=str(cfg.get("description", "")),
                source_classification=_SOURCE_CLASSIFICATIONS.get(f"MX:{key}", "business_discovery"),
            )
        )
    return entries


def _load_geospatial_sources() -> List[UnifiedSourceEntry]:
    """Geospatial connectors governed by the authoritative default-deny registry."""
    return [
        UnifiedSourceEntry(
            source_id="GOOGLE_MAPS_PLACES",
            name="Google Maps Places Discovery",
            country="GLOBAL",
            channel="scraping",
            enabled=False,
            approval_status="default_deny",
            registry_origin="packages/scrapers/google_maps/gmaps_scraper.py",
            base_url="https://www.google.com/search?tbm=map",
            requires_key=False,
            rate_limit_rps=8.0,
            description=(
                "Canonical Google Maps geospatial acquisition source. Disabled by default "
                "until source-rights and anti-bot policy approval are recorded."
            ),
        ),
        UnifiedSourceEntry(
            source_id="OSM_OVERPASS",
            name="OpenStreetMap Overpass API",
            country="GLOBAL",
            channel="api",
            enabled=False,
            approval_status="default_deny",
            registry_origin="packages/scrapers/open_map/connector.py",
            requires_key=False,
            rate_limit_rps=1.0,
            description="OpenStreetMap Overpass bounding-box POI acquisition source.",
        ),
    ]


def load_unified_source_registry() -> List[UnifiedSourceEntry]:
    """Return all known sources across US, geospatial, discovery inventory, and Mexico catalogs."""
    return [
        *_load_us_enrichment_sources(),
        *_load_geospatial_sources(),
        *_load_discovery_inventory(),
        *_load_mexico_sources(),
    ]


def get_source_registry_index() -> Dict[str, UnifiedSourceEntry]:
    """Return a dict keyed by `source_id` (unique across origins)."""
    return {entry.source_id: entry for entry in load_unified_source_registry()}


def get_enabled_sources() -> List[UnifiedSourceEntry]:
    """Return only sources explicitly enabled in their owning registry."""
    return [entry for entry in load_unified_source_registry() if entry.enabled]


def get_registry_summary() -> Dict[str, object]:
    """Return aggregate counts grouped by origin and enabled status."""
    entries = load_unified_source_registry()
    by_origin: Dict[str, int] = {}
    for entry in entries:
        by_origin[entry.registry_origin] = by_origin.get(entry.registry_origin, 0) + 1
    return {
        "total": len(entries),
        "enabled": sum(1 for e in entries if e.enabled),
        "disabled": sum(1 for e in entries if not e.enabled),
        "by_origin": by_origin,
    }


def resolve_source_id(source_key: str) -> str:
    """Resolve short API aliases (e.g. 'sec' -> 'SEC_EDGAR') while preserving canonical IDs."""
    raw = (source_key or "").strip()
    if not raw:
        return ""
    return SOURCE_ALIASES.get(raw.lower(), raw)


def get_source_entry(source_key: str) -> Optional[UnifiedSourceEntry]:
    """Look up a source by canonical ID or alias (case-insensitive fallback)."""
    resolved = resolve_source_id(source_key)
    if not resolved:
        return None
    index = get_source_registry_index()
    if resolved in index:
        return index[resolved]
    lower = resolved.lower()
    for key, entry in index.items():
        if key.lower() == lower:
            return entry
    return None


def require_source_enabled(source_key: str) -> UnifiedSourceEntry:
    """Fail-closed runtime gate: only registered AND explicitly enabled sources pass."""
    entry = get_source_entry(source_key)
    if entry is None:
        raise SourceNotFoundError(
            f"Source '{source_key}' is not registered in the authoritative source registry."
        )
    if not entry.enabled or entry.approval_status in {"catalog_only", "prohibited_bulk"}:
        raise SourceNotEnabledError(
            f"Source '{entry.source_id}' is disabled (approval_status='{entry.approval_status}')."
        )
    return entry


__all__ = [
    "UnifiedSourceEntry",
    "SourceRegistryError",
    "SourceNotFoundError",
    "SourceNotEnabledError",
    "SOURCE_ALIASES",
    "load_unified_source_registry",
    "get_source_registry_index",
    "get_source_entry",
    "resolve_source_id",
    "resolve_credential_status",
    "require_source_enabled",
    "get_enabled_sources",
    "get_registry_summary",
]
