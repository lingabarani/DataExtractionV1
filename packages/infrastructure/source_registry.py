"""
DataExtraction — Unified Read-Only Source Registry Facade
=======================================================
Provides a single canonical view over all source registries in the repository:
  1. `packages/scrapers/us_enrichment/config/sources.py` (`US_SOURCES`)
  2. `services/discovery/.../adapters/connectors/registry.py` (`USA_OPEN_SOURCES`)
  3. `config/mexico_sources.yaml` (default-deny Mexico open-data catalog)

Design constraints:
  - Read-only aggregation: never enables a source, triggers network I/O, or
    grants collection permission.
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
            )
        )
    return entries


def load_unified_source_registry() -> List[UnifiedSourceEntry]:
    """Return all known sources across US, discovery inventory, and Mexico catalogs."""
    return [
        *_load_us_enrichment_sources(),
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


__all__ = [
    "UnifiedSourceEntry",
    "load_unified_source_registry",
    "get_source_registry_index",
    "get_enabled_sources",
    "get_registry_summary",
]
