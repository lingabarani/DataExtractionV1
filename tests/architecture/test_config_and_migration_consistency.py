"""Architecture drift guards for configuration, Temporal queues, and source registry."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from packages.infrastructure.source_registry import (
    SourceNotEnabledError,
    SourceNotFoundError,
    get_enabled_sources,
    get_registry_summary,
    load_unified_source_registry,
    require_source_enabled,
)
from packages.temporal.config import get_task_queues

ROOT = Path(__file__).resolve().parents[2]

SHARED_CONFIG_RELATIVE_PATHS = (
    "agents.yaml",
    "rate_limits.yaml",
    "schedules.yaml",
    "workers.yaml",
    "temporal/dynamicconfig/development.yaml",
)


def _normalized_text(path: Path) -> str:
    return path.read_text(encoding="utf-8").replace("\r\n", "\n")


def test_shared_config_and_configuration_yamls_stay_identical():
    drifts = []
    for rel in SHARED_CONFIG_RELATIVE_PATHS:
        left = ROOT / "config" / rel
        right = ROOT / "configuration" / rel
        assert left.exists(), f"Missing canonical config file: {left}"
        assert right.exists(), f"Missing mirrored configuration file: {right}"
        if _normalized_text(left) != _normalized_text(right):
            drifts.append(rel)
    assert not drifts, f"Config drift detected between config/ and configuration/: {drifts}"


def test_temporal_task_queues_match_workers_yaml():
    workers_yaml = yaml.safe_load((ROOT / "config" / "workers.yaml").read_text(encoding="utf-8")) or {}
    yaml_queues = {
        entry["queue"]
        for entry in (workers_yaml.get("workers") or {}).values()
        if isinstance(entry, dict) and entry.get("queue")
    }
    if not yaml_queues:
        # Support flat queue mapping formats
        yaml_queues = {
            v["task_queue"]
            for v in (workers_yaml.get("workers") or workers_yaml).values()
            if isinstance(v, dict) and v.get("task_queue")
        }
    py_queues = set(get_task_queues().values())
    assert len(py_queues) == 8, f"Expected 8 standardized agent queues, found {len(py_queues)}: {py_queues}"
    assert yaml_queues == py_queues, f"Queue mismatch: yaml={sorted(yaml_queues)} vs python={sorted(py_queues)}"


def test_unified_source_registry_is_default_deny_and_complete():
    entries = load_unified_source_registry()
    summary = get_registry_summary()
    assert summary["total"] == len(entries)
    assert len(entries) >= 32  # 12 US + 20 discovery inventory (+ Mexico YAML entries)
    origins = set(summary["by_origin"].keys())
    assert "packages/scrapers/us_enrichment/config/sources.py" in origins
    assert "services/discovery/src/dataextraction_discovery/adapters/connectors/registry.py" in origins
    assert "config/mexico_sources.yaml" in origins
    # No unapproved source enabled by default
    assert get_enabled_sources() == []


def test_source_registry_runtime_guard_fails_closed():
    with pytest.raises(SourceNotFoundError):
        require_source_enabled("nonexistent-source-xyz")
    with pytest.raises(SourceNotEnabledError):
        require_source_enabled("sec")
    with pytest.raises(SourceNotEnabledError):
        require_source_enabled("MX:denue")


def test_no_competing_roshan_runtime_or_ninth_queue():
    roshan_dir = ROOT / "packages" / "scrapers" / "google_maps" / "roshan"
    assert not roshan_dir.exists(), f"Competing roshan/ runtime still exists at {roshan_dir}"
    worker_text = (ROOT / "packages" / "temporal" / "workers" / "worker_geospatial.py").read_text(encoding="utf-8")
    assert "ENABLE_ROSHAN_GMAPS_WORKER" not in worker_text
    assert "google_maps.roshan" not in worker_text
    main_text = (ROOT / "packages" / "api" / "main.py").read_text(encoding="utf-8")
    assert "ENABLE_ROSHAN_GMAPS_API" not in main_text
    assert "google_maps_stage1_router" not in main_text


def test_api_routers_import_ssrf_from_shared_infrastructure():
    routers_dir = ROOT / "packages" / "api" / "routers"
    violations = []
    for path in routers_dir.glob("*.py"):
        text = path.read_text(encoding="utf-8")
        if "gmaps_scraper.website.ssrf" in text:
            violations.append(path.name)
    assert not violations, f"API routers must import SSRF helpers from packages.infrastructure.ssrf: {violations}"


def test_obsolete_stub_directories_retired():
    for obsolete in ("tools", "infrastructure", "orchestration"):
        target = ROOT / obsolete
        assert not target.exists(), f"Obsolete stub directory still exists: {target}"


def test_ci_and_compose_standardize_on_postgres_16():
    files_to_check = [
        ROOT / ".github" / "workflows" / "ci-backend.yml",
        ROOT / ".github" / "workflows" / "contract-tests.yml",
        ROOT / "infra" / "docker-compose.yml",
        ROOT / "infra" / "docker-compose.temporal.yml",
        ROOT / "deployments" / "local" / "compose.yaml",
    ]
    for path in files_to_check:
        text = path.read_text(encoding="utf-8")
        assert "postgres:15" not in text and "postgis:15" not in text, (
            f"Stale PostgreSQL 15 image found in {path}"
        )
