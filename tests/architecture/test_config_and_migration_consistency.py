"""Architecture drift guards for configuration, Temporal queues, and source registry."""

from __future__ import annotations

import ast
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


def test_roshan_google_maps_workflow_defaults_to_fixture_mode():
    workflow_path = ROOT / "packages" / "scrapers" / "google_maps" / "roshan" / "workflow.py"
    if not workflow_path.exists():
        return
    tree = ast.parse(workflow_path.read_text(encoding="utf-8"), filename=str(workflow_path))
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "GoogleMapsWorkflowInput":
            for stmt in node.body:
                if isinstance(stmt, ast.AnnAssign) and getattr(stmt.target, "id", None) == "mode":
                    assert isinstance(stmt.value, ast.Constant) and stmt.value.value == "fixture", (
                        f"GoogleMapsWorkflowInput.mode must default to 'fixture', got {ast.dump(stmt.value)}"
                    )
                    return
    raise AssertionError("Could not find GoogleMapsWorkflowInput.mode default")


def test_source_registry_runtime_guard_fails_closed():
    with pytest.raises(SourceNotFoundError):
        require_source_enabled("nonexistent-source-xyz")
    with pytest.raises(SourceNotEnabledError):
        require_source_enabled("sec")
    with pytest.raises(SourceNotEnabledError):
        require_source_enabled("MX:denue")


def test_worker_geospatial_gates_roshan_worker_off_by_default():
    worker_path = ROOT / "packages" / "temporal" / "workers" / "worker_geospatial.py"
    if not worker_path.exists():
        return
    text = worker_path.read_text(encoding="utf-8")
    if "ENABLE_ROSHAN_GMAPS_WORKER" in text:
        assert 'os.getenv("ENABLE_ROSHAN_GMAPS_WORKER", "false")' in text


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


def test_domain_and_pipeline_dedup_and_splink_share_single_canonical_class():
    from packages.domain.deduplication import Deduplicator as DomainDeduplicator
    from packages.domain.splink_engine import SplinkIdentityLinker as DomainSplink
    from packages.pipeline.deduplicator import Deduplicator as PipelineDeduplicator
    from packages.pipeline.splink_identity_linker import SplinkIdentityLinker as PipelineSplink

    assert DomainDeduplicator is PipelineDeduplicator
    assert DomainSplink is PipelineSplink
    assert hasattr(PipelineSplink, "adjudicate_quarantine")
    assert hasattr(PipelineSplink, "adjudicate_quarantine_sync")
