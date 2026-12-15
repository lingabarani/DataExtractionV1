"""Tests for target worker configuration and lifecycle boundaries."""

from pathlib import Path

import pytest

from dataextraction_workers.bootstrap import WorkerBootstrap
from dataextraction_workers.health import HealthState
from dataextraction_workers.main import main
from dataextraction_workers.registry import PoolRegistry, WorkerConfigurationError


ROOT = Path(__file__).resolve().parents[3]
CONFIGURATION = ROOT / "configuration"
POOLS = CONFIGURATION / "worker-pools" / "defaults.yaml"


def test_target_registry_has_exactly_nine_pools():
    registry = PoolRegistry.from_yaml(POOLS)
    assert len(registry.profiles) == 9
    assert registry.get("acquisition").queue == "dex-acquisition"


def test_duplicate_queue_is_rejected(tmp_path):
    config = tmp_path / "pools.yaml"
    config.write_text(
        "pools:\n"
        + "\n".join(
            f"  {name}:\n    queue: same\n    max_concurrent_activities: 1"
            for name in sorted(
                PoolRegistry.from_yaml(POOLS).get(name).name
                for name in (
                    "acquisition",
                    "browser",
                    "enrichment",
                    "resolution",
                    "contact",
                    "validation",
                    "publication",
                    "projection",
                    "freshness",
                )
            )
        ),
        encoding="utf-8",
    )
    with pytest.raises(WorkerConfigurationError, match="unique"):
        PoolRegistry.from_yaml(config)


def test_configuration_validation_does_not_claim_worker_readiness(monkeypatch):
    environment = {
        "DEX_ENVIRONMENT": "testing",
        "DEX_DATABASE_DSN": "dbname=fixture",
        "DEX_TEMPORAL_ADDRESS": "localhost:7233",
        "DEX_TEMPORAL_NAMESPACE": "fixture",
        "DEX_OBJECT_STORE_BUCKET": "fixture-evidence",
        "DEX_AWS_REGION": "us-east-1",
        "DEX_AUTH_ISSUER": "http://localhost:8080/issuer",
        "DEX_AUTH_AUDIENCE": "fixture",
    }
    monkeypatch.setattr("os.environ", environment)
    bootstrap = WorkerBootstrap.load(CONFIGURATION, POOLS)
    assert bootstrap.health().state is HealthState.STARTING
    snapshot = bootstrap.validate_configuration()
    assert snapshot.state is HealthState.STARTING
    assert not snapshot.ready
    assert snapshot.configured_pools == 9
    assert snapshot.registered_pools == 0
    bootstrap.lifecycle.mark_running()
    assert bootstrap.health().state is HealthState.NOT_READY
    assert bootstrap.begin_shutdown().state is HealthState.DRAINING
    assert bootstrap.stop().state is HealthState.NOT_READY


def test_configuration_cli_does_not_report_a_running_temporal_worker(monkeypatch, capsys):
    monkeypatch.setenv("DEX_ENVIRONMENT", "testing")
    monkeypatch.setenv("DEX_DATABASE_DSN", "dbname=fixture")
    monkeypatch.setenv("DEX_TEMPORAL_ADDRESS", "localhost:7233")
    monkeypatch.setenv("DEX_TEMPORAL_NAMESPACE", "fixture")
    monkeypatch.setenv("DEX_OBJECT_STORE_BUCKET", "fixture-evidence")
    monkeypatch.setenv("DEX_AWS_REGION", "us-east-1")
    monkeypatch.setenv("DEX_AUTH_ISSUER", "http://localhost:8080/issuer")
    monkeypatch.setenv("DEX_AUTH_AUDIENCE", "fixture")
    assert main(["--configuration-dir", str(CONFIGURATION), "--pool-config", str(POOLS)]) == 0
    output = capsys.readouterr().out
    assert "configuration_validated=true" in output
    assert "configured_pools=9" in output
    assert "registered_pools=0" in output
    assert "worker_ready=false" in output
