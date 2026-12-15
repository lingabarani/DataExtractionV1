"""Local Phase 1-3 acceptance checks that do not require external services."""

from pathlib import Path

from dataextraction_core.configuration import Environment
from dataextraction_workers.bootstrap import WorkerBootstrap


def test_local_foundation_bootstrap_validates_configuration(monkeypatch) -> None:
    values = {
        "DEX_ENVIRONMENT": "testing",
        "DEX_DATABASE_DSN": "dbname=foundation",
        "DEX_TEMPORAL_ADDRESS": "localhost:7233",
        "DEX_TEMPORAL_NAMESPACE": "foundation",
        "DEX_OBJECT_STORE_BUCKET": "foundation-evidence",
        "DEX_AWS_REGION": "us-east-1",
        "DEX_AUTH_ISSUER": "http://localhost:8080/issuer",
        "DEX_AUTH_AUDIENCE": "foundation",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    root = Path(__file__).resolve().parents[2]
    bootstrap = WorkerBootstrap.load(root / "configuration", root / "configuration/worker-pools/defaults.yaml")
    assert bootstrap.settings.environment is Environment.TESTING
    assert not bootstrap.validate_configuration().ready
    assert bootstrap.health().configured_pools == 9
    assert bootstrap.health().registered_pools == 0
