"""Fail-closed local acceptance runner for the approved foundation boundary."""

from __future__ import annotations

import os
import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TESTS = (
    "tests/unit/test_validate_local_ready.py",
    "tests/unit/packages/core/configuration",
    "tests/unit/packages/infrastructure",
    "tests/unit/packages/observability/test_safe_logging.py",
    "tests/unit/services/discovery/test_source_checkpoint.py",
    "tests/unit/services/enrichment/test_evidence_candidates.py",
    "tests/unit/services/enrichment/test_taxonomy_mapping.py",
    "tests/unit/services/enrichment/test_domain_assessment.py",
    "tests/unit/services/entity_resolution/test_normalization.py",
    "tests/unit/services/entity_resolution/test_candidate_generation.py",
    "tests/unit/services/entity_resolution/test_enrichment_handoff.py",
    "tests/unit/services/entity_resolution/test_deterministic_matcher.py",
    "tests/unit/services/entity_resolution/test_cluster_guard.py",
    "tests/unit/services/validation/test_quality_gate.py",
    "tests/unit/services/validation/test_evidence_handoff.py",
    "tests/unit/services/master_data/test_publication_idempotency.py",
    "tests/unit/services/master_data/test_publication_reconciliation.py",
    "tests/unit/services/freshness/test_field_state.py",
    "tests/unit/services/search_serving/test_projection_fence.py",
    "tests/unit/workers",
    "tests/contract",
    "tests/architecture",
    "tests/integration/test_local_foundation_bootstrap.py",
    "tests/integration/test_local_compose_definition.py",
)


def _run_docker(arguments: list[str], *, environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *arguments],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def _service_rows(output: str) -> list[dict[str, object]]:
    if not output.strip():
        return []
    rows: list[dict[str, object]] = []
    for line in output.splitlines():
        parsed = json.loads(line)
        if isinstance(parsed, list):
            rows.extend(item for item in parsed if isinstance(item, dict))
        elif isinstance(parsed, dict):
            rows.append(parsed)
        else:
            raise ValueError("Unexpected Compose service status")
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate local P0 foundation services")
    parser.add_argument("--env-file", type=Path, help="Untracked local Compose environment file")
    args = parser.parse_args(argv)
    if args.env_file is not None and not args.env_file.is_file():
        parser.error("--env-file must refer to an existing file")
    environment = os.environ.copy()
    paths = [
        str(ROOT / path)
        for path in (
            "packages/core/src",
            "packages/infrastructure/src",
            "packages/observability/src",
            "services/discovery/src",
            "services/enrichment/src",
            "services/entity-resolution/src",
            "services/validation/src",
            "services/master-data/src",
            "services/freshness/src",
            "services/search-serving/src",
            "workers/src",
            ".",
        )
    ]
    existing = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = os.pathsep.join(paths + ([existing] if existing else []))
    with tempfile.TemporaryDirectory(prefix=".local-verify-", dir=ROOT) as temporary:
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "--basetemp", temporary, *TESTS],
            cwd=ROOT,
            env=environment,
            check=False,
        )
    if result.returncode != 0:
        return result.returncode
    print("LOCAL_STATIC_ACCEPTANCE=passed")
    if shutil.which("docker") is None:
        print("LIVE_SERVICES_UNAVAILABLE: Docker is not installed.", file=sys.stderr)
        return 2
    compose = ["compose"]
    if args.env_file is not None:
        compose.extend(["--env-file", str(args.env_file.resolve())])
    compose.extend(["-f", str(ROOT / "deployments/local/compose.yaml")])
    try:
        engine = _run_docker(["info", "--format", "{{.ServerVersion}}"], environment=environment)
        if engine.returncode != 0:
            raise RuntimeError("Docker engine is inaccessible; start Docker Desktop and check engine permissions")
        config = _run_docker([*compose, "config", "--quiet"], environment=environment)
        if config.returncode != 0:
            raise RuntimeError("Compose configuration is invalid; check required DEX_LOCAL_POSTGRES_* values")
        status = _run_docker([*compose, "ps", "--format", "json", "postgres", "temporal"], environment=environment)
        if status.returncode != 0:
            raise RuntimeError("Could not inspect local foundation services")
        services = {str(row.get("Service")): row for row in _service_rows(status.stdout)}
        if any(
            services.get(name, {}).get("State") != "running" or services[name].get("Health") != "healthy"
            for name in ("postgres", "temporal")
        ):
            raise RuntimeError("PostgreSQL and Temporal must both be running and healthy")
        query = _run_docker(
            [
                *compose,
                "exec",
                "-T",
                "postgres",
                "sh",
                "-c",
                'PGPASSWORD="$POSTGRES_PASSWORD" psql -X -q -A -t -v ON_ERROR_STOP=1 '
                '-h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT 1"',
            ],
            environment=environment,
        )
        if query.returncode != 0 or query.stdout.strip() != "1":
            raise RuntimeError("PostgreSQL read-only query failed")
    except (OSError, subprocess.TimeoutExpired, ValueError, RuntimeError) as error:
        print(f"LIVE_SERVICES_UNAVAILABLE: {error}", file=sys.stderr)
        return 2
    print("LOCAL_POSTGRES_QUERY=passed")
    print("LOCAL_FOUNDATION_SERVICES=healthy")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
