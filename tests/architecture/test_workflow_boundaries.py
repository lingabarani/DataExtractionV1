"""Temporal workflow determinism boundary checks."""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / "orchestration" / "temporal" / "src"
FORBIDDEN_ROOTS = {
    "boto3",
    "httpx",
    "requests",
    "psycopg2",
    "asyncpg",
    "duckdb",
    "socket",
    "subprocess",
    "urllib",
    "sqlite3",
    "os",
    "pathlib",
    "random",
    "uuid",
    "importlib",
    "packages",
    "dataextraction_infrastructure",
}


def _workflow_violations(source: str, service_packages: set[str]) -> list[str]:
    tree = ast.parse(source)
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports = [node.module]
        else:
            imports = []
        for imported in imports:
            root = imported.split(".", 1)[0]
            if root in FORBIDDEN_ROOTS or root in service_packages:
                violations.append(imported)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id in {"open", "__import__"}:
                violations.append(f"{node.func.id}()")
    return violations


def test_workflows_do_not_import_external_io_clients():
    violations = []
    service_packages = {
        package.name for package in (ROOT / "services").glob("*/src/dataextraction_*") if package.is_dir()
    }
    for path in WORKFLOWS.glob("**/workflows/*.py"):
        for imported in _workflow_violations(path.read_text(encoding="utf-8"), service_packages):
            violations.append(f"{path.relative_to(ROOT)}: {imported}")
    assert not violations, "\n".join(violations)


def test_workflow_rule_catches_direct_io_and_service_imports():
    source = """\
import httpx
from dataextraction_validation.public import evaluate_publication
from pathlib import Path
with open('data.txt') as stream:
    pass
"""
    assert _workflow_violations(source, {"dataextraction_validation"}) == [
        "httpx",
        "dataextraction_validation.public",
        "pathlib",
        "open()",
    ]
