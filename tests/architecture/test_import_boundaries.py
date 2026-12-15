"""Static checks for target dependency direction."""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CORE = ROOT / "packages" / "core" / "src"
FORBIDDEN_CORE_PREFIXES = (
    "packages.api",
    "packages.infrastructure",
    "dataextraction_infrastructure",
    "boto3",
    "psycopg2",
)


def _imports(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    values: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            values.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            values.append(node.module)
    return values


def _target_services() -> dict[str, Path]:
    return {package.name: package for package in (ROOT / "services").glob("*/src/dataextraction_*") if package.is_dir()}


def _private_service_imports(importer: str, imported: list[str], services: set[str]) -> list[str]:
    violations = []
    for module in imported:
        for service in services - {importer}:
            if module == service or module.startswith(f"{service}."):
                if module != f"{service}.public":
                    violations.append(module)
    return violations


def test_core_has_no_infrastructure_or_legacy_imports():
    violations = []
    target_services = set(_target_services())
    for path in CORE.rglob("*.py"):
        for imported in _imports(path):
            if (
                imported == "packages"
                or imported.startswith(FORBIDDEN_CORE_PREFIXES)
                or any(imported == service or imported.startswith(f"{service}.") for service in target_services)
            ):
                violations.append(f"{path}: {imported}")
    assert not violations, "\n".join(violations)


def test_target_service_public_interfaces_are_not_allowed_to_import_apps():
    violations = []
    for path in (ROOT / "services").glob("*/src/**/*.py"):
        for imported in _imports(path):
            if imported == "apps" or imported.startswith("apps."):
                violations.append(f"{path}: {imported}")
    assert not violations, "\n".join(violations)


def test_target_services_import_each_other_only_through_public_interfaces():
    violations = []
    services = _target_services()
    for importer, root in services.items():
        for path in root.rglob("*.py"):
            for imported in _private_service_imports(importer, _imports(path), set(services)):
                violations.append(f"{path.relative_to(ROOT)}: {imported}")
    assert not violations, "\n".join(violations)


def test_service_import_rule_detects_private_access():
    services = {"dataextraction_enrichment", "dataextraction_entity_resolution"}
    assert _private_service_imports(
        "dataextraction_entity_resolution",
        ["dataextraction_enrichment.domain.entities"],
        services,
    ) == ["dataextraction_enrichment.domain.entities"]
    assert (
        _private_service_imports(
            "dataextraction_entity_resolution",
            ["dataextraction_enrichment.public"],
            services,
        )
        == []
    )
