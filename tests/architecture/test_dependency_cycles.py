"""Static target-package cycle checks without importing application code."""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
TARGET_ROOTS = {
    "apps": ROOT / "apps",
    "services": ROOT / "services",
    "temporal": ROOT / "packages" / "temporal",
    "workers": ROOT / "workers",
}


def test_target_layers_do_not_import_downstream_layers():
    forbidden = {
        "services": ("apps", "packages.temporal"),
        "workers": ("apps",),
        "temporal": ("apps",),
    }
    violations = []
    for layer, root in TARGET_ROOTS.items():
        for path in root.rglob("*.py"):
            try:
                tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            except SyntaxError as exc:
                violations.append(f"{path}: syntax error {exc}")
                continue
            imported = []
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imported.extend(alias.name for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported.append(node.module)
            for dependency in forbidden.get(layer, ()):
                if any(value == dependency or value.startswith(f"{dependency}.") for value in imported):
                    violations.append(f"{path}: {dependency}")
    assert not violations, "\n".join(violations)
