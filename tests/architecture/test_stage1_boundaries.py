"""Static boundaries for the consolidated Stage 1 execution path."""
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "packages"


def imports(path):
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            yield from (name.name for name in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            yield node.module


def test_stage1_planning_only_uses_pure_library_dependencies():
    allowed = {"typing", "dataclasses", "__future__"}
    for path in (ROOT / "agents" / "stage_1_discovery").glob("*.py"):
        assert set(imports(path)) <= allowed, path


def test_stage1_integrations_do_not_import_temporal_or_legacy_db_writers():
    for name in ("open_directories", "google_maps", "openstreetmap"):
        for path in (ROOT / "integrations" / name).glob("*.py"):
            for module in imports(path):
                assert not module.startswith(("temporalio", "packages.temporal", "packages.infrastructure.staging_writer")), (path, module)


def test_legacy_postgres_writer_paths_are_only_compatibility_exports():
    for relative in ("infrastructure/staging_writer.py", "scrapers/google_maps/postgres_writer.py", "scrapers/open_map/src/checkpoint.py"):
        tree = ast.parse((ROOT / relative).read_text(encoding="utf-8"))
        assert not any(isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) for node in ast.walk(tree)), relative
