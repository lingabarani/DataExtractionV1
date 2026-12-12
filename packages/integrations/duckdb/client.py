"""DuckDB local analytical engine integration."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import duckdb

from packages.core.config import REPO_ROOT, PlatformSettings, get_settings
from packages.core.exceptions import StorageError


class DuckDBClient:
    """Manages local DuckDB connections, Parquet I/O, and optional S3/MinIO access."""

    def __init__(self, db_path: str | Path | None = None, settings: PlatformSettings | None = None) -> None:
        self._settings = settings or get_settings()
        raw_path = Path(db_path) if db_path is not None else Path(self._settings.duckdb_path)
        if str(raw_path) != ":memory:" and not raw_path.is_absolute():
            raw_path = REPO_ROOT / raw_path
        self.db_path = raw_path
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connect(self, *, read_only: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
        """Open a DuckDB connection and close it safely on exit."""
        target = ":memory:" if str(self.db_path) == ":memory:" else str(self.db_path)
        try:
            con = duckdb.connect(target, read_only=read_only)
        except Exception as exc:
            raise StorageError(f"Failed to open DuckDB at {target}: {exc}") from exc
        try:
            yield con
        finally:
            con.close()

    def verify_local_engine(self) -> dict[str, Any]:
        """Execute a lightweight query and check available extensions."""
        with self.connect() as con:
            row = con.execute("SELECT 1 AS ok, version() AS engine_version").fetchone()
            extensions = {
                r[0]: {"installed": bool(r[1]), "loaded": bool(r[2])}
                for r in con.execute(
                    "SELECT extension_name, installed, loaded FROM duckdb_extensions()"
                ).fetchall()
            }
        return {
            "ok": bool(row and row[0] == 1),
            "version": row[1] if row else None,
            "db_path": str(self.db_path),
            "ducklake_available": "ducklake" in extensions,
        }
