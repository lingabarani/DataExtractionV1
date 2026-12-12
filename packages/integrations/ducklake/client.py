"""DuckLake transactional lakehouse catalog integration backed by DuckDB."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import duckdb

from packages.core.config import REPO_ROOT, PlatformSettings, get_settings
from packages.core.exceptions import StorageError


class DuckLakeClient:
    """Manages local DuckLake catalog attachment, tables, and snapshot inspection."""

    def __init__(
        self,
        catalog_path: str | Path | None = None,
        data_path: str | Path | None = None,
        alias: str = "lake",
        settings: PlatformSettings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self.alias = alias

        cat = Path(catalog_path) if catalog_path is not None else Path(self._settings.ducklake_catalog_path)
        if not cat.is_absolute():
            cat = REPO_ROOT / cat
        self.catalog_path = cat
        self.catalog_path.parent.mkdir(parents=True, exist_ok=True)

        dat = Path(data_path) if data_path is not None else Path(self._settings.ducklake_data_path)
        if not dat.is_absolute():
            dat = REPO_ROOT / dat
        self.data_path = dat
        self.data_path.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def connect(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Open an in-memory DuckDB session attached to the local DuckLake catalog."""
        con = duckdb.connect(":memory:")
        try:
            try:
                con.execute("LOAD ducklake;")
            except duckdb.Error:
                con.execute("INSTALL ducklake; LOAD ducklake;")
            cat_uri = self.catalog_path.as_posix().replace("'", "''")
            dat_uri = self.data_path.as_posix().replace("'", "''")
            con.execute(f"ATTACH 'ducklake:{cat_uri}' AS {self.alias} (DATA_PATH '{dat_uri}')")
            yield con
        except Exception as exc:
            raise StorageError(f"DuckLake initialization or query failed: {exc}") from exc
        finally:
            con.close()

    def list_snapshots(self) -> list[dict[str, Any]]:
        """Return recorded DuckLake snapshots for the attached catalog."""
        with self.connect() as con:
            rows = con.execute(
                f"SELECT snapshot_id, snapshot_time, schema_version, changes FROM ducklake_snapshots('{self.alias}')"
            ).fetchall()
        return [
            {
                "snapshot_id": row[0],
                "snapshot_time": str(row[1]),
                "schema_version": row[2],
                "changes": row[3],
            }
            for row in rows
        ]
