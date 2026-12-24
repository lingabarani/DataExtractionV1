"""
DataExtraction — DuckLake Catalog & Parquet Snapshot Manager
============================================================
Separates DuckLake analytical catalog management from operational PostgreSQL
master tables and Temporal workflow persistence. Supports Parquet snapshots
with explicit schema/version tracking on DuckDB 2.0.0+.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import duckdb

from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.structured_logger import get_structured_logger

logger = get_structured_logger("dataextraction.ducklake")


class DuckLakeIntegrationError(RuntimeError):
    """Raised when DuckLake catalog attach, snapshot, or Parquet export fails."""


class DuckLakeCatalogManager:
    """Manages versioned DuckLake/Parquet analytical datasets backed by local/MinIO storage."""

    def __init__(self, *, catalog_path: Optional[str] = None) -> None:
        cfg = config_manager.get_ducklake_config()
        self.catalog_schema = str(cfg["catalog_schema"])
        self.parquet_prefix = str(cfg["parquet_prefix"])
        self.bucket_name = str(cfg["bucket_name"])
        self.catalog_path = catalog_path
        self._conn = duckdb.connect(":memory:")
        self._ducklake_loaded = False
        try:
            self._conn.execute("LOAD ducklake")
            self._ducklake_loaded = True
        except Exception as exc:
            logger.warning("DuckLake extension load notice: %s", exc)

    @property
    def ducklake_available(self) -> bool:
        return self._ducklake_loaded

    def attach_local_ducklake(self, metadata_db_path: Path, data_dir: Path) -> str:
        """Attach an isolated DuckLake catalog (file-backed metadata + Parquet data directory)."""
        if not self._ducklake_loaded:
            raise DuckLakeIntegrationError("ducklake extension is not loaded in DuckDB")
        metadata_db_path.parent.mkdir(parents=True, exist_ok=True)
        data_dir.mkdir(parents=True, exist_ok=True)
        alias = "dex_ducklake"
        meta_str = str(metadata_db_path).replace("\\", "/")
        data_str = str(data_dir).replace("\\", "/")
        self._conn.execute(
            f"ATTACH 'ducklake:{meta_str}' AS {alias} (DATA_PATH '{data_str}')"
        )
        logger.bind(alias=alias, data_path=data_str).info("Attached DuckLake catalog")
        return alias

    def write_versioned_snapshot(
        self,
        records: List[Dict[str, Any]],
        *,
        dataset_name: str,
        publication_version: str,
        output_dir: Path,
    ) -> Dict[str, Any]:
        """Write a reproducible Parquet analytical snapshot and return manifest metadata."""
        if not records:
            raise DuckLakeIntegrationError("Cannot write empty DuckLake snapshot")
        output_dir.mkdir(parents=True, exist_ok=True)
        safe_ver = publication_version.replace("/", "_").replace(":", "_")
        parquet_path = output_dir / f"{dataset_name}_{safe_ver}.parquet"
        with logger.timed("ducklake.write_snapshot"):
            import pandas as pd

            df = pd.DataFrame(records)
            self._conn.register("_snap_df", df)
            try:
                out_str = str(parquet_path).replace("\\", "/")
                self._conn.execute(
                    f"COPY _snap_df TO '{out_str}' (FORMAT PARQUET, COMPRESSION ZSTD)"
                )
            finally:
                self._conn.unregister("_snap_df")

        return {
            "dataset_name": dataset_name,
            "publication_version": publication_version,
            "parquet_path": str(parquet_path),
            "row_count": len(records),
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    def query_snapshot(self, parquet_path: Path, *, limit: int = 100) -> List[Dict[str, Any]]:
        """Read back a versioned Parquet snapshot via DuckDB."""
        p_str = str(parquet_path).replace("\\", "/")
        df = self._conn.execute(
            f"SELECT * FROM read_parquet('{p_str}') LIMIT {int(limit)}"
        ).fetchdf()
        return df.to_dict(orient="records")

    def close(self) -> None:
        self._conn.close()


__all__ = ["DuckLakeCatalogManager", "DuckLakeIntegrationError"]
