"""
DataExtraction — DuckDB Embedded Analytical Processing Engine
============================================================
Provides bounded-memory analytical transformations, profiling, batch
normalization, and pre-Splink candidate preparation without replacing
operational PostgreSQL.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

import duckdb

from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.structured_logger import get_structured_logger

logger = get_structured_logger("dataextraction.duckdb")


class DuckDBEngineError(RuntimeError):
    """Raised when DuckDB analytical execution fails."""


class DuckDBAnalyticalEngine:
    """Bounded-memory DuckDB analytical engine configured via ConfigManager."""

    def __init__(
        self,
        *,
        database: str = ":memory:",
        memory_limit: Optional[str] = None,
        threads: Optional[int] = None,
    ) -> None:
        cfg = config_manager.get_ducklake_config()
        self.database = database
        self.memory_limit = memory_limit or str(cfg["memory_limit"])
        self.threads = int(threads or cfg["threads"])
        self._conn = duckdb.connect(self.database)
        self._conn.execute(f"SET memory_limit = '{self.memory_limit}'")
        self._conn.execute(f"SET threads = {max(1, self.threads)}")
        logger.bind(memory_limit=self.memory_limit, threads=self.threads).info(
            "Initialized DuckDB analytical engine"
        )

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        return self._conn

    def profile_records(self, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Compute completeness and cardinality profile over staging/master records."""
        if not records:
            return {"row_count": 0, "distinct_domains": 0, "missing_website_count": 0}
        with logger.timed("duckdb.profile_records"):
            import pandas as pd

            df = pd.DataFrame(records)
            self._conn.register("_profile_df", df)
            try:
                domain_expr = (
                    "COUNT(DISTINCT NULLIF(LOWER(TRIM(CAST(domain AS VARCHAR))), ''))"
                    if "domain" in df.columns
                    else "0"
                )
                web_missing_expr = (
                    "SUM(CASE WHEN website IS NULL OR TRIM(CAST(website AS VARCHAR)) = '' THEN 1 ELSE 0 END)"
                    if "website" in df.columns
                    else "COUNT(*)"
                )
                row = self._conn.execute(
                    f"SELECT COUNT(*), {domain_expr}, {web_missing_expr} FROM _profile_df"
                ).fetchall()[0]
                return {
                    "row_count": int(row[0] or 0),
                    "distinct_domains": int(row[1] or 0),
                    "missing_website_count": int(row[2] or 0),
                }
            finally:
                self._conn.unregister("_profile_df")

    def prepare_blocking_candidates(
        self,
        records: List[Dict[str, Any]],
        *,
        exclude_sources: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Filter out synthetic sources and normalize candidate keys for Stage 3 Splink."""
        if not records:
            return []
        excluded = {
            s.upper()
            for s in (exclude_sources or config_manager.get_quality_gate_config()["exclude_synthetic_sources"])
        }
        filtered = [
            r for r in records if str(r.get("source") or "").strip().upper() not in excluded
        ]
        if not filtered:
            return []
        with logger.timed("duckdb.prepare_blocking_candidates"):
            import pandas as pd

            df = pd.DataFrame(filtered)
            self._conn.register("_cand_df", df)
            try:
                name_col = "name" if "name" in df.columns else "company_name"
                out_df = self._conn.execute(
                    f"""
                    SELECT *,
                           LOWER(REGEXP_REPLACE(TRIM(COALESCE(CAST({name_col} AS VARCHAR), '')), '\\s+', ' ', 'g')) AS norm_name_key
                    FROM _cand_df
                    WHERE TRIM(COALESCE(CAST({name_col} AS VARCHAR), '')) <> ''
                    """
                ).fetchdf()
                return out_df.to_dict(orient="records")
            finally:
                self._conn.unregister("_cand_df")

    def close(self) -> None:
        self._conn.close()


__all__ = ["DuckDBAnalyticalEngine", "DuckDBEngineError"]
