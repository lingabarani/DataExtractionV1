"""Explicit collection membership; caller owns the acquisition transaction."""
from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from psycopg2.extras import execute_values

RUN_MEMBERSHIP_TABLE = "staging_dataextraction.pipeline_run_items"
STAGING_TABLE = "staging_dataextraction.staging_companies"


def validate_run_id(run_id: str) -> str:
    if not isinstance(run_id, str) or not run_id.strip() or len(run_id) > 255:
        raise ValueError("Invalid pipeline run identifier")
    return run_id


def record_membership(cursor: Any, run_id: str | None, source: str, ids: Iterable[str]) -> None:
    """Record only successful writes, in the same transaction as their upserts."""
    if run_id is None:
        return
    validate_run_id(run_id)
    rows = [(run_id, company_id, source) for company_id in sorted(set(ids))]
    if rows:
        execute_values(
            cursor,
            """INSERT INTO staging_dataextraction.pipeline_run_items
                   (run_id, company_id, source_name) VALUES %s
               ON CONFLICT DO NOTHING""",
            rows,
            page_size=500,
        )


def scope_predicate(table: str, run_id: str | None) -> tuple[str, tuple]:
    """Return a parameterized membership filter, never falling back to all rows."""
    if run_id is None:
        return "", ()
    validate_run_id(run_id)
    if table != STAGING_TABLE:
        raise ValueError("Run-scoped processing requires the canonical staging table")
    return (
        " AND EXISTS (SELECT 1 FROM staging_dataextraction.pipeline_run_items m "
        "WHERE m.run_id = %s AND m.company_id = staging_companies.id) "
        "AND COALESCE(staging_companies.source, '') <> '100K_LOAD_BENCHMARK'",
        (run_id,),
    )
