"""
Canonical Google Maps P0 Reliability Ledger (migration 028).
============================================================
Selectively adapted from dev/roshan's P0 reliability design for
DataExtraction's canonical `raw_dataextraction` schema:

  - Page-level pagination ledger (`gmaps_search_pages`) with SHA-256
  - Atomic cross-worker budget reservations (`gmaps_run_budgets`)
  - Idempotent business place reservations (`gmaps_business_reservations`)
  - CSV export recovery ledger (`gmaps_csv_export_ledger`)

Every statement is parameterized and safe for concurrent Temporal workers.
"""

from __future__ import annotations

import hashlib
import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger("dataextraction.gmaps.p0_ledger")


def canonical_sha256(payload: bytes | str) -> str:
    data = payload.encode("utf-8") if isinstance(payload, str) else payload
    return hashlib.sha256(data).hexdigest()


class GMapsP0Ledger:
    """PostgreSQL-backed reliability ledger operating on migration 028 tables."""

    def record_search_page(
        self,
        conn: Any,
        *,
        run_id: str,
        tile_id: str,
        category_id: str,
        page_number: int,
        raw_response: bytes | str,
        returned_count: int,
        http_status: int = 200,
        offset_or_cursor: Optional[str] = None,
        requested_count: int = 20,
        pagination_status: str = "confirmed_end",
        has_more: bool = False,
    ) -> str:
        """Idempotently records one search page observation with its canonical SHA-256."""
        digest = canonical_sha256(raw_response)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw_dataextraction.gmaps_search_pages (
                    run_id, tile_id, category_id, page_number,
                    offset_or_cursor, requested_count, returned_count,
                    http_status, response_sha256, pagination_status, has_more,
                    collected_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
                ON CONFLICT (run_id, tile_id, category_id, page_number) DO UPDATE SET
                    returned_count = EXCLUDED.returned_count,
                    http_status = EXCLUDED.http_status,
                    response_sha256 = EXCLUDED.response_sha256,
                    pagination_status = EXCLUDED.pagination_status,
                    has_more = EXCLUDED.has_more,
                    updated_at = NOW()
                RETURNING response_sha256;
                """,
                (
                    run_id,
                    tile_id,
                    category_id,
                    page_number,
                    offset_or_cursor,
                    requested_count,
                    returned_count,
                    http_status,
                    digest,
                    pagination_status,
                    has_more,
                ),
            )
            return str(cur.fetchone()[0])

    def ensure_budget(
        self,
        conn: Any,
        *,
        run_id: str,
        scope_key: str = "global",
        max_businesses: Optional[int] = None,
    ) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw_dataextraction.gmaps_run_budgets
                    (run_id, scope_key, max_businesses, reserved_count, updated_at)
                VALUES (%s, %s, %s, 0, NOW())
                ON CONFLICT (run_id, scope_key) DO NOTHING;
                """,
                (run_id, scope_key, max_businesses),
            )

    def reserve_business(
        self,
        conn: Any,
        *,
        run_id: str,
        country_code: str,
        state_code: str,
        category_id: str,
        place_id: str,
        scope_key: str = "global",
        max_businesses: Optional[int] = None,
        cid: Optional[str] = None,
        worker_id: Optional[str] = None,
    ) -> bool:
        """
        Atomically reserves `(run_id, category_id, place_id)` while respecting
        `gmaps_run_budgets.max_businesses` across concurrent workers.

        Returns True when this call acquired a new reservation, False when the
        place was already reserved or the run budget is exhausted.
        """
        self.ensure_budget(conn, run_id=run_id, scope_key=scope_key, max_businesses=max_businesses)

        with conn.cursor() as cur:
            # Lock the budget row for this run/scope to prevent concurrent over-reservation.
            cur.execute(
                """
                SELECT max_businesses, reserved_count
                FROM raw_dataextraction.gmaps_run_budgets
                WHERE run_id = %s AND scope_key = %s
                FOR UPDATE;
                """,
                (run_id, scope_key),
            )
            row = cur.fetchone()
            limit_val, reserved_val = row[0], int(row[1])
            if limit_val is not None and reserved_val >= int(limit_val):
                return False

            cur.execute(
                """
                INSERT INTO raw_dataextraction.gmaps_business_reservations (
                    run_id, country_code, state_code, category_id, place_id, cid, worker_id, status
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'reserved')
                ON CONFLICT (run_id, category_id, place_id) DO NOTHING
                RETURNING id;
                """,
                (run_id, country_code.upper(), state_code.upper(), category_id, place_id, cid, worker_id),
            )
            inserted = cur.fetchone() is not None
            if not inserted:
                return False

            cur.execute(
                """
                UPDATE raw_dataextraction.gmaps_run_budgets
                SET reserved_count = reserved_count + 1,
                    updated_at = NOW()
                WHERE run_id = %s AND scope_key = %s;
                """,
                (run_id, scope_key),
            )
            return True

    def reserve_business_idempotent(
        self,
        conn: Any,
        *,
        run_id: str,
        country_code: str,
        state_code: str,
        category_id: str,
        place_id: str,
        scope_key: str = "global",
        max_businesses: Optional[int] = None,
        cid: Optional[str] = None,
        worker_id: Optional[str] = None,
    ) -> tuple[bool, bool]:
        """
        Idempotent reservation semantics adapted from dev/roshan:
        Returns `(allowed, already_reserved)`:
          - `(True, False)`  -> newly reserved within budget
          - `(True, True)`   -> already reserved by this run (safe retry/resume)
          - `(False, False)` -> rejected because run budget is exhausted
        """
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM raw_dataextraction.gmaps_business_reservations
                WHERE run_id = %s AND category_id = %s AND place_id = %s;
                """,
                (run_id, category_id, place_id),
            )
            if cur.fetchone() is not None:
                return True, True

        acquired = self.reserve_business(
            conn,
            run_id=run_id,
            country_code=country_code,
            state_code=state_code,
            category_id=category_id,
            place_id=place_id,
            scope_key=scope_key,
            max_businesses=max_businesses,
            cid=cid,
            worker_id=worker_id,
        )
        return acquired, False

    def record_export_status(
        self,
        conn: Any,
        *,
        run_id: str,
        place_id: str,
        country_code: str,
        state_code: str,
        category_id: str,
        csv_filename: str,
        status: str,
        row_count: int = 0,
        file_path: Optional[str] = None,
        last_error: Optional[str] = None,
    ) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw_dataextraction.gmaps_csv_export_ledger (
                    run_id, place_id, country_code, state_code, category_id,
                    csv_filename, status, row_count, file_path, last_error,
                    exported_at, updated_at
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s,
                    CASE WHEN %s = 'exported' THEN NOW() ELSE NULL END, NOW()
                )
                ON CONFLICT (run_id, place_id, csv_filename) DO UPDATE SET
                    status = EXCLUDED.status,
                    row_count = EXCLUDED.row_count,
                    file_path = COALESCE(EXCLUDED.file_path, gmaps_csv_export_ledger.file_path),
                    last_error = EXCLUDED.last_error,
                    exported_at = CASE WHEN EXCLUDED.status = 'exported' THEN NOW() ELSE gmaps_csv_export_ledger.exported_at END,
                    updated_at = NOW();
                """,
                (
                    run_id,
                    place_id,
                    country_code.upper(),
                    state_code.upper(),
                    category_id,
                    csv_filename,
                    status,
                    row_count,
                    file_path,
                    last_error,
                    status,
                ),
            )

    def get_pending_exports(self, conn: Any, *, run_id: str, limit: int = 500) -> List[Dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT place_id, country_code, state_code, category_id, csv_filename, status, last_error
                FROM raw_dataextraction.gmaps_csv_export_ledger
                WHERE run_id = %s AND status IN ('pending', 'failed')
                ORDER BY updated_at ASC
                LIMIT %s;
                """,
                (run_id, limit),
            )
            return [
                {
                    "place_id": r[0],
                    "country_code": r[1],
                    "state_code": r[2],
                    "category_id": r[3],
                    "csv_filename": r[4],
                    "status": r[5],
                    "last_error": r[6],
                }
                for r in cur.fetchall()
            ]

    # ── Child-Tile & Deep-Section Checkpoints (migration 030) ─────────────────

    def upsert_tile_checkpoint(
        self,
        conn: Any,
        *,
        run_id: str,
        tile_id: str,
        country_code: str,
        region_code: str,
        category_id: str,
        min_lat: float,
        max_lat: float,
        min_lng: float,
        max_lng: float,
        parent_tile_id: Optional[str] = None,
        depth: int = 0,
        status: str = "pending",
        attempts: int = 0,
        last_error: Optional[str] = None,
    ) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw_dataextraction.gmaps_tile_checkpoints (
                    run_id, tile_id, parent_tile_id, country_code, region_code, category_id,
                    depth, min_lat, max_lat, min_lng, max_lng, status, attempts, last_error, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (run_id, tile_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    attempts = GREATEST(gmaps_tile_checkpoints.attempts, EXCLUDED.attempts),
                    last_error = EXCLUDED.last_error,
                    updated_at = NOW();
                """,
                (
                    run_id, tile_id, parent_tile_id, country_code.upper(), region_code.upper(),
                    category_id, depth, min_lat, max_lat, min_lng, max_lng, status, attempts, last_error,
                ),
            )

    def get_incomplete_tiles(self, conn: Any, *, run_id: str) -> List[Dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT tile_id, parent_tile_id, country_code, region_code, category_id,
                       depth, min_lat, max_lat, min_lng, max_lng, status, attempts, last_error
                FROM raw_dataextraction.gmaps_tile_checkpoints
                WHERE run_id = %s AND status NOT IN ('completed', 'blocked')
                ORDER BY depth ASC, updated_at ASC;
                """,
                (run_id,),
            )
            return [
                {
                    "tile_id": r[0], "parent_tile_id": r[1], "country_code": r[2],
                    "region_code": r[3], "category_id": r[4], "depth": r[5],
                    "min_lat": r[6], "max_lat": r[7], "min_lng": r[8], "max_lng": r[9],
                    "status": r[10], "attempts": r[11], "last_error": r[12],
                }
                for r in cur.fetchall()
            ]

    def upsert_section_checkpoint(
        self,
        conn: Any,
        *,
        run_id: str,
        place_id: str,
        section_name: str,
        status: str,
        artifact_ref: Optional[str] = None,
        payload_sha256: Optional[str] = None,
        unavailable_fields: Optional[List[str]] = None,
        last_error: Optional[str] = None,
    ) -> None:
        import json as _json
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw_dataextraction.gmaps_section_checkpoints (
                    run_id, place_id, section_name, status, artifact_ref,
                    payload_sha256, unavailable_fields, last_error, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, NOW())
                ON CONFLICT (run_id, place_id, section_name) DO UPDATE SET
                    status = EXCLUDED.status,
                    artifact_ref = COALESCE(EXCLUDED.artifact_ref, gmaps_section_checkpoints.artifact_ref),
                    payload_sha256 = COALESCE(EXCLUDED.payload_sha256, gmaps_section_checkpoints.payload_sha256),
                    unavailable_fields = EXCLUDED.unavailable_fields,
                    last_error = EXCLUDED.last_error,
                    updated_at = NOW();
                """,
                (
                    run_id, place_id, section_name, status, artifact_ref,
                    payload_sha256, _json.dumps(unavailable_fields or []), last_error,
                ),
            )

    def get_incomplete_sections(
        self,
        conn: Any,
        *,
        run_id: str,
        place_id: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        with conn.cursor() as cur:
            if place_id:
                cur.execute(
                    """
                    SELECT place_id, section_name, status, artifact_ref, payload_sha256, unavailable_fields, last_error
                    FROM raw_dataextraction.gmaps_section_checkpoints
                    WHERE run_id = %s AND place_id = %s AND status NOT IN ('completed', 'extracted', 'blocked', 'unsupported')
                    ORDER BY section_name ASC;
                    """,
                    (run_id, place_id),
                )
            else:
                cur.execute(
                    """
                    SELECT place_id, section_name, status, artifact_ref, payload_sha256, unavailable_fields, last_error
                    FROM raw_dataextraction.gmaps_section_checkpoints
                    WHERE run_id = %s AND status NOT IN ('completed', 'extracted', 'blocked', 'unsupported')
                    ORDER BY place_id ASC, section_name ASC;
                    """,
                    (run_id,),
                )
            return [
                {
                    "place_id": r[0], "section_name": r[1], "status": r[2],
                    "artifact_ref": r[3], "payload_sha256": r[4],
                    "unavailable_fields": r[5], "last_error": r[6],
                }
                for r in cur.fetchall()
            ]


gmaps_p0_ledger = GMapsP0Ledger()

__all__ = ["GMapsP0Ledger", "gmaps_p0_ledger", "canonical_sha256"]
