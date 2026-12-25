"""Durable, run-scoped Google Maps tile checkpoint repository."""
import logging
from typing import Any, Callable, Dict, List

from packages.database.repositories.pipeline_runs import validate_run_id

logger = logging.getLogger("dataextraction.activities.gmaps")

class PgGmapsTileCheckpointStore:
    """
    Durable PostgreSQL tile checkpoint store (`raw_dataextraction.gmaps_tile_checkpoints`).
    Enables crash-safe resume across Temporal workers without SQLite file collisions.
    """

    def __init__(self, get_conn_fn: Callable[[], Any], release_conn_fn: Callable[[Any], None], *, scoped_run_id: str | None = None):
        self._get_conn = get_conn_fn
        self._release_conn = release_conn_fn
        self._scoped_run_id = validate_run_id(scoped_run_id) if scoped_run_id is not None else None
        self.strict = scoped_run_id is not None
        self._table = ("staging_dataextraction.pipeline_gmaps_tile_checkpoints" if self.strict
                       else "raw_dataextraction.gmaps_tile_checkpoints")
        self._conflict = "run_id, tile_id" if self.strict else "tile_id"


    def load_tiles(self, country_code: str, region_code: str, category: str) -> List[Dict[str, Any]]:
        conn = self._get_conn()
        if not conn:
            if self.strict:
                raise RuntimeError("Scoped GMaps checkpoint database unavailable")
            return []
        try:
            with conn.cursor() as cur:
                run_filter = " AND run_id = %s" if self.strict else ""
                scope_params = (self._scoped_run_id,) if self.strict else ()
                cur.execute(
                    f"""
                    SELECT tile_id, parent_tile_id, run_id, country_code, region_code, category,
                           min_lat, max_lat, min_lng, max_lng, center_lat, center_lng,
                           span_deg, depth, status, results_count, pages_fetched, attempts, last_error,
                           updated_at, completed_at
                    FROM {self._table}
                    WHERE country_code = %s AND region_code = %s AND category = %s {run_filter}
                    ORDER BY depth ASC, tile_id ASC
                    """,
                    (country_code.upper(), region_code.upper(), category, *scope_params),
                )
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, row)) for row in cur.fetchall()]
        except Exception as exc:
            if self.strict:
                raise
            logger.debug("Could not load PG tile checkpoints: %s", exc)
            return []
        finally:
            self._release_conn(conn)

    def upsert_tiles(self, tiles: List[Dict[str, Any]], run_id: str) -> int:
        if not tiles:
            return 0
        conn = self._get_conn()
        if not conn:
            if self.strict:
                raise RuntimeError("Scoped GMaps checkpoint database unavailable")
            return 0
        try:
            from psycopg2.extras import execute_values
            dedup: Dict[str, tuple] = {}
            for t in tiles:
                tid = t.get("tile_id")
                if not tid:
                    if self.strict:
                        raise ValueError("Scoped checkpoint requires a stable tile identifier")
                    continue
                dedup[tid] = (
                    tid,
                    self._scoped_run_id or t.get("run_id") or run_id,
                    str(t.get("region_code") or "").upper(),
                    str(t.get("country_code") or "US").upper(),
                    str(t.get("category") or ""),
                    t.get("parent_tile_id"),
                    float(t.get("min_lat") or 0.0),
                    float(t.get("max_lat") or 0.0),
                    float(t.get("min_lng") or 0.0),
                    float(t.get("max_lng") or 0.0),
                    float(t.get("center_lat") or 0.0),
                    float(t.get("center_lng") or 0.0),
                    float(t.get("span_deg") or 0.5),
                    int(t.get("depth") or 0),
                    str(t.get("status") or "pending"),
                    int(t.get("results_count") or 0),
                    int(t.get("pages_fetched") or 0),
                    int(t.get("attempts") or 0),
                    t.get("last_error"),
                    t.get("completed_at"),
                )
            rows = list(dedup.values())
            if not rows:
                return 0
            with conn.cursor() as cur:
                if hasattr(cur, "mogrify"):
                    execute_values(
                        cur,
                        f"""
                        INSERT INTO {self._table} AS checkpoint (
                            tile_id, run_id, region_code, country_code, category,
                            parent_tile_id, min_lat, max_lat, min_lng, max_lng,
                            center_lat, center_lng, span_deg, depth, status,
                            results_count, pages_fetched, attempts, last_error,
                            updated_at, completed_at
                        ) VALUES %s
                        ON CONFLICT ({self._conflict}) DO UPDATE SET
                            run_id = EXCLUDED.run_id,
                            status = EXCLUDED.status,
                            results_count = GREATEST(EXCLUDED.results_count, checkpoint.results_count),
                            pages_fetched = GREATEST(EXCLUDED.pages_fetched, checkpoint.pages_fetched),
                            attempts = GREATEST(EXCLUDED.attempts, checkpoint.attempts),
                            last_error = EXCLUDED.last_error,
                            updated_at = NOW(),
                            completed_at = COALESCE(EXCLUDED.completed_at, checkpoint.completed_at)
                        """,
                        rows,
                        template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), %s)",
                        page_size=250,
                    )
                elif self.strict:
                    raise RuntimeError("Scoped checkpoint requires a PostgreSQL cursor")
            conn.commit()
            return len(rows)
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            if self.strict:
                raise
            logger.debug("Could not upsert PG tile checkpoints: %s", exc)
            return 0
        finally:
            self._release_conn(conn)
