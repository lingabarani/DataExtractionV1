"""PostgreSQL database integration and ownership verification helpers."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text

from packages.core.config import PlatformSettings, get_settings
from packages.database.session import get_engine


def check_postgres_health(settings: PlatformSettings | None = None) -> dict[str, Any]:
    """Inspect PostgreSQL version, PostGIS, pg_trgm, and database ownership."""
    cfg = settings or get_settings()
    engine = get_engine(cfg)
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT current_database(), current_user, postgis_version(), similarity('acme', 'acme inc')")
        ).fetchone()
        ownership_rows = conn.execute(
            text(
                """
                SELECT d.datname, pg_get_userbyid(d.datdba) AS owner, r.rolsuper
                FROM pg_database d
                JOIN pg_roles r ON r.oid = d.datdba
                WHERE d.datname IN (:app_db, :temporal_db, 'temporal_visibility')
                """
            ),
            {
                "app_db": cfg.postgres_db,
                "temporal_db": cfg.temporal_postgres_db,
            },
        ).fetchall()

    owners = {
        r[0]: {"owner": r[1], "is_superuser": bool(r[2])}
        for r in ownership_rows
    }
    return {
        "ok": bool(row and row[0] == cfg.postgres_db),
        "database": row[0] if row else None,
        "user": row[1] if row else None,
        "postgis_version": row[2] if row else None,
        "pg_trgm_enabled": bool(row and float(row[3]) > 0.4),
        "owners": owners,
    }
