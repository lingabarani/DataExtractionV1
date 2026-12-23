"""
DataExtraction Enterprise — Production Database Migration Manager
Applies and audits versioned SQL migrations with transactional safety and SHA256 integrity checks.
"""

import hashlib
import logging
import sys
from pathlib import Path
from typing import List, Dict, Any, Tuple

logger = logging.getLogger("dataextraction.migrations")
if not logger.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("[%(asctime)s] [%(levelname)s] [MIGRATION] %(message)s"))
    logger.addHandler(_handler)
    logger.setLevel(logging.INFO)

_CURRENT_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _CURRENT_DIR.parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

_PACKAGED_MIGRATIONS_DIR = _CURRENT_DIR / "migrations"
_LEGACY_MIGRATIONS_DIR = _REPO_ROOT / "data" / "migrations" / "onprem-postgres"
# Prefer the version-controlled migration set. Local data/ is ignored and can be stale.
_MIGRATIONS_DIR = (
    _PACKAGED_MIGRATIONS_DIR
    if _PACKAGED_MIGRATIONS_DIR.is_dir()
    else _LEGACY_MIGRATIONS_DIR
)

from packages.infrastructure.db_connector import DATABASE_TYPE, get_connection, release_connection

# Stable application-specific advisory lock namespace, not a credential.
_MIGRATION_LOCK_KEY = int.from_bytes(hashlib.sha256(b"dataextraction.schema_migrations").digest()[:8], "big", signed=True)


def _acquire_migration_lock(cur) -> None:
    cur.execute("SELECT pg_try_advisory_lock(%s)", (_MIGRATION_LOCK_KEY,))
    if not cur.fetchone()[0]:
        raise RuntimeError("Another migration runner holds the database migration lock")


def _release_migration_lock(conn, cur) -> None:
    # Session locks survive transaction rollback/commit. Never return a locked
    # session to the pool, including on migration or unlock failure.
    try:
        conn.rollback()
        cur.execute("SELECT pg_advisory_unlock(%s)", (_MIGRATION_LOCK_KEY,))
        if not cur.fetchone()[0]:
            raise RuntimeError("Migration lock ownership lost")
        conn.commit()
    except BaseException:
        conn.close()
        raise



def _compute_checksum(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def ensure_migrations_table(cur) -> None:
    """Creates the migration auditing ledger if it does not already exist."""
    if DATABASE_TYPE == "postgresql":
        cur.execute("""
            CREATE TABLE IF NOT EXISTS public.schema_migrations (
                version VARCHAR(255) PRIMARY KEY,
                filename VARCHAR(255) NOT NULL,
                checksum VARCHAR(64) NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """)
    else:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                filename TEXT NOT NULL,
                checksum TEXT NOT NULL,
                applied_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
        """)


def get_applied_migrations(cur) -> Dict[str, str]:
    """Returns a dictionary of {version: checksum} for all applied migrations."""
    ensure_migrations_table(cur)
    ledger = "public.schema_migrations" if DATABASE_TYPE == "postgresql" else "schema_migrations"
    cur.execute(f"SELECT version, checksum FROM {ledger} ORDER BY version ASC")
    return {row[0]: row[1] for row in cur.fetchall()}


def get_migration_files() -> List[Tuple[str, str, Path]]:
    """Discovers and sorts all SQL migration files in packages/infrastructure/migrations."""
    if not _MIGRATIONS_DIR.is_dir():
        raise RuntimeError(f"Migration directory does not exist: {_MIGRATIONS_DIR}")

    files = []
    for p in sorted(_MIGRATIONS_DIR.glob("*.sql")):
        version = p.stem.split("_")[0]
        files.append((version, p.name, p))
    return files


def run_all_migrations() -> List[Dict[str, Any]]:
    """
    Executes pending SQL migrations in sequence within transactional boundaries.
    Returns list of migration execution statuses.
    """
    conn = get_connection()
    results = []

    cur = None
    locked = False
    try:
        cur = conn.cursor()
        if DATABASE_TYPE == "postgresql":
            _acquire_migration_lock(cur)
            locked = True
        applied = get_applied_migrations(cur)
        conn.commit()

        migration_files = get_migration_files()
        logger.info("Discovered %d migration files. Currently %d applied in database.",
                    len(migration_files), len(applied))

        # Validate the full migration history before executing any pending SQL.
        # Read each file once so the executed content is the content we verified.
        prepared = []
        seen_versions = set()
        for version, filename, path in migration_files:
            if version in seen_versions:
                raise RuntimeError(f"Duplicate migration version: {version}")
            seen_versions.add(version)
            content = path.read_text(encoding="utf-8")
            checksum = _compute_checksum(content)
            if version in applied and applied[version] != checksum:
                raise RuntimeError(
                    f"Checksum mismatch for applied migration {version} ({filename}); "
                    "restore the original migration and use a new migration for changes."
                )
            prepared.append((version, filename, content, checksum))

        missing = set(applied) - seen_versions
        if missing:
            raise RuntimeError(
                "Applied migrations missing from migration directory: "
                + ", ".join(sorted(missing))
            )

        for version, filename, content, checksum in prepared:
            if version in applied:
                results.append({
                    "version": version,
                    "filename": filename,
                    "status": "ALREADY_APPLIED",
                    "checksum": checksum,
                })
                continue

            logger.info("Applying migration %s (%s)...", version, filename)
            try:
                cur.execute(content)
                if DATABASE_TYPE == "postgresql":
                    cur.execute("""
                        INSERT INTO public.schema_migrations (version, filename, checksum, applied_at)
                        VALUES (%s, %s, %s, NOW())
                    """, (version, filename, checksum))
                else:
                    cur.execute("""
                        INSERT INTO schema_migrations (version, filename, checksum)
                        VALUES (?, ?, ?)
                    """, (version, filename, checksum))
                conn.commit()
                logger.info("Migration %s successfully applied.", version)
                results.append({
                    "version": version,
                    "filename": filename,
                    "status": "APPLIED",
                    "checksum": checksum,
                })
            except Exception as exc:
                conn.rollback()
                logger.error("Failed to execute migration %s (%s): %s", version, filename, type(exc).__name__)
                results.append({
                    "version": version,
                    "filename": filename,
                    "status": "FAILED",
                    "error": type(exc).__name__,
                })
                raise RuntimeError(f"Migration {version} failed ({type(exc).__name__})") from exc

    finally:
        try:
            if locked:
                _release_migration_lock(conn, cur)
        finally:
            try:
                if cur is not None:
                    cur.close()
            finally:
                release_connection(conn)

    return results


if __name__ == "__main__":
    try:
        res = run_all_migrations()
        print("\nMigration Results Summary:")
        for r in res:
            print(f"  [{r['status']}] {r['version']}: {r['filename']}")
        print("\nAll database migrations verified.\n")
    except Exception as e:
        logger.error("Database migration execution failed: %s", e)
        sys.exit(1)

