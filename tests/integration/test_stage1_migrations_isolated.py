"""
Isolated PostgreSQL 16 integration tests for Stage 1 migrations 027, 028, 029,
PartitionManager, and GMapsP0Ledger.

Skips cleanly if Docker container `dataextraction-local-postgres-1` is not running.
Never touches the live :5432 database; creates and drops an isolated temp database.
"""

from __future__ import annotations

import os
import subprocess
import uuid
from pathlib import Path

import psycopg2
import pytest

from packages.infrastructure.partition_manager import PartitionManager
from packages.scrapers.google_maps.src.gmaps_scraper.p0_ledger import GMapsP0Ledger

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS_DIR = REPO_ROOT / "packages" / "infrastructure" / "migrations"
CONTAINER = os.getenv("TEST_PG_CONTAINER", "dataextraction-local-postgres-1")
PG_PORT = int(os.getenv("TEST_PG_PORT", "5434"))


def _docker_pg_ready() -> bool:
    res = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Running}}", CONTAINER],
        text=True,
        capture_output=True,
    )
    return res.returncode == 0 and res.stdout.strip() == "true"


@pytest.fixture
def isolated_pg_db():
    if not _docker_pg_ready():
        pytest.skip(f"Docker container {CONTAINER} not running")

    user = subprocess.run(
        ["docker", "exec", CONTAINER, "printenv", "POSTGRES_USER"],
        text=True,
        capture_output=True,
    ).stdout.strip() or "postgres"
    password = subprocess.run(
        ["docker", "exec", CONTAINER, "printenv", "POSTGRES_PASSWORD"],
        text=True,
        capture_output=True,
    ).stdout.strip()

    db_name = f"tmp_test_s1_{uuid.uuid4().hex[:8]}"
    subprocess.run(
        ["docker", "exec", CONTAINER, "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", "postgres", "-c", f"CREATE DATABASE {db_name};"],
        check=True,
        capture_output=True,
    )
    try:
        conn = psycopg2.connect(host="127.0.0.1", port=PG_PORT, dbname=db_name, user=user, password=password)
        yield db_name, user, conn
        conn.close()
    finally:
        subprocess.run(
            ["docker", "exec", CONTAINER, "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", "postgres", "-c", f"DROP DATABASE IF EXISTS {db_name};"],
            check=True,
            capture_output=True,
        )


def _apply_sql(db_name: str, user: str, sql: str) -> None:
    subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", db_name],
        input=sql,
        text=True,
        check=True,
        capture_output=True,
    )


def test_migrations_027_028_029_and_p0_ledger(isolated_pg_db) -> None:
    db_name, user, conn = isolated_pg_db
    conn.autocommit = False

    _apply_sql(
        db_name,
        user,
        """
        CREATE SCHEMA kg_observation;
        CREATE SCHEMA raw_dataextraction;
        CREATE SCHEMA staging_dataextraction;
        CREATE SCHEMA kg_graph;

        CREATE TABLE kg_observation.observation_metadata (
            observation_id UUID NOT NULL DEFAULT gen_random_uuid(),
            source_name VARCHAR(100) NOT NULL,
            source_record_id VARCHAR(255) NOT NULL,
            observed_entity_type VARCHAR(50) NOT NULL,
            payload_hash_sha256 CHAR(64) NOT NULL,
            lakehouse_s3_uri VARCHAR(1024) NOT NULL,
            extracted_summary JSONB NOT NULL,
            observed_at TIMESTAMPTZ NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL DEFAULT CLOCK_TIMESTAMP(),
            PRIMARY KEY (observation_id, ingested_at)
        ) PARTITION BY RANGE (ingested_at);

        CREATE TABLE raw_dataextraction.scraper_payloads (
            payload_id UUID DEFAULT gen_random_uuid(),
            source_name VARCHAR(50) NOT NULL,
            natural_key VARCHAR(255) NOT NULL,
            raw_body TEXT NOT NULL,
            s3_url TEXT,
            payload_hash CHAR(64) NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (payload_id, ingested_at)
        ) PARTITION BY RANGE (ingested_at);

        CREATE TABLE staging_dataextraction.staging_companies (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            source VARCHAR(100),
            external_id VARCHAR(255),
            name TEXT
        );
        """,
    )

    for mig in (
        "027_partition_lifecycle_2027.sql",
        "028_gmaps_p0_reliability.sql",
        "029_stage1_idempotency_constraints.sql",
    ):
        sql = (MIGRATIONS_DIR / mig).read_text(encoding="utf-8")
        # Verify idempotency by applying twice
        _apply_sql(db_name, user, sql)
        _apply_sql(db_name, user, sql)

    # Verify PartitionManager handles 2027+ and missing employment_relationships without aborting tx
    pm = PartitionManager()
    pm_res = pm.run_all(conn)
    conn.commit()
    assert pm_res["status"] == "success"
    assert pm_res["observation_partitions_verified"] >= 9
    assert pm_res["raw_payload_partitions_verified"] >= 9

    # Verify GMapsP0Ledger pagination, atomic budget, idempotent reservation, and export recovery
    ledger = GMapsP0Ledger()
    sha1 = ledger.record_search_page(
        conn,
        run_id="run-int-1",
        tile_id="tile-01",
        category_id="restaurant",
        page_number=1,
        raw_response='{"places": []}',
        returned_count=0,
    )
    assert len(sha1) == 64

    assert ledger.reserve_business(
        conn,
        run_id="run-int-1",
        country_code="US",
        state_code="CA",
        category_id="restaurant",
        place_id="ChIJ_A",
        max_businesses=2,
    ) is True
    # Duplicate reservation must return False
    assert ledger.reserve_business(
        conn,
        run_id="run-int-1",
        country_code="US",
        state_code="CA",
        category_id="restaurant",
        place_id="ChIJ_A",
        max_businesses=2,
    ) is False
    # Second distinct business consumes remaining budget
    assert ledger.reserve_business(
        conn,
        run_id="run-int-1",
        country_code="US",
        state_code="CA",
        category_id="restaurant",
        place_id="ChIJ_B",
        max_businesses=2,
    ) is True
    # Third distinct business must be rejected by budget cap
    assert ledger.reserve_business(
        conn,
        run_id="run-int-1",
        country_code="US",
        state_code="CA",
        category_id="restaurant",
        place_id="ChIJ_C",
        max_businesses=2,
    ) is False

    # Idempotent re-entry distinguishes already-reserved from budget-exhausted
    assert ledger.reserve_business_idempotent(
        conn,
        run_id="run-int-1",
        country_code="US",
        state_code="CA",
        category_id="restaurant",
        place_id="ChIJ_A",
        max_businesses=2,
    ) == (True, True)
    assert ledger.reserve_business_idempotent(
        conn,
        run_id="run-int-1",
        country_code="US",
        state_code="CA",
        category_id="restaurant",
        place_id="ChIJ_C",
        max_businesses=2,
    ) == (False, False)

    ledger.record_export_status(
        conn,
        run_id="run-int-1",
        place_id="ChIJ_A",
        country_code="US",
        state_code="CA",
        category_id="restaurant",
        csv_filename="places.csv",
        status="pending",
    )
    pending = ledger.get_pending_exports(conn, run_id="run-int-1")
    assert len(pending) == 1
    assert pending[0]["place_id"] == "ChIJ_A"
    conn.commit()
