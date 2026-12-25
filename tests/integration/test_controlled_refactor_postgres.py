"""Opt-in SQL acceptance against a disposable, fully migrated PostgreSQL restore.

This suite never connects to the configured application DB by default. The operator
must create a separate database named dex_refactor_test_* and supply its explicit DSN.
Fixture rows are retained in that throwaway DB for inspection (no DELETE/DROP).
"""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import psycopg2
import pytest

from packages.core.config import SearchPolicy
from packages.core.exceptions import RecoveryStateError
from packages.database.repositories.dlq import DLQRepository
from packages.database.repositories.search import SearchFilters, SearchRepository


@pytest.fixture
def isolated_connection():
    dsn = os.getenv("DEX_REFACTOR_TEST_DSN")
    if not dsn:
        pytest.skip("Set explicit DSN for a disposable dex_refactor_test_* database")
    parsed = psycopg2.extensions.parse_dsn(dsn)
    if not parsed.get("dbname", "").startswith("dex_refactor_test_"):
        pytest.fail("Refusing to connect: database name must start with dex_refactor_test_")

    def acquire():
        conn = psycopg2.connect(dsn, connect_timeout=5)
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            if not cur.fetchone()[0].startswith("dex_refactor_test_"):
                conn.close()
                raise RuntimeError("Unexpected database; refusing fixture writes")
        conn.rollback()
        return conn

    return acquire


def test_live_claim_concurrency_and_stale_token_fencing(isolated_connection):
    source = f"REFRACTOR_TEST_{uuid4().hex}"
    acquire = isolated_connection
    conn = acquire()
    try:
        with conn.cursor() as cur:
            for _ in range(2):
                cur.execute("""INSERT INTO staging_dataextraction.dead_letter_queue
                    (source_name, raw_payload, error_reason)
                    VALUES (%s, '{}'::jsonb, 'isolated test')""", (source,))
        conn.commit()
    finally:
        conn.close()
    repo = DLQRepository(acquire, lambda conn: conn.close())
    tokens = [uuid4().hex, uuid4().hex]
    with ThreadPoolExecutor(max_workers=2) as pool:
        rows = list(pool.map(lambda token: repo.claim(token, source=source, exclude=[],
                                                      lease_seconds=10800, max_attempts=3), tokens))
    assert all(rows)
    assert len({row["id"] for row in rows}) == 2
    with pytest.raises(RecoveryStateError):
        repo.finish(rows[0]["id"], tokens[1], "RESOLVED", "wrong owner")
    for row, token in zip(rows, tokens, strict=True):
        repo.finish(row["id"], token, "QUARANTINED", "isolated test")
        repo.finish(row["id"], token, "QUARANTINED", "retry of same result")


def test_live_published_projection_search_tenant_and_literal_scope(isolated_connection):
    acquire = isolated_connection
    suffix = uuid4().hex
    tenants = [f"refactor-test-{suffix}-a", f"refactor-test-{suffix}-b"]
    unique_name = f"Refactor Test {suffix}"
    conn = acquire()
    try:
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO master_dataextraction.publication_versions
                (publication_version, status) VALUES (%s, 'published')""", (f"isolated-{suffix}",))
            for tenant in tenants:
                cur.execute("""INSERT INTO search_dataextraction.company_search_projection
                    (tenant_id, canonical_entity_id, name, country_code, publication_version)
                    VALUES (%s, %s, %s, 'US', %s)""",
                    (tenant, uuid4().hex, unique_name, f"isolated-{suffix}"))
        conn.commit()
    finally:
        conn.close()
    repo = SearchRepository(acquire, lambda conn: conn.close(), SearchPolicy(3000, 100))
    for tenant in tenants:
        assert len(repo.search(tenant, SearchFilters(q=unique_name))) == 1
        assert repo.health(tenant) == 1
    assert repo.search(f"unrelated-{suffix}", SearchFilters(q=unique_name)) == []
