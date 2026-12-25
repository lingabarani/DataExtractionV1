"""Opt-in disposable PostgreSQL contract tests (never uses application DSN)."""
from __future__ import annotations

import asyncio
import os
from uuid import uuid4
from unittest.mock import patch
import psycopg2
import pytest

from packages.infrastructure.staging_writer import upsert_staging_record, bulk_upsert_staging_records
from packages.scrapers.google_maps.postgres_writer import upsert_gmaps_places_to_postgres
from packages.temporal.activities import scoped_identity_activities as identity, scoped_discovery_activities as discovery
from packages.temporal.activities import website_intelligence_activities as website
from packages.integrations.searxng import SearXNGSearchHit


@pytest.fixture
def acquire():
    dsn = os.getenv("DEX_REFACTOR_TEST_DSN")
    if not dsn:
        pytest.skip("Explicit disposable PostgreSQL DSN required")
    if not psycopg2.extensions.parse_dsn(dsn).get("dbname", "").startswith("dex_refactor_test_"):
        pytest.fail("Refusing to use a non-test database")
    def connect():
        conn = psycopg2.connect(dsn, connect_timeout=5)
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            assert cur.fetchone()[0].startswith("dex_refactor_test_")
        conn.rollback()
        return conn
    return connect


def test_live_collection_transactions_and_scoped_website_lookup(acquire, monkeypatch):
    run_id = uuid4().hex
    a, b, outsider, rolled_back = [uuid4().hex for _ in range(4)]
    conn = acquire()
    try:
        with conn.cursor() as cur:
            upsert_staging_record(cur, {"id": a, "name": "Registry Test", "website": "https://registry.example.com"}, "FDIC", scope_id=run_id)
            bulk_upsert_staging_records(cur, [{"id": b, "name": "Map Test", "website": "https://maps.example.com"}], "OPENSTREETMAP", scope_id=run_id)
            upsert_staging_record(cur, {"id": outsider, "name": "Unrelated Test", "website": "https://unrelated.example.com"}, "FDIC")
        conn.commit()
        with conn.cursor() as cur:
            upsert_staging_record(cur, {"id": rolled_back, "name": "Not committed"}, "FDIC", scope_id=run_id)
        conn.rollback()
        with conn.cursor() as cur:
            upsert_staging_record(cur, {"id": a, "name": "Registry Test", "website": "https://registry.example.com"}, "FDIC", scope_id=run_id)
        conn.commit()
        gm_id = uuid4().hex
        upsert_gmaps_places_to_postgres(conn, [{"cid": gm_id, "name": "GMaps qualification", "website": "https://gmaps.example.com"}], scope_id=run_id)
        with conn.cursor() as cur:
            cur.execute("SELECT company_id FROM staging_dataextraction.pipeline_run_items WHERE run_id=%s", (run_id,))
            assert {r[0] for r in cur.fetchall()} == {a,b,f"gmaps_{gm_id}"}
    finally:
        conn.close()
    monkeypatch.setattr(website, "get_connection", acquire)
    monkeypatch.setattr(website, "release_connection", lambda c:c.close())
    candidates = asyncio.run(website.run_website_candidate_resolution_activity("test", 10, run_id))
    assert {r["company_id"] for r in candidates} == {a,b,f"gmaps_{gm_id}"}


def test_live_scoped_identity_and_durable_retry(acquire, monkeypatch):
    run_id = uuid4().hex
    a,b = uuid4().hex, uuid4().hex
    conn = acquire()
    try:
        with conn.cursor() as cur:
            for key in (a,b):
                upsert_staging_record(cur, {"id": key, "name": "Qualification Manufacturing LLC", "country": "United States",
                                            "state": "MA", "domain": "qualification.example", "zip_code":"02110"}, "FDIC", scope_id=run_id)
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(identity, "get_connection", acquire)
    monkeypatch.setattr(identity, "release_connection", lambda c:c.close())
    assert identity.qualify_scope(run_id, 1)["status"] == "BLOCKED"
    result = identity.qualify_scope(run_id, 10)
    assert result["status"] == "PARTIAL" and result["records_examined"] == 2
    assert result["organizations_staged"] == 0
    with patch.object(identity, "compute_candidates", side_effect=AssertionError("retry must read checkpoint")):
        assert identity.qualify_scope(run_id, 10) == result
    conn = acquire()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM staging_dataextraction.pipeline_identity_candidates WHERE run_id=%s",(run_id,))
            assert cur.fetchone()[0] == result["candidate_pairs"]
    finally:
        conn.close()


def test_live_discovery_checkpoint_uses_scope(acquire, monkeypatch):
    run_id, company_id = uuid4().hex, uuid4().hex
    conn = acquire()
    try:
        with conn.cursor() as cur:
            upsert_staging_record(cur, {"id":company_id,"name":"Qualification Clinic","country":"Mexico","city":"Monterrey"}, "OPENSTREETMAP", scope_id=run_id)
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(discovery,"get_connection",acquire)
    monkeypatch.setattr(discovery,"release_connection",lambda c:c.close())
    class Search:
        configured = True
        timeout_seconds = 1
        calls = 0
        async def search(self, *args, **kwargs):
            self.calls += 1
            return [SearXNGSearchHit("https://example.com", "Result", "Unverified evidence")]
    client = Search()
    monkeypatch.setattr(discovery, "SearXNGClient", lambda:client)
    result = asyncio.run(discovery.discover_scoped_websites_activity(run_id,10,2,2))
    assert result["queries_completed"] == 2 and client.calls == 2
    again = asyncio.run(discovery.discover_scoped_websites_activity(run_id,10,2,2))
    assert again == result and client.calls == 2
    assert discovery._completed("another-run", company_id) == {}


def test_live_gmaps_checkpoints_do_not_cross_runs(acquire):
    from packages.temporal.activities.gmaps_activities import PgGmapsTileCheckpointStore
    run_a, run_b = uuid4().hex, uuid4().hex
    a = PgGmapsTileCheckpointStore(acquire, lambda c:c.close(), scoped_run_id=run_a)
    b = PgGmapsTileCheckpointStore(acquire, lambda c:c.close(), scoped_run_id=run_b)
    tile = {"tile_id": "same-geographic-tile", "country_code":"US", "region_code":"CA", "category":"bank",
            "min_lat":1, "max_lat":2, "min_lng":1, "max_lng":2, "center_lat":1.5, "center_lng":1.5,
            "span_deg":1, "status":"completed", "results_count":7}
    assert a.upsert_tiles([tile], run_a) == 1
    assert b.load_tiles("US","CA","bank") == []
    assert b.upsert_tiles([{**tile,"status":"pending","results_count":0}], run_b) == 1
    assert a.load_tiles("US","CA","bank")[0]["status"] == "completed"
    assert b.load_tiles("US","CA","bank")[0]["status"] == "pending"


def test_osm_checkpoint_repository_lifecycle_on_disposable_postgres(acquire, monkeypatch, tmp_path):
    """Verify the moved legacy checkpoint implementation, not cross-run isolation."""
    from packages.database.repositories import osm_checkpoints

    monkeypatch.setattr(osm_checkpoints, "get_connection", acquire)
    monkeypatch.setattr(osm_checkpoints, "release_connection", lambda conn: conn.close())
    store = osm_checkpoints.EnterpriseCheckpointManager(str(tmp_path))
    state, field, chunk = f"TEST_{uuid4().hex}", "office", "chunk_0001"
    bbox = (33., -119., 34., -118.)
    store.init_field(state, "CA", field, "commercial", 1, [{"chunk_id": chunk, "bbox": bbox}])
    store.mark_chunk_in_progress(state, field, chunk, bbox=bbox)
    store.mark_chunk_completed(state, field, chunk, records_count=2, raw_path="fixture.json", proc_path="fixture_processed.json")
    assert store.get_completed_chunk_ids(state, field) == {chunk}
    assert store.get_field_status(state, field)["completed_chunks"] == 1
