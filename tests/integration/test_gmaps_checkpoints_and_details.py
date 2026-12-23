"""
Isolated PostgreSQL 16 integration & behavioral tests for:
  1. Child-tile checkpoint crash-resume (migration 030)
  2. Deep-section checkpoint crash-resume with SHA-256 artifact references
  3. Detailed RPC extraction with representative non-empty payload + section_statuses
  4. Full 50 US + 32 MX geographic coverage audit (polygon vs bbox distinction)
  5. Field-level provenance persistence round-trip (migrations 027/029)
"""

from __future__ import annotations

import json
import os
import subprocess
import uuid
from pathlib import Path

import psycopg2
import pytest

from packages.infrastructure.raw_observation import build_raw_observation
from packages.scrapers.google_maps.src.gmaps_scraper.details import parse_place_details_with_status
from packages.scrapers.google_maps.src.gmaps_scraper.geo.boundaries import (
    IRREGULAR_STATE_POLYGONS,
    MEXICO_ENTITY_BOUNDS,
    US_STATE_BOUNDS,
    validate_tile_coverage,
)
from packages.scrapers.google_maps.src.gmaps_scraper.p0_ledger import GMapsP0Ledger
from packages.scrapers.google_maps.src.gmaps_scraper.tiling import generate_region_grid_tiles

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
def isolated_pg():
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

    db_name = f"tmp_chk_{uuid.uuid4().hex[:8]}"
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


def test_tile_and_section_checkpoint_crash_resume_and_provenance(isolated_pg) -> None:
    db_name, user, conn = isolated_pg
    conn.autocommit = False

    _apply_sql(
        db_name,
        user,
        """
        CREATE SCHEMA raw_dataextraction;
        CREATE SCHEMA staging_dataextraction;
        CREATE SCHEMA kg_observation;

        CREATE TABLE staging_dataextraction.staging_companies (
            id VARCHAR(255) PRIMARY KEY,
            source VARCHAR(100),
            external_id VARCHAR(255),
            name TEXT,
            raw_payload JSONB
        );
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
        """,
    )

    for mig in (
        "027_partition_lifecycle_2027.sql",
        "028_gmaps_p0_reliability.sql",
        "029_stage1_idempotency_constraints.sql",
        "030_gmaps_tile_and_section_checkpoints.sql",
    ):
        sql = (MIGRATIONS_DIR / mig).read_text(encoding="utf-8")
        _apply_sql(db_name, user, sql)
        _apply_sql(db_name, user, sql)  # idempotency

    ledger = GMapsP0Ledger()

    # 1. Child-tile crash-resume simulation
    parent = generate_region_grid_tiles("US", "TX", "restaurant", "task-1", "run-1", step_deg=1.0)[0]
    children = parent.subdivide()
    assert len(children) == 4

    for idx, child in enumerate(children):
        status = ["completed", "blocked", "failed", "pending"][idx]
        ledger.upsert_tile_checkpoint(
            conn,
            run_id="run-1",
            tile_id=child.tile_id,
            parent_tile_id=child.parent_tile_id,
            country_code=child.country_code,
            region_code=child.region_code,
            category_id=child.category,
            depth=child.depth,
            min_lat=child.min_lat,
            max_lat=child.max_lat,
            min_lng=child.min_lng,
            max_lng=child.max_lng,
            status=status,
            attempts=1 if status != "pending" else 0,
            last_error="timeout" if status == "failed" else None,
        )
    # Re-upsert duplicate child to verify idempotency
    ledger.upsert_tile_checkpoint(
        conn,
        run_id="run-1",
        tile_id=children[2].tile_id,
        parent_tile_id=children[2].parent_tile_id,
        country_code="US",
        region_code="TX",
        category_id="restaurant",
        depth=1,
        min_lat=children[2].min_lat,
        max_lat=children[2].max_lat,
        min_lng=children[2].min_lng,
        max_lng=children[2].max_lng,
        status="failed",
        attempts=2,
        last_error="retry_timeout",
    )
    conn.commit()

    incomplete_tiles = ledger.get_incomplete_tiles(conn, run_id="run-1")
    assert len(incomplete_tiles) == 2
    assert {t["status"] for t in incomplete_tiles} == {"failed", "pending"}
    assert all(t["parent_tile_id"] == parent.tile_id for t in incomplete_tiles)

    # 2. Deep-section crash-resume simulation
    sha = "a" * 64
    ledger.upsert_section_checkpoint(
        conn, run_id="run-1", place_id="ChIJ_1", section_name="business_profile",
        status="extracted", artifact_ref="file:///raw/profile.jsonl", payload_sha256=sha,
    )
    ledger.upsert_section_checkpoint(
        conn, run_id="run-1", place_id="ChIJ_1", section_name="operating_hours",
        status="failed", last_error="http_502",
    )
    ledger.upsert_section_checkpoint(
        conn, run_id="run-1", place_id="ChIJ_1", section_name="reviews",
        status="pending",
    )
    ledger.upsert_section_checkpoint(
        conn, run_id="run-1", place_id="ChIJ_1", section_name="popular_times",
        status="unsupported", unavailable_fields=["popular_times"],
    )
    conn.commit()

    incomplete_secs = ledger.get_incomplete_sections(conn, run_id="run-1", place_id="ChIJ_1")
    assert [s["section_name"] for s in incomplete_secs] == ["operating_hours", "reviews"]

    # 3. Field-level provenance round-trip persistence
    obs = build_raw_observation(
        source_id="GOOGLE_MAPS_PLACES",
        external_id="ChIJ_1",
        raw_payload={"name": "Acme Robotics", "rating": 4.7},
        artifact_ref="file:///raw/acme.jsonl",
        tenant_id="tenant-1",
    )
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO staging_dataextraction.staging_companies
                (id, source, external_id, name, tenant_id, content_hash, artifact_ref, source_policy_version, raw_payload)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb);
            """,
            (
                "gm_1", obs["source_id"], obs["external_id"], "Acme Robotics",
                obs["tenant_id"], obs["content_hash"], obs["artifact_ref"],
                obs["source_policy_version"], json.dumps(obs["raw_payload"]),
            ),
        )
        cur.execute(
            """
            INSERT INTO kg_observation.observation_metadata
                (source_name, source_record_id, observed_entity_type, payload_hash_sha256,
                 lakehouse_s3_uri, extracted_summary, observed_at)
            VALUES (%s, %s, 'company', %s, %s, %s::jsonb, %s);
            """,
            (
                obs["source_id"], obs["external_id"], obs["content_hash"],
                obs["artifact_ref"], json.dumps({"field": "rating", "value": 4.7, "confidence": 0.92}),
                obs["collected_at"],
            ),
        )
        conn.commit()
        cur.execute("SELECT content_hash, artifact_ref, tenant_id FROM staging_dataextraction.staging_companies WHERE id = 'gm_1'")
        row = cur.fetchone()
        assert row == (obs["content_hash"], obs["artifact_ref"], "tenant-1")


def test_parse_place_details_with_status_populated_payload() -> None:
    p = [None] * 210
    p[4] = [None] * 9
    p[4][7] = 4.6
    p[4][8] = 128
    p[30] = "America/Chicago"
    p[67] = 1
    p[157] = "https://lh5.googleusercontent.com/photo1"
    p[203] = [[["Monday", 1, None, [["9 AM–5 PM"]]]]]
    p[100] = [None, [["accessibility", "Accessibility", [["wheelchair", "Wheelchair accessible", [None, [[True, "Yes"]]]]]]]]
    raw = ")]}'\n" + json.dumps([[None, [None, [None] * 14 + [p]]]])

    res = parse_place_details_with_status(raw, cid="12345")
    assert res["timezone"] == "America/Chicago"
    assert res["rating"] == 4.6
    assert res["review_count"] == 128
    assert res["claimed_status"] == 1
    assert len(res["hours"]) == 1
    assert len(res["attributes"]) == 1
    assert res["section_statuses"]["business_profile"] == "extracted"
    assert res["section_statuses"]["operating_hours"] == "extracted"
    assert res["section_statuses"]["attributes"] == "extracted"
    assert res["section_statuses"]["photos"] == "extracted"
    assert res["section_statuses"]["popular_times"] == "unsupported"
    assert "popular_times" in res["unavailable_fields"]

    # Blocked and malformed payloads are explicitly classified
    blocked = parse_place_details_with_status("unusual traffic detected", cid="12345")
    assert blocked["section_statuses"]["business_profile"] == "blocked"
    malformed = parse_place_details_with_status(")]}'\n{bad-json", cid="12345")
    assert malformed["section_statuses"]["business_profile"] == "parse_error"


def test_all_50_us_and_32_mx_regions_polygon_vs_bbox_coverage() -> None:
    assert len(US_STATE_BOUNDS) == 50
    assert len(MEXICO_ENTITY_BOUNDS) == 32
    assert len(IRREGULAR_STATE_POLYGONS) == 7

    for cc, regions in (("US", US_STATE_BOUNDS), ("MX", MEXICO_ENTITY_BOUNDS)):
        for rc in regions:
            tiles = generate_region_grid_tiles(cc, rc, "restaurant", "t1", "r1", step_deg=1.5, clip_to_polygon=True)
            assert len(tiles) >= 1, f"Zero tiles generated for {cc}-{rc}"
            tile_dicts = [{"min_lat": t.min_lat, "max_lat": t.max_lat, "min_lng": t.min_lng, "max_lng": t.max_lng} for t in tiles]
            cov = validate_tile_coverage(cc, rc, tile_dicts)
            assert cov["coverage_ratio"] == 1.0, f"Incomplete coverage for {cc}-{rc}: {cov}"
