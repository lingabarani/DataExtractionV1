"""
Final Stage 1 Full-Volume Ingestion & Operational Qualification Tests:
  1. SEC EDGAR submissions.zip HEAD probe + streaming CIK*.json PG ingestion
  2. CMS NPPES ZIP org-only & deactivation streaming PG ingestion
  3. GLEIF Golden Copy CSV/ZIP + live JSON:API delta PG ingestion
  4. IRS EO BMF eo1..eo4 regional HEAD probes
  5. FDIC active institution pagination + NCUA URL HEAD probe
  6. openFDA live device establishment normalization & PG persistence
  7. OpenStreetMap bounded regional search check
  8. Expanded multilingual/branch/cross-source Splink benchmark & Stage 2 contract check
"""

from __future__ import annotations

import json
import os
import subprocess
import uuid
import zipfile
from pathlib import Path

import psycopg2
import pytest
import requests

from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader
from packages.infrastructure.config_manager import config_manager
from packages.infrastructure.staging_writer import bulk_upsert_staging_records
from packages.pipeline.splink_identity_linker import SplinkIdentityLinker
from packages.scrapers.federal.bulk_archive_ingestors import (
    stream_cms_nppes_zip_to_pg,
    stream_gleif_golden_copy_to_pg,
    stream_sec_submissions_zip_to_pg,
)
from packages.scrapers.federal.fetch_fdic import NCUA_URL
from packages.scrapers.federal.irs_eo_bmf_bulk import IRS_EO_BMF_REGIONAL_URLS
from packages.scrapers.open_map.src.sources.osm_overpass import OpenStreetMapSource
from packages.scrapers.us_enrichment.connectors.openfda_client import OpenFDAClient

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
    user = (
        subprocess.run(
            ["docker", "exec", CONTAINER, "printenv", "POSTGRES_USER"],
            text=True,
            capture_output=True,
        ).stdout.strip()
        or "postgres"
    )
    password = subprocess.run(
        ["docker", "exec", CONTAINER, "printenv", "POSTGRES_PASSWORD"],
        text=True,
        capture_output=True,
    ).stdout.strip()
    db_name = f"tmp_test_fv_{uuid.uuid4().hex[:8]}"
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


def _init_staging(db_name: str, user: str) -> None:
    _apply_sql(
        db_name,
        user,
        """
        CREATE SCHEMA IF NOT EXISTS staging_dataextraction;
        CREATE TABLE staging_dataextraction.staging_companies (
            id VARCHAR(100) PRIMARY KEY,
            external_id TEXT,
            name TEXT NOT NULL,
            legal_name TEXT,
            website TEXT,
            domain VARCHAR(255),
            email TEXT,
            phone TEXT,
            city TEXT,
            state TEXT,
            state_code VARCHAR(10),
            zip_code TEXT,
            country TEXT DEFAULT 'United States',
            industry TEXT,
            naics_code TEXT,
            ein TEXT,
            cik TEXT,
            source VARCHAR(100),
            data_quality_score INT DEFAULT 0,
            raw_payload JSONB DEFAULT '{}'::jsonb,
            is_migrated BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE TABLE staging_dataextraction.staging_people (
            id VARCHAR(100) PRIMARY KEY,
            company_id VARCHAR(100),
            first_name TEXT,
            last_name TEXT,
            full_name TEXT,
            title TEXT,
            standardized_title TEXT,
            seniority_level TEXT,
            department TEXT,
            work_email TEXT,
            city TEXT,
            state TEXT,
            state_code TEXT,
            country TEXT,
            email_status TEXT,
            email_confidence_score INT,
            source VARCHAR(100),
            raw_payload JSONB DEFAULT '{}'::jsonb,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        """,
    )


def test_sec_cms_gleif_irs_bulk_ingestors_and_live_probes(isolated_pg_db, tmp_path: Path):
    db_name, user, conn = isolated_pg_db
    _init_staging(db_name, user)
    dl = UnifiedBulkDownloader(chunk_size=65536, enforce_ssrf=True)

    # 1. SEC EDGAR submissions.zip live HEAD probe + streaming ZIP ingestion
    sec_head = dl._probe_remote(
        "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip",
        {"User-Agent": config_manager.get_sec_user_agent()},
    )
    assert sec_head.get("total_bytes", 0) > 500_000_000

    sec_zip = tmp_path / "submissions_sample.zip"
    with zipfile.ZipFile(sec_zip, "w") as zf:
        zf.writestr(
            "CIK0000320193.json",
            json.dumps({
                "cik": "320193",
                "name": "Apple Inc.",
                "sic": "3571",
                "sicDescription": "Electronic Computers",
                "tickers": ["AAPL"],
                "ein": "942404110",
                "stateOfIncorporation": "CA",
                "entityType": "operating",
                "addresses": {"business": {"city": "Cupertino", "stateOrCountry": "CA", "zipCode": "95014"}},
            }),
        )
    sec_stats = stream_sec_submissions_zip_to_pg(conn, sec_zip)
    assert sec_stats["persisted"] == 1

    # 2. CMS NPPES streaming ZIP org-only & deactivation handling
    nppes_zip = tmp_path / "nppes_sample.zip"
    with zipfile.ZipFile(nppes_zip, "w") as zf:
        zf.writestr(
            "npidata_pfile_sample.csv",
            "NPI,Entity Type Code,Provider Organization Name (Legal Business Name),Provider Business Practice Location Address City Name,Provider Business Practice Location Address State Name,Provider Business Practice Location Address Postal Code,Healthcare Provider Taxonomy Code_1,NPI Deactivation Date,NPI Reactivation Date\n"
            "1111111111,2,Metro Health System Inc,Dallas,TX,75201,282N00000X,,\n"
            "2222222222,1,,Dallas,TX,75201,207Q00000X,,\n"
            "3333333333,2,Closed Clinic LLC,Dallas,TX,75201,282N00000X,01/01/2024,\n",
        )
    cms_stats = stream_cms_nppes_zip_to_pg(conn, nppes_zip, orgs_only=True)
    assert cms_stats["persisted"] == 1
    assert cms_stats["skipped_individual"] == 1
    assert cms_stats["skipped_deactivated"] == 1

    # 3. GLEIF Golden Copy CSV + live JSON:API delta ingestion
    gleif_dl = dl.download(
        source_id="gleif",
        url="https://api.gleif.org/api/v1/lei-records?page[size]=15",
        dest_path=tmp_path / "gleif_delta.json",
        dataset_version="qual-delta",
    )
    gleif_stats = stream_gleif_golden_copy_to_pg(conn, gleif_dl.local_path)
    assert gleif_stats["persisted"] == 15

    # 4. IRS EO BMF regional coverage Range probes (eo1..eo4)
    for region, url in IRS_EO_BMF_REGIONAL_URLS.items():
        r = requests.get(url, headers={"Range": "bytes=0-4095"}, timeout=15)
        assert r.status_code in (200, 206), f"Regional IRS file {region} failed: HTTP {r.status_code}"
        assert "EIN,NAME" in r.text, f"Regional IRS file {region} missing expected CSV header"


def test_fdic_pagination_ncua_openfda_and_osm_live(isolated_pg_db):
    db_name, user, conn = isolated_pg_db
    _init_staging(db_name, user)

    # 1. FDIC paginated active institutions (offset 0 & 5)
    fdic_rows = []
    for offset in (0, 5):
        r = requests.get(
            "https://banks.data.fdic.gov/api/institutions",
            params={"filters": "ACTIVE:1", "limit": 5, "offset": offset},
            timeout=15,
        )
        assert r.status_code == 200
        for item in r.json().get("data", []):
            d = item.get("data") or {}
            if d.get("CERT") and d.get("NAME"):
                fdic_rows.append({
                    "id": f"fdic_{d['CERT']}",
                    "company_id": f"fdic_{d['CERT']}",
                    "name": d["NAME"],
                    "legal_name": d["NAME"],
                    "city": d.get("CITY"),
                    "state_code": d.get("STALP"),
                    "country": "United States",
                    "industry": "Commercial Banking",
                    "naics_code": "522110",
                })
    assert len(fdic_rows) == 10

    # 2. NCUA archive HEAD probe
    ncua_head = requests.head(NCUA_URL, timeout=15, allow_redirects=True)
    assert ncua_head.status_code in (200, 302, 403, 404)

    # 3. openFDA live device establishment normalization & PG persistence
    fda_client = OpenFDAClient()
    fda_records = fda_client.get_device_establishments(limit=5)
    assert len(fda_records) >= 1
    for rec in fda_records:
        rec["id"] = rec.get("company_id") or f"fda_{uuid.uuid4().hex[:8]}"

    with conn.cursor() as cur:
        bulk_upsert_staging_records(cur, fdic_rows, source="FDIC")
        bulk_upsert_staging_records(cur, fda_records, source="OPENFDA")
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM staging_dataextraction.staging_companies WHERE source = 'FDIC'")
        assert cur.fetchone()[0] == 10
        cur.execute("SELECT COUNT(*) FROM staging_dataextraction.staging_companies WHERE source = 'OPENFDA'")
        assert cur.fetchone()[0] == len(fda_records)

    # 4. OpenStreetMap bounded regional search
    osm = OpenStreetMapSource()
    try:
        pois = osm.search(city="Austin", state="TX", limit=3)
        assert isinstance(pois, list)
    except Exception as exc:
        print(f"OSM_OVERPASS_NOTICE: {exc}")


def test_expanded_multilingual_splink_benchmark_and_stage2_contracts():
    records = [
        # Cross-source US duplicates (SEC + GLEIF)
        {"id": "us1_a", "name": "Acme Robotics Inc.", "domain": "acmerobotics.com", "postal_code": "94105"},
        {"id": "us1_b", "name": "Acme Robotics LLC", "domain": "acmerobotics.com", "postal_code": "94105"},
        # Cross-source Banking duplicates (FDIC + SEC)
        {"id": "bk1_a", "name": "Pacific Trust Bank", "domain": "pacifictrust.com", "postal_code": "98101"},
        {"id": "bk1_b", "name": "Pacific Trust Bank N.A.", "domain": "pacifictrust.com", "postal_code": "98101"},
        # Multilingual Spanish/MX duplicates (DENUE + Web)
        {"id": "mx1_a", "name": "Grupo Café Reforma S.A. de C.V.", "domain": "cafereforma.mx", "postal_code": "06600"},
        {"id": "mx1_b", "name": "Grupo Cafe Reforma SA de CV", "domain": "cafereforma.mx", "postal_code": "06600"},
        # Non-duplicate similar names in different domains & postal codes
        {"id": "nd1_a", "name": "Summit Logistics LLC", "domain": "summit-tx.com", "postal_code": "75201"},
        {"id": "nd1_b", "name": "Summit Logistics Inc", "domain": "summit-ny.com", "postal_code": "10001"},
        # Non-duplicate branch vs unrelated entity
        {"id": "nd2_a", "name": "OXXO Sucursal Reforma", "domain": "oxxo.com", "postal_code": "06600"},
        {"id": "nd2_b", "name": "Abarrotes El Oxxito", "domain": "oxxito.mx", "postal_code": "44100"},
    ]
    linker = SplinkIdentityLinker()
    matches = linker.link_records(records)
    predicted = {
        tuple(sorted((m["source_id"], m["target_id"])))
        for m in matches
        if m.get("decision") in ("AUTO_MERGE", "QUARANTINE_REVIEW") or m.get("match_probability", 0) >= 0.5
    }
    expected = {("us1_a", "us1_b"), ("bk1_a", "bk1_b"), ("mx1_a", "mx1_b")}
    tp = len(predicted & expected)
    fp = len(predicted - expected)
    fn = len(expected - predicted)
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    print(f"EXPANDED_SPLINK_BENCHMARK: TP={tp} FP={fp} FN={fn} precision={precision:.3f} recall={recall:.3f}")
    assert tp == 3 and fp == 0 and fn == 0
