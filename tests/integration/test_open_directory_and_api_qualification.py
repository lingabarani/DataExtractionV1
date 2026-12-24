"""
Open Directory, Existing API-Key, Bulk Ingestion, Stage 3 Splink & Temporal Qualification.
Uses isolated Docker PostgreSQL 16 (:5434) and Temporal (:7233).
"""

from __future__ import annotations

import csv
import json
import os
import re
import socket
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import psycopg2.extras
import pytest
import requests
from temporalio.client import Client
from temporalio.worker import Worker

from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader
from packages.infrastructure.raw_observation import build_raw_observation
from packages.infrastructure.source_registry import load_unified_source_registry
from packages.infrastructure.staging_writer import bulk_upsert_staging_records
from packages.temporal.activities.open_data_activities import (
    run_bea_extraction_activity,
    run_bls_extraction_activity,
    run_census_cbp_extraction_activity,
    run_datagov_extraction_activity,
    run_eia_extraction_activity,
    run_openfda_extraction_activity,
    run_sam_gov_extraction_activity,
    run_usgs_extraction_activity,
)
from packages.temporal.workflows.open_data_ingestion_workflow import OpenDataIngestionWorkflow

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


def _temporal_ready() -> bool:
    try:
        with socket.create_connection(("127.0.0.1", 7233), timeout=1.5):
            return True
    except OSError:
        return False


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
    db_name = f"tmp_test_od_{uuid.uuid4().hex[:8]}"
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


def test_source_registry_inventory_complete():
    entries = load_unified_source_registry()
    assert len(entries) == 39
    ids = {e.source_id for e in entries}
    for expected in ("SEC_EDGAR", "SAM_GOV", "USASPENDING", "PROPUBLICA_990", "SRC-US-008", "SRC-US-010", "MX:denue", "MX:denue_bulk"):
        assert expected in ids
    # Consolidated duplicate discovery IDs resolve cleanly to canonical entries
    assert "SRC-US-002" not in ids


def test_bulk_downloads_pg_persistence_idempotency_and_splink_stage3(isolated_pg_db, tmp_path: Path):
    db_name, user, conn = isolated_pg_db
    _apply_sql(
        db_name,
        user,
        """
        CREATE SCHEMA IF NOT EXISTS raw_dataextraction;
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
    for mig in ("024_v2_observation_master_search.sql", "029_stage1_idempotency_constraints.sql", "031_bulk_ingestion_checkpoints.sql"):
        _apply_sql(db_name, user, (MIGRATIONS_DIR / mig).read_text(encoding="utf-8"))

    dl = UnifiedBulkDownloader(conn=conn, chunk_size=65536, enforce_ssrf=True)

    # 1. SEC EDGAR complete company_tickers.json -> bounded 100-record PG ingestion
    sec_res = dl.download(
        source_id="sec_edgar",
        url="https://www.sec.gov/files/company_tickers.json",
        dest_path=tmp_path / "company_tickers.json",
        dataset_version="qual-2026-12",
    )
    tickers_data = json.loads(sec_res.local_path.read_text(encoding="utf-8"))
    sec_records = []
    for item in list(tickers_data.values())[:100]:
        cik = str(item["cik_str"]).zfill(10)
        sec_records.append({
            "id": f"sec_{cik}",
            "company_id": f"sec_{cik}",
            "name": item["title"],
            "legal_name": item["title"],
            "cik": cik,
            "country": "United States",
            "company_quality_score": 85,
        })

    # 2. IRS EO BMF complete eo_dc.csv -> bounded 100-record PG ingestion
    irs_res = dl.download(
        source_id="irs_eo_bmf",
        url="https://www.irs.gov/pub/irs-soi/eo_dc.csv",
        dest_path=tmp_path / "eo_dc.csv",
        dataset_version="qual-2026-12",
    )
    irs_records = []
    with open(irs_res.local_path, "r", encoding="utf-8", errors="replace") as fh:
        for row in csv.DictReader(fh):
            if len(irs_records) >= 100:
                break
            ein = (row.get("EIN") or "").strip()
            name = (row.get("NAME") or "").strip()
            if not ein or not name:
                continue
            irs_records.append({
                "id": f"irs_{ein}",
                "company_id": f"irs_{ein}",
                "name": name,
                "legal_name": name,
                "ein": ein,
                "city": (row.get("CITY") or "").strip() or None,
                "state_code": (row.get("STATE") or "").strip() or None,
                "zip_code": (row.get("ZIP") or "").strip() or None,
                "country": "United States",
                "company_quality_score": 80,
            })

    # 3. GLEIF sample (10 records) -> PG ingestion
    gleif_res = dl.download(
        source_id="gleif",
        url="https://api.gleif.org/api/v1/lei-records?page[size]=10",
        dest_path=tmp_path / "gleif_10.json",
        dataset_version="qual-2026-12",
    )
    gleif_json = json.loads(gleif_res.local_path.read_text(encoding="utf-8"))
    gleif_records = []
    for item in gleif_json.get("data", []):
        lei = item.get("id")
        ent = (item.get("attributes") or {}).get("entity") or {}
        lname = (ent.get("legalName") or {}).get("name")
        addr = ent.get("legalAddress") or {}
        if lei and lname:
            gleif_records.append({
                "id": f"gleif_{lei}",
                "company_id": f"gleif_{lei}",
                "name": lname,
                "legal_name": lname,
                "city": addr.get("city"),
                "state_code": (addr.get("region") or "")[:10] or None,
                "country": addr.get("country") or "US",
                "company_quality_score": 90,
            })

    # 4. FDIC live API sample (10 records) -> PG ingestion
    fdic_resp = requests.get("https://banks.data.fdic.gov/api/institutions", params={"limit": 10}, timeout=15)
    assert fdic_resp.status_code == 200
    fdic_records = []
    for row in fdic_resp.json().get("data", []):
        d = row.get("data") or {}
        cert = d.get("CERT")
        name = d.get("NAME")
        if cert and name:
            fdic_records.append({
                "id": f"fdic_{cert}",
                "company_id": f"fdic_{cert}",
                "name": name,
                "legal_name": name,
                "city": d.get("CITY"),
                "state_code": d.get("STALP"),
                "zip_code": str(d.get("ZIP") or "") or None,
                "country": "United States",
                "industry": "Commercial Banking",
                "naics_code": "522110",
                "company_quality_score": 90,
            })

    # 5. CMS NPPES bounded Range: bytes=0-65535 probe on real ~1 GB ZIP
    nppes_idx = dl.download(
        source_id="cms_npi",
        url="https://download.cms.gov/nppes/NPI_Files.html",
        dest_path=tmp_path / "npi_files.html",
        dataset_version="qual-2026-12",
    )
    zips = re.findall(r'NPPES_Data_Dissemination[^"\'\s<>]+\.zip', nppes_idx.local_path.read_text(encoding="utf-8", errors="replace"))
    assert len(zips) >= 1
    zip_url = zips[0] if zips[0].startswith("http") else f"https://download.cms.gov/nppes/{zips[0].lstrip('./')}"
    range_resp = requests.get(zip_url, headers={"Range": "bytes=0-65535"}, timeout=20)
    assert range_resp.status_code == 206 and len(range_resp.content) == 65536

    # Persist all 4 batches twice -> verify idempotency
    with conn.cursor() as cur:
        for _ in range(2):
            bulk_upsert_staging_records(cur, sec_records, source="SEC_EDGAR")
            bulk_upsert_staging_records(cur, irs_records, source="IRS_EO_BMF")
            bulk_upsert_staging_records(cur, gleif_records, source="GLEIF")
            bulk_upsert_staging_records(cur, fdic_records, source="FDIC")
        conn.commit()

        cur.execute("SELECT source, COUNT(*) FROM staging_dataextraction.staging_companies GROUP BY source ORDER BY source")
        counts = dict(cur.fetchall())
        assert counts["SEC_EDGAR"] == 100
        assert counts["IRS_EO_BMF"] == 100
        assert counts["GLEIF"] == len(gleif_records)
        assert counts["FDIC"] == len(fdic_records)

        # Verify Stage 3 Splink entity resolution compatibility on persisted PG rows
        cur.execute("SELECT id, name, domain, state_code, country FROM staging_dataextraction.staging_companies LIMIT 25")
        splink_input = [
            {
                "unique_id": r[0],
                "company_name": r[1],
                "domain": r[2] or "",
                "state": r[3] or "",
                "country": r[4] or "US",
            }
            for r in cur.fetchall()
        ]
    from packages.pipeline.splink_identity_linker import SplinkIdentityLinker
    linker = SplinkIdentityLinker()
    result = linker.link_records(splink_input)
    assert result is not None


@pytest.mark.asyncio
async def test_temporal_open_data_workflow_dry_run():
    if not _temporal_ready():
        pytest.skip("Temporal server not running on 127.0.0.1:7233")
    client = await Client.connect("127.0.0.1:7233")
    q_name = "federal-ingestion"
    activities = [
        run_sam_gov_extraction_activity,
        run_census_cbp_extraction_activity,
        run_openfda_extraction_activity,
        run_bls_extraction_activity,
        run_bea_extraction_activity,
        run_eia_extraction_activity,
        run_usgs_extraction_activity,
        run_datagov_extraction_activity,
    ]
    async with Worker(
        client,
        task_queue=q_name,
        workflows=[OpenDataIngestionWorkflow],
        activities=activities,
    ):
        res = await client.execute_workflow(
            OpenDataIngestionWorkflow.run,
            {"mode": "incremental", "dry_run": True},
            id=f"wf-od-qual-{uuid.uuid4().hex[:8]}",
            task_queue=q_name,
        )
    assert res["sources_run"] == 8
    assert res["sources_successful"] == 8
    assert res["sources_failed"] == 0
