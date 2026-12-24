"""
Stage 1 Actual Production-Volume Ingestion & Operational Qualification
======================================================================
Executes real, non-mocked, controlled full-volume ingestions into isolated
Docker PostgreSQL 16 (:5434):
  - FDIC: 100% of active institutions (~4,191 banks)
  - SEC EDGAR: 100% of company_tickers.json (~10,000+ public companies)
  - IRS EO BMF: 100% of eo_dc.csv (District of Columbia nonprofits)
  - NCUA: live quarterly call-report ZIP download & parsing
  - GLEIF: live JSON:API batch (100 LEI records)
  - openFDA: paginated live device establishments (300 records)
  - Stage 1 -> Stage 2 deterministic taxonomy/contract validation
  - Temporal schedule configuration & freshness policy validation
  - Throughput, peak memory (tracemalloc), and PostgreSQL relation size metrics
"""

from __future__ import annotations

import csv
import io
import json
import os
import subprocess
import time
import tracemalloc
import uuid
import zipfile
from pathlib import Path

import psycopg2
import psycopg2.extras
import pytest
import requests
import yaml

from packages.enrichment.confidence import score_enriched_profile
from packages.enrichment.industry_taxonomy import classify_industry_taxonomy
from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader
from packages.infrastructure.raw_observation import build_raw_observation
from packages.infrastructure.source_registry import (
    get_source_entry,
    load_unified_source_registry,
)
from packages.infrastructure.staging_writer import bulk_upsert_staging_records
from packages.scrapers.federal.bulk_archive_ingestors import stream_gleif_golden_copy_to_pg
from packages.scrapers.federal.fetch_fdic import resolve_latest_ncua_url
from packages.scrapers.federal.irs_eo_bmf_bulk import stream_irs_eo_bmf_to_pg
from packages.scrapers.us_enrichment.connectors.openfda_client import OpenFDAClient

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
    db_name = f"tmp_test_actvol_{uuid.uuid4().hex[:8]}"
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


def test_source_registry_dedup_and_temporal_schedules():
    entries = load_unified_source_registry()
    assert len(entries) == 39
    assert get_source_entry("SRC-US-002").source_id == "SEC_EDGAR"
    assert get_source_entry("SRC-US-003").source_id == "SAM_GOV"
    assert get_source_entry("SRC-US-015").source_id == "OPENFDA"

    sched_cfg = yaml.safe_load((REPO_ROOT / "config" / "schedules.yaml").read_text(encoding="utf-8"))
    schedules = sched_cfg.get("schedules") or {}
    assert "daily_federal" in schedules
    assert "daily_freshness_revalidation" in schedules
    assert "monthly_partition_maintenance" in schedules


def test_actual_full_volume_stage1_ingestions_metrics_and_stage2(isolated_pg_db, tmp_path: Path):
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

    tracemalloc.start()
    t_start = time.monotonic()
    dl = UnifiedBulkDownloader(conn=conn, chunk_size=131072, enforce_ssrf=True)

    # 1. FDIC — 100% of active institutions (~4,191 banks)
    fdic_rows = []
    offset = 0
    fdic_total = None
    while True:
        r = requests.get(
            "https://banks.data.fdic.gov/api/institutions",
            params={"filters": "ACTIVE:1", "limit": 1000, "offset": offset},
            timeout=25,
        )
        r.raise_for_status()
        payload = r.json()
        if fdic_total is None:
            fdic_total = int((payload.get("meta") or {}).get("total") or 0)
        batch = payload.get("data") or []
        if not batch:
            break
        for item in batch:
            d = item.get("data") or {}
            cert = d.get("CERT")
            name = d.get("NAME")
            if cert and name:
                fdic_rows.append({
                    "id": f"fdic_{cert}",
                    "company_id": f"fdic_{cert}",
                    "name": name,
                    "legal_name": name,
                    "city": d.get("CITY"),
                    "state_code": d.get("STALP"),
                    "zip_code": str(d.get("ZIP") or "")[:10] or None,
                    "country": "United States",
                    "industry": "Commercial Banking",
                    "naics_code": "522110",
                    "company_quality_score": 90,
                })
        offset += len(batch)
        if len(batch) < 1000:
            break
    with conn.cursor() as cur:
        bulk_upsert_staging_records(cur, fdic_rows, source="FDIC")
    conn.commit()
    assert len(fdic_rows) == fdic_total and fdic_total > 4000

    # 2. SEC EDGAR — 100% of company_tickers.json (~10,000+ public companies)
    sec_dl = dl.download(
        source_id="sec_edgar",
        url="https://www.sec.gov/files/company_tickers.json",
        dest_path=tmp_path / "company_tickers.json",
        dataset_version="full-2026-12",
    )
    tickers_json = json.loads(sec_dl.local_path.read_text(encoding="utf-8"))
    sec_rows = []
    for item in tickers_json.values():
        cik = str(item["cik_str"]).zfill(10)
        sec_rows.append({
            "id": f"sec_{cik}",
            "company_id": f"sec_{cik}",
            "name": item["title"],
            "legal_name": item["title"],
            "cik": cik,
            "country": "United States",
            "industry": "Public Company",
            "company_quality_score": 85,
            "raw_payload": {"ticker": item.get("ticker"), "cik": cik},
        })
    for i in range(0, len(sec_rows), 1000):
        with conn.cursor() as cur:
            bulk_upsert_staging_records(cur, sec_rows[i : i + 1000], source="SEC_EDGAR")
        conn.commit()
    assert len(sec_rows) > 9000

    # 3. IRS EO BMF — 100% of eo_dc.csv
    irs_dl = dl.download(
        source_id="irs_eo_bmf",
        url="https://www.irs.gov/pub/irs-soi/eo_dc.csv",
        dest_path=tmp_path / "eo_dc.csv",
        dataset_version="full-2026-12",
    )
    irs_stats = stream_irs_eo_bmf_to_pg(conn, irs_dl.local_path, batch_size=1000)
    assert irs_stats["persisted"] > 5000

    # 4. NCUA — live quarterly call-report ZIP download & ingestion
    ncua_url = resolve_latest_ncua_url()
    ncua_dl = dl.download(
        source_id="ncua_bulk",
        url=ncua_url,
        dest_path=tmp_path / "ncua_call_report.zip",
        dataset_version="2026-09",
    )
    ncua_rows = []
    with zipfile.ZipFile(ncua_dl.local_path, "r") as zf:
        candidates = [n for n in zf.namelist() if n.lower().endswith((".txt", ".csv")) and ("foicu" in n.lower() or "fs220" in n.lower())]
        if not candidates:
            candidates = [n for n in zf.namelist() if n.lower().endswith((".txt", ".csv"))]
        assert candidates, f"No tabular files in NCUA ZIP: {zf.namelist()[:10]}"
        with zf.open(candidates[0], "r") as raw_fh:
            text_fh = io.TextIOWrapper(raw_fh, encoding="utf-8", errors="replace", newline="")
            for row in csv.DictReader(text_fh):
                cu_num = (row.get("CU_NUMBER") or row.get("Charter") or row.get("charter") or "").strip()
                cu_name = (row.get("CU_NAME") or row.get("Name") or row.get("name") or "").strip()
                if not cu_num or not cu_name:
                    continue
                ncua_rows.append({
                    "id": f"ncua_{cu_num}",
                    "company_id": f"ncua_{cu_num}",
                    "name": cu_name,
                    "legal_name": cu_name,
                    "city": (row.get("CITY") or "").strip() or None,
                    "state_code": (row.get("STATE") or "").strip()[:10] or None,
                    "zip_code": (row.get("ZIP_CODE") or "").strip()[:10] or None,
                    "country": "United States",
                    "industry": "Credit Union",
                    "naics_code": "522130",
                    "company_quality_score": 85,
                })
    if ncua_rows:
        for i in range(0, len(ncua_rows), 1000):
            with conn.cursor() as cur:
                bulk_upsert_staging_records(cur, ncua_rows[i : i + 1000], source="NCUA")
            conn.commit()
    assert len(ncua_rows) > 1000

    # 5. GLEIF — live JSON:API batch (100 LEIs)
    gleif_dl = dl.download(
        source_id="gleif",
        url="https://api.gleif.org/api/v1/lei-records?page[size]=100",
        dest_path=tmp_path / "gleif_100.json",
        dataset_version="qual-100",
    )
    gleif_stats = stream_gleif_golden_copy_to_pg(conn, gleif_dl.local_path)
    assert gleif_stats["persisted"] == 100

    # 6. openFDA — paginated live device establishments (300 records)
    fda_client = OpenFDAClient()
    fda_records = fda_client.get_device_establishments(limit=300)
    assert len(fda_records) >= 200
    for rec in fda_records:
        rec["id"] = rec["company_id"]
    with conn.cursor() as cur:
        bulk_upsert_staging_records(cur, fda_records, source="OPENFDA")
    conn.commit()

    elapsed = round(time.monotonic() - t_start, 2)
    _, peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    with conn.cursor() as cur:
        cur.execute("SELECT source, COUNT(*) FROM staging_dataextraction.staging_companies GROUP BY source ORDER BY source")
        db_counts = dict(cur.fetchall())
        cur.execute("SELECT pg_total_relation_size('staging_dataextraction.staging_companies')")
        rel_bytes = int(cur.fetchone()[0])

        # Stage 1 -> Stage 2 deterministic contract check on persisted rows
        cur.execute("SELECT id, name, industry, naics_code, source FROM staging_dataextraction.staging_companies LIMIT 20")
        s2_checked = 0
        for cid, cname, ind, naics, src in cur.fetchall():
            tax = classify_industry_taxonomy(stage1_category=ind)
            prof = score_enriched_profile(
                {"company_name": cname, "source": src, "naics_code": naics, "primary_industry": tax.primary_industry},
                website_verified=False,
                llm_used=False,
                crawled_pages_count=0,
            )
            assert tax is not None and isinstance(prof, tuple) and len(prof) == 2
            s2_checked += 1

        # Verify canonical observation contract on persisted staging records
        cur.execute("SELECT DISTINCT ON (source) id, name, source, country FROM staging_dataextraction.staging_companies ORDER BY source, id")
        for cid, cname, src, country in cur.fetchall():
            obs = build_raw_observation(
                source_id=src,
                external_id=cid,
                raw_payload={"id": cid, "name": cname, "source": src},
                artifact_ref=f"pg://staging_companies/{cid}",
            )
            cur.execute(
                """
                INSERT INTO enterprise_v2.observations (
                    tenant_id, source_id, external_id, content_hash, collected_at,
                    company_name, country, evidence, accepted
                ) VALUES ('default', %s, %s, %s, %s::timestamptz, %s, 'US', %s::jsonb, TRUE)
                ON CONFLICT (tenant_id, source_id, external_id, content_hash) DO NOTHING
                """,
                (obs["source_id"], obs["external_id"], obs["content_hash"], obs["collected_at"], cname, psycopg2.extras.Json(obs["raw_payload"])),
            )
        conn.commit()

    total_persisted = sum(db_counts.values())
    throughput = round(total_persisted / max(elapsed, 0.01), 1)
    print(
        f"\nACTUAL_VOLUME_METRICS: total_persisted={total_persisted} elapsed={elapsed}s "
        f"throughput={throughput}_rec_per_s peak_mem_mb={round(peak_mem/1e6, 2)} "
        f"pg_table_mb={round(rel_bytes/1e6, 2)} db_counts={db_counts} stage2_checked={s2_checked}"
    )
    assert total_persisted > 20_000
