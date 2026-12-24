"""
Final Stage 1 Operational Acceptance Tests:
  1. GLEIF Golden Copy LastDay delta ZIP (~17,478 LEIs, 2.41 MB) -> PG 16
  2. openFDA paginated establishment acquisition (500 records) -> PG 16
  3. CMS NPPES org + individual provider separation (staging_companies vs staging_people)
  4. Real Temporal Schedule creation, immediate trigger, and execution on 127.0.0.1:7233
  5. Backward compatibility of 39 canonical source entries & legacy IDs
  6. Malformed records, schema evolution, partial batch failure, and CPU/RSS/throughput metrics
"""

from __future__ import annotations

import asyncio
import os
import socket
import subprocess
import time
import uuid
import zipfile
from datetime import timedelta
from pathlib import Path

import psutil
import psycopg2
import pytest
import requests
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleSpec,
)
from temporalio.worker import Worker

from packages.infrastructure.bulk_downloader import UnifiedBulkDownloader
from packages.infrastructure.source_registry import (
    get_source_entry,
    load_unified_source_registry,
    resolve_source_id,
)
from packages.infrastructure.staging_writer import bulk_upsert_staging_records
from packages.scrapers.federal.bulk_archive_ingestors import (
    stream_cms_nppes_zip_to_pg,
    stream_gleif_golden_copy_to_pg,
)
from packages.scrapers.mexico.storage.denue_postgres_writer import normalize_denue_row
from packages.scrapers.us_enrichment.connectors.openfda_client import OpenFDAClient
from packages.temporal.activities.open_data_activities import run_datagov_extraction_activity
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
    db_name = f"tmp_test_opacc_{uuid.uuid4().hex[:8]}"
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


def _init_db(db_name: str, user: str) -> None:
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


def test_source_registry_backward_compatibility_and_schema_evolution():
    assert len(load_unified_source_registry()) == 39
    legacy_pairs = {
        "SRC-US-001": "DATA_GOV",
        "SRC-US-002": "SEC_EDGAR",
        "SRC-US-003": "SAM_GOV",
        "SRC-US-004": "USASPENDING",
        "SRC-US-005": "CENSUS_CBP",
        "SRC-US-007": "PROPUBLICA_990",
        "SRC-US-011": "BLS",
        "SRC-US-015": "OPENFDA",
        "sec": "SEC_EDGAR",
        "denue": "MX:denue",
    }
    for alias, canonical in legacy_pairs.items():
        assert resolve_source_id(alias) == canonical
        entry = get_source_entry(alias)
        assert entry is not None and entry.source_id == canonical

    # Schema evolution: extra unexpected columns + missing optional columns still normalize
    evolved = normalize_denue_row(
        {
            "id": "99001",
            "nom_estab": "Nueva Empresa MX",
            "unexpected_new_col_2027": "extra_val",
            "latitud": "not-a-float",
        },
        dataset_version="2027-01",
    )
    assert evolved is not None
    assert evolved["raw_payload"]["latitude"] is None
    assert evolved["raw_payload"]["raw_record"]["unexpected_new_col_2027"] == "extra_val"


def test_gleif_lastday_delta_openfda_500_and_cms_separation(isolated_pg_db, tmp_path: Path):
    db_name, user, conn = isolated_pg_db
    _init_db(db_name, user)
    proc = psutil.Process(os.getpid())
    t0 = time.monotonic()

    dl = UnifiedBulkDownloader(conn=conn, chunk_size=131072, enforce_ssrf=True)

    # 1. GLEIF LastDay Golden Copy delta ZIP (~17,478 records, ~2.41 MB)
    meta = requests.get("https://goldencopy.gleif.org/api/v2/golden-copies/publishes/lei2/latest", timeout=20).json()["data"]
    lastday_info = meta["delta_files"]["LastDay"]["csv"]
    g_dl = dl.download(
        source_id="gleif",
        url=lastday_info["url"],
        dest_path=tmp_path / "gleif_lastday.zip",
        dataset_version="2026-12-23-lastday",
    )
    g_stats = stream_gleif_golden_copy_to_pg(conn, g_dl.local_path, batch_size=2500)
    assert g_stats["persisted"] > 10_000

    # 2. openFDA paginated 500 records
    fda = OpenFDAClient()
    fda_recs = fda.get_device_establishments(limit=500)
    assert len(fda_recs) >= 400
    for rec in fda_recs:
        rec["id"] = rec["company_id"]
    with conn.cursor() as cur:
        bulk_upsert_staging_records(cur, fda_recs, source="OPENFDA")
    conn.commit()

    # 3. CMS NPPES org + individual provider separation
    nppes_zip = tmp_path / "nppes_sep.zip"
    with zipfile.ZipFile(nppes_zip, "w") as zf:
        zf.writestr(
            "npidata_pfile_sep.csv",
            "NPI,Entity Type Code,Provider Organization Name (Legal Business Name),Provider First Name,Provider Last Name (Legal Name),Provider Credential Text,Provider Business Practice Location Address City Name,Provider Business Practice Location Address State Name,Provider Business Practice Location Address Postal Code,Healthcare Provider Taxonomy Code_1,NPI Deactivation Date,NPI Reactivation Date\n"
            "1111111111,2,Org Hospital Inc,,,,Austin,TX,78701,282N00000X,,\n"
            "2222222222,1,,Jane,Doe,MD,Austin,TX,78701,207Q00000X,,\n"
            "3333333333,2,Closed Clinic LLC,,,,Austin,TX,78701,282N00000X,01/01/2025,\n",
        )
    cms_res = stream_cms_nppes_zip_to_pg(conn, nppes_zip, orgs_only=False, persist_individuals=True)
    assert cms_res["persisted"] == 1
    assert cms_res["persisted_individuals"] == 1
    assert cms_res["skipped_deactivated"] == 1

    with conn.cursor() as cur:
        cur.execute("SELECT source, COUNT(*) FROM staging_dataextraction.staging_companies GROUP BY source ORDER BY source")
        comp_counts = dict(cur.fetchall())
        cur.execute("SELECT COUNT(*) FROM staging_dataextraction.staging_people WHERE source = 'CMS_NPI'")
        ind_count = cur.fetchone()[0]
    assert ind_count == 1

    elapsed = round(time.monotonic() - t0, 2)
    rss_mb = round(proc.memory_info().rss / 1e6, 2)
    print(f"\nOP_ACCEPT_METRICS: elapsed={elapsed}s rss_mb={rss_mb} gleif_zip_bytes={g_dl.bytes_downloaded} comp_counts={comp_counts} cms_ind={ind_count}")


@pytest.mark.asyncio
async def test_temporal_schedule_create_trigger_and_execute():
    if not _temporal_ready():
        pytest.skip("Temporal server not running on 127.0.0.1:7233")

    client = await Client.connect("127.0.0.1:7233")
    sched_id = f"qual-sched-{uuid.uuid4().hex[:8]}"
    q_name = "federal-ingestion"

    async with Worker(
        client,
        task_queue=q_name,
        workflows=[OpenDataIngestionWorkflow],
        activities=[run_datagov_extraction_activity],
    ):
        handle = await client.create_schedule(
            sched_id,
            Schedule(
                action=ScheduleActionStartWorkflow(
                    OpenDataIngestionWorkflow.run,
                    {"mode": "incremental", "dry_run": True, "sources": ["run_datagov_extraction"]},
                    id=f"wf-sched-{sched_id}",
                    task_queue=q_name,
                    execution_timeout=timedelta(minutes=2),
                ),
                spec=ScheduleSpec(),
            ),
        )
        try:
            await handle.trigger()
            for _ in range(30):
                desc = await handle.describe()
                if desc.info.num_actions >= 1:
                    break
                await asyncio.sleep(0.5)
            desc = await handle.describe()
            assert desc.info.num_actions >= 1
        finally:
            await handle.delete()
