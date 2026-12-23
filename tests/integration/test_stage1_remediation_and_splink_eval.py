"""
Stage 1 Remediation, Credential Audit, IRS EO BMF Loader, CMS NPPES Deactivation,
Admin API Masking, and Stage 3 Splink Labeled Precision/Recall Evaluation.
"""

from __future__ import annotations

import os
import subprocess
import uuid
from pathlib import Path
from unittest.mock import MagicMock, patch

import psycopg2
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from packages.api.dependencies import UserPrincipal, get_current_user, require_admin
from packages.api.routers.extraction_router import router as extraction_router
from packages.infrastructure.source_registry import get_source_entry, resolve_credential_status
from packages.pipeline.splink_identity_linker import SplinkIdentityLinker
from packages.scrapers.federal.fetch_cms_npi import _row_to_lead
from packages.scrapers.federal.irs_eo_bmf_bulk import stream_irs_eo_bmf_to_pg
from packages.scrapers.us_enrichment.connectors.bls_client import BLSClient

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
    db_name = f"tmp_test_rem_{uuid.uuid4().hex[:8]}"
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


def test_credential_remediation_and_admin_api_masking():
    with patch.dict(os.environ, {"CENSUS_API_KEY": "secret_census_9988"}, clear=False):
        census = get_source_entry("CENSUS_CBP")
        assert census is not None
        assert census.source_classification == "statistical_reference"
        st = resolve_credential_status(census)
        assert st["configured"] is True
        assert st["masked"] == "****9988"
        assert "secret_census" not in str(st)

    sec = get_source_entry("SEC_EDGAR")
    assert sec is not None
    assert resolve_credential_status(sec)["configured"] is True

    # BLS invalid key handling without retry storm
    client = BLSClient(api_key="bad_key")
    mock_resp = MagicMock()
    mock_resp.json.return_value = {"status": "REQUEST_NOT_PROCESSED", "message": ["The key is invalid"]}
    mock_resp.raise_for_status.return_value = None
    with patch.object(client.session, "post", return_value=mock_resp) as post_mock:
        res = client.get_data(["CES0000000001"], 2025, 2025)
        assert res["status"] == "REQUEST_NOT_PROCESSED"
        assert post_mock.call_count == 1

    # Admin API extraction router exposes classification & masked credentials only
    app = FastAPI()
    app.include_router(extraction_router)
    app.dependency_overrides[get_current_user] = lambda: UserPrincipal(id="u1", email="admin@test.local", name="Admin", is_admin=True)
    app.dependency_overrides[require_admin] = lambda: UserPrincipal(id="u1", email="admin@test.local", name="Admin", is_admin=True)
    tc = TestClient(app)
    r = tc.get("/api/extraction/sources")
    assert r.status_code == 200
    sources = r.json()["registry_sources"]
    assert any(s["source_id"] == "CENSUS_CBP" and s["source_classification"] == "statistical_reference" for s in sources)
    r2 = tc.get("/api/extraction/sources/sec/status")
    assert r2.status_code == 200
    assert r2.json()["source_id"] == "SEC_EDGAR"


def test_cms_nppes_org_vs_individual_and_deactivated_handling():
    deactivated = _row_to_lead({
        "NPI": "1234567890",
        "Entity Type Code": "2",
        "Provider Organization Name (Legal Business Name)": "Closed Clinic LLC",
        "NPI Deactivation Date": "01/15/2024",
    })
    assert deactivated is None

    org = _row_to_lead({
        "NPI": "1999999999",
        "Entity Type Code": "2",
        "Provider Organization Name (Legal Business Name)": "General Hospital Corp",
        "Provider Business Practice Location Address City Name": "Austin",
        "Provider Business Practice Location Address State Name": "TX",
        "Provider Business Practice Location Address Postal Code": "78701",
    })
    assert org is not None
    assert org["company_name"] == "General Hospital Corp"


def test_irs_eo_bmf_bulk_loader_pg(isolated_pg_db, tmp_path: Path):
    db_name, user, conn = isolated_pg_db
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
    csv_file = tmp_path / "eo1_sample.csv"
    csv_file.write_text(
        "EIN,NAME,CITY,STATE,ZIP,STATUS,NTEE_CD,CLASSIFICATION,SUBSECTION\n"
        "131624102,AMERICAN NATIONAL RED CROSS,WASHINGTON,DC,20006,01,P20,1,3\n"
        ",MISSING EIN ORG,BOSTON,MA,02101,01,B20,1,3\n",
        encoding="utf-8",
    )
    res = stream_irs_eo_bmf_to_pg(conn, csv_file)
    assert res["persisted"] == 1
    assert res["skipped"] == 1


def test_stage3_splink_labeled_precision_and_recall():
    records = [
        # True duplicate pair 1 (SEC + GLEIF)
        {"id": "d1_a", "name": "Acme Robotics Inc.", "domain": "acmerobotics.com", "postal_code": "94105"},
        {"id": "d1_b", "name": "Acme Robotics LLC", "domain": "acmerobotics.com", "postal_code": "94105"},
        # True duplicate pair 2 (FDIC + SEC)
        {"id": "d2_a", "name": "Pacific Trust Bank", "domain": "pacifictrust.com", "postal_code": "98101"},
        {"id": "d2_b", "name": "Pacific Trust Bank N.A.", "domain": "pacifictrust.com", "postal_code": "98101"},
        # Non-duplicate similar name in different state & domain
        {"id": "n1_a", "name": "Summit Logistics LLC", "domain": "summitlogistics-tx.com", "postal_code": "75201"},
        {"id": "n1_b", "name": "Summit Logistics Inc", "domain": "summitlogistics-ny.com", "postal_code": "10001"},
        # Unrelated company
        {"id": "u1", "name": "Cafe Reforma SA de CV", "domain": "cafereforma.mx", "postal_code": "06600"},
    ]
    linker = SplinkIdentityLinker()
    matches = linker.link_records(records)
    predicted_pairs = {
        tuple(sorted((m["source_id"], m["target_id"])))
        for m in matches
        if m.get("decision") in ("AUTO_MERGE", "QUARANTINE_REVIEW") or m.get("match_probability", 0) >= 0.5
    }
    true_positives = {("d1_a", "d1_b"), ("d2_a", "d2_b")}
    tp = len(predicted_pairs & true_positives)
    fp = len(predicted_pairs - true_positives)
    fn = len(true_positives - predicted_pairs)
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    print(f"SPLINK_EVAL: TP={tp} FP={fp} FN={fn} precision={precision:.3f} recall={recall:.3f}")
    assert tp == 2
    assert fp == 0
    assert fn == 0
