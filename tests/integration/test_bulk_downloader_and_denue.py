"""
Phase 4 & 5 Enterprise Qualification Tests:
  - UnifiedStreamingBulkDownloader (Range resume, ETag/SHA-256, idempotent skip)
  - Safe ZIP extraction (corrupted ZIP, zip-slip, symlink, zip-bomb)
  - INEGI DENUE streaming parser (CP1252/UTF-8, schema variants, entity kinds, missing IDs)
  - Isolated PG 16 (:5434) persistence, idempotency, tx rollback, checkpoints, and 2027-2028/DEFAULT partitions
  - Bounded-memory streaming performance check (10,000 rows)
"""

from __future__ import annotations

import hashlib
import io
import os
import stat
import subprocess
import threading
import tracemalloc
import uuid
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import MagicMock

import psycopg2
import pytest

from packages.infrastructure.bulk_downloader import (
    BulkArchiveError,
    BulkCheckpointStore,
    BulkDownloadIntegrityError,
    UnifiedBulkDownloader,
    safe_extract_zip,
    safe_validate_zip,
)
from packages.scrapers.mexico.connectors.denue import DenueConnector
from packages.scrapers.mexico.config.sources import SourceConfig
from packages.scrapers.mexico.storage.denue_postgres_writer import (
    DenuePostgresWriter,
    iter_denue_csv_rows,
    normalize_denue_row,
)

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

    db_name = f"tmp_test_bulk_{uuid.uuid4().hex[:8]}"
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


def _start_range_server(payload: bytes, etag: str = '"v1-etag"'):
    state = {"etag": etag, "requests": []}

    class RangeHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_HEAD(self):
            state["requests"].append(("HEAD", self.headers.get("Range")))
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", state["etag"])
            self.send_header("Last-Modified", "Wed, 23 Dec 2026 00:00:00 GMT")
            self.end_headers()

        def do_GET(self):
            rng = self.headers.get("Range")
            state["requests"].append(("GET", rng))
            if rng and rng.startswith("bytes="):
                start = int(rng.replace("bytes=", "").split("-")[0])
                if start >= len(payload):
                    self.send_response(416)
                    self.end_headers()
                    return
                part = payload[start:]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{len(payload)-1}/{len(payload)}")
                self.send_header("Content-Length", str(len(part)))
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("ETag", state["etag"])
                self.end_headers()
                self.wfile.write(part)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("ETag", state["etag"])
                self.end_headers()
                self.wfile.write(payload)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), RangeHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, state


def test_bulk_downloader_resume_and_idempotent_skip(tmp_path: Path):
    payload = b"CLEE,ID,NOMBRE\n" + (b"090150001,1001,Acme MX SA de CV\n" * 2000)
    expected_sha = hashlib.sha256(payload).hexdigest()
    srv, state = _start_range_server(payload)
    try:
        url = f"http://127.0.0.1:{srv.server_port}/denue.csv"
        dest = tmp_path / "denue.csv"
        part = Path(f"{dest}.part")

        # Simulate interrupted download leaving first 40% in .part
        split_at = len(payload) // 2
        part.write_bytes(payload[:split_at])

        dl = UnifiedBulkDownloader(chunk_size=4096, enforce_ssrf=False)
        res = dl.download(
            source_id="denue_bulk",
            url=url,
            dest_path=dest,
            dataset_version="2026-12",
            expected_sha256=expected_sha,
        )
        assert res.resumed is True
        assert res.skipped_cached is False
        assert res.sha256 == expected_sha
        assert dest.read_bytes() == payload

        # Second run with same ETag/version skips re-downloading
        res2 = dl.download(
            source_id="denue_bulk",
            url=url,
            dest_path=dest,
            dataset_version="2026-12",
            expected_sha256=expected_sha,
        )
        assert res2.skipped_cached is True
        assert res2.sha256 == expected_sha

        # Bad expected SHA-256 fails integrity check
        with pytest.raises(BulkDownloadIntegrityError):
            dl.download(
                source_id="denue_bulk",
                url=url,
                dest_path=tmp_path / "bad.csv",
                dataset_version="2026-12",
                expected_sha256="0" * 64,
            )
    finally:
        srv.shutdown()


def test_safe_zip_guards_corrupted_zipslip_symlink_and_zipbomb(tmp_path: Path):
    corrupt = tmp_path / "corrupt.zip"
    corrupt.write_bytes(b"not-a-zip-file")
    with pytest.raises(BulkArchiveError):
        safe_validate_zip(corrupt)

    zipslip = tmp_path / "zipslip.zip"
    with zipfile.ZipFile(zipslip, "w") as zf:
        zf.writestr("../../evil.csv", "a,b\n1,2\n")
    with pytest.raises(BulkArchiveError):
        safe_extract_zip(zipslip, tmp_path / "out")

    symlink_zip = tmp_path / "symlink.zip"
    with zipfile.ZipFile(symlink_zip, "w") as zf:
        info = zipfile.ZipInfo("link.csv")
        info.create_system = 3
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(info, "/etc/passwd")
    with pytest.raises(BulkArchiveError):
        safe_validate_zip(symlink_zip)

    bomb_zip = tmp_path / "bomb.zip"
    with zipfile.ZipFile(bomb_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("big.csv", b"A" * (2 * 1024 * 1024))
    with pytest.raises(BulkArchiveError):
        safe_validate_zip(bomb_zip, max_uncompressed_bytes=1024 * 1024)


def test_denue_cp1252_schema_variants_entity_kinds_and_missing_ids(tmp_path: Path):
    csv_path = tmp_path / "denue_mixed.csv"
    content = (
        "id,clee,nom_estab,raz_social,codigo_act,nombre_act,per_ocu,tipo_vial,nom_vial,numero_ext,nomb_asent,cod_postal,cve_ent,entidad,municipio,telefono,correoelec,www,tipoUniEco,latitud,longitud,fecha_alta\n"
        "101,09015101,Café Reforma,Grupo Café SA de CV,722515,Cafeterías,11 a 30 personas,AV,Reforma,222,Juárez,06600,09,Ciudad de México,Cuauhtémoc,5512345678,hola@cafereforma.mx,www.cafereforma.mx,Fijo,19.427,-99.167,2020-01\n"
        "102,09015102,Taller León,Taller León,811111,Reparación mecánica,0 a 5 personas,CALLE,Hidalgo,10,Centro,37000,11,Guanajuato,León,,,,,Fijo,21.12,-101.68,2021-05\n"
        ",,Sin Identificador,Sin Identificador,111111,Otro,,,,,,,,,,,,,,,,\n"
    )
    csv_path.write_bytes(content.encode("cp1252"))

    rows = list(iter_denue_csv_rows(csv_path))
    assert len(rows) == 3

    r0 = normalize_denue_row(rows[0][2], dataset_version="2026-11", artifact_ref="file://denue_mixed.csv")
    assert r0 is not None
    assert r0["name"] == "Café Reforma"
    assert r0["legal_name"] == "Grupo Café SA de CV"
    assert r0["state"] == "Ciudad de México"
    assert r0["naics_code"] is None
    assert r0["classification_system"] == "SCIAN"
    assert r0["classification_code"] == "722515"
    assert r0["domain"] == "cafereforma.mx"
    assert r0["raw_payload"]["entity_kind"] == "branch_or_commercial_establishment"
    assert r0["raw_payload"]["latitude"] == pytest.approx(19.427)

    r1 = normalize_denue_row(rows[1][2], dataset_version="2026-11")
    assert r1 is not None
    assert r1["raw_payload"]["entity_kind"] == "legal_entity_establishment"

    r2 = normalize_denue_row(rows[2][2], dataset_version="2026-11")
    assert r2 is None  # missing both id and clee must be rejected, never fabricated


def test_denue_stream_bulk_constant_memory_performance(tmp_path: Path):
    csv_path = tmp_path / "denue_10k.csv"
    header = "id,clee,nom_estab,raz_social,codigo_act,nombre_act,entidad,municipio,latitud,longitud\n"
    with open(csv_path, "w", encoding="utf-8") as fh:
        fh.write(header)
        for i in range(10_000):
            fh.write(f"{i+1},CLEE{i+1},Negocio {i+1},Empresa {i+1} SA,541511,Servicios TI,Jalisco,Guadalajara,20.67,-103.35\n")

    cfg = SourceConfig(name="INEGI DENUE bulk", description="test", enabled=True, type="file")
    conn_connector = DenueConnector(cfg)

    tracemalloc.start()
    count = 0
    for _ in conn_connector.stream_bulk(source_path=csv_path):
        count += 1
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert count == 10_000
    assert peak < 25 * 1024 * 1024  # < 25 MiB peak for streaming 10k rows


def test_isolated_pg_migrations_027_031_denue_writer_and_rollback(isolated_pg_db, tmp_path: Path):
    db_name, user, conn = isolated_pg_db
    _apply_sql(
        db_name,
        user,
        """
        CREATE SCHEMA IF NOT EXISTS kg_observation;
        CREATE SCHEMA IF NOT EXISTS raw_dataextraction;
        CREATE SCHEMA IF NOT EXISTS staging_dataextraction;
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
        """,
    )
    for mig in (
        "024_v2_observation_master_search.sql",
        "027_partition_lifecycle_2027.sql",
        "029_stage1_idempotency_constraints.sql",
        "031_bulk_ingestion_checkpoints.sql",
    ):
        _apply_sql(db_name, user, (MIGRATIONS_DIR / mig).read_text(encoding="utf-8"))

    # Verify 2027, 2028, and DEFAULT partitions accept inserts without partition failure
    with conn.cursor() as cur:
        for ts in ("2027-01-15T00:00:00Z", "2028-12-31T23:59:59Z", "2029-06-01T00:00:00Z"):
            cur.execute(
                """
                INSERT INTO kg_observation.observation_metadata (
                    source_name, source_record_id, observed_entity_type,
                    payload_hash_sha256, lakehouse_s3_uri, extracted_summary, observed_at, ingested_at
                ) VALUES ('TEST', %s, 'company', %s, 's3://test', '{}'::jsonb, %s, %s)
                """,
                (f"rec_{ts}", "a" * 64, ts, ts),
            )
    conn.commit()

    # Create DENUE ZIP with duplicate IDs + 1 invalid row
    zip_path = tmp_path / "denue_jalisco.zip"
    csv_text = (
        "id,clee,nom_estab,raz_social,codigo_act,nombre_act,cve_ent,entidad,municipio,latitud,longitud\n"
        "5001,140395001,Tech GDL,Tech GDL SA de CV,541511,Desarrollo de software,14,Jalisco,Guadalajara,20.67,-103.35\n"
        "5001,140395001,Tech GDL,Tech GDL SA de CV,541511,Desarrollo de software,14,Jalisco,Guadalajara,20.67,-103.35\n"
        ",,Invalid Row,No ID,541511,Otro,14,Jalisco,Guadalajara,,\n"
    )
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("conjunto_de_datos/denue_inegi_14.csv", csv_text.encode("utf-8"))

    writer = DenuePostgresWriter(conn, batch_size=2, dataset_version="2026-11")
    stats1 = writer.ingest_file(zip_path)
    assert stats1.total_rows_read == 3
    assert stats1.skipped_invalid_id_or_name == 1
    assert stats1.upserted_staging == 1  # in-batch dedup collapsed duplicate 5001

    # Re-ingest same archive -> idempotent count remains 1
    stats2 = writer.ingest_file(zip_path)
    assert stats2.upserted_staging == 1
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), MAX(country), MAX(naics_code), MAX(raw_payload->>'classification_system'), MAX(raw_payload->>'classification_code') FROM staging_dataextraction.staging_companies WHERE source = 'MX:denue_bulk'")
        cnt, country, naics, cls_sys, cls_code = cur.fetchone()
        assert cnt == 1
        assert country == "Mexico"
        assert naics is None
        assert cls_sys == "SCIAN"
        assert cls_code == "541511"
        cur.execute("SELECT COUNT(*) FROM enterprise_v2.observations WHERE source_id = 'MX:denue_bulk'")
        assert cur.fetchone()[0] == 1

    # Verify DB checkpoint store persistence across simulated worker restart
    srv, _ = _start_range_server(b"hello-gleif")
    try:
        dl = UnifiedBulkDownloader(conn=conn, enforce_ssrf=False)
        dest = tmp_path / "gleif.csv"
        dl.download(source_id="gleif", url=f"http://127.0.0.1:{srv.server_port}/gleif.csv", dest_path=dest, dataset_version="2026-12-23")
        reloaded = BulkCheckpointStore(conn=conn).load(
            source_id="gleif",
            dataset_version="2026-12-23",
            source_url=f"http://127.0.0.1:{srv.server_port}/gleif.csv",
            dest_path=dest,
        )
        assert reloaded is not None
        assert reloaded.status == "completed"
        assert reloaded.bytes_downloaded == 11
    finally:
        srv.shutdown()

    # Verify DB transaction failure rollback leaves no partial rows
    bad_conn = MagicMock()
    bad_cur = MagicMock()
    bad_cur.connection.encoding = "UTF8"
    bad_cur.mogrify.return_value = b"(1)"
    bad_conn.cursor.return_value = bad_cur
    bad_cur.execute.side_effect = RuntimeError("simulated DB failure")
    bad_writer = DenuePostgresWriter(bad_conn, batch_size=10)
    with pytest.raises(RuntimeError, match="simulated DB failure"):
        bad_writer._flush_batch(
            [({"id": "x", "name": "x", "legal_name": "x", "website": None, "domain": None, "email": None, "phone": None, "city": None, "state": None, "state_code": None, "zip_code": None, "country": "Mexico", "industry": None, "naics_code": None, "company_quality_score": 50, "raw_payload": {}}, {"content_hash": "a" * 64, "artifact_ref": "file://x", "source_policy_version": "v1", "external_id": "x", "collected_at": "2026-12-23T00:00:00Z"})],
            {"id", "name"},
            False,
            False,
            MagicMock(),
        )
    bad_conn.rollback.assert_called_once()
