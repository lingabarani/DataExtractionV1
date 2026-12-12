"""Phase 4 local infrastructure connectivity and health verification tests."""

from __future__ import annotations

from pathlib import Path

import boto3
import httpx
import psycopg2
import pytest
import redis
from botocore.config import Config as BotoConfig
from temporalio.client import Client as TemporalClient

from packages.core.config import REPO_ROOT, reload_settings
from packages.integrations.duckdb import DuckDBClient
from packages.integrations.ducklake import DuckLakeClient


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    """Load real local .env settings for live infrastructure verification."""
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


def test_compose_excludes_opensearch() -> None:
    compose_text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8").lower()
    assert "opensearch" not in compose_text


def test_postgres_separate_ownership_and_extensions(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _load_local_settings(monkeypatch)

    app_conn = psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        connect_timeout=5,
    )
    try:
        with app_conn.cursor() as cur:
            cur.execute("SELECT current_user, postgis_version(), similarity('acme', 'acme inc');")
            user, postgis_ver, sim = cur.fetchone()
            assert user == settings.postgres_user
            assert postgis_ver is not None
            assert sim > 0.4

            cur.execute(
                """
                SELECT d.datname, pg_get_userbyid(d.datdba) AS owner, r.rolsuper
                FROM pg_database d
                JOIN pg_roles r ON r.oid = d.datdba
                WHERE d.datname IN (%s, %s, 'temporal_visibility')
                """,
                (settings.postgres_db, settings.temporal_postgres_db),
            )
            owners = {row[0]: (row[1], bool(row[2])) for row in cur.fetchall()}
            assert owners[settings.postgres_db][0] == settings.postgres_user
            assert owners[settings.postgres_db][1] is False
            assert owners[settings.temporal_postgres_db][0] == settings.temporal_postgres_user
            assert owners["temporal_visibility"][0] == settings.temporal_postgres_user
    finally:
        app_conn.close()

    tmp_conn = psycopg2.connect(
        host=settings.temporal_postgres_host,
        port=settings.temporal_postgres_port,
        dbname=settings.temporal_postgres_db,
        user=settings.temporal_postgres_user,
        password=settings.temporal_postgres_password,
        connect_timeout=5,
    )
    try:
        with tmp_conn.cursor() as cur:
            cur.execute("SELECT current_user, current_database();")
            user, db = cur.fetchone()
            assert user == settings.temporal_postgres_user
            assert db == settings.temporal_postgres_db
    finally:
        tmp_conn.close()


def test_redis_connectivity_and_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _load_local_settings(monkeypatch)
    client = redis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        password=settings.redis_password,
        db=settings.redis_db,
        socket_timeout=5,
    )
    try:
        assert client.ping() is True
        key = "dex:phase4:health_probe"
        client.set(key, "ok", ex=30)
        assert client.get(key) == b"ok"
        client.delete(key)
    finally:
        client.close()


def test_minio_bucket_and_object_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _load_local_settings(monkeypatch)
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name=settings.s3_region,
        use_ssl=settings.s3_use_ssl,
        config=BotoConfig(signature_version="s3v4"),
    )
    buckets = {b["Name"] for b in s3.list_buckets()["Buckets"]}
    assert settings.s3_bucket_name in buckets

    probe_key = "_phase4_probe/hello.txt"
    s3.put_object(Bucket=settings.s3_bucket_name, Key=probe_key, Body=b"phase4-ok")
    body = s3.get_object(Bucket=settings.s3_bucket_name, Key=probe_key)["Body"].read()
    assert body == b"phase4-ok"
    s3.delete_object(Bucket=settings.s3_bucket_name, Key=probe_key)


async def test_temporal_grpc_and_ui_connectivity(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _load_local_settings(monkeypatch)
    client = await TemporalClient.connect(
        settings.temporal_host,
        namespace=settings.temporal_namespace,
    )
    assert client.namespace == settings.temporal_namespace

    async with httpx.AsyncClient(timeout=5.0) as http:
        resp = await http.get("http://127.0.0.1:8233/")
        assert resp.status_code == 200


def test_searxng_prometheus_grafana_ollama_endpoints(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _load_local_settings(monkeypatch)
    with httpx.Client(timeout=10.0) as http:
        sx_home = http.get(f"{settings.searxng_base_url}/")
        assert sx_home.status_code == 200
        sx_json = http.get(
            f"{settings.searxng_base_url}/search",
            params={"q": "example", "format": "json"},
        )
        assert sx_json.status_code == 200
        assert "results" in sx_json.json()

        prom = http.get("http://127.0.0.1:9090/-/healthy")
        assert prom.status_code == 200

        graf = http.get("http://127.0.0.1:3002/api/health")
        assert graf.status_code == 200
        assert graf.json().get("database") == "ok"

        if settings.ollama_enabled:
            oll = http.get(f"{settings.ollama_base_url}/api/tags")
            assert oll.status_code == 200
            models = [m["name"] for m in oll.json().get("models", [])]
            assert settings.ollama_model in models


def test_duckdb_and_ducklake_local_storage(tmp_path: Path) -> None:
    ddb = DuckDBClient(db_path=tmp_path / "local.duckdb")
    info = ddb.verify_local_engine()
    assert info["ok"] is True
    assert info["ducklake_available"] is True

    lake = DuckLakeClient(
        catalog_path=tmp_path / "catalog.duckdb",
        data_path=tmp_path / "lake_files",
    )
    with lake.connect() as con:
        con.execute("CREATE TABLE lake.companies (id INTEGER, name VARCHAR)")
        con.execute("INSERT INTO lake.companies VALUES (1, 'Acme Corp')")
        rows = con.execute("SELECT id, name FROM lake.companies").fetchall()
        assert rows == [(1, "Acme Corp")]

    snapshots = lake.list_snapshots()
    assert len(snapshots) >= 3
