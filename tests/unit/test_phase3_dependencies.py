"""Phase 3 dependency and runtime verification tests."""

from __future__ import annotations

import importlib
import importlib.util

import duckdb
import fastapi
import networkx as nx
import pytest
import rapidfuzz.fuzz as fuzz
from fastapi.testclient import TestClient


@pytest.mark.parametrize(
    "pkg",
    [
        "fastapi",
        "uvicorn",
        "pydantic",
        "pydantic_settings",
        "sqlalchemy",
        "alembic",
        "psycopg2",
        "temporalio",
        "duckdb",
        "ducklake",
        "pyarrow",
        "pandas",
        "numpy",
        "boto3",
        "redis",
        "httpx",
        "playwright",
        "bs4",
        "lxml",
        "tenacity",
        "splink",
        "sqlglot",
        "rapidfuzz",
        "networkx",
        "dns",
        "email_validator",
        "phonenumbers",
        "tldextract",
        "yaml",
        "dotenv",
        "jwt",
        "bcrypt",
        "cryptography",
        "prometheus_client",
        "opentelemetry.trace",
        "opentelemetry.sdk.trace",
        "opentelemetry.instrumentation.fastapi",
    ],
)
def test_stack_imports_available(pkg: str) -> None:
    mod = importlib.import_module(pkg)
    assert mod is not None


def test_disallowed_opensearch_not_installed() -> None:
    assert importlib.util.find_spec("opensearchpy") is None


def test_duckdb_and_splink_graph_primitives() -> None:
    from splink.internals.duckdb.database_api import DuckDBAPI

    con = duckdb.connect(":memory:")
    val = con.execute("SELECT 40 + 2 AS answer").fetchone()
    assert val == (42,)
    exts = {row[0] for row in con.execute("SELECT extension_name FROM duckdb_extensions()").fetchall()}
    assert "ducklake" in exts

    db_api = DuckDBAPI()
    assert db_api is not None

    score = fuzz.ratio("acme corp", "acme corporation")
    assert score > 70

    g = nx.Graph()
    g.add_edge("org_1", "org_2")
    assert nx.number_connected_components(g) == 1


def test_fastapi_startup_smoke() -> None:
    app = fastapi.FastAPI(title="phase3-smoke")

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    with TestClient(app) as client:
        resp = client.get("/healthz")
        assert resp.status_code == 200
        assert resp.json() == {"status": "ok"}
