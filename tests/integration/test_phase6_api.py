"""Phase 6 integration tests for FastAPI against live PostgreSQL and Redis containers."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from apps.api.app.main import create_app
from packages.core.config import reload_settings
from packages.database.domains import ALL_DOMAINS
from packages.database.models import SourceDefinition
from packages.database.repositories import SourceRegistryRepository
from packages.database.session import reset_engine, session_scope


def _load_local_settings(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DEX_SKIP_DOTENV", "false")
    return reload_settings()


def test_live_api_readiness_overview_and_sources_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _load_local_settings(monkeypatch)
    reset_engine()
    app = create_app(settings)

    test_source_key = "phase6_api_probe_directory"
    with session_scope(settings) as session:
        repo = SourceRegistryRepository(session)
        repo.upsert_source(
            source_key=test_source_key,
            display_name="Phase 6 Test Open Directory",
            channel="open_directory",
            connector_class="tests.phase6.ProbeConnector",
            country_scope=["US"],
            auth_mode="none",
            rate_limit_rps=1.0,
            license_name="Public Domain",
            enabled=True,
        )

    try:
        with TestClient(app) as client:
            r_health = client.get("/health")
            assert r_health.status_code == 200
            assert r_health.json()["status"] == "ok"

            r_ready = client.get("/ready")
            assert r_ready.status_code == 200
            ready_data = r_ready.json()
            assert ready_data["status"] == "ready"
            assert ready_data["checks"]["postgres"]["status"] == "up"
            assert ready_data["checks"]["postgres"]["details"]["postgis_enabled"] is True
            assert ready_data["checks"]["postgres"]["details"]["pg_trgm_enabled"] is True
            assert ready_data["checks"]["redis"]["status"] == "up"

            r_v1_health = client.get("/api/v1/system/health")
            assert r_v1_health.status_code == 200
            assert r_v1_health.json()["domains"] == list(ALL_DOMAINS)

            r_overview = client.get(
                "/api/v1/system/overview",
                headers={"Origin": "http://localhost:3000"},
            )
            assert r_overview.status_code == 200
            assert r_overview.headers.get("access-control-allow-origin") == "http://localhost:3000"
            ov = r_overview.json()
            assert ov["registered_sources_count"] >= 1
            assert ov["enabled_sources_count"] >= 1
            assert {g["country_code"]: g["subdivision_count"] for g in ov["geographies"]} == {
                "US": 50,
                "MX": 32,
            }

            r_sources = client.get("/api/v1/sources?channel=open_directory")
            assert r_sources.status_code == 200
            src_payload = r_sources.json()
            matched = [s for s in src_payload["items"] if s["source_key"] == test_source_key]
            assert len(matched) == 1
            assert matched[0]["policy_approved"] is False
            assert matched[0]["allow_live_collection"] is False
    finally:
        with session_scope(settings) as session:
            row = (
                session.query(SourceDefinition)
                .filter(SourceDefinition.source_key == test_source_key)
                .first()
            )
            if row is not None:
                session.delete(row)
        reset_engine()
