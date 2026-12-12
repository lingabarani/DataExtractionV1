"""FastAPI Phase 6 foundation unit tests (runs without live Docker services)."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from apps.api.app.dependencies import get_db_session
from apps.api.app.main import create_app
from packages.core.config import PlatformSettings
from packages.core.exceptions import ConfigurationError, RateLimitError, SourcePolicyError
from packages.database.domains import ALL_DOMAINS


def _dev_settings(**overrides: object) -> PlatformSettings:
    defaults: dict[str, object] = {
        "environment": "development",
        "debug": False,
        "postgres_password": "dev-only-password",
        "temporal_postgres_password": "dev-temporal-password",
        "redis_password": "dev-redis-password",
    }
    defaults.update(overrides)
    return PlatformSettings(**defaults)  # type: ignore[arg-type]


def test_liveness_correlation_and_security_headers() -> None:
    app = create_app(_dev_settings())
    with TestClient(app) as client:
        r1 = client.get("/health")
        assert r1.status_code == 200
        body = r1.json()
        assert body["status"] == "ok"
        assert body["environment"] == "development"
        assert r1.headers.get("X-Correlation-ID")
        assert r1.headers.get("X-Process-Time-Ms")
        assert r1.headers.get("X-Content-Type-Options") == "nosniff"
        assert r1.headers.get("X-Frame-Options") == "DENY"

        r2 = client.get("/healthz", headers={"X-Correlation-ID": "trace-abc-123"})
        assert r2.status_code == 200
        assert r2.headers.get("X-Correlation-ID") == "trace-abc-123"


def test_v1_system_health_returns_all_domains() -> None:
    app = create_app(_dev_settings())
    with TestClient(app) as client:
        resp = client.get("/api/v1/system/health")
        assert resp.status_code == 200
        data = resp.json()
        assert data["api_v1_prefix"] == "/api/v1"
        assert data["domains"] == list(ALL_DOMAINS)


def test_readiness_returns_503_and_redacts_secrets_when_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from apps.api.app.api import health as health_mod

    def fake_pg(_settings: PlatformSettings) -> dict[str, object]:
        raise RuntimeError("postgresql://dex_app:supersecret99@localhost:5433/dataextraction down")

    def fake_redis(_settings: PlatformSettings, **_kw: object) -> dict[str, object]:
        return {"ok": True, "host": "localhost", "port": 6379, "db": 0}

    monkeypatch.setattr(health_mod, "check_postgres_health", fake_pg)
    monkeypatch.setattr(health_mod, "ping_redis", fake_redis)

    app = create_app(_dev_settings())
    with TestClient(app) as client:
        resp = client.get("/ready")
        assert resp.status_code == 503
        assert "supersecret99" not in resp.text
        data = resp.json()
        assert data["status"] == "not_ready"
        assert data["checks"]["postgres"]["status"] == "down"
        assert data["checks"]["redis"]["status"] == "up"


def test_domain_and_validation_error_handlers() -> None:
    app = create_app(_dev_settings())

    @app.get("/_test/rate-limit")
    def trigger_rate_limit() -> None:
        raise RateLimitError(
            "Rate limited token=secret_abc",
            source_name="demo",
            retry_after_seconds=15,
        )

    @app.get("/_test/policy-blocked")
    def trigger_policy_error() -> None:
        raise SourcePolicyError("Source lacks approved policy", source_name="demo")

    @app.get("/_test/unexpected")
    def trigger_unexpected() -> None:
        raise RuntimeError("raw internal detail token=top_secret_val")

    with TestClient(app, raise_server_exceptions=False) as client:
        r_limit = client.get("/_test/rate-limit", headers={"X-Correlation-ID": "cid-429"})
        assert r_limit.status_code == 429
        assert r_limit.headers.get("Retry-After") == "15"
        assert r_limit.headers.get("X-Correlation-ID") == "cid-429"
        assert "secret_abc" not in r_limit.text
        assert r_limit.json()["retryable"] is True

        r_policy = client.get("/_test/policy-blocked")
        assert r_policy.status_code == 403
        assert r_policy.json()["error"] == "SOURCE_POLICY_ERROR"

        r_unhandled = client.get("/_test/unexpected", headers={"X-Correlation-ID": "cid-500"})
        assert r_unhandled.status_code == 500
        assert r_unhandled.headers.get("X-Correlation-ID") == "cid-500"
        assert "top_secret_val" not in r_unhandled.text
        assert r_unhandled.json()["error"] == "INTERNAL_SERVER_ERROR"

        r_invalid = client.get("/api/v1/sources?limit=9999")
        assert r_invalid.status_code == 422
        assert r_invalid.json()["error"] == "REQUEST_VALIDATION_ERROR"


def test_database_error_translation_and_cors_headers() -> None:
    class _BrokenSession:
        def scalar(self, *_args: object, **_kwargs: object) -> None:
            raise OperationalError("SELECT 1", {}, Exception("postgresql://dex_app:secretpw@host/db"))

        def scalars(self, *_args: object, **_kwargs: object) -> None:
            raise OperationalError("SELECT 1", {}, Exception("connection refused"))

        def rollback(self) -> None:
            pass

        def close(self) -> None:
            pass

    app = create_app(_dev_settings())
    app.dependency_overrides[get_db_session] = lambda: _BrokenSession()

    with TestClient(app) as client:
        resp = client.get(
            "/api/v1/system/overview",
            headers={"Origin": "http://localhost:3000"},
        )
        assert resp.status_code == 503
        assert resp.headers.get("access-control-allow-origin") == "http://localhost:3000"
        assert "secretpw" not in resp.text
        assert resp.json()["error"] == "DATABASE_ERROR"


def test_create_app_rejects_insecure_staging_secrets() -> None:
    insecure = PlatformSettings(environment="staging", _env_file=None)  # type: ignore[call-arg]
    with pytest.raises(ConfigurationError):
        create_app(insecure)
