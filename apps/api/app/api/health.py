"""Root liveness and infrastructure readiness endpoints."""

import time
from datetime import datetime, timezone
from typing import Annotated, Any

from fastapi import APIRouter, Depends, status
from fastapi.responses import JSONResponse

from apps.api.app.core.config import API_VERSION
from apps.api.app.dependencies import get_app_settings
from apps.api.app.schemas import DependencyCheckResult, HealthResponse, ReadinessResponse
from packages.core.config import PlatformSettings
from packages.core.logging import redact_text
from packages.integrations.postgres import check_postgres_health
from packages.integrations.redis import ping_redis

router = APIRouter(tags=["health"])


def _probe_postgres(settings: PlatformSettings) -> DependencyCheckResult:
    started = time.perf_counter()
    try:
        info = check_postgres_health(settings)
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
        if not info.get("ok"):
            return DependencyCheckResult(
                status="down",
                latency_ms=elapsed_ms,
                details={"reason": "Database probe returned non-ok status"},
            )
        safe_details: dict[str, Any] = {
            "database": info.get("database"),
            "pg_trgm_enabled": info.get("pg_trgm_enabled"),
            "postgis_enabled": bool(info.get("postgis_version")),
        }
        return DependencyCheckResult(status="up", latency_ms=elapsed_ms, details=safe_details)
    except Exception as exc:
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
        return DependencyCheckResult(
            status="down",
            latency_ms=elapsed_ms,
            details={"error": redact_text(str(exc))},
        )


def _probe_redis(settings: PlatformSettings) -> DependencyCheckResult:
    started = time.perf_counter()
    try:
        info = ping_redis(settings, socket_timeout=2.0)
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
        if not info.get("ok"):
            return DependencyCheckResult(
                status="down",
                latency_ms=elapsed_ms,
                details={"reason": "Redis PING failed"},
            )
        return DependencyCheckResult(
            status="up",
            latency_ms=elapsed_ms,
            details={"host": info.get("host"), "port": info.get("port"), "db": info.get("db")},
        )
    except Exception as exc:
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
        return DependencyCheckResult(
            status="down",
            latency_ms=elapsed_ms,
            details={"error": redact_text(str(exc))},
        )


def _build_liveness(settings: PlatformSettings) -> HealthResponse:
    return HealthResponse(
        status="ok",
        service=settings.otel_service_name or "dataextraction-api",
        environment=settings.environment,
        version=API_VERSION,
        timestamp=datetime.now(timezone.utc),
    )


@router.get("/health", response_model=HealthResponse, summary="Liveness check")
def liveness(
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
) -> HealthResponse:
    """Fast process liveness probe without downstream dependency calls."""
    return _build_liveness(settings)


@router.get("/healthz", response_model=HealthResponse, include_in_schema=False)
def liveness_alias(
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
) -> HealthResponse:
    """Alternate liveness path for container health checks."""
    return _build_liveness(settings)


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ReadinessResponse}},
    summary="Infrastructure readiness check",
)
def readiness(
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
) -> JSONResponse:
    """Verify PostgreSQL and Redis connectivity before serving traffic."""
    checks = {
        "postgres": _probe_postgres(settings),
        "redis": _probe_redis(settings),
    }
    all_up = all(check.status == "up" for check in checks.values())
    payload = ReadinessResponse(
        status="ready" if all_up else "not_ready",
        service=settings.otel_service_name or "dataextraction-api",
        environment=settings.environment,
        version=API_VERSION,
        timestamp=datetime.now(timezone.utc),
        checks=checks,
    )
    return JSONResponse(
        status_code=status.HTTP_200_OK if all_up else status.HTTP_503_SERVICE_UNAVAILABLE,
        content=payload.model_dump(mode="json"),
    )
