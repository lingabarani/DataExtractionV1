"""Versioned system health and overview endpoints (/api/v1/system)."""

from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from apps.api.app.core.config import API_VERSION
from apps.api.app.dependencies import get_app_settings, get_db_session
from apps.api.app.schemas import (
    GeographyScopeItem,
    SystemHealthResponse,
    SystemOverviewResponse,
)
from packages.core.config import PlatformSettings
from packages.core.exceptions import DatabaseError
from packages.core.logging import redact_text
from packages.database.domains import ALL_DOMAINS
from packages.database.models import CollectionCheckpoint, PipelineRun, SourceDefinition

router = APIRouter()

_INITIAL_GEOGRAPHIES: tuple[GeographyScopeItem, ...] = (
    GeographyScopeItem(country_code="US", label="United States", subdivision_count=50),
    GeographyScopeItem(country_code="MX", label="Mexico", subdivision_count=32),
)


@router.get("/health", response_model=SystemHealthResponse, summary="Versioned system health")
def v1_system_health(
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
) -> SystemHealthResponse:
    """Return versioned API metadata and configured PostgreSQL schema domains."""
    return SystemHealthResponse(
        status="ok",
        service=settings.otel_service_name or "dataextraction-api",
        environment=settings.environment,
        version=API_VERSION,
        timestamp=datetime.now(timezone.utc),
        api_v1_prefix=settings.api_v1_prefix,
        domains=list(ALL_DOMAINS),
    )


@router.get(
    "/overview",
    response_model=SystemOverviewResponse,
    summary="Database-backed platform overview",
)
def v1_system_overview(
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
    session: Annotated[Session, Depends(get_db_session)],
) -> SystemOverviewResponse:
    """Query PostgreSQL foundation tables to summarize platform operational state."""
    try:
        total_sources = int(
            session.scalar(select(func.count()).select_from(SourceDefinition)) or 0
        )
        enabled_sources = int(
            session.scalar(
                select(func.count())
                .select_from(SourceDefinition)
                .where(SourceDefinition.enabled.is_(True))
            )
            or 0
        )
        active_checkpoints = int(
            session.scalar(
                select(func.count())
                .select_from(CollectionCheckpoint)
                .where(CollectionCheckpoint.status.in_(("pending", "running")))
            )
            or 0
        )
        recent_runs = int(
            session.scalar(select(func.count()).select_from(PipelineRun)) or 0
        )
    except SQLAlchemyError as exc:
        raise DatabaseError(
            f"Unable to query system overview metrics: {redact_text(str(exc))}",
            retryable=True,
        ) from exc

    return SystemOverviewResponse(
        platform=settings.app_name,
        environment=settings.environment,
        version=API_VERSION,
        api_v1_prefix=settings.api_v1_prefix,
        domains=list(ALL_DOMAINS),
        registered_sources_count=total_sources,
        enabled_sources_count=enabled_sources,
        active_checkpoints_count=active_checkpoints,
        recent_runs_count=recent_runs,
        geographies=list(_INITIAL_GEOGRAPHIES),
    )
