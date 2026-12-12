"""Shared Pydantic response schemas for foundation API endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class ErrorResponse(BaseModel):
    """Structured error payload returned by global API exception handlers."""

    error: str
    message: str
    retryable: bool = False
    correlation_id: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)


class HealthResponse(BaseModel):
    """Lightweight liveness check payload."""

    status: Literal["ok"] = "ok"
    service: str
    environment: str
    version: str
    timestamp: datetime


class SystemHealthResponse(HealthResponse):
    """Versioned system health payload exposing platform metadata."""

    api_v1_prefix: str
    domains: list[str]


class DependencyCheckResult(BaseModel):
    """Individual dependency readiness diagnostic result."""

    status: Literal["up", "down"]
    latency_ms: float
    details: dict[str, Any] = Field(default_factory=dict)


class ReadinessResponse(BaseModel):
    """Aggregated readiness payload across required local/cloud infrastructure."""

    status: Literal["ready", "not_ready"]
    service: str
    environment: str
    version: str
    timestamp: datetime
    checks: dict[str, DependencyCheckResult]


class GeographyScopeItem(BaseModel):
    """Supported initial geographic scope descriptor."""

    country_code: str
    label: str
    subdivision_count: int


class SystemOverviewResponse(BaseModel):
    """Database-backed platform foundation status summary."""

    platform: str
    environment: str
    version: str
    api_v1_prefix: str
    domains: list[str]
    registered_sources_count: int
    enabled_sources_count: int
    active_checkpoints_count: int
    recent_runs_count: int
    geographies: list[GeographyScopeItem]


class SourceSummaryItem(BaseModel):
    """Safe summary representation of a registered discovery source."""

    model_config = ConfigDict(from_attributes=True)

    source_key: str
    display_name: str
    channel: str
    country_scope: list[str]
    auth_mode: str
    rate_limit_rps: float
    license_name: str
    enabled: bool
    policy_approved: bool
    allow_live_collection: bool


class SourcesListResponse(BaseModel):
    """Paginated source registry listing response."""

    total: int
    limit: int
    offset: int
    items: list[SourceSummaryItem]
