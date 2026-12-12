"""API logging setup delegating formatting and redaction to packages.core.logging."""

from __future__ import annotations

from packages.core.config import PlatformSettings
from packages.core.logging import BoundLogger, configure_logging, get_logger


def setup_api_logging(settings: PlatformSettings) -> None:
    """Configure structured logging with secret redaction for the API service."""
    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        service_name=settings.otel_service_name or "dataextraction-api",
    )


def get_api_logger(name: str = "apps.api") -> BoundLogger:
    """Return a structured logger bound to the API service."""
    return get_logger(name)
