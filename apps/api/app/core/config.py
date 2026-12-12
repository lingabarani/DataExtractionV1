"""API runtime configuration wrapping shared platform settings."""

from __future__ import annotations

from packages.core.config import PlatformSettings, get_settings

API_TITLE = "DataExtraction B2B API"
API_VERSION = "0.1.0"
API_DESCRIPTION = (
    "Enterprise B2B business data extraction, enrichment, validation, "
    "and serving gateway."
)


def get_runtime_settings() -> PlatformSettings:
    """Resolve current platform settings from core configuration."""
    return get_settings()
