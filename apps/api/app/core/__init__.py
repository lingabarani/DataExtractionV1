"""Core FastAPI configuration, logging, and error handling exports."""

from apps.api.app.core.config import API_DESCRIPTION, API_TITLE, API_VERSION, get_runtime_settings
from apps.api.app.core.errors import register_exception_handlers
from apps.api.app.core.logging import get_api_logger, setup_api_logging

__all__ = [
    "API_DESCRIPTION",
    "API_TITLE",
    "API_VERSION",
    "get_api_logger",
    "get_runtime_settings",
    "register_exception_handlers",
    "setup_api_logging",
]
