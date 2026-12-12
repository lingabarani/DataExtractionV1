"""API routers package."""

from apps.api.app.api.health import router as health_router
from apps.api.app.api.v1 import api_v1_router

__all__ = ["api_v1_router", "health_router"]
