"""FastAPI application factory and ASGI entrypoint for the DataExtraction B2B Platform."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from apps.api.app.api import api_v1_router, health_router
from apps.api.app.core import (
    API_DESCRIPTION,
    API_TITLE,
    API_VERSION,
    get_api_logger,
    get_runtime_settings,
    register_exception_handlers,
    setup_api_logging,
)
from apps.api.app.middleware import RequestContextMiddleware
from packages.core.config import PlatformSettings
from packages.database.session import reset_engine
from packages.integrations.redis import reset_redis_pools


def create_app(settings: PlatformSettings | None = None) -> FastAPI:
    """Create and configure a FastAPI application instance."""
    resolved = settings or get_runtime_settings()
    resolved.validate_runtime_security()
    setup_api_logging(resolved)
    logger = get_api_logger("apps.api.lifecycle")

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        logger.info(
            "Starting FastAPI application",
            extra={
                "metadata": {
                    "environment": resolved.environment,
                    "api_v1_prefix": resolved.api_v1_prefix,
                }
            },
        )
        try:
            yield
        finally:
            logger.info("Shutting down FastAPI application; disposing DB and Redis pools")
            reset_engine()
            reset_redis_pools()

    application = FastAPI(
        title=f"{resolved.app_name} API" if resolved.app_name else API_TITLE,
        version=API_VERSION,
        description=API_DESCRIPTION,
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )
    application.state.settings = resolved

    application.add_middleware(RequestContextMiddleware)
    application.add_middleware(
        CORSMiddleware,
        allow_origins=resolved.cors_origin_list,
        allow_credentials=False,
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["*"],
        expose_headers=["X-Correlation-ID", "X-Process-Time-Ms"],
    )

    register_exception_handlers(application)
    application.include_router(health_router)
    application.include_router(api_v1_router, prefix=resolved.api_v1_prefix)
    return application


app = create_app()
