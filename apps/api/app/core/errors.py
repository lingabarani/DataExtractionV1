"""Global FastAPI exception handlers preserving structured errors and secret redaction."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from packages.core.exceptions import (
    BlockedAccessError,
    ConfigurationError,
    ConnectorError,
    DatabaseError,
    DataExtractionError,
    LLMIntegrationError,
    PublicationError,
    RateLimitError,
    SourcePolicyError,
    SSRFSecurityError,
    StorageError,
    SuppressionError,
    ValidationError,
    WorkflowError,
)
from packages.core.logging import get_logger, redact_mapping, redact_text

_logger = get_logger("apps.api.errors")


def _status_for_domain_error(exc: DataExtractionError) -> int:
    if isinstance(exc, ValidationError):
        return status.HTTP_422_UNPROCESSABLE_CONTENT
    if isinstance(exc, RateLimitError):
        return status.HTTP_429_TOO_MANY_REQUESTS
    if isinstance(
        exc,
        (SourcePolicyError, BlockedAccessError, SSRFSecurityError, SuppressionError),
    ):
        return status.HTTP_403_FORBIDDEN
    if isinstance(exc, ConfigurationError):
        return status.HTTP_500_INTERNAL_SERVER_ERROR
    if isinstance(
        exc,
        (
            DatabaseError,
            StorageError,
            PublicationError,
            WorkflowError,
            LLMIntegrationError,
            ConnectorError,
        ),
    ):
        return (
            status.HTTP_503_SERVICE_UNAVAILABLE
            if exc.retryable
            else status.HTTP_502_BAD_GATEWAY
        )
    return status.HTTP_400_BAD_REQUEST


def _build_headers(request: Request, extra: dict[str, str] | None = None) -> dict[str, str]:
    headers: dict[str, str] = {}
    correlation_id = getattr(request.state, "correlation_id", None)
    if correlation_id:
        headers["X-Correlation-ID"] = str(correlation_id)
    if extra:
        headers.update(extra)
    return headers


def register_exception_handlers(app: FastAPI) -> None:
    """Attach safe domain, validation, HTTP, and fallback exception handlers."""

    @app.exception_handler(DataExtractionError)
    async def handle_domain_error(
        request: Request,
        exc: DataExtractionError,
    ) -> JSONResponse:
        correlation_id = getattr(request.state, "correlation_id", None)
        http_status = _status_for_domain_error(exc)
        extra_headers: dict[str, str] = {}
        if isinstance(exc, RateLimitError) and exc.retry_after_seconds is not None:
            extra_headers["Retry-After"] = str(int(max(1.0, exc.retry_after_seconds)))

        payload: dict[str, Any] = {
            "error": exc.code,
            "message": redact_text(exc.message),
            "retryable": exc.retryable,
            "correlation_id": correlation_id,
            "details": redact_mapping(exc.details),
        }
        _logger.warning(
            "Domain error on %s %s: %s",
            request.method,
            request.url.path,
            exc.code,
            extra={
                "correlation_id": correlation_id,
                "metadata": {"status_code": http_status},
            },
        )
        return JSONResponse(
            status_code=http_status,
            content=payload,
            headers=_build_headers(request, extra_headers),
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        correlation_id = getattr(request.state, "correlation_id", None)
        sanitized_errors = [
            {
                "loc": list(err.get("loc", ())),
                "msg": redact_text(str(err.get("msg", "Invalid value"))),
                "type": str(err.get("type", "value_error")),
            }
            for err in exc.errors()
        ]
        payload = {
            "error": "REQUEST_VALIDATION_ERROR",
            "message": "Request validation failed",
            "retryable": False,
            "correlation_id": correlation_id,
            "details": {"errors": sanitized_errors},
        }
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content=payload,
            headers=_build_headers(request),
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        correlation_id = getattr(request.state, "correlation_id", None)
        payload: dict[str, Any] = {
            "error": f"HTTP_{exc.status_code}",
            "message": redact_text(str(exc.detail)),
            "retryable": exc.status_code >= 500,
            "correlation_id": correlation_id,
            "details": {},
        }
        return JSONResponse(
            status_code=exc.status_code,
            content=payload,
            headers=_build_headers(request),
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(
        request: Request,
        exc: Exception,
    ) -> JSONResponse:
        correlation_id = getattr(request.state, "correlation_id", None)
        _logger.exception(
            "Unhandled server exception on %s %s",
            request.method,
            request.url.path,
            extra={"correlation_id": correlation_id},
        )
        settings = getattr(request.app.state, "settings", None)
        debug_mode = bool(settings and settings.debug and settings.environment == "development")
        message = (
            redact_text(str(exc)) if debug_mode else "An unexpected internal error occurred."
        )
        payload: dict[str, Any] = {
            "error": "INTERNAL_SERVER_ERROR",
            "message": message,
            "retryable": True,
            "correlation_id": correlation_id,
            "details": {},
        }
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content=payload,
            headers=_build_headers(request),
        )
