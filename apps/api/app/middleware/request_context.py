"""HTTP request context, correlation ID, timing, and access logging middleware."""

from __future__ import annotations

import re
import time
import uuid
from typing import Awaitable, Callable

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from packages.core.logging import get_logger

_SAFE_CORRELATION_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_access_logger = get_logger("apps.api.access")


def resolve_correlation_id(raw_value: str | None) -> str:
    """Validate incoming correlation header or generate a safe UUID hex token."""
    if raw_value:
        candidate = raw_value.strip()
        if _SAFE_CORRELATION_RE.fullmatch(candidate):
            return candidate
    return uuid.uuid4().hex


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Attach correlation ID, measure request latency, and apply safe headers."""

    async def dispatch(
        self,
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        correlation_id = resolve_correlation_id(request.headers.get("X-Correlation-ID"))
        request.state.correlation_id = correlation_id
        started = time.perf_counter()

        try:
            response = await call_next(request)
        except Exception:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            _access_logger.error(
                "HTTP %s %s raised unhandled exception",
                request.method,
                request.url.path,
                extra={
                    "correlation_id": correlation_id,
                    "duration_ms": elapsed_ms,
                },
            )
            raise

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        response.headers["X-Correlation-ID"] = correlation_id
        response.headers["X-Process-Time-Ms"] = f"{elapsed_ms:.2f}"
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")

        _access_logger.info(
            "HTTP %s %s -> %d",
            request.method,
            request.url.path,
            response.status_code,
            extra={
                "correlation_id": correlation_id,
                "duration_ms": elapsed_ms,
                "metadata": {
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": response.status_code,
                },
            },
        )
        return response
