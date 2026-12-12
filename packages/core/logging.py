"""Structured logging and secret redaction for the DataExtraction B2B Platform."""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

REDACTED = "[REDACTED]"

_CREDENTIAL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"gsk_[A-Za-z0-9]{20,}"),
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"ASIA[0-9A-Z]{16}"),
    re.compile(r"sk-[A-Za-z0-9_\-]{20,}"),
    re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._\-]{16,}"),
    re.compile(r"([a-zA-Z][a-zA-Z0-9+.\-]*://[^:/@\s]+:)([^@\s]+)(@)"),
    re.compile(r"(?i)((?:password|passwd|secret|api_key|apikey|token)=)([^\s&;,]+)"),
)

_SENSITIVE_KEY_TOKENS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "jwt",
    "api_key",
    "apikey",
    "authorization",
    "private_key",
    "access_key",
)


def mask_secret(value: str | None) -> str:
    """Return '****<last4>' for non-empty secrets or '' for empty values."""
    if not value:
        return ""
    raw = str(value)
    if len(raw) <= 4:
        return "****"
    return f"****{raw[-4:]}"


def redact_text(text: str) -> str:
    """Scrub credential-shaped substrings and URI passwords from free text."""
    if not text:
        return text
    out = text
    for pat in _CREDENTIAL_PATTERNS:
        if pat.groups == 3:
            out = pat.sub(lambda m: f"{m.group(1)}{REDACTED}{m.group(3)}", out)
        elif pat.groups == 2:
            out = pat.sub(lambda m: f"{m.group(1)}{REDACTED}", out)
        elif pat.groups == 1:
            out = pat.sub(lambda m: f"{m.group(1)}{REDACTED}", out)
        else:
            out = pat.sub(REDACTED, out)
    return out


def redact_mapping(data: Any) -> Any:
    """Recursively mask sensitive dictionary keys and redact string values."""
    if isinstance(data, dict):
        sanitized: dict[str, Any] = {}
        for key, val in data.items():
            lowered = str(key).lower()
            if any(tok in lowered for tok in _SENSITIVE_KEY_TOKENS):
                sanitized[key] = REDACTED
            else:
                sanitized[key] = redact_mapping(val)
        return sanitized
    if isinstance(data, list):
        return [redact_mapping(item) for item in data]
    if isinstance(data, tuple):
        return tuple(redact_mapping(item) for item in data)
    if isinstance(data, str):
        return redact_text(data)
    return data


class RedactingFilter(logging.Filter):
    """Logging filter that strips credential values from formatted log messages."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
            cleaned = redact_text(rendered)
            if cleaned != rendered:
                record.msg = cleaned
                record.args = ()
            for attr in ("metadata", "context"):
                payload = getattr(record, attr, None)
                if payload is not None:
                    setattr(record, attr, redact_mapping(payload))
        except Exception:
            # Never allow logging filters to crash application code.
            pass
        return True


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line JSON with ISO-8601 UTC timestamps."""

    def __init__(self, service_name: str = "dataextraction-b2b") -> None:
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "service": self.service_name,
            "message": redact_text(record.getMessage()),
        }
        for field_name in ("run_id", "stage", "source", "tenant_id", "correlation_id"):
            val = getattr(record, field_name, None)
            if val is not None:
                payload[field_name] = val

        duration_ms = getattr(record, "duration_ms", None)
        if duration_ms is not None:
            payload["duration_ms"] = round(float(duration_ms), 2)

        metadata = getattr(record, "metadata", None)
        if metadata:
            payload["metadata"] = redact_mapping(metadata)

        if record.exc_info:
            payload["exception"] = redact_text(self.formatException(record.exc_info))

        return json.dumps(payload, default=str, ensure_ascii=False)


class StandardLogFormatter(logging.Formatter):
    """Readable single-line formatter for local development terminals."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        ctx_parts: list[str] = []
        for field_name, label in (
            ("stage", "stage"),
            ("source", "src"),
            ("run_id", "run"),
            ("tenant_id", "tenant"),
        ):
            val = getattr(record, field_name, None)
            if val is not None:
                ctx_parts.append(f"{label}={val}")
        duration_ms = getattr(record, "duration_ms", None)
        if duration_ms is not None:
            ctx_parts.append(f"{float(duration_ms):.1f}ms")
        ctx = f" [{', '.join(ctx_parts)}]" if ctx_parts else ""

        line = f"[{ts}] [{record.levelname:<7}] [{record.name}]{ctx} {redact_text(record.getMessage())}"
        if record.exc_info:
            line += "\n" + redact_text(self.formatException(record.exc_info))
        return line


class BoundLogger:
    """Context-binding wrapper around stdlib logging.Logger."""

    def __init__(self, logger: logging.Logger, context: dict[str, Any] | None = None) -> None:
        self._logger = logger
        self._context: dict[str, Any] = dict(context or {})

    def bind(self, **kwargs: Any) -> BoundLogger:
        """Return a new BoundLogger with merged structured context."""
        merged = {**self._context, **kwargs}
        return BoundLogger(self._logger, merged)

    def _emit(self, level: int, msg: str, *args: Any, **kwargs: Any) -> None:
        extra = dict(kwargs.pop("extra", {}) or {})
        merged_extra = {**self._context, **extra}
        self._logger.log(level, msg, *args, extra=merged_extra, **kwargs)

    def debug(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit(logging.DEBUG, msg, *args, **kwargs)

    def info(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit(logging.INFO, msg, *args, **kwargs)

    def warning(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit(logging.WARNING, msg, *args, **kwargs)

    def error(self, msg: str, *args: Any, **kwargs: Any) -> None:
        self._emit(logging.ERROR, msg, *args, **kwargs)

    def exception(self, msg: str, *args: Any, **kwargs: Any) -> None:
        kwargs["exc_info"] = True
        self._emit(logging.ERROR, msg, *args, **kwargs)

    @contextmanager
    def timed(self, operation: str, **metadata: Any) -> Iterator[None]:
        """Measure operation latency and emit completion/failure logs."""
        started = time.perf_counter()
        try:
            yield
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            self.info(
                f"Completed {operation}",
                extra={"duration_ms": elapsed_ms, "metadata": metadata},
            )
        except Exception as exc:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            self.error(
                f"Failed {operation}: {exc}",
                extra={"duration_ms": elapsed_ms, "metadata": metadata},
            )
            raise


_HANDLER_WRAP_INSTALLED = False


def install_redaction() -> None:
    """Attach RedactingFilter to root handlers and future logging handlers (idempotent)."""
    global _HANDLER_WRAP_INSTALLED
    flt = RedactingFilter()
    root = logging.getLogger()
    for handler in root.handlers:
        if not any(isinstance(existing, RedactingFilter) for existing in handler.filters):
            handler.addFilter(flt)
    if _HANDLER_WRAP_INSTALLED:
        return
    _HANDLER_WRAP_INSTALLED = True

    original_init = logging.Handler.__init__

    def _wrapped_init(self: logging.Handler, *args: Any, **kwargs: Any) -> None:
        original_init(self, *args, **kwargs)
        self.addFilter(RedactingFilter())

    logging.Handler.__init__ = _wrapped_init  # type: ignore[method-assign]


def configure_logging(
    *,
    level: str | None = None,
    log_format: str | None = None,
    service_name: str = "dataextraction-b2b",
) -> None:
    """Configure root logging with redaction and standard or JSON output."""
    install_redaction()
    resolved_level = (level or os.getenv("LOG_LEVEL") or "INFO").upper()
    resolved_format = (log_format or os.getenv("LOG_FORMAT") or "standard").lower()

    formatter: logging.Formatter = (
        JsonLogFormatter(service_name=service_name)
        if resolved_format == "json"
        else StandardLogFormatter()
    )

    root = logging.getLogger()
    root.setLevel(getattr(logging, resolved_level, logging.INFO))

    if not root.handlers:
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setFormatter(formatter)
        stream_handler.addFilter(RedactingFilter())
        root.addHandler(stream_handler)
    else:
        for handler in root.handlers:
            handler.setFormatter(formatter)
            if not any(isinstance(f, RedactingFilter) for f in handler.filters):
                handler.addFilter(RedactingFilter())


def get_logger(name: str = "dataextraction") -> BoundLogger:
    """Return a structured BoundLogger inheriting configured handlers."""
    if not logging.getLogger().handlers:
        configure_logging()
    return BoundLogger(logging.getLogger(name))
