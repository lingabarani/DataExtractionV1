"""
Secret redaction helpers.

`mask()` shows only the last 4 characters of a key.
`RedactingFilter` scrubs key-shaped strings from every log record so a key can
never reach a log file by accident.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from threading import RLock
from typing import Any

# Patterns of well-known credential formats.
_PATTERNS = [
    re.compile(r"gsk_[A-Za-z0-9]{20,}"),                                  # Groq
    re.compile(r"AKIA[0-9A-Z]{16}"),                                      # AWS access key id
    re.compile(r"ASIA[0-9A-Z]{16}"),                                      # AWS temporary access key id
    re.compile(r"sk-[A-Za-z0-9_\-]{20,}"),                                # OpenAI-style
    re.compile(r"(?i)(bearer\s+)[^\s,;\'\"]+"),                   # bearer tokens
    re.compile(r"eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}"),  # bare JWTs
    re.compile(r"(?i)([?&](?:token|api_key|apikey|access_token|secret|password)=)[^&\s'\"]+"),  # query secrets
    re.compile(r"([a-zA-Z][a-zA-Z0-9+.\-]*://[^:/\s@]*:)([^@\s]+)(@)"),   # URL-embedded passwords (incl. redis://:pass@)
    re.compile(r"""(?i)((?:[\w-]*password|[\w-]*secret|[\w-]*api[_-]?key|[\w-]*token|x-api-key)['"]?\s*[:=]\s*['"]?)[^\s&,;'"}]+"""),
]

REDACTED = "[REDACTED]"


def mask(value: str | None) -> str:
    """Return '****abcd' (last 4 chars) or '' for empty input."""
    if not value:
        return ""
    value = str(value)
    if len(value) <= 4:
        return "****"
    return "****" + value[-4:]


_PII_PATTERNS = [
    re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b"),    # emails
    re.compile(r"(?<!\w)(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}(?!\w)"),  # US/CA phones
    re.compile(r"(?<!\w)\+52[-.\s]?\d{2,3}[-.\s]?\d{3,4}[-.\s]?\d{4}(?!\w)"),       # MX phones
]


def redact_pii(text: str) -> str:
    """Replace email addresses and US/MX phone numbers in `text` for safe logging."""
    if not text:
        return text
    out = redact_text(text)
    for pat in _PII_PATTERNS:
        out = pat.sub("[PII_REDACTED]", out)
    return out


def redact_text(text: str) -> str:
    """Replace any credential-shaped substring in `text`."""
    if not text:
        return text
    out = text
    for pat in _PATTERNS:
        if pat.groups == 3:
            out = pat.sub(lambda m: m.group(1) + REDACTED + m.group(3), out)
        elif pat.groups == 1:
            out = pat.sub(lambda m: m.group(1) + REDACTED, out)
        else:
            out = pat.sub(REDACTED, out)
    return out


_SENSITIVE_KEYS = ("password", "passwd", "secret", "token", "jwt", "api_key", "apikey",
                   "authorization", "private_key", "access_key", "cookie")
_CONTACT_KEYS = {"email", "emails", "phone", "phones", "contact_email", "contact_phone"}

def redact_mapping(data: Any, *, _depth: int = 0) -> Any:
    """Sanitize nested logging fields, including free-text values."""
    if _depth >= 12:
        return REDACTED
    if isinstance(data, Mapping):
        return {
            redact_pii(str(key)): (
                REDACTED if (str(key).lower() in _CONTACT_KEYS
                             or any(token in str(key).lower() for token in _SENSITIVE_KEYS))
                else redact_mapping(value, _depth=_depth + 1)
            )
            for key, value in data.items()
        }
    if isinstance(data, (list, tuple, set, frozenset)):
        return [redact_mapping(value, _depth=_depth + 1) for value in data]
    if isinstance(data, str):
        return redact_pii(data)
    if data is None or isinstance(data, (bool, int, float)):
        return data
    return REDACTED


class RedactingFilter(logging.Filter):
    """Sanitize final messages, exception traces and structured attributes."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            record.msg = redact_pii(record.getMessage())
            record.args = ()
            for attr in ("metadata", "context"):
                if hasattr(record, attr):
                    setattr(record, attr, redact_mapping(getattr(record, attr)))
            if record.exc_info:
                # Cache only the sanitized exception rendering. Otherwise the
                # standard formatter would render the original unsanitized value.
                record.exc_text = redact_pii(logging.Formatter().formatException(record.exc_info))
                record.exc_info = None
            elif record.exc_text:
                record.exc_text = redact_pii(record.exc_text)
            if record.stack_info:
                record.stack_info = redact_pii(record.stack_info)
        except Exception:
            # Fail closed rather than emitting a potentially sensitive record.
            record.msg = "[LOG_REDACTION_FAILED]"
            record.args = ()
            record.exc_info = record.exc_text = record.stack_info = None
            record.metadata = {}
            record.context = {}
        return True


_INSTALLED = False
_LOCK = RLock()


def install_redaction() -> None:
    """Apply filtering to current and subsequently-created standard handlers."""
    global _INSTALLED
    with _LOCK:
        loggers = [logging.getLogger(), *logging.Logger.manager.loggerDict.values()]
        for logger in loggers:
            if isinstance(logger, logging.Logger):
                for handler in logger.handlers:
                    if not any(isinstance(f, RedactingFilter) for f in handler.filters):
                        handler.addFilter(RedactingFilter())
        if _INSTALLED:
            return
        original_init = logging.Handler.__init__

        def patched_init(self, *args: Any, **kwargs: Any) -> None:
            original_init(self, *args, **kwargs)
            self.addFilter(RedactingFilter())

        logging.Handler.__init__ = patched_init
        _INSTALLED = True
