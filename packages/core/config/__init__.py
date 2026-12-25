"""Immutable configuration contracts for the shared runtime."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Any
from urllib.parse import quote

from packages.core.exceptions import ConfigurationError

Getter = Callable[[str, Any], Any]


def _bounded(get: Getter, name: str, default: int | float, low: float, high: float) -> int | float:
    try:
        raw = get(name, default)
        if isinstance(raw, bool):
            raise ValueError
        value = int(raw) if isinstance(default, int) else float(raw)
        if not low <= value <= high:
            raise ValueError
        return value
    except (ValueError, TypeError, OverflowError):
        raise ConfigurationError(f"Invalid configuration: {name}") from None


@dataclass(frozen=True, slots=True)
class PoolPolicy:
    connect_timeout: int
    acquire_attempts: int
    initial_delay: float
    max_delay: float

    @classmethod
    def load(cls, get: Getter, *, development: bool) -> PoolPolicy:
        policy = cls(
            int(_bounded(get, "POSTGRES_POOL_CONNECT_TIMEOUT", 2 if development else 5, 1, 60)),
            int(_bounded(get, "POSTGRES_POOL_ACQUIRE_RETRIES", 15, 1, 100)),
            float(_bounded(get, "POSTGRES_POOL_ACQUIRE_RETRY_DELAY", 0.2, 0.01, 10)),
            float(_bounded(get, "POSTGRES_POOL_MAX_RETRY_DELAY", 1.0, 0.01, 30)),
        )
        if policy.initial_delay > policy.max_delay:
            raise ConfigurationError("Pool initial retry delay exceeds maximum delay")
        return policy


@dataclass(frozen=True, slots=True)
class SearchPolicy:
    statement_timeout_ms: int
    max_offset: int

    @classmethod
    def load(cls, get: Getter) -> SearchPolicy:
        return cls(
            int(_bounded(get, "SEARCH_STATEMENT_TIMEOUT_MS", 3000, 100, 60000)),
            int(_bounded(get, "SEARCH_MAX_OFFSET", 10000, 0, 1000000)),
        )


def postgres_url(*, host: str, port: int, database: str, user: str, password: str) -> str:
    """Encode components separately; do not turn credentials into URI syntax."""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    auth = quote(user, safe="")
    if password:
        auth += ":" + quote(password, safe="")
    return f"postgresql://{auth}@{host}:{port}/{quote(database, safe='')}"

@dataclass(frozen=True, slots=True)
class HttpPolicy:
    connect_timeout: float
    read_timeout: float
    retries: int
    backoff: float
    pool_connections: int
    pool_maxsize: int
    max_download_bytes: int
    domain_limits: dict[str, float]

    @classmethod
    def load(cls, get: Getter) -> HttpPolicy:
        import json
        try:
            raw = get("HTTP_DOMAIN_RATE_LIMITS", "{}")
            domains = json.loads(raw) if isinstance(raw, str) else raw
            if not isinstance(domains, dict) or any(
                not isinstance(k, str) or not k or isinstance(v, bool)
                or not isinstance(v, (int, float)) or not 0 < v <= 10000
                for k, v in domains.items()
            ):
                raise ValueError
        except (ValueError, TypeError):
            raise ConfigurationError("Invalid HTTP_DOMAIN_RATE_LIMITS") from None
        return cls(
            float(_bounded(get, "HTTP_CONNECT_TIMEOUT", 5.0, 0.1, 120)),
            float(_bounded(get, "HTTP_READ_TIMEOUT", 30.0, 0.1, 600)),
            int(_bounded(get, "HTTP_MAX_RETRIES", 4, 0, 10)),
            float(_bounded(get, "HTTP_RETRY_BACKOFF", 1.5, 0, 60)),
            int(_bounded(get, "HTTP_POOL_CONNECTIONS", 25, 1, 1000)),
            int(_bounded(get, "HTTP_POOL_MAXSIZE", 50, 1, 1000)),
            int(_bounded(get, "HTTP_MAX_DOWNLOAD_BYTES", 20 * 1024**3, 1, 1024**4)),
            domains,
        )
