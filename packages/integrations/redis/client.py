"""Redis / Valkey client factory, pool management, and health verification helpers."""

from __future__ import annotations

from typing import Any

import redis

from packages.core.config import PlatformSettings, get_settings
from packages.core.exceptions import ConfigurationError

_POOLS: dict[tuple[str, int, int, str, float], redis.ConnectionPool] = {}


def get_redis_pool(
    settings: PlatformSettings | None = None,
    *,
    socket_timeout: float = 2.0,
) -> redis.ConnectionPool:
    """Return a cached Redis ConnectionPool for the configured endpoint."""
    cfg = settings or get_settings()
    if socket_timeout <= 0:
        raise ConfigurationError("socket_timeout must be greater than zero")

    key = (cfg.redis_host, cfg.redis_port, cfg.redis_db, cfg.redis_password, socket_timeout)
    pool = _POOLS.get(key)
    if pool is None:
        pool = redis.ConnectionPool(
            host=cfg.redis_host,
            port=cfg.redis_port,
            password=cfg.redis_password or None,
            db=cfg.redis_db,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_timeout,
            decode_responses=True,
            max_connections=20,
        )
        _POOLS[key] = pool
    return pool


def reset_redis_pools() -> None:
    """Disconnect and clear cached Redis connection pools (for shutdown/tests)."""
    for pool in _POOLS.values():
        pool.disconnect()
    _POOLS.clear()


def build_redis_client(
    settings: PlatformSettings | None = None,
    *,
    socket_timeout: float = 2.0,
    decode_responses: bool = True,
) -> redis.Redis:
    """Create a configured Redis client without exposing credentials in logs."""
    cfg = settings or get_settings()
    if decode_responses:
        pool = get_redis_pool(cfg, socket_timeout=socket_timeout)
        return redis.Redis(connection_pool=pool)

    if socket_timeout <= 0:
        raise ConfigurationError("socket_timeout must be greater than zero")
    return redis.Redis(
        host=cfg.redis_host,
        port=cfg.redis_port,
        password=cfg.redis_password or None,
        db=cfg.redis_db,
        socket_timeout=socket_timeout,
        socket_connect_timeout=socket_timeout,
        decode_responses=False,
    )


def ping_redis(
    settings: PlatformSettings | None = None,
    *,
    socket_timeout: float = 2.0,
) -> dict[str, Any]:
    """Verify Redis connectivity with a PING probe and return non-sensitive status."""
    cfg = settings or get_settings()
    client = build_redis_client(cfg, socket_timeout=socket_timeout, decode_responses=True)
    ok = bool(client.ping())
    return {
        "ok": ok,
        "host": cfg.redis_host,
        "port": cfg.redis_port,
        "db": cfg.redis_db,
    }
