"""Database connection and pool configuration derived from PlatformSettings."""

from __future__ import annotations

from dataclasses import dataclass

from packages.core.config import PlatformSettings, get_settings


@dataclass(frozen=True)
class DatabaseConfig:
    """Resolved PostgreSQL connection configuration for application data."""

    dsn: str
    masked_dsn: str
    pool_size: int
    max_overflow: int
    pool_timeout: int
    echo: bool = False

    @classmethod
    def from_settings(cls, settings: PlatformSettings | None = None) -> DatabaseConfig:
        cfg = settings or get_settings()
        return cls(
            dsn=cfg.postgres_dsn(driver="postgresql+psycopg2", masked=False),
            masked_dsn=cfg.postgres_dsn(driver="postgresql+psycopg2", masked=True),
            pool_size=cfg.postgres_pool_size,
            max_overflow=cfg.postgres_max_overflow,
            pool_timeout=cfg.postgres_pool_timeout,
            echo=False,
        )
