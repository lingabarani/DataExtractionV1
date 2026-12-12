"""SQLAlchemy engine and session factory management."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from packages.core.config import PlatformSettings, get_settings
from packages.core.exceptions import DatabaseError
from packages.database.config import DatabaseConfig

_ENGINE: Engine | None = None
_SESSION_FACTORY: sessionmaker[Session] | None = None


def build_engine(settings: PlatformSettings | None = None) -> Engine:
    """Create a configured SQLAlchemy Engine with pre-ping pool health checks."""
    db_cfg = DatabaseConfig.from_settings(settings)
    return create_engine(
        db_cfg.dsn,
        pool_size=db_cfg.pool_size,
        max_overflow=db_cfg.max_overflow,
        pool_timeout=db_cfg.pool_timeout,
        pool_pre_ping=True,
        echo=db_cfg.echo,
    )


def get_engine(settings: PlatformSettings | None = None) -> Engine:
    """Return cached singleton SQLAlchemy Engine."""
    global _ENGINE
    if _ENGINE is None:
        _ENGINE = build_engine(settings)
    return _ENGINE


def get_session_factory(settings: PlatformSettings | None = None) -> sessionmaker[Session]:
    """Return cached sessionmaker bound to the application Engine."""
    global _SESSION_FACTORY
    if _SESSION_FACTORY is None:
        _SESSION_FACTORY = sessionmaker(
            bind=get_engine(settings),
            autoflush=False,
            expire_on_commit=False,
            class_=Session,
        )
    return _SESSION_FACTORY


def reset_engine() -> None:
    """Dispose cached engine and reset session factory (useful on reload/tests)."""
    global _ENGINE, _SESSION_FACTORY
    if _ENGINE is not None:
        _ENGINE.dispose()
    _ENGINE = None
    _SESSION_FACTORY = None


@contextmanager
def session_scope(settings: PlatformSettings | None = None) -> Iterator[Session]:
    """Provide a transactional SQLAlchemy Session scope with commit/rollback."""
    factory = get_session_factory(settings)
    session = factory()
    try:
        yield session
        session.commit()
    except Exception as exc:
        session.rollback()
        if isinstance(exc, DatabaseError):
            raise
        raise
    finally:
        session.close()


def ping_database(settings: PlatformSettings | None = None) -> bool:
    """Verify PostgreSQL connectivity via a lightweight SELECT 1 probe."""
    cfg = settings or get_settings()
    engine = get_engine(cfg)
    try:
        with engine.connect() as conn:
            result = conn.execute(text("SELECT 1")).scalar_one()
            return int(result) == 1
    except Exception as exc:
        raise DatabaseError(f"Database health probe failed: {exc}") from exc
