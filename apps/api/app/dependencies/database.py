"""FastAPI dependencies for runtime settings, SQLAlchemy sessions, and repositories."""

from collections.abc import Iterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.orm import Session

from packages.core.config import PlatformSettings, get_settings
from packages.database.repositories import (
    CheckpointRepository,
    PipelineRunRepository,
    SourceRegistryRepository,
)
from packages.database.session import get_session_factory


def get_app_settings(request: Request) -> PlatformSettings:
    """Resolve active platform settings attached to app state or global settings."""
    app_settings = getattr(request.app.state, "settings", None)
    if isinstance(app_settings, PlatformSettings):
        return app_settings
    return get_settings()


def get_db_session(
    settings: Annotated[PlatformSettings, Depends(get_app_settings)],
) -> Iterator[Session]:
    """Provide a request-scoped SQLAlchemy Session with automatic rollback and close."""
    factory = get_session_factory(settings)
    session = factory()
    try:
        yield session
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def get_source_registry_repository(
    session: Annotated[Session, Depends(get_db_session)],
) -> SourceRegistryRepository:
    """Provide a request-scoped SourceRegistryRepository."""
    return SourceRegistryRepository(session)


def get_checkpoint_repository(
    session: Annotated[Session, Depends(get_db_session)],
) -> CheckpointRepository:
    """Provide a request-scoped CheckpointRepository."""
    return CheckpointRepository(session)


def get_pipeline_run_repository(
    session: Annotated[Session, Depends(get_db_session)],
) -> PipelineRunRepository:
    """Provide a request-scoped PipelineRunRepository."""
    return PipelineRunRepository(session)
