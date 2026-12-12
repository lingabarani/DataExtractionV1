"""Generic SQLAlchemy repository base class."""

from __future__ import annotations

from typing import Generic, TypeVar
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from packages.database.base import Base

ModelT = TypeVar("ModelT", bound=Base)


class BaseRepository(Generic[ModelT]):
    """Typed generic CRUD repository bound to an active SQLAlchemy Session."""

    model: type[ModelT]

    def __init__(self, session: Session) -> None:
        self.session = session

    def get(self, record_id: UUID) -> ModelT | None:
        """Fetch an entity by primary key."""
        return self.session.get(self.model, record_id)

    def add(self, instance: ModelT) -> ModelT:
        """Stage a new entity and flush it to obtain DB defaults."""
        self.session.add(instance)
        self.session.flush()
        return instance

    def list_all(self, *, limit: int = 100, offset: int = 0) -> list[ModelT]:
        """Return paginated rows for the repository model."""
        stmt = select(self.model).offset(offset).limit(limit)
        return list(self.session.scalars(stmt).all())

    def delete(self, instance: ModelT) -> None:
        """Delete an entity and flush."""
        self.session.delete(instance)
        self.session.flush()
