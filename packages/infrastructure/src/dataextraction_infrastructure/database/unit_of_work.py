"""Manual-commit unit of work for multi-repository PostgreSQL operations."""

from __future__ import annotations

from types import TracebackType
from typing import Any

from .connection import PostgresConnectionPool


class UnitOfWorkStateError(RuntimeError):
    """Raised when a unit of work is used outside its active context."""


class PostgresUnitOfWork:
    """Provide one connection and require an explicit commit decision."""

    def __init__(self, pool: PostgresConnectionPool, *, readonly: bool = False) -> None:
        self._pool = pool
        self._readonly = readonly
        self._connection_context: Any | None = None
        self._connection: Any | None = None
        self._committed = False

    @property
    def connection(self) -> Any:
        if self._connection is None:
            raise UnitOfWorkStateError("Unit of work is not active")
        return self._connection

    def __enter__(self) -> PostgresUnitOfWork:
        if self._connection is not None:
            raise UnitOfWorkStateError("Unit of work is already active")
        self._connection_context = self._pool.connection()
        self._connection = self._connection_context.__enter__()
        try:
            self._connection.set_session(readonly=self._readonly, autocommit=False)
        except BaseException as error:
            try:
                self._connection_context.__exit__(type(error), error, error.__traceback__)
            finally:
                self._connection_context = None
                self._connection = None
            raise
        self._committed = False
        return self

    def commit(self) -> None:
        if self._connection is None:
            raise UnitOfWorkStateError("Cannot commit an inactive unit of work")
        self._connection.commit()
        self._committed = True

    def rollback(self) -> None:
        if self._connection is None:
            raise UnitOfWorkStateError("Cannot roll back an inactive unit of work")
        self._connection.rollback()
        self._committed = False

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        assert self._connection_context is not None
        try:
            if exc_type is not None or not self._committed:
                self.connection.rollback()
        finally:
            self._connection_context.__exit__(exc_type, exc_value, traceback)
            self._connection_context = None
            self._connection = None
            self._committed = False
