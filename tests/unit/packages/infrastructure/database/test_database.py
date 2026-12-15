"""Regression tests for the target PostgreSQL infrastructure boundary."""

from __future__ import annotations

from threading import Thread

import pytest

from dataextraction_infrastructure.database import (
    ConnectionPoolConfig,
    DatabaseConfigurationError,
    DatabasePoolBusyError,
    DatabasePoolClosedError,
    DatabasePoolTimeoutError,
    PostgresConnectionPool,
    PostgresUnitOfWork,
    UnitOfWorkStateError,
    transaction,
)


class FakeConnection:
    def __init__(self) -> None:
        self.closed = False
        self.status = 1
        self.commits = 0
        self.rollbacks = 0
        self.sessions: list[dict[str, bool]] = []

    def set_session(self, **settings: bool) -> None:
        self.sessions.append(settings)

    def commit(self) -> None:
        self.commits += 1
        self.status = 1

    def rollback(self) -> None:
        self.rollbacks += 1
        self.status = 1


class FakeDriverPool:
    instance: "FakeDriverPool"

    def __init__(self, minimum: int, maximum: int, **kwargs: object) -> None:
        self.minimum = minimum
        self.maximum = maximum
        self.kwargs = kwargs
        self.connection = FakeConnection()
        self.returned: list[bool] = []
        self.closed = False
        FakeDriverPool.instance = self

    def getconn(self, key: object | None = None) -> FakeConnection:
        return self.connection

    def putconn(
        self,
        conn: FakeConnection | None = None,
        key: object | None = None,
        close: bool = False,
    ) -> None:
        self.returned.append(close)

    def closeall(self) -> None:
        self.closed = True


def make_pool() -> PostgresConnectionPool:
    return PostgresConnectionPool(
        ConnectionPoolConfig(dsn="dbname=test", maximum_size=4),
        pool_factory=FakeDriverPool,
    )


@pytest.mark.parametrize(
    "settings",
    [
        {"dsn": ""},
        {"dsn": "x", "minimum_size": 0},
        {"dsn": "x", "minimum_size": 3, "maximum_size": 2},
        {"dsn": "x", "maximum_size": 101},
        {"dsn": "x", "connect_timeout_seconds": 0},
        {"dsn": "x", "acquire_timeout_seconds": 0},
        {"dsn": "x", "lock_timeout_ms": 50, "statement_timeout_ms": 10},
        {"dsn": "x", "application_name": "unsafe name"},
    ],
)
def test_invalid_pool_configuration_fails_closed(settings):
    with pytest.raises(DatabaseConfigurationError):
        ConnectionPoolConfig(**settings)


def test_pool_passes_bounded_secret_safe_driver_configuration():
    config = ConnectionPoolConfig(dsn="postgresql://secret@example/db", maximum_size=4)
    pool = PostgresConnectionPool(config, pool_factory=FakeDriverPool)

    assert "secret" not in repr(config)
    assert FakeDriverPool.instance.minimum == 1
    assert FakeDriverPool.instance.maximum == 4
    assert FakeDriverPool.instance.kwargs["connect_timeout"] == 10
    assert "statement_timeout=30000" in FakeDriverPool.instance.kwargs["options"]
    pool.close()
    assert FakeDriverPool.instance.closed


def test_pool_rolls_back_dirty_connection_before_reuse():
    pool = make_pool()
    connection = FakeDriverPool.instance.connection
    connection.status = 2

    with pool.connection() as borrowed:
        assert borrowed is connection

    assert connection.rollbacks == 1
    assert FakeDriverPool.instance.returned == [False]


def test_closed_pool_rejects_new_borrowers():
    pool = make_pool()
    pool.close()
    pool.close()

    with pytest.raises(DatabasePoolClosedError):
        with pool.connection():
            pass


def test_pool_waits_for_capacity_and_times_out_without_leaking_slot():
    pool = PostgresConnectionPool(
        ConnectionPoolConfig(dsn="dbname=test", maximum_size=1, acquire_timeout_seconds=1),
        pool_factory=FakeDriverPool,
    )
    outcome: list[BaseException] = []

    def borrow() -> None:
        try:
            with pool.connection():
                pass
        except BaseException as error:
            outcome.append(error)

    with pool.connection():
        thread = Thread(target=borrow)
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert len(outcome) == 1
        assert isinstance(outcome[0], DatabasePoolTimeoutError)
        with pytest.raises(DatabasePoolBusyError):
            pool.close()

    with pool.connection():
        pass
    pool.close()


def test_transaction_commits_success_and_rolls_back_failure():
    pool = make_pool()
    connection = FakeDriverPool.instance.connection

    with transaction(pool, readonly=True) as active:
        assert active is connection

    assert connection.commits == 1
    assert connection.sessions == [{"readonly": True, "autocommit": False}]

    with pytest.raises(RuntimeError, match="failed"):
        with transaction(pool):
            raise RuntimeError("failed")

    assert connection.rollbacks == 1


def test_unit_of_work_requires_explicit_commit():
    pool = make_pool()
    connection = FakeDriverPool.instance.connection

    with PostgresUnitOfWork(pool) as work:
        assert work.connection is connection

    assert connection.commits == 0
    assert connection.rollbacks == 1

    with PostgresUnitOfWork(pool) as work:
        work.commit()

    assert connection.commits == 1
    assert connection.rollbacks == 1


def test_unit_of_work_rejects_inactive_operations():
    work = PostgresUnitOfWork(make_pool())

    with pytest.raises(UnitOfWorkStateError):
        _ = work.connection
    with pytest.raises(UnitOfWorkStateError):
        work.commit()
    with pytest.raises(UnitOfWorkStateError):
        work.rollback()


def test_unit_of_work_setup_failure_returns_connection():
    pool = make_pool()
    connection = FakeDriverPool.instance.connection

    def fail_setup(**settings: bool) -> None:
        connection.status = 2
        raise RuntimeError("session setup failed")

    connection.set_session = fail_setup
    with pytest.raises(RuntimeError, match="session setup failed"):
        with PostgresUnitOfWork(pool):
            pass

    assert FakeDriverPool.instance.returned == [False]
    assert connection.rollbacks == 1
