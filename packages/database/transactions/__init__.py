"""Connection lifecycle independent of individual repository implementations."""
from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

from packages.core.exceptions import DatabaseUnavailableError


@contextmanager
def transaction(acquire: Callable[[], Any], release: Callable[[Any], None], *, read_only: bool = False) -> Iterator[Any]:
    conn = acquire()
    if conn is None:
        raise DatabaseUnavailableError("No database connection available")
    try:
        if read_only:
            with conn.cursor() as cur:
                cur.execute("SET TRANSACTION READ ONLY")
        yield conn
        if not read_only:
            conn.commit()
        else:
            conn.rollback()
    except BaseException:
        conn.rollback()
        raise
    finally:
        release(conn)
