"""A fake asyncpg pool, so the unit tests need no PostgreSQL server.

The fake implements only what pgmesh actually calls — ``acquire()`` as an async
context manager, ``fetch``/``fetchrow``/``fetchval``/``execute``/``executemany``
on the connection, and ``close``/``terminate`` on the pool. Anything the tests
need to provoke (slow queries, connection failures, pool exhaustion) is
configured per fixture rather than patched in.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from pgmesh import PGCluster

DSNS = {
    1: "postgresql://user:secret@db1.internal:5432/app",
    2: "postgresql://user:secret@db2.internal:5432/app",
    "analytics": "postgresql://user:secret@db3.internal:5432/analytics",
}


class FakeConnection:
    """One connection handed out by :class:`FakePool`."""

    def __init__(self, pool: FakePool) -> None:
        self._pool = pool

    async def _call(self, method: str, sql: str, *args: Any) -> Any:
        pool = self._pool
        pool.queries.append((method, sql, args))
        driver = pool.driver
        if driver is not None:
            driver.in_flight += 1
            driver.peak_in_flight = max(driver.peak_in_flight, driver.in_flight)
        try:
            if pool.delay:
                await asyncio.sleep(pool.delay)
            if pool.query_error is not None:
                raise pool.query_error
            if callable(pool.result):
                return pool.result(sql, *args)
            return pool.result
        finally:
            if driver is not None:
                driver.in_flight -= 1

    async def fetch(self, sql: str, *args: Any) -> Any:
        return await self._call("fetch", sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        return await self._call("fetchrow", sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        return await self._call("fetchval", sql, *args)

    async def execute(self, sql: str, *args: Any) -> Any:
        return await self._call("execute", sql, *args)

    async def executemany(self, sql: str, args_seq: Any) -> Any:
        return await self._call("executemany", sql, args_seq)

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction(self._pool)


class _FakeTransaction:
    def __init__(self, pool: FakePool) -> None:
        self._pool = pool

    async def __aenter__(self) -> None:
        self._pool.transactions.append("begin")

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self._pool.transactions.append("rollback" if exc_type else "commit")
        return False


class _Acquisition:
    """What ``pool.acquire()`` returns: an async context manager."""

    def __init__(self, pool: FakePool) -> None:
        self._pool = pool

    async def __aenter__(self) -> FakeConnection:
        pool = self._pool
        if pool.acquire_delay:
            await asyncio.sleep(pool.acquire_delay)
        if pool.acquire_error is not None:
            raise pool.acquire_error
        pool.checked_out += 1
        pool.peak_checked_out = max(pool.peak_checked_out, pool.checked_out)
        return FakeConnection(pool)

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self._pool.checked_out -= 1
        self._pool.released += 1
        return False


class FakePool:
    """Stands in for ``asyncpg.Pool``."""

    def __init__(self, dsn: str, driver: FakeDriver | None = None, **kwargs: Any) -> None:
        self.dsn = dsn
        self.driver = driver
        self.kwargs = kwargs
        self.result: Any = []
        self.query_error: BaseException | None = None
        self.acquire_error: BaseException | None = None
        self.delay: float = 0.0
        self.acquire_delay: float = 0.0
        self.close_delay: float = 0.0
        self.queries: list[tuple[str, str, tuple[Any, ...]]] = []
        self.transactions: list[str] = []
        self.checked_out = 0
        self.peak_checked_out = 0
        self.released = 0
        self.closed = False
        self.terminated = False

    def acquire(self) -> _Acquisition:
        return _Acquisition(self)

    async def close(self) -> None:
        if self.close_delay:
            await asyncio.sleep(self.close_delay)
        self.closed = True

    def terminate(self) -> None:
        self.terminated = True
        self.closed = True


class FakeDriver:
    """A pool factory that records every pool it builds, keyed by DSN."""

    def __init__(self) -> None:
        self.pools: dict[str, FakePool] = {}
        self.calls: list[dict[str, Any]] = []
        self.connect_error: BaseException | None = None
        #: DSNs that should fail to connect, mapped to the error to raise.
        self.failing: dict[str, BaseException] = {}
        #: Queries running right now, across every pool, and the high-water mark.
        self.in_flight = 0
        self.peak_in_flight = 0

    async def __call__(self, dsn: str, **kwargs: Any) -> FakePool:
        self.calls.append({"dsn": dsn, **kwargs})
        if self.connect_error is not None:
            raise self.connect_error
        if dsn in self.failing:
            raise self.failing[dsn]
        pool = FakePool(dsn, driver=self, **kwargs)
        self.pools[dsn] = pool
        return pool

    def pool_for(self, database: Any) -> FakePool:
        """The pool built for one of the ``DSNS`` databases."""
        return self.pools[DSNS[database]]

    def fail(self, database: Any, error: BaseException) -> None:
        self.failing[DSNS[database]] = error

    @property
    def peak_concurrency(self) -> int:
        """The most queries this driver ever had running at the same moment."""
        return self.peak_in_flight


@pytest.fixture
def driver() -> FakeDriver:
    return FakeDriver()


@pytest.fixture
def cluster(driver: FakeDriver) -> PGCluster:
    """A three-database cluster wired to the fake driver."""
    return PGCluster(DSNS, pool_factory=driver, query_timeout=None)


@pytest.fixture
def make_cluster(driver: FakeDriver):
    """Build a cluster with custom options against the same fake driver."""

    def _make(databases: dict[Any, str] | None = None, **options: Any) -> PGCluster:
        return PGCluster(databases or DSNS, pool_factory=driver, **options)

    return _make
