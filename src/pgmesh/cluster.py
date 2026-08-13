"""``PGCluster`` — the entry point: registration, routing, lifecycle, parallelism."""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from .config import ClusterConfig, normalize_databases, normalize_id
from .database import DBHandle
from .exceptions import ClusterClosedError, DatabaseNotFoundError
from .executor import ParallelExecutor

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping
    from types import TracebackType

    from .config import DatabaseConfig
    from .types import DatabaseId, OperationInput, ParallelResults, PoolFactory

__all__ = ["PGCluster"]

logger = logging.getLogger("pgmesh")


class PGCluster:
    """A registry of PostgreSQL databases, each with its own connection pool.

        databases = {
            1: "postgresql://user:pass@db1/app",
            2: "postgresql://user:pass@db2/app",
            "analytics": "postgresql://user:pass@db3/analytics",
        }

        async with PGCluster(databases, max_concurrency=10, query_timeout=5) as db:
            users = await db.connection(1).execute("SELECT * FROM users LIMIT 10")

            counts = await db.parallel([
                (1, "SELECT count(*) FROM users"),
                (2, "SELECT count(*) FROM orders"),
                ("analytics", "SELECT count(*) FROM events"),
            ])

    Pools are created on first use unless :meth:`startup` is called, and are
    always closed by :meth:`close` or by leaving the ``async with`` block.

    The instance is safe to share across tasks; it holds no per-query state.
    """

    __slots__ = ("_config", "_handles", "_executor", "_closed", "_pool_factory")

    def __init__(
        self,
        databases: Mapping[Any, str],
        *,
        max_concurrency: int = 10,
        query_timeout: float | None = None,
        connect_timeout: float | None = 10.0,
        pool_min_size: int = 1,
        pool_max_size: int = 10,
        max_inactive_connection_lifetime: float = 300.0,
        connect_kwargs: dict[str, Any] | None = None,
        explain: bool = False,
        pool_factory: PoolFactory | None = None,
    ) -> None:
        """Register ``databases`` as ``{id_or_label: connection_string}``.

        :param max_concurrency: ceiling on operations in flight in one
            :meth:`parallel` call.
        :param query_timeout: default seconds per query; ``None`` means no
            client-side limit.
        :param connect_timeout: seconds to wait when opening a connection.
        :param pool_min_size / pool_max_size: per-database pool sizing. Each
            database gets its own pool of this shape.
        :param connect_kwargs: extra keyword arguments passed straight to the
            driver's ``create_pool`` (``ssl``, ``server_settings``, ...).
        :param explain: log the query plan for every statement. Off by default.
            Uses plain ``EXPLAIN``, so statements are planned but never executed
            twice — a write cannot be double-applied. It does cost one extra
            round trip per query, so it is a debugging aid, not a production
            default. For a one-off plan, use :meth:`DBHandle.explain` instead.
        :param pool_factory: alternative pool builder; mainly a testing seam.

        Connection strings are taken as given — pgmesh never reads them from
        the environment and never logs them unmasked.
        """
        self._config = ClusterConfig(
            max_concurrency=max_concurrency,
            query_timeout=query_timeout,
            connect_timeout=connect_timeout,
            pool_min_size=pool_min_size,
            pool_max_size=pool_max_size,
            max_inactive_connection_lifetime=max_inactive_connection_lifetime,
            connect_kwargs=dict(connect_kwargs or {}),
            explain=explain,
        )
        self._pool_factory = pool_factory
        self._closed = False
        self._handles: dict[DatabaseId, DBHandle] = {
            database: DBHandle(self._config.for_database(database, dsn), pool_factory)
            for database, dsn in normalize_databases(databases).items()
        }
        self._executor = ParallelExecutor(self.connection, max_concurrency)

    # ------------------------------------------------------------- registry

    @property
    def config(self) -> ClusterConfig:
        """The cluster-wide defaults this instance was built with."""
        return self._config

    @property
    def databases(self) -> list[DatabaseId]:
        """Every registered identifier, in registration order."""
        return list(self._handles)

    @property
    def closed(self) -> bool:
        return self._closed

    def connection(self, database: DatabaseId) -> DBHandle:
        """Return the handle for ``database``.

        Accepts the integer or label it was registered under; ``1`` and ``"1"``
        address the same database. Lookup is synchronous — nothing connects
        until a query runs.

        :raises DatabaseNotFoundError: if nothing is registered under that id.
        """
        if self._closed:
            raise ClusterClosedError()
        try:
            key = normalize_id(database)
        except Exception:
            raise DatabaseNotFoundError(database, self.databases) from None
        try:
            return self._handles[key]
        except KeyError:
            raise DatabaseNotFoundError(database, self.databases) from None

    # Dict-style sugar: db[1] is db.connection(1).
    __getitem__ = connection

    def __contains__(self, database: object) -> bool:
        try:
            return normalize_id(database) in self._handles
        except Exception:
            return False

    def __iter__(self) -> Iterator[DatabaseId]:
        return iter(self._handles)

    def __len__(self) -> int:
        return len(self._handles)

    def __repr__(self) -> str:
        state = "closed" if self._closed else "open"
        return f"<PGCluster {state} databases={self.databases!r}>"

    def describe(self) -> list[DatabaseConfig]:
        """Per-database settings, with passwords masked — safe to log or expose."""
        return [handle.config for handle in self._handles.values()]

    # ------------------------------------------------------------ lifecycle

    async def startup(self) -> None:
        """Open every pool up front, so the first request pays no connect cost.

        All pools are built concurrently. If any fails, the ones that already
        opened are closed again before the error is raised — a half-started
        cluster is never handed back.
        """
        if self._closed:
            raise ClusterClosedError()
        results = await asyncio.gather(
            *(handle.startup() for handle in self._handles.values()),
            return_exceptions=True,
        )
        errors = [r for r in results if isinstance(r, BaseException)]
        if errors:
            await self.close()
            raise errors[0]

    async def close(self, *, timeout: float | None = 10.0) -> None:
        """Close every pool. Idempotent, and safe to call from a ``finally``."""
        if self._closed:
            return
        self._closed = True
        outcomes = await asyncio.gather(
            *(handle.close(timeout=timeout) for handle in self._handles.values()),
            return_exceptions=True,
        )
        for database, outcome in zip(self._handles, outcomes, strict=False):
            if isinstance(outcome, BaseException):
                logger.error("Failed to close database %r: %s", database, outcome)

    async def __aenter__(self) -> PGCluster:
        """Enter the cluster. Pools stay lazy; call :meth:`startup` to preopen."""
        if self._closed:
            raise ClusterClosedError()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    # ------------------------------------------------------------- querying

    async def execute(
        self,
        database: DatabaseId,
        sql: str,
        *args: Any,
        timeout: float | None = None,
    ) -> list[Any]:
        """Shorthand for ``cluster.connection(database).execute(sql, *args)``."""
        return await self.connection(database).execute(sql, *args, timeout=timeout)

    async def parallel(
        self,
        operations: Iterable[OperationInput],
        *,
        max_concurrency: int | None = None,
        timeout: float | None = None,
        raise_on_error: bool = False,
    ) -> ParallelResults:
        """Run operations across databases concurrently, isolating failures.

            results = await db.parallel([
                (1, "SELECT count(*) FROM users"),
                (2, "SELECT count(*) FROM orders WHERE status = $1", ["open"]),
                ("analytics", "SELECT count(*) FROM events"),
            ])

            results[1].value        # rows from database 1
            results.successes       # {database: rows} for the ones that worked
            results.failures        # {database: error} for the ones that did not

        Each entry is a ``Success`` or a ``Failure``; a database that times out
        or is unreachable does not affect the others. At most
        ``max_concurrency`` operations run at once — the rest queue.

        An empty ``operations`` list returns an empty result and touches no
        database.

        :raises ValueError: if the same database appears twice, since results
            are keyed by database.
        """
        if self._closed:
            raise ClusterClosedError()
        return await self._executor.run(
            operations,
            max_concurrency=max_concurrency,
            timeout=timeout,
            raise_on_error=raise_on_error,
        )

    async def parallel_map(
        self,
        sql: str,
        *args: Any,
        databases: Iterable[DatabaseId] | None = None,
        max_concurrency: int | None = None,
        timeout: float | None = None,
        raise_on_error: bool = False,
    ) -> ParallelResults:
        """Run one statement against every database (or a chosen subset).

            await db.parallel_map("SELECT count(*) FROM users")
        """
        if self._closed:
            raise ClusterClosedError()
        return await self._executor.map(
            self.databases if databases is None else databases,
            sql,
            *args,
            max_concurrency=max_concurrency,
            timeout=timeout,
            raise_on_error=raise_on_error,
        )

    async def health(
        self,
        *,
        timeout: float | None = 5.0,
        max_concurrency: int | None = None,
    ) -> dict[DatabaseId, bool]:
        """``SELECT 1`` against every database; ``{database: reachable}``."""
        results = await self.parallel_map(
            "SELECT 1", timeout=timeout, max_concurrency=max_concurrency
        )
        return {database: result.ok for database, result in results.items()}
