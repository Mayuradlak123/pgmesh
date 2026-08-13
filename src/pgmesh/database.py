"""One registered database: its pool, and the queries that run against it."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from .exceptions import (
    ClusterClosedError,
    DatabaseConnectionError,
    QueryExecutionError,
    QueryTimeoutError,
)
from .pool import create_pool

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Sequence

    from .config import DatabaseConfig
    from .types import DatabaseId, Pool, PoolFactory

__all__ = ["DBHandle"]

logger = logging.getLogger("pgmesh")


class DBHandle:
    """A handle to one registered database.

    Obtained from :meth:`pgmesh.PGCluster.connection`; not constructed directly.
    Every query acquires a connection from this database's own pool, runs under
    a timeout, and releases the connection back — including when the query
    fails or times out.
    """

    __slots__ = ("_config", "_factory", "_pool", "_lock", "_closed")

    def __init__(self, config: DatabaseConfig, pool_factory: PoolFactory | None = None) -> None:
        self._config = config
        self._factory = pool_factory
        self._pool: Pool | None = None
        # Serialises pool creation: concurrent first queries must not each
        # build a pool and leak all but one.
        self._lock = asyncio.Lock()
        self._closed = False

    # ---------------------------------------------------------------- state

    @property
    def id(self) -> DatabaseId:
        """The identifier this database is registered under."""
        return self._config.id

    @property
    def config(self) -> DatabaseConfig:
        return self._config

    @property
    def is_connected(self) -> bool:
        """True once the pool exists (it is created on first use)."""
        return self._pool is not None

    @property
    def pool(self) -> Pool | None:
        """The underlying pool, or ``None`` before the first query."""
        return self._pool

    def __repr__(self) -> str:
        state = "closed" if self._closed else ("connected" if self._pool else "idle")
        return f"<DBHandle {self._config.id!r} {state} dsn={self._config.safe_dsn!r}>"

    # ------------------------------------------------------------ lifecycle

    async def startup(self) -> None:
        """Create the pool now, instead of on the first query.

        Idempotent, and safe to call from several tasks at once.
        """
        if self._closed:
            raise ClusterClosedError(f"Database {self._config.id!r} is closed")
        if self._pool is not None:
            return
        async with self._lock:
            if self._pool is None:
                if self._closed:
                    raise ClusterClosedError(f"Database {self._config.id!r} is closed")
                logger.debug("Creating pool for database %r (%s)", self.id, self._config.safe_dsn)
                self._pool = await create_pool(self._config, self._factory)

    async def close(self, *, timeout: float | None = 10.0) -> None:
        """Close the pool, waiting for checked-out connections to come back.

        If they do not return within ``timeout``, the pool is terminated so
        shutdown cannot hang forever.
        """
        self._closed = True
        pool, self._pool = self._pool, None
        if pool is None:
            return
        try:
            await asyncio.wait_for(pool.close(), timeout=timeout)
        except (TimeoutError, asyncio.TimeoutError):
            logger.warning(
                "Database %r did not close within %ss; terminating its pool", self.id, timeout
            )
            self._terminate(pool)
        except Exception:
            logger.exception("Error while closing the pool for database %r", self.id)
            self._terminate(pool)

    def _terminate(self, pool: Pool) -> None:
        try:
            pool.terminate()
        except Exception:  # pragma: no cover - best effort teardown
            logger.exception("Error while terminating the pool for database %r", self.id)

    # --------------------------------------------------------------- access

    @asynccontextmanager
    async def acquire(self, *, timeout: float | None = None) -> AsyncIterator[Any]:
        """Borrow a raw driver connection for the body of the ``async with``.

        The escape hatch for anything pgmesh does not wrap — ``COPY``, cursors,
        listen/notify. The connection is always released back to the pool.

            async with db.connection(1).acquire() as conn:
                await conn.copy_to_table("users", source=path)
        """
        await self.startup()
        assert self._pool is not None  # startup() guarantees this
        limit = self._resolve_timeout(timeout)
        try:
            acquisition = self._pool.acquire()
        except Exception as exc:
            raise self._wrap(exc, limit) from exc
        try:
            connection = await self._await_with_timeout(acquisition.__aenter__(), limit)
        except Exception as exc:
            raise self._wrap(exc, limit) from exc
        try:
            yield connection
        finally:
            # Release even when the body raised or the task was cancelled;
            # a timeout must never strand a connection outside the pool.
            await asyncio.shield(_suppress(acquisition.__aexit__(None, None, None)))

    @asynccontextmanager
    async def transaction(self, *, timeout: float | None = None) -> AsyncIterator[Any]:
        """Run the body inside a transaction on a single connection.

        Commits on a clean exit, rolls back on any exception.

            async with db.connection(1).transaction() as conn:
                await conn.execute("INSERT INTO users(name) VALUES ($1)", "ada")
        """
        async with self.acquire(timeout=timeout) as connection, connection.transaction():
            yield connection

    # -------------------------------------------------------------- queries

    async def execute(
        self,
        sql: str,
        *args: Any,
        timeout: float | None = None,
    ) -> list[Any]:
        """Run ``sql`` and return every row it produced.

        Parameters are passed positionally and bound server-side as ``$1``,
        ``$2``, ... — never interpolated into the statement::

            await db.connection(1).execute("SELECT * FROM users WHERE id = $1", 42)

        Statements that return no rows (``INSERT`` without ``RETURNING``,
        ``CREATE TABLE``) give back an empty list; use :meth:`command` when you
        want PostgreSQL's status tag instead.
        """
        rows: list[Any] = await self._run("fetch", sql, args, timeout)
        return rows

    #: ``fetch`` reads better for queries and matches asyncpg's own naming.
    fetch = execute

    async def fetchrow(self, sql: str, *args: Any, timeout: float | None = None) -> Any:
        """Run ``sql`` and return its first row, or ``None`` if there were none."""
        return await self._run("fetchrow", sql, args, timeout)

    async def fetchval(self, sql: str, *args: Any, timeout: float | None = None) -> Any:
        """Run ``sql`` and return the first column of its first row."""
        return await self._run("fetchval", sql, args, timeout)

    async def command(self, sql: str, *args: Any, timeout: float | None = None) -> str:
        """Run ``sql`` for its effect and return the status tag (``'UPDATE 3'``)."""
        status: str = await self._run("execute", sql, args, timeout)
        return status

    async def executemany(
        self,
        sql: str,
        args_seq: Sequence[Sequence[Any]],
        *,
        timeout: float | None = None,
    ) -> None:
        """Run ``sql`` once per parameter tuple, in a single implicit transaction."""
        await self._run("executemany", sql, (list(args_seq),), timeout)

    async def explain(
        self,
        sql: str,
        *args: Any,
        analyze: bool = False,
        timeout: float | None = None,
    ) -> list[str]:
        """Return PostgreSQL's query plan for ``sql``, one line per row.

            for line in await db.connection(1).explain("SELECT * FROM users WHERE id = $1", 7):
                print(line)

        Plain ``EXPLAIN`` only *plans* the statement — it is never executed, so
        this is safe to call against anything, including writes.

        ``analyze=True`` switches to ``EXPLAIN (ANALYZE, BUFFERS)``, which
        **does execute the statement** to collect real timings. On an
        ``INSERT``/``UPDATE``/``DELETE`` that means the write really happens.
        Wrap it in a transaction you roll back if that is not what you want.
        """
        prefix = "EXPLAIN (ANALYZE, BUFFERS, VERBOSE)" if analyze else "EXPLAIN"
        rows = await self._run("fetch", f"{prefix} {sql}", args, timeout, auto_explain=False)
        return [str(row[0]) for row in rows]

    async def ping(self, *, timeout: float | None = None) -> bool:
        """``SELECT 1`` — a cheap liveness check. Returns False instead of raising."""
        try:
            await self.fetchval("SELECT 1", timeout=timeout)
        except Exception:
            return False
        return True

    # ------------------------------------------------------------ internals

    async def _run(
        self,
        method: str,
        sql: str,
        args: tuple[Any, ...],
        timeout: float | None,
        *,
        auto_explain: bool = True,
    ) -> Any:
        """Acquire, run one driver call under a timeout, release, map errors."""
        if self._closed:
            raise ClusterClosedError(f"Database {self._config.id!r} is closed")
        limit = self._resolve_timeout(timeout)
        async with self.acquire(timeout=limit) as connection:
            if auto_explain and self._config.explain and method != "executemany":
                await self._log_plan(connection, sql, args, limit)
            try:
                return await self._await_with_timeout(
                    getattr(connection, method)(sql, *args), limit
                )
            except Exception as exc:
                raise self._wrap(exc, limit) from exc

    async def _log_plan(
        self,
        connection: Any,
        sql: str,
        args: tuple[Any, ...],
        timeout: float | None,
    ) -> None:
        """Fetch and log the plan for ``sql`` on the connection about to run it.

        Plain ``EXPLAIN`` — the statement is planned, never executed, so this
        cannot double-apply a write.

        Best effort by design: not every statement is explainable (``CREATE
        TABLE``, ``SET``, ``VACUUM``), and a diagnostic that breaks the query it
        was meant to diagnose is worse than no diagnostic. Failures are logged
        and swallowed.
        """
        try:
            rows = await self._await_with_timeout(
                connection.fetch(f"EXPLAIN {sql}", *args), timeout
            )
            # Formatting stays inside the guard too: an unexpected row shape
            # must not turn a diagnostic into the cause of a failed query.
            plan = "\n".join(f"    {row[0]}" for row in rows)
        except Exception as exc:
            logger.debug(
                "Could not EXPLAIN a statement on database %r: %s", self.id, _reason(exc)
            )
            return
        logger.info("Query plan on database %r for %s:\n%s", self.id, _one_line(sql), plan)

    def _resolve_timeout(self, timeout: float | None) -> float | None:
        """Per-call timeout wins; otherwise the cluster default."""
        return self._config.query_timeout if timeout is None else timeout

    @staticmethod
    async def _await_with_timeout(awaitable: Awaitable[Any], timeout: float | None) -> Any:
        if timeout is None:
            return await awaitable
        return await asyncio.wait_for(awaitable, timeout)

    def _wrap(self, exc: BaseException, timeout: float | None) -> Exception:
        """Translate a driver failure into the matching pgmesh exception."""
        if isinstance(exc, (QueryTimeoutError, QueryExecutionError, DatabaseConnectionError)):
            return exc
        if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
            return QueryTimeoutError(self.id, timeout if timeout is not None else 0.0, exc)
        if isinstance(exc, (OSError, ConnectionError)) or _is_connection_error(exc):
            return DatabaseConnectionError(self.id, f"connection failed: {_reason(exc)}", exc)
        return QueryExecutionError(self.id, f"query failed: {_reason(exc)}", exc)


def _is_connection_error(exc: BaseException) -> bool:
    """Recognise asyncpg's connection-level failures without importing the driver."""
    names = {cls.__name__ for cls in type(exc).__mro__}
    return bool(
        names
        & {
            "ConnectionDoesNotExistError",
            "ConnectionFailureError",
            "InterfaceError",
            "PostgresConnectionError",
            "TooManyConnectionsError",
            "CannotConnectNowError",
        }
    )


def _reason(exc: BaseException) -> str:
    text = str(exc).strip()
    return text or exc.__class__.__name__


def _one_line(sql: str, limit: int = 120) -> str:
    """Collapse a statement onto one line for a log record."""
    collapsed = " ".join(sql.split())
    return collapsed if len(collapsed) <= limit else collapsed[: limit - 1] + "…"


async def _suppress(awaitable: Awaitable[Any]) -> None:
    """Await a teardown step, logging rather than masking the original error."""
    try:
        await awaitable
    except Exception:  # pragma: no cover - teardown is best effort
        logger.exception("Error while releasing a connection")
