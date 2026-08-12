"""Bounded-concurrency parallel execution with per-operation failure isolation.

Two rules shape this module:

* Never create unbounded tasks. A semaphore caps how many operations are
  in flight; the rest wait for a slot (MVP spec §8).
* One failing database must not cancel the others. Every operation is run to
  completion and its outcome captured as a :class:`~pgmesh.types.Success` or
  :class:`~pgmesh.types.Failure` (MVP spec §10).
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from .exceptions import PGMeshError, QueryExecutionError
from .types import Failure, Operation, ParallelResults, Success

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    from .database import DBHandle
    from .types import DatabaseId, OperationInput

__all__ = ["ParallelExecutor", "gather_bounded"]

logger = logging.getLogger("pgmesh")


async def gather_bounded(
    factories: Iterable[Callable[[], Awaitable[Any]]],
    max_concurrency: int,
) -> list[Any]:
    """Await every coroutine factory with at most ``max_concurrency`` in flight.

    Coroutines are built inside the semaphore rather than up front, so queued
    work holds no driver resources while it waits.
    """
    semaphore = asyncio.Semaphore(max_concurrency)

    async def guarded(make: Callable[[], Awaitable[Any]]) -> Any:
        async with semaphore:
            return await make()

    return await asyncio.gather(*(guarded(f) for f in factories))


class ParallelExecutor:
    """Runs operations across databases concurrently, under a shared limit."""

    __slots__ = ("_resolve", "_max_concurrency")

    def __init__(
        self,
        resolve: Callable[[DatabaseId], DBHandle],
        max_concurrency: int = 10,
    ) -> None:
        self._resolve = resolve
        self._max_concurrency = max_concurrency

    @property
    def max_concurrency(self) -> int:
        return self._max_concurrency

    async def run(
        self,
        operations: Iterable[OperationInput],
        *,
        max_concurrency: int | None = None,
        timeout: float | None = None,
        raise_on_error: bool = False,
    ) -> ParallelResults:
        """Execute ``operations`` and return ``{database: Success | Failure}``.

        With ``raise_on_error=True`` the first captured error is re-raised
        *after* every operation has finished — isolation still holds, the
        caller has just opted out of inspecting the results by hand.
        """
        ops = [Operation.coerce(op) for op in operations]
        results = ParallelResults()
        if not ops:
            return results

        limit = max_concurrency if max_concurrency is not None else self._max_concurrency
        if limit < 1:
            raise ValueError(f"max_concurrency must be >= 1, got {limit}")

        # Duplicate targets would silently overwrite each other in the result
        # mapping; that is a caller bug worth surfacing immediately.
        self._reject_duplicate_targets(ops)

        outcomes = await gather_bounded(
            (self._make_runner(op, timeout) for op in ops),
            min(limit, len(ops)),
        )
        for outcome in outcomes:
            results[outcome.database] = outcome

        if raise_on_error:
            results.raise_for_failures()
        return results

    async def map(
        self,
        databases: Iterable[DatabaseId],
        sql: str,
        *args: Any,
        max_concurrency: int | None = None,
        timeout: float | None = None,
        raise_on_error: bool = False,
    ) -> ParallelResults:
        """Run the same statement against several databases — a fan-out shorthand."""
        operations = [Operation(database=db, sql=sql, args=tuple(args)) for db in databases]
        return await self.run(
            operations,
            max_concurrency=max_concurrency,
            timeout=timeout,
            raise_on_error=raise_on_error,
        )

    # ------------------------------------------------------------ internals

    def _make_runner(
        self, operation: Operation, timeout: float | None
    ) -> Callable[[], Awaitable[Success[Any] | Failure]]:
        async def run_one() -> Success[Any] | Failure:
            try:
                handle = self._resolve(operation.database)
                rows = await handle.execute(
                    operation.sql,
                    *operation.args,
                    timeout=operation.timeout if operation.timeout is not None else timeout,
                )
            except asyncio.CancelledError:
                # Cancellation is the caller shutting us down, not a database
                # failure. Let it propagate rather than recording it.
                raise
            except PGMeshError as exc:
                logger.debug("Operation on database %r failed: %s", operation.database, exc)
                return Failure(database=operation.database, error=exc)
            except Exception as exc:
                # A non-pgmesh error escaped; still isolate it, but normalise
                # the type so callers only ever see the documented hierarchy.
                logger.debug(
                    "Unexpected error on database %r", operation.database, exc_info=True
                )
                return Failure(
                    database=operation.database,
                    error=QueryExecutionError(
                        operation.database, str(exc) or type(exc).__name__, exc
                    ),
                )
            return Success(database=operation.database, value=rows)

        return run_one

    @staticmethod
    def _reject_duplicate_targets(operations: list[Operation]) -> None:
        seen: set[DatabaseId] = set()
        for op in operations:
            if op.database in seen:
                raise ValueError(
                    f"Database {op.database!r} appears more than once in a single parallel() "
                    "call; results are keyed by database, so one would overwrite the other. "
                    "Split them into separate calls, or combine the statements."
                )
            seen.add(op.database)
