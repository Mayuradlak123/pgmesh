"""Shared types: identifiers, operations and parallel-execution results."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Generic, Protocol, TypeVar, Union, runtime_checkable

if TYPE_CHECKING:
    from collections.abc import Iterator

__all__ = [
    "DatabaseId",
    "Operation",
    "OperationInput",
    "OperationResult",
    "Success",
    "Failure",
    "ParallelResults",
    "Pool",
    "PoolFactory",
]

T = TypeVar("T")

#: A database is addressed either by integer index or by label.
DatabaseId = int | str


@dataclass(frozen=True, slots=True)
class Operation:
    """One statement to run against one database.

    Accepted by :meth:`pgmesh.PGCluster.parallel` alongside the shorter tuple
    form ``(database, sql)`` / ``(database, sql, args)``.
    """

    database: DatabaseId
    sql: str
    args: tuple[Any, ...] = ()
    timeout: float | None = None

    @classmethod
    def coerce(cls, value: OperationInput) -> Operation:
        """Normalise a tuple or ``Operation`` into an ``Operation``."""
        if isinstance(value, Operation):
            return value
        if not isinstance(value, tuple) or not 2 <= len(value) <= 3:
            raise TypeError(
                "Each operation must be an Operation or a tuple of "
                f"(database, sql[, args]); got {value!r}"
            )
        if len(value) == 2:
            database, sql = value
            args: Any = ()
        else:
            database, sql, args = value
        if not isinstance(sql, str):
            raise TypeError(
                f"SQL for database {database!r} must be a string, got {type(sql).__name__}"
            )
        return cls(database=database, sql=sql, args=tuple(args or ()))


#: What callers may pass to ``parallel()``: an Operation, or a
#: ``(database, sql)`` / ``(database, sql, args)`` tuple.
OperationInput = Union["Operation", tuple[Any, ...]]


@dataclass(frozen=True, slots=True)
class Success(Generic[T]):
    """A completed operation and its value."""

    database: DatabaseId
    value: T

    ok: bool = field(default=True, init=False, repr=False, compare=False)

    def unwrap(self) -> T:
        return self.value


@dataclass(frozen=True, slots=True)
class Failure:
    """A failed operation and the ``PGMeshError`` that ended it."""

    database: DatabaseId
    error: Exception

    ok: bool = field(default=False, init=False, repr=False, compare=False)

    def unwrap(self) -> Any:
        """Re-raise the captured error."""
        raise self.error


#: Either half of the result of one parallel operation.
OperationResult = Union[Success[Any], Failure]  # noqa: UP007  (subscripted generic alias)


class ParallelResults(dict):  # type: ignore[type-arg]
    """``{database: Success | Failure}`` with a few conveniences.

    It is a plain ``dict`` first, so ``results[1].value`` works exactly as the
    MVP spec describes. The extra helpers save callers from re-deriving the
    success/failure split by hand.
    """

    __slots__ = ()

    @property
    def successes(self) -> dict[DatabaseId, Any]:
        """``{database: value}`` for every operation that succeeded."""
        return {db: r.value for db, r in self.items() if r.ok}

    @property
    def failures(self) -> dict[DatabaseId, Exception]:
        """``{database: error}`` for every operation that failed."""
        return {db: r.error for db, r in self.items() if not r.ok}

    @property
    def all_ok(self) -> bool:
        return not any(not r.ok for r in self.values())

    def raise_for_failures(self) -> None:
        """Raise the first captured error, if any.

        Opt-in: failure isolation means nothing is raised unless asked for.
        """
        for result in self.values():
            if not result.ok:
                raise result.error

    def __iter_results__(self) -> Iterator[OperationResult]:  # pragma: no cover - clarity only
        return iter(self.values())


@runtime_checkable
class Pool(Protocol):
    """The slice of ``asyncpg.Pool`` that pgmesh depends on.

    Declaring it as a protocol keeps the unit tests driver-free and leaves the
    door open for alternative pool implementations.
    """

    def acquire(self) -> Any:
        """Return an async context manager yielding a connection."""
        ...

    async def close(self) -> None: ...

    def terminate(self) -> None: ...


class PoolFactory(Protocol):
    """Builds a :class:`Pool` for one registered database."""

    async def __call__(
        self,
        dsn: str,
        *,
        min_size: int,
        max_size: int,
        timeout: float | None,
        command_timeout: float | None,
        max_inactive_connection_lifetime: float,
        **kwargs: Any,
    ) -> Pool: ...
