"""Exception hierarchy for pgmesh.

Every failure surfaces as a ``PGMeshError`` subclass so callers never have to
catch raw driver exceptions. The original driver exception is always attached
as ``__cause__`` (``raise ... from exc``) and, where useful, as ``.original``.

None of these messages ever contain a full connection URL — see
:func:`pgmesh.config.mask_dsn`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .types import DatabaseId

__all__ = [
    "PGMeshError",
    "DatabaseNotFoundError",
    "DatabaseConfigurationError",
    "DatabaseConnectionError",
    "QueryExecutionError",
    "QueryTimeoutError",
    "ClusterClosedError",
]


class PGMeshError(Exception):
    """Base class for every error raised by pgmesh."""


class DatabaseNotFoundError(PGMeshError, KeyError):
    """No database is registered under the requested identifier.

    Also a ``KeyError`` so that dict-style lookups behave the way callers
    already expect.
    """

    def __init__(self, database: DatabaseId, known: list[DatabaseId] | None = None) -> None:
        self.database = database
        self.known = list(known or [])
        detail = f" Registered: {self.known}" if self.known else ""
        message = f"No database registered as {database!r}.{detail}"
        # KeyError reprs its argument, which would double-quote the message.
        Exception.__init__(self, message)

    def __str__(self) -> str:  # pragma: no cover - trivial
        return str(self.args[0])


class DatabaseConfigurationError(PGMeshError, ValueError):
    """The cluster was configured with invalid identifiers, DSNs or options."""


class DatabaseConnectionError(PGMeshError):
    """A pool could not be created, or a connection could not be acquired."""

    def __init__(self, database: DatabaseId, message: str, original: BaseException | None = None):
        self.database = database
        self.original = original
        super().__init__(f"Database {database!r}: {message}")


class QueryExecutionError(PGMeshError):
    """The server rejected the statement, or the driver failed while running it."""

    def __init__(self, database: DatabaseId, message: str, original: BaseException | None = None):
        self.database = database
        self.original = original
        super().__init__(f"Database {database!r}: {message}")


class QueryTimeoutError(PGMeshError, TimeoutError):
    """The statement exceeded its timeout budget.

    A timeout never leaks a connection: the driver is asked to cancel the
    running statement and the connection is returned to its pool either way.
    """

    def __init__(self, database: DatabaseId, timeout: float, original: BaseException | None = None):
        self.database = database
        self.timeout = timeout
        self.original = original
        super().__init__(f"Database {database!r}: query timed out after {timeout:g}s")


class ClusterClosedError(PGMeshError, RuntimeError):
    """The cluster has been closed and can no longer serve queries."""

    def __init__(self, message: str = "This PGCluster is closed") -> None:
        super().__init__(message)
