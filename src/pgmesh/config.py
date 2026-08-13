"""Cluster configuration, identifier normalisation and DSN handling.

Nothing here reads the environment. Connection strings come from the calling
application, which owns its own secrets (MVP spec §14).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit, urlunsplit

from .exceptions import DatabaseConfigurationError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from .types import DatabaseId

__all__ = ["ClusterConfig", "DatabaseConfig", "mask_dsn", "normalize_id", "normalize_databases"]

_VALID_SCHEMES = frozenset({"postgres", "postgresql"})


def mask_dsn(dsn: str) -> str:
    """Return ``dsn`` with the password replaced by ``***``.

    Used everywhere a DSN might reach a log line or an exception message. A DSN
    that cannot be parsed is reduced to a constant rather than echoed back —
    guessing at the structure of an unparseable string risks leaking it.

        >>> mask_dsn("postgresql://user:hunter2@db.internal:5432/app")
        'postgresql://user:***@db.internal:5432/app'
    """
    try:
        parts = urlsplit(dsn)
    except ValueError:
        return "<unparseable dsn>"
    if not parts.hostname:
        # Key/value form ("host=... password=..."), or plain garbage.
        return "<dsn>"
    netloc = parts.hostname
    if parts.username:
        credentials = parts.username + (":***" if parts.password else "")
        netloc = f"{credentials}@{netloc}"
    if parts.port:
        netloc = f"{netloc}:{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def normalize_id(database: Any) -> DatabaseId:
    """Canonicalise a database identifier.

    Integers and labels both address a database, so ``"1"`` and ``1`` have to
    mean the same thing — otherwise ``connection("1")`` silently misses a
    database registered as ``1``. Digit-only labels normalise to ``int``.
    """
    if isinstance(database, bool):  # bool is an int subclass; almost certainly a mistake.
        raise DatabaseConfigurationError(
            f"Database identifier must be int or str, got {database!r}"
        )
    if isinstance(database, int):
        return database
    if isinstance(database, str):
        label = database.strip()
        if not label:
            raise DatabaseConfigurationError("Database identifier must not be empty")
        # lstrip("-") so "-1" normalises too, without accepting "--1".
        if label.lstrip("-").isdigit() and label.count("-") <= 1:
            return int(label)
        return label
    raise DatabaseConfigurationError(
        f"Database identifier must be int or str, got {type(database).__name__}"
    )


def _validate_dsn(database: DatabaseId, dsn: Any) -> str:
    if not isinstance(dsn, str) or not dsn.strip():
        raise DatabaseConfigurationError(
            f"Database {database!r}: connection string must be a non-empty string"
        )
    text: str = dsn.strip()
    scheme = urlsplit(text).scheme
    if scheme and scheme not in _VALID_SCHEMES:
        raise DatabaseConfigurationError(
            f"Database {database!r}: unsupported connection scheme {scheme!r}; "
            "expected postgresql:// or postgres://"
        )
    if not scheme and "=" not in text:
        raise DatabaseConfigurationError(
            f"Database {database!r}: {text[:12]!r}... is not a PostgreSQL connection string"
        )
    return text


@dataclass(frozen=True, slots=True)
class DatabaseConfig:
    """Resolved settings for one registered database."""

    id: DatabaseId
    dsn: str
    min_size: int
    max_size: int
    connect_timeout: float | None
    query_timeout: float | None
    max_inactive_connection_lifetime: float
    connect_kwargs: dict[str, Any]
    explain: bool = False

    @property
    def safe_dsn(self) -> str:
        """The DSN with its password masked — safe to log."""
        return mask_dsn(self.dsn)

    def __repr__(self) -> str:
        # Guards against a stray repr() in a traceback or log handler.
        return f"DatabaseConfig(id={self.id!r}, dsn={self.safe_dsn!r}, max_size={self.max_size})"


@dataclass(frozen=True, slots=True)
class ClusterConfig:
    """Cluster-wide defaults, applied to every database that does not override them."""

    max_concurrency: int = 10
    query_timeout: float | None = None
    connect_timeout: float | None = 10.0
    pool_min_size: int = 1
    pool_max_size: int = 10
    max_inactive_connection_lifetime: float = 300.0
    connect_kwargs: dict[str, Any] = None  # type: ignore[assignment]
    explain: bool = False

    def __post_init__(self) -> None:
        if self.connect_kwargs is None:
            object.__setattr__(self, "connect_kwargs", {})
        _positive("max_concurrency", self.max_concurrency)
        _optional_positive("query_timeout", self.query_timeout)
        _optional_positive("connect_timeout", self.connect_timeout)
        if self.pool_min_size < 0:
            raise DatabaseConfigurationError("pool_min_size must be >= 0")
        if self.pool_max_size < 1:
            raise DatabaseConfigurationError("pool_max_size must be >= 1")
        if self.pool_min_size > self.pool_max_size:
            raise DatabaseConfigurationError(
                f"pool_min_size ({self.pool_min_size}) cannot exceed "
                f"pool_max_size ({self.pool_max_size})"
            )

    def for_database(self, database: DatabaseId, dsn: str, **overrides: Any) -> DatabaseConfig:
        """Build the per-database config, applying any overrides."""
        base = replace(self, **overrides) if overrides else self
        return DatabaseConfig(
            id=database,
            dsn=dsn,
            min_size=base.pool_min_size,
            max_size=base.pool_max_size,
            connect_timeout=base.connect_timeout,
            query_timeout=base.query_timeout,
            max_inactive_connection_lifetime=base.max_inactive_connection_lifetime,
            connect_kwargs=dict(base.connect_kwargs),
            explain=base.explain,
        )


def _positive(name: str, value: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise DatabaseConfigurationError(f"{name} must be a positive integer, got {value!r}")


def _optional_positive(name: str, value: float | None) -> None:
    if value is None:
        return
    if not isinstance(value, (int, float)) or isinstance(value, bool) or value <= 0:
        raise DatabaseConfigurationError(f"{name} must be a positive number or None, got {value!r}")


def normalize_databases(databases: Mapping[Any, Any]) -> dict[DatabaseId, str]:
    """Validate and canonicalise the ``{identifier: dsn}`` registration mapping.

    Raises :class:`DatabaseConfigurationError` on an empty mapping, a bad
    identifier, a non-PostgreSQL DSN, or two identifiers that normalise to the
    same database (``1`` and ``"1"``).
    """
    if not isinstance(databases, dict) and not hasattr(databases, "items"):
        raise DatabaseConfigurationError(
            f"databases must be a mapping of {{id: dsn}}, got {type(databases).__name__}"
        )
    if not databases:
        raise DatabaseConfigurationError("At least one database must be registered")

    resolved: dict[DatabaseId, str] = {}
    seen_source: dict[DatabaseId, Any] = {}
    for raw_id, raw_dsn in databases.items():
        database = normalize_id(raw_id)
        if database in resolved:
            raise DatabaseConfigurationError(
                f"Duplicate database identifier {database!r}: "
                f"{seen_source[database]!r} and {raw_id!r} refer to the same database"
            )
        resolved[database] = _validate_dsn(database, raw_dsn)
        seen_source[database] = raw_id
    return resolved
