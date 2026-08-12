"""Pool creation.

pgmesh does not implement PostgreSQL connection pooling; it delegates to
``asyncpg.create_pool`` and only decides *when* a pool is built and torn down.
The indirection exists so the unit tests can supply a fake factory, and so a
different pool implementation can be dropped in without touching the cluster.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from .exceptions import DatabaseConnectionError

if TYPE_CHECKING:
    from .config import DatabaseConfig
    from .types import Pool

__all__ = ["asyncpg_pool_factory", "create_pool"]


async def asyncpg_pool_factory(
    dsn: str,
    *,
    min_size: int,
    max_size: int,
    timeout: float | None,
    command_timeout: float | None,
    max_inactive_connection_lifetime: float,
    **kwargs: Any,
) -> Pool:
    """Default factory: an ``asyncpg`` pool.

    asyncpg is imported lazily so that importing pgmesh (and running the unit
    tests against a fake factory) does not require the driver to be installed.
    """
    try:
        import asyncpg
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise DatabaseConnectionError(
            "<unknown>",
            "asyncpg is required to connect to PostgreSQL; install it with `pip install asyncpg`",
            exc,
        ) from exc

    pool = await asyncpg.create_pool(
        dsn,
        min_size=min_size,
        max_size=max_size,
        timeout=timeout,
        command_timeout=command_timeout,
        max_inactive_connection_lifetime=max_inactive_connection_lifetime,
        **kwargs,
    )
    if pool is None:  # pragma: no cover - asyncpg only returns None in setup mode
        raise DatabaseConnectionError("<unknown>", "the pool factory returned no pool")
    return cast("Pool", pool)


async def create_pool(config: DatabaseConfig, factory: Any = None) -> Pool:
    """Build the pool for one database, converting driver errors to pgmesh errors.

    The DSN is never included in the raised message — only the masked form.
    """
    factory = factory or asyncpg_pool_factory
    try:
        pool: Pool = await factory(
            config.dsn,
            min_size=config.min_size,
            max_size=config.max_size,
            timeout=config.connect_timeout,
            command_timeout=config.query_timeout,
            max_inactive_connection_lifetime=config.max_inactive_connection_lifetime,
            **config.connect_kwargs,
        )
        return pool
    except DatabaseConnectionError as exc:
        # Raised by the factory before it knew which database it was serving.
        raise DatabaseConnectionError(config.id, str(exc), exc.original or exc) from exc
    except (TimeoutError, OSError) as exc:
        raise DatabaseConnectionError(
            config.id,
            f"could not connect to {config.safe_dsn}: {_reason(exc)}",
            exc,
        ) from exc
    except Exception as exc:
        raise DatabaseConnectionError(
            config.id,
            f"failed to create a connection pool for {config.safe_dsn}: {_reason(exc)}",
            exc,
        ) from exc


def _reason(exc: BaseException) -> str:
    """A short, password-free description of a driver failure."""
    text = str(exc).strip()
    return text or exc.__class__.__name__
