"""pgmesh — an async orchestration layer for many PostgreSQL databases.

    from pgmesh import PGCluster

    async with PGCluster({1: dsn_a, "analytics": dsn_b}, query_timeout=5) as db:
        rows = await db.connection(1).execute("SELECT * FROM users")
        results = await db.parallel([
            (1, "SELECT count(*) FROM users"),
            ("analytics", "SELECT count(*) FROM events"),
        ])

One pool per database, bounded parallel execution, per-query timeouts and
per-database failure isolation. It is not a proxy, a driver, or a sharding
engine — routing is explicit and queries go straight to ``asyncpg``.
"""

from .cluster import PGCluster
from .config import ClusterConfig, DatabaseConfig, mask_dsn
from .database import DBHandle
from .exceptions import (
    ClusterClosedError,
    DatabaseConfigurationError,
    DatabaseConnectionError,
    DatabaseNotFoundError,
    PGMeshError,
    QueryExecutionError,
    QueryTimeoutError,
)
from .executor import ParallelExecutor
from .types import (
    DatabaseId,
    Failure,
    Operation,
    OperationResult,
    ParallelResults,
    Pool,
    PoolFactory,
    Success,
)

__version__ = "0.1.0"

__all__ = [
    # Core
    "PGCluster",
    "DBHandle",
    "ParallelExecutor",
    # Configuration
    "ClusterConfig",
    "DatabaseConfig",
    "mask_dsn",
    # Results and types
    "Operation",
    "OperationResult",
    "ParallelResults",
    "Success",
    "Failure",
    "DatabaseId",
    "Pool",
    "PoolFactory",
    # Errors
    "PGMeshError",
    "DatabaseNotFoundError",
    "DatabaseConfigurationError",
    "DatabaseConnectionError",
    "QueryExecutionError",
    "QueryTimeoutError",
    "ClusterClosedError",
    "__version__",
]
