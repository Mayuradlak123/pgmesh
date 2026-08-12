"""A FastAPI service backed by several PostgreSQL databases.

pgmesh itself knows nothing about HTTP. This demo shows the integration that
matters: one ``PGCluster`` built at startup, shared by every request through a
dependency, and closed on shutdown — never a cluster per request, which would
mean a pool per request.

    uv run uvicorn examples.fastapi_demo.main:app --reload

Configure the databases with PGMESH_DSN_1 / PGMESH_DSN_2 / PGMESH_DSN_ANALYTICS
(see .env.example).
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from pgmesh import (
    DatabaseConnectionError,
    DatabaseNotFoundError,
    PGCluster,
    QueryExecutionError,
    QueryTimeoutError,
)


def load_databases() -> dict[Any, str]:
    """Read connection strings from the environment.

    The application owns its secrets; pgmesh never reads them itself.
    """
    databases: dict[Any, str] = {}
    for key, value in os.environ.items():
        if key.startswith("PGMESH_DSN_") and value:
            label = key.removeprefix("PGMESH_DSN_").lower()
            databases[int(label) if label.isdigit() else label] = value
    if not databases:
        databases = {
            1: "postgresql://postgres:postgres@localhost:5432/app_one",
            2: "postgresql://postgres:postgres@localhost:5432/app_two",
            "analytics": "postgresql://postgres:postgres@localhost:5432/analytics",
        }
    return databases


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Own the cluster for the lifetime of the process."""
    cluster = PGCluster(
        load_databases(),
        max_concurrency=int(os.getenv("PGMESH_MAX_CONCURRENCY", "20")),
        query_timeout=float(os.getenv("PGMESH_QUERY_TIMEOUT", "5")),
        pool_max_size=int(os.getenv("PGMESH_POOL_MAX_SIZE", "10")),
    )
    app.state.cluster = cluster
    try:
        # Pools are lazy by default; opening them here surfaces a bad DSN at
        # boot instead of inside the first request. Drop the startup() call to
        # let a partially-available cluster still serve its healthy databases.
        await cluster.startup()
        yield
    finally:
        await cluster.close()


app = FastAPI(
    title="pgmesh demo",
    description="Querying several PostgreSQL databases through one orchestration layer.",
    version="0.1.0",
    lifespan=lifespan,
)


def get_cluster(request: Request) -> PGCluster:
    """The process-wide cluster. One instance, shared by every request."""
    return request.app.state.cluster


Cluster = Annotated[PGCluster, Depends(get_cluster)]


class QueryRequest(BaseModel):
    sql: str = Field(..., description="Statement to run; use $1, $2 for parameters")
    params: list[Any] = Field(default_factory=list)
    timeout: float | None = Field(default=None, gt=0)


class FanOutRequest(BaseModel):
    sql: str
    params: list[Any] = Field(default_factory=list)
    databases: list[int | str] | None = None
    max_concurrency: int | None = Field(default=None, ge=1)


@app.get("/databases")
async def list_databases(cluster: Cluster) -> dict[str, Any]:
    """Registered databases, with their (password-masked) connection details."""
    return {
        "databases": [
            {
                "id": config.id,
                "dsn": config.safe_dsn,
                "pool": {"min": config.min_size, "max": config.max_size},
            }
            for config in cluster.describe()
        ]
    }


@app.get("/health")
async def health(cluster: Cluster) -> dict[str, Any]:
    """Per-database liveness. 503 only when nothing is reachable."""
    status = await cluster.health(timeout=2)
    return {"healthy": any(status.values()), "databases": status}


@app.post("/databases/{database}/query")
async def query_one(database: str, body: QueryRequest, cluster: Cluster) -> dict[str, Any]:
    """Run a statement against one database."""
    handle = cluster.connection(int(database) if database.isdigit() else database)
    rows = await handle.execute(body.sql, *body.params, timeout=body.timeout)
    return {"database": handle.id, "row_count": len(rows), "rows": [dict(r) for r in rows]}


@app.post("/query/fan-out")
async def query_many(body: FanOutRequest, cluster: Cluster) -> dict[str, Any]:
    """Run one statement across every database, reporting each outcome separately.

    Always 200: a database being down is data here, not an error for the whole
    request. That is the failure-isolation guarantee, surfaced over HTTP.
    """
    results = await cluster.parallel_map(
        body.sql,
        *body.params,
        databases=body.databases,
        max_concurrency=body.max_concurrency,
    )
    return {
        "succeeded": {
            str(db): [dict(r) for r in rows] for db, rows in results.successes.items()
        },
        "failed": {
            str(db): {"error": type(err).__name__, "detail": str(err)}
            for db, err in results.failures.items()
        },
    }


# --- Error handling -----------------------------------------------------------
# Map the pgmesh hierarchy onto HTTP once, here, instead of try/except in every
# route. None of these messages can contain a password (spec §14).

_STATUS: dict[type[Exception], int] = {
    DatabaseNotFoundError: 404,  # asked for a database that is not registered
    QueryExecutionError: 400,    # the statement itself was rejected
    DatabaseConnectionError: 503,
    QueryTimeoutError: 504,
}


async def pgmesh_error_handler(request: Request, exc: Exception) -> JSONResponse:
    status_code = next(
        (code for cls, code in _STATUS.items() if isinstance(exc, cls)),
        500,
    )
    return JSONResponse(
        status_code=status_code,
        content={"error": type(exc).__name__, "detail": str(exc)},
    )


for error_type in _STATUS:
    app.add_exception_handler(error_type, pgmesh_error_handler)
