"""Register a few databases and query one of them.

    python examples/basic.py

Set PGMESH_DSN_1 / PGMESH_DSN_2 / PGMESH_DSN_ANALYTICS to point at real
databases, or leave them unset to use the local defaults.
"""

from __future__ import annotations

import asyncio
import os

from pgmesh import DatabaseNotFoundError, PGCluster, QueryTimeoutError

DATABASES = {
    1: os.getenv("PGMESH_DSN_1", "postgresql://postgres:postgres@localhost:5432/app_one"),
    2: os.getenv("PGMESH_DSN_2", "postgresql://postgres:postgres@localhost:5432/app_two"),
    "analytics": os.getenv(
        "PGMESH_DSN_ANALYTICS", "postgresql://postgres:postgres@localhost:5432/analytics"
    ),
}


async def main() -> None:
    async with PGCluster(DATABASES, query_timeout=5) as db:
        # Addressed by index...
        rows = await db.connection(1).execute("SELECT * FROM users LIMIT 10")
        print(f"database 1: {len(rows)} rows")

        # ...or by label.
        count = await db.connection("analytics").fetchval("SELECT count(*) FROM events")
        print(f"analytics: {count} events")

        # Parameters are bound server-side; never format them into the SQL.
        active = await db.connection(1).execute(
            "SELECT id, email FROM users WHERE status = $1 LIMIT 5", "active"
        )
        for row in active:
            print(dict(row))

        # A transaction, on a single connection, committed on a clean exit.
        async with db.connection(1).transaction() as conn:
            await conn.execute("INSERT INTO audit_log(event) VALUES ($1)", "example-run")

        # Failures arrive as pgmesh exceptions, not raw driver errors.
        try:
            await db.connection("reporting").execute("SELECT 1")
        except DatabaseNotFoundError as exc:
            print(f"expected: {exc}")

        try:
            await db.connection(1).execute("SELECT pg_sleep(30)", timeout=0.5)
        except QueryTimeoutError as exc:
            print(f"expected: {exc}")


if __name__ == "__main__":
    asyncio.run(main())
