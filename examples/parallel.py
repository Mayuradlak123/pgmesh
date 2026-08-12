"""Fan a query out across every database, and survive the ones that are down.

    python examples/parallel.py
"""

from __future__ import annotations

import asyncio
import os

from pgmesh import PGCluster

DATABASES = {
    1: os.getenv("PGMESH_DSN_1", "postgresql://postgres:postgres@localhost:5432/app_one"),
    2: os.getenv("PGMESH_DSN_2", "postgresql://postgres:postgres@localhost:5432/app_two"),
    "analytics": os.getenv(
        "PGMESH_DSN_ANALYTICS", "postgresql://postgres:postgres@localhost:5432/analytics"
    ),
}


async def main() -> None:
    async with PGCluster(DATABASES, max_concurrency=10, query_timeout=5) as db:
        # Different statements, one per database, all at once.
        results = await db.parallel(
            [
                (1, "SELECT count(*) FROM users"),
                (2, "SELECT count(*) FROM orders WHERE status = $1", ["open"]),
                ("analytics", "SELECT count(*) FROM events"),
            ]
        )

        for database, result in results.items():
            if result.ok:
                print(f"{database}: {result.value}")
            else:
                # Nothing was cancelled — the healthy databases still answered.
                print(f"{database}: FAILED ({type(result.error).__name__}: {result.error})")

        print(f"\n{len(results.successes)} succeeded, {len(results.failures)} failed")

        # The same statement against every registered database.
        counts = await db.parallel_map("SELECT count(*) FROM users")
        totals = {database: rows[0][0] for database, rows in counts.successes.items()}
        print(f"users per database: {totals}")

        # 100 operations against a 10-wide budget: 10 run, the rest queue.
        many = [(database, "SELECT 1") for database in db.databases]
        await db.parallel(many, max_concurrency=10)

        # Liveness across the cluster.
        print(f"health: {await db.health()}")


if __name__ == "__main__":
    asyncio.run(main())
