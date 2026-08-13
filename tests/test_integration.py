"""End-to-end tests against a real PostgreSQL server.

Skipped unless ``PGMESH_TEST_DSN`` is set:

    docker compose up -d
    PGMESH_TEST_DSN=postgresql://postgres:postgres@localhost:5432/postgres \
        uv run pytest -m integration

The unit tests cover behaviour against a fake driver; these confirm the same
behaviour survives contact with asyncpg and a real server.
"""

from __future__ import annotations

import os

import pytest

from pgmesh import PGCluster, QueryExecutionError, QueryTimeoutError

DSN = os.getenv("PGMESH_TEST_DSN")

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not DSN, reason="PGMESH_TEST_DSN is not set"),
]


@pytest.fixture
async def cluster():
    # Three ids pointing at one server: enough to exercise routing, pooling and
    # parallelism without provisioning three containers.
    async with PGCluster(
        {1: DSN, 2: DSN, "analytics": DSN},
        query_timeout=5,
        max_concurrency=5,
        pool_max_size=3,
    ) as db:
        yield db


async def test_queries_a_real_server(cluster: PGCluster) -> None:
    assert await cluster.connection(1).fetchval("SELECT 1") == 1


async def test_parameters_are_bound_server_side(cluster: PGCluster) -> None:
    # If this were string interpolation, the quote would break the statement.
    value = "it's fine"
    assert await cluster.connection(1).fetchval("SELECT $1::text", value) == value


async def test_each_database_has_its_own_backend_pool(cluster: PGCluster) -> None:
    pid_one = await cluster.connection(1).fetchval("SELECT pg_backend_pid()")
    pid_two = await cluster.connection(2).fetchval("SELECT pg_backend_pid()")
    assert pid_one != pid_two


async def test_connections_are_reused_not_reopened(cluster: PGCluster) -> None:
    pids = {await cluster.connection(1).fetchval("SELECT pg_backend_pid()") for _ in range(10)}
    # A serial loop on a pool should keep landing on the same backend.
    assert len(pids) == 1


async def test_parallel_across_databases(cluster: PGCluster) -> None:
    results = await cluster.parallel(
        [
            (1, "SELECT 1"),
            (2, "SELECT 2"),
            ("analytics", "SELECT 3"),
        ]
    )
    assert results.all_ok
    assert [r.value[0][0] for r in results.values()] == [1, 2, 3]


async def test_a_real_timeout_is_reported_and_releases_the_connection(
    cluster: PGCluster,
) -> None:
    with pytest.raises(QueryTimeoutError):
        await cluster.connection(1).execute("SELECT pg_sleep(10)", timeout=0.5)
    # The pool is still usable afterwards.
    assert await cluster.connection(1).fetchval("SELECT 1") == 1


async def test_a_bad_statement_becomes_query_execution_error(cluster: PGCluster) -> None:
    with pytest.raises(QueryExecutionError):
        await cluster.connection(1).execute("SELECT * FROM table_that_does_not_exist")


async def test_a_transaction_rolls_back(cluster: PGCluster) -> None:
    handle = cluster.connection(1)
    await handle.command("CREATE TEMP TABLE IF NOT EXISTS pgmesh_tx_test (n int)")

    with pytest.raises(RuntimeError):
        async with handle.transaction() as conn:
            await conn.execute("INSERT INTO pgmesh_tx_test VALUES (1)")
            raise RuntimeError("boom")

    # The temp table lives on its own connection, so re-check via acquire().
    async with handle.acquire() as conn:
        await conn.execute("CREATE TEMP TABLE IF NOT EXISTS pgmesh_tx_test (n int)")
        assert await conn.fetchval("SELECT count(*) FROM pgmesh_tx_test") == 0


async def test_one_unreachable_database_does_not_break_the_others() -> None:
    async with PGCluster(
        {1: DSN, "down": "postgresql://postgres:postgres@127.0.0.1:1/nope"},
        connect_timeout=2,
    ) as db:
        results = await db.parallel_map("SELECT 1")
        assert results[1].ok
        assert not results["down"].ok


async def test_health_against_a_real_server(cluster: PGCluster) -> None:
    assert await cluster.health() == {1: True, 2: True, "analytics": True}


async def test_explain_returns_a_real_plan(cluster: PGCluster) -> None:
    plan = await cluster.connection(1).explain("SELECT 1")
    assert plan
    assert any("Result" in line or "Scan" in line for line in plan)


async def test_explain_analyze_reports_actual_time(cluster: PGCluster) -> None:
    plan = await cluster.connection(1).explain("SELECT 1", analyze=True)
    assert any("actual time" in line for line in plan)


async def test_the_explain_flag_does_not_double_apply_a_write() -> None:
    """The claim the flag rests on, checked against a real server.

    Plain EXPLAIN plans an INSERT without running it, so a row must be
    inserted exactly once even with plan capture enabled.
    """
    async with PGCluster({1: DSN}, explain=True) as db:
        handle = db.connection(1)
        table = "pgmesh_explain_write_test"
        await handle.command(f"DROP TABLE IF EXISTS {table}")
        await handle.command(f"CREATE TABLE {table} (n int)")
        try:
            await handle.command(f"INSERT INTO {table} VALUES ($1)", 1)
            assert await handle.fetchval(f"SELECT count(*) FROM {table}") == 1
        finally:
            await handle.command(f"DROP TABLE IF EXISTS {table}")
