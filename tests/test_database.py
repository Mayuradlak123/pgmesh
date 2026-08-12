"""Pools, query execution and the connection lifecycle for a single database."""

from __future__ import annotations

import asyncio

import pytest

from pgmesh import DatabaseConnectionError, PGCluster, QueryExecutionError, QueryTimeoutError


class TestPoolLifecycle:
    async def test_the_pool_is_created_lazily(self, cluster: PGCluster, driver) -> None:
        assert not cluster.connection(1).is_connected
        assert driver.calls == []

        await cluster.connection(1).execute("SELECT 1")
        assert cluster.connection(1).is_connected
        assert len(driver.calls) == 1

    async def test_each_database_gets_its_own_pool(self, cluster: PGCluster, driver) -> None:
        await cluster.startup()
        assert len(driver.pools) == 3
        assert driver.pool_for(1) is not driver.pool_for(2)

    async def test_a_pool_is_reused_across_queries(self, cluster: PGCluster, driver) -> None:
        for _ in range(5):
            await cluster.connection(1).execute("SELECT 1")
        # One pool built, five queries run through it: no connection per query.
        assert len(driver.calls) == 1
        assert len(driver.pool_for(1).queries) == 5

    async def test_concurrent_first_queries_build_one_pool(
        self, cluster: PGCluster, driver
    ) -> None:
        await asyncio.gather(*(cluster.connection(1).execute("SELECT 1") for _ in range(20)))
        assert len(driver.calls) == 1

    async def test_startup_opens_every_pool(self, cluster: PGCluster, driver) -> None:
        await cluster.startup()
        assert all(cluster.connection(db).is_connected for db in cluster.databases)

    async def test_startup_is_idempotent(self, cluster: PGCluster, driver) -> None:
        await cluster.startup()
        await cluster.startup()
        assert len(driver.calls) == 3

    async def test_a_failed_startup_closes_what_it_opened(
        self, cluster: PGCluster, driver
    ) -> None:
        driver.fail(2, OSError("connection refused"))
        with pytest.raises(DatabaseConnectionError):
            await cluster.startup()
        # Nothing is left half-open.
        assert all(pool.closed for pool in driver.pools.values())
        assert cluster.closed

    async def test_close_closes_every_pool(self, cluster: PGCluster, driver) -> None:
        await cluster.startup()
        await cluster.close()
        assert all(pool.closed for pool in driver.pools.values())
        assert cluster.closed

    async def test_close_is_idempotent(self, cluster: PGCluster) -> None:
        await cluster.close()
        await cluster.close()

    async def test_close_without_any_pool_is_fine(self, cluster: PGCluster, driver) -> None:
        await cluster.close()
        assert driver.pools == {}

    async def test_close_terminates_a_pool_that_will_not_shut_down(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).startup()
        driver.pool_for(1).close_delay = 5
        await cluster.close(timeout=0.05)
        # Shutdown must not hang on a stuck connection.
        assert driver.pool_for(1).terminated

    async def test_async_context_manager_closes_on_exit(self, make_cluster, driver) -> None:
        async with make_cluster() as db:
            await db.connection(1).execute("SELECT 1")
        assert driver.pool_for(1).closed

    async def test_async_context_manager_closes_on_error(self, make_cluster, driver) -> None:
        with pytest.raises(RuntimeError):
            async with make_cluster() as db:
                await db.connection(1).execute("SELECT 1")
                raise RuntimeError("boom")
        assert driver.pool_for(1).closed


class TestConnectionCheckout:
    async def test_a_connection_is_released_after_a_query(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).execute("SELECT 1")
        pool = driver.pool_for(1)
        assert pool.checked_out == 0
        assert pool.released == 1

    async def test_a_connection_is_released_after_a_failure(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).startup()
        driver.pool_for(1).query_error = RuntimeError("syntax error")
        with pytest.raises(QueryExecutionError):
            await cluster.connection(1).execute("SELECT bad")
        assert driver.pool_for(1).checked_out == 0

    async def test_a_connection_is_released_after_a_timeout(self, make_cluster, driver) -> None:
        cluster = make_cluster(query_timeout=0.05)
        await cluster.connection(1).startup()
        driver.pool_for(1).delay = 5
        with pytest.raises(QueryTimeoutError):
            await cluster.connection(1).execute("SELECT pg_sleep(5)")
        # The whole point of spec §9: a timeout must not strand a connection.
        assert driver.pool_for(1).checked_out == 0
        assert driver.pool_for(1).released == 1

    async def test_acquire_hands_out_a_raw_connection(self, cluster: PGCluster, driver) -> None:
        async with cluster.connection(1).acquire() as conn:
            await conn.fetch("SELECT 1")
        assert driver.pool_for(1).checked_out == 0

    async def test_acquire_releases_when_the_body_raises(
        self, cluster: PGCluster, driver
    ) -> None:
        with pytest.raises(RuntimeError):
            async with cluster.connection(1).acquire():
                raise RuntimeError("boom")
        assert driver.pool_for(1).checked_out == 0


class TestQueries:
    async def test_execute_returns_rows(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).startup()
        driver.pool_for(1).result = [{"id": 1}, {"id": 2}]
        assert await cluster.connection(1).execute("SELECT * FROM users") == [
            {"id": 1},
            {"id": 2},
        ]

    async def test_execute_binds_parameters_server_side(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).execute("SELECT * FROM users WHERE id = $1", 42)
        method, sql, args = driver.pool_for(1).queries[0]
        assert method == "fetch"
        assert args == (42,)
        # The value is never spliced into the statement text.
        assert "42" not in sql

    async def test_fetch_is_an_alias_for_execute(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).fetch("SELECT 1")
        assert driver.pool_for(1).queries[0][0] == "fetch"

    async def test_fetchrow_and_fetchval_use_the_right_driver_calls(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).fetchrow("SELECT 1")
        await cluster.connection(1).fetchval("SELECT 1")
        assert [q[0] for q in driver.pool_for(1).queries] == ["fetchrow", "fetchval"]

    async def test_command_returns_the_status_tag(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).startup()
        driver.pool_for(1).result = "UPDATE 3"
        assert await cluster.connection(1).command("UPDATE users SET x = 1") == "UPDATE 3"

    async def test_executemany_passes_the_parameter_sequence(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).executemany("INSERT INTO t VALUES ($1)", [(1,), (2,)])
        method, _, args = driver.pool_for(1).queries[0]
        assert method == "executemany"
        assert args == ([(1,), (2,)],)

    async def test_the_cluster_shorthand_targets_the_right_database(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.execute("analytics", "SELECT 1")
        assert driver.pool_for("analytics").queries

    async def test_transaction_commits_on_success(self, cluster: PGCluster, driver) -> None:
        async with cluster.connection(1).transaction() as conn:
            await conn.execute("INSERT INTO t VALUES (1)")
        assert driver.pool_for(1).transactions == ["begin", "commit"]

    async def test_transaction_rolls_back_on_error(self, cluster: PGCluster, driver) -> None:
        with pytest.raises(RuntimeError):
            async with cluster.connection(1).transaction():
                raise RuntimeError("boom")
        assert driver.pool_for(1).transactions == ["begin", "rollback"]
        assert driver.pool_for(1).checked_out == 0


class TestErrorMapping:
    async def test_a_query_failure_becomes_query_execution_error(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).startup()
        original = ValueError("syntax error at or near 'SELCT'")
        driver.pool_for(1).query_error = original
        with pytest.raises(QueryExecutionError) as info:
            await cluster.connection(1).execute("SELCT 1")
        assert info.value.database == 1
        # The driver error is preserved, per spec §11.
        assert info.value.__cause__ is original
        assert info.value.original is original

    async def test_a_connect_failure_becomes_database_connection_error(
        self, cluster: PGCluster, driver
    ) -> None:
        driver.fail(1, OSError("connection refused"))
        with pytest.raises(DatabaseConnectionError) as info:
            await cluster.connection(1).execute("SELECT 1")
        assert info.value.database == 1
        assert isinstance(info.value.original, OSError)

    async def test_a_lost_connection_becomes_database_connection_error(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.connection(1).startup()
        driver.pool_for(1).query_error = ConnectionResetError("server closed the connection")
        with pytest.raises(DatabaseConnectionError):
            await cluster.connection(1).execute("SELECT 1")

    async def test_an_asyncpg_interface_error_becomes_a_connection_error(
        self, cluster: PGCluster, driver
    ) -> None:
        # Recognised by class name, so the driver need not be imported.
        class InterfaceError(Exception):
            pass

        await cluster.connection(1).startup()
        driver.pool_for(1).query_error = InterfaceError("pool is closing")
        with pytest.raises(DatabaseConnectionError):
            await cluster.connection(1).execute("SELECT 1")

    async def test_an_acquire_timeout_becomes_a_query_timeout(
        self, make_cluster, driver
    ) -> None:
        cluster = make_cluster(query_timeout=0.05)
        await cluster.connection(1).startup()
        driver.pool_for(1).acquire_delay = 5
        with pytest.raises(QueryTimeoutError):
            await cluster.connection(1).execute("SELECT 1")


class TestTimeouts:
    async def test_the_default_timeout_applies(self, make_cluster, driver) -> None:
        cluster = make_cluster(query_timeout=0.05)
        await cluster.connection(1).startup()
        driver.pool_for(1).delay = 5
        with pytest.raises(QueryTimeoutError) as info:
            await cluster.connection(1).execute("SELECT pg_sleep(5)")
        assert info.value.timeout == 0.05
        assert info.value.database == 1

    async def test_a_per_query_timeout_overrides_the_default(
        self, make_cluster, driver
    ) -> None:
        cluster = make_cluster(query_timeout=10)
        await cluster.connection(1).startup()
        driver.pool_for(1).delay = 5
        with pytest.raises(QueryTimeoutError) as info:
            await cluster.connection(1).execute("SELECT pg_sleep(5)", timeout=0.05)
        assert info.value.timeout == 0.05

    async def test_no_timeout_means_no_client_side_limit(self, make_cluster, driver) -> None:
        cluster = make_cluster(query_timeout=None)
        await cluster.connection(1).startup()
        driver.pool_for(1).delay = 0.05
        assert await cluster.connection(1).execute("SELECT 1") == []

    async def test_timeout_error_is_also_a_builtin_timeout_error(
        self, make_cluster, driver
    ) -> None:
        cluster = make_cluster(query_timeout=0.05)
        await cluster.connection(1).startup()
        driver.pool_for(1).delay = 5
        with pytest.raises(TimeoutError):
            await cluster.connection(1).execute("SELECT 1")


class TestHealth:
    async def test_ping_is_true_when_the_database_answers(self, cluster: PGCluster) -> None:
        assert await cluster.connection(1).ping() is True

    async def test_ping_is_false_instead_of_raising(self, cluster: PGCluster, driver) -> None:
        driver.fail(1, OSError("connection refused"))
        assert await cluster.connection(1).ping() is False

    async def test_health_reports_every_database(self, cluster: PGCluster, driver) -> None:
        driver.fail(2, OSError("connection refused"))
        assert await cluster.health() == {1: True, 2: False, "analytics": True}
