"""Failure isolation: one bad database must not take the others down (spec §10)."""

from __future__ import annotations

import asyncio

import pytest

from pgmesh import (
    DatabaseConnectionError,
    DatabaseNotFoundError,
    Failure,
    PGCluster,
    PGMeshError,
    QueryExecutionError,
    QueryTimeoutError,
    Success,
)


class TestIsolation:
    async def test_one_failure_does_not_affect_the_others(
        self, cluster: PGCluster, driver
    ) -> None:
        driver.fail(2, OSError("connection refused"))

        results = await cluster.parallel(
            [
                (1, "SELECT count(*) FROM users"),
                (2, "SELECT count(*) FROM orders"),
                ("analytics", "SELECT count(*) FROM events"),
            ]
        )

        assert isinstance(results[1], Success)
        assert isinstance(results[2], Failure)
        assert isinstance(results["analytics"], Success)
        assert isinstance(results[2].error, DatabaseConnectionError)

    async def test_several_failures_are_all_reported(self, cluster: PGCluster, driver) -> None:
        driver.fail(1, OSError("connection refused"))
        driver.fail(2, OSError("no route to host"))

        results = await cluster.parallel_map("SELECT 1")

        assert set(results.failures) == {1, 2}
        assert set(results.successes) == {"analytics"}

    async def test_every_database_failing_still_returns_a_full_result(
        self, cluster: PGCluster, driver
    ) -> None:
        driver.connect_error = OSError("network is down")
        results = await cluster.parallel_map("SELECT 1")

        assert len(results) == 3
        assert results.successes == {}
        assert all(isinstance(e, DatabaseConnectionError) for e in results.failures.values())

    async def test_the_mixed_outcome_from_the_spec(self, cluster: PGCluster, driver) -> None:
        # DB 1 ok, DB 2 ok, analytics times out.
        await cluster.startup()
        driver.pool_for("analytics").delay = 5

        results = await cluster.parallel(
            [
                (1, "SELECT 1"),
                (2, "SELECT 1"),
                ("analytics", "SELECT pg_sleep(5)"),
            ],
            timeout=0.05,
        )

        assert results[1].ok and results[2].ok
        assert isinstance(results["analytics"].error, QueryTimeoutError)

    async def test_a_query_error_is_captured_not_raised(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.startup()
        driver.pool_for(2).query_error = ValueError('relation "orders" does not exist')

        results = await cluster.parallel([(1, "SELECT 1"), (2, "SELECT * FROM orders")])

        assert results[1].ok
        assert isinstance(results[2].error, QueryExecutionError)
        assert "orders" in str(results[2].error)

    async def test_an_unknown_database_is_captured_as_a_failure(
        self, cluster: PGCluster
    ) -> None:
        results = await cluster.parallel([(1, "SELECT 1"), (999, "SELECT 1")])

        assert results[1].ok
        assert isinstance(results[999].error, DatabaseNotFoundError)

    async def test_every_captured_error_is_a_pgmesh_error(
        self, cluster: PGCluster, driver
    ) -> None:
        # Even a driver exception pgmesh has never seen is normalised, so
        # callers only handle the documented hierarchy.
        await cluster.startup()

        class WeirdDriverError(Exception):
            pass

        driver.pool_for(1).query_error = WeirdDriverError("something odd")
        results = await cluster.parallel([(1, "SELECT 1")])

        assert isinstance(results[1].error, PGMeshError)
        assert isinstance(results[1].error.__cause__, WeirdDriverError)

    async def test_a_slow_database_does_not_delay_the_others_past_their_timeout(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.startup()
        driver.pool_for("analytics").delay = 5

        started = asyncio.get_running_loop().time()
        await cluster.parallel_map("SELECT 1", timeout=0.1)
        elapsed = asyncio.get_running_loop().time() - started

        assert elapsed < 1


class TestIsolationDoesNotLeak:
    async def test_a_failed_pool_does_not_block_later_queries(
        self, cluster: PGCluster, driver
    ) -> None:
        driver.fail(1, OSError("connection refused"))
        results = await cluster.parallel_map("SELECT 1")
        assert not results[1].ok

        # The database comes back; the next query should just work.
        driver.failing.clear()
        assert await cluster.connection(1).execute("SELECT 1") == []

    async def test_timeouts_do_not_exhaust_the_pool(self, make_cluster, driver) -> None:
        cluster = make_cluster(query_timeout=0.05)
        await cluster.connection(1).startup()
        pool = driver.pool_for(1)
        pool.delay = 5

        for _ in range(10):
            with pytest.raises(QueryTimeoutError):
                await cluster.connection(1).execute("SELECT pg_sleep(5)")

        # Ten timeouts, ten connections back in the pool.
        assert pool.checked_out == 0
        assert pool.released == 10

    async def test_cancellation_propagates_instead_of_being_captured(
        self, cluster: PGCluster, driver
    ) -> None:
        # Shutting the caller down is not a database failure.
        await cluster.startup()
        for pool in driver.pools.values():
            pool.delay = 5

        task = asyncio.create_task(cluster.parallel_map("SELECT 1"))
        await asyncio.sleep(0.05)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task
