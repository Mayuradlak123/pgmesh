"""Parallel execution: fan-out, result shape and the concurrency limit."""

from __future__ import annotations

import asyncio

import pytest

from pgmesh import Failure, Operation, PGCluster, Success


class TestParallelBasics:
    async def test_returns_a_result_per_database(self, cluster: PGCluster, driver) -> None:
        await cluster.startup()
        for db in (1, 2, "analytics"):
            driver.pool_for(db).result = [{"count": db}]

        results = await cluster.parallel(
            [
                (1, "SELECT count(*) FROM users"),
                (2, "SELECT count(*) FROM orders"),
                ("analytics", "SELECT count(*) FROM events"),
            ]
        )

        assert set(results) == {1, 2, "analytics"}
        assert results[1].value == [{"count": 1}]
        assert results["analytics"].value == [{"count": "analytics"}]
        assert all(isinstance(r, Success) for r in results.values())

    async def test_an_empty_operation_list_touches_no_database(
        self, cluster: PGCluster, driver
    ) -> None:
        results = await cluster.parallel([])
        assert results == {}
        assert driver.calls == []

    async def test_routes_each_statement_to_its_own_database(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.parallel([(1, "SELECT a"), (2, "SELECT b")])
        assert driver.pool_for(1).queries[0][1] == "SELECT a"
        assert driver.pool_for(2).queries[0][1] == "SELECT b"

    async def test_accepts_parameters_in_the_three_tuple_form(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.parallel([(1, "SELECT * FROM users WHERE id = $1", [7])])
        assert driver.pool_for(1).queries[0][2] == (7,)

    async def test_accepts_operation_objects(self, cluster: PGCluster, driver) -> None:
        await cluster.parallel([Operation(database=1, sql="SELECT $1", args=(9,))])
        assert driver.pool_for(1).queries[0][2] == (9,)

    async def test_rejects_a_malformed_operation(self, cluster: PGCluster) -> None:
        with pytest.raises(TypeError):
            await cluster.parallel(["SELECT 1"])  # type: ignore[list-item]

    async def test_rejects_the_same_database_twice(self, cluster: PGCluster) -> None:
        # Results are keyed by database, so one would silently overwrite the other.
        with pytest.raises(ValueError, match="more than once"):
            await cluster.parallel([(1, "SELECT a"), (1, "SELECT b")])

    async def test_runs_operations_concurrently_not_sequentially(
        self, cluster: PGCluster, driver
    ) -> None:
        await cluster.startup()
        for db in (1, 2, "analytics"):
            driver.pool_for(db).delay = 0.1

        started = asyncio.get_running_loop().time()
        await cluster.parallel([(1, "SELECT 1"), (2, "SELECT 1"), ("analytics", "SELECT 1")])
        elapsed = asyncio.get_running_loop().time() - started

        # Sequential would be ~0.3s; concurrent is ~0.1s.
        assert elapsed < 0.25


class TestParallelMap:
    async def test_runs_one_statement_against_every_database(
        self, cluster: PGCluster, driver
    ) -> None:
        results = await cluster.parallel_map("SELECT count(*) FROM users")
        assert set(results) == {1, 2, "analytics"}
        assert all(pool.queries for pool in driver.pools.values())

    async def test_can_target_a_subset(self, cluster: PGCluster, driver) -> None:
        results = await cluster.parallel_map("SELECT 1", databases=[1, "analytics"])
        assert set(results) == {1, "analytics"}
        assert 2 not in results


class TestConcurrencyLimit:
    @staticmethod
    def _many(count: int) -> dict[int, str]:
        return {i: f"postgresql://user:secret@db{i}/app" for i in range(count)}

    async def test_never_exceeds_the_configured_limit(self, driver) -> None:
        cluster = PGCluster(self._many(50), pool_factory=driver, max_concurrency=5)
        await cluster.startup()
        for pool in driver.pools.values():
            pool.delay = 0.02

        await cluster.parallel_map("SELECT 1")

        assert driver.peak_concurrency <= 5
        # And it did use the budget it was given.
        assert driver.peak_concurrency > 1

    async def test_still_completes_every_operation(self, driver) -> None:
        cluster = PGCluster(self._many(30), pool_factory=driver, max_concurrency=4)
        results = await cluster.parallel_map("SELECT 1")
        assert len(results) == 30
        assert results.all_ok

    async def test_a_per_call_limit_overrides_the_default(self, driver) -> None:
        cluster = PGCluster(self._many(20), pool_factory=driver, max_concurrency=20)
        await cluster.startup()
        for pool in driver.pools.values():
            pool.delay = 0.02

        await cluster.parallel_map("SELECT 1", max_concurrency=2)
        assert driver.peak_concurrency <= 2

    async def test_rejects_a_limit_below_one(self, cluster: PGCluster) -> None:
        with pytest.raises(ValueError):
            await cluster.parallel([(1, "SELECT 1")], max_concurrency=0)


class TestResultHelpers:
    async def test_splits_successes_from_failures(self, cluster: PGCluster, driver) -> None:
        driver.fail(2, OSError("connection refused"))
        results = await cluster.parallel_map("SELECT 1")

        assert set(results.successes) == {1, "analytics"}
        assert set(results.failures) == {2}
        assert not results.all_ok

    async def test_all_ok_when_everything_worked(self, cluster: PGCluster) -> None:
        results = await cluster.parallel_map("SELECT 1")
        assert results.all_ok
        assert results.failures == {}

    async def test_unwrap_returns_the_value_or_raises_the_error(
        self, cluster: PGCluster, driver
    ) -> None:
        driver.fail(2, OSError("connection refused"))
        results = await cluster.parallel_map("SELECT 1")

        assert results[1].unwrap() == []
        with pytest.raises(Exception):
            results[2].unwrap()

    async def test_raise_for_failures_is_opt_in(self, cluster: PGCluster, driver) -> None:
        driver.fail(2, OSError("connection refused"))
        results = await cluster.parallel_map("SELECT 1")

        # Nothing raised so far; the caller decides.
        with pytest.raises(Exception):
            results.raise_for_failures()

    async def test_raise_on_error_still_runs_everything_first(
        self, cluster: PGCluster, driver
    ) -> None:
        driver.fail(2, OSError("connection refused"))
        with pytest.raises(Exception):
            await cluster.parallel_map("SELECT 1", raise_on_error=True)
        # The healthy databases were not cancelled on the way.
        assert driver.pool_for(1).queries
        assert driver.pool_for("analytics").queries

    def test_success_and_failure_report_their_status(self) -> None:
        assert Success(database=1, value=[]).ok is True
        assert Failure(database=1, error=RuntimeError()).ok is False
