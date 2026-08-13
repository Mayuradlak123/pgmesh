"""Query-plan capture: the explicit ``explain()`` call and the opt-in flag."""

from __future__ import annotations

import logging

import pytest

from pgmesh import PGCluster


def _statements(pool) -> list[str]:
    return [sql for _, sql, _ in pool.queries]


class TestDefaultIsOff:
    async def test_no_explain_unless_asked(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).execute("SELECT * FROM users")
        # One statement reached the driver, and it was the caller's.
        assert _statements(driver.pool_for(1)) == ["SELECT * FROM users"]

    async def test_the_flag_defaults_to_false(self, cluster: PGCluster) -> None:
        assert cluster.config.explain is False
        assert all(c.explain is False for c in cluster.describe())

    async def test_parallel_is_unaffected_by_default(self, cluster: PGCluster, driver) -> None:
        await cluster.parallel_map("SELECT 1")
        assert all(len(pool.queries) == 1 for pool in driver.pools.values())


class TestExplicitExplain:
    async def test_returns_the_plan_lines(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).startup()
        driver.pool_for(1).result = [
            ("Seq Scan on users  (cost=0.00..1.05 rows=5 width=36)",),
            ("  Filter: (id = 7)",),
        ]

        plan = await cluster.connection(1).explain("SELECT * FROM users WHERE id = $1", 7)

        assert plan == [
            "Seq Scan on users  (cost=0.00..1.05 rows=5 width=36)",
            "  Filter: (id = 7)",
        ]

    async def test_prefixes_with_plain_explain(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).explain("SELECT * FROM users")
        assert _statements(driver.pool_for(1)) == ["EXPLAIN SELECT * FROM users"]

    async def test_passes_parameters_through(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).explain("SELECT * FROM users WHERE id = $1", 7)
        assert driver.pool_for(1).queries[0][2] == (7,)

    async def test_analyze_is_opt_in(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).explain("SELECT 1", analyze=True)
        assert _statements(driver.pool_for(1)) == ["EXPLAIN (ANALYZE, BUFFERS, VERBOSE) SELECT 1"]

    async def test_explain_does_not_explain_itself(self, make_cluster, driver) -> None:
        # With the flag on, explain() must not wrap its own EXPLAIN again.
        cluster = make_cluster(explain=True)
        await cluster.connection(1).explain("SELECT 1")
        assert _statements(driver.pool_for(1)) == ["EXPLAIN SELECT 1"]

    async def test_releases_its_connection(self, cluster: PGCluster, driver) -> None:
        await cluster.connection(1).explain("SELECT 1")
        assert driver.pool_for(1).checked_out == 0


class TestExplainFlag:
    async def test_captures_a_plan_before_the_query(self, make_cluster, driver) -> None:
        cluster = make_cluster(explain=True)
        await cluster.connection(1).execute("SELECT * FROM users")

        # The plan is fetched first, then the real statement runs.
        assert _statements(driver.pool_for(1)) == [
            "EXPLAIN SELECT * FROM users",
            "SELECT * FROM users",
        ]

    async def test_the_real_query_still_returns_its_rows(self, make_cluster, driver) -> None:
        cluster = make_cluster(explain=True)
        await cluster.connection(1).startup()
        driver.pool_for(1).result = [{"id": 1}]
        assert await cluster.connection(1).execute("SELECT * FROM users") == [{"id": 1}]

    async def test_logs_the_plan(self, make_cluster, driver, caplog) -> None:
        cluster = make_cluster(explain=True)
        await cluster.connection(1).startup()
        driver.pool_for(1).result = [("Seq Scan on users",)]

        with caplog.at_level(logging.INFO, logger="pgmesh"):
            await cluster.connection(1).execute("SELECT * FROM users")

        assert "Seq Scan on users" in caplog.text

    async def test_uses_one_connection_for_both(self, make_cluster, driver) -> None:
        # The plan must describe the same session that runs the query.
        cluster = make_cluster(explain=True)
        await cluster.connection(1).execute("SELECT 1")
        assert driver.pool_for(1).released == 1
        assert driver.pool_for(1).checked_out == 0

    async def test_a_failed_explain_never_breaks_the_query(
        self, make_cluster, driver, caplog
    ) -> None:
        # Not every statement is explainable; a diagnostic must not become the
        # reason the real work fails.
        cluster = make_cluster(explain=True)
        await cluster.connection(1).startup()
        pool = driver.pool_for(1)

        calls: list[str] = []

        def result(sql: str, *args: object) -> object:
            calls.append(sql)
            if sql.startswith("EXPLAIN"):
                raise ValueError("cannot EXPLAIN this statement")
            return [{"ok": True}]

        pool.result = result

        assert await cluster.connection(1).execute("VACUUM users") == [{"ok": True}]
        assert len(calls) == 2

    async def test_executemany_is_skipped(self, make_cluster, driver) -> None:
        # EXPLAIN takes one parameter set; a batch has many.
        cluster = make_cluster(explain=True)
        await cluster.connection(1).executemany("INSERT INTO t VALUES ($1)", [(1,), (2,)])
        assert _statements(driver.pool_for(1)) == ["INSERT INTO t VALUES ($1)"]

    async def test_applies_to_every_database(self, make_cluster, driver) -> None:
        cluster = make_cluster(explain=True)
        await cluster.parallel_map("SELECT 1")
        for pool in driver.pools.values():
            assert _statements(pool) == ["EXPLAIN SELECT 1", "SELECT 1"]

    async def test_a_write_is_planned_not_executed_twice(self, make_cluster, driver) -> None:
        # The whole reason the flag uses plain EXPLAIN rather than ANALYZE:
        # the INSERT reaches the server exactly once.
        cluster = make_cluster(explain=True)
        await cluster.connection(1).command("INSERT INTO t VALUES ($1)", 1)

        statements = _statements(driver.pool_for(1))
        assert statements.count("INSERT INTO t VALUES ($1)") == 1
        assert statements[0].startswith("EXPLAIN ")
        assert "ANALYZE" not in statements[0]


class TestFetchVariants:
    @pytest.mark.parametrize("method", ["execute", "fetch", "fetchrow", "fetchval", "command"])
    async def test_every_query_method_is_covered(self, make_cluster, driver, method) -> None:
        cluster = make_cluster(explain=True)
        await getattr(cluster.connection(1), method)("SELECT 1")
        assert _statements(driver.pool_for(1))[0] == "EXPLAIN SELECT 1"
