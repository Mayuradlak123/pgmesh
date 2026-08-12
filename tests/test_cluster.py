"""Registration, routing and configuration."""

from __future__ import annotations

import pytest

from conftest import DSNS
from pgmesh import (
    ClusterClosedError,
    DatabaseConfigurationError,
    DatabaseNotFoundError,
    DBHandle,
    PGCluster,
    mask_dsn,
)


class TestRegistration:
    def test_registers_every_database(self, cluster: PGCluster) -> None:
        assert cluster.databases == [1, 2, "analytics"]
        assert len(cluster) == 3

    def test_rejects_an_empty_registry(self) -> None:
        with pytest.raises(DatabaseConfigurationError, match="At least one database"):
            PGCluster({})

    def test_rejects_a_non_postgres_dsn(self) -> None:
        with pytest.raises(DatabaseConfigurationError, match="unsupported connection scheme"):
            PGCluster({1: "mysql://user:pass@host/db"})

    def test_rejects_an_empty_dsn(self) -> None:
        with pytest.raises(DatabaseConfigurationError, match="non-empty string"):
            PGCluster({1: ""})

    def test_accepts_key_value_dsns(self) -> None:
        cluster = PGCluster({1: "host=localhost dbname=app user=postgres"})
        assert cluster.databases == [1]

    @pytest.mark.parametrize("identifier", [None, 3.5, (1, 2), True])
    def test_rejects_an_unusable_identifier(self, identifier: object) -> None:
        with pytest.raises(DatabaseConfigurationError):
            PGCluster({identifier: DSNS[1]})

    def test_rejects_duplicate_identifiers(self) -> None:
        # "1" and 1 address the same database, so registering both is a bug.
        with pytest.raises(DatabaseConfigurationError, match="Duplicate database identifier"):
            PGCluster({1: DSNS[1], "1": DSNS[2]})

    def test_rejects_an_empty_label(self) -> None:
        with pytest.raises(DatabaseConfigurationError, match="must not be empty"):
            PGCluster({"   ": DSNS[1]})


class TestRouting:
    def test_retrieves_by_integer_id(self, cluster: PGCluster) -> None:
        handle = cluster.connection(1)
        assert isinstance(handle, DBHandle)
        assert handle.id == 1

    def test_retrieves_by_label(self, cluster: PGCluster) -> None:
        assert cluster.connection("analytics").id == "analytics"

    def test_digit_label_and_integer_are_the_same_database(self, cluster: PGCluster) -> None:
        assert cluster.connection("2") is cluster.connection(2)

    def test_returns_the_same_handle_every_time(self, cluster: PGCluster) -> None:
        # A fresh handle per lookup would mean a fresh pool per lookup.
        assert cluster.connection(1) is cluster.connection(1)

    def test_missing_database_raises(self, cluster: PGCluster) -> None:
        with pytest.raises(DatabaseNotFoundError) as info:
            cluster.connection(999)
        assert "999" in str(info.value)
        assert info.value.database == 999

    def test_missing_label_raises(self, cluster: PGCluster) -> None:
        with pytest.raises(DatabaseNotFoundError):
            cluster.connection("reporting")

    def test_unusable_identifier_raises_not_found(self, cluster: PGCluster) -> None:
        with pytest.raises(DatabaseNotFoundError):
            cluster.connection(None)  # type: ignore[arg-type]

    def test_not_found_is_also_a_key_error(self, cluster: PGCluster) -> None:
        # Lets callers keep dict-style error handling.
        with pytest.raises(KeyError):
            cluster.connection(999)

    def test_supports_item_access_and_membership(self, cluster: PGCluster) -> None:
        assert cluster[1].id == 1
        assert 1 in cluster
        assert "analytics" in cluster
        assert 999 not in cluster
        assert None not in cluster

    def test_is_iterable(self, cluster: PGCluster) -> None:
        assert list(cluster) == [1, 2, "analytics"]


class TestConfiguration:
    def test_applies_defaults_to_every_database(self, make_cluster) -> None:
        cluster = make_cluster(query_timeout=3, pool_min_size=2, pool_max_size=7)
        for config in cluster.describe():
            assert config.query_timeout == 3
            assert config.min_size == 2
            assert config.max_size == 7

    @pytest.mark.parametrize(
        "options",
        [
            {"max_concurrency": 0},
            {"max_concurrency": -1},
            {"query_timeout": 0},
            {"query_timeout": -5},
            {"pool_max_size": 0},
            {"pool_min_size": 5, "pool_max_size": 2},
        ],
    )
    def test_rejects_impossible_options(self, make_cluster, options: dict) -> None:
        with pytest.raises(DatabaseConfigurationError):
            make_cluster(**options)

    async def test_passes_pool_sizing_to_the_driver(self, make_cluster, driver) -> None:
        cluster = make_cluster(pool_min_size=2, pool_max_size=8, query_timeout=4)
        await cluster.connection(1).startup()
        call = driver.calls[0]
        assert call["min_size"] == 2
        assert call["max_size"] == 8
        # A driver-side backstop for the client-side timeout.
        assert call["command_timeout"] == 4

    async def test_forwards_extra_connect_kwargs(self, make_cluster, driver) -> None:
        cluster = make_cluster(connect_kwargs={"server_settings": {"application_name": "api"}})
        await cluster.connection(1).startup()
        assert driver.calls[0]["server_settings"] == {"application_name": "api"}


class TestSecrets:
    """Passwords must not reach logs, reprs or exception messages (spec §14)."""

    def test_mask_dsn_removes_the_password(self) -> None:
        assert mask_dsn("postgresql://user:hunter2@db:5432/app") == (
            "postgresql://user:***@db:5432/app"
        )

    def test_mask_dsn_keeps_a_passwordless_dsn_readable(self) -> None:
        assert mask_dsn("postgresql://db:5432/app") == "postgresql://db:5432/app"

    def test_mask_dsn_does_not_echo_an_unparseable_dsn(self) -> None:
        assert "secret" not in mask_dsn("host=db password=secret")

    def test_config_repr_hides_the_password(self, cluster: PGCluster) -> None:
        assert "secret" not in repr(cluster.describe()[0])

    def test_handle_repr_hides_the_password(self, cluster: PGCluster) -> None:
        assert "secret" not in repr(cluster.connection(1))

    def test_cluster_repr_hides_the_password(self, cluster: PGCluster) -> None:
        assert "secret" not in repr(cluster)

    async def test_connection_error_hides_the_password(self, cluster: PGCluster, driver) -> None:
        driver.fail(1, OSError("connection refused"))
        with pytest.raises(Exception) as info:
            await cluster.connection(1).execute("SELECT 1")
        assert "secret" not in str(info.value)
        assert "***" in str(info.value)


class TestClosedCluster:
    async def test_lookup_fails_after_close(self, cluster: PGCluster) -> None:
        await cluster.close()
        with pytest.raises(ClusterClosedError):
            cluster.connection(1)

    async def test_parallel_fails_after_close(self, cluster: PGCluster) -> None:
        await cluster.close()
        with pytest.raises(ClusterClosedError):
            await cluster.parallel([(1, "SELECT 1")])
