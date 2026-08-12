"""The FastAPI demo: cluster lifecycle, routing and error mapping over HTTP.

These exercise the integration pattern the demo is there to show, still against
the fake driver — no PostgreSQL server involved.
"""

from __future__ import annotations

import httpx
import pytest
from asgi_lifespan import LifespanManager
from examples.fastapi_demo import main as demo

from conftest import DSNS, FakeDriver


@pytest.fixture
def app(monkeypatch: pytest.MonkeyPatch, driver: FakeDriver):
    """The demo app, wired to the fake driver instead of real PostgreSQL."""
    monkeypatch.setattr(demo, "load_databases", lambda: dict(DSNS))

    original = demo.PGCluster

    def patched(databases, **kwargs):
        return original(databases, pool_factory=driver, **kwargs)

    monkeypatch.setattr(demo, "PGCluster", patched)
    return demo.app


@pytest.fixture
async def client(app):
    async with LifespanManager(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


class TestLifecycle:
    async def test_pools_open_at_startup_and_close_at_shutdown(self, app, driver) -> None:
        async with LifespanManager(app):
            assert len(driver.pools) == 3
        assert all(pool.closed for pool in driver.pools.values())

    async def test_every_request_shares_one_cluster(self, client, driver) -> None:
        for _ in range(3):
            await client.post("/databases/1/query", json={"sql": "SELECT 1"})
        # Three requests, still one pool per database.
        assert len(driver.calls) == 3  # startup built one pool per database


class TestRoutes:
    async def test_lists_databases_without_leaking_passwords(self, client) -> None:
        response = await client.get("/databases")
        assert response.status_code == 200
        body = response.text
        assert "secret" not in body
        assert "***" in body

    async def test_queries_one_database(self, client, driver) -> None:
        driver.pool_for(1).result = [{"id": 1, "email": "ada@example.com"}]
        response = await client.post(
            "/databases/1/query", json={"sql": "SELECT * FROM users WHERE id = $1", "params": [1]}
        )
        assert response.status_code == 200
        assert response.json()["rows"] == [{"id": 1, "email": "ada@example.com"}]

    async def test_resolves_a_label(self, client, driver) -> None:
        response = await client.post("/databases/analytics/query", json={"sql": "SELECT 1"})
        assert response.status_code == 200
        assert response.json()["database"] == "analytics"

    async def test_fan_out_reports_successes_and_failures_separately(
        self, client, driver
    ) -> None:
        driver.pool_for(2).query_error = ValueError('relation "users" does not exist')

        response = await client.post("/query/fan-out", json={"sql": "SELECT * FROM users"})

        # A single dead database does not fail the whole request.
        assert response.status_code == 200
        body = response.json()
        assert set(body["succeeded"]) == {"1", "analytics"}
        assert set(body["failed"]) == {"2"}
        assert body["failed"]["2"]["error"] == "QueryExecutionError"

    async def test_health_reports_each_database(self, client) -> None:
        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json()["healthy"] is True


class TestErrorMapping:
    async def test_unknown_database_is_404(self, client) -> None:
        response = await client.post("/databases/999/query", json={"sql": "SELECT 1"})
        assert response.status_code == 404
        assert response.json()["error"] == "DatabaseNotFoundError"

    async def test_a_rejected_statement_is_400(self, client, driver) -> None:
        driver.pool_for(1).query_error = ValueError("syntax error")
        response = await client.post("/databases/1/query", json={"sql": "SELCT 1"})
        assert response.status_code == 400
        assert response.json()["error"] == "QueryExecutionError"

    async def test_a_timeout_is_504(self, client, driver) -> None:
        driver.pool_for(1).delay = 5
        response = await client.post(
            "/databases/1/query", json={"sql": "SELECT pg_sleep(5)", "timeout": 0.05}
        )
        assert response.status_code == 504
        assert response.json()["error"] == "QueryTimeoutError"

    async def test_an_unreachable_database_is_503(self, client, driver) -> None:
        driver.pool_for(1).query_error = ConnectionResetError("server closed the connection")
        response = await client.post("/databases/1/query", json={"sql": "SELECT 1"})
        assert response.status_code == 503

    async def test_error_responses_never_contain_a_password(self, client, driver) -> None:
        driver.pool_for(1).query_error = ConnectionResetError("server closed the connection")
        response = await client.post("/databases/1/query", json={"sql": "SELECT 1"})
        assert "secret" not in response.text
