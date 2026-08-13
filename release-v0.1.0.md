<!--
Release title:
v0.1.0 — Multi-database PostgreSQL orchestration for asyncio

Paste everything below into the GitHub release description box.
This comment renders as nothing, so it is safe to copy the whole file.
-->

First release of **pgmesh** — an async orchestration layer for applications that talk to
many PostgreSQL databases. Register your databases once, address them by index or label,
and let pgmesh own the pools, the parallelism, the timeouts and the failure isolation.

```bash
pip install pgmesh
```

```python
from pgmesh import PGCluster

async with PGCluster({
    1: "postgresql://user:pass@db1/app",
    2: "postgresql://user:pass@db2/app",
    "analytics": "postgresql://user:pass@db3/analytics",
}, max_concurrency=10, query_timeout=5) as db:

    users = await db.connection(1).execute("SELECT * FROM users LIMIT 10")

    results = await db.parallel([
        (1, "SELECT count(*) FROM users"),
        (2, "SELECT count(*) FROM orders"),
        ("analytics", "SELECT count(*) FROM events"),
    ])
```

## What's in it

- **One pool per database.** Every registered database gets its own `asyncpg` pool,
  created on first use (or up front via `startup()`). A connection is never opened per
  query.
- **Routing by index or label.** `db.connection(1)` and `db.connection("analytics")`;
  `1` and `"1"` resolve to the same database, and an unknown id raises
  `DatabaseNotFoundError`.
- **Bounded parallel execution.** `max_concurrency` caps how many operations are in
  flight — submit 100 against a limit of 20 and 20 run while 80 queue. No unbounded task
  creation.
- **Timeouts that release the connection.** Cluster-wide or per-query. An overrun raises
  `QueryTimeoutError` and returns its connection to the pool, so timeouts can't drain it.
- **Failure isolation.** One slow or unreachable database never cancels the others.
  `parallel()` returns `Success` / `Failure` per database, so you always know which
  failed and why. Nothing raises unless you ask.
- **A real error model.** Driver exceptions map onto `PGMeshError` and its subclasses,
  with the original kept as `__cause__`. `DatabaseNotFoundError` is also a `KeyError`;
  `QueryTimeoutError` is also a `TimeoutError`.
- **No secrets in logs.** Passwords are masked anywhere a connection string could surface
  — log lines, reprs, exception messages.
- **Fully typed**, ships `py.typed`, and checked under `mypy --strict`.

Also included: transactions, raw-connection escape hatch (`acquire()`), `parallel_map()`
fan-out, and `health()` / `ping()`.

## Requirements

Python 3.10+. One runtime dependency: `asyncpg`.

## Scope

**In:** registration, routing, pooling, query execution, bounded parallelism, timeouts,
failure isolation, a clean error model.

**Out, deliberately:** proxying, SQL parsing, distributed transactions, cross-database
joins, automatic sharding, query rewriting, replication management. Retries, circuit
breakers, structured logging and metrics are on the roadmap.

## Testing

121 unit tests run against a fake driver — no PostgreSQL needed. Integration tests run in
CI against a real `postgres:16`. CI covers Python 3.10–3.13 on Linux and Windows, plus
ruff and mypy.

---

📦 [pgmesh on PyPI](https://pypi.org/project/pgmesh/) · 📖 [README](https://github.com/Mayuradlak123/pgmesh#readme)
