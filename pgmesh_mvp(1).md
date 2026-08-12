# PostgreSQL Multi-Database Orchestration — MVP

## 1. Objective

Build a lightweight Python package that provides a clean abstraction for applications that need to work with multiple PostgreSQL databases.

The MVP should allow developers to:

- Register multiple PostgreSQL databases using an index or label.
- Maintain an independent async connection pool for each database.
- Retrieve a database handle using `connection(id_or_label)`.
- Execute queries against a specific database.
- Execute operations against multiple databases concurrently.
- Apply concurrency and timeout controls.
- Isolate failures so one unavailable database does not automatically fail unrelated operations.

The package should be an orchestration/access layer, not a database, proxy, or full sharding solution.

---

## 2. Core Problem

Applications with multiple PostgreSQL databases often end up managing:

- Multiple connection strings.
- Multiple connection pools.
- Database selection/routing logic.
- Parallel query execution.
- Connection lifecycle.
- Timeouts.
- Partial failures.

Example:

```text
Application
    |
    v
PG Orchestrator
    |
    +---- DB 1 / tenant_a
    |
    +---- DB 2 / tenant_b
    |
    +---- DB 3 / analytics
    |
    +---- DB 4 / tenant_c
```

The package should hide this infrastructure complexity behind a small API.

---

## 3. MVP API

### Database registration

```python
from pgmesh import PGCluster

db = PGCluster({
    1: "postgresql://user:password@host1/db1",
    2: "postgresql://user:password@host2/db2",
    "analytics": "postgresql://user:password@host3/analytics",
})
```

Both numeric IDs and labels should be supported.

### Execute against a specific database

```python
result = await db.connection(1).execute(
    "SELECT * FROM users"
)
```

Or:

```python
result = await db.connection("analytics").execute(
    "SELECT count(*) FROM events"
)
```

### Parallel execution

```python
results = await db.parallel([
    (1, "SELECT count(*) FROM users"),
    (2, "SELECT count(*) FROM orders"),
    ("analytics", "SELECT count(*) FROM events"),
])
```

Expected result:

```python
{
    1: result_1,
    2: result_2,
    "analytics": result_3,
}
```

The implementation should use asynchronous concurrency rather than creating one blocking thread per database.

---

## 4. MVP Architecture

```text
                    PGCluster
                       |
             Database Registry
                       |
       +---------------+---------------+
       |               |               |
       v               v               v
    DBHandle         DBHandle        DBHandle
       |               |               |
       v               v               v
   Pool #1          Pool #2         Pool #3
       |               |               |
    PostgreSQL      PostgreSQL     PostgreSQL
```

### Components

#### `PGCluster`

Responsible for:

- Database registration.
- Database lookup.
- Pool lifecycle.
- Global configuration.
- Parallel execution.

#### `DBHandle`

Represents one registered database.

Responsibilities:

- Acquire a connection from its pool.
- Execute queries.
- Release connections back to the pool.
- Apply query-level timeout.

#### `ConnectionPool`

Use PostgreSQL async connection pooling.

Recommended initial implementation:

- `asyncpg`
- Avoid implementing a custom PostgreSQL connection pool.

#### Parallel Executor

Responsible for:

- Running operations concurrently.
- Enforcing `max_concurrency`.
- Capturing individual operation failures.
- Returning successful results and failure metadata.

---

## 5. Suggested Package Structure

```text
pgmesh/
├── __init__.py
├── cluster.py
├── database.py
├── executor.py
├── exceptions.py
├── config.py
└── types.py

tests/
├── test_cluster.py
├── test_database.py
├── test_executor.py
└── test_failures.py

examples/
├── basic.py
└── parallel.py

pyproject.toml
README.md
LICENSE
```

---

## 6. Technology Stack

### Required

- Python 3.10+
- `asyncio`
- `asyncpg`

### Development

- `pytest`
- `pytest-asyncio`
- `ruff`
- `mypy`

Optional later:

- `pydantic`
- OpenTelemetry
- Prometheus metrics

Do not add unnecessary dependencies in the MVP.

---

## 7. Connection Pooling

Each registered database should have its own pool.

Example:

```text
DB 1 → Pool(min=1, max=10)
DB 2 → Pool(min=1, max=10)
DB 3 → Pool(min=1, max=10)
```

The package should never create a new PostgreSQL TCP connection for every query.

Expected lifecycle:

```text
Query
  |
  v
Acquire connection
  |
  v
Execute query
  |
  v
Release connection
```

`PGCluster.close()` must gracefully close all pools.

The package should also support async context management:

```python
async with PGCluster(databases) as db:
    result = await db.connection(1).execute(query)
```

---

## 8. Concurrency Control

Parallel execution must have a configurable limit.

Example:

```python
db = PGCluster(
    databases,
    max_concurrency=20,
)
```

If 100 operations are submitted:

```text
100 operations
      |
      v
Concurrency limit = 20
      |
      +--> 20 running
      +--> remaining queued
      |
      v
next operations start as slots become available
```

Do not create unlimited concurrent tasks.

---

## 9. Timeout

Queries should support a configurable timeout.

Example:

```python
db = PGCluster(
    databases,
    query_timeout=5,
)
```

A query running longer than the configured timeout should fail with a dedicated exception.

Example:

```python
from pgmesh.exceptions import QueryTimeoutError
```

Timeouts must not leave connections permanently checked out from the pool.

---

## 10. Failure Isolation

A failure in one database should not automatically cancel unrelated operations.

Example:

```text
DB 1 → SUCCESS
DB 2 → SUCCESS
DB 3 → TIMEOUT
DB 4 → CONNECTION ERROR
```

Parallel execution should be able to return:

```python
{
    1: Success(result_1),
    2: Success(result_2),
    3: Failure(error_3),
    4: Failure(error_4),
}
```

The exact result wrapper can be finalized during implementation.

The important MVP requirement is that callers can identify:

1. Which database succeeded.
2. Which database failed.
3. Why it failed.

---

## 11. Error Model

Create package-specific exceptions instead of exposing only raw driver exceptions.

Initial exceptions:

```text
PGMeshError
├── DatabaseNotFoundError
├── DatabaseConfigurationError
├── DatabaseConnectionError
├── QueryExecutionError
└── QueryTimeoutError
```

Original driver exceptions should be preserved as causes where appropriate.

Example:

```python
raise DatabaseConnectionError(...) from exc
```

---

## 12. Database Routing

The MVP should support:

```python
db.connection(1)
db.connection("analytics")
```

Invalid identifiers should fail clearly:

```python
db.connection(999)
```

with:

```text
DatabaseNotFoundError
```

Do not implement automatic sharding/routing algorithms in MVP.

Future versions may support:

```python
db.connection_for(tenant_id)
```

but that should not be part of the initial scope.

---

## 13. Parallel Execution API

Recommended conceptual API:

```python
operations = [
    (1, query_1),
    (2, query_2),
    ("analytics", query_3),
]

results = await db.parallel(operations)
```

Potential future API:

```python
results = await db.parallel([
    Query(database=1, sql=query_1),
    Query(database=2, sql=query_2),
])
```

Start with the simpler tuple-based API unless type safety becomes difficult.

---

## 14. Security Requirements

The package should not log database passwords or complete connection URLs.

Avoid:

```text
postgresql://user:password@host/db
```

in logs or exceptions.

Connection strings should be accepted from application configuration/environment variables.

The package itself should not manage secrets.

---

## 15. Testing Strategy

Tests should cover:

### Registry

- Register database.
- Retrieve by integer ID.
- Retrieve by label.
- Missing database.
- Duplicate identifiers.

### Pool

- Pool creation.
- Connection acquisition.
- Connection release.
- Pool shutdown.

### Query

- Successful query.
- Query failure.
- Query timeout.

### Parallel execution

- Multiple successful operations.
- One failed operation.
- Multiple failed operations.
- Concurrency limit.
- Empty operation list.

### Lifecycle

- `startup`.
- `close`.
- Async context manager.

For unit tests, mock the PostgreSQL driver where practical.

Integration tests should run against real PostgreSQL instances using Docker.

---

## 16. Non-Goals for MVP

Do NOT implement these initially:

- PostgreSQL proxy server.
- Automatic SQL parsing.
- Distributed transactions.
- Cross-database JOINs.
- Automatic sharding.
- Query rewriting.
- Leader election.
- Replication management.
- Schema synchronization.
- Automatic database provisioning.
- Circuit breaker.
- Retry policy.
- Metrics dashboard.
- OpenTelemetry.
- Redis dependency.
- Kubernetes operator.

These can be considered after the core abstraction proves useful.

---

## 17. Future Roadmap

### v0.1

- Multiple DB registration.
- ID/label-based routing.
- Async connection pools.
- Query execution.
- Parallel execution.
- Concurrency limit.
- Timeout.
- Failure isolation.
- Basic tests.

### v0.2

- Retry with exponential backoff.
- Circuit breaker.
- Health checks.
- Better result objects.
- Structured logging.

### v0.3

- Metrics.
- OpenTelemetry.
- Per-database configuration.
- Dynamic database registration/removal.

### v0.4

- Tenant routing.
- Shard-aware routing.
- Read/write routing.
- Replica support.

---

## 18. Definition of Done

The MVP is considered complete when the following works:

```python
from pgmesh import PGCluster

databases = {
    1: "postgresql://user:pass@db1/app",
    2: "postgresql://user:pass@db2/app",
    "analytics": "postgresql://user:pass@db3/analytics",
}

async with PGCluster(
    databases,
    max_concurrency=10,
    query_timeout=5,
) as db:

    result = await db.connection(1).execute(
        "SELECT * FROM users LIMIT 10"
    )

    results = await db.parallel([
        (1, "SELECT count(*) FROM users"),
        (2, "SELECT count(*) FROM orders"),
        ("analytics", "SELECT count(*) FROM events"),
    ])
```

The package must:

- Maintain separate pools.
- Execute operations asynchronously.
- Respect concurrency limits.
- Enforce timeouts.
- Isolate individual failures.
- Cleanly close all connections.
- Have automated tests.
- Have basic documentation.
- Be installable as a standard PyPI package.

---

## 19. Core Design Principle

The MVP should remain intentionally small:

```text
Register
   ↓
Route
   ↓
Pool
   ↓
Execute
   ↓
Parallelize
   ↓
Control concurrency
   ↓
Handle failure
```

The goal is not to build another PostgreSQL driver.

The goal is to provide a **simple, reliable orchestration layer for applications communicating with multiple PostgreSQL databases**.
