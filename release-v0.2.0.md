<!--
Release title:
v0.2.0 — Query plan capture

Paste everything below into the GitHub release description box.
This comment renders as nothing, so it is safe to copy the whole file.
-->

Adds query-plan inspection: ask for a plan on demand, or turn on capture for every
statement. Everything from 0.1.0 is unchanged and no existing call behaves differently.

```bash
pip install --upgrade pgmesh
```

## New: `explain()`

```python
plan = await db.connection(1).explain("SELECT * FROM users WHERE email = $1", "a@b.com")
for line in plan:
    print(line)
```

Returns PostgreSQL's plan, one string per line. Uses plain `EXPLAIN`, so the statement is
planned but never executed — safe to call against writes.

Pass `analyze=True` for `EXPLAIN (ANALYZE, BUFFERS, VERBOSE)` and real timings. That form
**does** execute the statement, so on an `INSERT`/`UPDATE`/`DELETE` the write really
happens; wrap it in a transaction you roll back if that isn't what you want.

## New: the `explain` flag

```python
db = PGCluster(databases, explain=True)   # default: False
```

With it on, every statement's plan is logged to the `pgmesh` logger at `INFO` before the
statement runs — on the same connection, so the plan describes the same session.

Three deliberate choices here:

- **Plain `EXPLAIN`, not `EXPLAIN ANALYZE`.** `ANALYZE` executes the statement it
  measures, so using it for automatic capture would double-apply every write. The flag
  plans without executing; your `INSERT` reaches the server exactly once. There's an
  integration test asserting precisely that against a real server.
- **Failures are swallowed.** Not everything is explainable — `VACUUM`, `SET`. A
  statement PostgreSQL rejects for `EXPLAIN` is logged at `DEBUG` and skipped. A
  diagnostic never becomes the reason a query fails.
- **`executemany` is skipped.** `EXPLAIN` takes one parameter set; a batch has many.

It costs one extra round trip per query, so treat it as a debugging aid rather than a
production default. For a single plan, prefer `explain()`.

## Notes

No breaking changes. `explain` defaults to `False`, so upgrading changes nothing until
you opt in.

Test suite is now **143 unit tests**, up from 121.

---

📦 [pgmesh on PyPI](https://pypi.org/project/pgmesh/) · 📖 [README](https://github.com/Mayuradlak123/pgmesh#readme)
