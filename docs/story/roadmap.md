# Roadmap

Phases 1, 2 and 2.5 are complete. Phase 3 is in progress; this page lists
what is left. Each item becomes its own change, and the
[tracking issue](https://github.com/formosa-ventures/arneb/issues/365) follows
the v0.3.x work.

## Phase 3 — production and federation

| Item | Status |
|---|---|
| Memory accounting at SF30 | Under a per-query limit, aggregates (v0.3.3) and sorts, joins and window functions (v0.3.4) spill instead of failing, Parquet scans wait for room (v0.3.4), and more of a query's memory is reserved on the pool. Left: validating this under a limit at SF30, the memory still outside the pool (decoded batches in flight and the rows a `UNION`, `INTERSECT` or `EXCEPT` keeps among it), and validating tracked memory against RSS at SF30 and the SF100 spill smoke. See the [known limitations](/guide/production-checklist). |
| Production on a real deployment | The [production checklist](/guide/production-checklist) exists; walking it on a real team deployment remains. |
| Join pushdown | Done for PostgreSQL `INNER` and key-only `LEFT` joins within one catalog ([Join pushdown](/connectors/postgresql#join-pushdown)). Left: TopN over a pushed join, `RIGHT`/`FULL` joins, and join pushdown for [MySQL](/connectors/mysql), which has filter, aggregate and TopN pushdown since v0.3.2. |

## v0.3.x — the engine everywhere

| Release | Planned |
|---|---|
| next | **Publishing the [Python](/guide/python) package** to PyPI (it shipped in 0.3.2; build it from a checkout until then). **Packaging**: Homebrew, an install script, prebuilt binaries. **Typed clients** generated from the [OpenAPI document](/guide/http-api#openapi). The rest of the **guardrails for agents**: read-only API tokens, auditing agent statements, and tags from Trino and pgwire clients. [`arneb admin`](/guide/admin-cli), the OpenAPI document and the first [agent guardrails](/guide/configuration#agent-guardrails) (read-only, scan-byte budgets, query tags) shipped in 0.3.5. |
| later | A **persistent local database** (`Connection::open("analytics.arneb")`). |

The [Arrow Flight SQL endpoint](/guide/clients#arrow-flight-sql) is available
in the source tree for read-only ADBC and JDBC clients. It is off by default.

## After Phase 3

Candidates for a later phase: Iceberg delete files and Iceberg writes, Delta
Lake, writes to PostgreSQL catalogs, task-level retry with exchange spooling,
and more connectors (ClickHouse, Elasticsearch, ...).

## What Arneb will not become

- A DuckDB clone with a file format of its own. The persistent local database
  is Parquet plus a manifest.
- A CLI that needs a running server for local work, or a local mode whose SQL
  behaves differently from the server's.
- An agent interface that bypasses access rules, admission control or the
  audit log.

Back to [the story](/story/).
