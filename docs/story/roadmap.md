# Roadmap

Phases 1, 2 and 2.5 are complete. Phase 3 is in progress; this page lists
what is left. Each item becomes its own change, and the
[tracking issue](https://github.com/formosa-ventures/arneb/issues/365) follows
the v0.3.x work.

## Phase 3 — production and federation

| Item | Status |
|---|---|
| Memory accounting at SF30 | v0.3.3 spills multi-partition aggregates under a per-query limit and reserves more of a query's memory on the pool. Left: joins and sorts that still fail under a per-query limit instead of spilling, the memory still outside the pool, and validating tracked memory against RSS at SF30 and the SF100 spill smoke. See the [known limitations](/guide/production-checklist). |
| Production on a real deployment | The [production checklist](/guide/production-checklist) exists; walking it on a real team deployment remains. |
| Join pushdown | Done for PostgreSQL `INNER` and key-only `LEFT` joins within one catalog ([Join pushdown](/connectors/postgresql#join-pushdown)). Left: TopN over a pushed join, `RIGHT`/`FULL` joins, and join pushdown for [MySQL](/connectors/mysql), which has filter, aggregate and TopN pushdown since v0.3.2. |

## v0.3.x — the engine everywhere

| Release | Planned |
|---|---|
| next | **Publishing the [Python](/guide/python) package** to PyPI (it shipped in 0.3.2; build it from a checkout until then). **`arneb sql --server`**: the same REPL against a cluster. **`arneb admin`** over the manage API; **packaging**: Homebrew, an install script, prebuilt binaries; MCP **resources and prompts**; **guardrails for agents** (read-only tokens, scan-byte budgets, query tags). These were planned for 0.3.2 and 0.3.3; 0.3.3 shipped engine work instead. |
| later | An **Arrow Flight SQL** endpoint for ADBC and Flight SQL JDBC; a **persistent local database** (`Connection::open("analytics.arneb")`). |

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
