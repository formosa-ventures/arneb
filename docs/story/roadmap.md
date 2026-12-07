# Roadmap

Phases 1, 2 and 2.5 are complete. Phase 3 is in progress; this page lists
what is left. Each item becomes its own change, and the
[tracking issue](https://github.com/formosa-ventures/arneb/issues/365) follows
the v0.3.x work.

## Phase 3 — production and federation

| Item | Status |
|---|---|
| Memory accounting at SF30 | The code is done; validating tracked memory against RSS at SF30, and the SF100 spill smoke, remain. |
| Production on a real deployment | The [production checklist](/guide/production-checklist) exists; walking it on a real team deployment remains. |
| MySQL connector | Not started. Built on the same RDBMS framework as PostgreSQL. |
| Join pushdown | Done for PostgreSQL `INNER` and key-only `LEFT` joins within one catalog ([Join pushdown](/connectors/postgresql#join-pushdown)). Left: TopN over a pushed join, `RIGHT`/`FULL` joins, MySQL. |

## v0.3.x — the engine everywhere

| Release | Planned |
|---|---|
| 0.3.2 | **Python** (in review; see [Python](/guide/python)): `pip install arneb`, `arneb.connect().sql(...).to_arrow()`, `.df()`, `.pl()`, DB-API 2.0, and a remote client over `/api/v2`; publishing to PyPI remains. **`arneb sql --server`**: the same REPL against a cluster. |
| 0.3.3 | **`arneb admin`** over the manage API; **packaging**: Homebrew, an install script, prebuilt binaries; MCP **resources and prompts**; **guardrails for agents** (read-only tokens, scan-byte budgets, query tags). |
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
