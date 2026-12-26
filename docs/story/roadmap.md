# Roadmap

Phases 1, 2 and 2.5 are complete. Phase 3 is in progress; this page lists
what is left. Each item becomes its own change, and the
[tracking issue](https://github.com/formosa-ventures/arneb/issues/365) follows
the v0.3.x work.

## Phase 3 — production and federation

| Item | Status |
|---|---|
| Memory accounting | Under a per-query limit, aggregates, sorts, joins, window functions and, from the next release, set operations spill instead of failing, and since v0.3.6 the batches between operators count against it. The SF30 queries that used to run out of memory or fail under a limit now pass and match Trino. Left: the SF100 spill smoke. See the [known limitations](/guide/production-checklist#_10-known-limitations). |
| Production on a real deployment | The [production checklist](/guide/production-checklist) exists; walking it on a real team deployment remains. |
| Join pushdown | Done for `INNER` and key-only `LEFT` joins within one PostgreSQL or MySQL catalog ([PostgreSQL](/connectors/postgresql#join-pushdown), [MySQL](/connectors/mysql#join-pushdown), off by default there). Left: TopN over a pushed join, `RIGHT`/`FULL` joins. |

## v0.3.x — the engine everywhere

| Release | Planned |
|---|---|
| next | **Publishing the [Python](/guide/python) package** to PyPI. It shipped in 0.3.2; from the next release on, each release has wheels to install until then. |
| later | An **Arrow Flight SQL** endpoint for ADBC and Flight SQL JDBC. The rest of the **[database on disk](/guide/embedding#databases-on-disk)**, whose first part shipped in 0.3.6: views, compaction of many small `INSERT` files, and `arneb mcp` over a database. Publishing the [TypeScript client](/guide/http-api#typed-clients) to npm. |

## After Phase 3

Candidates for a later phase: Iceberg writes, Delta Lake, AWS Glue, writes to
PostgreSQL catalogs, task-level retry with exchange spooling, and more
connectors (ClickHouse, SQL Server, BigQuery, Snowflake). The
[connector tracking issue](https://github.com/formosa-ventures/arneb/issues/629)
has the proposed order.

## What Arneb will not become

- A DuckDB clone with a file format of its own. The persistent local database
  is Parquet plus a manifest.
- A CLI that needs a running server for local work, or a local mode whose SQL
  behaves differently from the server's.
- An agent interface that bypasses access rules, admission control or the
  audit log.

Back to [the story](/story/).
