# Introduction

Arneb is a SQL query engine written in Rust. It speaks Trino's SQL dialect,
keeps all data in Apache Arrow, and returns the same results as Trino — checked
cell by cell on every TPC-H and TPC-DS query.

It was built in three phases, and each phase is a way you can use it today.
[The Story](/story/) tells how each was built; this page tells you which one
to reach for.

## Phase 1 — a SQL engine you can talk to

One process, one binary, any PostgreSQL client.

- **PostgreSQL wire protocol** — Simple and Extended Query (prepared
  statements), a queryable `pg_catalog` and `information_schema`. `psql`,
  DBeaver, JDBC, psycopg2, psycopg 3, SQLAlchemy and dbt-postgres connect with
  no special driver.
- **Arrow-native, streaming execution** — every operator returns an async
  stream of Arrow batches; nothing is processed row by row.
- **Files as tables** — Parquet and CSV files, registered in `arneb.toml`, with
  filter, projection and limit pushdown and Parquet row-group pruning.

Start here: [Quickstart](/guide/quickstart), [Configuration](/guide/configuration).

## Phase 2 — a distributed engine faster than Trino

- **Coordinator and workers** over Arrow Flight: split scans,
  broadcast and hash-partitioned joins, partitioned aggregates, and dynamic
  filters published across fragments.
- **The SQL real workloads use** — joins of every kind, CTEs, set operations,
  window functions, correlated subqueries, `GROUP BY` with `ROLLUP`,
  `CUBE` and `GROUPING SETS`, arrays,
  DDL/DML, and [115 scalar functions](/sql/functions) with Trino's semantics.
- **Trino's client protocol** — the `trino` CLI, Trino JDBC,
  `trino-python-client`, Superset's SQLAlchemy dialect and dbt-trino.
- **Measured against Trino** on the same hardware: TPC-H 2.3× faster at SF10
  at 0.14× the memory, and 4.6× faster at SF30 cold; TPC-DS 6.7× faster at
  SF30 cold.

Read: [Distributed Mode](/guide/distributed), [SQL Reference](/sql/overview),
[Trino Clients](/guide/trino-clients), [Performance](/guide/performance).

## Phase 3 — a service for a team, and an engine for everywhere else

**Safe to share.** Per-node memory pools with spill and per-query limits;
admission control with a queue and `statement_timeout`; TLS and passwords on
both client protocols and between nodes; per-user
[access rules](/guide/access-control) in Trino's file-based format.

**Federated.** [Hive Metastore](/connectors/hive) catalogs (Parquet, ORC,
partitions), [Iceberg](/connectors/iceberg) tables through the same
metastore or a REST catalog, [object stores](/connectors/object-store), and
[PostgreSQL](/connectors/postgresql) catalogs with filter, aggregate, TopN
and join pushdown, [MySQL](/connectors/mysql) catalogs with filter,
aggregate, TopN and (off by default) join pushdown,
[ClickHouse](/connectors/clickhouse), [SQL Server](/connectors/sqlserver) and
[Oracle](/connectors/oracle) catalogs with filter pushdown,
[Elasticsearch and OpenSearch](/connectors/elasticsearch) indices with filter,
aggregate and TopN pushdown, and [Kafka](/connectors/kafka) topics and
[MongoDB](/connectors/mongodb) collections — joined in one statement.

**Operable.** Workers that fail are reported by name, or their queries re-run
with query retry on; workers drain for rolling upgrades;
[Prometheus metrics, a slow-query log](/guide/observability) and
`system.runtime.queries`; [images and a Helm chart](/guide/kubernetes) on GHCR,
and [`.deb` and `.rpm` packages](/guide/install#debian-ubuntu-rhel-and-fedora-packages).
Besides pgwire and Trino's protocol, a read-only
[Arrow Flight SQL](/guide/clients#arrow-flight-sql) endpoint serves ADBC and
JDBC, off by default.

**Driven by agents.** Every operation is a versioned [HTTP API](/guide/http-api)
and an [MCP](/guide/mcp) tool, with API tokens or OAuth, described by an
[OpenAPI 3.1 document](/guide/http-api#openapi) and driven from a terminal
with [`arneb admin`](/guide/admin-cli) or a
[typed client](/guide/http-api#typed-clients). Agent statements can run read-only,
with read-only API tokens, under a scan-byte budget, and with query tags and
an audit record
([agent guardrails](/guide/configuration#agent-guardrails)).

**Everywhere.** The same engine without a server:

| | |
|---|---|
| [Reading Files](/sql/files) | `read_parquet`, `read_csv`, `read_json`, `FROM 'path'` and `COPY ... TO` — on a server, the CLI or the embedded engine |
| [SQL from the Command Line](/guide/sql-cli) | `arneb sql`: a REPL and script runner with streamed output in seven formats, locally, on a [database on disk](/guide/sql-cli#a-database-on-disk) with `--db`, or against a server with `--server` |
| [Embedding in Rust](/guide/embedding) | The `arneb` crate: `Connection`, `sql()`, register Arrow, Parquet or CSV, prepared statements, [databases on disk](/guide/embedding#databases-on-disk) |
| [MCP Server](/guide/mcp) | `arneb mcp`: MCP over stdio on local files, or relayed to a cluster; catalogs as resources, two prompts; a Claude Code plugin |
| [Python](/guide/python) | The `arneb` package: the embedded engine in Python, in memory or on a database directory, or the same calls against a server; `.to_arrow()`, `.df()`, `.pl()`, DB-API 2.0 |

## Supported data sources

| Source | Formats | Notes |
|---|---|---|
| Local files | Parquet, CSV, NDJSON | Registered as tables, or read directly by path. See [File Connector](/connectors/file), [Reading Files](/sql/files) |
| S3, GCS, Azure | Parquet, CSV, NDJSON | S3-compatible stores (MinIO, RustFS, LocalStack) included. See [Object Store](/connectors/object-store) |
| Hive Metastore | Parquet, ORC | HMS 4.x; partitioned tables read the partitions registered in HMS. See [Hive](/connectors/hive) |
| Iceberg (via HMS or a REST catalog) | Parquet | Current snapshot or [an earlier one](/connectors/iceberg#time-travel); `INSERT`, `CREATE TABLE` and `DROP TABLE` with a REST catalog, off by default. See [Iceberg](/connectors/iceberg) |
| PostgreSQL | Tables and views | Read-only, with pushdown and parallel key-range reads. See [PostgreSQL](/connectors/postgresql) |
| MySQL 8.0+ | Tables and views | Read-only, with pushdown and parallel key-range reads. See [MySQL](/connectors/mysql) |
| MariaDB, StarRocks, Apache Doris | Tables and views | Read-only, through the MySQL connector. See [MySQL](/connectors/mysql#mariadb-starrocks-and-doris) |
| ClickHouse | Tables and views | Read-only, with filter, aggregate and TopN pushdown. See [ClickHouse](/connectors/clickhouse) |
| SQL Server | Tables and views | Read-only, with filter pushdown and parallel key-range reads. See [SQL Server](/connectors/sqlserver) |
| Oracle Database 12.1+ | Tables and views | Read-only, with filter pushdown and parallel key-range reads. See [Oracle](/connectors/oracle) |
| Kafka | Topics | Read-only; text and JSON messages, and Avro and Protobuf with a schema registry. See [Kafka](/connectors/kafka) |
| MongoDB | Collections and views | Read-only, with filter pushdown and parallel `_id`-range reads. See [MongoDB](/connectors/mongodb) |
| Elasticsearch 7.10+, OpenSearch | Indices, aliases, data streams | Read-only, with filter, aggregate and TopN pushdown and parallel slices. See [Elasticsearch and OpenSearch](/connectors/elasticsearch) |
| Memory | Arrow | `CREATE TABLE`, CTAS, `INSERT`, `DELETE`; Arrow batches registered by the embedded crate |

## Current status

The latest release is **v0.3.11** <!-- x-release-please-version --> ([release notes](https://github.com/formosa-ventures/arneb/releases/latest), [changelog](https://github.com/formosa-ventures/arneb/blob/main/CHANGELOG.md)). Each release has prebuilt binaries for macOS and Linux ([Install](/guide/install)), a container image and a Helm chart ([Kubernetes](/guide/kubernetes)).

Phases 1, 2 and 2.5 are complete. Phase 3 is in progress: what is left is on
the [Roadmap](/story/roadmap).
