# Phase 3 — Safe to Share, Federated, and Everywhere

**Goal:** turn a fast engine into something a team can run, return to the
project's purpose — federated queries — and then take the engine out of the
server.
**Status:** in progress. M1–M4 and the path to production are done;
v0.3.x is shipping.

Phase 3 was planned on 2026-10-16 around two scenarios that had to actually
run, not just compile:

1. **Replace an internal Trino cluster.** A team of 5–10 points Superset,
   Metabase and dbt at Arneb. Oversized and concurrent queries do not take the
   process down, unauthenticated users cannot connect, a lost worker does not
   wedge the cluster, and operators can see what is happening.
2. **Lakehouse + OLTP federation.** One SQL statement joins Hive or Iceberg
   tables with PostgreSQL tables, correctly, with filters and projections
   pushed into the database.

It then grew a third: **use Arneb without running a server first** — from a
laptop, from an agent, from code.

## M1 — Safe to share with a team

| Item | What it does |
|---|---|
| Memory accounting + spill | Every node has a memory pool. Hash joins, aggregations and sorts spill to disk to stay under it; aggregates spill by default since v0.3.0, and since v0.3.3 also when their input arrives on several partitions. Since v0.3.4, under a per-query limit, sorts, joins of every type and window functions spill instead of failing, and Parquet scans read fewer splits at once. A query that still can't fit in its per-query limit fails with SQLSTATE `53200` / `EXCEEDED_LOCAL_MEMORY_LIMIT`, and the node keeps serving. |
| Admission control | A cap on running queries, a FIFO queue behind it, `statement_timeout`, and cancellation that reaches the workers. |
| Security | TLS on pgwire and the Trino listener; SCRAM-SHA-256 on pgwire and HTTP Basic on the Trino listener against one user list; a shared secret plus TLS on Flight RPC. |

[Configuration → Admission Control](/guide/configuration#admission-control) ·
[Authentication](/guide/configuration#authentication) ·
[Securing the Cluster](/guide/distributed#securing-the-cluster)

## M2 — Federation MVP

| Item | What it does |
|---|---|
| RDBMS connector framework | Dialects, a conservative translation of filters to remote SQL (anything unsafe stays local), connection pools, and primary-key-range splits carried in the plan so every node agrees on the partitions. |
| PostgreSQL connector | A read-only catalog: `pg_catalog` discovery, type mapping, binary `COPY` decoded straight into Arrow. |
| Cross-source joins | Join keys known only at run time reach PostgreSQL's `WHERE` as an `IN` list, or a range when the list is large. With TPC-H's dimensions in PostgreSQL and facts in Hive, all 22 queries stay cell-identical to Trino, standalone and distributed. |

The lakehouse side matured alongside: Hive Metastore 4.x catalogs with
Parquet, ORC and partitioned tables; Apache Iceberg tables in the same
metastore through table redirection, with field-ID schema evolution; S3, GCS
and Azure through one storage layer.

[PostgreSQL](/connectors/postgresql) · [Hive](/connectors/hive) ·
[Iceberg](/connectors/iceberg) · [Object Store](/connectors/object-store)

## M3 — Survives failure, observable, deployable

| Item | What it does |
|---|---|
| Fault tolerance | A worker that crashes fails its queries at once; one that stops heartbeating is probed, then fails them — each with an error naming the worker. A failed task fails its query at once and cancels its siblings. With `retry_policy = "query"`, a read-only query that lost a worker re-runs on the rest. |
| Rolling upgrades | Workers drain on SIGTERM and deregister; the coordinator refuses workers from another release. |
| Observability | Prometheus `/metrics`, a slow-query log, an example Grafana dashboard, and a bounded query history queryable as `system.runtime.queries`. |
| Deployment | Multi-arch images on `ghcr.io/formosa-ventures/arneb` and a Helm chart, on GHCR as an OCI chart since v0.3.6, checked on kind with TPC-H in CI. |

[When a Worker Fails](/guide/distributed#when-a-worker-fails) ·
[Observability](/guide/observability) · [Kubernetes](/guide/kubernetes)

## M4 — Wider federation

PostgreSQL now takes more of each query: single-table aggregates (`COUNT`,
`SUM`, `MIN`, `MAX`, `BOOL_AND`, `BOOL_OR`, `AVG` over integers, and a
`GROUP BY` with no aggregates), behind a per-catalog switch, and
`ORDER BY ... LIMIT` (TopN), on columns or, since v0.3.3, on expressions
such as `id + 1`, and joins between tables of one catalog (`INNER`, and
`LEFT` on key equalities only), behind the per-catalog switch
`join_pushdown_enabled`. A read-only [MySQL](/connectors/mysql) connector
(v0.3.2) runs on the same framework, with aggregate and TopN pushdown, and
same-catalog join pushdown that is off by default. Since v0.3.7 a read-only
[ClickHouse](/connectors/clickhouse) connector reads tables as Arrow, with
filter pushdown, and Iceberg tables in a
[REST catalog](/connectors/iceberg#rest-catalog) take `INSERT` when it is
turned on, and `CREATE TABLE AS` since v0.3.8. v0.3.9 adds read-only
connectors for [Delta Lake](/connectors/delta),
[SQL Server](/connectors/sqlserver) and [Kafka](/connectors/kafka), and the
MySQL connector also reads MariaDB, StarRocks and Doris. v0.3.10 adds
[MongoDB](/connectors/mongodb), and
[Elasticsearch and OpenSearch](/connectors/elasticsearch), and v0.3.11
[Oracle](/connectors/oracle) and [Hudi](/connectors/hudi).

## Path to production — v0.1.6 to v0.2.x

Running scenario 1 for real exposed gaps the milestones had not listed:

- **Concurrency** — a soak test under concurrent SF10 load, and the exchange
  and cancellation races it found.
- **Authorization** — per-user read rules on catalogs, schemas and tables in
  Trino's file-based format; hidden objects stay invisible in metadata.
  [Access Control](/guide/access-control)
- **Real clients in CI** — psycopg2, psycopg 3, `trino-python-client`,
  SQLAlchemy (Superset's path), dbt-trino and dbt-postgres against a live
  cluster on every PR; arrays and SQLAlchemy reflection over pgwire; a
  Metabase run replayed in CI. The `trino` CLI and Trino JDBC connect over
  Trino's REST protocol. [Client Compatibility](/guide/clients)
- **Headless operation (v0.2.0)** — every operation a person does is a
  versioned HTTP API, and the same operations are MCP tools on `/mcp`, with
  API tokens or OAuth, write privileges and an audit log. An agent with a URL
  and a credential can run the cluster; that scenario runs on kind in CI.
  [HTTP API](/guide/http-api) · [MCP Server](/guide/mcp)
- **TPC-DS (v0.2.1)** — all 103 queries run as written and are cell-identical
  to Trino at SF1. [Performance → TPC-DS](/guide/performance#tpc-ds)
- **A [production checklist](/guide/production-checklist)** to walk before
  sharing a cluster.

## v0.3.x — The engine everywhere

v0.2 made Arneb a server a team can run. Every way of using it still began
with "run a server, then connect". v0.3 removes that step, around three
scenarios: a laptop analyst, an agent on a laptop, and code.

| Release | What shipped |
|---|---|
| **v0.3.0** | `arneb-engine`: the one query pipeline, with no network dependency, shared by every entry point. The **`arneb` crate**: embed the engine in a Rust program. **Query files directly** with `read_parquet`, `read_csv` and `FROM 'path'`. A subcommand CLI. DDL and DML executed in the engine. |
| **v0.3.1** | `read_json` and `union_by_name`. **`COPY (query) TO`** for Parquet, CSV and JSON. **`arneb sql`**: a REPL and script runner with streamed output. **`arneb mcp`**: MCP over stdio, locally on files under the paths you give it or relayed to a cluster, with token-efficient results and `profile_table`. A **Claude Code plugin**. |
| **v0.3.2** | The **`arneb` Python package**: the embedded engine in a Python process, and the same calls against a server over `/api/v2`, with `.to_arrow()`, `.df()`, `.pl()` and DB-API 2.0 (build it from a checkout until it is on PyPI). The MySQL connector and PostgreSQL join pushdown. |
| **v0.3.3** | An engine release. An aggregate over several partitions spills instead of failing when memory runs short, and more of a query's memory is counted against the pool. Sorted streams merge through a loser tree. PostgreSQL TopN on expressions; SQLAlchemy 2.0 reflection over pgwire; `ABS`, `CEIL`, `FLOOR` and `ROUND` keep their argument's type, and `SUBSTRING` takes zero and negative positions, as in Trino. |
| **v0.3.4** | **`arneb sql --server`**: the same REPL against a cluster over `/api/v2`, with Ctrl-C cancelling on the server, and **`arneb login`** to save an API token in a profile. **MCP resources and prompts**: catalogs, schemas and tables to browse as `arneb://` resources, and prompts to explore a dataset or explain a slow query. Under a per-query memory limit, sorts, joins of every type and window functions spill instead of failing, and Parquet scans wait for room. A deep `UNION ALL` no longer overflows the stack. SQLAlchemy 1.4 reflection over pgwire. |
| **v0.3.5** | **`arneb admin`**: the manage routes from a terminal, each write previewed by the server's dry run before it applies. An **OpenAPI 3.1 document** of every `/api/v2` route at `/api/v2/openapi.json`, kept in sync with the router by tests. **Guardrails for agents**: statements on `/api/v2` and `/mcp` can run read-only, are refused before they run when their tables are estimated to exceed a scan-byte budget, and carry tags (`agent=…`) shown in `system.runtime.queries`. `UNION`, `INTERSECT` and `EXCEPT` compare rows by value, so `NULL` no longer equals `''`, and stream instead of collecting both inputs (TPC-DS q14a, q14b and q75 about 25–30% faster at SF30). Grace join pass 2 and a spilling aggregate's merge give the thread back, and standalone and embedded plans avoid building a hash table on the fact table (TPC-H q05). |
| **v0.3.6** | **Databases on disk**: `Connection::open(dir)`, `arneb.connect(database=dir)` and `arneb sql --db DIR` keep tables in a directory of Parquet files plus a manifest. **Install without a toolchain**: prebuilt binaries for macOS and Linux, an install script, Homebrew and `cargo binstall`; the Helm chart on GHCR. A **TypeScript client**, and the Python remote client, checked against the OpenAPI document. MySQL join pushdown, off by default. **Correctness**: seven fixes for queries that returned wrong values without an error, among them a Parquet query that uses every column in another order than the file's ([upgrade notes](/guide/install#upgrading-to-v0-3-6)). Set operations and batches between operators count against the memory limit. `AVG` over `DECIMAL` is split across workers (TPC-DS q09 44 s to 30 s at SF30), and nodes exchange 1 MiB HTTP/2 frames (TPC-H q18 26% faster at SF30). |
| **v0.3.7** | **Iceberg REST catalogs**, with v2 delete files, file pruning and, off by default, `INSERT`. A read-only **ClickHouse** connector. A read-only **Arrow Flight SQL** endpoint for ADBC and JDBC, off by default. **SQL**: `CREATE VIEW`, `GROUP BY CUBE` and `GROUPING SETS`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE` and `NTILE`, `FILTER (WHERE ...)` on aggregates, JSON functions and `approx_distinct`. **For agents**: read-only API tokens, an audit record of each statement, and query tags from pgwire and Trino clients too. **Correctness**: Hive Parquet columns matched by name, INT96 dates, `VARCHAR(n)` casts, `-0.0` and `NaN` ([upgrade notes](/guide/install#upgrading-to-v0-3-7)). `DISTINCT` aggregates and set operations spill, and `ORDER BY ... LIMIT` keeps only its best rows. At SF30, TPC-DS q95 went from 33 s to 10 s and q93 from 21 s to 9 s. `.deb`, `.rpm` and Python wheels on each release. |
| **v0.3.8** | **Iceberg**: `CREATE TABLE AS` in REST catalogs, off by default like `INSERT`, and scans that skip whole manifests by their partition summaries. **Files**: Parquet columns of types SQL does not have (unsigned integers, `large_string`, a pandas `category`) are read, and CSV codes such as `01234` keep their zeros. **`arneb mcp --db`** gives an agent a database on disk. `arneb sql`, `arneb mcp` and the `arneb` crate build and run on **Windows**. Scalar subqueries work in every expression. **Correctness**: `INSERT` and array casts convert values as `CAST` does, text that is no number is an error instead of `NULL`, and `CREATE TABLE` refuses the clauses it used to ignore ([upgrade notes](/guide/install#upgrading-to-v0-3-8)). |
| **v0.3.9** | **Connectors**, all read-only: Delta Lake by path or in a Hive Metastore, SQL Server, Kafka, and MariaDB, StarRocks and Doris through the MySQL connector. ClickHouse takes aggregates, and PostgreSQL and MySQL connections can be encrypted. **Arrays, maps and structs** in Hive and Iceberg tables: `addr.city`, `attrs['key']`, `UNNEST` in `FROM`, and Trino's array and map functions. **Iceberg**: `FOR VERSION AS OF` and `FOR TIMESTAMP AS OF`, and in REST catalogs `INSERT` into partitioned tables, `CREATE TABLE`, `DROP TABLE` and files written by the workers. **SQL**: `ROWS` frames with any start and end, `max_by`, `approx_percentile`, `listagg`, `IS DISTINCT FROM`, and `VARBINARY` keys. **Correctness**: clauses that used to be ignored are errors ([upgrade notes](/guide/install#upgrading-to-v0-3-9)). A cluster runs equal parts of a query once: at SF30, TPC-DS q47 went from 44 s to 18 s, and all 103 queries from 1,540 s to 1,348 s. |
| **v0.3.10** | **Connectors**, read-only: MongoDB, and Elasticsearch and OpenSearch, which also take aggregates and `ORDER BY ... LIMIT`. Kafka decodes Avro and Protobuf messages with a schema registry. `read_delta()` reads a Delta Lake table by path, and Delta tables list their arrays, maps and structs. **Iceberg**: `INSERT` into the tables of a Hive Metastore, off by default, next to Trino and Spark; snapshots, history and refs as metadata tables (`"t$snapshots"`). **SQL**: `typeof`, `to_hex` and the other `VARBINARY` conversions, bytes as query parameters, and column types for `read_csv`. **Failure**: the coordinator looks for the lost worker behind a lost reader, and spill files of killed processes are removed. **Correctness**: string functions count bytes on `VARBINARY`, and text parameters keep doubled quotes ([upgrade notes](/guide/install#upgrading-to-v0-3-10)). `RIGHT` and `FULL` joins read only the columns that the query uses: at SF30, five such joins took between a half and a tenth of the time. |
| **v0.3.11** | **Connectors**, read-only: Oracle, without an Oracle client, and copy-on-write Hudi tables by path or in a Hive Metastore. ClickHouse takes `ORDER BY ... LIMIT`. **SQL**: `WITH RECURSIVE`, `nth_value`, `percent_rank`, `cume_dist`, `array_agg(DISTINCT ...)` and `VALUES 1, 2`. **Iceberg**: deletion vectors and default values of format v3 tables, and writes that encode the columns in parallel (60 million rows of `lineitem` in 20 s instead of 38 s on 4 cores). **Databases on disk** merge the files of many small `INSERT`s and keep registered files. **Correctness**: an `INSERT` into an Iceberg table that Trino created without locks is no longer lost when Trino writes at the same time ([upgrade notes](/guide/install#upgrading-to-v0-3-11)). |

```bash
arneb sql 'data/*.parquet' zones.csv            # laptop analyst
claude mcp add arneb -- arneb mcp --read-only ./data   # agent on a laptop
```

```rust
let conn = arneb::Connection::open_in_memory()?;  // code
let result = conn.sql("SELECT count(*) FROM 'data/*.parquet'").await?;
```

[SQL from the Command Line](/guide/sql-cli) ·
[Reading Files](/sql/files) · [Embedding in Rust](/guide/embedding) ·
[MCP Server](/guide/mcp) · [Python](/guide/python) ·
[Admin from the Command Line](/guide/admin-cli)

Next: [what is left on the roadmap](/story/roadmap).
