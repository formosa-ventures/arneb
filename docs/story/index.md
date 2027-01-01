# The Story of Arneb

Arneb began with one question: **what would Trino look like without the JVM?**
Trino lets people query data where it lives, across object stores and
databases, with one SQL dialect. Arneb set out to do the same in Rust, with
Apache Arrow as its only data format, and to prove at every step that it
returns the same answers as Trino.

It got there in three phases. Each one ends with something you can run, and
each one is the foundation of the next.

| | Goal | What it delivered | How it was proven |
|---|---|---|---|
| [**Phase 1**](/story/phase-1) — one node | A correct SQL engine in one process | Parser, planner, Arrow executor, file connectors, PostgreSQL wire protocol | `psql` queries Parquet and CSV files |
| [**Phase 2**](/story/phase-2) — many nodes | Distribute it, finish the SQL, beat Trino | Streaming execution, Flight RPC, coordinator and workers, a full SQL surface | TPC-H 22/22 cell-identical to Trino; 2.3× faster at a seventh of the memory |
| [**Phase 3**](/story/phase-3) — a team, and beyond | Make it safe to share, federate it, put it everywhere | Limits, security, PostgreSQL and MySQL federation, failure handling, Kubernetes, an agent API, the embedded engine, `arneb sql`, `arneb mcp` | TPC-H 22/22 across PostgreSQL or MySQL + Hive; TPC-DS 103/103; agents query files with no server |

## Timeline

| When | Milestone |
|---|---|
| March 2026 | **Phase 1.** The first commit (2026-03-01) and the eight Phase 1 changes: a single-node engine behind the PostgreSQL wire protocol. |
| March 2026 | **Phase 2 and 2.5.** Flight RPC and the coordinator/worker split; then SQL completeness — subqueries, window functions, set operations, 90 functions, prepared statements, `pg_catalog`, the Web UI. |
| April – October 2026 | **From correct to fast.** All 22 TPC-H queries made cell-identical to Trino, then multi-core execution, exchange backpressure, join reordering, dynamic filters and memory accounting until Arneb was faster than Trino on all 22. |
| 2026-10-10 | **v0.1.1**, the first tagged release. |
| 2026-10-16 | **Phase 3 planned**: four milestones, two scenarios that must actually run. |
| October 2026 | **v0.1.2 – v0.1.8.** Admission control, TLS and passwords, the PostgreSQL connector, cross-source joins, fail-clean workers, metrics, Helm, access control, query retry. |
| 2026-11-07 | **v0.2.0 — headless.** Every operation as an HTTP API and as MCP tools. |
| November 2026 | **v0.2.1 – v0.2.4.** TPC-DS 103/103, arrays, BI clients, PostgreSQL aggregate and TopN pushdown, planner and spill performance. |
| 2026-12-04 | **v0.3.0 — the engine everywhere.** `arneb-engine`, the embeddable `arneb` crate, `read_parquet` / `read_csv` / `FROM 'path'`. |
| December 2026 | **v0.3.1.** `read_json`, `union_by_name`, `COPY ... TO`, `arneb sql`, `arneb mcp` over stdio, the Claude Code plugin. |
| 2026-12-07 | **v0.3.2.** The Python package, the MySQL connector, PostgreSQL join pushdown. |
| December 2026 | **v0.3.3.** Aggregate spill on several partitions, more memory counted against the pool, a loser-tree merge, PostgreSQL TopN on expressions, SQLAlchemy 2.0 reflection. |
| 2026-12-15 | **v0.3.4.** `arneb sql --server` and `arneb login`, MCP resources and prompts, and sorts, joins and window functions that spill under a per-query limit. |
| 2026-12-20 | **v0.3.5.** `arneb admin`, an OpenAPI 3.1 document for `/api/v2`, guardrails for agent statements (read-only, scan-byte budget, query tags), and set operations that compare rows by value. |
| 2026-12-26 | **v0.3.6.** Databases on disk, prebuilt binaries and a Helm chart on GHCR, a typed TypeScript client, MySQL join pushdown, and a round of fixes for wrong results. |
| 2026-12-28 | **v0.3.7.** Iceberg REST catalogs with `INSERT`, a ClickHouse connector, an Arrow Flight SQL endpoint, views, `CUBE`, `GROUPING SETS` and `LAG`/`LEAD`, read-only API tokens, and more fixes for wrong results. |
| 2026-12-29 | **v0.3.8.** `CREATE TABLE AS` in Iceberg REST catalogs, more Parquet column types, `arneb mcp` over a database on disk, the embedded engine on Windows, and errors where a value or a clause used to be lost without a message. |
| 2026-12-31 | **v0.3.9.** Delta Lake, SQL Server, Kafka, MariaDB, StarRocks and Doris; array, map and struct columns with `UNNEST`; Iceberg time travel and partitioned writes; and errors for the clauses that used to be ignored. |
| 2027-01-01 | **v0.3.10.** MongoDB, Elasticsearch and OpenSearch; Avro and Protobuf messages in Kafka; `INSERT` into the Iceberg tables of a Hive Metastore; bytes as query parameters; and `RIGHT` and `FULL` joins that read only the columns they need. |
| January 2027 | **v0.3.11.** Oracle and Hudi, recursive queries, the rest of Trino's ranking functions, deletion vectors and default values of Iceberg v3, and a fix for rows lost when Trino writes the same Iceberg table. |

## Three principles that never changed

1. **Same answers as Trino.** Correctness is a gate, not a hope. Every TPC-H
   and TPC-DS query is compared cell by cell against Trino, and a release that
   breaks one does not ship.
2. **Arrow all the way down.** Every intermediate result is an Arrow
   `RecordBatch`, streamed asynchronously. No row-by-row path, no JVM, no
   garbage collector.
3. **One engine, many doors.** pgwire, the Trino REST protocol, the HTTP API,
   MCP, the CLI and the embedded crate all call the same pipeline. A fix in
   the engine reaches every one of them.

Read on: [Phase 1 — a SQL engine on one node](/story/phase-1).
