# Arneb

[![Latest release](https://img.shields.io/github/v/release/formosa-ventures/arneb?sort=semver)](https://github.com/formosa-ventures/arneb/releases/latest)
[![CI](https://github.com/formosa-ventures/arneb/actions/workflows/ci.yml/badge.svg)](https://github.com/formosa-ventures/arneb/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](#license)
[![Docs](https://img.shields.io/badge/docs-arneb.io-blue)](https://arneb.io)
[![Rust 1.89+](https://img.shields.io/badge/rust-1.89%2B-orange?logo=rust)](https://arneb.io/guide/quickstart)
[![TPC-H 22/22 vs Trino](https://img.shields.io/badge/TPC--H-22%2F22%20vs%20Trino-brightgreen)](https://arneb.io/guide/performance)
[![TPC-DS 103/103 vs Trino](https://img.shields.io/badge/TPC--DS-103%2F103%20vs%20Trino-brightgreen)](https://arneb.io/guide/performance#tpc-ds)
[![SF10 vs Trino](https://img.shields.io/badge/SF10%20vs%20Trino-2.3%C3%97%20faster%20%C2%B7%200.14%C3%97%20memory-brightgreen)](https://arneb.io/guide/performance)

**Arneb is a SQL query engine written in Rust. It speaks Trino's SQL and
runs the same engine at four sizes: inside your program, as a command on
your laptop, as one server, or as a cluster that federates a data lake with
PostgreSQL, MySQL, ClickHouse, SQL Server, Oracle, Kafka, MongoDB and
Elasticsearch.**

It started as a single question: what would Trino look like without the JVM?
It got its answer in three phases.

| | Phase 1 — **one node** | Phase 2 — **many nodes** | Phase 3 — **a team, and beyond** |
|---|---|---|---|
| **Goal** | A correct SQL engine in one process | Distribute it, finish the SQL, beat Trino | Make it safe to share, federate it, put it everywhere |
| **Built** | Parser, planner, Arrow executor, file connectors, PostgreSQL wire protocol | Streaming execution, Flight RPC, coordinator/workers, joins, optimizer, 94 functions, subqueries, windows | Memory limits, auth, access control, PostgreSQL and MySQL federation, failure handling, Kubernetes, HTTP API + MCP, embedded crate, `arneb sql`, `arneb mcp` |
| **Proof** | `psql` runs queries over Parquet and CSV | TPC-H 22/22 cell-identical to Trino, faster on all 22, ~⅐ the memory | TPC-H 22/22 with dimensions in PostgreSQL or MySQL; TPC-DS 103/103; agents query files with no server |

The full story, phase by phase, is at **[arneb.io/story](https://arneb.io/story/)**.

## Contents

- [Try it in one minute](#try-it-in-one-minute)
- [Phase 1 — A SQL engine on one node](#phase-1--a-sql-engine-on-one-node)
- [Phase 2 — Distributed, complete, and faster than Trino](#phase-2--distributed-complete-and-faster-than-trino)
- [Phase 3 — Safe to share, federated, and everywhere](#phase-3--safe-to-share-federated-and-everywhere)
- [Running a server](#running-a-server)
- [Architecture](#architecture)
- [Releases](#releases) · [Development](#development) · [License](#license)

## Try it in one minute

Install a prebuilt binary (macOS and Linux, x86_64 and arm64; [Install](https://arneb.io/guide/install)):

```bash
curl -fsSL https://github.com/formosa-ventures/arneb/releases/latest/download/install.sh | sh
# or: brew install formosa-ventures/tap/arneb
# or: cargo binstall --git https://github.com/formosa-ventures/arneb arneb-server
# or, for a server: the .deb and .rpm packages on each release (see Install)
```

or build from source (`./target/release/arneb` below is then plain `arneb` with an installed binary):

```bash
git clone https://github.com/formosa-ventures/arneb.git && cd arneb
cargo build --release
```

**On your laptop, with no server and no config** ([SQL from the command line](https://arneb.io/guide/sql-cli)):

```bash
./target/release/arneb sql trips.parquet zones.csv          # REPL; both files are tables
./target/release/arneb sql -c "
  SELECT borough, count(*) AS trips
  FROM 'data/2026-*.parquet' t JOIN 'zones.csv' z ON t.zone = z.id
  GROUP BY 1 ORDER BY 2 DESC" --format markdown

./target/release/arneb sql -c "COPY (SELECT * FROM read_json('events/*.ndjson'))
                               TO 'events.parquet'"         # convert, filter, export
```

**As a server for any PostgreSQL or Trino client** ([Quickstart](https://arneb.io/guide/quickstart)):

```bash
./target/release/arneb serve --config arneb.toml
psql -h 127.0.0.1 -p 5432                                   # pgwire
trino --server http://127.0.0.1:8080                        # Trino REST protocol
open http://127.0.0.1:6432                                  # Web UI
```

**For an AI agent** ([MCP Server](https://arneb.io/guide/mcp)):

```bash
claude mcp add arneb -- arneb mcp --read-only ./data        # MCP over stdio, files only under ./data
# or install the Claude Code plugin (MCP server + a skill):
claude plugin marketplace add formosa-ventures/arneb && claude plugin install arneb@arneb
```

**Inside a Rust program** ([Embedding in Rust](https://arneb.io/guide/embedding)):

```rust
let conn = arneb::Connection::open_in_memory()?;
conn.register_parquet("trips", "data/trips.parquet").await?;
let result = conn.sql("SELECT vendor, count(*) FROM trips GROUP BY 1").await?;
```

**From Python** ([Python](https://arneb.io/guide/python); not on PyPI yet — `pip install ./python` builds it):

```python
import arneb
arneb.connect().sql("SELECT vendor, count(*) FROM 'trips.parquet' GROUP BY 1").df()   # also .to_arrow(), .pl(), DB-API
arneb.remote("https://coordinator:6432", token="arneb_…").sql("SELECT 1").fetchall()
```

## Phase 1 — A SQL engine on one node

*March 2026 · 8 changes: common foundation, SQL parsing, catalog system, query
planning, execution engine, connectors MVP, PostgreSQL wire protocol, server
integration.*

Phase 1 laid down the pieces every later phase builds on, and the design
choices that never changed:

- **Arrow-native.** Every intermediate result is an Apache Arrow
  `RecordBatch`. There is no row-by-row path anywhere in the engine.
- **One pipeline.** SQL → AST (sqlparser-rs) → `LogicalPlan` → optimizer →
  physical operators → an async stream of batches → the client. Every entry
  point added since — the Trino protocol, the HTTP API, MCP, the CLI, the
  embedded crate — calls the same pipeline.
- **Catalogs with three-part names.** `catalog.schema.table`, resolved through
  provider traits so that a new source is a new connector, not a new engine.
- **Connectors as traits.** In-memory tables, then CSV and Parquet files, each
  a `DataSource` with filter, projection and limit pushdown.
- **The PostgreSQL wire protocol.** `psql`, DBeaver, JDBC and psycopg2 connect
  with no special driver.

## Phase 2 — Distributed, complete, and faster than Trino

*Phase 2: 10 changes — async streaming execution, connector pushdown, hash
join, logical optimizer, plan fragmentation, query state machine, Flight RPC,
coordinator/worker split, distributed operators, TPC-H benchmark. Phase 2.5:
8 changes — ANSI expressions, scalar functions, subqueries, advanced DQL,
DDL/DML, coordinator Web UI, extended query protocol, pg_catalog metadata.*

**Distribution.** The optimizer's plan is cut into fragments; a coordinator
schedules them on workers that exchange Arrow over
[Arrow Flight](https://arrow.apache.org/docs/format/Flight.html). Large scans
are split across all workers; joins broadcast a small build side or
hash-partition both sides; semi/anti joins and final aggregates are
partitioned the same way; and the small side of a large semi/anti join
publishes its key set to the scans on the big side, so they drop rows before
they are shuffled.

**SQL completeness.** CTEs, `UNION`/`INTERSECT`/`EXCEPT`, window functions,
`IN`/`EXISTS`/scalar subqueries (correlated included), `GROUP BY ROLLUP` with
`GROUPING`, arrays, maps and structs with `UNNEST`, `CAST`/`TRY_CAST` with Trino's strictness, and
[115 scalar functions](https://arneb.io/sql/functions) with Trino's semantics.
Prepared statements over the extended query protocol and a queryable
`pg_catalog` let BI tools introspect it.

**The proof.** All 22 TPC-H queries return results **cell-identical to
Trino**, single-node and distributed. Then the work turned to speed, on the
same hardware as Trino, reading the same Parquet through the same Hive
Metastore:

| | Arneb vs Trino |
|---|---|
| **TPC-H SF10, warm** | **2.3× faster** (geomean), faster on **all 22** |
| **TPC-H SF10, peak memory** | **0.14×** on average — about a seventh — lower on all 22 |
| **TPC-H SF30, cold** | **4.6× faster** at **0.21×** the memory, faster on all 22 |
| **TPC-DS SF30, cold** | **6.7× faster** at **0.14×** the memory, faster on all 103 |
| **Idle cluster** | 0.07 GB vs Trino's 1.99 GB of committed heap |
| **Footprint** | One self-contained binary. No JVM, no heap tuning, no GC pauses |

![Arneb vs Trino, TPC-H SF30 cold: latency and peak memory per query](docs/public/perf/tpch-sf30-cold-2026-12-31.svg)

Per-query numbers, both protocols, the benchmark method and what is *not*
claimed are on the [Performance](https://arneb.io/guide/performance) page.
To reproduce:

```bash
docker compose -f docker-compose.yml -f docker/arneb-bench/docker-compose.bench.yml build
./benchmarks/tpch/scripts/run_benchmark.sh --scenario=sf10 --mode=both
python3 benchmarks/tpch/scripts/blast_radius_oracle.py --runs 2   # cell-diff vs Trino
```

## Phase 3 — Safe to share, federated, and everywhere

Phase 3 turned a fast engine into something a team can run, returned to the
project's purpose — federated queries — and then took the engine out of the
server. It was planned as two scenarios that had to actually run: *replace an
internal Trino cluster for a team of 5–10*, and *join a lakehouse with an OLTP
database in one statement*.

### M1 — Safe to share with a team

- **Memory accounting and spill.** Every node has a memory pool; joins,
  aggregations and sorts spill to disk to stay under it, and a query over its
  per-query limit fails cleanly (SQLSTATE `53200` /
  `EXCEEDED_LOCAL_MEMORY_LIMIT`) instead of taking the process down.
  Aggregates spill by default, whether their input is one partition or many;
  under a per-query limit, sorts, joins of every type and window functions
  spill too, and Parquet scans read fewer splits at once instead of failing.
- **Admission control.** A cap on running queries with a FIFO queue behind it,
  `statement_timeout`, and cancellation that reaches the workers.
- **Security.** TLS on pgwire and the Trino listener, SCRAM-SHA-256 and HTTP
  Basic password authentication against one user list, and a shared secret plus
  TLS between coordinator and workers.
- **Access control.** Per-user read rules on catalogs, schemas and tables in
  Trino's file-based format; hidden objects stay invisible in metadata.

### M2 — Federation

- **An RDBMS connector framework** (dialects, conservative filter translation,
  pooling, primary-key-range splits) and a **read-only PostgreSQL connector**
  on it, with filter, projection, limit and single-table aggregate pushdown,
  TopN pushdown on columns or expressions (`ORDER BY id + 1 LIMIT 10`), and
  joins between tables of one catalog.
- **Cross-source joins.** One statement joins PostgreSQL with Hive, Iceberg or
  file tables; join keys known only at run time reach PostgreSQL's `WHERE` as an
  `IN` list or a range. With dimensions in PostgreSQL and facts in Hive, TPC-H
  is still 22/22 cell-identical to Trino.
- **A read-only MySQL connector** on the same framework, with Trino's type
  mapping and collation-aware filter pushdown (string filters reach MySQL only
  where its collation compares exactly as Arneb does), plus aggregate and TopN
  pushdown and, off by default, joins between tables of one catalog. With
  dimensions in MySQL and facts in Hive, TPC-H is 22/22 cell-identical to Trino too.
  It also reads MariaDB, StarRocks and Doris.
- **A read-only ClickHouse connector** that reads tables as Arrow over HTTP,
  with filter, aggregate and TopN pushdown.
- **A read-only SQL Server connector** with Trino's type mapping, filter pushdown,
  parallel key-range reads and, where the database allows it, snapshot isolation.
- **A read-only Oracle connector** on Oracle's own Rust driver, so no Oracle client
  has to be installed, with filter pushdown and parallel key-range reads.
- **A read-only Kafka connector**: each topic is a table, read up to where it
  ends when the query is planned. With a schema registry, the fields of Avro and
  Protobuf messages are columns.
- **A read-only MongoDB connector**: columns come from a sample of the documents,
  and a value that does not fit its column is an error, never a silent NULL.
- **A read-only Elasticsearch and OpenSearch connector** that reads indices in
  parallel slices, with filter, aggregate and TopN pushdown.
- **The lakehouse.** Hive Metastore 4.x catalogs with Parquet, ORC and
  partitioned tables, and Apache Iceberg tables (Parquet, ORC and Avro files) in
  the same metastore through table redirection or in an Iceberg REST catalog.
  Both take `INSERT` when turned on, and a REST catalog also `CREATE TABLE` and
  `DROP TABLE`; earlier snapshots with `FOR VERSION AS OF` / `FOR TIMESTAMP AS
  OF`; read-only Delta Lake and copy-on-write Hudi tables; S3, GCS and Azure
  through one storage layer.

### M3 — Survives failure, observable, deployable

- **Failure handling.** A worker that crashes or stops heartbeating fails its
  queries at once with an error naming it; the rest of the cluster keeps
  serving. With `retry_policy = "query"`, a read-only query re-runs on the
  remaining workers.
- **Rolling upgrades.** Workers drain on SIGTERM and deregister; the
  coordinator refuses workers from another release.
- **Observability.** Prometheus `/metrics`, a slow-query log, a Grafana
  dashboard, and the query history as `system.runtime.queries`.
- **Kubernetes.** Multi-arch images on `ghcr.io/formosa-ventures/arneb` and a
  Helm chart published with each release
  (`oci://ghcr.io/formosa-ventures/charts/arneb`), checked on kind with TPC-H
  in CI.

### Path to production — clients, and a headless cluster

- **Real clients in CI.** psycopg2, psycopg 3, `trino-python-client`,
  SQLAlchemy (Superset's path), dbt-trino and dbt-postgres run against a live
  cluster on every PR; Metabase's statements are replayed. The `trino` CLI and
  Trino JDBC connect over Trino's REST protocol.
- **Headless operation (v0.2.0).** Every operation a person does is a
  versioned HTTP API (`/api/v2`), and the same operations are MCP tools on
  `/mcp`, with API tokens or OAuth. An agent given a URL and a credential can
  run the cluster.
- **TPC-DS.** All 103 queries run as written and are cell-identical to Trino
  at SF1 and SF30, and all of them take less time and memory there.
- A [production checklist](https://arneb.io/guide/production-checklist) for
  sharing a cluster.

### v0.3 — The engine everywhere

The last chapter of Phase 3 removes "first, run a server":

- **`arneb-engine`** — the query pipeline in its own crate, shared by every
  entry point, with no network dependency.
- **The `arneb` crate** — embed the engine in a Rust program: `Connection`,
  `sql()`, register Arrow batches, Parquet or CSV, prepared `$1` statements,
  memory limits with spill, file-path roots, and a `blocking` feature.
- **Databases on disk** — `Connection::open(dir)`, `arneb.connect(database=dir)`
  in Python and `arneb sql --db DIR` keep tables in a directory of Parquet
  files plus a manifest. Each statement commits as a whole.
- **Query files directly** — `read_parquet`, `read_csv`, `read_json`,
  `read_delta` (on a server) and
  `FROM 'path'`, local or on S3/GCS/Azure, with globs, `union_by_name`,
  row-group pruning and pushdown. **`COPY (query) TO`** writes Parquet, CSV
  and JSON.
- **`arneb sql`** — a REPL and scripting tool on the embedded engine, with
  streaming output as a table, CSV, TSV, JSON, NDJSON, markdown or Parquet.
  `arneb sql --server` runs the same REPL against a cluster over `/api/v2`,
  and `arneb login` saves an API token in a profile.
- **`arneb admin`** — the manage routes of `/api/v2` from a terminal:
  queries, workers, admission limits, access rules, users, tokens, catalogs,
  settings and the audit log. Every write shows the server's dry-run summary
  and asks first unless `--yes` is given; `--output json` for scripts.
- **`arneb mcp`** — MCP over stdio: an embedded engine limited to the paths you
  give it or a database on disk, or a relay to a remote cluster. Results come as JSON, CSV or
  markdown, with a column summary when truncated, plus a `profile_table` tool.
  Catalogs, schemas and tables are browsable MCP resources
  (`arneb://catalog/schema/table`), with prompts to explore a dataset or
  explain a slow query. A **Claude Code plugin** packages it with a skill.
- **The `arneb` Python package** — the embedded engine in a Python process,
  and the same calls against a server over `/api/v2`: `.to_arrow()`, `.df()`,
  `.pl()` and DB-API 2.0.
- **Guardrails for agents** — statements on `/api/v2` and `/mcp` can run
  read-only, under a scan-byte budget checked before they are admitted, with
  tags (`agent=…`) shown in `system.runtime.queries`, and recorded in the audit
  log. An API token can be read-only on every protocol.
- **Arrow Flight SQL** — a read-only endpoint for ADBC and Flight SQL JDBC, off
  by default.
- **An OpenAPI 3.1 document** of every `/api/v2` route at
  `/api/v2/openapi.json`. The Python remote client and a TypeScript client
  ([`clients/typescript`](clients/typescript), not on npm yet) are checked
  against it in CI.
- **Prebuilt binaries** for macOS and Linux with each release, through an
  install script, Homebrew or `cargo binstall`, `.deb` and `.rpm` packages, and
  Python wheels. On Windows, `arneb sql` and `arneb mcp` build from source.

What is left — publishing the Python package to PyPI and the TypeScript client
to npm — is on the [roadmap](https://arneb.io/story/roadmap).

## Running a server

`arneb serve` reads `arneb.toml`, `ARNEB_*` environment variables and CLI
flags, in increasing precedence ([Configuration](https://arneb.io/guide/configuration)):

```toml
bind_address = "127.0.0.1"
port = 5432                       # pgwire; Web UI + /metrics on port + 1000

[[tables]]
name = "lineitem"
path = "s3://my-bucket/tpch/lineitem/*.parquet"
format = "parquet"

[[catalogs]]                      # Hive Metastore; Iceberg tables redirect here
name = "datalake"
type = "hive"
metastore_uri = "127.0.0.1:9083"

[[catalogs]]                      # read-only PostgreSQL catalog
name = "crm"
type = "postgresql"
connection_url = "postgresql://db:5432/crm"
user = "reader"
password = "..."              # or ARNEB_CATALOG_CRM_PASSWORD

[trino]                           # Trino REST protocol (default: on, 8080)
port = 8080

[auth]                            # SCRAM on pgwire, Basic on the Trino listener
type = "password"
[[auth.users]]
name = "alice"
password_hash = "SCRAM-SHA-256$4096:..."   # arneb hash-password

[tls]
cert_path = "/etc/arneb/server.crt"
key_path  = "/etc/arneb/server.key"

[admission]
max_running_queries = 8
statement_timeout   = "5min"

[files]                           # read_parquet / FROM 'path' on a server
enabled = true
```

**A cluster** is one coordinator and any number of workers
([Distributed Mode](https://arneb.io/guide/distributed),
[Kubernetes](https://arneb.io/guide/kubernetes)):

```bash
arneb serve  --config arneb.toml --role coordinator    # SQL, Web UI, Flight on 9090
arneb worker --config worker.toml                      # Flight RPC only
```

```toml
# worker.toml — sees the same data as the coordinator
[cluster]
rpc_port = 9091
coordinator_address = "127.0.0.1:9090"
worker_id = "worker-1"
```

**A local lakehouse** — Hive Metastore, RustFS (S3), PostgreSQL and Trino for
comparison — comes up with docker compose:

```bash
docker compose up -d && docker compose run --rm tpch-seed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-hive.toml
psql -h 127.0.0.1 -p 5432 -c "SELECT count(*) FROM datalake.tpch.nation"
```

## Architecture

```
            arneb sql   arneb mcp   your Rust program          psql · JDBC · trino · dbt · BI · agents
                 \          |          /                                   |
                  `---- arneb (embedded) ----.              pgwire · Trino REST · /api/v2 · /mcp
                                             |                             |
                                       arneb-engine  <---------------  arneb serve
                   parse → plan → optimize → execute (Arrow streams)       |
                                             |                     coordinator ⇄ workers
                connectors: memory · files · S3/GCS/Azure · Hive/Iceberg · Delta · Hudi · PostgreSQL · MySQL · ClickHouse · SQL Server · Oracle · Kafka · MongoDB · Elasticsearch   (Arrow Flight)
```

```
crates/
├── common/          Shared types, error hierarchy, identifiers            Phase 1
├── sql-parser/      SQL → AST via sqlparser-rs                            Phase 1
├── catalog/         Catalog / schema / table provider traits              Phase 1
├── planner/         AST → LogicalPlan, optimizer, plan fragmenter         Phase 1–2
├── execution/       Physical operators, 115 scalar functions, spill        Phase 1–2
├── connectors/      Memory + file connectors, object stores, read_* files Phase 1, 3
├── protocol/        pgwire, pg_catalog, Trino REST protocol, agent API    Phase 1–3
├── scheduler/       Query state machine, node registry, admission         Phase 2–3
├── rpc/             Arrow Flight between coordinator and workers          Phase 2
├── hive/            Hive Metastore catalog (Parquet, ORC, partitions)     Phase 2–3
├── hive-metastore/  Thrift bindings for HMS 4.x                           Phase 2–3
├── iceberg/         Iceberg (HMS or REST catalog; writes with REST)       Phase 3
├── delta/           Read-only Delta Lake tables, by path or in HMS        Phase 3
├── hudi/            Read-only Hudi copy-on-write tables, by path or HMS    Phase 3
├── rdbms/           Remote-SQL connector framework                        Phase 3
├── postgresql/      Read-only PostgreSQL catalogs                         Phase 3
├── mysql/           Read-only MySQL catalogs                              Phase 3
├── clickhouse/      Read-only ClickHouse catalogs                         Phase 3
├── sqlserver/       Read-only SQL Server catalogs                         Phase 3
├── oracle/          Read-only Oracle catalogs                             Phase 3
├── kafka/           Read-only Kafka catalogs (topics as tables)           Phase 3
├── mongodb/         Read-only MongoDB catalogs (collections as tables)    Phase 3
├── elasticsearch/   Read-only Elasticsearch and OpenSearch catalogs       Phase 3
├── state/           Query history, runtime catalogs and settings          Phase 3
├── engine/          The one query pipeline every entry point shares       Phase 3 (v0.3)
├── arneb/           The embedding crate: no network listeners             Phase 3 (v0.3)
└── server/          The arneb binary: serve, worker, sql, mcp, Web UI     Phase 1–3
```

More in [Architecture](https://arneb.io/architecture/overview).

## Releases

The latest release is **v0.3.11** <!-- x-release-please-version --> — see the
[release notes](https://github.com/formosa-ventures/arneb/releases/latest) and
[`CHANGELOG.md`](CHANGELOG.md). Each release carries prebuilt `arneb`
binaries for macOS and Linux on x86_64 and arm64, with SHA-256 checksums
([Install](https://arneb.io/guide/install)). To build one from its tag:

```bash
git clone --branch v0.3.11 https://github.com/formosa-ventures/arneb.git  # x-release-please-version
cd arneb && cargo build --release
```

`main` moves faster than releases. How releases are cut is in
[Contributing → Releases](docs/contributing.md#releases).

## Development

```bash
cargo build                                   # all crates
cargo test                                    # all tests
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt -- --check
cd docs && pnpm install && pnpm docs:dev      # this documentation site
```

See [Contributing](docs/contributing.md).

## License

[Apache-2.0](LICENSE)
