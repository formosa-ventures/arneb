# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**Arneb** — A Trino alternative built in Rust. Distributed SQL query engine for federated queries across heterogeneous data sources.

**Status**: Phases 1, 2 and 2.5 complete; Phase 3 (production readiness + federation) and v0.3.x (embedded engine, CLI, agent layer) in progress. TPC-H 22/22 cell-identical to Trino at SF10 and SF30; TPC-DS 103/103 cell-identical at SF1 and SF30.

## Build & Development Commands

```bash
# Build
cargo build
cargo build --release

# Run tests
cargo test
cargo test -- --nocapture                # with stdout
cargo test <test_name>                   # single test

# Lint & format
cargo fmt -- --check                     # check formatting
cargo fmt                                # auto-format
cargo clippy -- -D warnings              # lint with warnings as errors

# Run the server (standalone — single process, default)
cargo run --bin arneb -- serve
cargo run --bin arneb -- serve --config path/to/config.toml

# SQL on the embedded engine: no server, no config (docs/guide/sql-cli.md)
cargo run --bin arneb -- sql data.parquet other.csv          # REPL with both files as tables
cargo run --bin arneb -- sql -c "SELECT 1" --format json     # run and exit (also -f FILE or stdin)
cargo run --bin arneb -- sql --server https://host:6432 --user alice   # same REPL on a server over /api/v2 (or ARNEB_TOKEN, --token-file, --ca-cert)
cargo run --bin arneb -- login --server https://host:6432 --user alice # mint an API token into ~/.config/arneb/config.toml (0600)
cargo run --bin arneb -- sql --profile default               # REPL on the profile's server with its stored token
cargo run --bin arneb -- mcp ./data                          # MCP over stdio on the embedded engine (read-only; --allow-write)
cargo run --bin arneb -- mcp --url https://host/mcp          # MCP over stdio relayed to a server (token in ARNEB_TOKEN)
cargo run --bin arneb -- admin --server http://127.0.0.1:6432 --user root workers ls   # manage a running server over /api/v2 (docs/guide/admin-cli.md)
cargo run --bin arneb -- admin admission set --max-running 4 --yes                    # writes dry-run first; --yes skips the prompt, --output json for scripts

# Run as coordinator + worker (distributed mode)
cargo run --bin arneb -- serve --config arneb.toml --port 5432 --role coordinator
cargo run --bin arneb -- worker --config worker.toml

# Run TPC-H benchmark
cd benchmarks/tpch && cargo run --release -- --engine arneb --port 5432

# Local Hive + S3 environment (HMS 4.2.0 + RustFS + Trino via docker-compose)
docker compose up -d                                        # start HMS + RustFS + Trino
docker compose run --rm tpch-seed                           # seed TPC-H SF1 data
docker compose run --rm iceberg-seed                        # seed Iceberg tables (<hive catalog>.ice.*)
docker compose up -d iceberg-rest && docker compose run --rm iceberg-rest-seed  # the same tables in an Iceberg REST catalog on :8181
docker compose up -d postgres                               # PostgreSQL on :5433 for the postgresql connector
docker compose run --rm pg-tpch-seed                        # TPC-H dims into postgresql.tpch_mixed (mixed layout; same TPCH_SF as tpch-seed)
cargo run --bin arneb -- serve --config benchmarks/tpch/tpch-hive.toml  # start Arneb with hive catalog
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed.toml  # hive facts + postgresql dims (queries-mixed/)
docker compose up -d mysql                                  # MySQL 8.4 on :3307 for the mysql connector
docker compose run --rm mysql-tpch-seed                     # TPC-H dims into mysql.tpch_mixed (utf8mb4_0900_bin)
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-mysql.toml  # hive facts + mysql dims (queries-mixed-mysql/)
docker compose up -d clickhouse                             # ClickHouse 26.8 on :8124 (HTTP) for the clickhouse connector
docker compose run --rm clickhouse-tpch-seed                # TPC-H dims into clickhouse.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-clickhouse.toml  # hive facts + clickhouse dims (queries-mixed-clickhouse/)
docker compose up -d sqlserver                              # SQL Server 2022 (amd64 image) on :1434 for the sqlserver connector
docker compose run --rm sqlserver-tpch-seed                 # TPC-H dims into sqlserver.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-sqlserver.toml  # hive facts + sqlserver dims (queries-mixed-sqlserver/)
docker compose up -d --wait oracle                          # Oracle Database Free 23.26 on :1522 for the oracle connector
docker compose run --rm oracle-tpch-seed                    # TPC-H dims into oracle.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-oracle.toml  # hive facts + oracle dims (queries-mixed-oracle/)
docker compose up -d --wait kafka                           # Kafka 4.4 on :9094 (SASL :9095, SASL+TLS :9096) for the kafka connector
docker compose up -d --wait schema-registry                 # Confluent schema registry on :8085 for its Avro topics
docker compose up -d --wait mongodb                         # MongoDB 8.0 on :27018 (arneb / arneb-dev), empty, for the mongodb connector
docker compose up -d elasticsearch opensearch              # Elasticsearch 9.2 on :9200 (elastic / arneb-dev), OpenSearch 3.4 on :9201, both empty
psql -h 127.0.0.1 -p 5432 -c "SELECT COUNT(*) FROM datalake.tpch.nation;"
docker compose --profile '*' down                           # tear down (a plain `down` leaves servers with a profile, such as mysql, running)
./scripts/test-connector.sh mysql                           # a connector's live tests: starts its server, runs them, removes it (--keep to leave it up)
```

### Build artifact housekeeping

`target/` grows unbounded — cargo never GCs `target/debug/deps` (old hash-versioned `.rlib`s + test binaries), and `target/debug/incremental` is an unbounded cache. One long session pushed it to ~290 GB. Two guards are in place:

- **`.cargo/config.toml` sets `incremental = false`** — removes the `incremental/` half at the source (release builds + docker already disable it; only local debug rebuilds are slightly slower).
- **`scripts/target-housekeeping.sh`** — reports size with a verdict (🟢 <40 GB · 🟡 ≥40 GB · 🔴 ≥80 GB). Run `--sweep` (`cargo sweep --time 3`, keeps the last 3 days: one busy day of builds can add tens of GB) at 🟡, or `--clean` (`cargo clean`) at 🔴. Requires `cargo install cargo-sweep` (one-time).

**For Claude Code:** at the start of a build-heavy session, run `./scripts/target-housekeeping.sh`; if it reports 🟡 or 🔴, run `./scripts/target-housekeeping.sh --sweep` before doing more builds. No cron/launchd — this report-then-sweep is the whole "when to clean" process.

### Performance validation workflow (local-first; remote SF30 = numbers only)

Perf/profiling work is validated in tiers. **Never burn an expensive remote SF30 cycle to discover broken plumbing or a correctness bug that a cheaper local tier would have caught.** Walk the tiers in order; only escalate when the current tier genuinely cannot answer the question.

- **Tier 1 — local `cargo` (correctness + gate logic).** Compile + unit/integration tests. Prove the change is byte-identical / the gate toggles the right path / end-to-end-correct via `cargo test` (drive both code paths directly so the test is env-independent). No host, seconds.
- **Tier 2 — local SF1/SF10 distributed (measurement plumbing).** Bring up the local distributed stack (coordinator + 2 workers) and confirm any *new* profiling / logging / metric actually **emits AND is captured** — RUST_LOG target string, the grep/parse harness, the field name — and that distributed results stay correct, BEFORE trusting it on the remote. This is mandatory for any new `tracing` event/target (past sessions wasted remote cycles on `WindowExec=0` / `split_ms`-style capture artifacts: wrong target, `--since` window, `grep -c` short-circuit). Skip Tier 2 ONLY when the code path genuinely cannot be triggered at SF1/SF10 (e.g. a spill/OOM path that needs SF30 volume) — and state that reason explicitly.
- **Tier 3 — remote SF30 (a dedicated benchmark host): final performance numbers ONLY.** latency/memory ratios vs Trino + full-22 cell-diff. Reserved for the representative numbers because (a) the perf bottleneck only manifests at SF30 scale (at SF≤10 arneb already wins) and (b) the remote build+run cycle is expensive. It is not for finding bugs or broken instrumentation — those are Tier 1/2.

**For Claude Code:** before any remote SF30 run for a new lever, confirm Tier 1 (always) and Tier 2 (plumbing, unless justified-skipped) are green. State which tier each claim rests on.

### Server Configuration

The server loads config from `arneb.toml` (if present), env vars, and CLI args. Precedence: CLI > env > file > defaults.

```toml
bind_address = "127.0.0.1"
port = 5432

[[tables]]
name = "lineitem"
path = "/data/lineitem.parquet"
format = "parquet"

# Remote tables (S3, GCS, Azure)
[[tables]]
name = "events"
path = "s3://my-bucket/data/events.parquet"
format = "parquet"

# Global storage configuration (optional)
[storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"  # MinIO/LocalStack; omit for real AWS
allow_http = true
# access_key_id and secret_access_key are optional — if omitted,
# AmazonS3Builder::from_env() picks up AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY.
# Precedence: config file > env var > IAM role / instance profile.
# access_key_id = "s3admin"
# secret_access_key = "s3adminsecret"

# [storage.gcs]
# service_account_path = "/path/to/sa.json"

# Hive Metastore catalog — HMS 4.x supported via crates/hive-metastore
[[catalogs]]
name = "datalake"
type = "hive"
metastore_uri = "127.0.0.1:9083"   # host:port, no scheme
default_schema = "default"
# Iceberg tables in this HMS (table_type=ICEBERG) are read through the same
# catalog via table redirection (current snapshot); `writes_enabled = true`
# allows INSERT into them.

# Per-catalog storage override (merges with global [storage])
[catalogs.storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"
allow_http = true
```

See `benchmarks/tpch/tpch-hive.toml` for a Hive-backed benchmark config.

**Ports**:
- Coordinator/Standalone: pgwire (configured port), Trino client REST protocol (`[trino] port`, default 8080; `ARNEB_TRINO_PORT` / `--trino-port`, disable with `--no-trino`), Web UI + Prometheus `/metrics` (port + 1000), Flight RPC (9090)
- Worker: Flight RPC only (no pgwire, no Trino HTTP, no Web UI)
- The Trino listener's bind failure is non-fatal (logged; pgwire keeps serving) — `docker compose up` publishes the bundled Trino on 8080, so use `--trino-port` when both run locally. See `docs/guide/trino-clients.md`.

**Roles**:
- `standalone` (default) — single process, all-in-one
- `coordinator` — accepts SQL, plans queries, dispatches tasks to workers via Flight RPC
- `worker` — receives tasks from coordinator, executes plan fragments, serves data via Flight RPC

**Diagnostic flags**:
- `--profile` — emit one `arneb::profile`-target tracing event per operator on stream termination (op name, partition, elapsed ms, rows, retained bytes, batch count). Use to narrow down per-stage costs after `EXPLAIN ANALYZE` flags a suspect operator. Equivalent to setting `RUST_LOG=arneb::profile=info`; the two compose, so other `RUST_LOG` directives keep working.

**Worker config** (no `port` needed — worker has no pgwire):
```toml
bind_address = "127.0.0.1"

[[tables]]
name = "lineitem"
path = "/data/lineitem.parquet"
format = "parquet"

[cluster]
rpc_port = 9091
coordinator_address = "127.0.0.1:9090"
worker_id = "worker-1"
```

Connect with any PostgreSQL client: `psql -h 127.0.0.1 -p 5432`

## Architecture

### Core Crates (workspace layout)

```
crates/
├── common/        # Shared types (DataType, ScalarValue, ColumnInfo, TableReference),
│                  # error hierarchy (ArnebError), identifiers (QueryId, StageId, TaskId)
├── sql-parser/    # SQL → AST via sqlparser-rs. Supports SELECT, DDL/DML, CASE,
│                  # CTEs, set operations, window functions, subqueries
├── catalog/       # CatalogProvider/SchemaProvider/TableProvider traits,
│                  # in-memory impls, CatalogManager (3-part table resolution)
├── planner/       # AST → LogicalPlan, QueryPlanner, LogicalOptimizer,
│                  # PlanFragmenter for distributed execution
├── execution/     # Physical operators (scan, filter, project, join, aggregate,
│                  # sort, limit, semi-join, set ops, window, explain),
│                  # ScalarFunction trait + 148 built-in functions,
│                  # DataSource trait, ExecutionContext
├── connectors/    # ConnectorFactory/ConnectorRegistry/DDLProvider traits,
│                  # memory + file (CSV/Parquet) connectors,
│                  # StorageRegistry (S3/GCS/Azure/local object store abstraction)
├── hive/          # Hive Metastore catalog provider + HiveDataSource,
│                  # HMS Thrift client wrapper (HMS 4.x via _req API),
│                  # HiveConnectorFactory wired through StorageRegistry.
│                  # Parquet + ORC (orc-rust, git-pinned until orc-rust#91
│                  # ships), partitions (values + locations) from HMS, ACID rejected.
├── iceberg/       # Iceberg reader and writer (`writes_enabled`); hive catalogs redirect
│                  # table_type=ICEBERG tables here; `type = "iceberg"` is a REST
│                  # catalog (rest.rs, rest_catalog.rs). Metadata JSON (v1/v2),
│                  # manifest list/manifests (Avro via apache-avro), field-ID
│                  # column resolution over the shared connectors::parquet_scan.
│                  # Delete files and v3 deletion vectors applied in the scan (deletes.rs).
│                  # See docs/connectors/iceberg.md.
├── delta/         # Read-only Delta Lake tables, by path (`[[tables]] format = "delta"`) and
│                  # in a hive catalog's metastore (`DeltaTables`):
│                  # `delta_kernel` reads the log (snapshot.rs), the shared Parquet scan the
│                  # files (datasource.rs). The version travels in the plan. `delta_kernel` is
│                  # pinned: from 0.31 it needs a newer Rust than `rust-version`.
├── hudi/          # Read-only Hudi copy-on-write tables by path (`[[tables]] format = "hudi"`) and in a
│                  # hive catalog's metastore (`HudiTables`):
│                  # own reader of `hoodie.properties` and the timeline (timeline.rs, commit.rs);
│                  # the files of completed commits are listed, not taken from the metadata table
│                  # (snapshot.rs). The last commit, those still pending and a fingerprint of the
│                  # files travel in the plan. Merge-on-read tables are refused.
├── rdbms/         # Remote-SQL connector framework: Dialect trait, conservative
│                  # PlanExpr→SQL filter translation (unsafe conjuncts stay
│                  # local), SELECT building, PK-range SplitPlan carried in
│                  # TableScan properties so every node agrees on partitions.
├── postgresql/    # Read-only PostgreSQL catalog (`type = "postgresql"`) on
│                  # arneb-rdbms: pg_catalog discovery, type mapping, binary
│                  # COPY → Arrow decoder, deadpool pool. Live tests need
│                  # ARNEB_TEST_POSTGRES_URL (docker compose up -d postgres).
├── mysql/         # Read-only MySQL catalog (`type = "mysql"`) on arneb-rdbms:
│                  # databases as schemas via information_schema, Trino type
│                  # mapping, collation-aware MysqlDialect (strings pushed only
│                  # under *_bin NO PAD), mysql_async binary protocol → Arrow.
│                  # Aggregate, TopN and same-catalog join pushdown (pushdown.rs).
│                  # MariaDB, StarRocks and Doris too, told apart at connect (product.rs).
│                  # Live tests need ARNEB_TEST_MYSQL_URL (docker compose up -d mysql).
├── clickhouse/    # Read-only ClickHouse catalog (`type = "clickhouse"`) on arneb-rdbms:
│                  # HTTP interface with FORMAT ArrowStream (decode.rs accepts only a
│                  # stream with its end marker), type mapping from system.columns,
│                  # projection/filter/aggregate/TopN pushdown, one stream per table.
│                  # Live tests need ARNEB_TEST_CLICKHOUSE_URL (docker compose up -d clickhouse).
├── sqlserver/     # Read-only SQL Server catalog (`type = "sqlserver"`, one database) on
│                  # arneb-rdbms: TDS through `tiberius`, discovery from `sys.*`, filters
│                  # pushed with typed literals (no strings), PK splits, SNAPSHOT
│                  # isolation if the database allows it. Live tests need
│                  # ARNEB_TEST_SQLSERVER_URL (docker compose up -d sqlserver).
├── oracle/        # Read-only Oracle catalog (`type = "oracle"`, one service) on arneb-rdbms:
│                  # Oracle's own pure-Rust driver (`oracledb`, a beta, pinned), which
│                  # blocks, so its calls run on threads of their own (client.rs) and a
│                  # cancelled statement ends in the background. Times are selected as
│                  # text (decode.rs). Names stored in upper case are shown in lower case.
│                  # Live tests need ARNEB_TEST_ORACLE_URL (docker compose up -d oracle).
├── kafka/         # Read-only Kafka catalog (`type = "kafka"`), each topic a table with
│                  # Trino's `_message`, `_partition_offset`, ... columns. Own client over the
│                  # message encodings of `kafka-protocol` (client.rs); offset ranges are fixed
│                  # at planning and carried in the plan (split.rs); committed messages only
│                  # (records.rs). With a schema registry (registry.rs), the fields of Avro
│                  # (avro.rs, own decoder) and Protobuf (proto.rs, `protox` for the schema) messages
│                  # are columns; the latest schemas travel in the plan (decode.rs).
│                  # Live tests need ARNEB_TEST_KAFKA_URL and ARNEB_TEST_SCHEMA_REGISTRY_URL
│                  # (docker compose up -d kafka schema-registry).
├── mongodb/       # Read-only MongoDB catalog (`type = "mongodb"`): columns from a sample of the
│                  # documents or from Trino's `_schema` collection (schema.rs), a value that
│                  # does not fit is an error (decode.rs), filters as query documents that may
│                  # match too much but never too little (query.rs), `_id` ranges as partitions
│                  # (catalog.rs). Live tests need ARNEB_TEST_MONGODB_URL.
├── elasticsearch/ # Read-only Elasticsearch / OpenSearch catalog (`type = "elasticsearch"` or
│                  # `"opensearch"`): columns from index mappings (mapping.rs), filters as query
│                  # DSL that may match too much but never too little (query.rs), one sliced
│                  # scroll per partition (source.rs). Exact aggregates and TopN pushed, redone
│                  # in Arneb when the answer shows they were not exact (pushdown.rs). Live tests write
│                  # their own indices; need
│                  # ARNEB_TEST_ELASTICSEARCH_URL / ARNEB_TEST_OPENSEARCH_URL.
├── hive-metastore/# Auto-generated Thrift bindings from Hive 4.2.0 IDL via volo-build.
│                  # Rebuild with `cargo run -p hive-metastore-thrift-build` after
│                  # editing `thrift_idl/hive_metastore.thrift`.
├── engine/        # The query pipeline every entry point shares: parse → plan →
│                  # optimize → resolve scalar subqueries → execute locally or via
│                  # DistributedExecutor. No pgwire/axum/rmcp dependency (v0.3 E1).
├── arneb/         # Public embedding crate (v0.3 E2): Connection::open_in_memory,
│                  # sql(), register_batches/parquet/csv, prepared $N statements,
│                  # cancel(); `blocking` feature. Links no pgwire/axum/rmcp/Flight
│                  # (scripts/check-embedded-deps.sh; arneb-execution's `distributed`
│                  # feature gates the Flight ExchangeExec client).
├── protocol/      # PostgreSQL wire protocol v3 (Simple + Extended Query) via pgwire,
│                  # pg_catalog/information_schema metadata handler,
│                  # type encoding (Arrow → PG), error mapping, SET/SHOW handling;
│                  # trino/: Trino client REST protocol v1 (axum) — /v1/statement
│                  # paging/cancel, X-Trino-* sessions, SHOW/USE/PREPARE, virtual
│                  # information_schema + system.jdbc, Trino JSON type encoding
├── scheduler/     # QueryTracker (state machine), NodeRegistry (worker heartbeat),
│                  # ResourceGroupManager, NodeScheduler
├── spool/         # Exchange spool for task-level retry (#248, not wired in yet):
│                  # LZ4 Arrow IPC segments + `_manifest.json` commit per task
│                  # attempt on an object store, manifest-driven reader with
│                  # row/byte checks, cleanup by prefix
├── state/         # Durable coordinator state in one atomic JSON file (users, API
│                  # tokens, cordons, access rules, catalogs, settings) + audit log
├── rpc/           # Arrow Flight RPC server/client for distributed task execution,
│                  # heartbeat protocol, output buffer management
└── server/        # Main binary (arneb), CLI (clap), config loading,
                   # catalog/connector wiring, Web UI (axum + rust-embed),
                   # graceful shutdown, coordinator/worker startup.
                   # Hive/RustFS seeding handled by docker compose seed services.
```

### Key Data Flow

```
SQL String
  → Parser (sql-parser) → AST (Statement)
  → Planner (planner) → LogicalPlan
  → Optimizer → Optimized LogicalPlan
  → Metadata interception (pg_catalog, information_schema, SET/SHOW)
  → ExecutionContext (execution) → PhysicalPlan (Arc<dyn ExecutionPlan>)
  → execute() → SendableRecordBatchStream (async)
  → Protocol (protocol) → PostgreSQL wire format response
```

### Key Dependencies

- **Apache Arrow** (`arrow` v60): Columnar memory format for all intermediate data.
- **sqlparser-rs** (`sqlparser` v0.64): SQL dialect parsing into AST.
- **tokio** (v1): Async runtime for the protocol server.
- **pgwire** (v0.42): PostgreSQL wire protocol v3 implementation.
- **axum** (v0.8): HTTP framework for Web UI.
- **rust-embed** (v8): Embeds frontend assets into binary.
- **clap** (v4): CLI argument parsing for the server binary.
- **tracing** / **tracing-subscriber**: Structured logging throughout.
- **thiserror** / **anyhow**: Error handling (thiserror for libraries, anyhow for the binary).
- **object_store** (v0.14, `aws` feature): Unified S3/GCS/Azure/local filesystem abstraction.
- **parquet** (v60): Parquet file reader/writer. Supported compression codecs: Snappy, Gzip, Zstd, LZ4, Brotli, and uncompressed.
- **volo-thrift** (v0.12) / **pilota** (v0.13): Async Thrift runtime backing the `hive-metastore` crate. Note: the generated client uses `DefaultMakeCodec::buffered()` (plain TBinaryProtocol) to talk to real HMS servers, not the default TT-Header framing.

### Design Principles

- **Arrow-native**: All intermediate data in Arrow columnar format. No row-by-row processing.
- **Async streaming**: Operators return `SendableRecordBatchStream` for async execution.
- **Trait-based connectors**: `DataSource` trait abstracts all data access. Adding a new connector = implementing `ConnectorFactory` + `DataSource`.
- **Pushdown**: Filters, projections, and limits are pushed into connectors when supported. Parquet connectors support row group pruning (min/max statistics) and predicate pushdown (ArrowPredicate) for simple column comparisons.
- **PostgreSQL compatible**: Full Simple and Extended Query protocol. DBeaver, JDBC, psycopg2 all work out of the box.

## SQL Support

### Expressions
CASE WHEN, COALESCE, NULLIF, CAST (strict at run time, as in Trino), TRY_CAST, BETWEEN, IN, LIKE, IS NULL/NOT NULL, arithmetic, comparison, logical operators, subqueries (IN/EXISTS/scalar)

### Statements
SELECT, EXPLAIN; CREATE TABLE, DROP TABLE, CTAS, INSERT INTO (VALUES / SELECT, column lists), DELETE FROM [WHERE] on the memory catalog (all but DELETE also on Iceberg REST catalogs with `writes_enabled`, `write_table.rs`), run in `arneb-engine` (`command.rs`; pgwire command tags, Trino `updateType`). CREATE [OR REPLACE] VIEW / DROP VIEW on the same catalogs: expanded by the planner (`planner/views.rs`), kept in a database's manifest, `SECURITY INVOKER`

### Advanced DQL
CTEs (WITH), `WITH RECURSIVE` (unrolled while planning up to `max_recursion_depth`, as in Trino: `planner/recursion.rs`), `FROM (VALUES ...)`, UNION ALL/UNION/INTERSECT/EXCEPT, window functions (ROW_NUMBER, RANK, DENSE_RANK, PERCENT_RANK, CUME_DIST, NTILE, LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE with `IGNORE NULLS`, SUM/AVG/COUNT/MIN/MAX OVER; frames from `UNBOUNDED PRECEDING` to `CURRENT ROW` or `UNBOUNDED FOLLOWING`), GROUP BY with HAVING, GROUP BY ROLLUP / CUBE / GROUPING SETS with GROUPING (several arguments; also under a plain GROUP BY), ORDER BY on aggregates/aliases

Also MAX_BY, MIN_BY, ARBITRARY / ANY_VALUE (`max_by.rs`), APPROX_PERCENTILE (`approx_percentile.rs`), COUNT_IF and LISTAGG (rewritten in the parser, the latter to `ARRAY_JOIN(ARRAY_AGG(...))`)

Aggregates take `FILTER (WHERE ...)` (rewritten to CASE in the parser), also as window functions

### Reading files
`read_parquet('glob')`, `read_csv('glob', header => true, delim => ',')` and `FROM 'path'` query Parquet and CSV files (local or object store) without registering a table; off on a server unless `[files] enabled = true` (`docs/sql/files.md`, v0.3 E3). `read_delta('dir')` reads a Delta Lake table, on a server only (`crates/delta/src/files.rs`)

### Arrays
`ARRAY[...]` literals, `'{...}'::type[]` casts, `= ANY` / `<> ALL`, ARRAY_AGG (with DISTINCT and ORDER BY), UNNEST in FROM (`planner/unnest.rs`: a `ProjectSet` over what is left of it; also maps, arrays of structs, `WITH ORDINALITY`), UNNEST and GENERATE_SUBSCRIPTS in the SELECT list, array parameters and results over pgwire (`docs/sql/advanced.md#arrays`)

### APPROX_DISTINCT
Trino's HyperLogLog aggregate with the optional maximum error (`crates/execution/src/approx_distinct.rs`); workers send mergeable sketches (`docs/sql/advanced.md#approx_distinct`)

### Scalar Functions (148, Trino semantics — full reference in `docs/sql/functions.md`)
Conditional: IF (desugared to CASE in the parser), TRY (handled in `expression.rs`), TYPEOF (a literal from type coercion), GREATEST, LEAST
String: UPPER, LOWER, SUBSTRING, TRIM, LTRIM, RTRIM, CONCAT (`||`), CONCAT_WS, LENGTH, REPLACE, POSITION, STRPOS, SPLIT, SPLIT_PART, STARTS_WITH, REVERSE, LPAD, RPAD, CHR, CODEPOINT, TRANSLATE, LEVENSHTEIN_DISTANCE, HAMMING_DISTANCE
Binary: TO_HEX, FROM_HEX, TO_BASE64, FROM_BASE64, TO_UTF8, FROM_UTF8, MD5, SHA1, SHA256, SHA512, XXHASH64, CRC32, HMAC_MD5/SHA1/SHA256/SHA512
URL (rules of `java.net.URI`, `url.rs`): URL_EXTRACT_PROTOCOL/HOST/PORT/PATH/QUERY/FRAGMENT/PARAMETER, URL_ENCODE, URL_DECODE
Regex: REGEXP_LIKE, REGEXP_EXTRACT, REGEXP_REPLACE, REGEXP_COUNT
Math: ABS, ROUND, CEIL, FLOOR, TRUNCATE, MOD, POWER, SQRT, CBRT, EXP, LN, LOG2, LOG10, LOG, SIGN, PI, E, RANDOM, DEGREES, RADIANS, SIN/COS/TAN, ASIN/ACOS/ATAN/ATAN2, SINH/COSH/TANH, NAN, INFINITY, IS_NAN, IS_FINITE, IS_INFINITE, TO_BASE, FROM_BASE, WIDTH_BUCKET, BITWISE_AND/OR/XOR/NOT, BITWISE_LEFT_SHIFT, BITWISE_RIGHT_SHIFT[_ARITHMETIC], BIT_COUNT
Date: EXTRACT, CURRENT_DATE, NOW, DATE_TRUNC, DATE_ADD, DATE_DIFF, YEAR, QUARTER, MONTH, WEEK, DAY, DAY_OF_WEEK, DAY_OF_YEAR, YEAR_OF_WEEK, HOUR, MINUTE, SECOND, MILLISECOND, LAST_DAY_OF_MONTH, DATE, FROM_UNIXTIME, TO_UNIXTIME, DATE_FORMAT, DATE_PARSE, FORMAT_DATETIME, TO_ISO8601, FROM_ISO8601_DATE
JSON (`DataType::Json`, stored as text; casts and `=` are lowered by the planner in `analyzer/json.rs`): JSON_EXTRACT, JSON_EXTRACT_SCALAR, JSON_PARSE, JSON_FORMAT
Array and map: ARRAY_JOIN, CARDINALITY, ELEMENT_AT, CONTAINS, ARRAY_POSITION, ARRAY_DISTINCT, ARRAY_SORT, ARRAY_MAX, ARRAY_MIN, SLICE, SEQUENCE, MAP_KEYS, MAP_VALUES, MAP_ENTRIES (argument types in `analyzer/array_functions.rs`)
Aliases: CEILING, POW, RAND, DAY_OF_MONTH, DOW, DOY, WEEK_OF_YEAR, YOW, CURRENT_TIMESTAMP, LOCALTIMESTAMP

Adding a function: implement `ScalarFunction` in `crates/execution/src/functions/`, register it, and add its return type to `function_return_type` in `crates/planner/src/analyzer/mod.rs` (the `planner_and_registry_return_types_agree` test enforces they match — `ProjectionExec` casts results to the planned type). A function that takes only certain argument types also gets a line in `analyzer/scalar_signatures.rs`.

## Phase Roadmap

### Phase 1 (single-node) — complete
8 changes: common-foundation, sql-parsing, catalog-system, query-planning, execution-engine, connectors-mvp, pg-wire-protocol, server-integration

### Phase 2 (distribution + advanced SQL) — complete
10 changes: async-streaming-execution, connector-pushdown, hash-join-operator, logical-plan-optimizer, plan-fragmentation, query-state-machine, flight-rpc-layer, coordinator-worker-split, distributed-operators, tpch-benchmark

### Phase 2.5 (SQL completeness + client compat) — complete
8 changes: ansi-expressions, scalar-functions, subquery-support, advanced-dql, ddl-dml-connector-delegated, coordinator-web-ui, extended-query-protocol, pg-catalog-metadata

### Phase 3 (production readiness + federation) — in progress
4 milestones, each work item its own OpenSpec change — full design in `docs/superpowers/specs/2026-10-16-phase3-roadmap-design.md`:
- M1 safe to share: memory accounting + spill (under a per-query cap: multi-partition aggregates spill #519, with oversized reload partitions split and a 256 KiB floor #525; external sort and chunked grace pass 2 #522; outer/residual/semi-join builds #524; WindowExec streams by partition #523 and spills a partition that does not fit #528; Parquet scans wait for room, `ARNEB_SCAN_BACKPRESSURE` #538; grace pass 2 loads build chunks of at least 1 MiB (`ARNEB_GRACE_CHUNK_FLOOR_BYTES`) and yields #548, a spilling aggregate's merge yields #554. Untracked sites reserved: shared join build #511, exchange receive #515, aggregate output #516, set-operation row sets #568, batches in channels #575 (`ARNEB_CHANNEL_BACKPRESSURE`); the distributed partial aggregate's state is bounded #580. Validated at SF30, also under caps: #247, #512, #513 and #542 are closed. `ORDER BY ... LIMIT` keeps only its best rows (#618) and a ROLLUP streams its output, at most 256 grouping sets (#603); `DISTINCT` aggregates spill, and a table presized from an estimate is capped by the pool limit (#620); UNION/INTERSECT/EXCEPT spill (#621). The spill check is TPC-DS and TPC-H at SF30 with 1 GiB per query on each node, 125/125 correct on v0.3.8; it replaces the SF100 one), admission control (done, #138), TLS/auth (done, #136)
- M2 federation MVP: RDBMS connector framework + PostgreSQL connector (done, #158), cross-source join (done, #167)
- M3 survives failure: fault tolerance stage 1 fail-clean (done, #171) + stage 2 query retry (done, #184; off by default), Prometheus metrics + slow-query log (done, #172), query history + `system.runtime.queries` (done, #173), worker drain + version handshake (done, #178/#179), GHCR images + Helm (done, #182)
- M4 wider federation: PostgreSQL single-table aggregate pushdown (done, #319; per-catalog switch #344, `BOOL_AND`/`BOOL_OR` #350, keys-only `GROUP BY` #352), TopN pushdown (done, #355; sort expressions #483) and same-catalog join pushdown (`join_pushdown_enabled`, `openspec/changes/pg-join-pushdown/`); MySQL connector (done; `openspec/changes/mysql-connector`) with aggregate + TopN pushdown (`mysql-agg-topn-pushdown`) and same-catalog join pushdown (`mysql-join-pushdown`, off by default)
- Path to production (v0.1.6 → v0.2.0): concurrency fix + soak test, worker drain + version handshake, Helm, authorization, query retry, client smoke + queryable pg_catalog (all done by v0.1.7); the headless agent interface (H1–H6, `docs/superpowers/specs/2026-10-30-headless-agent-interface-design.md`) shipped in v0.2.0 and its acceptance scenario runs on kind in CI (#255); G6 stage 2b is done (arrays in v0.2.2, SQLAlchemy reflection over pgwire in #276, Metabase over pgwire in #277); the production checklist is `docs/guide/production-checklist.md` (#315); left: walking the checklist on a real deployment — see "Path to production" in the roadmap doc

### v0.3.x (CLI, agent layer, embedded engine) — in progress
Design in `docs/superpowers/specs/2026-12-01-v0.3-milestone-design.md`, tracking issue #365:
- v0.3.0: E1 `arneb-engine` extracted (#397–#401), E2 the `arneb` embedding crate (#411), E3 `read_parquet` / `read_csv` / `FROM 'path'` (#402, #403), C1 subcommand layout (#409), DDL/DML executed in the engine (#415), aggregates spill by default (#407)
- v0.3.1: the rest of E3 (`read_json` #410, `union_by_name` #412), C2 `arneb sql` local REPL (#417), E4 `COPY ... TO` (#427, #438), A1/A2/A7 (MCP over stdio #431, #429/#432, plugin #433)
- v0.3.2: E5 the `arneb` Python package, embedded and remote (#468; not on PyPI yet), MySQL connector (#460) with aggregate + TopN pushdown (#462), PostgreSQL join pushdown (#461)
- v0.3.3 (no v0.3 track items): PostgreSQL TopN on expressions (#483); aggregate spill under a per-query cap (#507, #519) and more memory reserved on the pool (#511, #514, #515, #516); loser-tree merge (#486, #494); planner (#475, #484, #520); SQLAlchemy 2.0 reflection (#508) and per-connection pg_catalog reuse (#506); Trino result types for ABS/CEIL/FLOOR/ROUND and SUBSTRING positions (#487, #505, #504, #517, #518); Flight ENOBUFS retry (#493), broadcast buffers freed when read (#498), reused cancel/release channels (#491), drain after a coordinator restart (#502)
- v0.3.4: C3 `arneb sql --server` remote mode + `arneb login` profiles (#544); A3 MCP resources and prompts (#541); spill under a per-query cap for sorts, joins and windows, and aggregate partition split (#522–#525, #528); Parquet scan back-pressure (#538); outbound Flight connections on their own runtime + runtime stall probe (#530, refs #512); dynamic-filter wait/publish made consistent, `ARNEB_BROADCAST_DF` removed, `ARNEB_DISTRIBUTED_DF` read from the coordinator (#536); flat UNION ALL + set-operation nesting limit (#537); dynamic filters through a PartialAggregate group key (#531); SQLAlchemy 1.4 reflection, boolean string literals in the PostgreSQL dialect only (#529); `arneb-spool` crate, #248 step 1, not wired in yet (#527, #547)
- v0.3.5: C4 `arneb admin` over the manage routes (#552, closes #375); A5 OpenAPI 3.1 document for `/api/v2` at `/api/v2/openapi.json` with a router sync test (#560, refs #381); A4 first slice, agent guardrails: `[agent_api] read_only`, scan-byte budget `max_scan_bytes`, query tags in `system.runtime.queries` (#561, refs #380); grace pass-2 chunk floor + yield (#548); spilling aggregate merge yields (#554); UNION/INTERSECT/EXCEPT compare rows by value and stream (#562; their state is not reserved yet, #564); a join's dynamic filter resolved in its own task (#546); local joins avoid building on the fact table, standalone/embedded only (#521); A/B switches `ARNEB_S3_IO_THREADS` (off by default, #549) and `ARNEB_FLIGHT_IO_THREADS` (#558, for #557), both logged at startup (#563)
- v0.3.6: E6 first slice, databases on disk: `Connection::open(dir)`, `arneb.connect(database=)`, `arneb sql --db` (#574, refs #371); A5 finished: TS client (`clients/typescript`, private), Python remote client and handler query parameters checked against the OpenAPI document (#570, closes #381); C5 CLI packaging: release binaries (Linux: glibc 2.28), `install.sh`, Homebrew, `cargo binstall` (#569, #589); Helm chart on GHCR (#615); MySQL same-catalog join pushdown, off by default (#587); wrong results fixed: Parquet scan column order (#604), look-alike expressions (#596), subquery key types (#597), join under OR subqueries (#595), long IN lists (#606), window call coercion (#607), scalar subquery types (#609); `mod()` is `%` (#611); long operator chains (#612); set-operation state and channel batches on the pool (#568, #575); partial aggregate state bounded (#580); AVG over DECIMAL split across workers (#593); 1 MiB HTTP/2 frames between nodes (#613); macOS tests run daily in `macos.yml`, not on PRs (#616)
- v0.3.7: the rest of A4 (read-only API tokens #623, query tags from Trino and pgwire clients #624, `[agent_api] audit_statements` #625); A6 read-only Arrow Flight SQL endpoint, off by default (#566, #675, #681); `.deb`/`.rpm` packages (#592) and Python wheels (#588) on each release; Iceberg REST catalogs (#642), v2 delete files (#643), file pruning (#645) and `INSERT`, off by default (#656, #664, #678, #686, #692; #640); Hive files skipped by partition filters (#641); ClickHouse connector (#662); views (#660), CUBE / GROUPING SETS (#658), LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTILE (#657), `FILTER (WHERE ...)` (#663, #688), JSON functions and `approx_distinct` (#661); `DISTINCT` aggregates and set operations spill (#620, #621), top-k for `ORDER BY ... LIMIT` (#618, #677); planner (#585, #628); wrong results fixed: Hive Parquet columns by name (#627), INT96 dates (#650), `VARCHAR(n)` casts (#648), `-0.0` (#654), NaN (#674), group keys past 4 GiB (#676), `random()` sort keys (#691); pgwire parameters (#577, #582, #679, #682, #683)
- v0.3.8: Iceberg REST catalogs: `CREATE TABLE AS` (#694, refs #640; check with `scripts/iceberg-write-smoke.py`), branch retention settings kept and lost races as `40001` (#709), whole manifests skipped by partition summaries (#699, closes #639); Parquet columns of types SQL does not have (#718, refs #708; left: a file with a `time64` or `duration` column); `arneb mcp --db` (#706, refs #371); the embedded engine on Windows, built from source, tests in `windows.yml` (#717); scalar subqueries in every operator (#703); wrong values fixed: `INSERT` (#696) and array casts (#715) convert as `CAST`, CSV codes with leading zeros are text (#716), text that is no number is an error (#697); `CREATE TABLE` refuses the clauses it ignored (#713, breaking); zoned literals next to nanosecond columns (#714); Describe over `system.runtime.queries` (#701)
- v0.3.9: Iceberg writes (refs #640): `INSERT` into partitioned tables (#719), `CREATE TABLE` and `DROP TABLE` in REST catalogs (#734), workers write the files (#738; `remote_write.rs`, `write_stages.rs`); Iceberg time travel, `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF` (the clause is cut out of the tokens before sqlparser, `sql-parser/table_version.rs`; `TableProvider::at_version`; scans are told apart by `arneb_planner::scan_name`, never by the table's name alone) (#747); connectors: Delta Lake by path (#726, #736) and in HMS (#739), SQL Server (#752, #635), Kafka (#754), MariaDB / StarRocks / Doris (#750), ClickHouse aggregate pushdown (#732), `ssl_mode` for PostgreSQL and MySQL (#725); array, map and struct columns (#741, #751, #753), `UNNEST` in FROM (#756), array and map functions (#757); ROWS frames and the WINDOW clause (#728), `max_by` / `approx_percentile` / `listagg` (#730), `IS DISTINCT FROM` (#759), `VARBINARY` keys and `X'...'` (#749); ignored clauses are errors (#724, breaking); equal stages of a query run once (#735); hyper 1.13 against hanging Flight calls (#758); a lost worker found behind a lost reader (#764; some cases left); window keys by value (#765); bytea text with `\x` (#768)
- v0.3.10: `INSERT` into Iceberg tables of a Hive Metastore (`crates/hive/src/writes.rs`, #769, refs #640) and Iceberg metadata tables `"t$snapshots"`, `$history`, `$refs` (`iceberg/metadata_tables.rs`, #772, #788); connectors: MongoDB (#780, #743), Elasticsearch / OpenSearch (#755, #748) with aggregate and TopN pushdown (#793), Kafka Avro (#774) and Protobuf (#790) with a schema registry (#773), Delta nested columns (#766) and `read_delta()` (#760); `typeof` and `VARBINARY` conversions (#781), `VARBINARY` string functions count bytes (#767, changes results), bytes as parameters (#779), `types` for `read_csv` (#792); column pruning below RIGHT and FULL joins (#786), Hive partitions pruned before listing (#776); a lost worker looked for behind a lost reader (#784, #794), spill files of killed processes removed (#783), annotated Parquet columns in a cluster (#785), all NaNs one group (#787), doubled quotes in text parameters (#789), catalog snapshots read-only (#702), scalar subqueries in the agent scan budget (#763). The "BREAKING" line in its changelog repeats #741, which v0.3.9 had
- v0.3.11: inserts into HMS Iceberg tables lost next to Trino when the table is unlocked in its metadata file only (#815; only the HMS parameter decides now); connectors: Oracle (#810, #813, #745), Hudi copy-on-write by path (#798) and in HMS (#808, #744), ClickHouse TopN pushdown (#799); `WITH RECURSIVE` (#797), `nth_value`, `percent_rank`, `cume_dist`, `array_agg(DISTINCT)` and bare `VALUES` rows (#800); Iceberg v3 deletion vectors (#803) and default values (#807), columns encoded in parallel (#802); E6 finished (#371): small `INSERT` files merged (#796, #806) and registered files kept, manifest version 3, which 0.3.10 refuses (#814)
- next: publishing the Python package to PyPI (the job is in `release.yml`, off until the repository variable `PYPI_PUBLISH` is `true`)
- later: publishing the TS client

### OpenSpec Structure

```
openspec/
├── config.yaml              # OpenSpec configuration
├── specs/                   # Consolidated capability specs
└── changes/                 # Change artifacts (proposal, design, specs, tasks)
    ├── archive/             # Archived (completed) changes
    └── <name>/              # Active/completed changes
```

## Conventions

- Use `thiserror` for library error types, `anyhow` only in the server binary.
- Prefer `Arc<dyn Trait>` for polymorphic plan nodes and operators.
- All public APIs get doc comments. Internal functions don't need them.
- Tests live in `#[cfg(test)] mod tests` within source files for unit tests; `tests/` directory for integration tests.
- `arneb-protocol`'s integration tests are modules of one test binary: add a file under `crates/protocol/tests/protocol/` and declare it in `main.rs` there, not a new `tests/*.rs` (each of those is a separate binary linking the whole engine). Only `tls.rs` and `metabase_corpus.rs` stay separate (see `main.rs`).
- Use `tracing` (not `log`) for instrumentation.
- Config: `serde` + `toml` for deserialization, `ARNEB_*` env vars for overrides.
- Config knobs follow the build-time vs runtime split in `docs/guide/configuration.md`: never env-override a build-time parameter (change source/`Cargo.toml`/`.cargo/config.toml` instead); runtime-tunable knobs go through an `ARNEB_*` var that the binary reads, applies, and logs the effective value — never a third-party allocator/runtime env var like `MALLOC_CONF`/`_RJEM_MALLOC_CONF` (silent on typos/prefix mismatch).
- Metadata queries (pg_catalog, information_schema) are intercepted in the protocol layer before the SQL parser.
- Quoted identifiers are stripped during AST conversion (use `Ident.value`, not `to_string()`).
