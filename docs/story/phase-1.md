# Phase 1 — A SQL Engine on One Node

**Goal:** a correct SQL engine in a single process that any PostgreSQL client
can talk to.
**Status:** complete (March 2026).

Phase 1 was eight changes, each a layer of the engine. Together they fixed the
shape that every later phase builds on.

| Change | What it built | Where it lives today |
|---|---|---|
| common-foundation | `DataType`, `ScalarValue`, `TableReference`, the error hierarchy, query and task identifiers | `crates/common` |
| sql-parsing | SQL text → AST through sqlparser-rs, with Trino's dialect | `crates/sql-parser` |
| catalog-system | Catalog, schema and table provider traits; three-part `catalog.schema.table` resolution | `crates/catalog` |
| query-planning | AST → `LogicalPlan`, name and type resolution | `crates/planner` |
| execution-engine | Physical operators: scan, filter, project, join, aggregate, sort, limit | `crates/execution` |
| connectors-mvp | The `DataSource` and `ConnectorFactory` traits; memory, CSV and Parquet connectors | `crates/connectors` |
| pg-wire-protocol | PostgreSQL wire protocol v3, Arrow → PostgreSQL type encoding, error mapping | `crates/protocol` |
| server-integration | The `arneb` binary: config from TOML, env and flags; tables registered at startup | `crates/server` |

## The pipeline

```
SQL string
  → Parser        → AST (Statement)
  → Planner       → LogicalPlan
  → Optimizer     → optimized LogicalPlan
  → Physical plan → Arc<dyn ExecutionPlan>
  → execute()     → stream of Arrow RecordBatches
  → Protocol      → the client's wire format
```

This pipeline is still the only one. Phase 2 inserted a fragmenter between
the optimizer and execution; Phase 3 moved the whole thing into
`arneb-engine` so that the server, the CLI, MCP and the embedded crate share
it. See [Architecture](/architecture/overview).

## Decisions that stuck

- **Arrow-native.** Operators exchange Arrow `RecordBatch`es. That made the
  later steps cheap: Flight RPC ships Arrow between nodes without conversion,
  Parquet decodes straight into it, and the embedded crate hands it to the
  caller as is.
- **Connectors are traits.** A new data source implements `ConnectorFactory`
  and `DataSource`, and declares which filters, projections and limits it can
  take. Hive, Iceberg and PostgreSQL arrived in later phases without changing
  the engine.
- **Speak PostgreSQL.** Instead of shipping a client, Arneb implements the
  wire protocol. `psql`, DBeaver, JDBC and psycopg2 worked on day one, and
  they still do.
- **Errors are typed.** `thiserror` in every library crate, so a planner error
  and an execution error keep their kind all the way to an SQLSTATE.

## Try what Phase 1 built

```bash
cargo build --release
./target/release/arneb serve --config arneb.toml   # tables listed under [[tables]]
psql -h 127.0.0.1 -p 5432 -c "SELECT count(*) FROM lineitem"
```

- [Quickstart](/guide/quickstart)
- [File connector](/connectors/file)
- [SQL overview](/sql/overview)

Next: [Phase 2 — distributed, complete, and faster than Trino](/story/phase-2).
