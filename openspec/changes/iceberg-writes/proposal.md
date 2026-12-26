## Why

Every external catalog is read-only: a result computed in Arneb can be
exported with `COPY ... TO`, but not saved as a table other engines can use
(#640). Iceberg reads are complete enough to build on: REST catalogs (#642),
delete files (#643) and file pruning (#645).

## What Changes

The first version covers **unpartitioned, format v2 tables in a REST
catalog**, append only:

- `INSERT INTO` and `CREATE TABLE AS SELECT` on `type = "iceberg"` catalogs.
- An async, two-phase write interface for connectors (write, then commit),
  next to `DDLProvider`, which stays for the memory catalog and the embedded
  database.
- Writers for Parquet data files with field IDs, manifests and manifest
  lists, and a REST commit that never applies a statement twice.
- `writes_enabled` per catalog, `false` by default.
- Distributed queries wait for a slow result sink (`BatchSink::ready`), which
  today only local execution does.

Later steps of the same change: worker-side writes, partitioned tables,
`CREATE TABLE` / `DROP TABLE`. Hive Metastore commits come last.

Out of scope: `DELETE`, `UPDATE`, `MERGE`, `INSERT OVERWRITE`, format v1 and
v3 writes, ORC and Avro, compaction and orphan-file removal.

No **BREAKING** change: with `writes_enabled` unset nothing changes.

## Capabilities

### New Capabilities

- `iceberg-table-writes`: which tables can be written, what is written, how
  it is committed, and what a failure leaves behind.

### Modified Capabilities

- `connector-traits`: the two-phase write interface.
- `server-config`: `writes_enabled`.
- `exchange-backpressure`: the coordinator's result sink holds the query back.

## Impact

- `crates/connectors` (trait), `crates/engine` (`command.rs`),
  `crates/iceberg` (writers, commit, REST `POST`), `crates/server`
  (`config.rs`, `catalogs.rs`, `coordinator.rs`); later `crates/planner` and
  `task_manager.rs` for worker-side writes.
- Docs: `docs/connectors/iceberg.md`, `docs/guide/configuration.md`.
- No new dependency is planned.
