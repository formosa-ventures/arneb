## Why

Arneb appends to Iceberg tables (#640) but cannot correct what is in them: a
wrong row, a customer's erasure request or a late update needs Trino or Spark.
`DELETE`, `UPDATE` and `MERGE` were out of scope of `iceberg-writes`.

## What Changes

- `DELETE FROM`, then `UPDATE`, then `MERGE INTO` Iceberg tables of format v2,
  in REST catalogs and in a Hive Metastore, under the same `writes_enabled`.
  Each is a pull request of its own.
- Merge-on-read: a statement writes position delete files, and for `UPDATE` and
  `MERGE` data files with the new rows, in one snapshot.
- A table can be scanned with columns that say where its rows are. The planner
  uses them for these statements only.
- A commit that depends on what it has read is checked against what others have
  committed since.

Out of scope: copy-on-write, deletion vectors (format v3 writes), equality
deletes, compaction.

No **BREAKING** change. With `writes_enabled`, `DELETE` used to be refused and
now runs, if the access rules give the user `DELETE`.

## Capabilities

### New Capabilities

- `iceberg-row-level-changes`: which rows are changed, what is written, and when
  another writer makes the statement fail.

### Modified Capabilities

- `connector-traits`: scans with row IDs, and writes that delete rows.

## Impact

- `crates/catalog` (`TableProvider::with_row_ids`), `crates/planner`
  (`planner/row_changes.rs`), `crates/engine` (`command.rs`), `crates/connectors`
  (`write.rs`, `parquet_scan.rs`), `crates/iceberg` (`delete_writer.rs`,
  `conflicts.rs`, `commit.rs`, `manifest_writer.rs`, `write_provider.rs`).
- Docs: `docs/connectors/iceberg.md`, `docs/sql/overview.md`.
