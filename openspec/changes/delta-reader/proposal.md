## Why

Delta Lake tables could not be read, and `read_parquet` on their directory gives
wrong rows, because it includes files the log has removed (#634, part of #629).

## What Changes

- **New crate `crates/delta`** (`arneb-delta`): the latest version of a Delta
  table, read through the shared Parquet scan, with partition values, deletion
  vectors, column mapping and type widening. `delta_kernel` reads the log.
- **`arneb-connectors`**: `FormatTable`, a trait for a table in a directory
  whose metadata says which files it has. The `file` catalog serves such tables
  next to plain files.
- **Server**: `[[tables]] format = "delta"`.

Files that the log's partition values and statistics rule out are not opened.

A `hive` catalog serves the Delta tables in its metastore through the same
reader.

`read_delta('path')` reads a table that is not configured, where reading files is
allowed.

Not in this change: earlier versions, writes, Unity Catalog.

## Impact

- New dependencies: `delta_kernel`, `delta_kernel_default_engine` and about ten
  small crates they need. The embedded crate does not link them.
- No change for existing tables.
