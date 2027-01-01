## Why

Apache Hudi tables could not be read, and `read_parquet` on their directory gives
wrong rows, because it includes earlier versions of the files (#744, part of
#629).

## What Changes

- **New crate `crates/hudi`** (`arneb-hudi`): the latest state of a copy-on-write
  table of version 6, 8 or 9, read through the shared Parquet scan.
- **Server**: `[[tables]] format = "hudi"`.
- **Hive catalog**: Hudi tables in its metastore are read by their directory, as
  Iceberg and Delta tables are. Before, they were read as plain Hive tables, with
  earlier versions of the files.

Partitions that a query's filters rule out are not opened.

Not in this change: merge-on-read tables (refused), earlier states, writes, Hudi's metadata table.

## Impact

- No crate that was not linked before: `apache-avro` is used by the Iceberg and
  Kafka connectors. The embedded crate does not link the new one.
- Merge-on-read tables in a Hive Metastore, which gave wrong rows, are an error.
- No change for other existing tables.
