## Why

Apache Hudi tables could not be read, and `read_parquet` on their directory gives
wrong rows, because it includes earlier versions of the files (#744, part of
#629).

## What Changes

- **New crate `crates/hudi`** (`arneb-hudi`): the latest state of a copy-on-write
  table of version 6, 8 or 9, read through the shared Parquet scan.
- **Server**: `[[tables]] format = "hudi"`.

Partitions that a query's filters rule out are not opened.

Not in this change: merge-on-read tables (refused), tables in a Hive Metastore,
earlier states, writes, Hudi's metadata table.

## Impact

- No crate that was not linked before: `apache-avro` is used by the Iceberg and
  Kafka connectors. The embedded crate does not link the new one.
- No change for existing tables.
