# Delta Lake Tables

Arneb reads [Delta Lake](https://delta.io/) tables that another engine (Spark,
Databricks, delta-rs) writes, in place and read-only. A table is registered by
its directory, the one with `_delta_log` in it:

```toml
[[tables]]
name = "events"
path = "s3://lake/events"      # or a local directory
format = "delta"
```

```sql
SELECT count(*) FROM file.default.events;
```

| Field | Required | Description |
|-------|----------|-------------|
| `name` | yes | Table name used in SQL queries |
| `path` | yes | The table's directory, local or in an [object store](/connectors/object-store) |
| `format` | yes | `"delta"` |

There is no `schema`: the columns come from the log. In a cluster, every node
needs the entry, as for any `[[tables]]` entry.

Reading the directory with [`read_parquet`](/sql/files) instead gives wrong
results: it also has the files that the log has removed.

## What a Query Reads

Each query reads the table's **latest version** at the time it is planned. The
version is part of the plan, so the coordinator and all workers read the same
files, whatever is committed meanwhile. A commit is visible to the next query;
nothing has to be refreshed or restarted.

- **`VACUUM`** can remove files that a running query still needs. The query then
  fails with an error that names the file. The default retention of seven days
  leaves room for this.
- **A table that cannot be read** (no log at the path, a feature Arneb does not
  have) is an error when it is queried, not when the server starts. The other
  tables work.

## Supported Features

The log is read with Delta's own [`delta_kernel`](https://github.com/delta-io/delta-kernel-rs):

- checkpoints, v2 checkpoints included
- partitioned tables
- deletion vectors
- column mapping, by name and by ID (renamed and dropped columns)
- type widening
- `timestamp_ntz`

A table that needs any other reader feature is refused with an error naming the
feature. That includes tables whose commits a catalog manages
(`catalogManaged`).

## Types

| Delta | Arneb |
|-------|-------|
| `boolean`, `byte`, `short`, `integer`, `long`, `float`, `double` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `REAL`, `DOUBLE` |
| `decimal(p,s)` | `DECIMAL(p,s)` |
| `string` | `VARCHAR` |
| `binary` | `VARBINARY` |
| `date` | `DATE` |
| `timestamp` | `TIMESTAMP WITH TIME ZONE` (UTC, microseconds) |
| `timestamp_ntz` | `TIMESTAMP` (microseconds) |

Columns of other types (`array`, `map`, `struct`, `variant`) are left out of the
table, with a warning in the log.

A partition value of type `timestamp` that was written without a zone is read
as UTC. Spark writes such values in its session's time zone unless
`spark.sql.session.timeZone` is UTC or the values are written in ISO 8601.

## Limits

- Read-only: no `INSERT`, `DELETE` or `CREATE TABLE`.
- Only the latest version can be read.
- Files are not skipped by partition values or by the statistics in the log
  yet. Row groups are skipped by their own Parquet statistics.
- Tables in a Hive Metastore or Unity Catalog are not found by name.
- A shallow clone can be read if its files are in the same kind of storage as
  the clone, with the same credentials.
- `arneb sql` without a server, and the embedded library, do not read Delta
  tables.
