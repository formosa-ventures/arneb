# Hudi Tables

Arneb reads copy-on-write [Apache Hudi](https://hudi.apache.org/) tables that
another engine, such as Spark, writes, in place and read-only. A table is found
in a [Hive Metastore](#tables-in-a-hive-metastore), or registered by its
directory, the one with `.hoodie` in it:

```toml
[[tables]]
name = "trips"
path = "s3://lake/trips"      # or a local directory
format = "hudi"
```

```sql
SELECT count(*) FROM file.default.trips;
```

| Field | Required | Description |
|-------|----------|-------------|
| `name` | yes | Table name used in SQL queries |
| `path` | yes | The table's directory, local or in an [object store](/connectors/object-store) |
| `format` | yes | `"hudi"` |

There is no `schema`: the columns come from the table's commits. In a cluster,
every node needs the entry, as for any `[[tables]]` entry.

Reading the directory with [`read_parquet`](/sql/files) instead gives wrong
results: it also has earlier versions of the files.

## Tables in a Hive Metastore

A [`hive` catalog](/connectors/hive) serves the Hudi tables that Spark created in
its metastore or that Hudi's own sync (`hoodie.datasource.hive_sync.enable`)
registered there, next to its Hive, Iceberg and Delta tables. Nothing has to be
configured for them:

```sql
SELECT count(*) FROM datalake.sales.trips;
```

The metastore only gives the table's directory. Columns, partitions and files
come from the table itself, so a commit is visible also before it is synced. The
files are read with the catalog's `[catalogs.storage]` settings, and workers need
the same catalog entry.

A table that cannot be read is an error that says why. It stays in table
listings. For a merge-on-read table this is also the case for the
read-optimized table that the sync adds (`trips_ro`).

## Which Tables

| | Read | Refused, with an error that says why |
|---|---|---|
| Table type | copy-on-write | merge-on-read: its latest changes are in log files |
| Table version | 6 (Hudi 0.14, 0.15), 8 (1.0) and 9 (1.1, 1.2) | others |
| Data files | Parquet | ORC, HFile, Lance, files of another table format |
| Schema changes | columns and struct fields added, types widened | tables written with `hoodie.schema.on.read.enable`, which may have renamed columns |
| Other | | bootstrapped tables |

Inserts, updates, deletes, `INSERT OVERWRITE`, dropped partitions, clustering,
cleaning and archived commits are all taken into account.

## What a Query Reads

Each query reads the table as of the **last commit that had completed** when it
was planned. Commits that were still running are left out, also if they complete
before the files are read. The choice is part of the plan, so the coordinator and
all workers read the same files. A commit is visible to the next query; nothing
has to be refreshed or restarted.

- **Cleaning** can remove files that a running query still needs. The query then
  fails with an error. Hudi's default keeps the files of the last ten commits,
  which leaves room for this.
- **A table that cannot be read** (no `.hoodie` at the path, a merge-on-read
  table) is an error when it is queried, not when the server starts. The other
  tables work.
- After each new commit, every node lists the files in the table's directory
  once. Hudi's metadata table is not used for that, so for a table of very many
  files the first query after a commit takes longer.

## Columns

Hudi's own columns (`_hoodie_commit_time`, `_hoodie_commit_seqno`,
`_hoodie_record_key`, `_hoodie_partition_path` and `_hoodie_file_name`) come
first, as in Spark and Trino, so `SELECT *` has them.

| Hudi (Avro schema) | Arneb |
|-------|-------|
| `boolean`, `int`, `long`, `float`, `double` | `BOOLEAN`, `INTEGER`, `BIGINT`, `REAL`, `DOUBLE` |
| `decimal` | `DECIMAL(p,s)` |
| `string`, `enum`, `uuid` | `VARCHAR` |
| `bytes`, `fixed` | `VARBINARY` |
| `date` | `DATE` |
| `timestamp-millis`, `timestamp-micros` | `TIMESTAMP WITH TIME ZONE` (UTC) |
| `local-timestamp-millis`, `local-timestamp-micros` | `TIMESTAMP` |
| `array`, `map`, `record` | [Array](/sql/advanced#arrays), map, [struct](/sql/expressions#struct-fields) |

Spark's `TINYINT` and `SMALLINT` are `int` in Hudi's schema, so they are
`INTEGER`. Columns of other types (times of day, unions, vectors, blobs,
variants), or with one inside, are left out of the table, with a warning in the
log.

## Skipping Files

A filter on partition columns skips the files of other partitions, also when it
comes from the keys of a join (dynamic filters). The value in the partition's
path is used if it is the column's own:

- The table's key generator is the simple or the complex one, or a custom one
  with the type `simple` for the column. Hudi's timestamp-based key generator
  writes a day, for example, where the column has a timestamp.
- The column is text, an integer, a boolean or a date.
- It is not text with a `/` in it, unless the table encodes its paths
  (`hoodie.datasource.write.partitionpath.urlencode`).

The values that a query returns come from the data files, except when the table
was written with `hoodie.datasource.write.drop.partition.columns`: then they are
only in the path. `RUST_LOG=arneb_hudi=debug` logs each file that is skipped.

In files that are read, row groups are skipped by their own Parquet statistics.

## Limits

- Read-only: no `INSERT`, `DELETE` or `CREATE TABLE`.
- Only the latest state can be read, not an earlier one or the changes between
  two.
- Hudi's indexes and column statistics are not used to skip files.
- `arneb sql` without a server, and the embedded library, do not read Hudi
  tables.
