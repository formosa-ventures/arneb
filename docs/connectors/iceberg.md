# Iceberg Tables

Arneb reads [Apache Iceberg](https://iceberg.apache.org/) tables that another
engine (Trino, Spark, Flink) writes, in place. It finds them through:

- a **Hive Metastore** (HMS): what Trino calls
  `iceberg.catalog.type=hive_metastore`, and Spark and Flink a `hive` catalog;
- an **[Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/)**:
  `iceberg.catalog.type=rest` in Trino.

Reads use the table's **current snapshot**, or [an earlier one](#time-travel) if
the query asks for it. [Writes](#writing) are off until you turn them on for a
catalog: a REST catalog takes `INSERT`, `CREATE TABLE` and `DROP TABLE`, a Hive
Metastore `INSERT`.

## Hive Metastore

There's nothing Iceberg-specific to configure. A [Hive](/connectors/hive)
catalog serves both kinds of table from its metastore: when HMS marks a table
with `table_type=ICEBERG`, Arneb redirects it to the Iceberg reader, the way
Trino's table redirection does.

```toml
[[catalogs]]
name = "datalake"
type = "hive"
metastore_uri = "127.0.0.1:9083"   # host:port, no scheme
default_schema = "default"

[catalogs.storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"
allow_http = true
```

```sql
SELECT count(*) FROM datalake.tpch.lineitem;   -- plain Hive table
SELECT count(*) FROM datalake.ice.orders;      -- Iceberg table, same catalog
```

The catalog's storage settings are used for the metadata, manifest, and data
files.

## REST Catalog

```toml
[[catalogs]]
name = "lake"
type = "iceberg"
uri = "https://catalog.example.com/api/catalog"   # without /v1
warehouse = "analytics"
user = "arneb"               # OAuth2 client ID
password = "..."             # its secret, or ARNEB_CATALOG_LAKE_PASSWORD
default_schema = "sales"

[catalogs.storage.s3]        # merges with the global [storage]
region = "us-east-1"
```

```sql
SELECT count(*) FROM lake.sales.orders;
```

| Field | Required | Description |
|-------|----------|-------------|
| `uri` | yes | Base URL of the catalog, without the `/v1` part |
| `warehouse` | no | Warehouse to ask the server for, if it serves several |
| `user`, `password` | no | OAuth2 client ID and secret. A `password` without `user` is a bearer token, sent as it is. With neither, requests carry no credential |
| `oauth2_server_uri` | no | OAuth2 token endpoint (default `<uri>/v1/oauth/tokens`) |
| `oauth2_scope` | no | OAuth2 scope (default `catalog`) |
| `writes_enabled` | no | Allow [`INSERT`, `DELETE`, `UPDATE`, `MERGE`, `CREATE TABLE` and `DROP TABLE`](#writing) (default `false`) |

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`, as for the
[PostgreSQL](/connectors/postgresql) connector.

- **Schemas.** Each top-level namespace is a schema. Nested namespaces
  (`a.b`) are not served, and neither are views. Names must be spelled as the
  catalog lists them, letter case included.
- **Files are read with Arneb's own storage settings**, on every node. Arneb
  does not use credentials the catalog hands out (vended credentials, remote
  signing), so give it access to the bucket.
- **The metadata is read from its file.** The catalog names the current
  metadata file and Arneb reads the table from it. The coordinator asks
  while it plans a query, and the workers read the snapshot it chose. Workers
  still connect to the catalog once when they receive its definition, so it
  must be reachable from them too.
- **Not supported:** AWS SigV4 request signing (so neither the Glue nor the
  S3 Tables REST endpoint) and custom headers.
- **Failures.** Connection failures and HTTP 429, 502, 503 and 504 are tried
  three times. After that the query fails with an error that names the URL. A
  namespace or table the catalog refuses (HTTP 403) reads as missing and logs
  a WARN.
- **Plain HTTP.** A credential sent over `http://` to another machine logs a
  WARN at startup. Redirects are not followed, nor is a different `uri` in the
  server's configuration answer, so the credential goes only where the
  configuration says.

## Writing

In a REST catalog that has `writes_enabled = true`, `INSERT INTO` appends to a
table, [`DELETE FROM`](#deleting-rows) removes rows, [`UPDATE`](#updating-rows)
changes them, [`MERGE`](#merging-rows) does all three, `CREATE TABLE` makes a new table, empty or from a query (CTAS), and `DROP TABLE` removes one:

```toml
[[catalogs]]
name = "lake"
type = "iceberg"
uri = "https://catalog.example.com/api/catalog"
writes_enabled = true
```

```sql
INSERT INTO lake.sales.orders SELECT * FROM postgresql.public.new_orders;
INSERT INTO lake.sales.orders (id, note) VALUES (7, 'by hand');
CREATE TABLE lake.sales.big_orders AS SELECT * FROM lake.sales.orders WHERE total > 1000;
CREATE TABLE IF NOT EXISTS lake.sales.notes (id BIGINT NOT NULL, note VARCHAR);
DELETE FROM lake.sales.orders WHERE id IN (SELECT id FROM postgresql.public.cancelled);
UPDATE lake.sales.orders SET note = upper(note), total = total * 2 WHERE id = 7;
MERGE INTO lake.sales.orders AS t USING postgresql.public.new_orders AS s ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET total = s.total
  WHEN NOT MATCHED THEN INSERT (id, total) VALUES (s.id, s.total);
DROP TABLE IF EXISTS lake.sales.big_orders;
```

The storage credentials need to create, list and delete objects under the
table's location, and the catalog's credential needs to be allowed to change
the table. [Access rules](/guide/configuration) and read-only API tokens apply
as for any other write. Views are refused.

### Tables in a Hive Metastore

A `hive` catalog takes `writes_enabled = true`, too, and then `INSERT INTO`,
`DELETE FROM`, `UPDATE` and `MERGE` of its Iceberg tables work as described here. Plain Hive tables stay read-only, and
`CREATE TABLE` and `DROP TABLE` are refused.

A Hive Metastore only knows where a table's metadata file is, so writers have to
keep out of each other's way themselves. Arneb does it as Trino and Spark do,
and can share tables with them:

- It takes the table's **exclusive lock** in HMS for the commit, not while it
  writes the rows. If another writer holds the lock for more than a minute, the
  statement fails and has written nothing.
- It changes the table **only if nobody else has** since. HMS checks that from
  2.3.10 and 4.0.0-beta-1 on ([HIVE-26882](https://issues.apache.org/jira/browse/HIVE-26882)).
- A table whose parameter `engine.hive.lock-enabled` is `false` **in HMS** is not
  locked, which leaves only that check. **Do not set it with an older HMS**:
  writers could then overwrite each other's rows. An HMS on MySQL or MariaDB
  also needs [HIVE-28121](https://issues.apache.org/jira/browse/HIVE-28121).
  Trino's `extra_properties` do not reach HMS: Trino goes on locking a table
  that was created with the property that way, and so does Arneb.
- If other writers do not lock, because of
  `iceberg.hive-catalog.locking-enabled=false` in Trino or
  `iceberg.engine.hive.lock-enabled=false` in Spark, the same goes for them.

Tested with Hive 4.2.1 and Trino 484, both writing the same tables at once, with
and without the lock.

### Catalogs it was tested with

`scripts/iceberg-write-smoke.py` passes with these catalogs. It writes with
Arneb, reads with Trino and Spark, loses answers of the catalog and kills the
server around the commit.

| Catalog | Version | Settings besides `uri` |
|---------|---------|------------------------|
| [Apache Polaris](https://polaris.apache.org/) | 1.10.0 | `uri` ends in `/api/catalog`; `warehouse` is the catalog's name, `user` and `password` the principal's client ID and secret, `oauth2_scope = "PRINCIPAL_ROLE:ALL"` |
| [Lakekeeper](https://lakekeeper.io/) | 0.13.9 | `uri` ends in `/catalog`; `warehouse` is the warehouse's name. Tested without authentication |
| Iceberg's `iceberg-rest-fixture` | 1.10.1 | none; it is for tests only, and CI uses it |

All three support the `stage-create` that `CREATE TABLE` needs. The tests used an
S3-compatible store and the same storage credentials for every engine.

### Writing on a cluster

With workers, the tasks that produce the rows also write them: each task has
files of its own, and the coordinator only commits. The workers need the same
access to the bucket as the coordinator. A table can thus get a file per
worker from a small `INSERT ... SELECT`.

The coordinator writes the rows itself when it has to handle them last, as for
a `LIMIT` or `VALUES`. With an `ORDER BY`, one task writes all rows, in order.

If a worker is lost, the statement fails and has written nothing, or runs again
with [`retry_policy = "query"`](/guide/distributed). Files of the lost worker
can [stay behind](#files-left-behind).

### What a statement guarantees

- **All rows or none.** The rows of a statement appear in one new snapshot.
  Each statement commits on its own. A table made by CTAS appears together
  with its rows: a statement that fails leaves no empty table.
- **Other writers are safe.** If Trino, Spark or another Arneb changes the
  table meanwhile, Arneb puts its rows on top of the new state and tries
  again, up to four times. After that the statement fails with SQLSTATE
  `40001` and has written nothing, so it is safe to run it again. The same
  goes for a table whose schema or partitioning has changed meanwhile.
- **A commit that has started finishes.** Cancelling the query or closing the
  connection before that point discards the statement. Afterwards it no longer
  stops it, but the client still gets the error of the cancel or the timeout.
  So after either of them, **look at the table before you run the statement
  again**.
- **An unknown outcome is reported as one.** If the catalog's answer is lost,
  Arneb looks in the table's history for its snapshot. If it cannot find out
  even so, the error says that the outcome is unknown and names the snapshot
  ID. **Look for it before you run the statement again**, or the rows may be
  there twice. In Trino:

  ```sql
  SELECT * FROM "orders$snapshots" WHERE snapshot_id = 1234567890;
  ```

  For CTAS, look whether the table is there. The error names the table UUID
  that tells it from a table somebody else has made.

### Deleting rows

`DELETE FROM t [WHERE ...]` takes any condition a query takes, also with
subqueries on other catalogs. Like Trino, Arneb deletes by
**merge-on-read**: the data files stay as they are, and small Parquet files with
the positions of the deleted rows go next to them, one or more for each data
file that loses rows. This is so whatever the table's `write.delete.mode` says.

- **The rows are still in the files**, also after a `DELETE` without a
  condition, and earlier snapshots show them. To remove them for good, compact
  the table, expire its snapshots and remove the orphan files with Trino or
  Spark.
- **Many deletes make reads slower.** Compact the table from time to time, see
  [Row-level deletes](#row-level-deletes).
- **Other writers.** Deletes of different statements add up. But if another
  writer adds rows while the statement runs, or compacts the files it deletes
  from, it fails with SQLSTATE `40001` and has changed nothing: run it again. To
  let it ignore rows that were added meanwhile, set the table property
  `write.delete.isolation-level` to `snapshot` (the default is `serializable`).
  Trino looks only at new rows that the condition might select, while Arneb
  looks at any.
- The table needs format version 2. Its `write.delete.format.default`, or else
  `write.format.default`, has to be `parquet`. Columns of types Arneb does not
  write are no obstacle, and neither are partitions.
- The positions are kept in memory until the end, as bitmaps of at most one bit
  for each row of the data files, and written early if memory gets short.
- A condition reads the table, so [access rules](/guide/access-control) have to
  allow `SELECT` as well as `DELETE`.

### Updating rows

`UPDATE t [AS a] SET column = value, ... [WHERE ...]` deletes the rows the
condition selects as described [above](#deleting-rows), and writes them with
their new values to new data files, in one snapshot. All that is said there
applies, and:

- Values and condition see the row as it was, and can have subqueries on other
  catalogs. A value is converted like one of an `INSERT`: one that does not fit
  fails the statement, which then changes nothing. So does a `NULL` for a `NOT
  NULL` column.
- A row can move to another partition.
- Arneb has to be able to write all of the table's columns, also those it does
  not set: a table with a `time` column, for instance, is refused.
- **Other writers.** The table property is `write.update.isolation-level`. Also
  with `snapshot`, an `UPDATE` fails with `40001` when another writer has
  deleted or updated rows of the same data files meanwhile. Otherwise a
  row that is gone could come back, or exist twice.
- `UPDATE ... FROM`, `SET (a, b) = ...`, `ORDER BY`, `LIMIT` and `RETURNING` are
  refused. Use a subquery in place of `FROM`.
- It needs the `UPDATE` and the `SELECT` privilege.

### Merging rows

`MERGE` adds, updates and deletes rows in one snapshot, according to what the
rows of another table or query match:

```sql
MERGE INTO t [AS a] USING source [AS s] ON condition
  WHEN MATCHED [AND condition] THEN UPDATE SET column = value, ...
  WHEN MATCHED [AND condition] THEN DELETE
  WHEN NOT MATCHED [AND condition] THEN INSERT [(column, ...)] VALUES (value, ...);
```

The first clause that applies to a source row, and the row of `t` it matches,
says what happens; if none does, nothing happens. What is said about
[`DELETE`](#deleting-rows) and [`UPDATE`](#updating-rows) applies, and:

- **A row is changed once.** If several source rows update or delete the same
  row of `t`, the statement fails with SQLSTATE `21000` and has changed
  nothing. Aggregate the source first. Trino can be less strict when the source
  rows fall under different clauses.
- **Other writers.** The table property is `write.merge.isolation-level`. By
  default two statements that run at the same time cannot both add a row for
  the same key: the second one fails with `40001`. With `snapshot` they can.
- Columns that `INSERT` does not name get `NULL`. Its values and its condition
  can only refer to the source.
- A condition after `WHEN` and a value can have a scalar subquery, but not `IN
  (SELECT ...)` or `EXISTS`. Do that in the source.
- `WHEN NOT MATCHED BY SOURCE`, `DO NOTHING`, `UPDATE SET *`, `INSERT *` and
  `RETURNING` are refused.
- It needs the `SELECT` privilege, and `INSERT`, `UPDATE` and `DELETE` according
  to its clauses.

### Creating tables

New tables have format version 2 and no partitions. `CREATE TABLE` keeps `NOT
NULL`; the columns of CTAS all take `NULL`. The catalog chooses the location. The namespace must exist, and the catalog
must support `stage-create`, as the reference implementation does; one that
does not gets an error.

- `TINYINT` and `SMALLINT` become `int`, `CHAR(n)` becomes `string`.
- Timestamps are kept in microseconds. Finer digits are cut off.
- `WITH (...)` and `PARTITIONED BY` are refused. Make a partitioned table with
  Trino or Spark; Arneb can [write to it](#partitioned-tables).
- Arrays, maps, structs and untyped `NULL` columns are refused. Give the
  latter a type: `CAST(NULL AS VARCHAR) AS note`.
- Two columns may not have the same name, also when only the case differs.

### Dropping tables

`DROP TABLE` takes the table out of the catalog and asks it to keep the files
(`purgeRequested=false`), so that a mistake can be undone with Trino's
`register_table`. What happens to them after that is up to the catalog. To
get rid of the files as well, drop the table with Trino or Spark.

If the catalog's answer is lost, Arneb looks whether the table is still there.
If it is, the error says that the outcome is unknown, and Arneb does not send
the request again by itself.

### Files left behind

A statement that fails deletes its files. If the server is killed while it
writes, or the outcome of a commit is unknown, files can stay behind. They are
not part of the table and no query reads them. Remove them from time to time
with Trino's `ALTER TABLE t EXECUTE remove_orphan_files` or Spark's
`remove_orphan_files`. **Keep the retention longer than your longest
statement**: files of a statement that still runs look the same.

Also give the bucket a lifecycle rule that aborts incomplete multipart
uploads. A killed server cannot do so, and object stores bill their parts
without listing them.

Small statements make small files. Compact a table that gets many of them with
Trino's `ALTER TABLE t EXECUTE optimize` or Spark's `rewrite_data_files`.

### Partitioned tables

`INSERT` writes to partitioned tables, with every transform: `identity`,
`bucket`, `truncate`, `year`, `month`, `day` and `hour`. The partition values
equal those Trino computes for the same rows.

Each partition gets files of its own, and 100 of them are open at a time. When
the rows reach more partitions than that, the files that have waited longest are
closed. If their partitions keep coming back, the table would fill up with tiny
files, so after 1,000 such files the statement fails and writes nothing. Sort
the rows by the partition columns to load many partitions at once:

```sql
INSERT INTO lake.sales.events SELECT * FROM hive.raw.events ORDER BY event_day;
```

On a cluster every task writes the partitions of its own rows, so a partition
gets up to one file per task. The `ORDER BY` helps there too: one task then
writes everything.

### Tables that are refused

Arneb refuses a table it could not write correctly, before it writes a file:

- a format version other than 2;
- a table partitioned by a transform Arneb does not know, or by a `uuid`
  column itself (`bucket(id, 16)` is fine);
- a table with a `struct`, `list`, `map` or `time` column, or one of another
  type Arneb cannot write;
- a table whose `write.format.default` is not Parquet;
- a table whose schema changed between planning and writing. Run the statement
  again.

A sort order is not applied: the rows are correct, but filters skip fewer
files until the table is compacted.

## Time Travel

A query can read a table as it was at an earlier snapshot, with Trino's syntax.
The clause goes behind the table's name and before its alias:

```sql
-- By time: the snapshot that was current then
SELECT * FROM lake.sales.orders FOR TIMESTAMP AS OF TIMESTAMP '2026-12-01 09:00:00';
SELECT * FROM lake.sales.orders FOR TIMESTAMP AS OF current_timestamp - INTERVAL '1' DAY;

-- By snapshot ID, or by the name of a tag or branch
SELECT * FROM lake.sales.orders FOR VERSION AS OF 6289287513460777583;
SELECT * FROM lake.sales.orders FOR VERSION AS OF 'end-of-year';

-- What has changed since
SELECT now.id, old.total, now.total
FROM lake.sales.orders AS now
JOIN lake.sales.orders FOR VERSION AS OF 6289287513460777583 AS old ON now.id = old.id
WHERE now.total <> old.total;

-- Keep the old rows in a table of their own
CREATE TABLE lake.sales.orders_before AS
SELECT * FROM lake.sales.orders FOR VERSION AS OF 6289287513460777583;
```

It works for tables in a Hive Metastore and in a REST catalog.

- **Columns are those of that time.** A column that was added later is not
  there, a dropped one is back, and a renamed one has its old name. This also
  holds for branches. (Trino does the same.) Some format v1 tables do not
  record the schema of a snapshot; those are read with the current columns.
- **The value is a constant**: a literal, a parameter, or an expression without
  columns and subqueries. A `DATE` means midnight, and a date or timestamp
  without a time zone is UTC. A time in the future is refused.
- **Snapshots expire.** Once `expire_snapshots` has removed a snapshot, or if
  the table is younger than the time you ask for, the query fails with an
  error (SQLSTATE `22023`). It never falls back to other rows.
- **Time follows the table's history**, not the time the rows were written: after
  a rollback, a time before it shows what readers saw then.
- **Not for views and `WITH` queries**, nor for the tables of other connectors.
  These are refused. A view's own query may use the clause.

[Metadata tables](#metadata-tables) list the snapshots, tags and branches there
are.

## Metadata Tables

The name of a table with a suffix is a table about its snapshots. The quotes are
needed:

```sql
SELECT snapshot_id, committed_at, operation
FROM lake.sales."orders$snapshots"
ORDER BY committed_at DESC;
```

| Table | Rows | Columns |
|-------|------|---------|
| `"orders$snapshots"` | Every snapshot that has not expired | `committed_at`, `snapshot_id`, `parent_id`, `operation`, `manifest_list`, `summary` (a map) |
| `"orders$history"` | Which snapshot was current, and since when | `made_current_at`, `snapshot_id`, `parent_id`, `is_current_ancestor` |
| `"orders$refs"` | Tags and branches | `name`, `type`, `snapshot_id`, `max_reference_age_in_ms`, `min_snapshots_to_keep`, `max_snapshot_age_in_ms` |

The `summary` says what a snapshot changed, as in `summary['added-records']`.

Names and contents are Trino's. Trino has more of these tables, such as `$files`
and `$partitions`.

- They read the table's metadata file only, so they are fast on tables of any
  size.
- They are not listed by `SHOW TABLES` or `information_schema`, and cannot be
  written to or read at a past version. `CREATE TABLE` refuses a name with one of
  these suffixes.
- With access rules, a user needs `SELECT` on the table and on the name with the
  suffix. A rule for `orders` alone does not cover `orders$snapshots`; one for
  `orders(\$.*)?` covers both.

## Schema Evolution

Arneb matches data-file columns to table columns **by Iceberg field ID**, not
by name or position. So evolved tables read correctly:

| Change | Behavior |
|--------|----------|
| Rename a column | Old files still hold the old name. They're read by field ID and show up under the new name |
| Add a column | Files written before the column existed return `NULL` for it |
| Drop a column | The column disappears from the table. Old files still contain it, and it's ignored |
| Reorder columns | The physical order in each file doesn't matter |
| Widen a type (`int`→`long`, `float`→`double`, decimal precision) | Old values are cast to the current type |

If a data file has no Parquet field IDs (for example, a table migrated from
Hive), Arneb uses the table's `schema.name-mapping.default` property. If that
property isn't set, it matches columns by their current names.

## Type Mapping

| Iceberg | Arneb / Arrow |
|---------|---------------|
| `boolean` | Boolean |
| `int` / `long` | Int32 / Int64 |
| `float` / `double` | Float32 / Float64 |
| `decimal(P,S)` | Decimal128(P,S) |
| `date` | Date32 |
| `timestamp` / `timestamp_ns` | Timestamp(µs / ns) |
| `timestamptz` / `timestamptz_ns` | Timestamp(µs / ns, UTC) |
| `string` | Utf8 |
| `uuid`, `fixed[L]`, `binary` | Binary |
| `struct` / `list` / `map` | Struct / List / Map of the types above |
| `time` | Not supported yet. The column is hidden and a warning is logged, also when the `time` is inside a nested type |

The fields of a struct follow schema changes as columns do, at every level:
renamed and reordered fields read correctly, a field that a data file does not
have is NULL, and a dropped field does not come back under a new one of the
same name. A query reads all of a nested column, even if it uses one field, and
filters on a field do not skip files. See
[Struct Fields](../sql/expressions.md#struct-fields) and
[ARRAY](../sql/expressions.md#array-constructor-and-any-all) for how to read the parts.

## Supported and Unsupported Features

| Feature | Status |
|---------|--------|
| Iceberg tables in a Hive Metastore (via a `hive` catalog) | ✅ |
| Iceberg REST catalogs (via an `iceberg` catalog) | ✅ OAuth2 client credentials, bearer token or no authentication |
| Format v1 and v2 metadata | ✅ |
| Format v3 tables, read-only | ✅ See [below](#format-v3) |
| Current-snapshot reads, pinned per query (consistent across workers) | ✅ |
| Parquet data files | ✅ |
| Schema evolution resolved by field ID | ✅ |
| Default values of columns (format v3, `initial-default`) | ✅ Rows written before the column was added have the default. Not for `list` and `map` columns, where the query fails with an error |
| Row-group pruning and predicate pushdown inside files | ✅ (same Parquet scan as Hive tables) |
| Table statistics for the planner (`total-records`, `total-files-size`) | ✅ |
| File pruning from manifest column bounds / partition values, and manifest pruning from partition summaries | ✅ See [below](#file-pruning) |
| Row-level deletes, format v2 (position and equality delete files, in Parquet) | ✅ See [below](#row-level-deletes) |
| Deletion vectors (format v3) | ✅ See [below](#row-level-deletes) |
| ORC or Avro delete files | ❌ The query fails with an error |
| ORC and Avro data files | ❌ The query fails with an error |
| `INSERT`, `CREATE TABLE` and `DROP TABLE` in a REST catalog | ✅ Off by default, see [Writing](#writing) |
| `INSERT` into tables in a Hive Metastore | ✅ Off by default, see [Tables in a Hive Metastore](#tables-in-a-hive-metastore) |
| `CREATE TABLE` and `DROP TABLE` in a Hive Metastore | ❌ Not supported |
| `DELETE` | ✅ Off by default, format v2; see [Deleting rows](#deleting-rows) |
| `UPDATE` | ✅ Off by default, format v2; see [Updating rows](#updating-rows) |
| `MERGE` | ✅ Off by default, format v2; see [Merging rows](#merging-rows) |
| Time travel (`FOR VERSION AS OF` / `FOR TIMESTAMP AS OF`) | ✅ See [Time Travel](#time-travel) |
| Metadata tables `$snapshots`, `$history`, `$refs` | ✅ See [Metadata Tables](#metadata-tables) |
| Other metadata tables (`$files`, `$partitions`, ...) | ❌ Planned follow-up |
| Glue and JDBC catalogs | ❌ Planned follow-up |

### File pruning

The manifests hold each data file's partition values, and usually the lowest
and highest value and the number of `NULL`s of its columns. A file whose entry
shows that no row can pass the query's filters is not opened, and neither are
delete files that only apply to such files.

- **Filters**: comparisons of a column with a constant, `BETWEEN`, `IN`, and
  `IS [NOT] NULL`, combined with `AND` / `OR`. The filters a join builds at run
  time count too, when they are ready before the file is opened.
- **Partition transforms**: `identity`, `year`, `month`, `day`, `hour`,
  `truncate`, and `bucket` (`=` and `IN` only). You filter on the column
  itself, as in `WHERE created_at >= DATE '2026-01-01'`. Each file is judged
  by the partition spec it was written with.
- **Not used**: bounds of a floating-point column unless the manifest says the
  file has no NaN in it, and conditions that apply a function to the column.

Whole manifests are skipped the same way. The manifest list holds the lowest
and highest partition value of each manifest, so for a filter on a partition
column, a manifest that has none of the wanted partitions is not read. This
works best when each manifest covers few partitions, as after daily loads into
a table partitioned by day. Spark's `rewrite_manifests` and Trino's `ALTER
TABLE t EXECUTE optimize_manifests` regroup the manifests of a table where they
do not. Manifests of delete files are not skipped.

The other manifests are read when the first of their files is scanned, so in
distributed mode the coordinator reads none, and a worker only those of the
files it scans. In a table with delete files, a scan reads all the manifests
it needs at once.

A table of 2 to 1,024 data files in at most 8 manifests is the exception: all its
manifests are read, at the same time, when the scan is set up. They tell the
sizes of the files, and a file with more than its share of the table is then read
by several tasks.

With `--profile`, a scan that skipped files logs an `arneb::profile` event with
`op="IcebergScan"`, `files`, `skipped_files`, `manifests` and
`skipped_manifests`. In distributed mode each worker logs what it skipped
itself.

### Row-level deletes

A merge-on-read `DELETE`, `UPDATE`, or `MERGE` leaves the data files as they
are and writes delete files next to them. Arneb applies all of them while it
scans:

- **Position deletes** (Trino, Spark) name rows by file and position.
- **Equality deletes** (Flink upserts) name rows by the values of some
  columns.
- **Deletion vectors** take the place of position deletes in format v3 tables.
  Each is a bitmap of the deleted rows of one data file. In a table upgraded
  from format v2, a data file with a deletion vector no longer needs its older
  position deletes, and Arneb does not read them for it.

The delete files a scan needs are read once per scan (on a worker: once per
task) and kept in memory until it ends. They count towards the
[query memory limit](/guide/configuration) and cannot spill: a query they do
not fit fails with an out-of-memory error. Many delete files also make every
scan slower, so compact such tables from time to time, for example with
Trino's `ALTER TABLE t EXECUTE optimize` or Spark's `rewrite_data_files`.

The row count the planner estimates with comes from the snapshot's
`total-records`, which still counts deleted rows.

A table with a live delete file Arneb cannot read (an ORC or Avro delete file)
fails with an error rather than return deleted rows. Compacting it makes it
readable. A deletion vector that is damaged, or that does not match its
manifest entry, is an error too.

### Format v3

Arneb reads format v3 tables but does not write them. Columns of the types
that are new in v3 and that Arneb does not know, such as `variant`, are hidden
and a warning is logged.

## Local Walkthrough

The Docker Compose stack includes an Iceberg catalog for Trino
(`docker/trino/catalog/iceberg.properties`) that shares the same HMS and
RustFS. A seed service uses it to create sample Iceberg tables in the `ice`
schema, including partitioned, schema-evolved, and delete-file cases:

```bash
docker compose up -d
docker compose run --rm iceberg-seed            # TPCH_SF=sf1 for 1.5M-row orders
cargo run --bin arneb -- serve --config benchmarks/tpch/tpch-hive.toml
psql -h 127.0.0.1 -p 5432 -c "SELECT o_orderpriority, count(*) FROM datalake.ice.orders GROUP BY 1 ORDER BY 1"
psql -h 127.0.0.1 -p 5432 -c "SELECT * FROM datalake.ice.nation_evolved ORDER BY n_nationkey"
```

| Table | Shape |
|-------|-------|
| `ice.nation` | Plain CTAS |
| `ice.orders` | Identity-partitioned on `o_orderpriority` |
| `ice.nation_evolved` | Promoted `int`→`bigint`, a renamed column, an added column, and several snapshots |
| `ice.orders_deletes` | Has position delete files |

The same tables can live in a REST catalog
(`docker/trino/catalog/iceberg_rest.properties` on the Trino side):

```bash
docker compose up -d iceberg-rest
docker compose run --rm iceberg-rest-seed
```

```toml
[storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"
allow_http = true
access_key_id = "s3admin"
secret_access_key = "s3adminsecret"

[[catalogs]]
name = "lake"
type = "iceberg"
uri = "http://localhost:8181"
default_schema = "ice"
```

Design notes (why a native reader instead of `iceberg-rust`, scan planning,
field-ID resolution) are in `openspec/changes/iceberg-connector/design.md`.
