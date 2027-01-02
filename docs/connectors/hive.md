# Hive Connector

Arneb discovers Hive, Iceberg and Delta tables through [Apache Hive Metastore](https://hive.apache.org/) (HMS 4.x over Thrift) or the AWS Glue Data Catalog.

## Configuration

```toml
[[catalogs]]
name = "datalake"
type = "hive"
metastore_uri = "127.0.0.1:9083"
default_schema = "default"

[catalogs.storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"
allow_http = true
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | yes | Catalog name used in 3-part table references (`catalog.schema.table`) |
| `type` | string | yes | Must be `"hive"` |
| `metastore` | string | no | `"hms"` (default) or `"glue"` |
| `metastore_uri` | string | HMS only | `host:port` of the Hive Metastore Thrift service (no scheme) |
| `region` | string | Glue only | AWS region for Glue requests and signing |
| `catalog_id` | string | no | Glue catalog ID, defaults to the caller's AWS account |
| `endpoint` | string | no | Glue API endpoint override, separate from the S3 endpoint |
| `default_schema` | string | no | Default schema to use when schema is not specified |

### AWS Glue Data Catalog

Arneb has been tested with Moto emulating Glue and RustFS serving the data.
It has not yet been verified against the AWS Glue service.

```toml
[[catalogs]]
name = "lake"
type = "hive"
metastore = "glue"
region = "us-east-1"
# catalog_id = "123456789012"
# endpoint = "http://127.0.0.1:5000"  # local Moto only

[catalogs.storage.s3]
region = "us-east-1"
```

Set `region` on the catalog for Glue and under `storage.s3` for S3. Omit
`metastore_uri` when using Glue. A custom Glue endpoint must be an HTTPS
origin without a path, credentials, query or fragment. HTTP is accepted
only on `localhost`, `127.0.0.1` and `[::1]`.

Glue and S3 use the same credentials. Static `access_key_id` and
`secret_access_key` under `[catalogs.storage.s3]` or `[storage.s3]` take
precedence over `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. For temporary
environment credentials also set `AWS_SESSION_TOKEN`. With no keys configured
the S3 credential provider can use the instance role.

Grant `glue:GetDatabases`, `glue:GetDatabase`, `glue:GetTables`,
`glue:GetTable` and `glue:GetPartitions` on the relevant catalog, databases
and tables. [Column statistics](https://docs.aws.amazon.com/glue/latest/webapi/API_GetColumnStatisticsForTable.html)
also use `glue:GetTable`. Grant `s3:ListBucket` and `s3:GetObject` for the
data and Iceberg metadata locations. Arneb reads files directly and does
not enforce Lake Formation row or column permissions.

Glue lookups treat denied or missing tables as absent. A denied listing
returns no names. Arneb logs denied requests at WARN with the operation,
HTTP status and AWS error code when supplied. Service errors include the
AWS code so operators can distinguish expired credentials from throttling.
Each Glue read gets up to four attempts across transient connection
failures, timeouts, throttling and HTTP 5xx responses. Retries wait 100,
200 and 400 ms. Optional column statistics skip retries for ordinary 5xx
responses and have a one-second budget across all batches. An unavailable
statistics service does not prevent a scan.

An unreadable table reports SQLSTATE `58030` over pgwire. A missing or
hidden table reports `42P01`. A Hive table in Glue needs a storage location.
For an Iceberg table Arneb uses the `metadata_location` table parameter.

## Three-Part Table References

Tables in Hive catalogs use three-part naming:

```sql
SELECT * FROM datalake.demo.cities;
--            ^^^^^^^^ ^^^^ ^^^^^^
--            catalog  schema table
```

With Glue, the schema is the Glue database. Arneb lowercases names for
lookups and uses the names returned by Glue for access checks.

With HMS, the schema is the HMS database, matched the way HMS matches it (trimmed
and lowercased), so `datalake.DEMO.cities` reads `demo.cities`. Arneb reads
from the metastore's default catalog: an HMS catalog-qualified database
name (`"@spark#demo"`) is served only when it names the default catalog's
own database, and reads as missing otherwise. If HMS cannot be reached,
a query fails with an error instead of reporting a missing schema or
table. A database or table an HMS authorization plugin (such as Ranger)
refuses reads as missing (see
[Access Control](/guide/access-control)).

## Storage Formats

HMS and Glue partitions use their own input format and SerDe when
declared. A partition with neither inherits the table's storage format.
One table can contain both Parquet and ORC partitions.
The table itself must use a supported format. A table with neither
an input format nor a SerDe defaults to Parquet.

| Input format / SerDe | Read as |
|----------------------|---------|
| `MapredParquetInputFormat` / `ParquetHiveSerDe` | Parquet |
| `OrcInputFormat` / `OrcSerde` | ORC (Trino's default Hive storage format) |
| anything else (text, Avro, RCFile, ...) | error: `unsupported Hive storage format` |

Both formats are read-only and share the same file listing, splitting and
projection. Hidden files and directories (names starting with `.` or `_`, e.g.
`_SUCCESS`, `.trino-staging/`) are skipped.

### Parquet

- **Column mapping** is by name, case-insensitively, as in Trino. The position of a
  column in a file does not matter, so files written before a column was dropped, or
  by a writer with another column order, are read correctly. A renamed column reads as
  NULL from files written before the rename. Files with the positional names of old
  Hive versions (`_col0`, `_col1`, ...) are mapped by position.
- **Missing columns** (added to the table after a file was written) read as NULL.
- **Type differences**: a column that has another type in the file is cast to the
  table's type. A value that does not fit is an error, never NULL.

### ORC

- **Column mapping** is by name, case-insensitively. Files written by old Hive
  versions with positional names (`_col0`, `_col1`, ...) are mapped by position.
- **Missing columns** (added to the table after a file was written) read as NULL.
- **Type differences** that Hive allows are widened: `tinyint`→`smallint`→`int`→`bigint`,
  integers to `float`/`double`/`decimal`, `float`→`double`, decimal precision/scale
  changes (a value that no longer fits is an error, never NULL). Any other mismatch
  fails the query with an error naming the column, the ORC type and the table type.
- **Types**: `boolean`, `tinyint`, `smallint`, `int`, `bigint`, `float`, `double`,
  `decimal`, `string`/`varchar`/`char`, `binary`, `date`, `timestamp`.
- **Timestamps** are the wall-clock values in the writer time zone recorded in each
  stripe, which is what Hive and Trino return for `timestamp` columns.
- **Compression**: ZLIB, Snappy, LZO, LZ4, Zstd.
- Filters are evaluated above the scan; ORC row-index (min/max) pruning is not
  used yet.

## Partitioned Tables

Partition key columns follow the data columns (`SELECT *` order, as in Hive and
Trino). As in Trino and Hive, a partitioned table reads exactly the partitions
registered in the metastore, each at its own location:

- Planning fetches partition values, locations and formats from the
  metastore. Arneb processes Glue pages in order and stops on the first
  invalid partition. It feeds the JSON to Zstandard in chunks of about
  64 KiB and uses the compressed list only if the encoded size decreases.
  Upgrade workers before the coordinator so that every worker
  can decode compressed lists, honor partition formats and map file columns.
- A partition registered at a custom location, even outside the table directory
  or in another bucket (`ALTER TABLE ... ADD PARTITION ... LOCATION`), is read.
- Directories under the table location that are not registered partitions (files
  written before `ADD PARTITION` / `MSCK REPAIR`, or left behind by a drop) and
  stray files at the table root are ignored.
- `__HIVE_DEFAULT_PARTITION__` reads as NULL. A partition without a location in
  HMS uses Hive's default `key=value` layout under the table location.
  Glue partitions must have an explicit storage location. Each registered
  partition must supply one value per declared key, in declaration order.

Files of a partition that the query's filters rule out are not opened. This
covers conditions on partition columns alone (comparisons, `IN`, `BETWEEN`,
`IS NULL`, casts and functions, combined with `AND` / `OR`) and the filters a
join builds at run time, for example from a small table of dates, when they are
ready before the file is opened. That is usual in distributed mode; a single
process reads two plain tables at the same time, so there the filter comes too
late. With `p = 7 AND id > 0`, the partition key alone rules out other
values of `p`. With `p = 7 OR id > 0`, any partition may contain a match.

For a single scan of a registered Hive table, a static filter such as
`WHERE ds = '2026-12-01'` can also skip listing the other partition
directories. Arneb still fetches all partition entries from the metastore. It sends
only the retained entries to workers. Simple column projections can sit
between the filter and the scan. Scans sharing a table in a self-join or
union, scalar subqueries inside expressions and tables discovered from
directories keep scan-time filtering.

Within a query or worker task, a scan reuses the current source for its
key when the table, schema and scan properties match. Separate tasks
may list the same locations.
Each scan lists up to 16 partition directories concurrently per node.
The order of the resulting files is independent of LIST completion order.

Planning checks the **64 MiB** limit on the uncompressed JSON after
static partition pruning. A filter can bring a larger list under the limit.
Filters that run only at scan time cannot reduce the planned list.
Before dispatch, the complete encoded Flight task must also fit in 64 MiB,
including all scans and the task envelope.

An unsupported partition format raises an error naming the partition
only when a scan needs one of its files. For example, if `p=1` uses
Parquet and `p=2` uses text, `WHERE p = 1` can read the Parquet rows.

With `--profile`, the `HivePartitionPruning` event reports
`partitions_total`, `partitions_kept` and `partitions_pruned` for each
evaluated scan. Sum `splits_skipped` on `HiveScan` events for an execution
attempt to count additional splits skipped at scan time. One file may
have several splits. Partitions removed before listing contribute no splits.

## Unsupported Tables

Hive ACID (transactional) tables are rejected with a clear error rather than
misread: tables with `transactional=true`, locations containing `base_N` /
`delta_N_M` / `delete_delta_N_M` directories, and ACID-layout ORC files.

A column of type `uniontype`, or with a `uniontype` inside, is skipped when the
table is loaded. Glue data columns without a type are also skipped. If all
file columns have positional names such as `_col0` and none matches a table
column by name, skipped columns still occupy their original positions.

A partition key with a missing or unsupported type makes the table
unreadable. Arneb never drops a key to scan the table root.

## Nested Columns

`array`, `map` and `struct` columns of Parquet and ORC files can be queried. See
[Struct Fields](../sql/expressions.md#struct-fields) and
[ARRAY](../sql/expressions.md#array-constructor-and-any-all) for how to read the
parts. The fields of a struct are matched to the table's by name, ignoring case,
at every level: one that a file does not have is NULL, and one that the table
does not have is not read. A `char(n)` inside a nested column is a `varchar`. A
query reads all of a nested column, even if it uses one field.

## Iceberg Tables

Iceberg tables registered in the same metastore (`table_type=ICEBERG`) are
read through the Hive catalog automatically, using their current Iceberg
snapshot rather than a listing of the table location. HMS catalogs with
`writes_enabled = true` also accept [`INSERT`](/connectors/iceberg#tables-in-a-hive-metastore).
Glue catalogs are read-only. See [Iceberg](/connectors/iceberg).

## Delta Lake Tables

Delta tables registered in the same metastore by Spark or Trino
(`spark.sql.sources.provider=delta`) are read through the Hive catalog too, at
the latest version in their transaction log. See
[Delta Lake](/connectors/delta#tables-in-a-hive-metastore).

## Hudi Tables

Copy-on-write Hudi tables in the same metastore are read through the Hive catalog
too, as of their last completed commit. Merge-on-read tables are an error. See
[Hudi](/connectors/hudi#tables-in-a-hive-metastore).

## Storage Configuration

Hive tables are typically stored in object stores. Configure storage credentials either globally or per-catalog:

```toml
# Global storage (used by all catalogs unless overridden)
[storage.s3]
region = "us-east-1"

# Per-catalog override
[catalogs.storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"
allow_http = true
access_key_id = "s3admin"
secret_access_key = "s3adminsecret"
```

Per-catalog settings merge with and override global `[storage]` settings.

## Local Demo Walkthrough

Arneb includes a Docker Compose setup with HMS 4.2.0 and RustFS for local development.

### Prerequisites

- Docker and Docker Compose
- Rust toolchain

### Step 1: Start Services

```bash
docker compose up -d
```

This starts:
- **RustFS** — S3-compatible object store on port `9000` (API) and `9001` (console)
- **Hive Metastore** — HMS 4.2.0 on port `9083`

### Step 2: Seed TPC-H Data

```bash
docker compose run --rm tpch-seed
```

This creates 8 TPC-H tables in the `tpch` schema on RustFS via Trino CTAS.

### Step 3: Start Arneb

```bash
cargo run --bin arneb -- serve --config benchmarks/tpch/tpch-hive.toml
```

The config (`benchmarks/tpch/tpch-hive.toml`) connects to the local HMS and RustFS:

```toml
bind_address = "127.0.0.1"
port = 5432

[storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"
allow_http = true
access_key_id = "s3admin"
secret_access_key = "s3adminsecret"

[[catalogs]]
name = "datalake"
type = "hive"
metastore_uri = "127.0.0.1:9083"
default_schema = "tpch"
```

### Step 4: Run Queries

```bash
psql -h 127.0.0.1 -p 5432 -c "SELECT COUNT(*) FROM datalake.tpch.nation;"
psql -h 127.0.0.1 -p 5432 -c "SELECT COUNT(*) FROM datalake.tpch.lineitem;"
```

### Step 5: Tear Down

```bash
docker compose down
```

## HMS Compatibility

The Hive connector uses auto-generated Thrift bindings from the Hive 4.2.0 IDL. It communicates with HMS using plain TBinaryProtocol (buffered codec), compatible with standard HMS deployments.

The Thrift bindings are in the `hive-metastore` crate. To regenerate after modifying the IDL:

```bash
cargo run -p hive-metastore-thrift-build
```
