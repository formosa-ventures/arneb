# Hive Connector

Arneb discovers Hive and Iceberg tables through [Apache Hive Metastore](https://hive.apache.org/) (HMS 4.x over Thrift) or the AWS Glue Data Catalog.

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

Glue lookups treat denied or missing tables as absent. Throttled requests
are retried. Service failures surface as catalog errors. Column statistics
are optional. A Glue statistics lookup has a one-second budget across all
batches. An unavailable statistics service does not prevent a scan.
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

The file format comes from the table's storage descriptor:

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

- The partitions (values and locations) are fetched from the metastore when the query is
  planned and travel with the plan to workers. Large partition lists (64 KiB
  or more as JSON) are compressed with Zstandard if this reduces their
  encoded size. Upgrade workers before the coordinator so that every worker
  can decode compressed lists.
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
late. A condition that also needs a data column does not skip files. The files of every partition
are still listed when the scan is set up, so a table with very many partitions
takes time to start even when most of them are skipped.

## Unsupported Tables

Hive ACID (transactional) tables are rejected with a clear error rather than
misread: tables with `transactional=true`, locations containing `base_N` /
`delta_N_M` / `delete_delta_N_M` directories, and ACID-layout ORC files.
Unsupported data columns such as `array`, `map`, `struct` and `uniontype` are
skipped. An unsupported partition key makes the table unreadable. Arneb
never drops a key and falls back to scanning the table root.

## Iceberg Tables

Iceberg tables registered in the same metastore (`table_type=ICEBERG`) are
read through the Hive catalog automatically, using their current Iceberg
snapshot rather than a listing of the table location. See
[Iceberg](/connectors/iceberg).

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
