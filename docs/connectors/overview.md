# Connectors Overview

Arneb uses a trait-based connector system to abstract data access. All data sources — local files, cloud object stores, and external catalogs — implement the same interface.

## The DataSource Trait

Every connector implements the `DataSource` trait:

```rust
#[async_trait]
pub trait DataSource: Send + Sync + Debug {
    fn schema(&self) -> Vec<ColumnInfo>;
    async fn scan(&self, ctx: &ScanContext) -> Result<SendableRecordBatchStream, ExecutionError>;
}
```

- `schema()` returns the column definitions for the data source
- `scan()` produces an async stream of Arrow `RecordBatch` values

## Connector Registration

Connectors are registered through the `ConnectorFactory` and `ConnectorRegistry` traits. The server automatically wires up connectors based on your configuration:

- **File connector**: Activated for `[[tables]]` entries with local paths
- **Object store connector**: Activated for `[[tables]]` entries with `s3://`, `gs://`, or `az://` paths
- **Hive connector**: Activated for `[[catalogs]]` entries with `type = "hive"`
- **Iceberg reader**: Used automatically by a `hive` catalog for tables with `table_type=ICEBERG` (`INSERT` if `writes_enabled`)
- **Iceberg REST catalog**: Activated for `[[catalogs]]` entries with `type = "iceberg"` (`INSERT`, `CREATE TABLE` and `DROP TABLE` if `writes_enabled`)
- **Delta Lake reader**: Activated for `[[tables]]` entries with `format = "delta"`, and for Delta tables in a Hive Metastore (read-only)
- **Hudi reader**: Activated for `[[tables]]` entries with `format = "hudi"` and Hudi tables in a `hive` catalog (read-only)
- **PostgreSQL connector**: Activated for `[[catalogs]]` entries with `type = "postgresql"` (read-only)
- **MySQL connector**: Activated for `[[catalogs]]` entries with `type = "mysql"` (read-only)
- **ClickHouse connector**: Activated for `[[catalogs]]` entries with `type = "clickhouse"` (read-only)
- **SQL Server connector**: Activated for `[[catalogs]]` entries with `type = "sqlserver"` (read-only)
- **Oracle connector**: Activated for `[[catalogs]]` entries with `type = "oracle"` (read-only)
- **Kafka connector**: Activated for `[[catalogs]]` entries with `type = "kafka"` (read-only)
- **MongoDB connector**: Activated for `[[catalogs]]` entries with `type = "mongodb"` (read-only)
- **Elasticsearch connector**: Activated for `[[catalogs]]` entries with `type = "elasticsearch"` or `"opensearch"` (read-only)

## Pushdown Optimization

Arneb pushes operations down into connectors when supported:

| Pushdown | Description | Benefit |
|----------|-------------|---------|
| **Filter pushdown** | WHERE conditions pushed to the scan level | Reduces data read from disk/network |
| **Projection pushdown** | Only requested columns are read | Reduces I/O for wide tables |
| **Limit pushdown** | LIMIT applied at scan level | Short-circuits reading early |

Connectors apply as many pushdown hints as they support. The query engine always applies any remaining operations above the scan, so correctness is guaranteed regardless of connector support.

## Available Connectors

- [File Connector](/connectors/file) — CSV and Parquet from local filesystem
- [Object Store](/connectors/object-store) — S3, GCS, and Azure Blob Storage
- [Hive](/connectors/hive) — Hive Metastore catalog with automatic table discovery
- [Iceberg](/connectors/iceberg) — Apache Iceberg tables tracked by a Hive Metastore or an Iceberg REST catalog (current or an earlier snapshot; `INSERT`, and with a REST catalog `CREATE TABLE` and `DROP TABLE`)
- [Delta Lake](/connectors/delta) — Delta tables by their directory or in a Hive Metastore, local or in an object store (latest version, read-only)
- [Hudi](/connectors/hudi) — copy-on-write Apache Hudi tables in a Hive Metastore or by their directory, local or in an object store (latest commit, read-only)
- [PostgreSQL](/connectors/postgresql) — a PostgreSQL database as a read-only catalog, with filter/projection/limit pushdown and parallel key-range reads
- [MySQL](/connectors/mysql) — a MySQL server (or [MariaDB, StarRocks or Doris](/connectors/mysql#mariadb-starrocks-and-doris)) as a read-only catalog (one schema per database), with collation-aware filter pushdown and parallel key-range reads
- [ClickHouse](/connectors/clickhouse) — a ClickHouse server as a read-only catalog (one schema per database), read as Arrow over HTTP, with filter, aggregate and TopN pushdown
- [SQL Server](/connectors/sqlserver) — a SQL Server database as a read-only catalog, with filter pushdown and parallel key-range reads
- [Oracle](/connectors/oracle) — an Oracle database as a read-only catalog (one schema per user), with filter pushdown and parallel key-range reads; no Oracle client needed
- [Kafka](/connectors/kafka) — the topics of a Kafka cluster as a read-only catalog, read up to where they end when the query is planned
- [MongoDB](/connectors/mongodb) — the collections of a MongoDB deployment as a read-only catalog, with columns found in the documents
- [Elasticsearch and OpenSearch](/connectors/elasticsearch) — a cluster as a read-only catalog (one table per index, alias or data stream), with filter, aggregate and TopN pushdown and parallel slices
