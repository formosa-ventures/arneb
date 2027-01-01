//! Metadata shared by the Hive metastore adapters.

use std::collections::HashMap;
use std::fmt;

use async_trait::async_trait;
use tracing::warn;

use arneb_catalog::ColumnStatistics;
use arneb_common::error::ConnectorError;
use arneb_common::types::ColumnInfo;

use crate::datasource::HivePartition;
use crate::hive_type_to_data_type;

/// Extracted metadata for a single Hive table.
#[derive(Debug, Clone)]
pub struct HiveTableMeta {
    /// Stored database name used for access checks.
    pub db_name: String,
    /// Stored table name used for access checks.
    pub table_name: String,
    /// Columns with their Arneb data types.
    pub columns: Vec<ColumnInfo>,
    /// Original zero-based data column positions, before unsupported fields were skipped.
    pub data_ordinals: Vec<usize>,
    /// HDFS / S3 / object-store location from the storage descriptor.
    pub location: String,
    /// Input format class (e.g. `org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat`).
    pub input_format: String,
    /// SerDe class from the storage descriptor (e.g.
    /// `org.apache.hadoop.hive.ql.io.orc.OrcSerde`).
    pub serde_lib: String,
    /// Partition key columns (`PARTITIONED BY`), in declaration order.
    /// The partition values, locations and optional formats are fetched
    /// separately with [`Metastore::get_partitions`].
    pub partition_columns: Vec<ColumnInfo>,
    /// Approximate row count, parsed from `Table.parameters["numRows"]`
    /// when the metastore provides a valid count.
    pub row_count: Option<u64>,
    /// Total on-disk byte size, from `Table.parameters["totalSize"]`.
    pub size_bytes: Option<u64>,
    /// Statistics supplied with the table, used if a separate lookup fails.
    pub column_stats: HashMap<String, ColumnStatistics>,
    /// Raw metastore parameters (e.g. `table_type=ICEBERG`,
    /// `metadata_location=...` for Iceberg tables).
    pub parameters: HashMap<String, String>,
    /// Directory of the Delta transaction log and data, when applicable.
    pub delta_location: Option<String>,
}

/// Spark may store a placeholder in the storage descriptor. Prefer the
/// SerDe path when the provider marks the table as Delta.
pub(crate) fn delta_location(
    parameters: &HashMap<String, String>,
    path: Option<&str>,
    location: &str,
) -> Option<String> {
    let provider = parameters.get("spark.sql.sources.provider")?;
    provider
        .eq_ignore_ascii_case("delta")
        .then(|| path.unwrap_or(location).to_owned())
}

/// Metadata operations shared by HMS and Glue. Hidden objects read as missing,
/// while service failures return [`ConnectorError::ConnectionFailed`].
#[async_trait]
pub trait Metastore: fmt::Debug + Send + Sync {
    /// List visible databases.
    async fn get_all_databases(&self) -> Result<Vec<String>, ConnectorError>;

    /// Resolve the stored name used for access checks, or return `None` if missing or hidden.
    async fn resolve_database(&self, name: &str) -> Result<Option<String>, ConnectorError>;

    /// List visible tables in a database.
    async fn get_all_tables(&self, db: &str) -> Result<Vec<String>, ConnectorError>;

    /// Fetch a table including its stored database and table names.
    async fn get_table(&self, db: &str, table: &str) -> Result<HiveTableMeta, ConnectorError>;

    /// Fetch registered partition values, locations and optional formats.
    async fn get_partitions(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Vec<HivePartition>, ConnectorError>;

    /// Visit registered partitions in metastore order. Stop on the first
    /// error. Paged metastores can release each page before fetching more.
    async fn visit_partitions(
        &self,
        db: &str,
        table: &str,
        visit: &mut (dyn FnMut(HivePartition) -> Result<(), ConnectorError> + Send),
    ) -> Result<(), ConnectorError> {
        for partition in self.get_partitions(db, table).await? {
            visit(partition)?;
        }

        Ok(())
    }

    /// Fetch optional planner statistics.
    async fn get_table_column_stats(
        &self,
        db: &str,
        table: &str,
        columns: &[ColumnInfo],
    ) -> Result<HashMap<String, ColumnStatistics>, ConnectorError>;
}

/// Pull `numRows` and `totalSize` out of a Hive `Table.parameters` map.
/// Both are strings. Missing or non-numeric values yield `None`.
pub(crate) fn extract_table_stats(
    parameters: &HashMap<String, String>,
) -> (Option<u64>, Option<u64>) {
    let stat = |key: &str| {
        parameters
            .get(key)
            .and_then(|value: &String| value.parse().ok())
    };

    (stat("numRows"), stat("totalSize"))
}

/// Return visible columns and their positions in the metastore declaration.
pub(crate) fn data_columns<T: AsRef<str>>(
    fields: impl IntoIterator<Item = (String, T)>,
    db: &str,
    table: &str,
) -> (Vec<ColumnInfo>, Vec<usize>) {
    let mut columns = Vec::new();
    let mut ordinals = Vec::new();

    for (ordinal, (name, ty)) in fields.into_iter().enumerate() {
        if let Some(column) = hive_column(name, ty.as_ref(), db, table) {
            columns.push(column);
            ordinals.push(ordinal);
        }
    }

    (columns, ordinals)
}

fn hive_column(name: String, hive_type: &str, db: &str, table: &str) -> Option<ColumnInfo> {
    match hive_type_to_data_type(hive_type) {
        Ok(data_type) => Some(ColumnInfo {
            name,
            data_type,
            nullable: true,
        }),
        Err(e) => {
            warn!("skipping column {db}.{table}.{name} with unsupported type '{hive_type}': {e}");
            None
        }
    }
}

// A missing key would shift the remaining values, or turn the table into
// an unpartitioned scan of the root. Never skip unsupported partition keys.
pub(crate) fn partition_column(
    name: String,
    hive_type: &str,
) -> Result<ColumnInfo, ConnectorError> {
    if name.is_empty() {
        return Err(ConnectorError::ReadError("unnamed partition key".into()));
    }

    let data_type = hive_type_to_data_type(hive_type).map_err(|e: ConnectorError| {
        ConnectorError::ReadError(format!("invalid partition key '{name}': {e}"))
    })?;

    Ok(ColumnInfo {
        name,
        data_type,
        nullable: true,
    })
}
