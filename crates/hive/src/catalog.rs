//! Hive Metastore catalog provider.
//!
//! Implements the `CatalogProvider` / `SchemaProvider` / `TableProvider` traits
//! for Apache Hive Metastore (Thrift) and AWS Glue.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tracing::{debug, warn};

use arneb_catalog::{
    CatalogProvider, ColumnStatistics, SchemaProvider, TableGate, TableLookup, TableProvider,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use arneb_connectors::storage::StorageRegistry;

use crate::datasource::{HiveConnectorFactory, HivePartition, LakeTables};
pub use crate::hms::HmsClient;
pub use crate::metastore::{HiveTableMeta, Metastore};

/// Whether this is a Hudi table. Spark's `hudi` source names itself; Hudi's
/// sync from other writers may leave only the input format.
fn is_hudi_table(parameters: &HashMap<String, String>, input_format: &str) -> bool {
    let provider = parameters.get("spark.sql.sources.provider");
    provider.is_some_and(|p: &String| p.eq_ignore_ascii_case("hudi"))
        || input_format.starts_with("org.apache.hudi.")
        || input_format.starts_with("com.uber.hoodie.")
}

/// How long a database name resolution is reused. Planning one query
/// looks the same schema up several times (case folding, resolution) and metadata listings twice per schema; this keeps that to
/// one metastore call. Only found databases are cached, so a new one shows up
/// at once; a dropped one fails at its next table call.
const RESOLVED_TTL: Duration = Duration::from_secs(10);
/// Bound on cached resolutions (the cache is cleared when it is reached).
const RESOLVED_MAX: usize = 1024;

/// Catalog provider backed by a Hive Metastore.
///
/// Each metastore database maps to a schema. Tables within a database are
/// discovered lazily through [`HiveSchemaProvider`]. Iceberg, Delta and Hudi
/// tables are redirected to their respective readers.
#[derive(Debug)]
pub struct HiveCatalogProvider {
    client: Arc<dyn Metastore>,
    storage: Arc<StorageRegistry>,
    lake: LakeTables,
    /// Recently resolved database names: name as requested → stored name.
    resolved: Mutex<HashMap<String, (String, Instant)>>,
}

impl HiveCatalogProvider {
    /// Create a new provider from a [`Metastore`] and the
    /// catalog's storage registry.
    pub fn new(client: Arc<dyn Metastore>, storage: Arc<StorageRegistry>) -> Self {
        Self {
            client,
            lake: LakeTables::new(storage.clone()),
            storage,
            resolved: Mutex::new(HashMap::new()),
        }
    }

    /// The factory for the scans of this catalog's tables. It shares what
    /// planning read of Delta and Hudi tables.
    pub fn connector_factory(&self) -> HiveConnectorFactory {
        HiveConnectorFactory::with_lake_tables(self.storage.clone(), self.lake.clone())
    }

    fn cached(&self, name: &str) -> Option<String> {
        let resolved = self.resolved.lock().unwrap();
        let (stored, at) = resolved.get(name)?;
        (at.elapsed() < RESOLVED_TTL).then(|| stored.clone())
    }

    fn remember(&self, name: &str, stored: &str) {
        let mut resolved = self.resolved.lock().unwrap();
        if resolved.len() >= RESOLVED_MAX {
            resolved.clear();
        }
        resolved.insert(name.to_string(), (stored.to_string(), Instant::now()));
    }
}

#[async_trait]
impl CatalogProvider for HiveCatalogProvider {
    async fn schema_names(&self) -> Vec<String> {
        match self.try_schema_names().await {
            Ok(names) => names,
            Err(e) => {
                warn!("failed to list Hive databases: {e}");
                vec![]
            }
        }
    }

    /// An unavailable metastore is an error, not an empty catalog.
    async fn try_schema_names(&self) -> Result<Vec<String>, CatalogError> {
        self.client
            .get_all_databases()
            .await
            .map_err(|e: ConnectorError| CatalogError::Unavailable(e.to_string()))
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        match self.try_schema(name).await {
            Ok(schema) => schema,
            Err(e) => {
                warn!("failed to look up Hive database '{name}': {e}");
                None
            }
        }
    }

    /// Use the stored database name for all later calls and access checks.
    /// Missing or hidden databases resolve to `None`.
    async fn try_schema(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaProvider>>, CatalogError> {
        let database = match self.cached(name) {
            Some(stored) => stored,
            None => {
                let resolved = self
                    .client
                    .resolve_database(name)
                    .await
                    .map_err(|e: ConnectorError| CatalogError::Unavailable(e.to_string()))?;
                let Some(stored) = resolved else {
                    debug!("Hive database '{name}' not found");
                    return Ok(None);
                };
                self.remember(name, &stored);
                stored
            }
        };
        Ok(Some(Arc::new(HiveSchemaProvider::new(
            Arc::clone(&self.client),
            Arc::clone(&self.storage),
            self.lake.clone(),
            database,
        ))))
    }
}

// ---------------------------------------------------------------------------
// HiveSchemaProvider
// ---------------------------------------------------------------------------

/// Schema provider for a single Hive database.
#[derive(Debug)]
pub struct HiveSchemaProvider {
    client: Arc<dyn Metastore>,
    storage: Arc<StorageRegistry>,
    lake: LakeTables,
    database: String,
}

impl HiveSchemaProvider {
    fn new(
        client: Arc<dyn Metastore>,
        storage: Arc<StorageRegistry>,
        lake: LakeTables,
        database: String,
    ) -> Self {
        Self {
            client,
            storage,
            lake,
            database,
        }
    }
}

#[async_trait]
impl SchemaProvider for HiveSchemaProvider {
    async fn table_names(&self) -> Vec<String> {
        match self.try_table_names().await {
            Ok(names) => names,
            Err(e) => {
                warn!("failed to list Hive tables in '{}': {e}", self.database);
                vec![]
            }
        }
    }

    /// An unavailable metastore is an error, not an empty schema, even
    /// when the schema itself came from the name cache.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        self.client
            .get_all_tables(&self.database)
            .await
            .map_err(|e: ConnectorError| CatalogError::Unavailable(e.to_string()))
    }

    /// The stored database name returned by the metastore.
    fn canonical_name(&self) -> Option<String> {
        Some(self.database.clone())
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.load(name, &|_: &str, _: &str| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                warn!("failed to get Hive table '{}.{}': {e}", self.database, name);
                None
            }
        }
    }

    /// Check the stored identity before fetching partitions or Iceberg metadata.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        self.load(name, allowed).await
    }
}

fn table_lookup_error(e: ConnectorError, what: &str) -> Result<TableLookup, CatalogError> {
    match e {
        ConnectorError::ConnectionFailed(_) => Err(CatalogError::Unavailable(e.to_string())),
        ConnectorError::TableNotFound(_) => {
            debug!("{what}: {e}");
            Ok(TableLookup::Missing)
        }
        _ => Err(CatalogError::TableUnreadable(format!("{what}: {e}"))),
    }
}

impl HiveSchemaProvider {
    async fn load(&self, name: &str, allowed: TableGate<'_>) -> Result<TableLookup, CatalogError> {
        let mut name = name;
        let mut iceberg = None;

        // `"orders$snapshots"`, if `orders` is an Iceberg table.
        if let Some((table, which)) = arneb_iceberg::MetadataTable::split(name) {
            match self.client.get_table(&self.database, table).await {
                Ok(meta) if arneb_iceberg::is_iceberg_table(&meta.parameters) => {
                    name = table;
                    iceberg = Some((meta, which));
                }
                Err(e @ ConnectorError::ConnectionFailed(_)) => {
                    return Err(CatalogError::Unavailable(e.to_string()))
                }
                _ => {}
            }
        }

        let qualified = format!("{}.{}", self.database, name);
        let (meta, metadata_table) = match iceberg {
            Some((meta, which)) => (meta, Some(which)),
            None => match self.client.get_table(&self.database, name).await {
                Ok(meta) => (meta, None),
                Err(e) => return table_lookup_error(e, &qualified),
            },
        };

        if !allowed(&meta.db_name, &meta.table_name) {
            return Ok(TableLookup::Denied);
        }

        // Table redirection (as in Trino): Iceberg tables are
        // served by the Iceberg reader. Listing their location as a plain
        // Hive table would read deleted and orphaned files.
        if arneb_iceberg::is_iceberg_table(&meta.parameters) {
            return match arneb_iceberg::IcebergTableProvider::resolve(
                &self.storage,
                &qualified,
                &meta.parameters,
            )
            .await
            {
                Ok(p) => Ok(TableLookup::Found(
                    p.with_canonical_name(meta.db_name, meta.table_name)
                        .or_metadata_table(metadata_table),
                )),
                Err(e) => Err(CatalogError::TableUnreadable(format!("{qualified}: {e}"))),
            };
        }

        // Likewise for Delta tables, whose log says which files are live.
        if let Some(location) = &meta.delta_location {
            let name = Some((meta.db_name, meta.table_name));
            return match self.lake.delta.provider(location, name).await {
                Ok(table) => Ok(TableLookup::Found(table)),
                Err(e) => Err(CatalogError::TableUnreadable(format!("{qualified}: {e}"))),
            };
        }

        // Hudi's timeline selects the live files. Spark can leave a stale
        // SerDe path after a rename, so use the storage descriptor location.
        if is_hudi_table(&meta.parameters, &meta.input_format) {
            let name = (meta.db_name, meta.table_name);

            return match self.lake.hudi.provider(&meta.location, name).await {
                Ok(table) => Ok(TableLookup::Found(table)),
                Err(e) => Err(CatalogError::TableUnreadable(format!("{qualified}: {e}"))),
            };
        }

        // An empty registered list means no files. None permits directory discovery.
        let partitions = if meta.partition_columns.is_empty() {
            None
        } else {
            let mut encoder = crate::datasource::partitions::PartitionEncoder::new();
            let result = self
                .client
                .visit_partitions(
                    &meta.db_name,
                    &meta.table_name,
                    &mut |partition: HivePartition| {
                        partition.validate_key_count(meta.partition_columns.len())?;

                        encoder.push(&partition)
                    },
                )
                .await;

            match result.and_then(|(): ()| encoder.finish()) {
                Ok(encoded) => Some(encoded),
                Err(e) => {
                    return table_lookup_error(e, &format!("Hive partitions of '{qualified}'"))
                }
            }
        };

        let column_stats = self
            .client
            .get_table_column_stats(&meta.db_name, &meta.table_name, &meta.columns)
            .await
            .unwrap_or_else(|e: ConnectorError| {
                warn!("Hive column statistics unavailable for {qualified}: {e}");
                meta.column_stats
            });

        Ok(TableLookup::Found(Arc::new(HiveTableProvider {
            canonical_name: Some((meta.db_name, meta.table_name)),
            transactional: is_transactional(&meta.parameters),
            columns: meta.columns,
            data_ordinals: meta.data_ordinals,
            partition_columns: meta.partition_columns,
            partitions,
            location: meta.location,
            input_format: meta.input_format,
            serde_lib: meta.serde_lib,
            row_count: meta.row_count,
            size_bytes: meta.size_bytes,
            column_stats,
        })))
    }
}

// ---------------------------------------------------------------------------
// HiveTableProvider
// ---------------------------------------------------------------------------

/// `true` when the metastore marks the table as a Hive ACID (transactional) table.
fn is_transactional(parameters: &HashMap<String, String>) -> bool {
    parameters
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case("transactional") && v.eq_ignore_ascii_case("true"))
}

/// Table provider holding metadata for a single Hive table.
///
/// Exposes the column schema derived from the storage descriptor,
/// followed by the partition key columns (Hive's `SELECT *` order).
/// The location, storage format and partitioning are passed to the scan
/// through [`TableProvider::properties`] (see `crate::datasource::props`).
#[derive(Debug, Clone)]
pub struct HiveTableProvider {
    columns: Vec<ColumnInfo>,
    data_ordinals: Vec<usize>,
    partition_columns: Vec<ColumnInfo>,
    /// Registered partitions of a partitioned table, from the metastore. `None` for an
    /// unpartitioned table, or a partitioned one built without a metastore (tests),
    /// whose scan then falls back to `key=value` directory discovery.
    partitions: Option<String>,
    /// Object-store path for the table data.
    pub location: String,
    /// Hive input format class name.
    pub input_format: String,
    /// Hive SerDe class name.
    pub serde_lib: String,
    /// Hive ACID table (`transactional=true`); scans of these are rejected.
    pub transactional: bool,
    /// Approximate row count from the metastore `Table.parameters["numRows"]`.
    pub row_count: Option<u64>,
    /// Total on-disk byte size from `Table.parameters["totalSize"]`.
    pub size_bytes: Option<u64>,
    /// Per-column NDV / null-fraction stats from the metastore.
    pub column_stats: HashMap<String, ColumnStatistics>,
    /// `(database, table)` as stored by the metastore.
    canonical_name: Option<(String, String)>,
}

impl HiveTableProvider {
    /// Create a new table provider from pre-computed metadata.
    pub fn new(columns: Vec<ColumnInfo>, location: String, input_format: String) -> Self {
        Self::with_statistics(columns, location, input_format, None, None)
    }

    /// Create a new table provider with metastore statistics.
    pub fn with_statistics(
        columns: Vec<ColumnInfo>,
        location: String,
        input_format: String,
        row_count: Option<u64>,
        size_bytes: Option<u64>,
    ) -> Self {
        Self {
            data_ordinals: (0..columns.len()).collect(),
            columns,
            partition_columns: Vec::new(),
            partitions: None,
            location,
            input_format,
            serde_lib: String::new(),
            transactional: false,
            row_count,
            size_bytes,
            column_stats: HashMap::new(),
            canonical_name: None,
        }
    }

    /// Set the SerDe class name (used with the input format to detect the
    /// file format).
    pub fn with_serde_lib(mut self, serde_lib: impl Into<String>) -> Self {
        self.serde_lib = serde_lib.into();
        self
    }

    /// Set the partition key columns; they are appended to the schema.
    pub fn with_partition_columns(mut self, partition_columns: Vec<ColumnInfo>) -> Self {
        self.partition_columns = partition_columns;
        self
    }

    /// Set the registered partition values, locations and optional formats.
    pub fn with_partitions(mut self, partitions: Vec<HivePartition>) -> Self {
        self.partitions = Some(crate::datasource::encode_partitions(&partitions));
        self
    }

    /// Mark the table as Hive ACID (`transactional=true`).
    pub fn with_transactional(mut self, transactional: bool) -> Self {
        self.transactional = transactional;
        self
    }

    /// Return the object-store location of this table.
    pub fn location(&self) -> &str {
        &self.location
    }

    /// Return the input format class string.
    pub fn input_format(&self) -> &str {
        &self.input_format
    }

    /// Check if this table uses Parquet storage.
    pub fn is_parquet(&self) -> bool {
        self.input_format.contains("Parquet") || self.input_format.contains("parquet")
    }
}

impl TableProvider for HiveTableProvider {
    fn canonical_name(&self) -> Option<(String, String)> {
        self.canonical_name.clone()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        let mut schema = self.columns.clone();
        schema.extend(self.partition_columns.iter().cloned());
        schema
    }

    fn properties(&self) -> std::collections::HashMap<String, String> {
        use crate::datasource::props;
        let mut p = std::collections::HashMap::new();
        p.insert(props::LOCATION.to_string(), self.location.clone());
        p.insert(props::INPUT_FORMAT.to_string(), self.input_format.clone());

        if self.data_ordinals.iter().copied().ne(0..self.columns.len()) {
            p.insert(
                props::DATA_ORDINALS.to_owned(),
                serde_json::to_string(&self.data_ordinals)
                    .expect("column ordinals serialize to JSON"),
            );
        }

        if !self.serde_lib.is_empty() {
            p.insert(props::SERDE_LIB.to_string(), self.serde_lib.clone());
        }
        if !self.partition_columns.is_empty() {
            p.insert(
                props::PARTITION_COLUMNS.to_string(),
                self.partition_columns.len().to_string(),
            );
        }
        if let Some(partitions) = &self.partitions {
            p.insert(props::PARTITIONS.to_string(), partitions.clone());
        }

        if self.transactional {
            p.insert(props::TRANSACTIONAL.to_string(), "true".to_string());
        }

        // Planned here (the coordinator), read on every worker (#157).
        p.insert(
            arneb_connectors::parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
            arneb_connectors::parquet_scan::local_scan_parallelism().to_string(),
        );
        p
    }

    fn statistics(&self) -> Option<arneb_catalog::TableStatistics> {
        if self.row_count.is_none() && self.size_bytes.is_none() && self.column_stats.is_empty() {
            return None;
        }
        Some(arneb_catalog::TableStatistics {
            row_count: self.row_count,
            size_bytes: self.size_bytes,
            columns: self.column_stats.clone(),
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metastore::{delta_location, extract_table_stats};
    use arneb_common::types::DataType;

    #[test]
    fn hive_table_meta_construction() {
        let meta = HiveTableMeta {
            data_ordinals: vec![0, 1],
            delta_location: None,
            db_name: "db".to_string(),
            table_name: "table".to_string(),
            columns: vec![
                ColumnInfo {
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
                ColumnInfo {
                    name: "name".to_string(),
                    data_type: DataType::Utf8,
                    nullable: true,
                },
            ],
            location: "s3://bucket/warehouse/db/table".to_string(),
            input_format: "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
                .to_string(),
            serde_lib: "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe".to_string(),
            partition_columns: vec![],
            row_count: None,
            size_bytes: None,
            column_stats: HashMap::new(),
            parameters: HashMap::new(),
        };

        assert_eq!(meta.columns.len(), 2);
        assert_eq!(meta.columns[0].name, "id");
        assert_eq!(meta.columns[1].data_type, DataType::Utf8);
        assert!(meta.location.starts_with("s3://"));
        assert!(meta.input_format.contains("Parquet"));
    }

    #[test]
    fn table_statistics_parse_each_parameter_independently() {
        let mut params = HashMap::from([
            ("numRows".to_owned(), "60175".to_owned()),
            ("totalSize".to_owned(), "4194304".to_owned()),
        ]);
        assert_eq!(extract_table_stats(&params), (Some(60175), Some(4_194_304)));

        params.insert("numRows".into(), "not a number".into());
        assert_eq!(extract_table_stats(&params), (None, Some(4_194_304)));
        assert_eq!(extract_table_stats(&HashMap::new()), (None, None));
    }

    #[test]
    fn hive_table_provider_statistics_present_when_set() {
        let provider = HiveTableProvider::with_statistics(
            vec![ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            }],
            "/tmp/t".to_string(),
            "parquet".to_string(),
            Some(6_000_000),
            Some(64 * 1024 * 1024),
        );
        let stats = provider.statistics().expect("statistics should be Some");
        assert_eq!(stats.row_count, Some(6_000_000));
        assert_eq!(stats.size_bytes, Some(64 * 1024 * 1024));
    }

    #[test]
    fn hive_table_provider_statistics_none_when_unset() {
        let provider = HiveTableProvider::new(
            vec![ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            }],
            "/tmp/t".to_string(),
            "parquet".to_string(),
        );
        assert!(provider.statistics().is_none());
    }

    #[test]
    fn hive_table_provider_records_the_planning_scan_parallelism() {
        use arneb_connectors::parquet_scan;
        let provider = HiveTableProvider::new(
            vec![ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            }],
            "/tmp/t".to_string(),
            "parquet".to_string(),
        );
        let props = provider.properties();
        assert_eq!(
            props.get(parquet_scan::SCAN_PARALLELISM_PROPERTY),
            Some(&parquet_scan::local_scan_parallelism().to_string())
        );
    }

    #[test]
    fn hive_table_provider_schema() {
        let provider = HiveTableProvider::new(
            vec![
                ColumnInfo {
                    name: "col_a".to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                },
                ColumnInfo {
                    name: "col_b".to_string(),
                    data_type: DataType::Float64,
                    nullable: false,
                },
            ],
            "/data/warehouse/test_table".to_string(),
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat".to_string(),
        );

        let schema = provider.schema();
        assert_eq!(schema.len(), 2);
        assert_eq!(schema[0].name, "col_a");
        assert_eq!(schema[0].data_type, DataType::Int32);
        assert!(schema[0].nullable);
        assert_eq!(schema[1].name, "col_b");
        assert_eq!(schema[1].data_type, DataType::Float64);
        assert!(!schema[1].nullable);
    }

    #[test]
    fn hive_table_provider_is_parquet() {
        let parquet_provider = HiveTableProvider::new(
            vec![],
            "/data/table".to_string(),
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat".to_string(),
        );
        assert!(parquet_provider.is_parquet());

        let text_provider = HiveTableProvider::new(
            vec![],
            "/data/table".to_string(),
            "org.apache.hadoop.mapred.TextInputFormat".to_string(),
        );
        assert!(!text_provider.is_parquet());
    }

    #[test]
    fn hive_table_provider_location_and_format() {
        let provider = HiveTableProvider::new(
            vec![],
            "s3://my-bucket/warehouse/db/tbl".to_string(),
            "MapredParquetInputFormat".to_string(),
        );
        assert_eq!(provider.location(), "s3://my-bucket/warehouse/db/tbl");
        assert_eq!(provider.input_format(), "MapredParquetInputFormat");
    }

    #[test]
    fn hudi_tables_are_told_by_their_provider_or_input_format() {
        let of = |provider: Option<&str>, input_format: &str| {
            let parameters = provider
                .map(|p: &str| ("spark.sql.sources.provider".to_string(), p.to_string()))
                .into_iter()
                .collect();
            is_hudi_table(&parameters, input_format)
        };
        let parquet = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";
        assert!(of(Some("hudi"), ""));
        assert!(of(None, "org.apache.hudi.hadoop.HoodieParquetInputFormat"));
        assert!(of(
            None,
            "org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat"
        ));
        assert!(!of(None, parquet));
        assert!(!of(Some("parquet"), parquet));
    }

    #[test]
    fn delta_tables_are_told_by_their_provider() {
        let of = |provider: Option<&str>, path: Option<&str>| {
            let parameters = provider
                .map(|p: &str| ("spark.sql.sources.provider".to_string(), p.to_string()))
                .into_iter()
                .collect();
            delta_location(&parameters, path, "s3://b/sd")
        };
        // Spark can leave a placeholder in the storage descriptor.
        let path = Some("s3://b/t");
        assert_eq!(of(Some("delta"), path).as_deref(), path);
        assert_eq!(of(Some("DELTA"), None).as_deref(), Some("s3://b/sd"));
        assert_eq!(of(Some("parquet"), path), None);
        assert_eq!(of(None, path), None);
    }

    /// A provider whose metastore refuses connections (nothing listens on
    /// port 1), standing in for an HMS outage.
    async fn unreachable_provider() -> HiveCatalogProvider {
        HiveCatalogProvider::new(
            Arc::new(HmsClient::new("127.0.0.1:1").await.unwrap()),
            Arc::new(StorageRegistry::new()),
        )
    }

    /// An HMS outage is an error from `try_schema`, never a missing
    /// database, so callers such as `SET search_path` can fail on it.
    #[tokio::test]
    async fn an_unreachable_metastore_is_not_a_missing_database() {
        let provider = unreachable_provider().await;
        let err = provider.try_schema("sales").await.unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
        assert!(provider.schema("sales").await.is_none());
    }

    /// An HMS outage while loading a table is `Unavailable`, not a missing
    /// table; `table()` still reads it as missing (and logs it).
    #[tokio::test]
    async fn an_unreachable_metastore_is_not_a_missing_table() {
        let provider = unreachable_provider().await;
        provider.remember("sales", "sales");
        let schema = provider.try_schema("sales").await.unwrap().unwrap();
        let err = schema
            .table_if_allowed("orders", &|_: &str, _: &str| true)
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
        assert!(schema.table("orders").await.is_none());
    }

    /// A schema served from the name cache during an outage still reports
    /// the outage when its tables are listed, rather than an empty schema.
    #[tokio::test]
    async fn a_cached_schema_lists_an_outage_as_an_error() {
        let provider = unreachable_provider().await;
        provider.remember("sales", "sales");
        let schema = provider.try_schema("sales").await.unwrap().unwrap();
        let err = schema.try_table_names().await.unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
        let err = provider.try_schema_names().await.unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
    }

    /// A resolution is reused within its TTL (no HMS call: the metastore
    /// here is unreachable) and asked again after it.
    #[tokio::test]
    async fn resolved_database_names_are_reused_briefly() {
        let provider = unreachable_provider().await;
        provider.remember("TPCH", "tpch");
        let schema = provider.try_schema("TPCH").await.unwrap().unwrap();
        assert_eq!(schema.canonical_name().as_deref(), Some("tpch"));

        let stale = Instant::now()
            .checked_sub(RESOLVED_TTL + Duration::from_secs(1))
            .unwrap();
        provider
            .resolved
            .lock()
            .unwrap()
            .insert("TPCH".into(), ("tpch".into(), stale));
        assert!(provider.try_schema("TPCH").await.is_err());
    }

    #[tokio::test]
    async fn hive_catalog_provider_debug() {
        let provider = unreachable_provider().await;
        let debug_str = format!("{provider:?}");
        assert!(debug_str.contains("HiveCatalogProvider"));
    }

    #[tokio::test]
    async fn hive_schema_provider_debug() {
        let catalog = unreachable_provider().await;
        let provider = HiveSchemaProvider::new(
            catalog.client,
            catalog.storage,
            catalog.lake,
            "default".into(),
        );
        let debug_str = format!("{provider:?}");
        assert!(debug_str.contains("HiveSchemaProvider"));
    }

    #[test]
    fn hive_table_provider_trait_object() {
        let provider: Arc<dyn TableProvider> = Arc::new(HiveTableProvider::new(
            vec![ColumnInfo {
                name: "x".to_string(),
                data_type: DataType::Boolean,
                nullable: true,
            }],
            "/tmp/data".to_string(),
            "TextInputFormat".to_string(),
        ));
        assert_eq!(provider.schema().len(), 1);
        assert_eq!(provider.schema()[0].name, "x");
    }

    #[test]
    fn hive_table_provider_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<HiveTableProvider>();
        assert_send_sync::<HiveTableMeta>();
        assert_send_sync::<HiveCatalogProvider>();
        assert_send_sync::<HiveSchemaProvider>();
        assert_send_sync::<HmsClient>();
    }
}
