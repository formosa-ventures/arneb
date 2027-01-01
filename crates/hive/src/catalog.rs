//! Hive Metastore catalog provider.
//!
//! Implements the `CatalogProvider` / `SchemaProvider` / `TableProvider` traits
//! by talking to a Hive Metastore via Thrift (using the `hive_metastore` crate).

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use hive_metastore::{
    ColumnStatisticsData, Database, GetTableRequest, MetaException, PartitionsRequest, Table,
    TableStatsRequest, ThriftHiveMetastoreClient, ThriftHiveMetastoreClientBuilder,
    ThriftHiveMetastoreGetAllDatabasesException, ThriftHiveMetastoreGetAllTablesException,
    ThriftHiveMetastoreGetDatabaseException, ThriftHiveMetastoreGetPartitionsReqException,
    ThriftHiveMetastoreGetTableReqException,
};
use pilota::FastStr;
use tracing::{debug, warn};
use volo_thrift::MaybeException;

use crate::datasource::{HiveConnectorFactory, LakeTables};
use arneb_catalog::{
    CatalogProvider, ColumnStatistics, SchemaProvider, TableGate, TableLookup, TableProvider,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use arneb_connectors::storage::StorageRegistry;

use crate::datasource::HivePartition;
use crate::hive_type_to_data_type;

// ---------------------------------------------------------------------------
// HiveTableMeta
// ---------------------------------------------------------------------------

/// Extracted metadata for a single Hive table.
#[derive(Debug, Clone)]
pub struct HiveTableMeta {
    /// Database name as HMS stores it (HMS lowercases identifiers, so this
    /// can differ from the name the table was requested by).
    pub db_name: String,
    /// Table name as HMS stores it.
    pub table_name: String,
    /// Columns with their Arneb data types.
    pub columns: Vec<ColumnInfo>,
    /// HDFS / S3 / object-store location from the storage descriptor.
    pub location: String,
    /// Input format class (e.g. `org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat`).
    pub input_format: String,
    /// SerDe class from the storage descriptor (e.g.
    /// `org.apache.hadoop.hive.ql.io.orc.OrcSerde`).
    pub serde_lib: String,
    /// Partition key columns (`PARTITIONED BY`), in declaration order.
    /// The partitions themselves (values and locations) are fetched
    /// separately with [`HmsClient::get_partitions`].
    pub partition_columns: Vec<ColumnInfo>,
    /// Approximate row count, parsed from `Table.parameters["numRows"]`
    /// when HMS recorded it (typically after CTAS, INSERT INTO, or
    /// ANALYZE TABLE COMPUTE STATISTICS). `None` when absent or
    /// unparseable.
    pub row_count: Option<u64>,
    /// Total on-disk byte size, from `Table.parameters["totalSize"]`.
    pub size_bytes: Option<u64>,
    /// Per-column distributional summaries (NDV, nulls, min/max). Populated
    /// from HMS `get_table_statistics_req` when column stats are present.
    /// Empty when HMS hasn't run `ANALYZE TABLE COMPUTE STATISTICS FOR
    /// COLUMNS`. Critical for the cost-based join reorderer's selectivity
    /// estimates — without NDV the planner falls back to a default
    /// (10 000) that systematically over-estimates joins on large tables
    /// and biases reorder toward small-leaf-as-outer (see
    /// `memory/project_joinreorder_disabled.md` Step PR notes).
    pub column_stats: HashMap<String, ColumnStatistics>,
    /// Raw HMS table parameters (e.g. `table_type=ICEBERG`,
    /// `metadata_location=...` for Iceberg tables).
    pub parameters: HashMap<String, String>,
    /// The directory of a Delta table, `None` for any other table.
    pub delta_location: Option<String>,
    /// Whether it is a Hudi table.
    pub hudi: bool,
}

/// Whether this is a Hudi table. Spark's `hudi` source names itself; Hudi's
/// sync from other writers may leave only the input format.
fn is_hudi_table(parameters: &HashMap<String, String>, input_format: &str) -> bool {
    let provider = parameters.get("spark.sql.sources.provider");
    provider.is_some_and(|p| p.eq_ignore_ascii_case("hudi"))
        || input_format.starts_with("org.apache.hudi.")
        || input_format.starts_with("com.uber.hoodie.")
}

/// The directory of a table that Spark's `delta` source or Trino's Delta Lake
/// connector registered, `None` for any other table. Both keep it in the
/// SerDe parameter `path`; the storage descriptor's location can be a
/// placeholder.
fn delta_location(
    parameters: &HashMap<String, String>,
    path: Option<String>,
    location: &str,
) -> Option<String> {
    let provider = parameters.get("spark.sql.sources.provider")?;
    provider
        .eq_ignore_ascii_case("delta")
        .then(|| path.unwrap_or_else(|| location.to_string()))
}

// ---------------------------------------------------------------------------
// HmsClient
// ---------------------------------------------------------------------------

/// Thin wrapper around the Volo-based `hive_metastore` Thrift client.
///
/// All methods translate Thrift errors and HMS exceptions into
/// [`ConnectorError`] for uniform error handling.
pub struct HmsClient {
    pub(crate) client: ThriftHiveMetastoreClient,
}

impl fmt::Debug for HmsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HmsClient").finish_non_exhaustive()
    }
}

impl HmsClient {
    /// Connect to a Hive Metastore at the given `host:port` address.
    /// Accepts either a literal `IP:port` (e.g. `127.0.0.1:9083`) or a
    /// DNS hostname (e.g. `hive-metastore:9083` for docker-compose
    /// service names, k8s service DNS, or any other resolvable host).
    pub async fn new(uri: &str) -> Result<Self, ConnectorError> {
        // `volo`'s ThriftClient `.address()` takes a `SocketAddr`,
        // which `<str>::parse()` only accepts as an IP literal. To
        // support hostnames we resolve via tokio's async resolver
        // first and pick the first address — matches the behaviour
        // of `TcpStream::connect("host:port")`.
        let addr: SocketAddr = tokio::net::lookup_host(uri)
            .await
            .map_err(|e| {
                ConnectorError::ConnectionFailed(format!("invalid HMS address '{uri}': {e}"))
            })?
            .next()
            .ok_or_else(|| {
                ConnectorError::ConnectionFailed(format!(
                    "HMS address '{uri}' resolved to zero addresses"
                ))
            })?;

        let client = ThriftHiveMetastoreClientBuilder::new("hive_metastore")
            .make_codec(volo_thrift::codec::default::DefaultMakeCodec::buffered())
            .address(addr)
            .build();

        debug!("connected to Hive Metastore at {addr}");
        Ok(Self { client })
    }

    /// Return all database names from HMS.
    pub async fn get_all_databases(&self) -> Result<Vec<String>, ConnectorError> {
        let result = self.client.get_all_databases().await.map_err(|e| {
            ConnectorError::ConnectionFailed(format!("HMS get_all_databases failed: {e}"))
        })?;

        match result {
            MaybeException::Ok(dbs) => Ok(dbs.into_iter().map(|s| s.to_string()).collect()),
            // Refused by an authorization plugin: nothing this user may
            // see, as for `get_database` and `get_all_tables`.
            MaybeException::Exception(ThriftHiveMetastoreGetAllDatabasesException::O1(ex))
                if is_authorization_denial(&ex) =>
            {
                debug!("HMS refused get_all_databases: {ex:?}");
                Ok(Vec::new())
            }
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_all_databases exception: {ex:?}"
            ))),
        }
    }

    /// Database `name` as HMS returns it, or `None` when HMS answers
    /// that it does not exist. HMS normalizes the identifier it is given
    /// (trims and lowercases it, and reads a leading `@catalog#db` as a
    /// catalog-qualified name), so the returned name can differ from
    /// `name`. A malformed `@` name, and an authorization plugin's refusal
    /// (see [`is_authorization_denial`]), also read as `None`. Any other
    /// failure (transport, timeout, other `MetaException`) is an error,
    /// never "missing", for `@catalog#db` names too.
    pub async fn get_database(&self, name: &str) -> Result<Option<Database>, ConnectorError> {
        if name.starts_with('@') && !well_formed_catalog_qualified(name) {
            return Ok(None);
        }
        // The plain call, not `get_database_req`: HMS resolves the default
        // catalog for it exactly as it does for `get_all_tables`, which
        // this schema then lists with.
        let result = self
            .client
            .get_database(FastStr::from(name.to_string()))
            .await
            .map_err(|e| {
                ConnectorError::ConnectionFailed(format!("HMS get_database({name}) failed: {e}"))
            })?;
        match result {
            MaybeException::Ok(db) => Ok(Some(db)),
            MaybeException::Exception(ThriftHiveMetastoreGetDatabaseException::O1(_)) => Ok(None),
            MaybeException::Exception(ThriftHiveMetastoreGetDatabaseException::O2(ex))
                if is_authorization_denial(&ex) =>
            {
                debug!("HMS refused get_database({name}): {ex:?}");
                Ok(None)
            }
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_database({name}) exception: {ex:?}"
            ))),
        }
    }

    /// Return all table names in the given database.
    pub async fn get_all_tables(&self, db: &str) -> Result<Vec<String>, ConnectorError> {
        let result = self
            .client
            .get_all_tables(FastStr::from(db.to_string()))
            .await
            .map_err(|e| {
                ConnectorError::ConnectionFailed(format!("HMS get_all_tables({db}) failed: {e}"))
            })?;

        match result {
            MaybeException::Ok(tables) => Ok(tables.into_iter().map(|s| s.to_string()).collect()),
            // Refused by an authorization plugin: nothing this user may see.
            MaybeException::Exception(ThriftHiveMetastoreGetAllTablesException::O1(ex))
                if is_authorization_denial(&ex) =>
            {
                debug!("HMS refused get_all_tables({db}): {ex:?}");
                Ok(Vec::new())
            }
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_all_tables({db}) exception: {ex:?}"
            ))),
        }
    }

    /// Fetch full table metadata and convert HMS column types to Arneb types.
    ///
    /// Uses `get_table_req` (the `_req` variant introduced in Hive 3.x). The
    /// legacy `get_table(dbname, tbl_name)` method was removed in HMS 4.0
    /// (HIVE-26537), so Arneb must use this form to support HMS 4.x and 5.x.
    pub async fn get_table(&self, db: &str, table: &str) -> Result<HiveTableMeta, ConnectorError> {
        self.fetch_table(db, table)
            .await
            .and_then(|stored| table_meta(stored, db, table))
    }

    /// A table as HMS stores it.
    pub(crate) async fn fetch_table(&self, db: &str, table: &str) -> Result<Table, ConnectorError> {
        let req = GetTableRequest {
            db_name: FastStr::from(db.to_string()),
            tbl_name: FastStr::from(table.to_string()),
            capabilities: None,
            cat_name: None,
            valid_write_id_list: None,
            get_column_stats: None,
            processor_capabilities: None,
            processor_identifier: None,
            engine: None,
            id: None,
        };

        let result = self.client.get_table_req(req).await.map_err(|e| {
            ConnectorError::ConnectionFailed(format!("HMS get_table_req({db}.{table}) failed: {e}"))
        })?;

        match result {
            MaybeException::Ok(resp) => Ok(resp.table),
            MaybeException::Exception(ThriftHiveMetastoreGetTableReqException::O2(ex)) => Err(
                ConnectorError::TableNotFound(format!("HMS get_table_req({db}.{table}): {ex:?}")),
            ),
            MaybeException::Exception(ThriftHiveMetastoreGetTableReqException::O1(ex))
                if is_authorization_denial(&ex) =>
            {
                Err(ConnectorError::TableNotFound(format!(
                    "HMS refused get_table_req({db}.{table}): {ex:?}"
                )))
            }
            // Any other `MetaException`: HMS failed to answer, which is
            // not a missing table.
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_table_req({db}.{table}) exception: {ex:?}"
            ))),
        }
    }

    /// Fetch every registered partition of a table: its values (one per
    /// partition column, in order) and its storage location.
    ///
    /// Uses `get_partitions_req`, the request form HMS 4.x serves, and skips
    /// the per-partition column schema to keep the response small.
    pub async fn get_partitions(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Vec<HivePartition>, ConnectorError> {
        let req = PartitionsRequest {
            cat_name: None,
            db_name: FastStr::from(db.to_string()),
            tbl_name: FastStr::from(table.to_string()),
            max_parts: Some(-1),
            valid_write_id_list: None,
            id: None,
            skip_column_schema_for_partition: Some(true),
            include_param_key_pattern: None,
            exclude_param_key_pattern: None,
        };
        let result = self.client.get_partitions_req(req).await.map_err(|e| {
            ConnectorError::ConnectionFailed(format!(
                "HMS get_partitions_req({db}.{table}) failed: {e}"
            ))
        })?;
        // Classified as `get_table` is: the table dropped since (or a
        // refusal) reads as missing, any other failure is an outage, never
        // a missing table.
        let partitions = match result {
            MaybeException::Ok(resp) => resp.partitions,
            MaybeException::Exception(ThriftHiveMetastoreGetPartitionsReqException::O1(ex)) => {
                return Err(ConnectorError::TableNotFound(format!(
                    "HMS get_partitions_req({db}.{table}): {ex:?}"
                )));
            }
            MaybeException::Exception(ThriftHiveMetastoreGetPartitionsReqException::O2(ex))
                if is_authorization_denial(&ex) =>
            {
                return Err(ConnectorError::TableNotFound(format!(
                    "HMS refused get_partitions_req({db}.{table}): {ex:?}"
                )));
            }
            MaybeException::Exception(ex) => {
                return Err(ConnectorError::ConnectionFailed(format!(
                    "HMS get_partitions_req({db}.{table}) exception: {ex:?}"
                )));
            }
        };
        Ok(partitions
            .into_iter()
            .map(|p| HivePartition {
                values: p
                    .values
                    .unwrap_or_default()
                    .into_iter()
                    .map(|v| v.to_string())
                    .collect(),
                location: p
                    .sd
                    .and_then(|sd| sd.location)
                    .map(|l| l.to_string())
                    .unwrap_or_default(),
            })
            .collect())
    }

    /// Fetch per-column statistics (NDV, null count, low/high) for the
    /// given columns. Returns an empty map when HMS lacks stats — this
    /// is normal for freshly-created tables that haven't been
    /// `ANALYZE`d. Errors are converted to empty so a stats fetch
    /// failure doesn't break catalog resolution.
    async fn get_table_column_stats(
        &self,
        db: &str,
        table: &str,
        columns: &[ColumnInfo],
    ) -> Result<HashMap<String, ColumnStatistics>, ConnectorError> {
        if columns.is_empty() {
            return Ok(HashMap::new());
        }
        let col_names: Vec<FastStr> = columns
            .iter()
            .map(|c| FastStr::from(c.name.clone()))
            .collect();
        let req = TableStatsRequest {
            db_name: FastStr::from(db.to_string()),
            tbl_name: FastStr::from(table.to_string()),
            col_names,
            cat_name: None,
            valid_write_id_list: None,
            engine: None,
            id: None,
        };
        let result = self
            .client
            .get_table_statistics_req(req)
            .await
            .map_err(|e| {
                ConnectorError::ConnectionFailed(format!(
                    "HMS get_table_statistics_req({db}.{table}) failed: {e}"
                ))
            })?;
        let stats_objs = match result {
            MaybeException::Ok(resp) => resp.table_stats,
            MaybeException::Exception(_) => return Ok(HashMap::new()),
        };
        let mut out = HashMap::with_capacity(stats_objs.len());
        for obj in stats_objs {
            let name = obj.col_name.to_string();
            let cs = convert_column_stats(&obj.stats_data);
            out.insert(name, cs);
        }
        Ok(out)
    }
}

/// Convert HMS-typed column stats into Arneb's connector-neutral
/// [`ColumnStatistics`]. Only NDV (`num_d_vs`) and null count are
/// extracted; min/max are deferred (would require ScalarValue
/// construction for each Hive type).
fn convert_column_stats(data: &ColumnStatisticsData) -> ColumnStatistics {
    let (ndv, null_count) = match data {
        ColumnStatisticsData::BooleanStats(s) => (Some(2u64), Some(s.num_nulls as u64)),
        ColumnStatisticsData::LongStats(s) => {
            (Some(s.num_d_vs.max(0) as u64), Some(s.num_nulls as u64))
        }
        ColumnStatisticsData::DoubleStats(s) => {
            (Some(s.num_d_vs.max(0) as u64), Some(s.num_nulls as u64))
        }
        ColumnStatisticsData::StringStats(s) => {
            (Some(s.num_d_vs.max(0) as u64), Some(s.num_nulls as u64))
        }
        ColumnStatisticsData::BinaryStats(s) => (None, Some(s.num_nulls as u64)),
        ColumnStatisticsData::DecimalStats(s) => {
            (Some(s.num_d_vs.max(0) as u64), Some(s.num_nulls as u64))
        }
        ColumnStatisticsData::DateStats(s) => {
            (Some(s.num_d_vs.max(0) as u64), Some(s.num_nulls as u64))
        }
        ColumnStatisticsData::TimestampStats(s) => {
            (Some(s.num_d_vs.max(0) as u64), Some(s.num_nulls as u64))
        }
    };
    ColumnStatistics {
        ndv,
        null_fraction: null_count.map(|n| {
            // We don't know total row count here; the cost model can
            // recompute null_fraction from null_count if needed. Store
            // raw null_count via `null_fraction` is wrong; leave None
            // for now (cost model defaults to 0.05).
            let _ = n;
            0.0
        }),
        min_value: None,
        max_value: None,
    }
}

/// Pull `numRows` and `totalSize` out of a Hive `Table.parameters` map.
/// Both are stringly typed; non-numeric or missing values yield `None`.
fn extract_table_stats(
    parameters: Option<&pilota::AHashMap<pilota::FastStr, pilota::FastStr>>,
) -> (Option<u64>, Option<u64>) {
    let Some(params) = parameters else {
        return (None, None);
    };
    let row_count = params
        .get(&pilota::FastStr::from_static_str("numRows"))
        .and_then(|v| v.parse::<u64>().ok());
    let size_bytes = params
        .get(&pilota::FastStr::from_static_str("totalSize"))
        .and_then(|v| v.parse::<u64>().ok());
    (row_count, size_bytes)
}

/// Convert a list of HMS `FieldSchema` to Arneb `ColumnInfo`.
///
/// Columns whose Hive type cannot be mapped are skipped with a warning
/// rather than failing the entire table.
fn convert_field_schemas(
    fields: &[hive_metastore::FieldSchema],
    db: &str,
    table: &str,
) -> Result<Vec<ColumnInfo>, ConnectorError> {
    let mut columns = Vec::with_capacity(fields.len());

    for field in fields {
        let name = field
            .name
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or_default();
        let hive_type = field
            .r#type
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or_default();

        match hive_type_to_data_type(&hive_type) {
            Ok(data_type) => {
                columns.push(ColumnInfo {
                    name,
                    data_type,
                    nullable: true, // Hive columns are nullable by default
                });
            }
            Err(e) => {
                warn!(
                    "skipping column {db}.{table}.{name} with unsupported type '{hive_type}': {e}"
                );
            }
        }
    }

    Ok(columns)
}

// ---------------------------------------------------------------------------
// HiveCatalogProvider
// ---------------------------------------------------------------------------

/// How long a database name resolution is reused. Planning one query
/// looks the same schema up several times (case folding, resolution,
/// statistics) and metadata listings twice per schema; this keeps that to
/// one HMS call. Only found databases are cached, so a new one shows up
/// at once; a dropped one fails at its next table call.
const RESOLVED_TTL: Duration = Duration::from_secs(10);
/// Bound on cached resolutions (the cache is cleared when it is reached).
const RESOLVED_MAX: usize = 1024;

/// Catalog provider backed by a Hive Metastore.
///
/// Each HMS database maps to a schema. Tables within a database are
/// discovered lazily through [`HiveSchemaProvider`]. Iceberg tables
/// (`table_type=ICEBERG`) are redirected to the Iceberg reader, which
/// needs the catalog's storage to load their metadata.
#[derive(Debug)]
pub struct HiveCatalogProvider {
    client: Arc<HmsClient>,
    storage: Arc<StorageRegistry>,
    lake: LakeTables,
    /// Recently resolved database names: name as requested → stored name.
    resolved: Mutex<HashMap<String, (String, Instant)>>,
}

impl HiveCatalogProvider {
    /// Create a new provider from an existing [`HmsClient`] and the
    /// catalog's storage registry.
    pub fn new(client: Arc<HmsClient>, storage: Arc<StorageRegistry>) -> Self {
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

    /// The stored name of the default-catalog database `name` resolves
    /// to; `None` when there is none.
    async fn resolve_database(&self, name: &str) -> Result<Option<String>, ConnectorError> {
        let Some(db) = self.client.get_database(name).await? else {
            return Ok(None);
        };
        let stored = stored_database_name(&db).ok_or_else(|| {
            ConnectorError::ReadError(format!("HMS database {name} came back without a name"))
        })?;
        // HMS read a catalog out of an `@catalog#db` name, but this schema
        // lists and reads its tables from the default catalog. Serve such a
        // name only when it names the default catalog's own database;
        // another catalog's reads as missing.
        if name.contains('@') {
            let plain = self.client.get_database(&stored).await?;
            if !same_catalog(&db, plain.as_ref()) {
                return Ok(None);
            }
        }
        Ok(Some(stored))
    }
}

#[async_trait]
impl CatalogProvider for HiveCatalogProvider {
    async fn schema_names(&self) -> Vec<String> {
        match self.try_schema_names().await {
            Ok(names) => names,
            Err(e) => {
                warn!("failed to list HMS databases: {e}");
                vec![]
            }
        }
    }

    /// An HMS that cannot be asked is an error, not an empty catalog.
    async fn try_schema_names(&self) -> Result<Vec<String>, CatalogError> {
        self.client
            .get_all_databases()
            .await
            .map_err(|e| CatalogError::Unavailable(e.to_string()))
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        match self.try_schema(name).await {
            Ok(schema) => schema,
            Err(e) => {
                warn!("failed to look up HMS database '{name}': {e}");
                None
            }
        }
    }

    /// Looks the database up in HMS and serves it under the name HMS
    /// returns, so every later call and every access check uses the stored
    /// identity, never the (normalized-by-HMS) name as written. `Ok(None)`
    /// only when HMS answers that the database does not exist.
    async fn try_schema(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaProvider>>, CatalogError> {
        let database = match self.cached(name) {
            Some(stored) => stored,
            None => {
                let resolved = self
                    .resolve_database(name)
                    .await
                    .map_err(|e| CatalogError::Unavailable(e.to_string()))?;
                let Some(stored) = resolved else {
                    debug!("HMS database '{name}' not found");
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
    client: Arc<HmsClient>,
    storage: Arc<StorageRegistry>,
    lake: LakeTables,
    database: String,
}

impl HiveSchemaProvider {
    fn new(
        client: Arc<HmsClient>,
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
                warn!("failed to list HMS tables in '{}': {e}", self.database);
                vec![]
            }
        }
    }

    /// An HMS that cannot be asked is an error, not an empty schema, even
    /// when the schema itself came from the name cache.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        self.client
            .get_all_tables(&self.database)
            .await
            .map_err(|e| CatalogError::Unavailable(e.to_string()))
    }

    /// The database name as HMS returned it (see
    /// [`HiveCatalogProvider`]'s `schema`), which `TPCH`, `"tpch "` and
    /// similar normalize to.
    fn canonical_name(&self) -> Option<String> {
        Some(self.database.clone())
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.load(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                warn!("failed to get HMS table '{}.{}': {e}", self.database, name);
                None
            }
        }
    }

    /// Asks `allowed` as soon as HMS returns the table's stored name,
    /// before partitions or Iceberg metadata are read. An unreachable HMS
    /// is `Unavailable`, not a missing table.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        self.load(name, allowed).await
    }
}

/// What reading needs of `hms_table`, requested as `db.table`.
fn table_meta(hms_table: Table, db: &str, table: &str) -> Result<HiveTableMeta, ConnectorError> {
    // The stored names are the identity access rules are checked on:
    // refuse a response without them rather than guess at how HMS
    // normalized the requested ones.
    let stored = |name: Option<&FastStr>, what: &str| {
        name.map(|n| n.to_string())
            .filter(|n| !n.is_empty())
            .ok_or_else(|| {
                ConnectorError::ReadError(format!(
                    "HMS table {db}.{table} came back without a {what}"
                ))
            })
    };
    let db_name = stored(hms_table.db_name.as_ref(), "db_name")?;
    let table_name = stored(hms_table.table_name.as_ref(), "tbl_name")?;
    let parameters = hms_table.parameters.clone();
    let sd = hms_table.sd.ok_or_else(|| {
        ConnectorError::ReadError(format!("table {db}.{table} has no storage descriptor"))
    })?;

    let location = sd.location.map(|s| s.to_string()).unwrap_or_default();
    let input_format = sd.input_format.map(|s| s.to_string()).unwrap_or_default();
    let path = sd
        .serde_info
        .as_ref()
        .and_then(|s| s.parameters.as_ref()?.get("path"))
        .map(|s| s.to_string());
    let serde_lib = sd
        .serde_info
        .and_then(|s| s.serialization_lib)
        .map(|s| s.to_string())
        .unwrap_or_default();

    let hms_cols = sd.cols.unwrap_or_default();
    let columns = convert_field_schemas(&hms_cols, db, table)?;
    let partition_columns =
        convert_field_schemas(&hms_table.partition_keys.unwrap_or_default(), db, table)?;

    let (row_count, size_bytes) = extract_table_stats(parameters.as_ref());
    let parameters: HashMap<String, String> = parameters
        .map(|p| {
            p.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        })
        .unwrap_or_default();

    Ok(HiveTableMeta {
        delta_location: delta_location(&parameters, path, &location),
        hudi: is_hudi_table(&parameters, &input_format),
        db_name,
        table_name,
        columns,
        location,
        input_format,
        serde_lib,
        partition_columns,
        row_count,
        size_bytes,
        column_stats: HashMap::new(),
        parameters,
    })
}

/// `Err(Unavailable)` for an HMS call that failed to get an answer;
/// `Missing` (logged) for any other failure, which reads as missing as
/// it always has (no such table, unsupported metadata).
fn not_found_unless_unreachable(
    e: ConnectorError,
    what: &str,
) -> Result<TableLookup, CatalogError> {
    match e {
        ConnectorError::ConnectionFailed(_) => Err(CatalogError::Unavailable(e.to_string())),
        ConnectorError::TableNotFound(_) => {
            debug!("{what}: {e}");
            Ok(TableLookup::Missing)
        }
        _ => {
            warn!("{what}: {e}");
            Ok(TableLookup::Missing)
        }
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
        let (mut meta, metadata_table) = match iceberg {
            Some((meta, which)) => (meta, Some(which)),
            None => match self.client.get_table(&self.database, name).await {
                Ok(meta) => (meta, None),
                Err(e) => return not_found_unless_unreachable(e, &qualified),
            },
        };
        if !allowed(&meta.db_name, &meta.table_name) {
            return Ok(TableLookup::Denied);
        }
        // Table redirection (as in Trino): Iceberg tables in HMS are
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
                    p.with_canonical_name(meta.db_name.clone(), meta.table_name.clone())
                        .or_metadata_table(metadata_table),
                )),
                Err(e) => {
                    warn!("failed to load Iceberg table '{qualified}': {e}");
                    Ok(TableLookup::Missing)
                }
            };
        }
        // Likewise for Delta tables, whose log says which files are live.
        if let Some(location) = &meta.delta_location {
            let name = Some((meta.db_name.clone(), meta.table_name.clone()));
            return match self.lake.delta.provider(location, name).await {
                Ok(table) => Ok(TableLookup::Found(table)),
                Err(e) => Err(CatalogError::TableUnreadable(format!("{qualified}: {e}"))),
            };
        }
        // And for Hudi tables, whose directory also has earlier versions of
        // the files. The SerDe parameter `path` is not used: renaming a table
        // in Spark leaves the old directory in it.
        if meta.hudi {
            let name = (meta.db_name.clone(), meta.table_name.clone());
            return match self.lake.hudi.provider(&meta.location, name).await {
                Ok(table) => Ok(TableLookup::Found(table)),
                Err(e) => Err(CatalogError::TableUnreadable(format!("{qualified}: {e}"))),
            };
        }
        meta.column_stats = self
            .client
            .get_table_column_stats(&meta.db_name, &meta.table_name, &meta.columns)
            .await
            .unwrap_or_else(|e| {
                warn!("HMS column statistics unavailable for {qualified}: {e}");
                HashMap::new()
            });
        // A partitioned table reads exactly the partitions registered in
        // HMS, each at its own location (as Trino and Hive do), not
        // whatever `key=value` directories sit under the table root.
        let partitions = if meta.partition_columns.is_empty() {
            None
        } else {
            match self.client.get_partitions(&self.database, name).await {
                Ok(p) => Some(p),
                Err(e) => {
                    return not_found_unless_unreachable(
                        e,
                        &format!("HMS partitions of '{qualified}'"),
                    )
                }
            }
        };
        Ok(TableLookup::Found(Arc::new(HiveTableProvider {
            canonical_name: Some((meta.db_name, meta.table_name)),
            transactional: is_transactional(&meta.parameters),
            columns: meta.columns,
            partition_columns: meta.partition_columns,
            partitions,
            location: meta.location,
            input_format: meta.input_format,
            serde_lib: meta.serde_lib,
            row_count: meta.row_count,
            size_bytes: meta.size_bytes,
            column_stats: meta.column_stats,
        })))
    }
}

// ---------------------------------------------------------------------------
// HiveTableProvider
// ---------------------------------------------------------------------------

/// Whether a `MetaException` is an HMS authorization plugin refusing the
/// request (Apache Ranger, storage-based or SQL-standard authorization)
/// rather than HMS failing to answer. Such an object reads as missing to
/// this user (a refused listing as empty), as it did before outages were
/// told apart from missing objects; any other `MetaException` (a
/// backing-database failure, an expired Kerberos ticket or token, ...) is
/// an outage.
///
/// HMS has no typed exception for a refusal, so it is recognized by the
/// explicit refusal phrases the plugins put in the message (a
/// case-insensitive substring match, since the phrase may follow a
/// wrapping exception's class name). Kept narrow on purpose: a bare
/// `AccessControlException` is not enough, because Hadoop raises it for
/// credential failures too (`Client cannot authenticate via:[TOKEN,
/// KERBEROS]`), and those are cluster-wide outages, not per-object
/// refusals. A refusal worded otherwise reads as an outage (the statement
/// fails loudly, nothing is read).
fn is_authorization_denial(ex: &MetaException) -> bool {
    let Some(message) = &ex.message else {
        return false;
    };
    let message = message.to_ascii_lowercase();
    // Authentication failures, never a refusal, whatever else they say.
    let authentication = [
        "cannot authenticate",
        "gssexception",
        "token is expired",
        "token has expired",
        "invalidtoken",
    ];
    if authentication.iter().any(|m| message.contains(m)) {
        return false;
    }
    [
        // Ranger: `Permission denied: user [alice] does not have [SELECT]
        // privilege on [db]`; HDFS/storage-based: `Permission denied:
        // user=alice, access=READ, ...`.
        "permission denied: user",
        // SQL-standard authorization (`HiveAccessControlException`):
        // `Permission denied: Principal [name=alice, type=USER] does not
        // have following privileges ...`.
        "permission denied: principal",
    ]
    .iter()
    .any(|phrase| message.contains(phrase))
}

/// Whether an `@`-prefixed database name is one HMS reads as
/// `@catalog#db` with both parts present. HMS rejects any other `@` name
/// with a `MetaException` (no `#`), or reads a trailing `#` / `!` as a
/// null / empty database: such a name names nothing, so it is answered
/// locally and every exception HMS raises for a well-formed one keeps its
/// meaning (missing, refused, or an outage).
fn well_formed_catalog_qualified(name: &str) -> bool {
    let Some((catalog, db)) = name.strip_prefix('@').and_then(|n| n.split_once('#')) else {
        return false;
    };
    !catalog.is_empty() && !db.is_empty() && !name.ends_with('!')
}

/// The stored name of a database HMS returned; `None` (refused) when HMS
/// leaves it out, rather than guessing at its normalization.
fn stored_database_name(db: &Database) -> Option<String> {
    db.name
        .as_ref()
        .map(|n| n.to_string())
        .filter(|n| !n.is_empty())
}

/// Whether `requested` (looked up as `@catalog#db`) is the database the
/// default catalog serves under the same name (`plain`). Refused when
/// either leaves its catalog out.
fn same_catalog(requested: &Database, plain: Option<&Database>) -> bool {
    match (
        requested.catalog_name.as_ref(),
        plain.and_then(|p| p.catalog_name.as_ref()),
    ) {
        (Some(requested), Some(default)) => requested == default,
        _ => false,
    }
}

/// `true` when HMS marks the table as a Hive ACID (transactional) table.
fn is_transactional(parameters: &HashMap<String, String>) -> bool {
    parameters
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case("transactional") && v.eq_ignore_ascii_case("true"))
}

/// Table provider holding metadata for a single Hive table.
///
/// Exposes the column schema derived from the HMS storage descriptor,
/// followed by the partition key columns (Hive's `SELECT *` order).
/// The location, storage format and partitioning are passed to the scan
/// through [`TableProvider::properties`] (see `crate::datasource::props`).
#[derive(Debug, Clone)]
pub struct HiveTableProvider {
    columns: Vec<ColumnInfo>,
    partition_columns: Vec<ColumnInfo>,
    /// Registered partitions of a partitioned table, from HMS. `None` for an
    /// unpartitioned table, or a partitioned one built without HMS (tests),
    /// whose scan then falls back to `key=value` directory discovery.
    partitions: Option<Vec<HivePartition>>,
    /// Object-store path for the table data.
    pub location: String,
    /// HMS input format class name.
    pub input_format: String,
    /// HMS SerDe class name.
    pub serde_lib: String,
    /// Hive ACID table (`transactional=true`); scans of these are rejected.
    pub transactional: bool,
    /// Approximate row count from HMS `Table.parameters["numRows"]`.
    pub row_count: Option<u64>,
    /// Total on-disk byte size from `Table.parameters["totalSize"]`.
    pub size_bytes: Option<u64>,
    /// Per-column NDV / null-fraction stats from HMS `ANALYZE TABLE`.
    pub column_stats: HashMap<String, ColumnStatistics>,
    /// `(database, table)` as HMS stores them, when loaded from HMS.
    canonical_name: Option<(String, String)>,
}

impl HiveTableProvider {
    /// Create a new table provider from pre-computed metadata.
    pub fn new(columns: Vec<ColumnInfo>, location: String, input_format: String) -> Self {
        Self::with_statistics(columns, location, input_format, None, None)
    }

    /// Create a new table provider with HMS-derived statistics.
    pub fn with_statistics(
        columns: Vec<ColumnInfo>,
        location: String,
        input_format: String,
        row_count: Option<u64>,
        size_bytes: Option<u64>,
    ) -> Self {
        Self {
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

    /// Set the table's registered partitions (values and locations).
    pub fn with_partitions(mut self, partitions: Vec<HivePartition>) -> Self {
        self.partitions = Some(partitions);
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
            p.insert(
                props::PARTITIONS.to_string(),
                crate::datasource::encode_partitions(partitions),
            );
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
    use arneb_common::types::DataType;

    #[test]
    fn hive_table_meta_construction() {
        let meta = HiveTableMeta {
            delta_location: None,
            hudi: false,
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

    /// However HMS normalized the requested name (`HR`, `"hr "`,
    /// `@hive#hr`), the schema is served and checked under the name HMS
    /// returned; a response without a name is refused.
    #[test]
    fn database_identity_is_the_name_hms_returned() {
        let returned = |name: Option<&str>| Database {
            name: name.map(|n| FastStr::from(n.to_string())),
            ..Default::default()
        };
        // What HMS answers for `HR`, `"hr "` and `@hive#hr` alike.
        assert_eq!(
            stored_database_name(&returned(Some("hr"))).as_deref(),
            Some("hr")
        );
        assert_eq!(stored_database_name(&returned(None)), None);
        assert_eq!(stored_database_name(&returned(Some(""))), None);
    }

    #[test]
    fn extract_table_stats_from_hms_parameters() {
        let mut params = pilota::AHashMap::new();
        params.insert(
            pilota::FastStr::from_static_str("numRows"),
            pilota::FastStr::from("60175"),
        );
        params.insert(
            pilota::FastStr::from_static_str("totalSize"),
            pilota::FastStr::from("4194304"),
        );
        let (row_count, size_bytes) = extract_table_stats(Some(&params));
        assert_eq!(row_count, Some(60175));
        assert_eq!(size_bytes, Some(4_194_304));
    }

    #[test]
    fn extract_table_stats_missing_returns_none() {
        let params: pilota::AHashMap<pilota::FastStr, pilota::FastStr> = pilota::AHashMap::new();
        let (row_count, size_bytes) = extract_table_stats(Some(&params));
        assert_eq!(row_count, None);
        assert_eq!(size_bytes, None);
    }

    #[test]
    fn extract_table_stats_unparseable_returns_none() {
        let mut params = pilota::AHashMap::new();
        params.insert(
            pilota::FastStr::from_static_str("numRows"),
            pilota::FastStr::from("not a number"),
        );
        let (row_count, _) = extract_table_stats(Some(&params));
        assert_eq!(row_count, None);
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
    fn convert_field_schemas_basic() {
        let fields = vec![
            hive_metastore::FieldSchema {
                name: Some("id".into()),
                r#type: Some("bigint".into()),
                comment: None,
            },
            hive_metastore::FieldSchema {
                name: Some("name".into()),
                r#type: Some("string".into()),
                comment: Some("user name".into()),
            },
            hive_metastore::FieldSchema {
                name: Some("amount".into()),
                r#type: Some("decimal(10,2)".into()),
                comment: None,
            },
        ];

        let columns = convert_field_schemas(&fields, "test_db", "test_table").unwrap();
        assert_eq!(columns.len(), 3);
        assert_eq!(columns[0].name, "id");
        assert_eq!(columns[0].data_type, DataType::Int64);
        assert!(columns[0].nullable); // Hive default
        assert_eq!(columns[1].name, "name");
        assert_eq!(columns[1].data_type, DataType::Utf8);
        assert_eq!(columns[2].name, "amount");
        assert_eq!(
            columns[2].data_type,
            DataType::Decimal128 {
                precision: 10,
                scale: 2
            }
        );
    }

    #[test]
    fn convert_field_schemas_skips_unsupported() {
        let fields = vec![
            hive_metastore::FieldSchema {
                name: Some("id".into()),
                r#type: Some("int".into()),
                comment: None,
            },
            hive_metastore::FieldSchema {
                name: Some("tags".into()),
                r#type: Some("uniontype<int,string>".into()),
                comment: None,
            },
            hive_metastore::FieldSchema {
                name: Some("value".into()),
                r#type: Some("double".into()),
                comment: None,
            },
        ];

        let columns = convert_field_schemas(&fields, "db", "tbl").unwrap();
        // array<string> should be skipped
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].name, "id");
        assert_eq!(columns[0].data_type, DataType::Int32);
        assert_eq!(columns[1].name, "value");
        assert_eq!(columns[1].data_type, DataType::Float64);
    }

    #[test]
    fn delta_tables_are_told_by_their_provider() {
        let of = |provider: Option<&str>, path: Option<&str>| {
            let parameters = provider
                .map(|p| ("spark.sql.sources.provider".to_string(), p.to_string()))
                .into_iter()
                .collect();
            delta_location(&parameters, path.map(str::to_string), "s3://b/sd")
        };
        // Spark can leave a placeholder in the storage descriptor.
        let path = Some("s3://b/t");
        assert_eq!(of(Some("delta"), path).as_deref(), path);
        assert_eq!(of(Some("DELTA"), None).as_deref(), Some("s3://b/sd"));
        assert_eq!(of(Some("parquet"), path), None);
        assert_eq!(of(None, path), None);
    }

    #[test]
    fn hudi_tables_are_told_by_their_provider_or_input_format() {
        let of = |provider: Option<&str>, input_format: &str| {
            let parameters = provider
                .map(|p| ("spark.sql.sources.provider".to_string(), p.to_string()))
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
    fn convert_field_schemas_empty() {
        let columns = convert_field_schemas(&[], "db", "tbl").unwrap();
        assert!(columns.is_empty());
    }

    /// A provider whose metastore refuses connections (nothing listens on
    /// port 1), standing in for an HMS outage.
    fn unreachable_provider() -> HiveCatalogProvider {
        HiveCatalogProvider::new(
            Arc::new(HmsClient {
                client: ThriftHiveMetastoreClientBuilder::new("test")
                    .address("127.0.0.1:1".parse::<SocketAddr>().unwrap())
                    .build(),
            }),
            Arc::new(StorageRegistry::new()),
        )
    }

    /// An HMS outage is an error from `try_schema`, never a missing
    /// database, so callers such as `SET search_path` can fail on it.
    #[tokio::test]
    async fn an_unreachable_metastore_is_not_a_missing_database() {
        let provider = unreachable_provider();
        let err = provider.try_schema("sales").await.unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
        assert!(provider.schema("sales").await.is_none());
    }

    /// An HMS outage while loading a table is `Unavailable`, not a missing
    /// table; `table()` still reads it as missing (and logs it).
    #[tokio::test]
    async fn an_unreachable_metastore_is_not_a_missing_table() {
        let provider = unreachable_provider();
        provider.remember("sales", "sales");
        let schema = provider.try_schema("sales").await.unwrap().unwrap();
        let err = schema
            .table_if_allowed("orders", &|_, _| true)
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
        assert!(schema.table("orders").await.is_none());
    }

    /// A schema served from the name cache during an outage still reports
    /// the outage when its tables are listed, rather than an empty schema.
    #[tokio::test]
    async fn a_cached_schema_lists_an_outage_as_an_error() {
        let provider = unreachable_provider();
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
        let provider = unreachable_provider();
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

    /// Only an authorization plugin's refusal reads as missing; any other
    /// `MetaException` is an outage.
    #[test]
    fn only_authorization_refusals_read_as_missing() {
        let meta = |m: &str| MetaException {
            message: Some(FastStr::from(m.to_string())),
        };
        for refused in [
            "Permission denied: user [alice] does not have [SELECT] privilege on [restricted]",
            "Permission denied: Principal [name=alice, type=USER] does not have following \
             privileges for operation QUERY",
            "java.security.AccessControlException: Permission denied: user=alice, access=READ",
            "org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException: \
             Permission denied: Principal [name=alice, type=USER] does not have privileges",
        ] {
            assert!(is_authorization_denial(&meta(refused)), "{refused}");
        }
        for outage in [
            "Unable to fetch database: org.postgresql.util.PSQLException: Connection refused",
            "javax.jdo.JDOFatalDataStoreException: Communications link failure",
            "ERROR: permission denied for table DBS",
            // Credential failures: cluster-wide outages, not refusals.
            "org.apache.hadoop.security.AccessControlException: Client cannot authenticate \
             via:[TOKEN, KERBEROS]",
            "java.io.IOException: org.apache.hadoop.security.AccessControlException: \
             Permission denied: user=hive, Client cannot authenticate via:[TOKEN, KERBEROS]",
            "org.apache.hadoop.security.token.SecretManager$InvalidToken: token is expired",
            "javax.security.sasl.SaslException: GSS initiate failed [Caused by GSSException]",
            "org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAuthzPluginException",
            "",
        ] {
            assert!(!is_authorization_denial(&meta(outage)), "{outage}");
        }
        assert!(!is_authorization_denial(&MetaException { message: None }));
    }

    /// A malformed `@` name is missing without asking HMS (the metastore
    /// here is unreachable); a well-formed one is asked, so an outage on
    /// it is an error, not a missing database.
    #[tokio::test]
    async fn catalog_qualified_names_are_missing_only_when_malformed() {
        for malformed in ["@", "@x", "@#", "@#db", "@hive#", "@hive#!"] {
            assert!(!well_formed_catalog_qualified(malformed), "{malformed:?}");
        }
        assert!(well_formed_catalog_qualified("@hive#sales"));
        let provider = unreachable_provider();
        for malformed in ["@", "@x", "@hive#"] {
            assert!(
                provider.try_schema(malformed).await.unwrap().is_none(),
                "{malformed:?}"
            );
        }
        let err = provider.try_schema("@hive#sales").await.unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
    }

    /// `@catalog#db` is served only when HMS puts it in the same catalog as
    /// the plain name `db` (the default catalog the tables are read from).
    #[test]
    fn catalog_qualified_names_must_name_the_default_catalog() {
        let db = |catalog: Option<&str>| Database {
            name: Some(FastStr::from("hr")),
            catalog_name: catalog.map(|c| FastStr::from(c.to_string())),
            ..Default::default()
        };
        assert!(same_catalog(&db(Some("hive")), Some(&db(Some("hive")))));
        // `@spark#hr` while the default catalog's `hr` is in `hive`.
        assert!(!same_catalog(&db(Some("spark")), Some(&db(Some("hive")))));
        // The default catalog has no `hr`.
        assert!(!same_catalog(&db(Some("spark")), None));
        // A server that leaves the catalog out is refused.
        assert!(!same_catalog(&db(None), Some(&db(None))));
        assert!(!same_catalog(&db(Some("hive")), Some(&db(None))));
    }

    #[tokio::test]
    async fn hive_catalog_provider_debug() {
        // Verify Debug is implemented (required by CatalogProvider trait)
        let provider = HiveCatalogProvider {
            client: Arc::new(HmsClient {
                client: ThriftHiveMetastoreClientBuilder::new("test")
                    .address("127.0.0.1:9083".parse::<SocketAddr>().unwrap())
                    .build(),
            }),
            storage: Arc::new(StorageRegistry::new()),
            lake: LakeTables::new(Arc::new(StorageRegistry::new())),
            resolved: Mutex::new(HashMap::new()),
        };
        let debug_str = format!("{provider:?}");
        assert!(debug_str.contains("HiveCatalogProvider"));
    }

    #[tokio::test]
    async fn hive_schema_provider_debug() {
        let provider = HiveSchemaProvider {
            client: Arc::new(HmsClient {
                client: ThriftHiveMetastoreClientBuilder::new("test")
                    .address("127.0.0.1:9083".parse::<SocketAddr>().unwrap())
                    .build(),
            }),
            storage: Arc::new(StorageRegistry::new()),
            lake: LakeTables::new(Arc::new(StorageRegistry::new())),
            database: "default".to_string(),
        };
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

    /// Smoke test: connect to real HMS and call get_all_databases.
    /// Requires: docker compose up -d (HMS on localhost:9083).
    #[tokio::test]
    #[ignore]
    async fn smoke_test_hms_connection() {
        let client = HmsClient::new("127.0.0.1:9083")
            .await
            .expect("failed to connect to HMS");
        let dbs = client
            .get_all_databases()
            .await
            .expect("get_all_databases failed");
        println!("HMS databases: {dbs:?}");
        assert!(
            !dbs.is_empty(),
            "HMS should have at least one database (default)"
        );
    }

    #[test]
    fn convert_all_primitive_hive_types() {
        let type_pairs = vec![
            ("tinyint", DataType::Int8),
            ("smallint", DataType::Int16),
            ("int", DataType::Int32),
            ("bigint", DataType::Int64),
            ("float", DataType::Float32),
            ("double", DataType::Float64),
            ("boolean", DataType::Boolean),
            ("string", DataType::Utf8),
            ("binary", DataType::Binary),
            ("date", DataType::Date32),
        ];

        for (hive_type, expected_dt) in type_pairs {
            let fields = vec![hive_metastore::FieldSchema {
                name: Some("col".into()),
                r#type: Some(hive_type.into()),
                comment: None,
            }];
            let cols = convert_field_schemas(&fields, "db", "tbl").unwrap();
            assert_eq!(
                cols[0].data_type, expected_dt,
                "Hive type '{hive_type}' should map to {expected_dt:?}"
            );
        }
    }
}
