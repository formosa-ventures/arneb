//! A Delta table by its directory.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;
use tracing::warn;

use arneb_catalog::{TableProvider, TableStatistics};
use arneb_common::error::ConnectorError;
use arneb_common::types::ColumnInfo;
use arneb_connectors::file::FormatTable;
use arneb_connectors::parquet_scan;
use arneb_connectors::storage::{StorageRegistry, StorageUri};
use arneb_execution::DataSource;

use crate::datasource::DeltaDataSource;
use crate::snapshot::{totals, DataFile, Snapshot};

/// Table property carrying the version chosen when the query was planned.
/// It travels inside the logical plan, so every node reads that version.
const VERSION_PROP: &str = "delta.version";
/// Table property carrying the ID of the table that was planned.
const TABLE_ID_PROP: &str = "delta.table_id";

/// The Delta table in one directory (local or in an object store).
pub struct DeltaTable {
    storage: Arc<StorageRegistry>,
    location: StorageUri,
    /// The path as it was given, for messages.
    name: String,
    /// The version read last. Its list of files is long to read, and a
    /// version never changes.
    last: Mutex<Option<Version>>,
}

/// A version with its live files.
#[derive(Clone)]
pub(crate) struct Version {
    pub snapshot: Arc<Snapshot>,
    pub files: Arc<Vec<DataFile>>,
}

impl Version {
    fn is(&self, table_id: &str, version: u64) -> bool {
        self.snapshot.version() == version && self.snapshot.table_id() == table_id
    }
}

impl std::fmt::Debug for DeltaTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaTable")
            .field("path", &self.name)
            .finish_non_exhaustive()
    }
}

impl DeltaTable {
    /// The table at `path`, a directory with a `_delta_log`. Nothing is read
    /// yet.
    pub fn new(storage: Arc<StorageRegistry>, path: &str) -> Result<Self, ConnectorError> {
        Ok(Self {
            storage,
            location: StorageUri::parse(path)?,
            name: path.to_string(),
            last: Mutex::new(None),
        })
    }

    async fn with_files(&self, snapshot: Snapshot) -> Result<Version, ConnectorError> {
        Ok(Version {
            files: Arc::new(snapshot.files(&self.storage, &self.location).await?),
            snapshot: Arc::new(snapshot),
        })
    }

    async fn latest(&self) -> Result<Version, ConnectorError> {
        let snapshot = Snapshot::load(&self.storage, &self.location, None).await?;
        let mut last = self.last.lock().await;
        if let Some(last) = &*last {
            if last.is(snapshot.table_id(), snapshot.version()) {
                return Ok(last.clone());
            }
        }
        if !snapshot.skipped.is_empty() {
            warn!(
                path = %self.name,
                "skipping Delta columns with unsupported types: {}",
                snapshot.skipped.join(", ")
            );
        }
        Ok(last.insert(self.with_files(snapshot).await?).clone())
    }

    /// The version that was planned.
    async fn planned(&self, table_id: &str, version: u64) -> Result<Version, ConnectorError> {
        // Held while reading, so the tasks of a query read it once.
        let mut last = self.last.lock().await;
        if let Some(last) = &*last {
            if last.is(table_id, version) {
                return Ok(last.clone());
            }
        }
        let snapshot = Snapshot::load(&self.storage, &self.location, Some(version)).await?;
        if snapshot.table_id() != table_id {
            return Err(ConnectorError::ReadError(format!(
                "the Delta table at '{}' was replaced by another while the query ran; run it again",
                self.name
            )));
        }
        Ok(last.insert(self.with_files(snapshot).await?).clone())
    }
}

#[async_trait]
impl FormatTable for DeltaTable {
    async fn provider(&self) -> Result<Arc<dyn TableProvider>, ConnectorError> {
        let Version { snapshot, files } = self.latest().await?;
        let (row_count, size_bytes) = totals(&files);
        Ok(Arc::new(DeltaTableProvider {
            columns: snapshot.columns.iter().map(|c| c.info.clone()).collect(),
            properties: HashMap::from([
                (VERSION_PROP.to_string(), snapshot.version().to_string()),
                (TABLE_ID_PROP.to_string(), snapshot.table_id().to_string()),
                // Planned here (the coordinator), read on every worker (#157).
                (
                    parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
                    parquet_scan::local_scan_parallelism().to_string(),
                ),
            ]),
            statistics: TableStatistics {
                row_count,
                size_bytes: Some(size_bytes),
                columns: HashMap::new(),
            },
        }))
    }

    async fn data_source(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let planned = properties
            .get(VERSION_PROP)
            .and_then(|v| v.parse().ok())
            .zip(properties.get(TABLE_ID_PROP));
        let Some((version, table_id)) = planned else {
            return Err(ConnectorError::ReadError(format!(
                "the plan has no version for the Delta table at '{}'",
                self.name
            )));
        };
        let version = self.planned(table_id, version).await?;
        // Same partitions on every node (#157).
        let splits_per_file = parquet_scan::splits_per_file(
            version.files.len(),
            parquet_scan::scan_parallelism(properties),
        );
        Ok(Arc::new(DeltaDataSource::new(version, splits_per_file)))
    }
}

/// The version of a Delta table that a query is planned with.
#[derive(Debug)]
pub struct DeltaTableProvider {
    columns: Vec<ColumnInfo>,
    properties: HashMap<String, String>,
    statistics: TableStatistics,
}

impl TableProvider for DeltaTableProvider {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn properties(&self) -> HashMap<String, String> {
        self.properties.clone()
    }

    fn statistics(&self) -> Option<TableStatistics> {
        Some(self.statistics.clone())
    }

    /// Found by its exact configured name only.
    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}
