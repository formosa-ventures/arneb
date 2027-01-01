//! A Hudi table by its directory.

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

use crate::datasource::HudiDataSource;
use crate::snapshot::{Commits, Directory, Snapshot};
use crate::timeline::ReadPoint;

/// Table properties carrying what was chosen when the query was planned: the
/// last commit, and those before it that had not completed. They travel
/// inside the logical plan, so every node reads the same commits.
const INSTANT_PROP: &str = "hudi.instant";
const PENDING_PROP: &str = "hudi.pending";
/// Table property carrying [`Snapshot::fingerprint`]: a node that does not
/// find the files that were planned fails.
const FINGERPRINT_PROP: &str = "hudi.files";

/// Table property carrying the directory of a table of [`HudiTables`].
const LOCATION_PROP: &str = "hudi.location";
/// Tables whose last state [`HudiTables`] keeps.
const KEPT_TABLES: usize = 16;

/// Hudi tables that a metastore names by their directories.
pub struct HudiTables {
    storage: Arc<StorageRegistry>,
    /// Those used last, the latest at the end.
    recent: std::sync::Mutex<Vec<Arc<HudiTable>>>,
}

impl std::fmt::Debug for HudiTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HudiTables").finish_non_exhaustive()
    }
}

impl HudiTables {
    /// Tables whose directories are in `storage`.
    pub fn new(storage: Arc<StorageRegistry>) -> Self {
        Self {
            storage,
            recent: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn table(&self, location: &str) -> Result<Arc<HudiTable>, ConnectorError> {
        let mut recent = self.recent.lock().unwrap();
        let table = match recent.iter().position(|t| t.directory.name == location) {
            Some(at) => recent.remove(at),
            None => Arc::new(HudiTable::new(self.storage.clone(), location)?),
        };
        if recent.len() >= KEPT_TABLES {
            recent.remove(0);
        }
        recent.push(table.clone());
        Ok(table)
    }

    /// The last commit of the table at `location`, for planning a query.
    /// `canonical_name` is its schema and name in the metastore.
    pub async fn provider(
        &self,
        location: &str,
        canonical_name: (String, String),
    ) -> Result<Arc<dyn TableProvider>, ConnectorError> {
        let mut provider = self.table(location)?.latest_provider().await?;
        provider
            .properties
            .insert(LOCATION_PROP.to_string(), location.to_string());
        provider.canonical_name = Some(canonical_name);
        Ok(Arc::new(provider))
    }

    /// The data source of a scan planned with [`Self::provider`], `None` if
    /// `properties` are of another kind of table.
    pub async fn data_source(
        &self,
        properties: &HashMap<String, String>,
    ) -> Option<Result<Arc<dyn DataSource>, ConnectorError>> {
        let location = properties.get(LOCATION_PROP)?;
        Some(match self.table(location) {
            Ok(table) => table.data_source(properties).await,
            Err(e) => Err(e),
        })
    }
}

/// The Hudi table in one directory (local or in an object store).
pub struct HudiTable {
    directory: Directory,
    state: Mutex<State>,
}

/// What was read last. Listing a table's files takes long, and what it has at
/// one point of its timeline never changes.
#[derive(Default)]
struct State {
    last: Option<Read>,
    commits: Commits,
}

#[derive(Clone)]
struct Read {
    snapshot: Arc<Snapshot>,
    /// Counted only where queries are planned.
    row_count: Option<Option<u64>>,
}

impl std::fmt::Debug for HudiTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HudiTable")
            .field("path", &self.directory.name)
            .finish_non_exhaustive()
    }
}

impl HudiTable {
    /// The table at `path`, a directory with a `.hoodie`. Nothing is read
    /// yet.
    pub fn new(storage: Arc<StorageRegistry>, path: &str) -> Result<Self, ConnectorError> {
        let location = StorageUri::parse(path)?;
        Ok(Self {
            directory: Directory {
                store: storage.get_store(&location)?,
                root: location.object_path(),
                name: path.to_string(),
            },
            state: Mutex::default(),
        })
    }

    async fn latest(&self) -> Result<(Arc<Snapshot>, Option<u64>), ConnectorError> {
        let current = self.directory.current().await?;
        let point = current.timeline.latest();
        let timeline = current.timeline.clone();
        let mut state = self.state.lock().await;
        let State { last, commits } = &mut *state;
        let same = last
            .take()
            .filter(|l| l.snapshot.point == point && l.snapshot.config == current.config);
        let snapshot = match &same {
            Some(last) => last.snapshot.clone(),
            None => {
                let snapshot = self.directory.snapshot(current, None, commits).await?;
                if !snapshot.skipped.is_empty() {
                    warn!(
                        path = %self.directory.name,
                        "skipping Hudi columns with unsupported types: {}",
                        snapshot.skipped.join(", ")
                    );
                }
                Arc::new(snapshot)
            }
        };
        let row_count = match same.and_then(|last| last.row_count) {
            Some(count) => count,
            None => {
                let directory = &self.directory;
                let count = directory.row_count(&snapshot, &timeline, commits).await;
                // Only the planner's estimates need it.
                count.unwrap_or_else(|e| {
                    warn!(path = %directory.name, "the rows of a Hudi table are not counted: {e}");
                    None
                })
            }
        };
        *last = Some(Read {
            snapshot: snapshot.clone(),
            row_count: Some(row_count),
        });
        Ok((snapshot, row_count))
    }

    /// What was planned.
    async fn planned(
        &self,
        point: ReadPoint,
        fingerprint: &str,
    ) -> Result<Arc<Snapshot>, ConnectorError> {
        // Held while reading, so the tasks of a query read it once.
        let mut state = self.state.lock().await;
        let State { last, commits } = &mut *state;
        if let Some(last) = last {
            if last.snapshot.point == point && last.snapshot.fingerprint == fingerprint {
                return Ok(last.snapshot.clone());
            }
        }
        let current = self.directory.current().await?;
        let snapshot = self
            .directory
            .snapshot(current, Some(point), commits)
            .await?;
        if snapshot.fingerprint != fingerprint {
            return Err(self.directory.changed());
        }
        let snapshot = Arc::new(snapshot);
        *last = Some(Read {
            snapshot: snapshot.clone(),
            row_count: None,
        });
        Ok(snapshot)
    }

    async fn latest_provider(&self) -> Result<HudiTableProvider, ConnectorError> {
        let (snapshot, row_count) = self.latest().await?;
        let pending: Vec<&str> = snapshot.point.pending.iter().map(String::as_str).collect();
        Ok(HudiTableProvider {
            canonical_name: None,
            columns: snapshot.columns.iter().map(|c| c.info.clone()).collect(),
            properties: HashMap::from([
                (INSTANT_PROP.to_string(), snapshot.point.instant.clone()),
                (PENDING_PROP.to_string(), pending.join(",")),
                (FINGERPRINT_PROP.to_string(), snapshot.fingerprint.clone()),
                // Planned here (the coordinator), read on every worker (#157).
                (
                    parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
                    parquet_scan::local_scan_parallelism().to_string(),
                ),
            ]),
            statistics: TableStatistics {
                row_count,
                size_bytes: Some(snapshot.files.iter().map(|f| f.size).sum()),
                columns: HashMap::new(),
            },
        })
    }
}

#[async_trait]
impl FormatTable for HudiTable {
    async fn provider(&self) -> Result<Arc<dyn TableProvider>, ConnectorError> {
        Ok(Arc::new(self.latest_provider().await?))
    }

    async fn data_source(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let get = |key: &str| {
            properties.get(key).ok_or_else(|| {
                ConnectorError::ReadError(format!(
                    "the plan has no '{key}' for the Hudi table at '{}'",
                    self.directory.name
                ))
            })
        };
        let pending = get(PENDING_PROP)?.split(',').filter(|i| !i.is_empty());
        let point = ReadPoint {
            instant: get(INSTANT_PROP)?.clone(),
            pending: pending.map(str::to_string).collect(),
        };
        let snapshot = self.planned(point, get(FINGERPRINT_PROP)?).await?;
        // Same partitions on every node (#157).
        let splits_per_file = parquet_scan::splits_per_file(
            snapshot.files.len(),
            parquet_scan::scan_parallelism(properties),
        );
        Ok(Arc::new(HudiDataSource::new(
            self.directory.store.clone(),
            snapshot,
            splits_per_file,
        )))
    }
}

/// The state of a Hudi table that a query is planned with.
#[derive(Debug)]
pub struct HudiTableProvider {
    columns: Vec<ColumnInfo>,
    properties: HashMap<String, String>,
    statistics: TableStatistics,
    canonical_name: Option<(String, String)>,
}

impl TableProvider for HudiTableProvider {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn properties(&self) -> HashMap<String, String> {
        self.properties.clone()
    }

    fn statistics(&self) -> Option<TableStatistics> {
        Some(self.statistics.clone())
    }

    /// `None` for one in a configuration file, which is found by its exact
    /// name only.
    fn canonical_name(&self) -> Option<(String, String)> {
        self.canonical_name.clone()
    }
}
