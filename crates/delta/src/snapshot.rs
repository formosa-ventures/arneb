//! One version of a Delta table: its columns and live files, from the
//! transaction log.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use delta_kernel::engine_data::TypedGetData as _;
use delta_kernel::expressions::ColumnName;
use delta_kernel::scan::state::{DvInfo, ScanFile};
use delta_kernel::schema::DataType as DeltaType;
use delta_kernel::snapshot::Snapshot as KernelSnapshot;
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::{
    Engine, FilteredRowVisitor, GetData, KernelError, KernelResult, RowIndexIterator,
};
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use tokio::runtime::{Handle, RuntimeFlavor};
use url::{Position, Url};

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::{StorageRegistry, StorageScheme, StorageUri};

use crate::schema::{columns, DeltaColumn};

/// One version of a table.
pub(crate) struct Snapshot {
    engine: Arc<dyn Engine>,
    kernel: Arc<KernelSnapshot>,
    pub columns: Vec<DeltaColumn>,
    /// Columns of types Arneb does not have.
    pub skipped: Vec<String>,
}

/// A live data file.
pub(crate) struct DataFile {
    /// Its URI, for errors.
    pub name: String,
    pub store: Arc<dyn ObjectStore>,
    pub path: ObjectPath,
    pub partition_values: HashMap<String, String>,
    deleted: DvInfo,
    /// Size of the file and rows in it that are not deleted, from the log.
    pub(crate) size: u64,
    rows: Option<u64>,
    /// Statistics of its columns, JSON as the log has it.
    pub stats: Option<Box<str>>,
}

/// Collects the statistics of files by path. The kernel only gives the row
/// count of them with a [`ScanFile`].
#[derive(Default)]
struct StatsVisitor(HashMap<String, Box<str>>);

impl FilteredRowVisitor for StatsVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DeltaType]) {
        static NAMES: LazyLock<[ColumnName; 2]> =
            LazyLock::new(|| [ColumnName::new(["path"]), ColumnName::new(["stats"])]);
        (NAMES.as_slice(), &[DeltaType::STRING, DeltaType::STRING])
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        for row in rows {
            let path: Option<String> = getters[0].get_opt(row, "path")?;
            let stats: Option<String> = getters[1].get_opt(row, "stats")?;
            if let Some((path, stats)) = path.zip(stats) {
                self.0.insert(path, stats.into());
            }
        }
        Ok(())
    }
}

fn read_error(e: impl Into<delta_kernel::Error>) -> ConnectorError {
    use delta_kernel::Error;
    match e.into() {
        Error::Kernel(KernelError::Unsupported(m)) => ConnectorError::UnsupportedOperation(m),
        // SQLSTATE class 0A: a feature that is not supported.
        Error::Delta(e) if e.sql_state().is_some_and(|s| s.starts_with("0A")) => {
            ConnectorError::UnsupportedOperation(e.to_string())
        }
        e => ConnectorError::ReadError(e.to_string()),
    }
}

/// Runs `f` where it may block: the kernel waits for its reads.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, ConnectorError> + Send + 'static,
) -> Result<T, ConnectorError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ConnectorError::ReadError(format!("reading the Delta log failed: {e}")))?
}

/// The engine the kernel reads the log and deletion vectors through. Its
/// requests run on the caller's runtime, which the store's connections
/// belong to.
fn engine(store: Arc<dyn ObjectStore>) -> Arc<dyn Engine> {
    let handle = Handle::current();
    let builder = DefaultEngineBuilder::new(store);
    if handle.runtime_flavor() == RuntimeFlavor::MultiThread {
        let executor = TokioMultiThreadExecutor::new(handle);
        Arc::new(builder.with_task_executor(Arc::new(executor)).build())
    } else {
        // The kernel would wait for a runtime it blocks.
        Arc::new(builder.build())
    }
}

/// The directory `location` as the URL the kernel wants, ending in `/`.
fn directory_url(location: &StorageUri) -> Result<Url, ConnectorError> {
    let invalid = || ConnectorError::ReadError(format!("not a table path: '{}'", location.path));
    if let Some(directory) = location.local_file() {
        return Url::from_directory_path(directory).map_err(|()| invalid());
    }
    // The kernel only needs the path: the store is already the bucket's.
    let mut url = Url::parse(&format!("{}://{}/", location.scheme, location.bucket))
        .map_err(|_| invalid())?;
    url.path_segments_mut()
        .map_err(|()| invalid())?
        .pop_if_empty()
        .extend(location.object_path().as_ref().split('/'))
        .push("");
    Ok(url)
}

impl Snapshot {
    /// Reads version `version` of the table at `location`, or its latest.
    pub(crate) async fn load(
        storage: &StorageRegistry,
        location: &StorageUri,
        version: Option<u64>,
    ) -> Result<Self, ConnectorError> {
        let engine = engine(storage.get_store(location)?);
        let url = directory_url(location)?;
        blocking(move || {
            let mut builder = KernelSnapshot::builder_for(url);
            if let Some(version) = version {
                builder = builder.at_version(version);
            }
            let kernel = builder.build(engine.as_ref()).map_err(read_error)?;
            let table = kernel.table_configuration();
            let mode = table.column_mapping_mode();
            let (columns, skipped) =
                columns(&kernel.schema(), mode, table.logical_partition_columns())?;
            Ok(Self {
                engine,
                kernel,
                columns,
                skipped,
            })
        })
        .await
    }

    pub(crate) fn version(&self) -> u64 {
        self.kernel.version()
    }

    /// The ID the table got when it was created. Another table at the same
    /// path has another.
    pub(crate) fn table_id(&self) -> &str {
        self.kernel.table_configuration().metadata().id()
    }

    pub(crate) fn maps_by_id(&self) -> bool {
        self.kernel.table_configuration().column_mapping_mode() == ColumnMappingMode::Id
    }

    /// The live files, in an order that every node gives them.
    pub(crate) async fn files(
        &self,
        storage: &Arc<StorageRegistry>,
        location: &StorageUri,
    ) -> Result<Vec<DataFile>, ConnectorError> {
        let (engine, kernel) = (self.engine.clone(), self.kernel.clone());
        let (storage, location) = (storage.clone(), location.clone());
        blocking(move || {
            let root = kernel.table_root().clone();
            // Checks the protocol for reading, too.
            let scan = kernel.scan_builder().build().map_err(read_error)?;
            let mut found: Vec<ScanFile> = Vec::new();
            let mut stats = StatsVisitor::default();
            for part in scan.scan_metadata(engine.as_ref()).map_err(read_error)? {
                let part = part.map_err(read_error)?;
                stats.visit_rows_of(&part.scan_files).map_err(read_error)?;
                found = part
                    .visit_scan_files(found, |files, file| files.push(file))
                    .map_err(read_error)?;
            }
            // The log gives them in another order once it has a checkpoint.
            // A file is live once in a version, whatever deletion vectors it
            // had.
            found.sort_by(|a, b| a.path.cmp(&b.path));
            found
                .into_iter()
                .map(|file| {
                    let stats = stats.0.remove(&file.path);
                    DataFile::new(file, stats, &root, &storage, &location)
                })
                .collect()
        })
        .await
    }

    /// Positions of the rows deleted from `file`, ascending.
    pub(crate) async fn deleted_rows(&self, file: &DataFile) -> Result<Vec<u64>, ConnectorError> {
        if !file.deleted.has_vector() {
            return Ok(Vec::new());
        }
        let (engine, kernel) = (self.engine.clone(), self.kernel.clone());
        let (vector, name) = (file.deleted.clone(), file.name.clone());
        blocking(move || {
            let rows = vector
                .get_row_indexes(engine.as_ref(), kernel.table_root())
                .map_err(|e| {
                    ConnectorError::ReadError(format!("deletion vector of '{name}': {e}"))
                })?;
            Ok(rows.unwrap_or_default())
        })
        .await
    }
}

impl DataFile {
    fn new(
        file: ScanFile,
        stats: Option<Box<str>>,
        root: &Url,
        storage: &StorageRegistry,
        table: &StorageUri,
    ) -> Result<Self, ConnectorError> {
        let invalid = |e: String| {
            ConnectorError::ReadError(format!("bad path '{}' in the Delta log: {e}", file.path))
        };
        // A relative path, or an absolute one in a shallow clone.
        let url = root.join(&file.path).map_err(|e| invalid(e.to_string()))?;
        let path = ObjectPath::from_url_path(url.path()).map_err(|e| invalid(e.to_string()))?;
        let store = if url[..Position::BeforePath] == root[..Position::BeforePath] {
            storage.get_store(table)?
        } else {
            let bucket = StorageUri::parse(&format!("{}/", &url[..Position::BeforePath]))?;
            // Whoever writes a table in a bucket does not get to read this
            // machine's files.
            if bucket.scheme == StorageScheme::Local || table.scheme == StorageScheme::Local {
                return Err(ConnectorError::UnsupportedOperation(format!(
                    "the Delta log names '{url}', which is in another storage than the table"
                )));
            }
            storage.get_store(&bucket)?
        };
        let deleted = file.dv_info.cardinality().map_err(read_error)?;
        Ok(Self {
            name: url.to_string(),
            store,
            path,
            partition_values: file.partition_values,
            size: u64::try_from(file.size).unwrap_or(0),
            rows: file
                .stats
                .map(|s| s.num_records.saturating_sub(deleted.unwrap_or(0))),
            deleted: file.dv_info,
            stats,
        })
    }

    /// How many rows its deletion vector takes from it.
    pub(crate) fn deleted_count(&self) -> usize {
        let count = self.deleted.cardinality().ok().flatten().unwrap_or(0);
        usize::try_from(count).unwrap_or(usize::MAX)
    }
}

/// Rows and bytes of `files`; no row count if the log leaves one out.
pub(crate) fn totals(files: &[DataFile]) -> (Option<u64>, u64) {
    (
        files.iter().map(|f| f.rows).sum(),
        files.iter().map(|f| f.size).sum(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directories_become_urls() {
        let url = |location: &str| {
            directory_url(&StorageUri::parse(location).unwrap())
                .unwrap()
                .to_string()
        };
        assert_eq!(url("s3://bucket/a b/50%/t"), "s3://bucket/a%20b/50%25/t/");
        assert_eq!(url("s3a://bucket/t/"), "s3://bucket/t/");
        #[cfg(unix)]
        assert_eq!(url("/data/a b/t"), "file:///data/a%20b/t/");
    }
}
