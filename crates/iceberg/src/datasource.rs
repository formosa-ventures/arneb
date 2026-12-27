//! Iceberg scan planning and data source.
//!
//! Scan planning resolves the pinned snapshot's manifest list and
//! manifests into the set of live Parquet data files. Each file is then
//! read through the shared split-based Parquet scan
//! ([`arneb_connectors::parquet_scan`], also used by the Hive connector),
//! with one Iceberg-specific layer on top: columns are matched to the file
//! **by field ID**, not by name or position, so renamed, reordered, added,
//! and type-promoted columns read correctly. Rows that delete files name
//! are left out ([`crate::deletes`]).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::schema::types::SchemaDescriptor;
use tracing::debug;

use arneb_common::error::{ConnectorError, ExecutionError};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::parquet_scan::{self, ParquetBatchStream};
use arneb_connectors::scan_adapter::{
    adapt_batch, literal_types_match, remap_filter, ColumnSource,
};
use arneb_connectors::storage::{StorageRegistry, StorageUri};
use arneb_execution::{DataSource, ScanContext};
use arneb_planner::PlanExpr;

use crate::catalog::{METADATA_LOCATION_PARAM, SNAPSHOT_ID_PROP};
use crate::deletes::{drop_deleted, DeleteReader, Deletes, LiveFile, ScanFile, ScanPlan};
use crate::manifest::{read_manifest, read_manifest_list, DataFileContent, EntryStatus};
use crate::metadata::{PartitionField, TableMetadata};

/// Manifests fetched concurrently during scan planning.
const MANIFEST_FETCH_CONCURRENCY: usize = 8;

// ---------------------------------------------------------------------------
// Object store helpers
// ---------------------------------------------------------------------------

/// Resolve a URI to its object store and path.
pub(crate) fn resolve(
    storage: &StorageRegistry,
    uri: &str,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath), ConnectorError> {
    let parsed = StorageUri::parse(uri)?;
    let store = storage.get_store(&parsed)?;
    Ok((store, parsed.object_path()))
}

/// Read a whole object.
pub(crate) async fn read_object(
    storage: &StorageRegistry,
    uri: &str,
) -> Result<Bytes, ConnectorError> {
    let (store, path) = resolve(storage, uri)?;
    let read_err = |e| ConnectorError::ReadError(format!("failed to read '{uri}': {e}"));
    store
        .get(&path)
        .await
        .map_err(read_err)?
        .bytes()
        .await
        .map_err(read_err)
}

/// Load and parse a table metadata file.
pub async fn load_metadata(
    storage: &StorageRegistry,
    metadata_location: &str,
) -> Result<TableMetadata, ConnectorError> {
    let bytes = read_object(storage, metadata_location).await?;
    TableMetadata::parse(&bytes).map_err(|e| match e {
        ConnectorError::ReadError(m) => {
            ConnectorError::ReadError(format!("{m} (file '{metadata_location}')"))
        }
        other => other,
    })
}

// ---------------------------------------------------------------------------
// Scan planning
// ---------------------------------------------------------------------------

/// Resolve the live data files of `snapshot_id` and the delete files that
/// concern them.
///
/// Fails with [`ConnectorError::UnsupportedOperation`] when the snapshot has
/// live files Arneb cannot read (deletion vectors, files that are not
/// Parquet): leaving them out would silently return wrong results.
pub async fn plan_files(
    storage: &StorageRegistry,
    metadata: &TableMetadata,
    snapshot_id: i64,
    table_name: &str,
) -> Result<ScanPlan, ConnectorError> {
    let snapshot = metadata.snapshot(snapshot_id).ok_or_else(|| {
        ConnectorError::ReadError(format!(
            "Iceberg table {table_name}: snapshot {snapshot_id} not found in metadata"
        ))
    })?;
    let list = snapshot.manifest_list.as_deref().ok_or_else(|| {
        ConnectorError::UnsupportedOperation(format!(
            "Iceberg table {table_name}: snapshot {snapshot_id} has no manifest list \
             (legacy v1 inline manifests are not supported)"
        ))
    })?;
    let to_read: Vec<_> = read_manifest_list(&read_object(storage, list).await?)?
        .into_iter()
        .filter(|m| !m.provably_empty())
        .collect();

    let per_manifest: Vec<_> = futures::stream::iter(to_read.into_iter().map(|m| async move {
        let entries = read_manifest(&read_object(storage, &m.manifest_path).await?)?;
        Ok::<_, ConnectorError>((m, entries))
    }))
    .buffered(MANIFEST_FETCH_CONCURRENCY)
    .try_collect()
    .await?;

    let (mut data, mut deletes) = (Vec::new(), Vec::new());
    let mut unnumbered = None;
    for (manifest, entries) in per_manifest {
        for entry in entries {
            if entry.status == EntryStatus::Deleted {
                continue;
            }
            let sequence_number = entry.sequence_number_in(&manifest);
            let file = entry.data_file;
            if sequence_number.is_none() {
                unnumbered = Some(file.file_path.clone());
            }
            let is_data = file.content == DataFileContent::Data;
            if is_data && file.file_format != "PARQUET" {
                return Err(ConnectorError::UnsupportedOperation(format!(
                    "Iceberg table {table_name}: data file format {} is not supported \
                     (only PARQUET): '{}'",
                    file.file_format, file.file_path
                )));
            }
            let files = if is_data { &mut data } else { &mut deletes };
            files.push(LiveFile {
                spec_id: manifest.partition_spec_id,
                sequence_number: sequence_number.unwrap_or_default(),
                file,
            });
        }
    }
    // Only deletes need the numbers.
    if let Some(path) = unnumbered.filter(|_| !deletes.is_empty()) {
        return Err(ConnectorError::ReadError(format!(
            "Iceberg table {table_name}: the manifest gives no sequence number for '{path}', \
             so which delete files apply is unknown"
        )));
    }
    debug!(
        table = table_name,
        snapshot_id,
        files = data.len(),
        delete_files = deletes.len(),
        "planned Iceberg scan"
    );
    ScanPlan::new(metadata, table_name, data, deletes)
}

/// Build the data source for an Iceberg table from the properties
/// produced by [`crate::IcebergTableProvider`]: loads the metadata, plans
/// the pinned snapshot, and returns an [`IcebergDataSource`].
pub async fn create_data_source(
    storage: &Arc<StorageRegistry>,
    table: &TableReference,
    properties: &HashMap<String, String>,
) -> Result<Arc<dyn DataSource>, ConnectorError> {
    let location = properties.get(METADATA_LOCATION_PARAM).ok_or_else(|| {
        ConnectorError::TableNotFound(format!(
            "Iceberg table '{table}' has no metadata_location property"
        ))
    })?;
    let metadata = load_metadata(storage, location).await?;
    let snapshot_id = match properties.get(SNAPSHOT_ID_PROP) {
        Some(s) => Some(s.parse::<i64>().map_err(|_| {
            ConnectorError::ReadError(format!("invalid snapshot_id property '{s}'"))
        })?),
        None => metadata.current_snapshot_id,
    };
    let plan = match snapshot_id {
        Some(id) => plan_files(storage, &metadata, id, &table.to_string()).await?,
        None => ScanPlan::default(),
    };
    let mut ds = IcebergDataSource::new(storage.clone(), &metadata, plan);
    // Same partitions on every node (#157).
    ds.splits_per_file =
        parquet_scan::splits_per_file(ds.files.len(), parquet_scan::scan_parallelism(properties));
    Ok(Arc::new(ds))
}

// ---------------------------------------------------------------------------
// IcebergDataSource
// ---------------------------------------------------------------------------

/// Data source over the live data files of one Iceberg snapshot.
pub struct IcebergDataSource {
    storage: Arc<StorageRegistry>,
    /// Exposed schema (current Iceberg schema, supported columns only).
    columns: Vec<ColumnInfo>,
    /// Field ID of each exposed column (parallel to `columns`).
    field_ids: Vec<i32>,
    /// Name → field ID fallback for files written without field IDs.
    name_mapping: HashMap<String, i32>,
    files: Vec<ScanFile>,
    /// Shared by every partition of the scan.
    deletes: Deletes,
    /// Partition specs of the files, by ID.
    partition_specs: HashMap<i32, Vec<PartitionField>>,
    /// Files the filters ruled out so far, for the `arneb::profile` event.
    skipped: Vec<AtomicBool>,
    splits_per_file: usize,
}

impl IcebergDataSource {
    /// Build a data source from a planned scan.
    pub fn new(storage: Arc<StorageRegistry>, metadata: &TableMetadata, plan: ScanPlan) -> Self {
        let ScanPlan { files, deletes } = plan;
        let (field_ids, columns) = metadata.current_schema.to_columns().0.into_iter().unzip();
        let mut name_mapping = metadata.name_mapping();
        if name_mapping.is_empty() {
            // No explicit mapping: fall back to current column names.
            for f in &metadata.current_schema.fields {
                name_mapping.insert(f.name.clone(), f.id);
            }
        }
        Self {
            storage,
            deletes,
            partition_specs: metadata.partition_specs.clone(),
            skipped: files.iter().map(|_| AtomicBool::new(false)).collect(),
            columns,
            field_ids,
            name_mapping,
            splits_per_file: parquet_scan::splits_per_file(
                files.len(),
                parquet_scan::local_scan_parallelism(),
            ),
            files,
        }
    }
}

impl fmt::Debug for IcebergDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergDataSource")
            .field("files", &self.files.len())
            .field("columns", &self.columns.len())
            .field("splits_per_file", &self.splits_per_file)
            .finish()
    }
}

impl Drop for IcebergDataSource {
    fn drop(&mut self) {
        let skipped = self.skipped.iter().filter(|s| s.load(Ordering::Relaxed));
        let skipped = skipped.count();
        if skipped > 0 {
            tracing::info!(
                target: "arneb::profile",
                op = "IcebergScan",
                files = self.files.len(),
                skipped_files = skipped,
                "files the filters ruled out were not opened"
            );
        }
    }
}

/// Per-file mapping from the table schema to the physical file schema.
pub(crate) struct FileColumnMap {
    /// Field ID → root column index in the file.
    pub(crate) root_by_field: HashMap<i32, usize>,
}

impl FileColumnMap {
    pub(crate) fn build(schema: &SchemaDescriptor, name_mapping: &HashMap<String, i32>) -> Self {
        let roots = schema.root_schema().get_fields();
        let mut root_by_field = HashMap::new();
        let has_ids = roots.iter().any(|f| f.get_basic_info().has_id());
        for (idx, f) in roots.iter().enumerate() {
            let info = f.get_basic_info();
            let id = if has_ids {
                info.has_id().then(|| info.id())
            } else {
                name_mapping.get(info.name()).copied()
            };
            if let Some(id) = id {
                root_by_field.entry(id).or_insert(idx);
            }
        }
        Self { root_by_field }
    }
}

#[async_trait]
impl DataSource for IcebergDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn uses_skip_filters(&self) -> bool {
        true
    }

    fn partition_count(&self) -> usize {
        (self.files.len() * self.splits_per_file).max(1)
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let projection: Vec<usize> = match &ctx.projection {
            Some(p) => p.clone(),
            None => (0..self.columns.len()).collect(),
        };
        if let Some(bad) = projection.iter().find(|&&i| i >= self.columns.len()) {
            return Err(ExecutionError::InvalidOperation(format!(
                "IcebergDataSource: projection index {bad} out of range"
            )));
        }
        let output_schema: SchemaRef = Arc::new(Schema::new(
            projection
                .iter()
                .map(|&i| Field::from(self.columns[i].clone()))
                .collect::<Vec<_>>(),
        ));

        if self.files.is_empty() {
            return Ok(stream_from_batches(output_schema, vec![]));
        }
        let (file_idx, split_idx) = parquet_scan::split_index(
            "IcebergDataSource",
            partition,
            self.files.len(),
            self.splits_per_file,
        )?;
        let file = &self.files[file_idx];
        let uri = &file.uri;

        // The scan keeps the partition, empty, so every node numbers them
        // alike.
        let column = |index: usize| {
            let id = *self.field_ids.get(index)?;
            Some((id, self.columns[index].data_type.clone()))
        };
        let spec = self.partition_specs.get(&file.contents.spec_id);
        let spec = spec.map_or(&[][..], Vec::as_slice);
        if file.contents.rule_out(ctx, &column, spec) {
            debug!(path = %uri, split_idx, "skipped file: ruled out by its manifest entry");
            self.skipped[file_idx].store(true, Ordering::Relaxed);
            return Ok(stream_from_batches(output_schema, vec![]));
        }

        let reader = DeleteReader {
            storage: &self.storage,
            name_mapping: &self.name_mapping,
            pool: &ctx.memory_pool,
        };
        let deleted_rows = self.deletes.positions(reader, file).await?;
        let mut equality = self.deletes.equality(reader, file).await?;
        let (store, path) = resolve(&self.storage, uri)
            .map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
        let builder = parquet_scan::open_parquet_builder(&store, &path).await?;

        let fmap = FileColumnMap::build(builder.parquet_schema(), &self.name_mapping);
        let file_arrow = builder.schema().clone();

        // Which file roots to read, and how to assemble output columns.
        let file_root_of = |table_idx: usize| -> Option<usize> {
            let field_id = self.field_ids.get(table_idx)?;
            fmap.root_by_field.get(field_id).copied()
        };
        let roots: Vec<usize> = projection
            .iter()
            .filter_map(|&i| file_root_of(i))
            // Compared by equality deletes, then dropped.
            .chain(
                equality
                    .iter()
                    .flat_map(|f| &f.field_ids)
                    .filter_map(|id| fmap.root_by_field.get(id).copied()),
            )
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let source_of = |root: Option<usize>| match root {
            Some(root) => ColumnSource::File(roots.binary_search(&root).unwrap_or_default()),
            None => ColumnSource::Null,
        };
        let sources: Vec<ColumnSource> = projection
            .iter()
            .map(|&i| source_of(file_root_of(i)))
            .collect();
        for f in &mut equality {
            f.sources = f
                .field_ids
                .iter()
                .map(|id| source_of(fmap.root_by_field.get(id).copied()))
                .collect();
        }

        // Filter pushdown: only for columns whose physical type equals the
        // table type, so literal comparisons in the Parquet predicates and
        // row-group statistics are exact.
        let root_for = |table_idx: usize| -> Option<usize> {
            let root = file_root_of(table_idx)?;
            let target: ArrowDataType = self.columns.get(table_idx)?.data_type.clone().into();
            if file_arrow.field(root).data_type() != &target {
                return None;
            }
            // `build_split_stream` maps the root to its leaf, and leaves
            // nested roots out.
            Some(root)
        };
        let file_filters: Vec<PlanExpr> = ctx
            .filters
            .iter()
            .filter(|f| literal_types_match(f, &self.columns))
            .filter_map(|f| remap_filter(f, &root_for))
            .collect();

        let buffer_bytes =
            parquet_scan::split_buffer_bytes(
                builder.metadata(),
                Some(&roots),
                split_idx,
                self.splits_per_file,
            ) + arneb_connectors::parquet_pushdown::row_filter_set_bytes(&file_filters);
        let stream = parquet_scan::build_split_stream_without_rows(
            builder,
            uri,
            &file_filters,
            // Domains are indexed by table column; Iceberg resolves file
            // columns by field id, so they are not applied here.
            &[],
            Some(&roots),
            ctx.batch_size,
            split_idx,
            self.splits_per_file,
            &deleted_rows,
        )?;
        let schema = output_schema.clone();
        let file_path = uri.clone();
        let stream = ParquetBatchStream::new(output_schema, stream, uri.clone()).with_adapter(
            Box::new(move |batch| {
                let batch = if equality.is_empty() {
                    batch
                } else {
                    drop_deleted(&equality, &file_path, batch)?
                };
                adapt_batch(&schema, &sources, &file_path, batch)
            }),
        );
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}
