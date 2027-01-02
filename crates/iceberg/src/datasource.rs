//! Iceberg data source.
//!
//! The live Parquet data files of the pinned snapshot come from its manifest
//! list and manifests ([`crate::planning`]). Each file is read through the
//! shared split-based Parquet scan ([`arneb_connectors::parquet_scan`], also
//! used by the Hive connector), with one Iceberg-specific layer on top:
//! columns are matched to the file **by field ID**, not by name or position,
//! so renamed, reordered, added, and type-promoted columns read correctly.
//! Rows that delete files name are left out ([`crate::deletes`]).

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arneb_catalog::ROW_IDS_PROPERTY;
use arrow::array::StringArray;
use arrow::datatypes::{DataType as ArrowDataType, Field, FieldRef, Fields, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::parquet_to_arrow_schema;
use parquet::schema::types::SchemaDescriptor;
use serde::{Deserialize, Serialize};
use tracing::debug;

use arneb_common::error::{ConnectorError, ExecutionError};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::parquet_scan::{self, FileSplits, ParquetBatchStream, ROW_POSITION_COLUMN};
use arneb_connectors::scan_adapter::{
    adapt_batch, literal_types_match, remap_filter, ColumnSource, ValueSource,
};
use arneb_connectors::storage::{StorageRegistry, StorageUri};
use arneb_execution::{DataSource, ScanContext};
use arneb_planner::PlanExpr;

use crate::catalog::{METADATA_LOCATION_PARAM, SCHEMA_ID_PROP, SNAPSHOT_ID_PROP};
use crate::defaults::{find_part, initial_default};
use crate::deletes::{drop_deleted, DeleteReader};
use crate::manifest::{ManifestFile, PartitionValue};
use crate::metadata::{field_id, with_field_id, IcebergField, MappedField, TableMetadata};
use crate::metadata_tables::{MetadataTable, METADATA_TABLE_PROP};
use crate::planning::SnapshotFiles;
use crate::prune::manifest_ruled_out;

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

/// Build the data source for an Iceberg table from the properties
/// produced by [`crate::IcebergTableProvider`]: loads the metadata and the
/// manifest list of the pinned snapshot, and returns an [`IcebergDataSource`].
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
    if let Some(name) = properties.get(METADATA_TABLE_PROP) {
        return Ok(Arc::new(MetadataTable::data_source(name, &metadata)?));
    }
    let snapshot_id = match properties.get(SNAPSHOT_ID_PROP) {
        Some(s) => Some(s.parse::<i64>().map_err(|_| {
            ConnectorError::ReadError(format!("invalid snapshot_id property '{s}'"))
        })?),
        None => metadata.current_snapshot_id,
    };
    // The schema that was planned, which is not the current one for a past
    // version of the table.
    let metadata = match properties.get(SCHEMA_ID_PROP) {
        Some(s) => metadata.with_schema(s.parse().map_err(|_| {
            ConnectorError::ReadError(format!("invalid schema_id property '{s}'"))
        })?)?,
        None => metadata,
    };
    let metadata = Arc::new(metadata);
    let files = SnapshotFiles::open(
        storage.clone(),
        metadata.clone(),
        snapshot_id,
        table.to_string(),
    )
    .await?;
    // Same partitions on every node (#157).
    let splits = files
        .splits(parquet_scan::scan_parallelism(properties))
        .await?;
    let source = IcebergDataSource::new(storage.clone(), metadata, files, splits);
    Ok(Arc::new(match properties.contains_key(ROW_IDS_PROPERTY) {
        true => source.with_row_ids(),
        false => source,
    }))
}

// ---------------------------------------------------------------------------
// Row IDs
// ---------------------------------------------------------------------------

/// Field IDs that the format reserves for what is known about a row without
/// reading it.
const FILE_ID: i32 = i32::MAX - 1;
const POS_ID: i32 = i32::MAX - 2;
const PARTITION_ID: i32 = i32::MAX - 5;

/// The columns that say where a row is, which a scan with [`ROW_IDS_PROPERTY`]
/// has after those of the table: the data file, the row's position in it, and
/// the file's [`FilePartition`] as JSON.
pub(crate) fn row_id_columns() -> [(i32, ColumnInfo); 3] {
    [
        (FILE_ID, "$path", DataType::Utf8),
        (POS_ID, ROW_POSITION_COLUMN, DataType::Int64),
        (PARTITION_ID, "$partition", DataType::Utf8),
    ]
    .map(|(id, name, data_type)| {
        let column = ColumnInfo {
            name: name.to_owned(),
            data_type,
            nullable: false,
        };
        (id, column)
    })
}

/// The partition a data file is in.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FilePartition {
    /// The partition spec the file was written with.
    pub spec_id: i32,
    /// A value for each field of the spec.
    pub values: Vec<PartitionValue>,
}

// ---------------------------------------------------------------------------
// IcebergDataSource
// ---------------------------------------------------------------------------

/// Data source over the live data files of one Iceberg snapshot.
pub struct IcebergDataSource {
    storage: Arc<StorageRegistry>,
    /// Exposed schema (that of the snapshot read, supported columns only).
    columns: Vec<ColumnInfo>,
    /// Field ID of each exposed column (parallel to `columns`).
    field_ids: Vec<i32>,
    /// For the exposed columns that are nested, their types with the field IDs
    /// of the parts (parallel to `columns`).
    nested: Vec<Option<ArrowDataType>>,
    /// The fields' names in files written without field IDs.
    name_mapping: Vec<MappedField>,
    files: SnapshotFiles,
    metadata: Arc<TableMetadata>,
    /// Files the filters ruled out so far, for the `arneb::profile` event.
    skipped: Vec<AtomicBool>,
    splits: FileSplits,
}

impl IcebergDataSource {
    fn new(
        storage: Arc<StorageRegistry>,
        metadata: Arc<TableMetadata>,
        files: SnapshotFiles,
        splits: FileSplits,
    ) -> Self {
        let (field_ids, columns): (Vec<i32>, _) =
            metadata.current_schema.to_columns().0.into_iter().unzip();
        let nested = field_ids
            .iter()
            .map(|id| {
                let mut fields = metadata.current_schema.fields.iter();
                let field_type = &fields.find(|f| f.id == *id)?.field_type;
                field_type
                    .is_nested()
                    .then(|| field_type.with_field_ids())?
            })
            .collect();
        let name_mapping = metadata.name_mapping();
        Self {
            nested,
            storage,
            metadata,
            skipped: (0..files.len()).map(|_| AtomicBool::new(false)).collect(),
            columns,
            field_ids,
            name_mapping,
            splits,
            files,
        }
    }

    /// Adds the [`row_id_columns`].
    fn with_row_ids(mut self) -> Self {
        for (id, column) in row_id_columns() {
            self.field_ids.push(id);
            self.columns.push(column);
            self.nested.push(None);
        }
        self
    }
}

impl fmt::Debug for IcebergDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergDataSource")
            .field("files", &self.files.len())
            .field("columns", &self.columns.len())
            .field("partitions", &self.splits.partition_count())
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
                manifests = self.files.manifest_count(),
                skipped_manifests = self.files.skipped_manifests(),
                "files the filters ruled out were not opened"
            );
        }
    }
}

/// `fields` of a file without field IDs, with the IDs `mapping` gives them.
fn fields_by_name(fields: &Fields, mapping: &[MappedField]) -> Fields {
    let mapping: HashMap<&str, &MappedField> = mapping
        .iter()
        .flat_map(|m| m.names.iter().map(move |name| (name.as_str(), m)))
        .collect();
    let with_id = |field: &FieldRef| {
        let Some(mapped) = mapping.get(field.name().as_str()) else {
            return field.clone();
        };
        let field = parts_by_name(field, &mapped.fields);
        Arc::new(match mapped.field_id {
            Some(id) => with_field_id(field, id),
            None => field,
        })
    };
    fields.iter().map(with_id).collect()
}

/// [`fields_by_name`] for the parts of `field`. Those of a list are mapped as
/// `element`, those of a map as `key` and `value`, whatever the file calls
/// them.
fn parts_by_name(field: &Field, mapping: &[MappedField]) -> Field {
    let part = |field: &Field, name: &str| {
        let mapped = mapping.iter().find(|m| m.names.iter().any(|n| n == name));
        Arc::new(parts_by_name(
            field,
            mapped.map_or(&[][..], |m| &m.fields[..]),
        ))
    };
    let data_type = match field.data_type() {
        ArrowDataType::Struct(fields) => ArrowDataType::Struct(fields_by_name(fields, mapping)),
        ArrowDataType::List(element) => ArrowDataType::List(part(element, "element")),
        ArrowDataType::Map(entries, sorted) => match entries.data_type() {
            ArrowDataType::Struct(entry) if entry.len() == 2 => {
                let entry = [part(&entry[0], "key"), part(&entry[1], "value")];
                let entry = ArrowDataType::Struct(entry.into_iter().collect());
                let entries = entries.as_ref().clone().with_data_type(entry);
                ArrowDataType::Map(Arc::new(entries), *sorted)
            }
            _ => field.data_type().clone(),
        },
        other => other.clone(),
    };
    field.clone().with_data_type(data_type)
}

/// Per-file mapping from the table schema to the physical file schema.
pub(crate) struct FileColumnMap {
    /// The file's columns. Their types have the field IDs of nested parts.
    fields: Fields,
    /// Field ID → root column index in the file.
    pub(crate) root_by_field: HashMap<i32, usize>,
}

impl FileColumnMap {
    pub(crate) fn build(
        schema: &SchemaDescriptor,
        name_mapping: &[MappedField],
    ) -> Result<Self, ExecutionError> {
        // Not the reader's schema: that has the field IDs of the Arrow schema
        // some writers put in the file, which need not have any.
        let schema = parquet_to_arrow_schema(schema, None)
            .map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
        let has_ids = schema.fields().iter().any(|f| field_id(f).is_some());
        let fields = if has_ids {
            schema.fields().clone()
        } else {
            fields_by_name(schema.fields(), name_mapping)
        };
        let mut root_by_field = HashMap::new();
        for (idx, f) in fields.iter().enumerate() {
            if let Some(id) = field_id(f) {
                root_by_field.entry(id).or_insert(idx);
            }
        }
        Ok(Self {
            fields,
            root_by_field,
        })
    }

    /// How to read the column at `root` as `column` of the table, whose type
    /// is `table`. The parts are matched by field ID.
    fn nested(
        &self,
        root: usize,
        table: &ArrowDataType,
        column: Option<&IcebergField>,
    ) -> Result<ValueSource, String> {
        let find = |file: &Fields, wanted: &Field| {
            let id = field_id(wanted)?;
            file.iter().position(|f| field_id(f) == Some(id))
        };
        let missing = |wanted: &Field| {
            let part = column
                .zip(field_id(wanted))
                .and_then(|(column, id)| find_part(&column.field_type, id));
            part.map_or(Ok(None), initial_default)
        };
        ValueSource::new(self.fields[root].data_type(), table, &find)?
            .with_defaults(table, &missing)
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
        self.splits.partition_count()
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

        if self.files.len() == 0 {
            return Ok(stream_from_batches(output_schema, vec![]));
        }
        let at = self.splits.locate("IcebergDataSource", partition)?;
        let (file_idx, split_idx) = (at.file, at.split);

        // The scan keeps the partition, empty, so every node numbers them
        // alike.
        let column = |index: usize| {
            let id = *self.field_ids.get(index)?;
            Some((id, self.columns[index].data_type.clone()))
        };
        let spec_of = |id: i32| {
            let spec = self.metadata.partition_specs.get(&id);
            spec.map_or(&[][..], Vec::as_slice)
        };
        let skip = || {
            self.skipped[file_idx].store(true, Ordering::Relaxed);
            Ok(stream_from_batches(output_schema.clone(), vec![]))
        };
        let rule_out =
            |m: &ManifestFile| manifest_ruled_out(m, ctx, &column, spec_of(m.partition_spec_id));
        let planned = self.files.file(file_idx, &rule_out).await;
        let planned = planned.map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
        let Some(planned) = planned else {
            debug!(
                file_idx,
                split_idx, "skipped file: its manifest is ruled out"
            );
            return skip();
        };
        let file = planned.file();
        let uri = &file.uri;
        if file
            .contents
            .rule_out(ctx, &column, spec_of(file.contents.spec_id))
        {
            debug!(path = %uri, split_idx, "skipped file: ruled out by its manifest entry");
            return skip();
        }

        let reader = DeleteReader {
            storage: &self.storage,
            name_mapping: &self.name_mapping,
            pool: &ctx.memory_pool,
        };
        let (deleted_rows, deleted_memory) = planned.deletes().positions(reader, file).await?;
        let mut equality = planned.deletes().equality(reader, file).await?;
        let (store, path) = resolve(&self.storage, uri)
            .map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
        let positioned = projection.iter().any(|&i| self.field_ids[i] == POS_ID);
        let builder = match positioned {
            true => parquet_scan::open_positioned_parquet_builder(&store, &path).await?,
            false => parquet_scan::open_parquet_builder(&store, &path).await?,
        };

        let fmap = FileColumnMap::build(builder.parquet_schema(), &self.name_mapping)?;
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
        let constant =
            |text: String| ColumnSource::Constant(Arc::new(StringArray::from(vec![text])));
        let source_of = |id: i32| -> Result<ColumnSource, ExecutionError> {
            match id {
                FILE_ID => return Ok(constant(uri.clone())),
                // After the columns of the file.
                POS_ID => return Ok(ColumnSource::File(roots.len())),
                PARTITION_ID => {
                    let partition = serde_json::to_string(&FilePartition {
                        spec_id: file.contents.spec_id,
                        values: file.contents.partition().to_vec(),
                    });
                    return partition
                        .map(constant)
                        .map_err(|e| ExecutionError::InvalidOperation(e.to_string()));
                }
                _ => {}
            }
            if let Some(root) = fmap.root_by_field.get(&id) {
                let at = roots.binary_search(root).unwrap_or_default();
                return Ok(ColumnSource::File(at));
            }
            let field = self.metadata.all_fields.get(&id);
            let default = field.map_or(Ok(None), initial_default);
            let default = default.map_err(ExecutionError::InvalidOperation)?;
            Ok(default.map_or(ColumnSource::Null, ColumnSource::Constant))
        };
        let sources: Vec<ColumnSource> = projection
            .iter()
            .map(
                |&i| match (source_of(self.field_ids[i])?, &self.nested[i]) {
                    (ColumnSource::File(at), Some(table)) => {
                        let column = self.metadata.all_fields.get(&self.field_ids[i]);
                        let source = fmap.nested(roots[at], table, column).map_err(|e| {
                            let name = &self.columns[i].name;
                            ExecutionError::InvalidOperation(format!(
                                "column '{name}' in '{uri}': {e}"
                            ))
                        })?;
                        Ok(ColumnSource::Nested(at, source))
                    }
                    (source, _) => Ok(source),
                },
            )
            .collect::<Result<_, ExecutionError>>()?;
        for f in &mut equality {
            f.sources = f
                .field_ids
                .iter()
                .map(|id| source_of(*id))
                .collect::<Result<_, _>>()?;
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
                at.splits,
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
            at.splits,
            &deleted_rows,
        )?;
        // The stream has its own selection of the rows to read.
        drop((deleted_rows, deleted_memory));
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
