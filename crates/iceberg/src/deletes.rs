//! Row-level deletes of formats v2 and v3 (merge-on-read).
//!
//! A **position delete** file lists rows as (data file, position). The rows
//! of one data file become the positions the Parquet scan skips.
//!
//! A **deletion vector** ([`crate::deletion_vector`]) is the same for one
//! data file, as a bitmap. It holds what older position delete files take
//! from that file too, so those are not read.
//!
//! An **equality delete** file lists values of some columns; a row of an
//! older data file is deleted when it has the same values (NULL equals
//! NULL). Files that compare the same columns for the same data files are
//! loaded into one map from the values to the newest delete with them, so a
//! row takes one lookup however many delete files there are.
//!
//! Which deletes concern a data file (the specification's scan planning):
//!
//! | Delete | Sequence number | Partition |
//! |--------|-----------------|-----------|
//! | position | data's or newer | same spec and values, or names the file |
//! | deletion vector | data's or newer | names the file |
//! | equality | newer than data's | same spec and values, or an unpartitioned spec |

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::row::{RowConverter, SortField};
use futures::lock::Mutex;
use futures::{StreamExt, TryStreamExt};

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::stream::SendableRecordBatchStream;
use arneb_connectors::file_stream::FileBatchStream;
use arneb_connectors::parquet_scan::{self, ParquetBatchStream};
use arneb_connectors::scan_adapter::{adapt_batch, ColumnSource};
use arneb_connectors::storage::StorageRegistry;

use crate::deletion_vector::DeletionVector;
use crate::manifest::{
    DataFile, DataFileContent, FileFormat, PartitionValue, DELETE_FILE_PATH_ID, DELETE_FILE_POS_ID,
};
use crate::metadata::{MappedField, TableMetadata};
use crate::open_file::{DeletedRows, OpenFile};
use crate::prune::FileContents;

/// Delete files read at the same time for one data file.
const DELETE_FETCH_CONCURRENCY: usize = 8;

/// A live file of a snapshot, data or delete.
#[derive(Debug)]
pub(crate) struct LiveFile {
    /// Partition spec it was written with.
    pub spec_id: i32,
    /// Its data sequence number.
    pub sequence_number: i64,
    pub file: DataFile,
}

/// A data file and the deletes that concern it.
#[derive(Debug)]
pub(crate) struct ScanFile {
    pub uri: String,
    pub format: FileFormat,
    /// What its rows can hold.
    pub contents: FileContents,
    sequence_number: i64,
    /// Takes the place of `position`.
    vector: Option<Arc<DeletionVector>>,
    /// Indices in [`Deletes::position`].
    position: Vec<usize>,
    /// Indices in [`Deletes::equality`].
    equality: Vec<usize>,
}

/// Data files of one snapshot and their deletes.
#[derive(Debug)]
pub(crate) struct ScanPlan {
    pub(crate) files: Vec<ScanFile>,
    pub(crate) deletes: Deletes,
}

/// The delete files of one scan. Each is read when the first data file it
/// concerns is, and kept until the scan is dropped.
#[derive(Debug, Default)]
pub(crate) struct Deletes {
    position: Vec<PositionDeletes>,
    equality: Vec<EqualityDeletes>,
    /// Data files with position deletes; others named in a delete file are
    /// not kept.
    concerned: HashSet<String>,
}

#[derive(Debug)]
struct PositionDeletes {
    uri: String,
    format: FileFormat,
    loaded: Mutex<Option<Arc<Positions>>>,
}

/// The contents of one position delete file.
#[derive(Debug)]
struct Positions {
    /// Ascending, without repeats.
    by_file: HashMap<String, Vec<u64>>,
    _memory: MemoryReservation,
}

#[derive(Debug)]
struct EqualityDeletes {
    /// Field ID and target type of the columns compared.
    columns: Vec<(i32, Field)>,
    files: Vec<EqualityFile>,
    loaded: Mutex<Option<Arc<EqualityKeys>>>,
}

#[derive(Debug)]
struct EqualityFile {
    sequence_number: i64,
    uri: String,
    format: FileFormat,
}

/// The rows of a group of equality delete files.
#[derive(Debug)]
struct EqualityKeys {
    /// Encoded values → sequence number of the newest delete with them.
    newest: HashMap<Box<[u8]>, i64>,
    _memory: MemoryReservation,
}

// ---------------------------------------------------------------------------
// Planning
// ---------------------------------------------------------------------------

/// Partition of a file: spec ID and values.
type Partition = (i32, Vec<PartitionValue>);

impl ScanPlan {
    /// Match the delete files of a snapshot with `data`, which may be some
    /// of its data files only.
    pub(crate) fn new(
        metadata: &TableMetadata,
        table: &str,
        data: Vec<LiveFile>,
        deletes: Vec<LiveFile>,
    ) -> Result<Self, ConnectorError> {
        let mut plan = Deletes::default();
        let mut position = PositionIndex::default();
        // By the data file they are about.
        let mut vectors: HashMap<String, Vec<(i64, Arc<DeletionVector>)>> = HashMap::new();
        // Equality groups by scope (`None` = every data file) and columns.
        let mut groups: HashMap<(Option<Partition>, Vec<i32>), usize> = HashMap::new();
        let mut by_scope: HashMap<Option<Partition>, Vec<usize>> = HashMap::new();

        for delete in deletes {
            let LiveFile {
                spec_id,
                sequence_number,
                file,
            } = delete;
            if file.content == DataFileContent::PositionDeletes && file.file_format == "PUFFIN" {
                let (data_file, vector) = DeletionVector::new(table, file)?;
                let of_file = vectors.entry(data_file).or_default();
                of_file.push((sequence_number, Arc::new(vector)));
                continue;
            }
            let format = format_of(table, &file)?;
            if file.content != DataFileContent::EqualityDeletes {
                position.add(plan.position.len(), spec_id, sequence_number, &file);
                plan.position.push(PositionDeletes {
                    uri: file.file_path,
                    format,
                    loaded: Mutex::new(None),
                });
                continue;
            }
            let partitioned = metadata.is_partitioned(spec_id).ok_or_else(|| {
                ConnectorError::ReadError(format!(
                    "Iceberg table {table}: partition spec {spec_id} of '{}' not found",
                    file.file_path
                ))
            })?;
            let scope = partitioned.then_some((spec_id, file.partition));
            let mut ids = file.equality_ids;
            ids.sort_unstable();
            ids.dedup();
            let group = match groups.get(&(scope.clone(), ids.clone())) {
                Some(&group) => group,
                None => {
                    let columns = equality_columns(metadata, table, &ids, &file.file_path)?;
                    let group = plan.equality.len();
                    plan.equality.push(EqualityDeletes {
                        columns,
                        files: Vec::new(),
                        loaded: Mutex::new(None),
                    });
                    by_scope.entry(scope.clone()).or_default().push(group);
                    groups.insert((scope, ids), group);
                    group
                }
            };
            plan.equality[group].files.push(EqualityFile {
                sequence_number,
                uri: file.file_path,
                format,
            });
        }

        // The oldest data file each equality group concerns.
        let mut oldest = vec![i64::MAX; plan.equality.len()];
        let mut files = Vec::with_capacity(data.len());
        for d in data {
            let format = format_of(table, &d.file)?;
            let partition = (d.spec_id, d.file.partition);
            let of_file = vectors.get(&d.file.file_path).into_iter().flatten();
            let mut of_file: Vec<_> = of_file.filter(|(n, _)| *n >= d.sequence_number).collect();
            if of_file.len() > 1 {
                return Err(ConnectorError::ReadError(format!(
                    "Iceberg table {table}: '{}' has {} deletion vectors, but a file can have \
                     only one",
                    d.file.file_path,
                    of_file.len()
                )));
            }
            let vector = of_file.pop().map(|(_, vector)| vector.clone());
            let positions = if vector.is_some() {
                Vec::new()
            } else {
                position.of(&partition, d.sequence_number, &d.file.file_path)
            };
            if !positions.is_empty() {
                plan.concerned.insert(d.file.file_path.clone());
            }
            let mut equality = Vec::new();
            for scope in [None, Some(partition.clone())] {
                for &group in by_scope.get(&scope).into_iter().flatten() {
                    let newer = |f: &EqualityFile| f.sequence_number > d.sequence_number;
                    if plan.equality[group].files.iter().any(newer) {
                        oldest[group] = oldest[group].min(d.sequence_number);
                        equality.push(group);
                    }
                }
            }
            files.push(ScanFile {
                format,
                uri: d.file.file_path,
                contents: FileContents::new(partition, d.file.column_stats),
                sequence_number: d.sequence_number,
                vector,
                position: positions,
                equality,
            });
        }
        // A delete file no data file is older than has nothing to delete.
        for (group, oldest) in plan.equality.iter_mut().zip(oldest) {
            group.files.retain(|f| f.sequence_number > oldest);
        }
        Ok(Self {
            files,
            deletes: plan,
        })
    }
}

fn format_of(table: &str, file: &DataFile) -> Result<FileFormat, ConnectorError> {
    file.format().ok_or_else(|| {
        let content = match file.content {
            DataFileContent::Data => "data",
            _ => "delete",
        };
        ConnectorError::UnsupportedOperation(format!(
            "Iceberg table {table}: the format {} of the {content} file '{}' is not supported \
             (only PARQUET, ORC and AVRO are)",
            file.file_format, file.file_path
        ))
    })
}

fn equality_columns(
    metadata: &TableMetadata,
    table: &str,
    ids: &[i32],
    uri: &str,
) -> Result<Vec<(i32, Field)>, ConnectorError> {
    if ids.is_empty() {
        return Err(ConnectorError::ReadError(format!(
            "Iceberg table {table}: equality delete file '{uri}' names no columns"
        )));
    }
    ids.iter()
        .map(|id| {
            let field = metadata.all_fields.get(id).ok_or_else(|| {
                ConnectorError::UnsupportedOperation(format!(
                    "Iceberg table {table}: equality delete file '{uri}' compares field {id}, \
                     which is not a top-level column"
                ))
            })?;
            let data_type = field.field_type.to_arneb();
            let data_type = data_type.filter(|_| !field.field_type.is_nested());
            let data_type = data_type.ok_or_else(|| {
                ConnectorError::UnsupportedOperation(format!(
                    "Iceberg table {table}: equality delete file '{uri}' compares column '{}' \
                     of unsupported type {:?}",
                    field.name, field.field_type
                ))
            })?;
            Ok((*id, Field::new(&field.name, data_type.into(), true)))
        })
        .collect()
}

/// Finds the position delete files of a data file.
#[derive(Default)]
struct PositionIndex {
    /// Files that concern one data file, by its path.
    by_path: HashMap<String, Vec<(i64, usize)>>,
    /// The others, by partition, with their path bounds.
    by_partition: HashMap<Partition, Vec<PartitionDelete>>,
}

struct PartitionDelete {
    sequence_number: i64,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    index: usize,
}

impl PositionIndex {
    fn add(&mut self, index: usize, spec_id: i32, sequence_number: i64, file: &DataFile) {
        let (lower, upper) = file.delete_path_bounds.clone();
        // Equal bounds are the whole path: one cut short is rounded up.
        let only = file.referenced_data_file.clone().or_else(|| {
            let path = lower.clone().filter(|_| lower == upper)?;
            String::from_utf8(path).ok()
        });
        match only {
            Some(path) => self
                .by_path
                .entry(path)
                .or_default()
                .push((sequence_number, index)),
            None => self
                .by_partition
                .entry((spec_id, file.partition.clone()))
                .or_default()
                .push(PartitionDelete {
                    sequence_number,
                    lower,
                    upper,
                    index,
                }),
        }
    }

    fn of(&self, partition: &Partition, data_sequence: i64, path: &str) -> Vec<usize> {
        let named = self
            .by_path
            .get(path)
            .into_iter()
            .flatten()
            .filter(|(n, _)| *n >= data_sequence)
            .map(|(_, index)| *index);
        let in_partition = self
            .by_partition
            .get(partition)
            .into_iter()
            .flatten()
            .filter(|d| {
                d.sequence_number >= data_sequence
                    && d.lower.as_deref().is_none_or(|l| l <= path.as_bytes())
                    && d.upper.as_deref().is_none_or(|u| path.as_bytes() <= u)
            })
            .map(|d| d.index);
        named.chain(in_partition).collect()
    }
}

// ---------------------------------------------------------------------------
// Loading
// ---------------------------------------------------------------------------

/// What reading a delete file needs.
#[derive(Clone, Copy)]
pub(crate) struct DeleteReader<'a> {
    pub storage: &'a StorageRegistry,
    /// The fields' names in files written without field IDs.
    pub name_mapping: &'a [MappedField],
    /// The query's pool. The deletes have to be in memory whole, so a query
    /// they do not fit fails.
    pub pool: &'a Arc<dyn MemoryPool>,
}

impl DeleteReader<'_> {
    pub(crate) fn reservation(&self, name: &str) -> MemoryReservation {
        MemoryConsumer::new(name).register(self.pool.clone())
    }

    /// The columns `wanted` of a delete file, cast to their types.
    async fn open(
        &self,
        uri: &str,
        format: FileFormat,
        wanted: &[(i32, Field)],
        name_mapping: &[MappedField],
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let types = wanted.iter().map(|(_, field)| field.data_type());
        let file = OpenFile::open(self.storage, uri, format, types).await?;
        let columns = file.columns(name_mapping)?;
        let roots = wanted
            .iter()
            .map(|(id, field)| {
                columns.root_by_field.get(id).copied().ok_or_else(|| {
                    ExecutionError::InvalidOperation(format!(
                        "Iceberg delete file '{uri}' has no column '{}' (field {id})",
                        field.name()
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema: SchemaRef = Arc::new(Schema::new(
            wanted.iter().map(|(_, f)| f.clone()).collect::<Vec<_>>(),
        ));
        // A file's batches have its columns in the file's order.
        let mut in_order = roots.clone();
        in_order.sort_unstable();
        in_order.dedup();
        let sources: Vec<ColumnSource> = roots
            .iter()
            .map(|root| ColumnSource::File(in_order.binary_search(root).unwrap_or_default()))
            .collect();
        let (out, name) = (schema.clone(), uri.to_string());
        let adapt = move |batch| adapt_batch(&out, &sources, &name, batch);
        Ok(match file {
            OpenFile::Parquet(builder) => {
                let buffer =
                    parquet_scan::row_group_buffer_bytes(builder.metadata(), Some(&in_order));
                let stream = parquet_scan::build_split_stream(
                    builder,
                    &uri,
                    &[],
                    &[],
                    Some(&in_order),
                    None,
                    0,
                    1,
                )?;
                Box::pin(
                    ParquetBatchStream::new(schema, stream, uri.to_string())
                        .with_adapter(Box::new(adapt))
                        .with_memory_pool(self.pool, buffer),
                )
            }
            OpenFile::Other(file) => {
                let (batches, buffer) = file.read_split(&in_order, None, (0, 1), None);
                let batches = batches.map(move |batch| batch.and_then(&adapt));
                Box::pin(FileBatchStream::new(schema, batches).with_memory_pool(self.pool, buffer))
            }
        })
    }
}

fn read_error(e: ArnebError) -> ExecutionError {
    match e {
        ArnebError::Execution(e) => e,
        other => ExecutionError::InvalidOperation(other.to_string()),
    }
}

impl PositionDeletes {
    async fn load(
        &self,
        reader: DeleteReader<'_>,
        concerned: &HashSet<String>,
    ) -> Result<Arc<Positions>, ExecutionError> {
        let mut loaded = self.loaded.lock().await;
        if let Some(positions) = &*loaded {
            return Ok(positions.clone());
        }
        let mut memory = reader.reservation("iceberg position deletes");
        let mut by_file: HashMap<String, Vec<u64>> = HashMap::new();
        let wanted = [
            (
                DELETE_FILE_PATH_ID,
                Field::new("file_path", DataType::Utf8, true),
            ),
            (DELETE_FILE_POS_ID, Field::new("pos", DataType::Int64, true)),
        ];
        // Should the file have no field IDs.
        let names = wanted.each_ref().map(|(id, f)| MappedField {
            field_id: Some(*id),
            names: vec![f.name().clone()],
            fields: vec![],
        });
        let mut stream = reader.open(&self.uri, self.format, &wanted, &names).await?;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(read_error)?;
            let paths = batch.column(0).as_any().downcast_ref::<StringArray>();
            let rows = batch.column(1).as_any().downcast_ref::<Int64Array>();
            let (Some(paths), Some(rows)) = (paths, rows) else {
                return Err(self.invalid());
            };
            if paths.null_count() + rows.null_count() > 0 {
                return Err(self.invalid());
            }
            // The file is sorted by path, so rows of one path are together.
            let mut at = 0;
            while at < batch.num_rows() {
                let path = paths.value(at);
                let end = (at + 1..batch.num_rows())
                    .find(|&i| paths.value(i) != path)
                    .unwrap_or(batch.num_rows());
                if concerned.contains(path) {
                    if !by_file.contains_key(path) {
                        memory.try_grow(path.len())?;
                        by_file.insert(path.to_string(), Vec::new());
                    }
                    let positions = by_file.entry(path.to_string()).or_default();
                    let before = positions.capacity();
                    for &row in &rows.values()[at..end] {
                        positions.push(u64::try_from(row).map_err(|_| self.invalid())?);
                    }
                    memory.try_grow((positions.capacity() - before) * size_of::<u64>())?;
                }
                at = end;
            }
        }
        for positions in by_file.values_mut() {
            sort_positions(positions);
        }
        let positions = Arc::new(Positions {
            by_file,
            _memory: memory,
        });
        *loaded = Some(positions.clone());
        Ok(positions)
    }

    fn invalid(&self) -> ExecutionError {
        ExecutionError::InvalidOperation(format!(
            "Iceberg position delete file '{}' has an invalid row",
            self.uri
        ))
    }
}

/// Ascending, without repeats.
fn sort_positions(positions: &mut Vec<u64>) {
    if !positions.is_sorted_by(|a, b| a < b) {
        positions.sort_unstable();
        positions.dedup();
    }
}

fn row_converter<'a>(
    fields: impl Iterator<Item = &'a Field>,
) -> Result<RowConverter, ExecutionError> {
    RowConverter::new(
        fields
            .map(|f| SortField::new(f.data_type().clone()))
            .collect(),
    )
    .map_err(ExecutionError::from)
}

impl EqualityDeletes {
    async fn load(&self, reader: DeleteReader<'_>) -> Result<Arc<EqualityKeys>, ExecutionError> {
        /// Of an entry: the boxed key, the number and a control byte.
        const ENTRY: usize = size_of::<(Box<[u8]>, i64)>() + 1;
        let mut loaded = self.loaded.lock().await;
        if let Some(keys) = &*loaded {
            return Ok(keys.clone());
        }
        let mut memory = reader.reservation("iceberg equality deletes");
        let mut newest: HashMap<Box<[u8]>, i64> = HashMap::new();
        let mut key_bytes = 0;
        let converter = row_converter(self.columns.iter().map(|(_, f)| f))?;
        let mut opening = Vec::with_capacity(self.files.len());
        for file in &self.files {
            opening.push(async move {
                let stream = reader
                    .open(&file.uri, file.format, &self.columns, reader.name_mapping)
                    .await?;
                Ok::<_, ExecutionError>((file.sequence_number, stream))
            });
        }
        let mut files = futures::stream::iter(opening).buffer_unordered(DELETE_FETCH_CONCURRENCY);
        while let Some((number, mut stream)) = files.try_next().await? {
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(read_error)?;
                let rows = converter
                    .convert_columns(batch.columns())
                    .map_err(ExecutionError::from)?;
                for row in &rows {
                    let key: &[u8] = row.as_ref();
                    match newest.get_mut(key) {
                        Some(seen) => *seen = number.max(*seen),
                        None => {
                            key_bytes += key.len();
                            newest.insert(key.into(), number);
                        }
                    }
                }
                memory.try_resize(key_bytes + newest.capacity() * ENTRY)?;
            }
        }
        let keys = Arc::new(EqualityKeys {
            newest,
            _memory: memory,
        });
        *loaded = Some(keys.clone());
        Ok(keys)
    }
}

impl Deletes {
    /// Positions of the rows position deletes or a deletion vector take from
    /// `file`, ascending, and the memory reserved for them.
    pub(crate) async fn positions(
        &self,
        reader: DeleteReader<'_>,
        file: &ScanFile,
    ) -> Result<DeletedRows, ExecutionError> {
        if let Some(vector) = &file.vector {
            let (positions, memory) = vector.positions(reader).await?;
            return Ok(DeletedRows { positions, memory });
        }
        let mut loading = Vec::with_capacity(file.position.len());
        for &i in &file.position {
            loading.push(self.position[i].load(reader, &self.concerned));
        }
        let loaded: Vec<Arc<Positions>> = futures::stream::iter(loading)
            .buffered(DELETE_FETCH_CONCURRENCY)
            .try_collect()
            .await?;
        let of_file = || loaded.iter().filter_map(|p| p.by_file.get(&file.uri));
        let rows = of_file().map(Vec::len).sum::<usize>();
        let mut memory = reader.reservation("iceberg deleted positions");
        memory.try_grow(rows * size_of::<u64>())?;
        let mut all = Vec::with_capacity(rows);
        for positions in of_file() {
            all.extend_from_slice(positions);
        }
        sort_positions(&mut all);
        Ok(DeletedRows {
            positions: all,
            memory,
        })
    }

    /// The equality deletes to check rows of `file` against.
    pub(crate) async fn equality(
        &self,
        reader: DeleteReader<'_>,
        file: &ScanFile,
    ) -> Result<Vec<EqualityFilter>, ExecutionError> {
        let mut filters = Vec::with_capacity(file.equality.len());
        for &group in &file.equality {
            let group = &self.equality[group];
            let keys = group.load(reader).await?;
            if keys.newest.is_empty() {
                continue;
            }
            filters.push(EqualityFilter {
                field_ids: group.columns.iter().map(|(id, _)| *id).collect(),
                converter: row_converter(group.columns.iter().map(|(_, f)| f))?,
                schema: Arc::new(Schema::new(
                    group
                        .columns
                        .iter()
                        .map(|(_, f)| f.clone())
                        .collect::<Vec<_>>(),
                )),
                sources: Vec::new(),
                keys,
                sequence_number: file.sequence_number,
            });
        }
        Ok(filters)
    }
}

/// Removes the rows of one data file that equality deletes name.
pub(crate) struct EqualityFilter {
    /// The columns compared.
    pub field_ids: Vec<i32>,
    /// Where each of them is in the batches given to [`drop_deleted`]. One
    /// the data file does not have is its default value.
    pub sources: Vec<ColumnSource>,
    /// Of the columns compared.
    pub schema: SchemaRef,
    converter: RowConverter,
    keys: Arc<EqualityKeys>,
    /// Of the data file: only newer deletes count.
    sequence_number: i64,
}

/// `batch` without the rows any of `filters` deletes.
pub(crate) fn drop_deleted(
    filters: &[EqualityFilter],
    uri: &str,
    batch: RecordBatch,
) -> Result<RecordBatch, ArnebError> {
    let mut live = vec![true; batch.num_rows()];
    for f in filters {
        let compared = adapt_batch(&f.schema, &f.sources, uri, batch.clone())?;
        let rows = f
            .converter
            .convert_columns(compared.columns())
            .map_err(ExecutionError::from)?;
        for (live, row) in live.iter_mut().zip(&rows) {
            let deleted = f.keys.newest.get(row.as_ref());
            if deleted.is_some_and(|&n| n > f.sequence_number) {
                *live = false;
            }
        }
    }
    if live.iter().all(|l| *l) {
        return Ok(batch);
    }
    Ok(filter_record_batch(&batch, &BooleanArray::from(live)).map_err(ExecutionError::from)?)
}
