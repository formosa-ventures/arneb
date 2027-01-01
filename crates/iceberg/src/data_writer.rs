//! Parquet data files for Iceberg tables: the rows of a write, encoded as
//! they arrive and uploaded while the next ones come in.
//!
//! The files are not part of the table until a commit names them. All of
//! them go to one directory, which belongs to the statement.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{TableWriter, WrittenFile};
use arneb_execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arrow::array::RecordBatch;
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, WriteMultipart};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::{ArrowSchemaConverter, PARQUET_FIELD_ID_META_KEY};
use parquet::basic::{Compression, LogicalType, Repetition, Type as PhysicalType, ZstdLevel};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::{SchemaDescriptor, Type};

use crate::datasource::resolve;
use crate::encoder::Encoder;
use crate::manifest::{minimal_twos_complement, ColumnStats, PartitionValue};
use crate::manifest_writer::NewDataFile;
use crate::metadata::{IcebergField, IcebergType};
use crate::partition::Partitioning;
use crate::prune::after_prefix;

/// How large the writer lets things grow.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// A file is closed once it reaches this: Iceberg's default target.
    file_bytes: usize,
    /// A row group is closed once its encoded data reaches this. Until then
    /// it is in memory.
    row_group_bytes: usize,
    /// Rows, not encoded yet, that a file collects to encode them together.
    pending_bytes: usize,
    /// When memory is short a row group is closed early, but not below
    /// this: many tiny ones make a file slow to read.
    min_row_group_bytes: usize,
    /// Size of an upload's parts. A smaller file is uploaded in one request.
    part_bytes: usize,
    /// Parts of a file uploaded at the same time.
    parts: usize,
    /// Files open at the same time, one for each partition.
    open_files: usize,
    /// Memory for all of them.
    open_bytes: usize,
    /// How often a partition may get another file because its last one had
    /// to make room.
    reopened: usize,
}

impl Default for Limits {
    fn default() -> Self {
        const MIB: usize = 1024 * 1024;
        Self {
            file_bytes: 512 * MIB,
            row_group_bytes: 64 * MIB,
            pending_bytes: 16 * MIB,
            min_row_group_bytes: MIB,
            part_bytes: 8 * MIB,
            parts: 4,
            open_files: 100,
            open_bytes: 512 * MIB,
            reopened: 1000,
        }
    }
}

/// Characters of a string that a bound keeps, as Iceberg's default metrics
/// mode does.
const BOUND_CHARS: usize = 16;

/// Files completed at the same time.
const CLOSING: usize = 8;

fn failed(uri: &str, e: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::WriteError(format!("cannot write '{uri}': {e}"))
}

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

/// The Arrow and Parquet schema of a table's data files, with the field IDs
/// that readers find the columns by.
#[derive(Debug)]
struct FileSchema {
    fields: Vec<IcebergField>,
    arrow: SchemaRef,
    parquet: SchemaDescriptor,
}

impl FileSchema {
    fn new(fields: &[IcebergField]) -> Result<Self, ConnectorError> {
        let arrow = fields
            .iter()
            .map(|field| {
                let data_type = match &field.field_type {
                    // Nanoseconds are a type of format v3.
                    IcebergType::Timestamp { nanos: true }
                    | IcebergType::TimestampTz { nanos: true } => None,
                    IcebergType::Uuid => Some(ArrowDataType::FixedSizeBinary(16)),
                    IcebergType::Fixed(length) => i32::try_from(*length)
                        .ok()
                        .map(ArrowDataType::FixedSizeBinary),
                    nested if nested.is_nested() => None,
                    other => other.to_arneb().map(ArrowDataType::from),
                };
                let data_type = data_type.ok_or_else(|| {
                    ConnectorError::UnsupportedOperation(format!(
                        "cannot write Iceberg column '{}' of type {:?}",
                        field.name, field.field_type
                    ))
                })?;
                let id = (PARQUET_FIELD_ID_META_KEY.to_owned(), field.id.to_string());
                Ok(Field::new(&field.name, data_type, !field.required)
                    .with_metadata(HashMap::from([id])))
            })
            .collect::<Result<Vec<_>, ConnectorError>>()?;
        let arrow = Arc::new(Schema::new(arrow));
        let parquet = Self::parquet(fields, &arrow).map_err(|e| {
            ConnectorError::WriteError(format!("cannot make a Parquet schema: {e}"))
        })?;
        Ok(Self {
            fields: fields.to_vec(),
            arrow,
            parquet,
        })
    }

    /// As the `parquet` crate maps it, but with UUIDs marked as such, which
    /// Arrow has no type for.
    fn parquet(
        fields: &[IcebergField],
        arrow: &Schema,
    ) -> Result<SchemaDescriptor, parquet::errors::ParquetError> {
        let converted = ArrowSchemaConverter::new().convert(arrow)?;
        let columns = converted
            .root_schema()
            .get_fields()
            .iter()
            .zip(fields)
            .map(|(column, field)| match field.field_type {
                IcebergType::Uuid => {
                    Type::primitive_type_builder(&field.name, PhysicalType::FIXED_LEN_BYTE_ARRAY)
                        .with_length(16)
                        .with_logical_type(Some(LogicalType::Uuid))
                        .with_repetition(if field.required {
                            Repetition::REQUIRED
                        } else {
                            Repetition::OPTIONAL
                        })
                        .with_id(Some(field.id))
                        .build()
                        .map(Arc::new)
                }
                _ => Ok(Arc::clone(column)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let root = Type::group_type_builder("table")
            .with_fields(columns)
            .build()?;
        Ok(SchemaDescriptor::new(Arc::new(root)))
    }

    /// `batch` with the types of the file. A value that does not fit, and a
    /// NULL in a required column, is an error.
    fn conform(&self, batch: &RecordBatch) -> Result<RecordBatch, arrow::error::ArrowError> {
        if batch.num_columns() != self.fields.len() {
            return Err(arrow::error::ArrowError::InvalidArgumentError(format!(
                "got {} columns, the table has {}",
                batch.num_columns(),
                self.fields.len()
            )));
        }
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        let columns = batch
            .columns()
            .iter()
            .zip(self.arrow.fields())
            .map(|(column, field)| {
                if column.data_type() == field.data_type() {
                    Ok(Arc::clone(column))
                } else {
                    cast_with_options(column, field.data_type(), &strict)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        RecordBatch::try_new(Arc::clone(&self.arrow), columns)
    }
}

/// Fails for a column whose type cannot be written.
pub(crate) fn check_writable(fields: &[IcebergField]) -> Result<(), ConnectorError> {
    FileSchema::new(fields).map(|_| ())
}

// ---------------------------------------------------------------------------
// Statistics
// ---------------------------------------------------------------------------

/// A column's least or greatest value, comparable across row groups.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Extreme {
    Integer(i128),
    String(String),
}

impl Extreme {
    /// Decodes a Parquet statistic. `None` for a type that gets no bounds:
    /// floating point, as Parquet does not say whether there are NaNs, and
    /// binary types, by which Arneb skips no files.
    fn decode(bytes: &[u8], field_type: &IcebergType) -> Option<Self> {
        let int = || {
            let bytes = bytes.try_into().ok()?;
            Some(Self::Integer(i32::from_le_bytes(bytes).into()))
        };
        let long = || {
            let bytes = bytes.try_into().ok()?;
            Some(Self::Integer(i64::from_le_bytes(bytes).into()))
        };
        match field_type {
            IcebergType::Boolean => Some(Self::Integer((*bytes.first()?).into())),
            IcebergType::Int | IcebergType::Date => int(),
            IcebergType::Long | IcebergType::Timestamp { .. } | IcebergType::TimestampTz { .. } => {
                long()
            }
            // Parquet picks the storage by the precision.
            IcebergType::Decimal { precision, .. } => match precision {
                ..=9 => int(),
                10..=18 => long(),
                _ => {
                    let sign = if *bytes.first()? >= 0x80 { 0xFF } else { 0 };
                    let mut wide = [sign; 16];
                    wide[16usize.checked_sub(bytes.len())?..].copy_from_slice(bytes);
                    Some(Self::Integer(i128::from_be_bytes(wide)))
                }
            },
            IcebergType::String => String::from_utf8(bytes.to_vec()).ok().map(Self::String),
            _ => None,
        }
    }

    /// The bound in Iceberg's single-value encoding. A long string is cut
    /// short, and then rounded up if it is an upper bound; `None` when that
    /// is not possible.
    fn encode(self, field_type: &IcebergType, upper: bool) -> Option<Box<[u8]>> {
        Some(match (self, field_type) {
            (Self::Integer(v), IcebergType::Boolean) => Box::new([(v != 0).into()]),
            (Self::Integer(v), IcebergType::Int | IcebergType::Date) => {
                i32::try_from(v).ok()?.to_le_bytes().into()
            }
            (Self::Integer(v), IcebergType::Decimal { .. }) => {
                minimal_twos_complement(&v.to_be_bytes()).into()
            }
            (Self::Integer(v), _) => i64::try_from(v).ok()?.to_le_bytes().into(),
            (Self::String(s), _) => {
                let bound = match s.char_indices().nth(BOUND_CHARS) {
                    None => s,
                    Some((end, _)) if upper => after_prefix(&s[..end])?,
                    Some((end, _)) => s[..end].to_owned(),
                };
                bound.into_bytes().into()
            }
        })
    }
}

/// The values that are the least (or greatest) of every row group; `None`
/// if one of them does not tell.
fn extreme<'a>(
    groups: impl Iterator<Item = Option<&'a [u8]>>,
    field_type: &IcebergType,
    keep: Ordering,
) -> Option<Extreme> {
    let mut found: Option<Extreme> = None;
    for bytes in groups {
        let value = Extreme::decode(bytes?, field_type)?;
        if found.as_ref().is_none_or(|f| value.cmp(f) == keep) {
            found = Some(value);
        }
    }
    found
}

/// Describes a finished file from its Parquet footer.
fn describe(
    uri: String,
    bytes: usize,
    footer: &ParquetMetaData,
    fields: &[IcebergField],
    partition: Vec<PartitionValue>,
) -> NewDataFile {
    let groups = footer.row_groups();
    let column_stats = fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let chunks = || groups.iter().map(|g| g.column(i));
            let nulls = |c: &parquet::file::metadata::ColumnChunkMetaData| {
                c.statistics()?.null_count_opt().map(|n| n as i64)
            };
            // A row group of NULLs has no extremes and needs none.
            let with_values = || chunks().filter(|c| nulls(c) != Some(c.num_values()));
            let ty = &field.field_type;
            let lower = extreme(
                with_values().map(|c| c.statistics()?.min_bytes_opt()),
                ty,
                Ordering::Less,
            );
            let upper = extreme(
                with_values().map(|c| c.statistics()?.max_bytes_opt()),
                ty,
                Ordering::Greater,
            );
            ColumnStats {
                field_id: field.id,
                lower: lower.and_then(|v| v.encode(ty, false)),
                upper: upper.and_then(|v| v.encode(ty, true)),
                values: Some(chunks().map(|c| c.num_values()).sum()),
                nulls: chunks().map(nulls).sum(),
                nans: None,
            }
        })
        .collect();
    NewDataFile {
        file_path: uri,
        record_count: groups.iter().map(|g| g.num_rows()).sum(),
        file_size_in_bytes: bytes as i64,
        column_sizes: fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let size = groups.iter().map(|g| g.column(i).compressed_size()).sum();
                (f.id, size)
            })
            .collect(),
        column_stats,
        split_offsets: groups
            .iter()
            .filter_map(|g| g.columns().first())
            .map(|c| c.dictionary_page_offset().unwrap_or(c.data_page_offset()))
            .collect(),
        partition,
    }
}

// ---------------------------------------------------------------------------
// Upload
// ---------------------------------------------------------------------------

/// The upload of one file, in parts once it is larger than one.
struct Upload {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    limits: Limits,
    /// What a file has so far while it is smaller than a part.
    small: Vec<u8>,
    parts: Option<WriteMultipart>,
    /// Most bytes that `parts` can hold in memory.
    held: usize,
}

impl Upload {
    async fn push(&mut self, bytes: Vec<u8>) -> object_store::Result<()> {
        let mut bytes = Bytes::from(if self.parts.is_some() {
            bytes
        } else if self.small.len() + bytes.len() < self.limits.part_bytes {
            self.small.extend_from_slice(&bytes);
            return Ok(());
        } else {
            let upload = self.store.put_multipart(&self.path).await?;
            self.parts = Some(WriteMultipart::new_with_chunk_size(
                upload,
                self.limits.part_bytes,
            ));
            let mut start = std::mem::take(&mut self.small);
            start.extend_from_slice(&bytes);
            start
        });
        if let Some(parts) = &mut self.parts {
            // `put` starts every full part at once.
            while !bytes.is_empty() {
                parts.wait_for_capacity(self.limits.parts).await?;
                let piece = bytes.split_to(bytes.len().min(self.limits.part_bytes));
                self.held =
                    (self.held + piece.len()).min((self.limits.parts + 1) * self.limits.part_bytes);
                parts.put(piece);
            }
        }
        Ok(())
    }

    /// Waits until every full part is stored.
    async fn settle(&mut self) -> object_store::Result<()> {
        if let Some(parts) = &mut self.parts {
            parts.wait_for_capacity(0).await?;
            self.held = self.held.min(self.limits.part_bytes);
        }
        Ok(())
    }

    fn memory(&self) -> usize {
        self.small.capacity() + self.held
    }

    async fn finish(mut self) -> object_store::Result<()> {
        match self.parts.take() {
            Some(parts) => parts.finish().await?,
            None => {
                let bytes = std::mem::take(&mut self.small);
                self.store.put(&self.path, bytes.into()).await?
            }
        };
        Ok(())
    }

    async fn abort(mut self) {
        if let Some(parts) = self.parts.take() {
            abort_parts(parts, &self.path).await;
        }
    }
}

async fn abort_parts(parts: WriteMultipart, path: &ObjectPath) {
    if let Err(error) = parts.abort().await {
        tracing::warn!(%path, %error, "cannot abort the upload of an uncommitted data file");
    }
}

/// The store keeps the parts of an upload that nobody ends, so a query that
/// is dropped (a cancel, a timeout) ends it here.
impl Drop for Upload {
    fn drop(&mut self) {
        let Some(parts) = self.parts.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let path = self.path.clone();
            runtime.spawn(async move { abort_parts(parts, &path).await });
        }
    }
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

struct OpenFile {
    uri: String,
    encoder: Encoder,
    upload: Upload,
    /// When it last got rows, in batches.
    used: u64,
}

impl OpenFile {
    async fn write(&mut self, batch: &RecordBatch, limits: Limits) -> Result<(), ConnectorError> {
        self.encoder
            .write(batch)
            .await
            .map_err(|e| failed(&self.uri, e))?;
        if self.encoder.in_progress_size() >= limits.row_group_bytes {
            let flushed = self.encoder.flush().await;
            flushed.map_err(|e| failed(&self.uri, e))?;
        }
        self.drain().await
    }

    /// Hands what the encoder has finished to the upload.
    async fn drain(&mut self) -> Result<(), ConnectorError> {
        let bytes = self.encoder.take_bytes();
        if bytes.is_empty() {
            return Ok(());
        }
        let pushed = self.upload.push(bytes).await;
        pushed.map_err(|e| failed(&self.uri, e))
    }

    /// Encodes the rows kept back and waits for the upload. If that does not
    /// halve the memory, closes the row group unless it is tiny.
    async fn shrink(&mut self, limits: Limits) -> Result<(), ConnectorError> {
        let before = self.memory();
        let encoded = self.encoder.encode().await;
        encoded.map_err(|e| failed(&self.uri, e))?;
        let settled = self.upload.settle().await;
        settled.map_err(|e| failed(&self.uri, e))?;
        if self.memory() <= before / 2 {
            return Ok(());
        }
        if self.encoder.in_progress_size() >= limits.min_row_group_bytes {
            let flushed = self.encoder.flush().await;
            flushed.map_err(|e| failed(&self.uri, e))?;
            self.drain().await?;
            let settled = self.upload.settle().await;
            settled.map_err(|e| failed(&self.uri, e))?;
        }
        Ok(())
    }

    fn size(&self) -> usize {
        self.encoder.bytes_written() + self.encoder.in_progress_size()
    }

    fn memory(&self) -> usize {
        self.encoder.memory() + self.upload.memory()
    }

    /// Ends the file, which has the rows of `partition`.
    async fn close(
        mut self,
        partition: Vec<PartitionValue>,
        fields: &[IcebergField],
    ) -> Result<NewDataFile, ConnectorError> {
        let footer = self.encoder.finish().await;
        let footer = footer.map_err(|e| failed(&self.uri, e))?;
        self.drain().await?;
        let bytes = self.encoder.bytes_written();
        let OpenFile { uri, upload, .. } = self;
        upload.finish().await.map_err(|e| failed(&uri, e))?;
        Ok(describe(uri, bytes, &footer, fields, partition))
    }
}

/// Writes a table's rows to Parquet files (zstd) in one directory, a file
/// for each partition or more.
pub struct IcebergDataWriter {
    schema: FileSchema,
    partitioning: Partitioning,
    limits: Limits,
    store: Arc<dyn ObjectStore>,
    /// The directory, as a URI and in the store.
    directory: (String, ObjectPath),
    memory: MemoryReservation,
    /// The files that take rows, by partition.
    open: HashMap<Vec<PartitionValue>, OpenFile>,
    /// Partitions whose file was closed to make room for others.
    evicted: HashSet<Vec<PartitionValue>>,
    reopened: usize,
    batches: u64,
    /// Every file this writer has begun.
    begun: Vec<ObjectPath>,
    done: Vec<NewDataFile>,
}

impl IcebergDataWriter {
    /// A writer of files into `directory` (a URI). `fields` are the table's
    /// columns, and those of the batches, in order. Fails for a column whose
    /// type cannot be written.
    pub(crate) fn new(
        storage: &StorageRegistry,
        directory: &str,
        fields: &[IcebergField],
        partitioning: Partitioning,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<Self, ConnectorError> {
        let directory = directory.trim_end_matches('/');
        let (store, path) = resolve(storage, directory)?;
        Ok(Self {
            schema: FileSchema::new(fields)?,
            partitioning,
            limits: Limits::default(),
            store,
            directory: (directory.to_owned(), path),
            memory: MemoryConsumer::new("IcebergDataWriter").register(Arc::clone(memory_pool)),
            open: HashMap::new(),
            evicted: HashSet::new(),
            reopened: 0,
            batches: 0,
            begun: Vec::new(),
            done: Vec::new(),
        })
    }

    fn begin(&mut self) -> Result<OpenFile, ConnectorError> {
        let name = format!("{}.parquet", uuid::Uuid::new_v4());
        let uri = format!("{}/{name}", self.directory.0);
        let path = self.directory.1.clone().join(name.as_str());
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_created_by(concat!("arneb version ", env!("CARGO_PKG_VERSION")).to_owned())
            // Closed by size, below.
            .set_max_row_group_row_count(None)
            .build();
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(true)
            .with_parquet_schema(self.schema.parquet.clone());
        let encoder = Encoder::new(
            Arc::clone(&self.schema.arrow),
            options,
            self.limits.pending_bytes,
        );
        let encoder = encoder.map_err(|e| failed(&uri, e))?;
        self.begun.push(path.clone());
        Ok(OpenFile {
            uri,
            encoder,
            upload: Upload {
                store: Arc::clone(&self.store),
                path,
                limits: self.limits,
                small: Vec::new(),
                parts: None,
                held: 0,
            },
            used: 0,
        })
    }

    /// Adds rows of one partition.
    async fn append(
        &mut self,
        partition: Vec<PartitionValue>,
        batch: &RecordBatch,
    ) -> Result<(), ConnectorError> {
        if !self.open.contains_key(&partition) {
            if self.evicted.remove(&partition) {
                self.reopened += 1;
                if self.reopened > self.limits.reopened {
                    return Err(ConnectorError::WriteError(format!(
                        "the rows go back and forth between too many partitions, which would \
                         leave the table with very many small files; add an ORDER BY of the \
                         partition columns to the query (files in '{}')",
                        self.directory.0
                    )));
                }
            }
            if self.open.len() >= self.limits.open_files {
                // Several, as they can be closed at the same time.
                self.evict(self.limits.open_files.div_ceil(4)).await?;
            }
            let file = self.begin()?;
            self.open.insert(partition.clone(), file);
        }
        let Some(file) = self.open.get_mut(&partition) else {
            return Ok(());
        };
        file.used = self.batches;
        file.write(batch, self.limits).await?;
        if file.size() >= self.limits.file_bytes {
            self.close(vec![partition]).await?;
        }
        Ok(())
    }

    /// Closes the `count` files that have not got rows for the longest time.
    async fn evict(&mut self, count: usize) -> Result<(), ConnectorError> {
        let mut files: Vec<_> = self.open.iter().map(|(p, f)| (f.used, p)).collect();
        files.sort_unstable_by_key(|(used, _)| *used);
        let oldest: Vec<_> = files
            .into_iter()
            .take(count)
            .map(|(_, partition)| partition.clone())
            .collect();
        self.evicted.extend(oldest.iter().cloned());
        self.close(oldest).await
    }

    async fn close(&mut self, partitions: Vec<Vec<PartitionValue>>) -> Result<(), ConnectorError> {
        let files: Vec<_> = partitions
            .into_iter()
            .filter_map(|p| self.open.remove_entry(&p))
            .collect();
        let fields = &self.schema.fields;
        let closing = files
            .into_iter()
            .map(|(partition, file)| file.close(partition, fields));
        let done: Vec<_> = stream::iter(closing)
            .buffer_unordered(CLOSING)
            .try_collect()
            .await?;
        self.done.extend(done);
        Ok(())
    }

    /// Reserves the memory in use. When there is not enough, the largest
    /// files close their row groups and, but for the last one, end. What is
    /// left is small and in use either way, so it is recorded even past the
    /// limit.
    async fn reserve(&mut self) -> Result<(), ConnectorError> {
        loop {
            let used: usize = self.open.values().map(OpenFile::memory).sum();
            if used <= self.limits.open_bytes && self.memory.try_resize(used).is_ok() {
                return Ok(());
            }
            let only = self.open.len() == 1;
            let largest = self.open.iter_mut().max_by_key(|(_, f)| f.memory());
            let Some((partition, file)) = largest else {
                return Ok(());
            };
            let before = file.memory();
            file.shrink(self.limits).await?;
            // Not worth another look at all of them.
            if file.memory() <= before / 2 {
                continue;
            }
            if only {
                let used = file.memory();
                if self.memory.try_resize(used).is_err() {
                    self.memory.grow(used - self.memory.size());
                }
                return Ok(());
            }
            let partition = partition.clone();
            self.evicted.insert(partition.clone());
            self.close(vec![partition]).await?;
        }
    }
}

#[async_trait]
impl TableWriter for IcebergDataWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let parts = self
            .schema
            .conform(&batch)
            .and_then(|batch| self.partitioning.split(batch))
            .map_err(|e| failed(&self.directory.0, e))?;
        self.batches += 1;
        for (partition, rows) in parts {
            self.append(partition, &rows).await?;
        }
        self.reserve().await
    }

    async fn finish(mut self: Box<Self>) -> Result<Vec<WrittenFile>, ConnectorError> {
        self.close(self.open.keys().cloned().collect()).await?;
        self.memory.free();
        std::mem::take(&mut self.done)
            .into_iter()
            .map(|file| {
                Ok(WrittenFile {
                    rows: file.record_count as u64,
                    bytes: file.file_size_in_bytes as u64,
                    state: serde_json::to_value(&file).map_err(|e| failed(&file.file_path, e))?,
                })
            })
            .collect()
    }

    async fn abort(mut self: Box<Self>) {
        for (_, file) in self.open.drain() {
            file.upload.abort().await;
        }
        for path in &self.begun {
            match self.store.delete(path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => {
                    tracing::warn!(%path, %error, "cannot delete an uncommitted data file");
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "data_writer_tests.rs"]
mod tests;
