//! Position delete files: which rows of which data files are gone, written by
//! a statement that changes rows and applied by every scan after its commit.
//!
//! Each data file gets a delete file of its own, or several when more than one
//! task reads it. Readers then open only those of the data files they scan.

use std::collections::{BTreeMap, HashMap};
use std::ops::RangeInclusive;
use std::sync::Arc;

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{TableWriter, WrittenFile};
use arneb_execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;

use crate::data_writer::failed;
use crate::datasource::{resolve, FilePartition};
use crate::manifest::{ColumnStats, DELETE_FILE_PATH_ID, DELETE_FILE_POS_ID};
use crate::manifest_writer::{DeletesFrom, NewDataFile};

/// Delete files written at the same time. They are small.
const WRITING: usize = 16;
/// Rows encoded at once.
const CHUNK: usize = 64 * 1024;
/// Less than this is kept when memory is short, as writing it early would leave
/// the table with more files and free next to nothing.
const MIN_FLUSH_BYTES: usize = 1024 * 1024;
/// What a data file takes in memory besides its name and its positions.
const ENTRY_BYTES: usize = 256;

/// The deleted rows of one data file.
struct DeletedRows {
    /// As the scan gave it.
    partition: String,
    positions: RoaringTreemap,
    memory: usize,
}

/// Collects the IDs of deleted rows
/// ([`row_id_columns`](crate::datasource::row_id_columns)) and writes them to
/// files in one directory at the end, or whenever memory is short.
pub(crate) struct PositionDeleteWriter {
    store: Arc<dyn ObjectStore>,
    /// The directory, as a URI and in the store.
    directory: (String, ObjectPath),
    schema: SchemaRef,
    /// By data file.
    rows: HashMap<String, DeletedRows>,
    memory: MemoryReservation,
    /// Whether a row came twice, as far as its file was not written yet.
    repeated: bool,
    done: Vec<NewDataFile>,
}

impl PositionDeleteWriter {
    pub(crate) fn new(
        storage: &StorageRegistry,
        directory: &str,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<Self, ConnectorError> {
        let directory = directory.trim_end_matches('/');
        let (store, path) = resolve(storage, directory)?;
        let field = |name: &str, data_type, id: i32| {
            let id = (PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
            Field::new(name, data_type, false).with_metadata(HashMap::from([id]))
        };
        Ok(Self {
            store,
            directory: (directory.to_owned(), path),
            schema: Arc::new(Schema::new(vec![
                field("file_path", DataType::Utf8, DELETE_FILE_PATH_ID),
                field("pos", DataType::Int64, DELETE_FILE_POS_ID),
            ])),
            rows: HashMap::new(),
            memory: MemoryConsumer::new("PositionDeleteWriter").register(Arc::clone(memory_pool)),
            repeated: false,
            done: Vec::new(),
        })
    }

    /// Whether a row was deleted twice. Of rows that were written early, this
    /// writer does not know any more.
    pub(crate) fn repeated(&self) -> bool {
        self.repeated
    }

    /// Notes the rows of a batch, and the memory in use.
    fn collect(&mut self, batch: &RecordBatch) -> Result<(), String> {
        let text = |i: usize| {
            let column = batch
                .columns()
                .get(i)
                .and_then(|c| c.as_string_opt::<i32>());
            column.ok_or("its columns are not row IDs")
        };
        let (paths, partitions) = (text(0)?, text(2)?);
        let positions = batch.column(1).as_primitive_opt::<Int64Type>();
        let positions = positions.ok_or("its columns are not row IDs")?.values();
        let mut at = 0;
        while at < batch.num_rows() {
            let path = paths.value(at);
            let end = (at + 1..batch.num_rows())
                .find(|&i| paths.value(i) != path)
                .unwrap_or(batch.num_rows());
            if !self.rows.contains_key(path) {
                let partition = partitions.value(at).to_owned();
                let entry = DeletedRows {
                    memory: ENTRY_BYTES + path.len() + partition.len(),
                    partition,
                    positions: RoaringTreemap::new(),
                };
                self.memory.grow(entry.memory);
                self.rows.insert(path.to_owned(), entry);
            }
            if let Some(rows) = self.rows.get_mut(path) {
                for run in runs(&positions[at..end]) {
                    let run = run.ok_or("a position is negative")?;
                    let length = run.end() - run.start() + 1;
                    self.repeated |= rows.positions.insert_range(run) < length;
                }
                let memory = ENTRY_BYTES
                    + path.len()
                    + rows.partition.len()
                    + rows.positions.serialized_size();
                // What is there is in use either way.
                match memory.checked_sub(rows.memory) {
                    Some(more) => self.memory.grow(more),
                    None => self.memory.shrink(rows.memory - memory),
                }
                rows.memory = memory;
            }
            at = end;
        }
        Ok(())
    }

    /// Writes what has been collected.
    async fn flush(&mut self) -> Result<(), ConnectorError> {
        let rows = std::mem::take(&mut self.rows);
        let this = &*self;
        let files: Vec<_> = stream::iter(rows)
            .map(|(path, rows)| this.write_file(path, rows))
            .buffer_unordered(WRITING)
            .try_collect()
            .await?;
        self.done.extend(files);
        self.memory.free();
        Ok(())
    }

    async fn write_file(
        &self,
        data_file: String,
        rows: DeletedRows,
    ) -> Result<NewDataFile, ConnectorError> {
        let name = format!("{}-deletes.parquet", uuid::Uuid::new_v4());
        let uri = format!("{}/{name}", self.directory.0);
        let partition: FilePartition =
            serde_json::from_str(&rows.partition).map_err(|e| failed(&uri, e))?;
        let bytes = self.encode(&data_file, &rows.positions).await;
        let bytes = bytes.map_err(|e| failed(&uri, e))?;
        let size = bytes.len();
        let path = self.directory.1.clone().join(name.as_str());
        let stored = self.store.put(&path, bytes.into()).await;
        stored.map_err(|e| failed(&uri, e))?;

        let count = rows.positions.len() as i64;
        let stats = |field_id, lower: Box<[u8]>, upper| ColumnStats {
            field_id,
            lower: Some(lower),
            upper: Some(upper),
            values: Some(count),
            nulls: Some(0),
            nans: None,
        };
        // Whole, not cut short: equal bounds name the data file.
        let name: Box<[u8]> = data_file.as_bytes().into();
        let position = |p: Option<u64>| Box::from(p.unwrap_or_default().to_le_bytes());
        Ok(NewDataFile {
            file_path: uri,
            record_count: count,
            file_size_in_bytes: size as i64,
            column_sizes: BTreeMap::new(),
            column_stats: vec![
                stats(
                    DELETE_FILE_POS_ID,
                    position(rows.positions.min()),
                    position(rows.positions.max()),
                ),
                stats(DELETE_FILE_PATH_ID, name.clone(), name),
            ],
            split_offsets: Vec::new(),
            partition: partition.values,
            deletes: Some(DeletesFrom {
                data_file,
                spec_id: partition.spec_id,
            }),
        })
    }

    async fn encode(
        &self,
        data_file: &str,
        positions: &RoaringTreemap,
    ) -> Result<Vec<u8>, parquet::errors::ParquetError> {
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_created_by(concat!("arneb version ", env!("CARGO_PKG_VERSION")).to_owned())
            .build();
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(true);
        let schema = Arc::clone(&self.schema);
        let mut writer = ArrowWriter::try_new_with_options(Vec::new(), schema, options)?;
        let mut positions = positions.iter().map(|p| p as i64);
        loop {
            let chunk: Vec<i64> = positions.by_ref().take(CHUNK).collect();
            if chunk.is_empty() {
                break;
            }
            let names = std::iter::repeat_n(data_file, chunk.len());
            let batch = RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![
                    Arc::new(StringArray::from_iter_values(names)),
                    Arc::new(Int64Array::from(chunk)),
                ],
            )?;
            writer.write(&batch)?;
            tokio::task::yield_now().await;
        }
        writer.into_inner()
    }
}

/// The runs of consecutive numbers in `positions`; `None` for a negative one.
fn runs(positions: &[i64]) -> impl Iterator<Item = Option<RangeInclusive<u64>>> + '_ {
    let runs = positions.chunk_by(|a, b| a.checked_add(1) == Some(*b));
    runs.map(|run| {
        let first = u64::try_from(*run.first()?).ok()?;
        Some(first..=first + (run.len() as u64 - 1))
    })
}

#[async_trait]
impl TableWriter for PositionDeleteWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        let collected = self.collect(&batch);
        collected.map_err(|e| failed(&self.directory.0, e))?;
        // Asks whether the pool has what is in use by now.
        if self.memory.size() >= MIN_FLUSH_BYTES && self.memory.try_grow(0).is_err() {
            self.flush().await?;
        }
        Ok(())
    }

    async fn finish(mut self: Box<Self>) -> Result<Vec<WrittenFile>, ConnectorError> {
        self.flush().await?;
        let files = self.done.iter();
        files.map(NewDataFile::to_written).collect()
    }

    async fn abort(mut self: Box<Self>) {
        for file in &self.done {
            let Some((_, name)) = file.file_path.rsplit_once('/') else {
                continue;
            };
            let path = self.directory.1.clone().join(name);
            if let Err(error) = self.store.delete(&path).await {
                tracing::warn!(%path, %error, "cannot delete an uncommitted delete file");
            }
        }
    }
}
