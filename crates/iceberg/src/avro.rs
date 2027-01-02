//! Avro data and delete files.
//!
//! An Avro file is a header and then blocks of rows, each followed by the
//! file's sync marker. This module finds the blocks that a scan split reads;
//! `arrow-avro` decodes them.
//!
//! A split reads the blocks whose preceding sync marker starts in its range
//! of bytes, so every block is in exactly one split. (`arrow-avro`'s own
//! reader of a range passes over a block when the marker before it lies
//! across two ranges.)

use std::collections::HashMap;
use std::io::{Cursor, Read};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, ListArray, MapArray, RecordBatch, RecordBatchOptions, StructArray,
};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::error::ArrowError;
use arrow_avro::reader::{read_header_info, ReaderBuilder};
use bytes::{Buf, Bytes, BytesMut};
use futures::{Stream, StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::Value;

use arneb_common::error::{ArnebError, ExecutionError};

use crate::metadata::with_field_id;

/// Bytes read from the start of a file at first, for its header.
const HEADER_BYTES: u64 = 64 * 1024;
/// Bytes read at a time after that.
const CHUNK_BYTES: u64 = 8 * 1024 * 1024;
const MAGIC: &[u8] = b"Obj\x01";
const SYNC_BYTES: usize = 16;
/// The most bytes that the row count and the length of a block take.
const MAX_BLOCK_HEADER: usize = 20;

/// An Avro file whose header has been read.
pub(crate) struct AvroFile {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    size: u64,
    header: Bytes,
    sync: [u8; SYNC_BYTES],
    /// The file's columns, with the field IDs its schema gives them.
    fields: Fields,
}

fn invalid(path: &ObjectPath, e: impl std::fmt::Display) -> ExecutionError {
    ExecutionError::InvalidOperation(format!("Avro file '{path}': {e}"))
}

impl AvroFile {
    pub(crate) async fn open(
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
    ) -> Result<Self, ExecutionError> {
        let size = store.head(path).await.map_err(|e| invalid(path, e))?.size;
        let mut length = HEADER_BYTES.min(size);
        let (header, info) = loop {
            if length < MAGIC.len() as u64 {
                return Err(invalid(path, "it is too short"));
            }
            let start = store.get_range(path, 0..length).await;
            let start = start.map_err(|e| invalid(path, e))?;
            if !start.starts_with(MAGIC) {
                return Err(invalid(path, "it does not start as an Avro file does"));
            }
            match read_header_info(Cursor::new(&start)) {
                Ok(info) => break (start, info),
                // It may only be longer than what was read.
                Err(_) if length < size => length = (length * 4).min(size),
                Err(e) => return Err(invalid(path, e)),
            }
        };
        let header_length = usize::try_from(info.header_len()).unwrap_or(usize::MAX);
        if header_length < SYNC_BYTES || header_length > header.len() {
            return Err(invalid(path, "its header is damaged"));
        }
        let schema = info.writer_schema().map_err(|e| invalid(path, e))?;
        let schema: Value =
            serde_json::from_str(&schema.json_string).map_err(|e| invalid(path, e))?;
        let header = Bytes::copy_from_slice(&header[..header_length]);
        let decoded = ReaderBuilder::new()
            .build(Cursor::new(&header))
            .map_err(|e| invalid(path, e))?
            .schema();
        let mut names = HashMap::new();
        let fields = with_ids(
            &schema,
            &DataType::Struct(decoded.fields.clone()),
            &mut names,
        );
        let DataType::Struct(fields) = fields.map_err(|e| invalid(path, e))? else {
            return Err(invalid(path, "its rows are not records"));
        };
        Ok(Self {
            store: store.clone(),
            path: path.clone(),
            size,
            header,
            sync: info.sync(),
            fields,
        })
    }

    pub(crate) fn fields(&self) -> &Fields {
        &self.fields
    }

    /// About how many bytes of the file a split holds at a time.
    pub(crate) fn buffer_bytes(&self, splits: usize) -> usize {
        (self.size / splits.max(1) as u64).min(CHUNK_BYTES) as usize
    }

    /// The rows of split `split` of `splits`: the columns at `roots`, in
    /// ascending order.
    pub(crate) fn read_split(
        self,
        roots: &[usize],
        batch_size: usize,
        split: usize,
        splits: usize,
    ) -> impl Stream<Item = Result<RecordBatch, ArnebError>> + Send + 'static {
        let splits = splits.max(1) as u64;
        let bound = |n: u64| (u128::from(self.size) * u128::from(n) / u128::from(splits)) as u64;
        // The header ends with the marker before the first block.
        let first_marker = (self.header.len() - SYNC_BYTES) as u64;
        let range = bound(split as u64).max(first_marker)..bound(split as u64 + 1);
        let blocks = Blocks {
            store: self.store,
            path: self.path.clone(),
            size: self.size,
            sync: self.sync,
            buffer: BytesMut::new(),
            at: range.start,
            end: range.end,
            located: false,
        };
        let decoder = Arc::new(BlockDecoder {
            header: self.header,
            path: self.path,
            schema: Arc::new(Schema::new(
                roots
                    .iter()
                    .map(|&root| self.fields[root].clone())
                    .collect::<Vec<_>>(),
            )),
            roots: roots.to_vec(),
            batch_size,
        });
        futures::stream::try_unfold(blocks, |mut blocks| async move {
            let run = blocks.next_run().await?;
            Ok::<_, ArnebError>(run.map(|run| (run, blocks)))
        })
        .map(move |run| {
            let batches = decoder.clone().decode(run?)?;
            Ok::<_, ArnebError>(futures::stream::iter(batches))
        })
        .try_flatten()
    }
}

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

/// `data_type`, what `arrow-avro` reads the type `schema` as, with the field
/// IDs that `schema` gives the fields of records. A map that Iceberg writes as
/// an array of its entries, because its keys are not strings, becomes one.
fn with_ids<'a>(
    schema: &'a Value,
    data_type: &DataType,
    names: &mut HashMap<&'a str, &'a Value>,
) -> Result<DataType, String> {
    let schema = match schema {
        // NULL or a value.
        Value::Array(branches) => {
            let mut branches = branches.iter().filter(|b| b.as_str() != Some("null"));
            match (branches.next(), branches.next()) {
                (Some(only), None) => only,
                // Not a type of Iceberg's: reading the column fails.
                _ => return Ok(data_type.clone()),
            }
        }
        other => other,
    };
    if !data_type.is_nested() {
        return Ok(data_type.clone());
    }
    let schema = match schema {
        Value::String(name) => *names
            .get(name.as_str())
            .ok_or_else(|| format!("its schema uses the type '{name}', which cannot be found"))?,
        other => other,
    };
    let part = |name: &str| {
        let part = schema.get(name);
        part.ok_or_else(|| format!("its schema has a type without '{name}'"))
    };
    let kind = part("type")?;
    match (kind.as_str(), data_type) {
        (None, _) => with_ids(kind, data_type, names),
        (Some("record"), DataType::Struct(fields)) => {
            if let Some(name) = schema.get("name").and_then(Value::as_str) {
                names.insert(name, schema);
            }
            let columns = part("fields")?.as_array().map_or(&[][..], Vec::as_slice);
            if columns.len() != fields.len() {
                return Err("its schema does not match its fields".to_string());
            }
            let fields = columns.iter().zip(fields).map(|(column, field)| {
                let data_type = column.get("type").unwrap_or(&Value::Null);
                let data_type = with_ids(data_type, field.data_type(), names)?;
                let id = column.get("field-id").and_then(Value::as_i64);
                let field = Field::new(field.name(), data_type, true);
                Ok(match id.and_then(|id| i32::try_from(id).ok()) {
                    Some(id) => with_field_id(field, id),
                    None => field,
                })
            });
            Ok(DataType::Struct(fields.collect::<Result<_, String>>()?))
        }
        (Some("array"), DataType::List(element)) => {
            let item = with_ids(part("items")?, element.data_type(), names)?;
            match item {
                DataType::Struct(entry)
                    if schema.get("logicalType").and_then(Value::as_str) == Some("map")
                        && entry.len() == 2 =>
                {
                    Ok(map_of(entry[0].data_type(), entry[1].data_type()))
                }
                item => Ok(DataType::List(Arc::new(
                    element.as_ref().clone().with_data_type(item),
                ))),
            }
        }
        (Some("map"), DataType::Map(entries, _)) => match entries.data_type() {
            DataType::Struct(entry) if entry.len() == 2 => {
                let value = with_ids(part("values")?, entry[1].data_type(), names)?;
                Ok(map_of(entry[0].data_type(), &value))
            }
            _ => Err("its schema has a map without values".to_string()),
        },
        (Some(kind), _) => Err(format!(
            "its schema has a type '{kind}' read as {data_type}"
        )),
    }
}

fn map_of(key: &DataType, value: &DataType) -> DataType {
    let entry = [
        Field::new("key", key.clone(), false),
        Field::new("value", value.clone(), true),
    ];
    let entry = DataType::Struct(entry.into_iter().collect());
    DataType::Map(Arc::new(Field::new("entries", entry, false)), false)
}

/// `array`, as `arrow-avro` reads it, in the type [`with_ids`] made of its.
fn in_type(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef, ArrowError> {
    if array.data_type() == data_type {
        return Ok(array.clone());
    }
    let map = |entries: &Arc<Field>, offsets, keys, values, nulls| {
        let DataType::Struct(entry) = entries.data_type() else {
            return Err(ArrowError::SchemaError("a map without entries".to_string()));
        };
        let columns = vec![
            in_type(keys, entry[0].data_type())?,
            in_type(values, entry[1].data_type())?,
        ];
        let entry = StructArray::try_new(entry.clone(), columns, None)?;
        let map = MapArray::try_new(entries.clone(), offsets, entry, nulls, false)?;
        Ok(Arc::new(map) as ArrayRef)
    };
    Ok(match (array.data_type(), data_type) {
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let parts = array.as_struct();
            let columns = parts.columns().iter().zip(fields);
            let columns = columns.map(|(column, field)| in_type(column, field.data_type()));
            Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns.collect::<Result<_, _>>()?,
                parts.nulls().cloned(),
                parts.len(),
            )?)
        }
        (DataType::List(_), DataType::List(element)) => {
            let list = array.as_list::<i32>();
            Arc::new(ListArray::try_new(
                element.clone(),
                list.offsets().clone(),
                in_type(list.values(), element.data_type())?,
                list.nulls().cloned(),
            )?)
        }
        (DataType::List(_), DataType::Map(entries, _)) => {
            let list = array.as_list::<i32>();
            let entry = list.values().as_struct();
            if entry.null_count() > 0 {
                let e = "a map with an entry that is NULL".to_string();
                return Err(ArrowError::InvalidArgumentError(e));
            }
            let (offsets, nulls) = (list.offsets().clone(), list.nulls().cloned());
            map(entries, offsets, entry.column(0), entry.column(1), nulls)?
        }
        (DataType::Map(..), DataType::Map(entries, _)) => {
            let file = array.as_map();
            let (offsets, nulls) = (file.offsets().clone(), file.nulls().cloned());
            map(entries, offsets, file.keys(), file.values(), nulls)?
        }
        (from, to) => {
            let e = format!("cannot read {from} as {to}");
            return Err(ArrowError::SchemaError(e));
        }
    })
}

// ---------------------------------------------------------------------------
// Blocks
// ---------------------------------------------------------------------------

/// Whole blocks that follow each other.
struct Run {
    bytes: Bytes,
    rows: u64,
}

/// Finds the blocks of a split.
struct Blocks {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    size: u64,
    sync: [u8; SYNC_BYTES],
    /// Bytes of the file from `at` on.
    buffer: BytesMut,
    at: u64,
    /// The split has the blocks whose preceding marker starts before this.
    end: u64,
    /// `at` is right after a marker.
    located: bool,
}

/// Row count, length, and the bytes those two take; `None` if `bytes` ends
/// before they do.
fn block_header(bytes: &[u8]) -> Result<Option<(u64, u64, usize)>, &'static str> {
    let mut read = 0;
    let mut long = || {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let Some(&byte) = bytes.get(read) else {
                return Ok(None);
            };
            read += 1;
            value |= u64::from(byte & 0x7F) << shift;
            if byte < 0x80 {
                let value = (value >> 1) as i64 ^ -((value & 1) as i64);
                return u64::try_from(value).map(Some).map_err(|_| "negative");
            }
        }
        Err("too long")
    };
    let Some(rows) = long()? else {
        return Ok(None);
    };
    let Some(length) = long()? else {
        return Ok(None);
    };
    Ok(Some((rows, length, read)))
}

impl Blocks {
    fn damaged(&self, offset: usize, what: &str) -> ExecutionError {
        let at = self.at + offset as u64;
        invalid(&self.path, format!("the block at byte {at} {what}"))
    }

    /// Reads on until the buffer has `wanted` bytes, or to the end of the
    /// file. What is left of the split is read in chunks.
    async fn fill(&mut self, wanted: usize) -> Result<(), ExecutionError> {
        let have = self.buffer.len();
        if have >= wanted {
            return Ok(());
        }
        let from = self.at + have as u64;
        let chunk = self.end.saturating_sub(from).min(CHUNK_BYTES);
        let length = chunk.max((wanted - have) as u64);
        let range: Range<u64> = from..from.saturating_add(length).min(self.size);
        if range.is_empty() {
            return Ok(());
        }
        let bytes = self.store.get_range(&self.path, range).await;
        let bytes = bytes.map_err(|e| invalid(&self.path, e))?;
        self.buffer.extend_from_slice(&bytes);
        Ok(())
    }

    fn advance(&mut self, bytes: usize) {
        self.buffer.advance(bytes);
        self.at += bytes as u64;
    }

    /// Moves to the first block of the split; `false` if it has none.
    async fn locate(&mut self) -> Result<bool, ExecutionError> {
        while self.at < self.end {
            self.fill(SYNC_BYTES).await?;
            if self.buffer.len() < SYNC_BYTES {
                return Ok(false);
            }
            let found = self
                .buffer
                .windows(SYNC_BYTES)
                .position(|bytes| bytes == self.sync);
            if let Some(marker) = found {
                let in_split = self.at + (marker as u64) < self.end;
                self.advance(marker + SYNC_BYTES);
                return Ok(in_split);
            }
            // The rest may be the start of a marker.
            self.advance(self.buffer.len() - (SYNC_BYTES - 1));
        }
        Ok(false)
    }

    /// The next blocks of the split, as many as have been read.
    async fn next_run(&mut self) -> Result<Option<Run>, ExecutionError> {
        if !self.located {
            if !self.locate().await? {
                return Ok(None);
            }
            self.located = true;
        }
        let (mut length, mut rows) = (0, 0u64);
        loop {
            let at = self.at + length as u64;
            if at - SYNC_BYTES as u64 >= self.end || at >= self.size {
                break;
            }
            let header = block_header(&self.buffer[length..])
                .map_err(|what| self.damaged(length, &format!("has a {what} number")))?;
            let (block_rows, block_length) = match header {
                Some((block_rows, data, header)) => {
                    let block = data.saturating_add((header + SYNC_BYTES) as u64);
                    if block > self.size - at {
                        return Err(self.damaged(length, "is cut short"));
                    }
                    (block_rows, block as usize)
                }
                None => (0, MAX_BLOCK_HEADER),
            };
            if header.is_none() || self.buffer.len() - length < block_length {
                if length > 0 {
                    break;
                }
                let before = self.buffer.len();
                self.fill(block_length).await?;
                if self.buffer.len() == before {
                    return Err(self.damaged(length, "is cut short"));
                }
                continue;
            }
            let end = length + block_length;
            if self.buffer[end - SYNC_BYTES..end] != self.sync {
                return Err(self.damaged(length, "does not end with the file's sync marker"));
            }
            length = end;
            rows += block_rows;
        }
        if length == 0 {
            return Ok(None);
        }
        let bytes = self.buffer.split_to(length).freeze();
        self.at += length as u64;
        Ok(Some(Run { bytes, rows }))
    }
}

/// Decodes the columns at `roots` of blocks.
struct BlockDecoder {
    header: Bytes,
    path: ObjectPath,
    roots: Vec<usize>,
    /// Those columns, as [`with_ids`] has them.
    schema: Arc<Schema>,
    batch_size: usize,
}

type Batches = Box<dyn Iterator<Item = Result<RecordBatch, ArnebError>> + Send>;

impl BlockDecoder {
    fn decode(self: Arc<Self>, run: Run) -> Result<Batches, ArnebError> {
        if self.roots.is_empty() {
            return Ok(Box::new(self.count(run.rows)));
        }
        let reader = ReaderBuilder::new()
            .with_batch_size(self.batch_size)
            .with_projection(self.roots.clone())
            .build(Read::chain(
                Cursor::new(self.header.clone()),
                Cursor::new(run.bytes),
            ))
            .map_err(|e| invalid(&self.path, e))?;
        let mut left = Some(run.rows);
        let path = self.path.clone();
        let mut batches = reader.map(move |batch| {
            let batch = batch.and_then(|batch| {
                let columns = batch.columns().iter().zip(self.schema.fields());
                let columns = columns.map(|(column, field)| in_type(column, field.data_type()));
                RecordBatch::try_new(self.schema.clone(), columns.collect::<Result<_, _>>()?)
            });
            Ok(batch.map_err(|e| invalid(&self.path, e))?)
        });
        // Deleted rows are found by their number, so none may be missing.
        Ok(Box::new(std::iter::from_fn(move || {
            let batch = batches.next();
            match (&batch, left) {
                (Some(Ok(batch)), Some(rows)) => {
                    left = Some(rows.wrapping_sub(batch.num_rows() as u64));
                }
                (Some(Err(_)), _) => left = None,
                (None, Some(rows)) if rows != 0 => {
                    left = None;
                    let e = "a block does not have as many rows as it says";
                    return Some(Err(invalid(&path, e).into()));
                }
                _ => {}
            }
            batch
        })))
    }

    /// Batches without columns that have `rows` rows together.
    fn count(
        &self,
        mut rows: u64,
    ) -> impl Iterator<Item = Result<RecordBatch, ArnebError>> + Send + 'static {
        let (schema, batch_size) = (self.schema.clone(), self.batch_size.max(1));
        std::iter::from_fn(move || {
            let count = usize::try_from(rows).unwrap_or(usize::MAX).min(batch_size);
            rows -= count as u64;
            let options = RecordBatchOptions::new().with_row_count(Some(count));
            let batch = RecordBatch::try_new_with_options(schema.clone(), vec![], &options);
            (count > 0).then(|| Ok(batch.map_err(ExecutionError::from)?))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan_tests_formats::avro;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::Int64Type;
    use object_store::memory::InMemory;

    /// An object store with the file `f`.
    async fn store(bytes: Vec<u8>) -> Arc<dyn ObjectStore> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store.put(&"f".into(), bytes.into()).await.unwrap();
        store
    }

    /// Blocks of one to five rows, numbered from 0.
    fn file(blocks: i64) -> (Vec<u8>, i64) {
        let mut rows = 0;
        let batches = (0..blocks).map(|block| {
            let ids = rows..rows + block % 5 + 1;
            rows = ids.end;
            let names = StringArray::from_iter_values(ids.clone().map(|id| format!("row {id}")));
            let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
            RecordBatch::try_from_iter([("id", ids), ("name", Arc::new(names))]).unwrap()
        });
        let bytes = avro(&batches.collect::<Vec<_>>(), false);
        (bytes, rows)
    }

    async fn ids(
        store: &Arc<dyn ObjectStore>,
        split: usize,
        splits: usize,
    ) -> Result<Vec<i64>, ArnebError> {
        let file = AvroFile::open(store, &"f".into()).await?;
        let batches = file.read_split(&[0], 1000, split, splits);
        let batches: Vec<RecordBatch> = batches.try_collect().await?;
        let ids = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec());
        Ok(ids.collect())
    }

    /// With as many splits as the file has bytes there is a boundary at each
    /// byte, so also inside every marker.
    #[tokio::test]
    async fn every_block_is_in_one_split() {
        let (bytes, rows) = file(12);
        let size = bytes.len();
        let store = store(bytes).await;
        for splits in [1, 2, 3, 7, 50, size / 2, size - 1, size, size + 9] {
            let mut found = Vec::new();
            for split in 0..splits {
                found.extend(ids(&store, split, splits).await.unwrap());
            }
            assert_eq!(found, (0..rows).collect::<Vec<_>>(), "{splits} splits");
        }
    }

    #[tokio::test]
    async fn a_damaged_block_is_an_error() {
        let (bytes, _) = file(3);
        let size = bytes.len();
        let marker = bytes[size - SYNC_BYTES..].to_vec();
        let with = |change: &dyn Fn(&mut Vec<u8>)| {
            let mut bytes = bytes.clone();
            change(&mut bytes);
            bytes
        };
        for (bytes, says) in [
            (with(&|b| b.truncate(size - 1)), "is cut short"),
            (with(&|b| b.push(2)), "is cut short"),
            (with(&|b| b[size - 1] ^= 1), "sync marker"),
            (with(&|b| b.push(1)), "has a negative number"),
            (with(&|b| b.extend([0xFF; 20])), "has a too long number"),
            // One row in no bytes (once inflated), and an impossible length.
            (
                with(&|b| b.extend([&[2, 4, 3, 0][..], &marker].concat())),
                "as many rows as it says",
            ),
            (
                with(&|b| b.extend([2, 0xFE, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F])),
                "is cut short",
            ),
        ] {
            let error = ids(&store(bytes).await, 0, 1).await.unwrap_err();
            assert!(error.to_string().contains(says), "{error}");
        }
    }

    #[test]
    fn a_type_that_is_used_twice_has_its_field_ids() {
        let point = r#"{"type": "record", "name": "p", "fields": [
            {"name": "x", "type": "int", "field-id": 3}]}"#;
        let schema = format!(
            r#"{{"type": "record", "name": "r", "fields": [
                {{"name": "a", "type": {point}, "field-id": 1}},
                {{"name": "b", "type": ["null", "p"], "field-id": 2}}]}}"#
        );
        let schema: Value = serde_json::from_str(&schema).unwrap();
        let x = Field::new("x", DataType::Int32, true);
        let plain = DataType::Struct(vec![x.clone()].into());
        let with_id = DataType::Struct(vec![with_field_id(x, 3)].into());
        let row = |part: DataType, id: bool| {
            let fields = [("a", 1), ("b", 2)].map(|(name, number)| {
                let field = Field::new(name, part.clone(), true);
                if id {
                    with_field_id(field, number)
                } else {
                    field
                }
            });
            DataType::Struct(fields.into_iter().collect())
        };
        let found = with_ids(&schema, &row(plain, false), &mut HashMap::new());
        assert_eq!(found.unwrap(), row(with_id, true));
    }
}
