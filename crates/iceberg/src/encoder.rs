//! Encodes the rows of one Parquet file, its columns at the same time.
//!
//! Encoding and compression take most of a write's time. Each column of a
//! row group is encoded on its own, so the columns can be spread over the
//! runtime's threads, and the file is the same as if one thread had made it.

use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::{FieldRef, SchemaRef};
use futures::future::try_join_all;
use parquet::arrow::arrow_writer::{
    compute_leaves, ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, ArrowWriter,
    ArrowWriterOptions,
};
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::writer::SerializedFileWriter;

/// Fewer values than this are encoded faster than they are handed to other
/// threads.
const MIN_PARALLEL_VALUES: usize = 16 * 1024;

/// A file of columns that are not nested. An error ends it: some columns may
/// have rows that others do not.
pub(crate) struct Encoder {
    schema: SchemaRef,
    file: SerializedFileWriter<Vec<u8>>,
    row_groups: ArrowRowGroupWriterFactory,
    /// The open row group, a writer for each column; empty if there is none.
    columns: Vec<ArrowColumnWriter>,
    /// Rows in it.
    rows: usize,
    /// Rows that come next in it. They are encoded several batches at a
    /// time: after each round the threads wait for the slowest column.
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
    /// How much `pending` may hold.
    max_pending_bytes: usize,
}

impl Encoder {
    /// Keeps rows back until they have `max_pending_bytes`.
    pub(crate) fn new(
        schema: SchemaRef,
        options: ArrowWriterOptions,
        max_pending_bytes: usize,
    ) -> Result<Self> {
        let writer = ArrowWriter::try_new_with_options(Vec::new(), schema.clone(), options)?;
        let (file, row_groups) = writer.into_serialized_writer()?;
        Ok(Self {
            schema,
            file,
            row_groups,
            columns: Vec::new(),
            rows: 0,
            pending: Vec::new(),
            pending_bytes: 0,
            max_pending_bytes,
        })
    }

    /// Adds the rows of `batch`, which has the file's schema.
    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (columns, expected) = (batch.num_columns(), self.schema.fields().len());
        if columns != expected {
            return Err(ParquetError::General(format!(
                "{columns} columns for a file of {expected}"
            )));
        }
        self.pending_bytes += bytes_of(batch);
        self.pending.push(batch.clone());
        if self.pending_bytes >= self.max_pending_bytes {
            self.encode().await?;
        }
        Ok(())
    }

    /// Encodes the rows kept back.
    pub(crate) async fn encode(&mut self) -> Result<()> {
        let batches = std::mem::take(&mut self.pending);
        self.pending_bytes = 0;
        if batches.is_empty() {
            return Ok(());
        }
        if self.columns.is_empty() {
            let index = self.file.flushed_row_groups().len();
            self.columns = self.row_groups.create_column_writers(index)?;
        }
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let values = rows * self.columns.len();
        let fields = self.schema.fields().iter().cloned();
        let work: Vec<_> = std::mem::take(&mut self.columns)
            .into_iter()
            .zip(fields)
            .enumerate()
            .map(|(i, (writer, field))| {
                let values: Vec<ArrayRef> = batches.iter().map(|b| b.column(i).clone()).collect();
                (writer, field, values)
            })
            .collect();
        drop(batches);
        self.columns = each(work, values, encode_column).await?;
        self.rows += rows;
        Ok(())
    }

    /// Ends the open row group.
    pub(crate) async fn flush(&mut self) -> Result<()> {
        self.encode().await?;
        let columns = std::mem::take(&mut self.columns);
        if columns.is_empty() {
            return Ok(());
        }
        let values = std::mem::take(&mut self.rows) * columns.len();
        let chunks: Vec<ArrowColumnChunk> = each(columns, values, ArrowColumnWriter::close).await?;
        let mut row_group = self.file.next_row_group()?;
        for chunk in chunks {
            chunk.append_to_row_group(&mut row_group)?;
        }
        row_group.close()?;
        Ok(())
    }

    /// Ends the file and returns its footer.
    pub(crate) async fn finish(&mut self) -> Result<ParquetMetaData> {
        self.flush().await?;
        self.file.finish()
    }

    /// The bytes the file has got since they were last taken.
    pub(crate) fn take_bytes(&mut self) -> Vec<u8> {
        // Only taken, never written to: the writer counts its bytes itself.
        std::mem::take(self.file.inner_mut())
    }

    /// Size of the row groups that have ended.
    pub(crate) fn bytes_written(&self) -> usize {
        self.file.bytes_written()
    }

    /// Estimated size of the open row group once it is encoded, without the
    /// rows kept back.
    pub(crate) fn in_progress_size(&self) -> usize {
        let sizes = self.columns.iter().map(|c| c.get_estimated_total_bytes());
        sizes.sum()
    }

    /// Memory of the open row group, of the rows kept back and of the bytes
    /// that nobody has taken.
    pub(crate) fn memory(&self) -> usize {
        let open: usize = self.columns.iter().map(|c| c.memory_size()).sum();
        open + self.pending_bytes + self.file.inner().capacity()
    }
}

fn bytes_of(batch: &RecordBatch) -> usize {
    let bytes = |c: &ArrayRef| {
        let data = c.to_data();
        let used = data.get_slice_memory_size();
        used.unwrap_or_else(|_| c.get_array_memory_size())
    };
    batch.columns().iter().map(bytes).sum()
}

fn encode_column(
    (mut writer, field, arrays): (ArrowColumnWriter, FieldRef, Vec<ArrayRef>),
) -> Result<ArrowColumnWriter> {
    for values in arrays {
        for leaf in compute_leaves(&field, &values)? {
            writer.write(&leaf)?;
        }
    }
    Ok(writer)
}

/// `f` of each column, in order: in tasks of their own if there are enough
/// `values` in all of them.
async fn each<T: Send + 'static, R: Send + 'static>(
    columns: Vec<T>,
    values: usize,
    f: fn(T) -> Result<R>,
) -> Result<Vec<R>> {
    if columns.len() < 2 || values < MIN_PARALLEL_VALUES {
        return columns.into_iter().map(f).collect();
    }
    let tasks = columns
        .into_iter()
        .map(|column| tokio::spawn(async move { f(column) }));
    let done = try_join_all(tasks).await;
    done.map_err(|e| ParquetError::External(Box::new(e)))?
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    fn batch(rows: i64) -> RecordBatch {
        let text = |i| (i % 7 != 0).then(|| format!("row {}", i * 7919 % 10_007));
        let columns: [(&str, ArrayRef); 3] = [
            ("id", Arc::new(Int64Array::from_iter_values(0..rows))),
            (
                "mod",
                Arc::new((0..rows).map(|i| Some(i % 5)).collect::<Int64Array>()),
            ),
            (
                "text",
                Arc::new((0..rows).map(text).collect::<StringArray>()),
            ),
        ];
        RecordBatch::try_from_iter_with_nullable(columns.map(|(name, c)| (name, c, true))).unwrap()
    }

    fn options() -> ArrowWriterOptions {
        let zstd = Compression::ZSTD(ZstdLevel::default());
        let properties = WriterProperties::builder().set_compression(zstd).build();
        ArrowWriterOptions::new().with_properties(properties)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn the_file_is_the_one_a_single_thread_writes() {
        for max_pending_bytes in [0, 100_000, usize::MAX] {
            compare(max_pending_bytes).await;
        }
    }

    async fn compare(max_pending_bytes: usize) {
        // Both below and above what is encoded in parallel.
        let batches = [batch(20_000), batch(3), batch(0), batch(9_000), batch(10)];
        let schema = batches[0].schema();
        let mut expected =
            ArrowWriter::try_new_with_options(Vec::new(), schema.clone(), options()).unwrap();
        let mut encoder = Encoder::new(schema, options(), max_pending_bytes).unwrap();
        let mut bytes = Vec::new();
        for (i, batch) in batches.iter().enumerate() {
            expected.write(batch).unwrap();
            encoder.write(batch).await.unwrap();
            if max_pending_bytes == 0 {
                assert_eq!(encoder.in_progress_size(), expected.in_progress_size());
            }
            assert!(encoder.in_progress_size() <= expected.in_progress_size());
            if i != 2 {
                assert!(encoder.memory() > 0);
            }
            if i == 1 {
                expected.flush().unwrap();
                encoder.flush().await.unwrap();
                assert_eq!(encoder.bytes_written(), expected.bytes_written());
                bytes.append(&mut encoder.take_bytes());
            }
        }
        let footer = encoder.finish().await.unwrap();
        assert_eq!(footer.num_row_groups(), 2);
        bytes.append(&mut encoder.take_bytes());
        assert!(bytes == expected.into_inner().unwrap(), "the files differ");
    }

    #[tokio::test]
    async fn a_batch_that_does_not_fit_is_an_error() {
        let rows = 20_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("mod", DataType::Int64, true),
            Field::new("text", DataType::Int64, true),
        ]));
        let mut encoder = Encoder::new(schema.clone(), options(), 0).unwrap();
        assert!(encoder.write(&batch(rows)).await.is_err());
        let mut encoder = Encoder::new(schema, options(), 0).unwrap();
        let narrow = batch(rows).project(&[0]).unwrap();
        assert!(encoder.write(&narrow).await.is_err());
    }
}
