//! ORC files as batches of their own columns (via the `orc-rust` crate): the
//! part of an ORC scan that the Hive and Iceberg connectors share. Each maps
//! a file's columns to the table's in its own way.
//!
//! Timestamps: ORC `timestamp` values are wall-clock values relative to the
//! writer time zone recorded in each stripe footer; orc-rust converts them
//! back to the writer's wall clock, which is what Hive, Iceberg and Trino
//! return for a `timestamp` (without time zone) column.

use std::collections::HashMap;
use std::io::{self, Read};
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{make_array, Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, TimeUnit, TimestampMicrosecondType, TimestampNanosecondType};
use arrow::error::ArrowError;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, Stream};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use orc_rust::async_arrow_reader::ArrowStreamReader;
use orc_rust::compression::{Compression, Decompressor};
use orc_rust::projection::ProjectionMask;
use orc_rust::proto::{Footer, PostScript};
use orc_rust::reader::AsyncChunkReader;
use orc_rust::row_selection::{RowSelection, RowSelector};
use orc_rust::schema::NamedColumn;
use orc_rust::{ArrowReaderBuilder, TimestampPrecision};
use prost::Message;

use arneb_common::error::{ArnebError, ExecutionError};

/// Bytes read from the end of a file at first. orc-rust asks for the same.
const TAIL_BYTES: u64 = 16 * 1024;

/// [`AsyncChunkReader`] over an object-store file whose end was read before.
struct ObjectStoreChunkReader {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    size: u64,
    /// The last bytes of the file.
    tail: Bytes,
}

impl AsyncChunkReader for ObjectStoreChunkReader {
    fn len(&mut self) -> BoxFuture<'_, io::Result<u64>> {
        futures::future::ready(Ok(self.size)).boxed()
    }

    fn get_bytes(&mut self, offset: u64, length: u64) -> BoxFuture<'_, io::Result<Bytes>> {
        async move {
            // orc-rust asks for empty streams too; object stores reject
            // empty ranges.
            if length == 0 {
                return Ok(Bytes::new());
            }
            let tail_start = self.size - self.tail.len() as u64;
            if offset >= tail_start && offset + length <= self.size {
                let start = (offset - tail_start) as usize;
                return Ok(self.tail.slice(start..start + length as usize));
            }
            self.store
                .get_range(&self.path, offset..offset + length)
                .await
                .map_err(io::Error::other)
        }
        .boxed()
    }
}

/// The postscript in the last bytes of a file, and its length with the byte
/// that says it.
fn postscript(tail: &[u8]) -> Option<(PostScript, usize)> {
    let (&len, before) = tail.split_last()?;
    let start = before.len().checked_sub(len.into())?;
    let postscript = PostScript::decode(&before[start..]).ok()?;
    Some((postscript, usize::from(len) + 1))
}

/// The footer in the last bytes of a file, for what orc-rust does not show.
fn footer(tail: &Bytes, compression: Option<Compression>) -> Result<Footer, String> {
    let (postscript, len) = postscript(tail).ok_or("no postscript")?;
    let end = tail.len() - len;
    let start = usize::try_from(postscript.footer_length())
        .ok()
        .and_then(|length| end.checked_sub(length))
        .ok_or("the footer is cut short")?;
    let mut footer = Vec::new();
    Decompressor::new(tail.slice(start..end), compression, Vec::new())
        .read_to_end(&mut footer)
        .map_err(|e| e.to_string())?;
    Footer::decode(footer.as_slice()).map_err(|e| e.to_string())
}

/// Length of everything after the stripes: statistics, footer, postscript.
fn tail_length(tail: &[u8]) -> Option<u64> {
    let (postscript, len) = postscript(tail)?;
    let before = postscript
        .footer_length()
        .checked_add(postscript.metadata_length())?;
    before.checked_add(len as u64)
}

/// Which part of a file one scan split reads.
#[derive(Debug, PartialEq)]
enum SplitPlan {
    /// The whole file.
    All,
    /// Nothing (more splits than stripes/rows).
    Empty,
    /// The stripes whose offsets fall in `bytes`; with `rows`, only the
    /// row slice that starts `skip` rows into the first of those stripes
    /// and is `len` rows long.
    Range {
        bytes: Range<usize>,
        rows: Option<RowSlice>,
        /// Number in the file of the first row read.
        first_row: u64,
    },
}

/// A row slice within the stripes of a [`SplitPlan::Range`].
#[derive(Debug, PartialEq)]
struct RowSlice {
    skip: usize,
    len: usize,
}

/// Plan split `split_idx` of `splits` over a file's stripes, given as
/// `(offset, row_count)`. With at least as many stripes as splits, each
/// split reads a contiguous run of whole stripes. Otherwise each split
/// reads a contiguous `total_rows / splits` row slice, fetching only the
/// stripes that overlap it.
fn plan_split(stripes: &[(u64, u64)], split_idx: usize, splits: usize) -> SplitPlan {
    if splits <= 1 {
        return SplitPlan::All;
    }
    let n = stripes.len();
    let byte_range =
        |first: usize, last: usize| stripes[first].0 as usize..stripes[last].0 as usize + 1;
    if n >= splits {
        let (lo, hi) = (split_idx * n / splits, (split_idx + 1) * n / splits);
        if lo == hi {
            return SplitPlan::Empty;
        }
        return SplitPlan::Range {
            bytes: byte_range(lo, hi - 1),
            rows: None,
            first_row: stripes[..lo].iter().map(|s| s.1).sum(),
        };
    }

    let total: u64 = stripes.iter().map(|s| s.1).sum();
    let chunk = total.div_ceil(splits as u64);
    let start = (split_idx as u64 * chunk).min(total);
    let end = ((split_idx as u64 + 1) * chunk).min(total);
    if start >= end {
        return SplitPlan::Empty;
    }
    // Stripes overlapping [start, end) and the row offset of the first one.
    let (mut first, mut last, mut base) = (None, 0, 0);
    let mut cum = 0u64;
    for (i, &(_, rows)) in stripes.iter().enumerate() {
        let (s, e) = (cum, cum + rows);
        if e > start && s < end {
            if first.is_none() {
                first = Some(i);
                base = s;
            }
            last = i;
        }
        cum = e;
    }
    let Some(first) = first else {
        return SplitPlan::Empty;
    };
    SplitPlan::Range {
        bytes: byte_range(first, last),
        rows: Some(RowSlice {
            skip: (start - base) as usize,
            len: (end - start) as usize,
        }),
        first_row: start,
    }
}

/// Old Hive versions name the columns of a file `_col0`, `_col1`, ...
pub fn is_positional_name(name: &str) -> bool {
    name.strip_prefix("_col")
        .is_some_and(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
}

/// `writer` in the footer of a file that Trino wrote.
const TRINO_WRITER: u32 = 4;

/// The times in `array`, at any depth, that Trino wrote so that they are read
/// a second late, put right.
///
/// A time before 1970 is stored as seconds, rounded towards 1970, and the
/// fraction after the full second before it. ORC's own writer does not round
/// when the fraction is under a millisecond, and its readers, orc-rust too,
/// expect that; Trino always rounds.
fn without_trino_rounding(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    fn earlier(time: i64, second: i64) -> i64 {
        let fraction = time.rem_euclid(second);
        if time < 0 && fraction > 0 && fraction < second / 1000 {
            time.saturating_sub(second)
        } else {
            time
        }
    }
    Ok(match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let times = array.as_primitive::<TimestampMicrosecondType>();
            let times = times.unary::<_, TimestampMicrosecondType>(|t| earlier(t, 1_000_000));
            Arc::new(times.with_timezone_opt(zone.clone()))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
            let times = array.as_primitive::<TimestampNanosecondType>();
            let times = times.unary::<_, TimestampNanosecondType>(|t| earlier(t, 1_000_000_000));
            Arc::new(times.with_timezone_opt(zone.clone()))
        }
        data_type if data_type.is_nested() => {
            let data = array.to_data();
            let parts = data.child_data().iter().map(|part| {
                let part = without_trino_rounding(&make_array(part.clone()))?;
                Ok::<_, ArrowError>(part.to_data())
            });
            let parts = parts.collect::<Result<_, _>>()?;
            make_array(data.into_builder().child_data(parts).build()?)
        }
        _ => array.clone(),
    })
}

/// An ORC file whose footer has been read.
pub struct OrcFile {
    builder: ArrowReaderBuilder<ObjectStoreChunkReader>,
    path: ObjectPath,
    footer: Footer,
}

impl OrcFile {
    /// Read the footer of a file.
    pub async fn open(
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
    ) -> Result<Self, ExecutionError> {
        let err = |e: &dyn std::fmt::Display| invalid(path, e);
        let size = store.head(path).await.map_err(|e| err(&e))?.size;
        let read_tail = |bytes: u64| async move {
            if size == 0 {
                return Ok(Bytes::new());
            }
            store
                .get_range(path, size.saturating_sub(bytes)..size)
                .await
                .map_err(|e| err(&e))
        };
        let mut tail = read_tail(TAIL_BYTES).await?;
        let needed = tail_length(&tail).filter(|needed| *needed <= size);
        if let Some(needed) = needed.filter(|needed| *needed > tail.len() as u64) {
            tail = read_tail(needed).await?;
        }
        let reader = ObjectStoreChunkReader {
            store: store.clone(),
            path: path.clone(),
            size,
            tail: tail.clone(),
        };
        let builder = ArrowReaderBuilder::try_new_async(reader)
            .await
            .map_err(|e| err(&e))?;
        let footer = footer(&tail, builder.file_metadata().compression());
        Ok(Self {
            footer: footer.map_err(|e| err(&e))?,
            builder,
            path: path.clone(),
        })
    }

    /// The file's top-level columns.
    pub fn columns(&self) -> &[NamedColumn] {
        self.builder.file_metadata().root_data_type().children()
    }

    /// The value of the attribute `name` of each type that has it, by the
    /// type's column index.
    pub fn type_attributes(&self, name: &str) -> HashMap<usize, String> {
        let types = self.footer.types.iter().enumerate();
        let attributes = types.filter_map(|(index, t)| {
            let attribute = t.attributes.iter().find(|a| a.key() == name)?;
            Some((index, attribute.value().to_string()))
        });
        attributes.collect()
    }

    /// About how many bytes of the file a scan of the columns at `roots`
    /// holds: their share of the largest stripe, which is read whole.
    pub fn stripe_buffer_bytes(&self, roots: &[usize]) -> usize {
        let meta = self.builder.file_metadata();
        let stripes = meta.stripe_metadatas().iter();
        let largest = stripes.map(|s| s.index_length() + s.data_length()).max();
        let types_of = |root: usize| self.columns()[root].data_type().all_indices().len() as u64;
        let all: u64 = (0..self.columns().len()).map(types_of).sum();
        let read: u64 = roots.iter().map(|&root| types_of(root)).sum();
        let bytes = largest.unwrap_or(0) as u128 * u128::from(read) / u128::from(all.max(1));
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }

    /// The rows of split `split_idx` of `splits`: the columns at `roots`, in
    /// ascending order, with timestamps of `precision`.
    pub fn read_split(
        self,
        roots: &[usize],
        precision: TimestampPrecision,
        batch_size: usize,
        split_idx: usize,
        splits: usize,
    ) -> OrcBatches {
        let meta = self.builder.file_metadata();
        let stripes: Vec<(u64, u64)> = meta
            .stripe_metadatas()
            .iter()
            .map(|st| (st.offset(), st.number_of_rows()))
            .collect();
        let indices = roots
            .iter()
            .map(|&root| self.columns()[root].data_type().column_index());
        let mask = ProjectionMask::roots(meta.root_data_type(), indices);
        let mut batches = OrcBatches {
            inner: None,
            path: self.path,
            remaining: None,
            first_row: 0,
            by_trino: self.footer.writer == Some(TRINO_WRITER),
        };
        let mut builder = self
            .builder
            .with_projection(mask)
            .with_timestamp_precision(precision)
            .with_batch_size(batch_size);
        match plan_split(&stripes, split_idx, splits) {
            SplitPlan::All => {}
            SplitPlan::Empty => return batches,
            SplitPlan::Range {
                bytes,
                rows,
                first_row,
            } => {
                builder = builder.with_file_byte_range(bytes);
                batches.first_row = first_row;
                if let Some(RowSlice { skip, len }) = rows {
                    // Skip to the slice start, then cut the output at `len`
                    // rows ourselves: orc-rust keeps decoding a `select` run
                    // longer than one batch until the stripe ends instead of
                    // honouring a trailing `skip`, so the slice end cannot be
                    // expressed as a selection.
                    builder = builder.with_row_selection(RowSelection::from(vec![
                        RowSelector::skip(skip),
                        RowSelector::select(len),
                    ]));
                    batches.remaining = Some(len);
                }
            }
        }
        batches.inner = Some(Box::pin(builder.build_async()));
        batches
    }
}

fn invalid(path: &ObjectPath, e: &dyn std::fmt::Display) -> ExecutionError {
    ExecutionError::InvalidOperation(format!("ORC file '{path}': {e}"))
}

/// The batches of one split of an ORC file, with the file's columns.
pub struct OrcBatches {
    /// `None` when the split has no rows.
    inner: Option<Pin<Box<ArrowStreamReader<ObjectStoreChunkReader>>>>,
    path: ObjectPath,
    /// Rows left in this split's row slice (`None` = unbounded).
    remaining: Option<usize>,
    first_row: u64,
    by_trino: bool,
}

impl OrcBatches {
    /// Number in the file of the first row; the others follow one by one.
    pub fn first_row(&self) -> u64 {
        self.first_row
    }
}

impl Stream for OrcBatches {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.remaining == Some(0) {
            return Poll::Ready(None);
        }
        let Some(inner) = &mut self.inner else {
            return Poll::Ready(None);
        };
        match inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(mut batch))) => {
                if let Some(left) = self.remaining {
                    if batch.num_rows() > left {
                        batch = batch.slice(0, left);
                    }
                    self.remaining = Some(left - batch.num_rows());
                }
                if self.by_trino && batch.num_columns() > 0 {
                    let columns = batch.columns().iter().map(without_trino_rounding);
                    batch = columns
                        .collect::<Result<_, _>>()
                        .and_then(|columns| RecordBatch::try_new(batch.schema(), columns))
                        .map_err(ExecutionError::from)?;
                }
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(e))) => {
                let msg = format!("ORC read error for '{}': {e}", self.path);
                Poll::Ready(Some(Err(ExecutionError::InvalidOperation(msg).into())))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ListArray, TimestampMicrosecondArray};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::Field;

    #[test]
    fn single_split_reads_whole_file() {
        assert_eq!(plan_split(&[(3, 10)], 0, 1), SplitPlan::All);
    }

    #[test]
    fn many_stripes_split_by_whole_stripes() {
        let stripes = [(3, 10), (100, 10), (200, 10), (300, 10)];
        let plans: Vec<_> = (0..2).map(|i| plan_split(&stripes, i, 2)).collect();
        assert_eq!(
            plans,
            vec![
                SplitPlan::Range {
                    bytes: 3..101,
                    rows: None,
                    first_row: 0
                },
                SplitPlan::Range {
                    bytes: 200..301,
                    rows: None,
                    first_row: 20
                },
            ]
        );
    }

    #[test]
    fn few_stripes_split_by_row_slices_over_overlapping_stripes() {
        // 2 stripes x 10 rows, 4 splits of 5 rows.
        let stripes = [(3, 10), (100, 10)];
        let SplitPlan::Range {
            bytes,
            rows,
            first_row,
        } = plan_split(&stripes, 1, 4)
        else {
            panic!()
        };
        assert_eq!(bytes, 3..4);
        assert_eq!((rows, first_row), (Some(RowSlice { skip: 5, len: 5 }), 5));
        // A slice spanning both stripes reads both, relative to stripe 0.
        let SplitPlan::Range {
            bytes,
            rows,
            first_row,
        } = plan_split(&stripes, 1, 3)
        else {
            panic!()
        };
        assert_eq!(bytes, 3..101);
        assert_eq!((rows, first_row), (Some(RowSlice { skip: 7, len: 7 }), 7));
    }

    #[test]
    fn extra_splits_are_empty() {
        assert_eq!(plan_split(&[(3, 2)], 5, 8), SplitPlan::Empty);
        assert_eq!(plan_split(&[], 0, 2), SplitPlan::Empty);
    }

    #[test]
    fn positional_names() {
        assert!(is_positional_name("_col0"));
        assert!(is_positional_name("_col12"));
        assert!(!is_positional_name("_col"));
        assert!(!is_positional_name("col0"));
    }

    #[test]
    fn times_that_trino_rounded() {
        let times = TimestampMicrosecondArray::from(vec![
            Some(-5_000_000),
            // 999 microseconds after -5 seconds, and 1 millisecond.
            Some(-4_999_001),
            Some(-4_999_000),
            Some(-1),
            None,
            Some(1),
        ]);
        let times: ArrayRef = Arc::new(times.with_timezone("UTC"));
        let expected = TimestampMicrosecondArray::from(vec![
            Some(-5_000_000),
            Some(-5_999_001),
            Some(-4_999_000),
            Some(-1),
            None,
            Some(1),
        ]);
        let expected: ArrayRef = Arc::new(expected.with_timezone("UTC"));
        assert_eq!(&without_trino_rounding(&times).unwrap(), &expected);

        let field = Arc::new(Field::new("item", times.data_type().clone(), true));
        let list = |values| -> ArrayRef {
            let offsets = OffsetBuffer::from_lengths([2, 0, 4]);
            Arc::new(ListArray::new(field.clone(), offsets, values, None))
        };
        let read = without_trino_rounding(&list(times)).unwrap();
        assert_eq!(&read, &list(expected));
    }
}
