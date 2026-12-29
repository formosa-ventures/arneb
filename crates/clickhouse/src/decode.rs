//! Decodes a `FORMAT ArrowStream` answer as it arrives.

use std::sync::Arc;

use arrow::array::{
    make_array, Array, ArrayRef, BinaryArray, RecordBatch, RecordBatchOptions, StringArray,
};
use arrow::buffer::Buffer;
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::ipc::reader::StreamDecoder;

use crate::client::{http_error, server_exception, Answer};

/// How much of the end of the answer is kept to find the server's exception
/// in, should the answer turn out to be unfinished.
const TAIL_BYTES: usize = 64 * 1024;

/// Reads the record batches of one query.
///
/// ClickHouse sends `200 OK` before it has the whole result. If the query
/// fails later, it breaks off the stream and appends the exception, so a
/// result counts only once the stream's end marker has arrived.
pub(crate) struct BatchReader {
    answer: Answer,
    decoder: StreamDecoder,
    buffer: Buffer,
    tail: Vec<u8>,
    schema: SchemaRef,
}

impl BatchReader {
    /// `schema` is what the caller expects, column by column.
    pub(crate) fn new(answer: Answer, schema: SchemaRef) -> Self {
        Self {
            answer,
            decoder: StreamDecoder::new(),
            buffer: Buffer::from(&[] as &[u8]),
            tail: Vec::new(),
            schema,
        }
    }

    /// The next batch, or `None` at the end of a complete result.
    pub(crate) async fn next(&mut self) -> Result<Option<RecordBatch>, String> {
        loop {
            match self.decoder.decode(&mut self.buffer) {
                Ok(Some(batch)) if batch.num_rows() == 0 => continue,
                Ok(Some(batch)) => return convert(&batch, &self.schema).map(Some),
                Ok(None) => {}
                Err(e) => return Err(self.failure(e.to_string()).await),
            }
            match self.answer.response.chunk().await {
                Ok(Some(chunk)) => {
                    self.keep_tail(&chunk);
                    self.buffer = Buffer::from(chunk);
                }
                Ok(None) if ended(&mut self.decoder) => return Ok(None),
                Ok(None) => {
                    let e = "the result ended before it was complete".to_string();
                    return Err(self.failure(e).await);
                }
                Err(e) => return Err(self.failure(http_error(e)).await),
            }
        }
    }

    /// The server's exception if it sent one, else `otherwise`.
    async fn failure(&mut self, otherwise: String) -> String {
        // The rest of the exception may still be on its way. Not more than
        // that is read: what follows may also be the rest of a long result.
        let mut read = 0;
        while read < TAIL_BYTES {
            let Ok(Some(chunk)) = self.answer.response.chunk().await else {
                break;
            };
            read += chunk.len();
            self.keep_tail(&chunk);
        }
        server_exception(&self.tail).unwrap_or(otherwise)
    }

    fn keep_tail(&mut self, chunk: &[u8]) {
        let chunk = &chunk[chunk.len().saturating_sub(TAIL_BYTES)..];
        let excess = (self.tail.len() + chunk.len()).saturating_sub(TAIL_BYTES);
        self.tail.drain(..excess);
        self.tail.extend_from_slice(chunk);
    }
}

/// Whether the decoder has read the end-of-stream marker.
/// `StreamDecoder::finish` also accepts a stream that stops between two
/// batches; only a finished decoder refuses more input.
fn ended(decoder: &mut StreamDecoder) -> bool {
    decoder.finish().is_ok() && decoder.decode(&mut Buffer::from(&[0u8; 4])).is_err()
}

/// `batch` with the types of `schema`.
fn convert(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, String> {
    let rows = batch.num_rows();
    // A scan that needs no column selects a constant and counts the rows.
    let wanted = schema.fields().len();
    if wanted != 0 && wanted != batch.num_columns() {
        return Err(format!(
            "expected {wanted} columns, the server sent {}",
            batch.num_columns()
        ));
    }
    let columns = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            convert_column(column, field.data_type())
                .map_err(|e| format!("column '{}': {e}", field.name()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|e| e.to_string())
}

fn convert_column(column: &ArrayRef, to: &DataType) -> Result<ArrayRef, String> {
    let cast = |column: &dyn Array, to: &DataType| {
        // An out-of-range value is an error, not NULL.
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        cast_with_options(column, to, &strict).map_err(|e| e.to_string())
    };
    match (column.data_type(), to) {
        (from, to) if from == to => Ok(column.clone()),
        (DataType::Binary | DataType::FixedSizeBinary(_), DataType::Utf8) => {
            let bytes = cast(column, &DataType::Binary)?;
            let bytes: &BinaryArray = bytes
                .as_any()
                .downcast_ref()
                .expect("cast returns the asked type");
            StringArray::try_from_binary(bytes.clone())
                .map(|text| Arc::new(text) as ArrayRef)
                .map_err(|_| {
                    "holds bytes that are not UTF-8 text; read hex(...) of it through a \
                     ClickHouse view"
                        .to_string()
                })
        }
        // Both count from 1970-01-01 in UTC. Only the unit is converted: a
        // cast between time zones would shift the values.
        (DataType::Timestamp(from, _), DataType::Timestamp(unit, _)) => {
            let plain = relabel(column, DataType::Timestamp(*from, None))?;
            let converted = cast(&plain, &DataType::Timestamp(*unit, None))?;
            relabel(&converted, to.clone())
        }
        (from, to) if from.is_integer() && (to.is_integer() || to.is_decimal()) => cast(column, to),
        // Sums arrive in a type they cannot overflow.
        (
            DataType::Decimal128(_, from_scale) | DataType::Decimal256(_, from_scale),
            DataType::Decimal128(_, scale),
        ) if from_scale == scale => cast(column, to),
        (DataType::Decimal128(_, 0), DataType::Int64) => cast(column, to),
        (from, to) => Err(format!("the server sent {from}, expected {to}")),
    }
}

/// The same values under another type of the same layout.
fn relabel(column: &ArrayRef, to: DataType) -> Result<ArrayRef, String> {
    column
        .to_data()
        .into_builder()
        .data_type(to)
        .build()
        .map(make_array)
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        AsArray, Decimal128Array, Decimal256Array, FixedSizeBinaryArray, Int32Array,
        TimestampMillisecondArray, UInt64Array, UInt8Array,
    };
    use arrow::datatypes::{
        i256, Decimal128Type, Field, Int16Type, Int64Type, Schema, TimeUnit,
        TimestampMicrosecondType,
    };
    use arrow::ipc::writer::StreamWriter;

    use super::*;

    #[test]
    fn only_the_end_marker_ends_a_stream() {
        let batch = RecordBatch::try_from_iter([(
            "a",
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        let bytes = writer.into_inner().unwrap();
        for cut in 0..=bytes.len() {
            let mut decoder = StreamDecoder::new();
            let mut buffer = Buffer::from(bytes[..cut].to_vec());
            while decoder.decode(&mut buffer).unwrap().is_some() {}
            assert_eq!(
                ended(&mut decoder),
                cut == bytes.len(),
                "{cut} of {}",
                bytes.len()
            );
        }
    }

    fn to(column: impl Array + 'static, to: DataType) -> Result<ArrayRef, String> {
        convert_column(&(Arc::new(column) as ArrayRef), &to)
    }

    #[test]
    fn unsigned_integers_widen() {
        let c = to(UInt8Array::from(vec![255]), DataType::Int16).unwrap();
        assert_eq!(c.as_primitive::<Int16Type>().value(0), 255);
        let c = to(
            UInt64Array::from(vec![Some(u64::MAX), None]),
            DataType::Decimal128(20, 0),
        )
        .unwrap();
        assert_eq!(
            c.as_primitive::<Decimal128Type>().value(0),
            i128::from(u64::MAX)
        );
        assert!(c.is_null(1));
    }

    #[test]
    fn a_sum_that_does_not_fit_is_an_error() {
        let sum = |v: i128| {
            to(
                Decimal128Array::from(vec![v])
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
                DataType::Int64,
            )
        };
        let c = sum(i64::MIN.into()).unwrap();
        assert_eq!(c.as_primitive::<Int64Type>().value(0), i64::MIN);
        assert!(sum(i128::from(i64::MAX) + 1).is_err());
        let wide = |v: i256| {
            to(
                Decimal256Array::from(vec![v])
                    .with_precision_and_scale(76, 2)
                    .unwrap(),
                DataType::Decimal128(38, 2),
            )
        };
        let max = i256::from_i128(10i128.pow(38) - 1);
        assert_eq!(
            wide(max).unwrap().as_primitive::<Decimal128Type>().value(0),
            10i128.pow(38) - 1
        );
        assert!(wide(max + i256::ONE).is_err());
    }

    #[test]
    fn text_must_be_utf8() {
        let c = to(
            BinaryArray::from_opt_vec(vec![Some("é".as_bytes()), None]),
            DataType::Utf8,
        )
        .unwrap();
        assert_eq!(c.as_string::<i32>().value(0), "é");
        assert!(c.is_null(1));
        let e = to(
            BinaryArray::from_vec(vec![b"ok", &[0xff, 0xfe]]),
            DataType::Utf8,
        )
        .unwrap_err();
        assert!(e.contains("not UTF-8"), "{e}");
        let fixed = FixedSizeBinaryArray::try_from_iter([b"ab\0"].iter()).unwrap();
        let c = to(fixed, DataType::Utf8).unwrap();
        assert_eq!(c.as_string::<i32>().value(0), "ab\0");
    }

    #[test]
    fn timestamps_keep_their_instant() {
        let utc = Some(Arc::<str>::from("UTC"));
        for zone in [None, utc] {
            let source =
                TimestampMillisecondArray::from(vec![1_500]).with_timezone("America/New_York");
            let c = to(
                source,
                DataType::Timestamp(TimeUnit::Microsecond, zone.clone()),
            )
            .unwrap();
            assert_eq!(
                c.as_primitive::<TimestampMicrosecondType>().value(0),
                1_500_000
            );
        }
    }

    #[test]
    fn an_unexpected_answer_is_refused() {
        assert!(to(Int32Array::from(vec![1]), DataType::Utf8).is_err());
        let one =
            RecordBatch::try_from_iter([("1", Arc::new(UInt8Array::from(vec![1, 1])) as ArrayRef)])
                .unwrap();
        let empty = Arc::new(Schema::empty());
        assert_eq!(convert(&one, &empty).unwrap().num_rows(), 2);
        let two = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int16, true),
            Field::new("b", DataType::Int16, true),
        ]));
        assert!(convert(&one, &two).is_err());
    }
}
