//! The Arrow PyCapsule interface
//! (<https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html>):
//! a result is handed to pyarrow, polars or any other consumer as an
//! `arrow_array_stream` capsule over its batches, without copying them, and
//! any object with `__arrow_c_stream__` (a pyarrow Table or
//! RecordBatchReader, a polars DataFrame, ...) is read the same way.

use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

use crate::errors;

const STREAM: &std::ffi::CStr = c"arrow_array_stream";

/// An `arrow_array_stream` capsule over `batches`. The batches' buffers are
/// shared with the consumer, not copied.
pub(crate) fn export<'py>(
    py: Python<'py>,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> PyResult<Bound<'py, PyCapsule>> {
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let stream = FFI_ArrowArrayStream::new(Box::new(reader));
    // The capsule owns the stream; a consumer moves it out (leaving a
    // released one behind), and dropping a stream nobody took releases it.
    PyCapsule::new_with_value(py, stream, STREAM)
}

/// The schema and batches of `obj`, read through its `__arrow_c_stream__`.
pub(crate) fn import(obj: &Bound<'_, PyAny>) -> PyResult<(SchemaRef, Vec<RecordBatch>)> {
    let capsule = obj
        .call_method0("__arrow_c_stream__")?
        .cast_into::<PyCapsule>()
        .map_err(|_| errors::programming_error("__arrow_c_stream__ did not return a capsule"))?;
    let pointer = capsule.pointer_checked(Some(STREAM)).map_err(|_| {
        errors::programming_error("__arrow_c_stream__ did not return an arrow_array_stream capsule")
    })?;
    // SAFETY: the capsule holds an FFI_ArrowArrayStream (its name says so,
    // per the PyCapsule interface). `from_raw` moves the stream out and
    // leaves a released one behind, which the capsule's destructor skips.
    let reader = unsafe {
        RecordBatchStreamReader::from_raw(pointer.cast::<FFI_ArrowArrayStream>().as_ptr())
    }
    .map_err(|e| errors::programming_error(format!("cannot read the Arrow stream: {e}")))?;
    let schema = reader.schema();
    let batches = reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| errors::data_error(format!("cannot read the Arrow stream: {e}")))?;
    Ok((schema, batches))
}

/// The type a column of type `dt` is registered as: one the engine reads.
/// Views, large and dictionary-encoded variants become the plain type,
/// unsigned integers the next wider signed one, `time` a string.
fn normalized(dt: &DataType) -> DataType {
    match dt {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            DataType::Binary
        }
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 | DataType::UInt64 => DataType::Int64,
        DataType::Float16 => DataType::Float32,
        DataType::Date64 => DataType::Date32,
        DataType::Decimal32(p, s) => DataType::Decimal64(*p, *s),
        DataType::Decimal256(p, s) if *p <= 38 => DataType::Decimal128(*p, *s),
        DataType::Time32(_) | DataType::Time64(_) => DataType::Utf8,
        DataType::Dictionary(_, value) => normalized(value),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            DataType::List(Arc::new(normalized_field(f)))
        }
        DataType::Struct(fields) => DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|f| normalized_field(f))
                .collect::<Vec<_>>(),
        )),
        DataType::Map(entries, sorted) => {
            DataType::Map(Arc::new(normalized_field(entries)), *sorted)
        }
        other => other.clone(),
    }
}

fn normalized_field(field: &Field) -> Field {
    field.clone().with_data_type(normalized(field.data_type()))
}

/// `schema` and `batches` with every column cast to the type it registers
/// as ([`normalized`]). A value that does not fit (a `UInt64` above
/// `BIGINT`) fails rather than becoming NULL.
pub(crate) fn normalize(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> PyResult<(SchemaRef, Vec<RecordBatch>)> {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| normalized_field(f))
        .collect();
    let target = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    if target == schema {
        return Ok((schema, batches));
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let cast = batches
        .into_iter()
        .map(|batch| {
            let columns = batch
                .columns()
                .iter()
                .zip(target.fields())
                .map(|(column, field)| {
                    cast_with_options(column, field.data_type(), &options).map_err(|e| {
                        errors::not_supported(format!(
                            "column {} ({}): {e}",
                            field.name(),
                            column.data_type()
                        ))
                    })
                })
                .collect::<PyResult<Vec<_>>>()?;
            RecordBatch::try_new(Arc::clone(&target), columns)
                .map_err(|e| errors::data_error(e.to_string()))
        })
        .collect::<PyResult<Vec<_>>>()?;
    Ok((target, cast))
}
