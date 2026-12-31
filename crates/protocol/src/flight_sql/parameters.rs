//! A single Arrow parameter row for a prepared read.
use super::{
    service::command,
    sessions::{BoundStatement, FlightSqlSession, Sessions},
};
use crate::parameter_literal::{binary_literal, float4_literal, float_literal};
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_engine::{ParameterTemplate, ReadQuery};
use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Float64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow_flight::{decode::FlightRecordBatchStream, sql::Command, FlightData};
use futures::{stream, StreamExt, TryStreamExt};
use prost::Message;
use std::sync::Arc;
use tonic::Status;

const MAX_PARAMETERS: usize = 1024;
const MAX_BIND_BYTES: usize = 2 * 1024 * 1024;

// Only the server's prepared schema decides whether an upload can replace a hint.
const DEFAULTED_PARAMETER_KEY: &str = "ARNEB:parameter:defaulted";

pub(super) fn schema(query: &ReadQuery, count: usize) -> Result<SchemaRef, Status> {
    if count > MAX_PARAMETERS {
        return Err(Status::resource_exhausted("too many parameters"));
    }

    let fields = (1..=count)
        .map(|index: usize| {
            let field = Field::new(
                format!("${index}"),
                query.parameter_type(index).unwrap_or(DataType::Utf8),
                true,
            );

            if query.parameter_is_defaulted(index) {
                field.with_metadata(std::collections::HashMap::from([(
                    DEFAULTED_PARAMETER_KEY.to_owned(),
                    "true".to_owned(),
                )]))
            } else {
                field
            }
        })
        .collect::<Vec<_>>();

    Ok(Schema::new(fields).into())
}

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn binding_type(field: &Field, actual: &DataType) -> DataType {
    use DataType::*;

    let hint = field.data_type();

    if actual.is_null() {
        return hint.clone();
    }

    if field.metadata().contains_key(DEFAULTED_PARAMETER_KEY) {
        // SQL has no unsigned integer type. Preserve the full UInt64 range.
        return match actual {
            UInt8 | UInt16 | UInt32 => Int64,
            UInt64 => Decimal128(20, 0),
            _ => actual.clone(),
        };
    }

    // Replan numeric expressions with the uploaded precision. An explicit
    // SQL cast still runs in the original expression after substitution.
    match actual {
        Float32 | Float64 | Decimal128(_, _) if hint.is_numeric() => actual.clone(),
        Int64 if hint.is_integer() => Int64,
        _ => hint.clone(),
    }
}

fn literal(column: &dyn Array, expected: &DataType) -> Result<String, Status> {
    use DataType::*;

    let sql_type = match expected {
        Int8 => "TINYINT",
        Int16 => "SMALLINT",
        Int32 => "INTEGER",
        Int64 => "BIGINT",
        Boolean => "BOOLEAN",
        Float32 => "REAL",
        Float64 => "DOUBLE",
        Utf8 | LargeUtf8 | Utf8View => "VARCHAR",
        Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => "VARBINARY",
        Date32 => "DATE",
        Timestamp(_, None) => "TIMESTAMP",
        Decimal128(p, s) if *s >= 0 => return typed_decimal(column, *p, *s),
        _ => return Err(Status::unimplemented("unsupported parameter type")),
    };

    // Arrow NullArray has no physical null bitmap.
    let value = if column.logical_null_count() != 0 {
        "NULL".into()
    } else {
        let text = || {
            arrow::util::display::array_value_to_string(column, 0).map_err(
                |_: arrow::error::ArrowError| Status::invalid_argument("invalid parameter"),
            )
        };

        match column.data_type() {
            Float32 if expected == &Float32 => {
                return Ok(float4_literal(
                    column.as_primitive::<Float32Type>().value(0),
                ));
            }
            Float64 if expected == &Float64 => {
                return Ok(float_literal(column.as_primitive::<Float64Type>().value(0)));
            }
            Utf8 => quoted(column.as_string::<i32>().value(0)),
            LargeUtf8 => quoted(column.as_string::<i64>().value(0)),
            Utf8View => quoted(column.as_string_view().value(0)),
            Binary => binary_literal(column.as_binary::<i32>().value(0)),
            LargeBinary => binary_literal(column.as_binary::<i64>().value(0)),
            BinaryView => binary_literal(column.as_binary_view().value(0)),
            FixedSizeBinary(_) => binary_literal(column.as_fixed_size_binary().value(0)),
            Timestamp(_, None) => quoted(&text()?.replace('T', " ")),
            Date32
            | Boolean
            | Int8
            | Int16
            | Int32
            | Int64
            | UInt8
            | UInt16
            | UInt32
            | UInt64
            | Float32
            | Float64
            | Decimal128(_, _) => quoted(&text()?),
            _ => return Err(Status::unimplemented("unsupported parameter array")),
        }
    };

    Ok(format!("CAST({value} AS {sql_type})"))
}

fn typed_decimal(column: &dyn Array, p: u8, s: i8) -> Result<String, Status> {
    let value = if column.logical_null_count() != 0 {
        "NULL".to_string()
    } else {
        let text = arrow::util::display::array_value_to_string(column, 0)
            .map_err(|_: arrow::error::ArrowError| Status::invalid_argument("invalid decimal"))?;

        match column.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => quoted(&text),
            DataType::Decimal128(_, _) | DataType::Int32 | DataType::Int64 | DataType::UInt64 => {
                format!("DECIMAL '{text}'")
            }
            _ => return Err(Status::invalid_argument("expected a decimal parameter")),
        }
    };

    Ok(format!("CAST({value} AS DECIMAL({p},{s}))"))
}

fn bind(
    template: &ParameterTemplate,
    schema: &Schema,
    batch: &RecordBatch,
    memory: &mut MemoryReservation,
) -> Result<String, Status> {
    if batch.num_rows() != 1
        || batch.num_columns() != schema.fields().len()
        || batch.num_columns() == 0
    {
        return Err(Status::invalid_argument(
            "expected one row matching the parameter schema",
        ));
    }

    let values = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(array, field): (&ArrayRef, &FieldRef)| {
            let expected = binding_type(field, array.data_type());
            literal(array.as_ref(), &expected)
        })
        .collect::<Result<Vec<_>, _>>()?;

    template.bind(&values, |size: usize| {
        if size > MAX_BIND_BYTES {
            return Err(Status::resource_exhausted("bound statement too large"));
        }

        memory
            .try_resize(size)
            .map_err(|e: arneb_common::error::ExecutionError| {
                Status::resource_exhausted(e.to_string())
            })
    })
}

pub(super) async fn upload_parameters(
    sessions: &Sessions,
    caller: &FlightSqlSession,
    mut input: impl futures::Stream<Item = Result<FlightData, Status>> + Send + Unpin + 'static,
    pool: Arc<dyn MemoryPool>,
) -> Result<(), Status> {
    let first = input
        .try_next()
        .await?
        .ok_or_else(|| Status::invalid_argument("missing binding descriptor"))?;
    let desc = first
        .flight_descriptor
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("missing binding descriptor"))?;
    let Command::CommandPreparedStatementQuery(query) = command(&desc.cmd)? else {
        return Err(Status::unimplemented(
            "only prepared query parameters are supported",
        ));
    };
    let handle = query.prepared_statement_handle;

    // A rejected upload must never leave a previous binding executable.
    let (template, parameters, _guard) =
        sessions.with_statement(
            caller,
            &handle,
            |stmt: &mut super::sessions::PreparedStatement| {
                let guard = stmt.upload.clone().try_lock_owned().map_err(
                    |_: tokio::sync::TryLockError| {
                        Status::aborted("parameter upload already in progress")
                    },
                )?;
                stmt.bound = None;
                Ok::<_, Status>((stmt.template.clone(), stmt.parameters.clone(), guard))
            },
        )??;

    let mut upload = MemoryConsumer::new("flight-sql-parameters").register(pool.clone());
    let mut memory = MemoryConsumer::new("flight-sql-binding").register(pool);
    let frames = stream::iter([Ok(first)])
        .chain(input)
        .map_err(arrow_flight::error::FlightError::from)
        .and_then(move |frame: FlightData| {
            let size = upload.size().saturating_add(frame.encoded_len());
            futures::future::ready(if size > MAX_BIND_BYTES {
                Err(arrow_flight::error::FlightError::from(
                    Status::resource_exhausted("binding too large"),
                ))
            } else {
                upload.try_resize(size).map(|_: ()| frame).map_err(
                    |e: arneb_common::error::ExecutionError| {
                        Status::resource_exhausted(e.to_string()).into()
                    },
                )
            })
        });

    let mut batches = FlightRecordBatchStream::new_from_flight_data(frames);
    let mut bound = None;

    while let Some(batch) = batches.try_next().await.map_err(Status::from)? {
        if bound.is_some() {
            return Err(Status::invalid_argument("expected one parameter batch"));
        }
        bound = Some(bind(&template, &parameters, &batch, &mut memory)?);
    }

    let sql = bound.ok_or_else(|| Status::invalid_argument("missing parameter row"))?;
    let binding = Arc::new(BoundStatement {
        sql,
        _memory: memory,
    });
    sessions.with_statement(
        caller,
        &handle,
        |stmt: &mut super::sessions::PreparedStatement| stmt.bound = Some(binding),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array};
    use tonic::Code;

    #[test]
    fn binding_type_distinguishes_defaults_from_constraints() {
        use DataType::*;

        let integer = Field::new("n", Int64, true);
        let text = Field::new("s", Utf8, true);
        let defaulted = integer
            .clone()
            .with_metadata(std::collections::HashMap::from([(
                DEFAULTED_PARAMETER_KEY.to_owned(),
                "true".to_owned(),
            )]));

        assert_eq!(binding_type(&defaulted, &Null), Int64);
        assert_eq!(binding_type(&defaulted, &Utf8), Utf8);
        assert_eq!(binding_type(&defaulted, &UInt32), Int64);
        assert_eq!(binding_type(&defaulted, &UInt64), Decimal128(20, 0));

        assert_eq!(binding_type(&integer, &Utf8), Int64);
        assert_eq!(binding_type(&integer, &Float64), Float64);
        assert_eq!(binding_type(&text, &Int64), Utf8);
    }

    #[test]
    fn typed_parameter_literals() {
        assert_eq!(
            literal(&BooleanArray::from(vec![true]), &DataType::Boolean).unwrap(),
            "CAST('true' AS BOOLEAN)"
        );
        assert_eq!(
            literal(&Date32Array::from(vec![0]), &DataType::Date32).unwrap(),
            "CAST('1970-01-01' AS DATE)"
        );
        assert_eq!(
            literal(&Float64Array::from(vec![1.5]), &DataType::Float64).unwrap(),
            "1.5e0"
        );

        let decimal = DataType::Decimal128(8, 2);
        let value = Decimal128Array::from(vec![123])
            .with_precision_and_scale(8, 2)
            .unwrap();
        assert_eq!(
            literal(&value, &decimal).unwrap(),
            "CAST(DECIMAL '1.23' AS DECIMAL(8,2))"
        );
        assert_eq!(
            literal(&BooleanArray::from(vec![true]), &decimal)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }

    #[tokio::test(start_paused = true)]
    async fn overlapping_upload_aborts_and_timeout_releases_the_handle() {
        use super::super::sessions::ConnectionSession;
        use arneb_common::memory_pool::GreedyMemoryPool;
        use arrow_flight::sql::{CommandPreparedStatementQuery, ProstMessageExt};
        use arrow_flight::{encode::FlightDataEncoderBuilder, FlightDescriptor};
        use tokio::time::{timeout, Duration};

        let sessions = Arc::new(Sessions::default());
        let mut request = tonic::Request::new(());
        request
            .extensions_mut()
            .insert(Arc::new(ConnectionSession::new(sessions.clone())));
        let caller = sessions.caller(None, &request).unwrap();

        let batch =
            RecordBatch::try_from_iter([("p", Arc::new(Int32Array::from(vec![1])) as _)]).unwrap();
        let handle = sessions
            .prepare(
                &caller,
                ParameterTemplate::parse("SELECT ?").unwrap(),
                batch.schema(),
            )
            .unwrap();

        let cmd = CommandPreparedStatementQuery {
            prepared_statement_handle: handle.as_bytes().to_vec().into(),
        };
        let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
        let pool = Arc::new(GreedyMemoryPool::new(8 << 20));

        let first = FlightDataEncoderBuilder::new()
            .with_flight_descriptor(Some(descriptor.clone()))
            .build(stream::iter([Ok(batch.clone())]))
            .try_next()
            .await
            .unwrap()
            .unwrap();

        let stalled = || stream::iter([Ok(first.clone())]).chain(stream::pending());
        let mut pending = Box::pin(upload_parameters(
            &sessions,
            &caller,
            stalled(),
            pool.clone(),
        ));

        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(
            upload_parameters(&sessions, &caller, stalled(), pool.clone())
                .await
                .unwrap_err()
                .code(),
            Code::Aborted
        );
        assert!(timeout(Duration::from_secs(1), pending).await.is_err());
        assert_eq!(pool.reserved(), 0);

        let upload = |n: usize| {
            let frames = FlightDataEncoderBuilder::new()
                .with_flight_descriptor(Some(descriptor.clone()))
                .build(stream::iter(
                    (0..n).map(|_: usize| Ok(batch.clone())).collect::<Vec<_>>(),
                ))
                .map_err(Status::from);
            upload_parameters(&sessions, &caller, frames, pool.clone())
        };
        assert_eq!(upload(2).await.unwrap_err().code(), Code::InvalidArgument);

        let oversized = FlightData {
            app_metadata: vec![0; MAX_BIND_BYTES].into(),
            ..first
        };
        let err = upload_parameters(
            &sessions,
            &caller,
            stream::iter([Ok(oversized)]),
            pool.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        upload(1).await.unwrap();

        sessions
            .close_statement(&caller, handle.as_bytes())
            .unwrap();
        assert_eq!(pool.reserved(), 0);
    }
}
