//! Decoded values on their way into Arrow arrays. A message is decoded to
//! values first, so one that turns out to be damaged halfway leaves nothing
//! behind in the arrays.

use std::borrow::Cow;
use std::sync::Arc;

use arneb_common::types::{DataType, TimeUnit};
use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int32Builder, Int64Builder, ListArray, MapArray, NullBufferBuilder,
    StringBuilder, StructArray, TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
    TimestampNanosecondBuilder,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType as ArrowDataType, FieldRef};

/// One decoded value. Which variant a column takes follows from its type.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value<'a> {
    Null,
    Bool(bool),
    /// INTEGER, BIGINT, DATE and TIMESTAMP, in the column's unit.
    Int(i64),
    Float(f32),
    Double(f64),
    /// In the column's scale.
    Decimal(i128),
    Text(Cow<'a, str>),
    Bytes(Cow<'a, [u8]>),
    List(Vec<Value<'a>>),
    Map(Vec<(Value<'a>, Value<'a>)>),
    /// The fields of a struct in order.
    Struct(Vec<Value<'a>>),
}

/// Why a message could not be read.
#[derive(Debug, PartialEq)]
pub(crate) enum Failure {
    /// The bytes are not a message of the schema.
    Corrupt,
    /// They are, but the table's column has no place for a value.
    Mismatch(String),
}

/// Collects the values of one column, or of a part of one.
pub(crate) enum Builder {
    Bool(BooleanBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal(Decimal128Builder),
    Date(Date32Builder),
    Millis(TimestampMillisecondBuilder),
    Micros(TimestampMicrosecondBuilder),
    Nanos(TimestampNanosecondBuilder),
    Text(StringBuilder),
    Binary(BinaryBuilder),
    List {
        field: FieldRef,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
        item: Box<Builder>,
    },
    Map {
        entries: FieldRef,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
        key: Box<Builder>,
        value: Box<Builder>,
    },
    Struct {
        fields: arrow::datatypes::Fields,
        nulls: NullBufferBuilder,
        children: Vec<Builder>,
    },
}

impl Builder {
    pub(crate) fn new(data_type: &DataType) -> Result<Self, String> {
        Self::of_arrow(&data_type.clone().into())
            .ok_or_else(|| format!("no decoder makes {data_type}"))
    }

    fn of_arrow(data_type: &ArrowDataType) -> Option<Self> {
        use ArrowDataType as T;
        Some(match data_type {
            T::Boolean => Self::Bool(Default::default()),
            T::Int32 => Self::Int32(Default::default()),
            T::Int64 => Self::Int64(Default::default()),
            T::Float32 => Self::Float32(Default::default()),
            T::Float64 => Self::Float64(Default::default()),
            T::Decimal128(..) => {
                Self::Decimal(Decimal128Builder::new().with_data_type(data_type.clone()))
            }
            T::Date32 => Self::Date(Default::default()),
            T::Timestamp(unit, _) => match TimeUnit::from(*unit) {
                TimeUnit::Millisecond => Self::Millis(
                    TimestampMillisecondBuilder::new().with_data_type(data_type.clone()),
                ),
                TimeUnit::Microsecond => Self::Micros(
                    TimestampMicrosecondBuilder::new().with_data_type(data_type.clone()),
                ),
                TimeUnit::Nanosecond => {
                    Self::Nanos(TimestampNanosecondBuilder::new().with_data_type(data_type.clone()))
                }
                TimeUnit::Second => return None,
            },
            T::Utf8 => Self::Text(Default::default()),
            T::Binary => Self::Binary(Default::default()),
            T::List(field) => Self::List {
                field: field.clone(),
                offsets: vec![0],
                nulls: NullBufferBuilder::new(0),
                item: Box::new(Self::of_arrow(field.data_type())?),
            },
            T::Map(entries, _) => {
                let T::Struct(parts) = entries.data_type() else {
                    return None;
                };
                Self::Map {
                    entries: entries.clone(),
                    offsets: vec![0],
                    nulls: NullBufferBuilder::new(0),
                    key: Box::new(Self::of_arrow(parts.first()?.data_type())?),
                    value: Box::new(Self::of_arrow(parts.get(1)?.data_type())?),
                }
            }
            T::Struct(fields) => Self::Struct {
                fields: fields.clone(),
                nulls: NullBufferBuilder::new(0),
                children: fields
                    .iter()
                    .map(|f| Self::of_arrow(f.data_type()))
                    .collect::<Option<_>>()?,
            },
            _ => return None,
        })
    }

    /// Adds a value. One of another type than the column's, which no decoder
    /// makes, is NULL.
    pub(crate) fn append(&mut self, value: &Value<'_>) {
        macro_rules! primitive {
            ($builder:expr, $variant:ident) => {
                $builder.append_option(match value {
                    Value::$variant(v) => Some(*v),
                    _ => None,
                })
            };
        }
        match self {
            Self::Bool(b) => primitive!(b, Bool),
            Self::Int32(b) => b.append_option(int32(value)),
            Self::Date(b) => b.append_option(int32(value)),
            Self::Int64(b) => primitive!(b, Int),
            Self::Millis(b) => primitive!(b, Int),
            Self::Micros(b) => primitive!(b, Int),
            Self::Nanos(b) => primitive!(b, Int),
            Self::Float32(b) => primitive!(b, Float),
            Self::Float64(b) => primitive!(b, Double),
            Self::Decimal(b) => primitive!(b, Decimal),
            Self::Text(b) => b.append_option(match value {
                Value::Text(v) => Some(v.as_ref()),
                _ => None,
            }),
            Self::Binary(b) => b.append_option(match value {
                Value::Bytes(v) => Some(v.as_ref()),
                _ => None,
            }),
            Self::List {
                offsets,
                nulls,
                item,
                ..
            } => {
                let items = match value {
                    Value::List(items) => Some(items),
                    _ => None,
                };
                for v in items.into_iter().flatten() {
                    item.append(v);
                }
                nulls.append(items.is_some());
                push_offset(offsets, items.map_or(0, Vec::len));
            }
            Self::Map {
                offsets,
                nulls,
                key,
                value: values,
                ..
            } => {
                let entries = match value {
                    Value::Map(entries) => Some(entries),
                    _ => None,
                };
                for (k, v) in entries.into_iter().flatten() {
                    key.append(k);
                    values.append(v);
                }
                nulls.append(entries.is_some());
                push_offset(offsets, entries.map_or(0, Vec::len));
            }
            Self::Struct {
                nulls, children, ..
            } => {
                let fields = match value {
                    Value::Struct(fields) => Some(fields),
                    _ => None,
                };
                for (i, child) in children.iter_mut().enumerate() {
                    child.append(fields.and_then(|f| f.get(i)).unwrap_or(&Value::Null));
                }
                nulls.append(fields.is_some());
            }
        }
    }

    /// The array of the values added since the last call.
    pub(crate) fn finish(&mut self) -> Result<ArrayRef, String> {
        let bad = |e: arrow::error::ArrowError| e.to_string();
        Ok(match self {
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float32(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Decimal(b) => Arc::new(b.finish()),
            Self::Date(b) => Arc::new(b.finish()),
            Self::Millis(b) => Arc::new(b.finish()),
            Self::Micros(b) => Arc::new(b.finish()),
            Self::Nanos(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
            Self::List {
                field,
                offsets,
                nulls,
                item,
            } => Arc::new(
                ListArray::try_new(
                    field.clone(),
                    take_offsets(offsets),
                    item.finish()?,
                    nulls.finish(),
                )
                .map_err(bad)?,
            ),
            Self::Map {
                entries,
                offsets,
                nulls,
                key,
                value,
            } => {
                let ArrowDataType::Struct(parts) = entries.data_type() else {
                    return Err("a map without entries".into());
                };
                let pairs =
                    StructArray::try_new(parts.clone(), vec![key.finish()?, value.finish()?], None)
                        .map_err(bad)?;
                Arc::new(
                    MapArray::try_new(
                        entries.clone(),
                        take_offsets(offsets),
                        pairs,
                        nulls.finish(),
                        false,
                    )
                    .map_err(bad)?,
                )
            }
            Self::Struct {
                fields,
                nulls,
                children,
            } => {
                let arrays = children
                    .iter_mut()
                    .map(Self::finish)
                    .collect::<Result<_, _>>()?;
                Arc::new(StructArray::try_new(fields.clone(), arrays, nulls.finish()).map_err(bad)?)
            }
        })
    }
}

fn int32(value: &Value<'_>) -> Option<i32> {
    match value {
        Value::Int(v) => (*v).try_into().ok(),
        _ => None,
    }
}

/// A batch holds a few megabytes plus at most one message, which is itself
/// smaller than the largest offset.
fn push_offset(offsets: &mut Vec<i32>, count: usize) {
    let last = offsets.last().copied().unwrap_or(0);
    offsets.push(last + count as i32);
}

fn take_offsets(offsets: &mut Vec<i32>) -> OffsetBuffer<i32> {
    OffsetBuffer::new(ScalarBuffer::from(std::mem::replace(offsets, vec![0])))
}
