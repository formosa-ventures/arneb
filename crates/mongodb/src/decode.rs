//! Documents to Arrow arrays.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, Int8Builder, ListArray,
    NullBufferBuilder, OffsetBufferBuilder, StringBuilder, StructArray,
    TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, Field as ArrowField};
use bson::raw::{RawBsonRef, RawDocument};
use bson::Bson;

use crate::decimal::Decimal;
use crate::schema::{double_from_int, type_name, Field, Kind};

const MILLIS_PER_DAY: i64 = 86_400_000;

/// Turns documents into the columns `fields`. A field the document does not
/// have is NULL, like one that is null.
pub(crate) struct Rows {
    columns: Vec<Column>,
    /// The position of each column by its name.
    positions: HashMap<String, usize>,
    /// Columns that have a value of the current document.
    filled: Vec<bool>,
}

impl Rows {
    /// `path` is that of the object holding the fields, for messages.
    fn within(path: &str, fields: &[Field]) -> Self {
        let columns = fields
            .iter()
            .map(|field| {
                let path = match path {
                    "" => field.name.clone(),
                    path => format!("{path}.{}", field.name),
                };
                Column::new(path, &field.kind)
            })
            .collect();
        Self {
            columns,
            positions: fields
                .iter()
                .enumerate()
                .map(|(i, f)| (f.name.clone(), i))
                .collect(),
            filled: vec![false; fields.len()],
        }
    }

    pub(crate) fn new(fields: &[Field]) -> Self {
        Self::within("", fields)
    }

    pub(crate) fn push(&mut self, document: &RawDocument) -> Result<(), String> {
        self.filled.fill(false);
        for element in document {
            let (name, value) = element.map_err(|e| format!("invalid document: {e}"))?;
            let Some(&i) = self.positions.get(name.as_str()) else {
                continue;
            };
            if !std::mem::replace(&mut self.filled[i], true) {
                self.columns[i].push(value)?;
            }
        }
        for (column, filled) in self.columns.iter_mut().zip(&self.filled) {
            if !filled {
                column.push(RawBsonRef::Null)?;
            }
        }
        Ok(())
    }

    fn push_nulls(&mut self) -> Result<(), String> {
        self.columns
            .iter_mut()
            .try_for_each(|c| c.push(RawBsonRef::Null))
    }

    /// The columns of the documents since the last call.
    pub(crate) fn finish(&mut self) -> Vec<ArrayRef> {
        self.columns.iter_mut().map(Column::finish).collect()
    }
}

struct Column {
    /// The field's name with those of the objects around it.
    path: String,
    kind: Kind,
    values: Values,
}

enum Values {
    Boolean(BooleanBuilder),
    TinyInt(Int8Builder),
    SmallInt(Int16Builder),
    Integer(Int32Builder),
    BigInt(Int64Builder),
    Real(Float32Builder),
    Double(Float64Builder),
    Decimal(Decimal128Builder),
    /// VARCHAR, ObjectId and JSON.
    Text(StringBuilder),
    Varbinary(BinaryBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
    Array {
        offsets: OffsetBufferBuilder<i32>,
        valid: NullBufferBuilder,
        element: Box<Column>,
    },
    Row {
        valid: NullBufferBuilder,
        fields: Rows,
    },
}

impl Column {
    fn new(path: String, kind: &Kind) -> Self {
        let values = match kind {
            Kind::Boolean => Values::Boolean(BooleanBuilder::new()),
            Kind::TinyInt => Values::TinyInt(Int8Builder::new()),
            Kind::SmallInt => Values::SmallInt(Int16Builder::new()),
            Kind::Integer => Values::Integer(Int32Builder::new()),
            Kind::BigInt => Values::BigInt(Int64Builder::new()),
            Kind::Real => Values::Real(Float32Builder::new()),
            Kind::Double => Values::Double(Float64Builder::new()),
            Kind::Decimal { .. } => {
                Values::Decimal(Decimal128Builder::new().with_data_type(kind.data_type().into()))
            }
            Kind::Varchar | Kind::ObjectId | Kind::Json => Values::Text(StringBuilder::new()),
            Kind::Varbinary => Values::Varbinary(BinaryBuilder::new()),
            Kind::Date => Values::Date(Date32Builder::new()),
            Kind::Timestamp => Values::Timestamp(TimestampMicrosecondBuilder::new()),
            Kind::Array(element) => Values::Array {
                offsets: OffsetBufferBuilder::new(0),
                valid: NullBufferBuilder::new(0),
                element: Box::new(Column::new(path.clone(), element)),
            },
            Kind::Row(fields) => Values::Row {
                valid: NullBufferBuilder::new(0),
                fields: Rows::within(&path, fields),
            },
        };
        Self {
            path,
            kind: kind.clone(),
            values,
        }
    }

    fn push(&mut self, value: RawBsonRef<'_>) -> Result<(), String> {
        let value = match value {
            RawBsonRef::Null | RawBsonRef::Undefined => None,
            value => Some(value),
        };
        let misfit = |value: RawBsonRef<'_>| misfit(&self.path, &self.kind, value);
        /// Appends what `$convert` makes of the value; `None` is a misfit.
        macro_rules! append {
            ($builder:expr, $convert:expr) => {{
                let value = match value {
                    None => None,
                    Some(value) => match $convert(value) {
                        None => return Err(misfit(value)),
                        some => some,
                    },
                };
                $builder.append_option(value);
            }};
        }
        match &mut self.values {
            Values::Boolean(b) => append!(b, RawBsonRef::as_bool),
            Values::TinyInt(b) => append!(b, |v| i8::try_from(integer(v)?).ok()),
            Values::SmallInt(b) => append!(b, |v| i16::try_from(integer(v)?).ok()),
            Values::Integer(b) => append!(b, |v| i32::try_from(integer(v)?).ok()),
            Values::BigInt(b) => append!(b, integer),
            Values::Real(b) => append!(b, |v| {
                let double = double(v)?;
                let real = double as f32;
                (f64::from(real) == double || double.is_nan()).then_some(real)
            }),
            Values::Double(b) => append!(b, double),
            Values::Decimal(b) => {
                let Kind::Decimal { precision, scale } = self.kind else {
                    unreachable!("only DECIMAL has a decimal builder");
                };
                append!(b, |v| decimal(v, precision, scale))
            }
            Values::Text(b) => match (&self.kind, value) {
                (_, None) => b.append_null(),
                (Kind::Json, Some(value)) => b.append_value(json(value)?),
                (Kind::Varchar, Some(RawBsonRef::String(s))) => b.append_value(s),
                (Kind::ObjectId, Some(RawBsonRef::ObjectId(id))) => b.append_value(id.to_hex()),
                (_, Some(value)) => return Err(misfit(value)),
            },
            Values::Varbinary(b) => match value {
                None => b.append_null(),
                Some(RawBsonRef::Binary(v)) => b.append_value(v.bytes),
                Some(value) => return Err(misfit(value)),
            },
            Values::Date(b) => append!(b, |v: RawBsonRef<'_>| {
                let millis = v.as_datetime()?.timestamp_millis();
                // A time of day would be lost.
                (millis % MILLIS_PER_DAY == 0)
                    .then(|| i32::try_from(millis / MILLIS_PER_DAY).ok())
                    .flatten()
            }),
            Values::Timestamp(b) => append!(b, |v: RawBsonRef<'_>| {
                v.as_datetime()?.timestamp_millis().checked_mul(1000)
            }),
            Values::Array {
                offsets,
                valid,
                element,
            } => match value {
                None => {
                    offsets.push_length(0);
                    valid.append_null();
                }
                Some(RawBsonRef::Array(array)) => {
                    let mut length = 0;
                    for value in array {
                        element.push(value.map_err(|e| format!("invalid document: {e}"))?)?;
                        length += 1;
                    }
                    offsets.push_length(length);
                    valid.append_non_null();
                }
                Some(value) => return Err(misfit(value)),
            },
            Values::Row { valid, fields } => match value {
                None => {
                    fields.push_nulls()?;
                    valid.append_null();
                }
                Some(RawBsonRef::Document(document)) => {
                    fields.push(document)?;
                    valid.append_non_null();
                }
                Some(value) => return Err(misfit(value)),
            },
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        match &mut self.values {
            Values::Boolean(b) => Arc::new(b.finish()),
            Values::TinyInt(b) => Arc::new(b.finish()),
            Values::SmallInt(b) => Arc::new(b.finish()),
            Values::Integer(b) => Arc::new(b.finish()),
            Values::BigInt(b) => Arc::new(b.finish()),
            Values::Real(b) => Arc::new(b.finish()),
            Values::Double(b) => Arc::new(b.finish()),
            Values::Decimal(b) => Arc::new(b.finish()),
            Values::Text(b) => Arc::new(b.finish()),
            Values::Varbinary(b) => Arc::new(b.finish()),
            Values::Date(b) => Arc::new(b.finish()),
            Values::Timestamp(b) => Arc::new(b.finish()),
            Values::Array {
                offsets,
                valid,
                element,
            } => {
                let offsets = std::mem::replace(offsets, OffsetBufferBuilder::new(0));
                let values = element.finish();
                let field = ArrowField::new("item", element.kind.data_type().into(), true);
                Arc::new(ListArray::new(
                    Arc::new(field),
                    offsets.finish(),
                    values,
                    valid.finish(),
                ))
            }
            Values::Row { valid, fields } => {
                let DataType::Struct(types) = self.kind.data_type().into() else {
                    unreachable!("only ROW has fields");
                };
                Arc::new(StructArray::new(types, fields.finish(), valid.finish()))
            }
        }
    }
}

fn misfit(path: &str, kind: &Kind, value: RawBsonRef<'_>) -> String {
    let found = type_name(value.element_type());
    let same = matches!(
        (kind, value),
        (
            Kind::TinyInt | Kind::SmallInt | Kind::Integer | Kind::BigInt | Kind::Real,
            RawBsonRef::Int32(_) | RawBsonRef::Int64(_) | RawBsonRef::Double(_)
        ) | (Kind::Double, RawBsonRef::Int64(_))
            | (Kind::Decimal { .. }, RawBsonRef::Decimal128(_))
            | (Kind::Date | Kind::Timestamp, RawBsonRef::DateTime(_))
    );
    let problem = if same {
        format!("a value of type {found} that is not exact in it")
    } else {
        format!("a value of type {found}")
    };
    format!(
        "field '{path}' is read as {}, but a document has {problem}. Raise \
         schema_sample_size so that such documents are seen, or declare the field in the \
         collection _schema (type json holds any value)",
        kind.sql_name()
    )
}

/// A whole number, also one stored as a double: the shell writes `5` so.
fn integer(value: RawBsonRef<'_>) -> Option<i64> {
    match value {
        RawBsonRef::Int32(v) => Some(v.into()),
        RawBsonRef::Int64(v) => Some(v),
        RawBsonRef::Double(v) => {
            let whole = v as i64;
            (double_from_int(whole)? == v).then_some(whole)
        }
        _ => None,
    }
}

fn double(value: RawBsonRef<'_>) -> Option<f64> {
    match value {
        RawBsonRef::Int32(v) => Some(v.into()),
        RawBsonRef::Int64(v) => double_from_int(v),
        RawBsonRef::Double(v) => Some(v),
        _ => None,
    }
}

fn decimal(value: RawBsonRef<'_>, precision: u8, scale: u8) -> Option<i128> {
    let whole = match value {
        RawBsonRef::Decimal128(v) => return Decimal::from_bson(v)?.unscaled(precision, scale),
        RawBsonRef::Int32(v) => i128::from(v),
        RawBsonRef::Int64(v) => i128::from(v),
        _ => return None,
    };
    let unscaled = whole.checked_mul(10i128.checked_pow(scale.into())?)?;
    (unscaled.unsigned_abs() < 10u128.pow(precision.into())).then_some(unscaled)
}

/// Relaxed extended JSON: plain JSON where it has the type, and an object
/// such as `{"$oid": "..."}` elsewhere.
fn json(value: RawBsonRef<'_>) -> Result<String, String> {
    let value = Bson::try_from(value).map_err(|e| format!("invalid document: {e}"))?;
    Ok(value.into_relaxed_extjson().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use bson::{doc, Document, RawDocumentBuf};

    fn field(name: &str, kind: Kind) -> Field {
        Field {
            name: name.into(),
            kind,
        }
    }

    fn read(fields: &[Field], documents: Vec<Document>) -> Result<Vec<Vec<String>>, String> {
        let mut rows = Rows::new(fields);
        let count = documents.len();
        for document in documents {
            rows.push(&RawDocumentBuf::try_from(document).unwrap())?;
        }
        let options = FormatOptions::default().with_null("NULL");
        Ok(rows
            .finish()
            .iter()
            .zip(fields)
            .map(|(array, field)| {
                assert_eq!(array.data_type(), &field.kind.data_type().into());
                assert_eq!(array.len(), count);
                let f = ArrayFormatter::try_new(array, &options).unwrap();
                (0..count).map(|i| f.value(i).to_string()).collect()
            })
            .collect())
    }

    fn one(kind: Kind, value: impl Into<Bson>) -> Result<String, String> {
        read(&[field("v", kind)], vec![doc! {"v": value.into()}]).map(|mut c| c[0].remove(0))
    }

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    #[test]
    fn values_that_fit_are_converted() {
        let two = Kind::Decimal {
            precision: 5,
            scale: 2,
        };
        for (kind, value, wanted) in [
            (Kind::BigInt, Bson::Double(5.0), "5"),
            (Kind::BigInt, Bson::Int32(-5), "-5"),
            (Kind::TinyInt, Bson::Int64(127), "127"),
            (Kind::Double, Bson::Int64(1 << 53), "9007199254740992.0"),
            (Kind::Double, Bson::Double(f64::NAN), "NaN"),
            (Kind::Real, Bson::Double(0.5), "0.5"),
            (two.clone(), dec("1.5"), "1.50"),
            (two.clone(), dec("1.500"), "1.50"),
            (two, Bson::Int32(999), "999.00"),
            (Kind::Varchar, "é".into(), "é"),
            (
                Kind::Timestamp,
                bson::DateTime::from_millis(-1).into(),
                "1969-12-31T23:59:59.999",
            ),
            (
                Kind::Date,
                bson::DateTime::from_millis(-MILLIS_PER_DAY).into(),
                "1969-12-31",
            ),
            (Kind::Json, "a".into(), "\"a\""),
            (Kind::Json, 1.into(), "1"),
            (Kind::Json, dec("1.5"), "{\"$numberDecimal\":\"1.5\"}"),
            (Kind::BigInt, Bson::Undefined, "NULL"),
            (Kind::Json, Bson::Null, "NULL"),
        ] {
            assert_eq!(one(kind.clone(), value).as_deref(), Ok(wanted), "{kind:?}");
        }
    }

    #[test]
    fn values_that_do_not_fit_are_errors() {
        let two = Kind::Decimal {
            precision: 5,
            scale: 2,
        };
        for (kind, value, wanted) in [
            (Kind::BigInt, "5".into(), "type string"),
            (Kind::BigInt, 5.5.into(), "type double that is not exact"),
            (Kind::BigInt, Bson::Double(9.3e18), "not exact"),
            (Kind::BigInt, dec("5"), "type decimal"),
            (Kind::TinyInt, 128.into(), "type int that is not exact"),
            (Kind::Double, Bson::Int64((1 << 53) + 1), "type long"),
            (Kind::Double, dec("0.1"), "type decimal"),
            (Kind::Real, 0.1.into(), "not exact"),
            (two.clone(), dec("1.505"), "not exact"),
            (two.clone(), dec("1000"), "not exact"),
            (two.clone(), dec("NaN"), "not exact"),
            (two, Bson::Int32(1000), "type int"),
            (Kind::Varchar, 5.into(), "type int"),
            (Kind::ObjectId, "a".into(), "type string"),
            (Kind::Boolean, 1.into(), "type int"),
            (
                Kind::Date,
                bson::DateTime::from_millis(1).into(),
                "type date that is not exact",
            ),
            (Kind::Timestamp, bson::DateTime::MAX.into(), "not exact"),
            (Kind::Array(Box::new(Kind::BigInt)), 1.into(), "type int"),
        ] {
            let e = one(kind.clone(), value).unwrap_err();
            assert!(e.contains(wanted), "{kind:?}: {e}");
            assert!(e.contains(&kind.sql_name()), "{e}");
        }
    }

    #[test]
    fn nested_values() {
        let kind = Kind::Array(Box::new(Kind::Row(vec![
            field("n", Kind::BigInt),
            field("tags", Kind::Array(Box::new(Kind::Varchar))),
        ])));
        let fields = [field("items", kind), field("k", Kind::Varchar)];
        let columns = read(
            &fields,
            vec![
                doc! {"items": [{"tags": ["a", null], "n": 1, "x": 0}, null, {}], "k": "one"},
                doc! {"k": Bson::Null, "other": 1},
                doc! {"items": []},
            ],
        )
        .unwrap();
        assert_eq!(
            columns,
            [
                [
                    "[{n: 1, tags: [a, NULL]}, NULL, {n: NULL, tags: NULL}]",
                    "NULL",
                    "[]"
                ],
                ["one", "NULL", "NULL"],
            ]
        );
        let e = read(&fields, vec![doc! {"items": [{"tags": [1]}]}]).unwrap_err();
        assert!(e.contains("'items.tags'"), "{e}");
    }

    #[test]
    fn a_batch_starts_empty() {
        let fields = [field("v", Kind::Array(Box::new(Kind::BigInt)))];
        let mut rows = Rows::new(&fields);
        for _ in 0..2 {
            let document = RawDocumentBuf::try_from(doc! {"v": [1, 2]}).unwrap();
            rows.push(&document).unwrap();
            assert_eq!(rows.finish()[0].len(), 1);
        }
    }
}
