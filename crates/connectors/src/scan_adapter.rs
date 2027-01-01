//! Table-schema adaptation shared by the file-backed lake connectors
//! (Hive Parquet/ORC, Iceberg).
//!
//! A data file rarely matches the table schema exactly: columns may be
//! missing (added after the file was written), have a narrower physical
//! type (`int` file column in a `bigint` table column), live outside the
//! file entirely (Hive partition columns), or be ordered differently.
//! Each output column is described by a [`ColumnSource`]; [`adapt_batch`]
//! assembles the table-schema batch from a projected file batch.
//! [`remap_filter`] rewrites pushed-down filters from table column indices
//! to file column indices.

use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, ListArray, MapArray, RecordBatch, RecordBatchOptions,
    StructArray, UInt32Array,
};
use arrow::compute::{cast_with_options, take, CastOptions};
use arrow::datatypes::{DataType, Field, Fields, SchemaRef};
use arrow::error::ArrowError;

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stack::with_room;
use arneb_common::types::ColumnInfo;
use arneb_planner::PlanExpr;

/// How one output column is produced from a file batch.
#[derive(Debug, Clone)]
pub enum ColumnSource {
    /// Column at this position of the (projected) file batch, cast to the
    /// table type when the file type differs (e.g. `int` → `bigint`).
    File(usize),
    /// Array, map or struct column at this position of the file batch, put
    /// together as the [`ValueSource`] says.
    Nested(usize, ValueSource),
    /// Column absent from the file (added after the file was written).
    Null,
    /// The same value for every row (a Hive partition column, or the default
    /// of a column the file does not have). Holds a
    /// one-row array already in the table type.
    Constant(ArrayRef),
}

/// Where the parts of a nested value of the table are in a file's value. Built
/// once per file by [`ValueSource::new`]. Arrow's own cast cannot do this: it
/// does not know which field of a struct is which after a schema change.
#[derive(Debug, Clone, PartialEq)]
pub enum ValueSource {
    /// The file's value, cast to the table's type if that differs.
    Value,
    /// A struct: where each field of the table's comes from.
    Struct(Vec<FieldSource>),
    /// An array, with the source of its elements.
    List(Box<ValueSource>),
    /// A map, with the sources of its keys and values.
    Map(Box<ValueSource>, Box<ValueSource>),
}

/// How one field of a struct of the table is produced from a file's struct.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldSource {
    /// The field at this position, read as the [`ValueSource`] says.
    File(usize, ValueSource),
    /// The file does not have the field.
    Null,
    /// The file does not have the field, whose default is this one-row array
    /// of the table's type.
    Constant(ArrayRef),
}

/// Finds the field of a file's struct that holds the given field of the
/// table's struct.
pub type FindField<'a> = &'a dyn Fn(&Fields, &Field) -> Option<usize>;

/// A [`FindField`] by name: the field spelled as in the table, else the first
/// that differs only in case.
pub fn field_by_name(file: &Fields, field: &Field) -> Option<usize> {
    let name = field.name();
    file.iter().position(|f| f.name() == name).or_else(|| {
        let name = name.to_lowercase();
        file.iter().position(|f| f.name().to_lowercase() == name)
    })
}

impl ValueSource {
    /// How to read a value of type `table` from one of type `file`. `find`
    /// sees the fields of `table`, so their metadata can say what to look for.
    /// Fails when one is a struct, say, and the other is not.
    pub fn new(file: &DataType, table: &DataType, find: FindField<'_>) -> Result<Self, String> {
        Self::checked(file, table, find, &|_, _| true)
    }

    /// [`Self::new`], but also fails when `readable(file, table)` is false for
    /// the types of a part that is not nested.
    pub fn checked(
        file: &DataType,
        table: &DataType,
        find: FindField<'_>,
        readable: &dyn Fn(&DataType, &DataType) -> bool,
    ) -> Result<Self, String> {
        let child = |file: &Field, table: &Field| {
            Self::checked(file.data_type(), table.data_type(), find, readable).map(Box::new)
        };
        match (file, table) {
            (DataType::Struct(file), DataType::Struct(table)) => {
                let fields = table.iter().map(|field| {
                    let Some(position) = find(file, field) else {
                        return Ok(FieldSource::Null);
                    };
                    let source = Self::checked(
                        file[position].data_type(),
                        field.data_type(),
                        find,
                        readable,
                    )?;
                    Ok(FieldSource::File(position, source))
                });
                Ok(Self::Struct(fields.collect::<Result<_, String>>()?))
            }
            (
                DataType::List(file) | DataType::LargeList(file) | DataType::FixedSizeList(file, _),
                DataType::List(table),
            ) => Ok(Self::List(child(file, table)?)),
            (DataType::Map(file, _), DataType::Map(table, _)) => {
                match (file.data_type(), table.data_type()) {
                    (DataType::Struct(f), DataType::Struct(t)) if f.len() == 2 && t.len() == 2 => {
                        Ok(Self::Map(child(&f[0], &t[0])?, child(&f[1], &t[1])?))
                    }
                    _ => Err(format!("cannot read {file} as {table}")),
                }
            }
            _ if file.is_nested() || table.is_nested() || !readable(file, table) => {
                Err(format!("cannot read {file} as {table}"))
            }
            _ => Ok(Self::Value),
        }
    }

    /// This source with `default(field)` for the fields of structs, at any
    /// level, that the file does not have; `None` is NULL. `table` is the type
    /// given to [`Self::new`].
    pub fn with_defaults(
        self,
        table: &DataType,
        default: &dyn Fn(&Field) -> Result<Option<ArrayRef>, String>,
    ) -> Result<Self, String> {
        let child = |source: Box<Self>, table: &Field| {
            let source = source.with_defaults(table.data_type(), default)?;
            Ok::<_, String>(Box::new(source))
        };
        Ok(match (self, table) {
            (Self::Struct(sources), DataType::Struct(fields)) => {
                let sources = sources.into_iter().zip(fields).map(|(source, field)| {
                    Ok(match source {
                        FieldSource::File(position, source) => FieldSource::File(
                            position,
                            source.with_defaults(field.data_type(), default)?,
                        ),
                        FieldSource::Null => {
                            default(field)?.map_or(FieldSource::Null, FieldSource::Constant)
                        }
                        constant => constant,
                    })
                });
                Self::Struct(sources.collect::<Result<_, String>>()?)
            }
            (Self::List(source), DataType::List(element)) => Self::List(child(source, element)?),
            (Self::Map(key, value), DataType::Map(entries, _)) => match entries.data_type() {
                DataType::Struct(entry) if entry.len() == 2 => {
                    Self::Map(child(key, &entry[0])?, child(value, &entry[1])?)
                }
                _ => Self::Map(key, value),
            },
            (source, _) => source,
        })
    }

    /// The values of `array`, of the file's type, as values of type `table`.
    fn read(&self, array: &ArrayRef, table: &DataType) -> Result<ArrayRef, ArrowError> {
        match (self, table) {
            (Self::Struct(sources), DataType::Struct(fields)) => {
                let file = array.as_struct();
                let columns = sources
                    .iter()
                    .zip(fields)
                    .map(|(source, field)| match source {
                        FieldSource::File(position, source) => {
                            source.read(file.column(*position), field.data_type())
                        }
                        FieldSource::Null => Ok(new_null_array(field.data_type(), file.len())),
                        FieldSource::Constant(value) => repeat(value, file.len()),
                    })
                    .collect::<Result<_, _>>()?;
                Ok(Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    columns,
                    file.nulls().cloned(),
                    file.len(),
                )?))
            }
            (Self::List(source), DataType::List(element)) => {
                // Other layouts of a list have the same elements.
                let array = match array.data_type() {
                    DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                        &strict_cast(array, &DataType::List(f.clone()))?
                    }
                    _ => array,
                };
                let file = array.as_list::<i32>();
                Ok(Arc::new(ListArray::try_new(
                    element.clone(),
                    file.offsets().clone(),
                    source.read(file.values(), element.data_type())?,
                    file.nulls().cloned(),
                )?))
            }
            (Self::Map(key, value), DataType::Map(entries, sorted)) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(ArrowError::SchemaError(format!("invalid map type {table}")));
                };
                let file = array.as_map();
                let columns = vec![
                    key.read(file.keys(), fields[0].data_type())?,
                    value.read(file.values(), fields[1].data_type())?,
                ];
                Ok(Arc::new(MapArray::try_new(
                    entries.clone(),
                    file.offsets().clone(),
                    StructArray::try_new(fields.clone(), columns, None)?,
                    file.nulls().cloned(),
                    *sorted,
                )?))
            }
            _ => strict_cast(array, table),
        }
    }
}

/// `n` rows of the one-row array `value`.
fn repeat(value: &ArrayRef, n: usize) -> Result<ArrayRef, ArrowError> {
    take(value.as_ref(), &UInt32Array::from(vec![0u32; n]), None)
}

/// Casts to `to`; a value that does not fit is an error, not NULL.
fn strict_cast(array: &ArrayRef, to: &DataType) -> Result<ArrayRef, ArrowError> {
    if array.data_type() == to {
        return Ok(array.clone());
    }
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(array, to, &strict)
}

/// Assemble a table-schema batch from a projected file batch: cast
/// promoted columns, null-fill columns the file does not have, and
/// repeat constant (partition) values.
///
/// Casts never silently turn an out-of-range value into NULL: overflow is
/// an error.
pub fn adapt_batch(
    schema: &SchemaRef,
    sources: &[ColumnSource],
    file_path: &str,
    batch: RecordBatch,
) -> Result<RecordBatch, ArnebError> {
    let n = batch.num_rows();
    let columns: Vec<ArrayRef> = sources
        .iter()
        .zip(schema.fields())
        .map(|(src, field)| -> Result<ArrayRef, ArnebError> {
            let err = |e: arrow::error::ArrowError, from: &arrow::datatypes::DataType| {
                ExecutionError::InvalidOperation(format!(
                    "column '{}' in '{file_path}': cannot read {from} as {}: {e}",
                    field.name(),
                    field.data_type()
                ))
                .into()
            };
            match src {
                ColumnSource::Null => Ok(new_null_array(field.data_type(), n)),
                ColumnSource::Constant(value) => {
                    repeat(value, n).map_err(|e| err(e, value.data_type()))
                }
                ColumnSource::File(pos) => {
                    let col = batch.column(*pos);
                    strict_cast(col, field.data_type()).map_err(|e| err(e, col.data_type()))
                }
                ColumnSource::Nested(pos, source) => {
                    let col = batch.column(*pos);
                    source
                        .read(col, field.data_type())
                        .map_err(|e| err(e, col.data_type()))
                }
            }
        })
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(n)),
    )
    .map_err(|e| {
        ExecutionError::InvalidOperation(format!("batch assembly for '{file_path}': {e}")).into()
    })
}

/// Rewrite column references in a pushed-down filter from table column
/// indices to file column indices. Returns `None` when the filter touches a
/// column that cannot be pushed into this file (`map` returns `None`: the
/// column is missing, nested, a partition column, or has a different
/// physical type) or uses an expression shape the pushdown does not
/// understand; the filter still runs above the scan.
pub fn remap_filter(e: &PlanExpr, map: &dyn Fn(usize) -> Option<usize>) -> Option<PlanExpr> {
    with_room(|| remap_node(e, map))
}

fn remap_node(e: &PlanExpr, map: &dyn Fn(usize) -> Option<usize>) -> Option<PlanExpr> {
    Some(match e {
        PlanExpr::Column { index, name, span } => PlanExpr::Column {
            index: map(*index)?,
            name: name.clone(),
            span: *span,
        },
        PlanExpr::Literal { .. } => e.clone(),
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => PlanExpr::BinaryOp {
            left: Box::new(remap_filter(left, map)?),
            op: *op,
            right: Box::new(remap_filter(right, map)?),
            span: *span,
        },
        PlanExpr::InList {
            expr,
            list,
            negated,
            span,
        } => PlanExpr::InList {
            expr: Box::new(remap_filter(expr, map)?),
            list: list
                .iter()
                .map(|x| remap_filter(x, map))
                .collect::<Option<Vec<_>>>()?,
            negated: *negated,
            span: *span,
        },
        _ => return None,
    })
}

/// `true` when every `column <op> literal` comparison in `e` compares
/// against a literal of exactly the column's type. The shared Parquet
/// predicate kernels compare Arrow arrays directly and error on mixed
/// types (e.g. `Int64` column vs `Int32` scalar), so anything else stays
/// above the scan.
pub fn literal_types_match(e: &PlanExpr, columns: &[ColumnInfo]) -> bool {
    let col_type = |c: &PlanExpr| match c {
        PlanExpr::Column { index, .. } => columns.get(*index).map(|c| &c.data_type),
        _ => None,
    };
    let lit_ok = |c: &PlanExpr, l: &PlanExpr| match (col_type(c), l) {
        (Some(ct), PlanExpr::Literal { value, .. }) => &value.data_type() == ct,
        _ => true,
    };
    match e {
        PlanExpr::BinaryOp { left, right, .. } => {
            lit_ok(left, right)
                && lit_ok(right, left)
                && with_room(|| literal_types_match(left, columns))
                && with_room(|| literal_types_match(right, columns))
        }
        PlanExpr::InList { expr, list, .. } => list.iter().all(|l| lit_ok(expr, l)),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, Int64Array, StringArray};
    use arrow::datatypes::Schema;

    fn nested(fields: Vec<(&str, DataType)>) -> DataType {
        let fields = fields.into_iter().map(|(n, t)| Field::new(n, t, true));
        DataType::Struct(fields.collect())
    }

    /// `rows`, one JSON object with the column `c` per line.
    fn json_batch(data_type: DataType, rows: &str) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("c", data_type, true)]));
        arrow_json::ReaderBuilder::new(schema)
            .build(rows.as_bytes())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
    }

    #[test]
    fn nested_values_follow_the_table_at_every_level() {
        // The file's fields are in another order, narrower, and one is gone
        // from the table; the table has one the file does not.
        let file = |leaf: DataType, name: &str| {
            let inner = nested(vec![("dropped", DataType::Utf8), ("n", leaf)]);
            let list = DataType::List(Arc::new(Field::new(name, inner, true)));
            nested(vec![("l", list), ("s", DataType::Utf8)])
        };
        let inner = nested(vec![("n", DataType::Int64), ("added", DataType::Utf8)]);
        let list = DataType::List(Arc::new(Field::new("item", inner, true)));
        let table = nested(vec![("s", DataType::Utf8), ("l", list)]);
        let rows = r#"
{"c":{"l":[{"dropped":"x","n":1},null,{"dropped":null,"n":null}],"s":"a"}}
{"c":null}
{"c":{"l":null,"s":null}}
{"c":{"l":[],"s":"d"}}
{"c":{"l":[{"dropped":"y","n":5}],"s":"e"}}"#;
        let expected = json_batch(
            table.clone(),
            r#"
{"c":{"s":"a","l":[{"n":1,"added":null},null,{"n":null,"added":null}]}}
{"c":null}
{"c":{"s":null,"l":null}}
{"c":{"s":"d","l":[]}}
{"c":{"s":"e","l":[{"n":5,"added":null}]}}"#,
        );
        let batch = json_batch(file(DataType::Int32, "element"), rows);
        let file_type = batch.schema().field(0).data_type().clone();
        let source = ValueSource::new(&file_type, &table, &field_by_name).unwrap();
        let sources = [ColumnSource::Nested(0, source)];
        let read = adapt_batch(&expected.schema(), &sources, "f", batch.clone()).unwrap();
        assert_eq!(read, expected);
        // A slice, whose arrays do not start at 0.
        let read = adapt_batch(&expected.schema(), &sources, "f", batch.slice(1, 4)).unwrap();
        assert_eq!(read, expected.slice(1, 4));
    }

    #[test]
    fn nested_maps_read_and_a_value_that_does_not_fit_fails() {
        let map = |value: DataType, name: &str| {
            let entry = Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", value, true),
            ]);
            DataType::Map(
                Arc::new(Field::new(name, DataType::Struct(entry), false)),
                false,
            )
        };
        let rows = r#"
{"c":{"a":{"n":1},"b":null}}
{"c":null}
{"c":{}}"#;
        let value = |t: DataType| nested(vec![("n", t)]);
        let expected = json_batch(map(value(DataType::Int32), "entries"), rows);
        let batch = json_batch(map(value(DataType::Int64), "key_value"), rows);
        let schema = expected.schema();
        let table = schema.field(0).data_type();
        let file_type = batch.schema().field(0).data_type().clone();
        let source = ValueSource::new(&file_type, table, &field_by_name).unwrap();
        let sources = [ColumnSource::Nested(0, source)];
        let read = adapt_batch(&schema, &sources, "f", batch).unwrap();
        assert_eq!(read, expected);

        let batch = json_batch(file_type, r#"{"c":{"a":{"n":3000000000}}}"#);
        let e = adapt_batch(&schema, &sources, "f", batch).unwrap_err();
        assert!(e.to_string().contains("column 'c' in 'f'"), "{e}");
    }

    #[test]
    fn a_value_of_another_shape_is_refused() {
        let s = nested(vec![("n", DataType::Int32)]);
        let list = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        for (file, table) in [
            (&s, &list),
            (&list, &s),
            (&DataType::Int32, &s),
            (&s, &DataType::Utf8),
        ] {
            assert!(ValueSource::new(file, table, &field_by_name).is_err());
        }
        let table = nested(vec![("N", DataType::Int64)]);
        assert!(ValueSource::new(&s, &table, &field_by_name).is_ok());
        assert!(ValueSource::checked(&s, &table, &field_by_name, &|_, _| false).is_err());
    }

    #[test]
    fn adapt_batch_casts_null_fills_and_repeats_constants() {
        let file = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Utf8, true),
            Field::new("a", DataType::Int64, true),
            Field::new("missing", DataType::Int32, true),
        ]));
        let sources = vec![
            ColumnSource::Constant(Arc::new(StringArray::from(vec!["x"]))),
            ColumnSource::File(0),
            ColumnSource::Null,
        ];
        let out = adapt_batch(&schema, &sources, "f", file).unwrap();
        assert_eq!(out.num_rows(), 3);
        let p = out
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((p.value(0), p.value(2)), ("x", "x"));
        let a = out.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(a.values(), &[1, 2, 3]);
        assert_eq!(out.column(2).null_count(), 3);
    }

    #[test]
    fn adapt_batch_errors_on_overflow_instead_of_null() {
        let file = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![i64::MAX]))],
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let err = adapt_batch(&schema, &[ColumnSource::File(0)], "f", file).unwrap_err();
        assert!(
            err.to_string().contains("cannot read Int64 as Int32"),
            "{err}"
        );
    }

    /// On the 2 MiB of a test thread, like those of a server.
    #[test]
    fn a_deep_filter_is_remapped_with_room() {
        use arneb_common::types::{DataType, ScalarValue};
        use arneb_sql_parser::ast::BinaryOp;

        let binary = |left, op, right| PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        };
        let filter = |index: usize| {
            let term = |value: i64| {
                let column = PlanExpr::Column {
                    index,
                    name: "k".to_string(),
                    span: None,
                };
                let value = PlanExpr::Literal {
                    value: ScalarValue::Int64(value),
                    span: None,
                };
                binary(column, BinaryOp::NotEq, value)
            };
            (1..3000).fold(term(0), |chain, i| binary(chain, BinaryOp::Or, term(i)))
        };
        let columns =
            [("a", DataType::Utf8), ("k", DataType::Int64)].map(|(name, data_type)| ColumnInfo {
                name: name.to_string(),
                data_type,
                nullable: true,
            });
        assert!(literal_types_match(&filter(1), &columns));
        assert!(!literal_types_match(&filter(0), &columns));
        let remapped = remap_filter(&filter(1), &|index| (index == 1).then_some(0)).unwrap();
        assert_eq!(remapped.to_string(), filter(0).to_string());
        assert!(matches!(
            &remapped,
            PlanExpr::BinaryOp { right, .. } if matches!(
                &**right,
                PlanExpr::BinaryOp { left, .. }
                    if matches!(&**left, PlanExpr::Column { index: 0, .. })
            )
        ));
        assert!(remap_filter(&filter(0), &|index| (index == 1).then_some(0)).is_none());
    }
}
