//! The columns of a Delta table, and where a data file has them.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef};
use arrow::datatypes::{DataType as ArrowDataType, Field, Fields};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::expressions::Scalar;
use delta_kernel::schema::{DataType as DeltaType, PrimitiveType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use parquet::arrow::{parquet_to_arrow_schema, PARQUET_FIELD_ID_META_KEY};
use parquet::schema::types::SchemaDescriptor;

use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, DataType, TimeUnit};
use arneb_connectors::scan_adapter::ValueSource;

/// A column of the table.
#[derive(Debug, Clone)]
pub(crate) struct DeltaColumn {
    pub info: ColumnInfo,
    pub place: Place,
    /// Its name in the log's partition values and statistics.
    pub physical_name: String,
    /// The type of an array, map or struct, with the names and field IDs that
    /// data files have for the fields of structs.
    pub nested: Option<ArrowDataType>,
}

/// Where the values of a column are.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Place {
    /// In the data files, under this name.
    Named(String),
    /// In the data files, under this Parquet field ID (column mapping mode
    /// `id`).
    Id(i32),
    /// In the log, as the partition value under this name. A data file may
    /// have the column too; the log counts.
    Partition(String, PrimitiveType),
}

/// The columns of `schema` that Arneb can read, and the names of the others
/// with their types.
pub(crate) fn columns(
    schema: &StructType,
    mode: ColumnMappingMode,
    partition_columns: &[String],
) -> Result<(Vec<DeltaColumn>, Vec<String>), ConnectorError> {
    let mut columns = Vec::with_capacity(schema.num_fields());
    let mut skipped = Vec::new();
    for field in schema.fields() {
        let Some(data_type) = column_type(field.data_type()) else {
            skipped.push(format!("{} ({})", field.name(), field.data_type()));
            continue;
        };
        let physical_name = field.physical_name(mode).to_string();
        let is_partition = partition_columns.contains(field.name());
        let place = match field.data_type() {
            DeltaType::Primitive(primitive) if is_partition => {
                Place::Partition(physical_name.clone(), primitive.clone())
            }
            _ if mode == ColumnMappingMode::Id => Place::Id(field_id(field)?),
            _ => Place::Named(physical_name.clone()),
        };
        let nested = match field.data_type() {
            DeltaType::Primitive(_) => None,
            nested => Some(file_type(nested, mode)?),
        };
        columns.push(DeltaColumn {
            info: ColumnInfo {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
            },
            place,
            physical_name,
            nested,
        });
    }
    Ok((columns, skipped))
}

fn field_id(field: &StructField) -> Result<i32, ConnectorError> {
    field
        .column_mapping_id()
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| {
            ConnectorError::ReadError(format!(
                "column '{}' has no valid column mapping ID",
                field.name()
            ))
        })
}

/// The type of an array, map or struct as data files have it: the fields of
/// structs under their physical names and, in column mapping mode `id`, with
/// their field IDs.
fn file_type(
    data_type: &DeltaType,
    mode: ColumnMappingMode,
) -> Result<ArrowDataType, ConnectorError> {
    Ok(match data_type {
        DeltaType::Array(array) => {
            let element = file_type(array.element_type(), mode)?;
            ArrowDataType::new_list(element, true)
        }
        DeltaType::Map(map) => {
            let entry = Fields::from(vec![
                Field::new("key", file_type(map.key_type(), mode)?, false),
                Field::new("value", file_type(map.value_type(), mode)?, true),
            ]);
            let entries = Field::new("entries", ArrowDataType::Struct(entry), false);
            ArrowDataType::Map(Arc::new(entries), false)
        }
        DeltaType::Struct(fields) => {
            let fields = fields.fields().map(|field| {
                let data_type = file_type(field.data_type(), mode)?;
                let named = Field::new(field.physical_name(mode), data_type, true);
                if mode != ColumnMappingMode::Id {
                    return Ok(named);
                }
                let id = field_id(field)?.to_string();
                let id = (PARQUET_FIELD_ID_META_KEY.to_string(), id);
                Ok(named.with_metadata(HashMap::from([id])))
            });
            ArrowDataType::Struct(fields.collect::<Result<_, ConnectorError>>()?)
        }
        primitive => column_type(primitive).map_or(ArrowDataType::Null, Into::into),
    })
}

/// How to read an array, map or struct column of type `wanted`, which is
/// [`DeltaColumn::nested`], from the column `root` of a data file.
pub(crate) fn nested_source(
    file: &SchemaDescriptor,
    root: usize,
    wanted: &ArrowDataType,
    by_id: bool,
) -> Result<ValueSource, String> {
    // Not the reader's schema: that has the field IDs of the Arrow schema
    // some writers put in the file, which need not have any.
    let file = parquet_to_arrow_schema(file, None).map_err(|e| e.to_string())?;
    let find = |file: &Fields, wanted: &Field| {
        if by_id {
            let id = wanted.metadata().get(PARQUET_FIELD_ID_META_KEY)?;
            file.iter()
                .position(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY) == Some(id))
        } else {
            file.iter().position(|f| f.name() == wanted.name())
        }
    };
    ValueSource::new(file.field(root).data_type(), wanted, &find)
}

/// The type of a column in SQL. `None` if it is, or contains, one that Arneb
/// does not have.
fn column_type(data_type: &DeltaType) -> Option<DataType> {
    let primitive = match data_type {
        DeltaType::Primitive(primitive) => primitive,
        DeltaType::Array(array) => {
            return Some(DataType::List(Box::new(column_type(array.element_type())?)))
        }
        DeltaType::Map(map) => {
            let key = column_type(map.key_type())?;
            let value = column_type(map.value_type())?;
            return Some(DataType::Map(Box::new(key), Box::new(value)));
        }
        DeltaType::Struct(fields) => {
            let fields = fields
                .fields()
                .map(|f| Some((f.name().clone(), column_type(f.data_type())?)));
            return Some(DataType::Struct(fields.collect::<Option<_>>()?));
        }
        _ => return None,
    };
    let timestamp = |timezone: Option<&str>| DataType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: timezone.map(str::to_string),
    };
    Some(match primitive {
        PrimitiveType::String => DataType::Utf8,
        PrimitiveType::Long => DataType::Int64,
        PrimitiveType::Integer => DataType::Int32,
        PrimitiveType::Short => DataType::Int16,
        PrimitiveType::Byte => DataType::Int8,
        PrimitiveType::Float => DataType::Float32,
        PrimitiveType::Double => DataType::Float64,
        PrimitiveType::Boolean => DataType::Boolean,
        PrimitiveType::Binary => DataType::Binary,
        PrimitiveType::Date => DataType::Date32,
        PrimitiveType::Timestamp => timestamp(Some("UTC")),
        PrimitiveType::TimestampNtz => timestamp(None),
        PrimitiveType::Decimal(d) => DataType::Decimal128 {
            precision: d.precision(),
            scale: i8::try_from(d.scale()).ok()?,
        },
        _ => return None,
    })
}

/// A partition value as one row of the column's type. `None` is NULL, and so
/// is an empty string, except as text or bytes (as Spark reads it).
pub(crate) fn partition_value(
    value: Option<&str>,
    data_type: &PrimitiveType,
) -> Result<ArrayRef, ConnectorError> {
    let read_err = |e| ConnectorError::ReadError(format!("bad partition value {value:?}: {e}"));
    let scalar = match (value, data_type) {
        (Some(""), PrimitiveType::String) => Scalar::String(String::new()),
        (Some(""), PrimitiveType::Binary) => Scalar::Binary(Vec::new()),
        (Some(text), _) => data_type
            .parse_scalar(text)
            .map_err(|e| read_err(e.to_string()))?,
        (None, _) => {
            let arrow_type = (&DeltaType::Primitive(data_type.clone()))
                .try_into_arrow()
                .map_err(|e: arrow::error::ArrowError| read_err(e.to_string()))?;
            return Ok(new_null_array(&arrow_type, 1));
        }
    };
    scalar.to_array(1).map_err(|e| read_err(e.to_string()))
}

/// The root column of a data file that has the values of `place`, or `None`
/// if the file has none: it was written before the column was added.
pub(crate) fn file_root(place: &Place, file: &SchemaDescriptor) -> Option<usize> {
    let mut roots = file.root_schema().get_fields().iter();
    match place {
        Place::Named(name) => roots.position(|f| f.name() == name),
        Place::Id(id) => roots.position(|f| {
            let info = f.get_basic_info();
            info.has_id() && info.id() == *id
        }),
        Place::Partition(..) => None,
    }
}

/// Whether the columns of a data file have field IDs.
pub(crate) fn has_field_ids(file: &SchemaDescriptor) -> bool {
    let mut roots = file.root_schema().get_fields().iter();
    roots.any(|f| f.get_basic_info().has_id())
}

#[cfg(test)]
mod tests {
    use super::*;
    use delta_kernel::schema::{ArrayType, MapType};

    #[test]
    fn a_column_with_an_unknown_type_inside_is_left_out() {
        let array = |t: DeltaType| ArrayType::new(t, true);
        let schema = StructType::try_new([
            StructField::nullable("a", array(DeltaType::unshredded_variant())),
            StructField::nullable("b", MapType::new(DeltaType::STRING, DeltaType::DATE, true)),
            StructField::nullable("c", array(array(DeltaType::LONG).into())),
        ])
        .unwrap();
        let (columns, skipped) = columns(&schema, ColumnMappingMode::None, &[]).unwrap();
        let types: Vec<_> = columns
            .iter()
            .map(|c| c.info.data_type.to_string())
            .collect();
        assert_eq!(types, ["Map(Utf8, Date32)", "List(List(Int64))"]);
        assert_eq!(skipped.len(), 1, "{skipped:?}");
        assert!(skipped[0].starts_with("a ("), "{skipped:?}");
    }
}
