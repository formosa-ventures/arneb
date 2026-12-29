//! The columns of a Delta table, and where a data file has them.

use arrow::array::{new_null_array, ArrayRef};
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::expressions::Scalar;
use delta_kernel::schema::{DataType as DeltaType, PrimitiveType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use parquet::schema::types::SchemaDescriptor;

use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, DataType, TimeUnit};

/// A column of the table.
#[derive(Debug, Clone)]
pub(crate) struct DeltaColumn {
    pub info: ColumnInfo,
    pub place: Place,
    /// Its name in the log's partition values and statistics.
    pub physical_name: String,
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
        let (DeltaType::Primitive(primitive), Some(data_type)) =
            (field.data_type(), column_type(field.data_type()))
        else {
            skipped.push(format!("{} ({})", field.name(), field.data_type()));
            continue;
        };
        let physical_name = field.physical_name(mode).to_string();
        let place = if partition_columns.contains(field.name()) {
            Place::Partition(physical_name.clone(), primitive.clone())
        } else if mode == ColumnMappingMode::Id {
            Place::Id(field_id(field)?)
        } else {
            Place::Named(physical_name.clone())
        };
        columns.push(DeltaColumn {
            info: ColumnInfo {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
            },
            place,
            physical_name,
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

fn column_type(data_type: &DeltaType) -> Option<DataType> {
    let DeltaType::Primitive(primitive) = data_type else {
        return None;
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
