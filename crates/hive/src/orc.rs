//! ORC file reading for Hive tables, over [`arneb_connectors::orc_scan`].
//!
//! One scan partition reads one split of one ORC file. File columns are
//! matched to the table's HMS columns by name, case-insensitively (Hive
//! semantics); files written by old Hive versions with positional
//! `_col0, _col1, ...` names are matched by position instead. Columns the
//! file does not have read as NULL, narrower file types are widened where
//! Hive allows it, and anything else is a clear error — never a silently
//! wrong value.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType as ArrowDataType, SchemaRef};
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use orc_rust::{ArrowSchemaOptions, TimestampPrecision};

use arneb_common::error::ExecutionError;
use arneb_common::stream::SendableRecordBatchStream;
use arneb_common::types::ColumnInfo;
use arneb_connectors::file_stream::FileBatchStream;
pub(crate) use arneb_connectors::orc_scan::is_positional_name;
use arneb_connectors::orc_scan::OrcFile;
use arneb_connectors::scan_adapter::{adapt_batch, field_by_name, ColumnSource, ValueSource};

/// Column layout of a Hive ACID (transactional) ORC data file.
const ACID_COLUMNS: [&str; 6] = [
    "operation",
    "originalTransaction",
    "bucket",
    "rowId",
    "currentTransaction",
    "row",
];

/// `true` when a file column of type `file` can be read as table type
/// `table` (identical, or a widening Hive allows).
fn can_read_as(file: &ArrowDataType, table: &ArrowDataType) -> bool {
    use ArrowDataType::*;
    let int_rank = |t: &ArrowDataType| match t {
        Int8 => Some(1),
        Int16 => Some(2),
        Int32 => Some(3),
        Int64 => Some(4),
        _ => None,
    };
    if file == table {
        return true;
    }
    match (file, table) {
        (f, t) if int_rank(f).is_some() && int_rank(t).is_some() => int_rank(f) <= int_rank(t),
        (f, Float32 | Float64 | Decimal128(..)) if int_rank(f).is_some() => true,
        (Float32, Float64) => true,
        // Precision/scale changes; values that do not fit fail the cast.
        (Decimal128(..), Decimal128(..)) => true,
        (LargeUtf8, Utf8) => true,
        _ => false,
    }
}

/// Inputs for scanning one split of one ORC file.
pub(crate) struct OrcScan<'a> {
    pub store: &'a Arc<dyn ObjectStore>,
    pub path: &'a ObjectPath,
    /// Table data columns (HMS order, partition columns excluded).
    pub data_columns: &'a [ColumnInfo],
    /// Output columns as table column indices; indices at or past
    /// `data_columns.len()` are partition columns.
    pub projection: &'a [usize],
    /// One-row value per partition column, already in the table type.
    pub partition_values: &'a [ArrayRef],
    pub output_schema: SchemaRef,
    pub batch_size: usize,
    pub split_idx: usize,
    pub splits_per_file: usize,
}

/// Open one split of an ORC file as a table-schema batch stream.
pub(crate) async fn scan(s: OrcScan<'_>) -> Result<SendableRecordBatchStream, ExecutionError> {
    let path = s.path;
    let err = |msg: String| ExecutionError::InvalidOperation(format!("ORC file '{path}': {msg}"));
    let file = OrcFile::open(s.store, path).await?;
    let file_cols = file.columns();

    if file_cols.len() == ACID_COLUMNS.len()
        && file_cols
            .iter()
            .zip(ACID_COLUMNS)
            .all(|(c, n)| c.name() == n)
    {
        return Err(err(
            "Hive ACID (transactional) ORC files are not supported".to_string()
        ));
    }

    // Table data column index -> file column position.
    let lower = |s: &str| s.to_ascii_lowercase();
    let by_name: std::collections::HashMap<String, usize> = file_cols
        .iter()
        .enumerate()
        .map(|(i, c)| (lower(c.name()), i))
        .collect();
    let positional = !file_cols.is_empty()
        && file_cols.iter().all(|c| is_positional_name(c.name()))
        && !s
            .data_columns
            .iter()
            .any(|c| by_name.contains_key(&lower(&c.name)));
    let file_pos_of = |table_idx: usize| -> Option<usize> {
        if positional {
            (table_idx < file_cols.len()).then_some(table_idx)
        } else {
            by_name
                .get(&lower(&s.data_columns[table_idx].name))
                .copied()
        }
    };

    let n_data = s.data_columns.len();
    let mut file_positions: Vec<usize> = s
        .projection
        .iter()
        .filter(|&&i| i < n_data)
        .filter_map(|&i| file_pos_of(i))
        .collect();
    file_positions.sort_unstable();
    file_positions.dedup();

    let options =
        ArrowSchemaOptions::new().with_timestamp_precision(TimestampPrecision::Microsecond);
    let mut sources = Vec::with_capacity(s.projection.len());
    for &i in s.projection {
        if i >= n_data {
            let value = s
                .partition_values
                .get(i - n_data)
                .ok_or_else(|| err(format!("projection index {i} out of range")))?;
            sources.push(ColumnSource::Constant(value.clone()));
            continue;
        }
        let Some(pos) = file_pos_of(i) else {
            sources.push(ColumnSource::Null);
            continue;
        };
        let col = &s.data_columns[i];
        let file_type = file_cols[pos]
            .data_type()
            .to_arrow_data_type_with_options(options.clone());
        let table_type: ArrowDataType = col.data_type.clone().into();
        let source = ValueSource::checked(&file_type, &table_type, &field_by_name, &can_read_as);
        let source = source.map_err(|_| {
            err(format!(
                "column '{}' has ORC type {} which cannot be read as the table type {}",
                col.name,
                file_cols[pos].data_type(),
                col.data_type
            ))
        })?;
        let rank = file_positions.binary_search(&pos).unwrap_or_default();
        sources.push(match source {
            ValueSource::Value => ColumnSource::File(rank),
            nested => ColumnSource::Nested(rank, nested),
        });
    }

    let batches = file.read_split(
        &file_positions,
        TimestampPrecision::Microsecond,
        s.batch_size,
        s.split_idx,
        s.splits_per_file,
    );
    let (schema, path) = (s.output_schema.clone(), path.to_string());
    let batches =
        batches.map(move |batch| batch.and_then(|b| adapt_batch(&schema, &sources, &path, b)));
    Ok(Box::pin(FileBatchStream::new(s.output_schema, batches)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn widening_rules() {
        use ArrowDataType::*;
        assert!(can_read_as(&Int32, &Int64));
        assert!(can_read_as(&Int8, &Int16));
        assert!(!can_read_as(&Int64, &Int32));
        assert!(can_read_as(&Float32, &Float64));
        assert!(can_read_as(&Int32, &Float64));
        assert!(can_read_as(&Decimal128(10, 2), &Decimal128(12, 2)));
        assert!(!can_read_as(&Utf8, &Int64));
        assert!(!can_read_as(&Float64, &Float32));
        assert!(!can_read_as(&Date32, &Utf8));
    }
}
