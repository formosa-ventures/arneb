//! What the path of a partition says about the rows in it.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef, AsArray, StringArray};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::DataType as ArrowDataType;
use percent_encoding::percent_decode_str;

use arneb_common::types::DataType;
use arneb_execution::{ConstantColumns, ScanContext};

use crate::config::TableConfig;
use crate::schema::HudiColumn;

/// The value in the path for NULL, and for an empty string.
const NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// The values in `partition`, a path in the table, of its partition fields.
/// `None` if they cannot be told apart.
pub(crate) fn values(config: &TableConfig, partition: &str) -> Option<Vec<String>> {
    let fields = &config.partition_fields;
    let segments: Vec<&str> = match fields.len() {
        0 => return Some(Vec::new()),
        // The only value may have slashes in it.
        1 => vec![partition],
        _ => partition.split('/').collect(),
    };
    if segments.len() != fields.len() {
        return None;
    }
    let values = segments.into_iter().zip(fields).map(|(segment, field)| {
        let value = match config.hive_style {
            true => segment.strip_prefix(&field.name)?.strip_prefix('=')?,
            false => segment,
        };
        if !config.url_encoded {
            return Some(value.to_string());
        }
        let decoded = percent_decode_str(value).decode_utf8().ok()?;
        Some(decoded.into_owned())
    });
    values.collect()
}

/// `value` as one row of the type `data_type`.
pub(crate) fn constant(value: &str, data_type: &DataType) -> Result<ArrayRef, String> {
    let data_type = ArrowDataType::from(data_type.clone());
    if value == NULL_PARTITION {
        return Ok(new_null_array(&data_type, 1));
    }
    let text: ArrayRef = Arc::new(StringArray::from(vec![value]));
    strict_cast(&text, &data_type)
}

fn strict_cast(array: &ArrayRef, to: &ArrowDataType) -> Result<ArrayRef, String> {
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(array, to, &strict).map_err(|e| e.to_string())
}

/// Whether no row of `partition` passes the filters and dynamic filter
/// domains of `ctx`.
pub(crate) fn rule_out(
    config: &TableConfig,
    columns: &[HudiColumn],
    partition: &str,
    ctx: &ScanContext,
) -> bool {
    if ctx.filters.is_empty()
        && ctx.skip_filters.is_empty()
        && ctx.dynamic_filter_domains.is_empty()
    {
        return false;
    }
    let Some(values) = values(config, partition) else {
        return false;
    };
    let mut known = BTreeMap::new();
    for (field, value) in config.partition_fields.iter().zip(&values) {
        let Some(i) = columns.iter().position(|c| c.info.name == field.name) else {
            continue;
        };
        let column = &columns[i];
        let value = match column.in_path {
            Some(_) => constant(value, &column.info.data_type).ok(),
            None if field.plain => written_value(config, value, &column.info.data_type),
            None => None,
        };
        if let Some(value) = value {
            known.insert(i, value);
        }
    }
    !known.is_empty() && ConstantColumns::at(known).is_some_and(|known| known.rule_out(ctx))
}

/// The value that the rows of a partition have in their files, if the path
/// leaves no doubt about it.
fn written_value(config: &TableConfig, value: &str, data_type: &DataType) -> Option<ArrayRef> {
    match data_type {
        // NULL or an empty string, or a day that was made directories of.
        DataType::Utf8 if value == NULL_PARTITION => return None,
        DataType::Utf8 if value.contains('/') && !config.url_encoded => return None,
        DataType::Utf8 | DataType::Int32 | DataType::Int64 => {}
        DataType::Boolean | DataType::Date32 => {}
        // Others have been written in several ways.
        _ => return None,
    }
    let constant = constant(value, data_type).ok()?;
    if value != NULL_PARTITION {
        // Not one that was only understood.
        let text = strict_cast(&constant, &ArrowDataType::Utf8).ok()?;
        if text.as_string::<i32>().value(0) != value {
            return None;
        }
    }
    Some(constant)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;

    fn config(more: &str) -> TableConfig {
        TableConfig::parse(&format!(
            "hoodie.table.version=6\nhoodie.table.keygenerator.type=COMPLEX\n{more}"
        ))
        .unwrap()
    }

    #[test]
    fn paths_are_taken_apart() {
        let one = "hoodie.table.partition.fields=p\n";
        let two = "hoodie.table.partition.fields=p,q\n";
        let hive = "hoodie.datasource.write.hive_style_partitioning=true\n";
        let encoded = "hoodie.datasource.write.partitionpath.urlencode=true\n";
        let of = |more: &[&str], path: &str| values(&config(&more.concat()), path);
        let found = |v: &[&str]| Some(v.iter().map(|v| v.to_string()).collect::<Vec<_>>());
        assert_eq!(of(&[], ""), found(&[]));
        assert_eq!(of(&[one], "a/b"), found(&["a/b"]));
        assert_eq!(of(&[one, hive], "p=a=b"), found(&["a=b"]));
        assert_eq!(of(&[one, hive], "a"), None);
        assert_eq!(of(&[two], "a/b"), found(&["a", "b"]));
        assert_eq!(of(&[two], "a/b/c"), None);
        assert_eq!(
            of(&[two, hive, encoded], "p=a%2Fb/q=%25"),
            found(&["a/b", "%"])
        );
        assert_eq!(of(&[one], "a%2Fb"), found(&["a%2Fb"]));
    }

    #[test]
    fn only_values_without_doubt_are_used() {
        let config = config("hoodie.table.partition.fields=p");
        let known = |value: &str, data_type: DataType| {
            written_value(&config, value, &data_type).map(|v| v.is_valid(0))
        };
        assert_eq!(known("2024-01-02", DataType::Date32), Some(true));
        assert_eq!(known("19724", DataType::Date32), None);
        assert_eq!(known("2024-1-2", DataType::Date32), None);
        assert_eq!(known(NULL_PARTITION, DataType::Date32), Some(false));
        assert_eq!(known("5", DataType::Int32), Some(true));
        assert_eq!(known("05", DataType::Int32), None);
        assert_eq!(known("true", DataType::Boolean), Some(true));
        assert_eq!(known("a", DataType::Utf8), Some(true));
        assert_eq!(known("2024/01/02", DataType::Utf8), None);
        assert_eq!(known(NULL_PARTITION, DataType::Utf8), None);
        assert_eq!(known("1.5", DataType::Float64), None);
    }
}
