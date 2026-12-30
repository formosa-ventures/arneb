//! Functions over arrays.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::{new_null_array, Array, ArrayRef, AsArray, ListArray, StringBuilder};
use arrow::datatypes::{DataType as ArrowDataType, Field};

use super::args::check_arity;
use super::ScalarFunction;

pub(crate) fn array_join() -> Arc<dyn ScalarFunction> {
    Arc::new(ArrayJoin)
}

/// `map_keys(map)`: the keys, in the order of `map_values(map)`.
pub(crate) fn map_keys() -> Arc<dyn ScalarFunction> {
    Arc::new(MapPart { values: false })
}

/// `map_values(map)`.
pub(crate) fn map_values() -> Arc<dyn ScalarFunction> {
    Arc::new(MapPart { values: true })
}

#[derive(Debug)]
struct MapPart {
    values: bool,
}

impl ScalarFunction for MapPart {
    fn name(&self) -> &str {
        if self.values {
            "MAP_VALUES"
        } else {
            "MAP_KEYS"
        }
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        match arg_types {
            [DataType::Map(key, value)] => Ok(DataType::List(if self.values {
                value.clone()
            } else {
                key.clone()
            })),
            [DataType::Null] => Ok(DataType::Null),
            _ => Err(ExecutionError::InvalidOperation(format!(
                "{} takes a map",
                self.name().to_lowercase()
            ))),
        }
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 1)?;
        if args[0].data_type().is_null() {
            return Ok(args[0].clone());
        }
        let Some(map) = args[0].as_map_opt() else {
            return Err(ExecutionError::InvalidOperation(format!(
                "{} takes a map, got {}",
                self.name().to_lowercase(),
                args[0].data_type()
            )));
        };
        let part = if self.values {
            map.values()
        } else {
            map.keys()
        };
        Ok(Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(part.data_type().clone(), true)),
            map.offsets().clone(),
            part.clone(),
            map.nulls().cloned(),
        )?))
    }
}

/// `array_join(array, delimiter [, null_text])`: the elements as one string.
/// NULL elements are left out, or written as `null_text` when it is given.
#[derive(Debug)]
struct ArrayJoin;

impl ScalarFunction for ArrayJoin {
    fn name(&self) -> &str {
        "ARRAY_JOIN"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("ARRAY_JOIN", args, 2, 3)?;
        let rows = args[0].len();
        if args[0].data_type().is_null() {
            return Ok(new_null_array(&ArrowDataType::Utf8, rows));
        }
        let text = ArrowDataType::List(Arc::new(Field::new_list_field(ArrowDataType::Utf8, true)));
        let lists = arrow::compute::cast(&args[0], &text)?;
        let lists = lists.as_list::<i32>();
        let elements = lists.values().as_string::<i32>();
        let texts = args[1..]
            .iter()
            .map(|arg| arrow::compute::cast(arg, &ArrowDataType::Utf8))
            .collect::<Result<Vec<_>, _>>()?;
        let texts: Vec<_> = texts.iter().map(|arg| arg.as_string::<i32>()).collect();

        let mut out = StringBuilder::new();
        let mut joined = String::new();
        for row in 0..rows {
            if lists.is_null(row) || texts.iter().any(|arg| arg.is_null(row)) {
                out.append_null();
                continue;
            }
            let delimiter = texts[0].value(row);
            let null_text = texts.get(1).map(|arg| arg.value(row));
            let offsets = lists.value_offsets();
            let range = offsets[row] as usize..offsets[row + 1] as usize;
            joined.clear();
            let mut first = true;
            for element in range {
                let element = elements
                    .is_valid(element)
                    .then(|| elements.value(element))
                    .or(null_text);
                let Some(element) = element else { continue };
                if !first {
                    joined.push_str(delimiter);
                }
                first = false;
                joined.push_str(element);
            }
            out.append_value(&joined);
        }
        Ok(Arc::new(out.finish()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ListBuilder, StringArray};

    #[test]
    fn joins_elements_and_leaves_out_nulls() {
        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.append_value([Some("a"), None, Some(""), Some("b")]);
        lists.append_null();
        lists.append_value([None::<&str>]);
        lists.append_value(Vec::<Option<&str>>::new());
        lists.append_value([Some("z")]);
        // Sliced, so that the offsets do not start at 0.
        let lists: ArrayRef = Arc::new(lists.finish());
        let text = |v: &str, n| -> ArrayRef { Arc::new(StringArray::from(vec![v; n])) };
        let join = |args: &[ArrayRef]| {
            let out = ArrayJoin.evaluate(args).unwrap();
            let out = out.as_string::<i32>();
            out.iter()
                .map(|v| v.map(str::to_string))
                .collect::<Vec<_>>()
        };
        let some = |v: &str| Some(v.to_string());
        assert_eq!(
            join(&[lists.clone(), text(",", 5)]),
            [some("a,,b"), None, some(""), some(""), some("z")]
        );
        assert_eq!(
            join(&[lists.slice(2, 3), text(",", 3), text("?", 3)]),
            [some("?"), some(""), some("z")]
        );
    }
}
