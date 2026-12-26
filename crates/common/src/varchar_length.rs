//! The length of `VARCHAR(n)` in a cast, by Trino's rules.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, ListArray, StringArray};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::DataType as ArrowDataType;

use crate::types::DataType;

/// Applies the length of the cast target `target` to `cast`, the values of
/// type `source` already cast to `target`'s Arrow type. A string keeps its
/// first `n` characters; the text of any other value has to fit, or the
/// error is the message to report. The elements of `VARCHAR(n)[]` follow the
/// same rules, and a target without a length returns `cast` as it is.
pub fn apply_varchar_length(
    source: &ArrowDataType,
    cast: ArrayRef,
    target: &DataType,
) -> Result<ArrayRef, String> {
    match target {
        DataType::Varchar(length) => {
            let strings = cast.as_string::<i32>();
            let limit = *length as usize;
            // No value has more characters than bytes.
            if strings.offsets().lengths().all(|bytes| bytes <= limit) {
                return Ok(cast);
            }
            if is_string(source) {
                let cut: StringArray = strings
                    .iter()
                    .map(|v| v.map(|s| first_characters(s, limit)))
                    .collect();
                return Ok(Arc::new(cut));
            }
            match strings
                .iter()
                .flatten()
                .find(|s| first_characters(s, limit).len() < s.len())
            {
                Some(value) => Err(format!(
                    "Value {value} cannot be represented as varchar({length})"
                )),
                None => Ok(cast),
            }
        }
        DataType::List(element) if element.cast_result_type() != **element => {
            let ArrowDataType::List(field) = cast.data_type() else {
                return Ok(cast);
            };
            let source = match source {
                ArrowDataType::List(f)
                | ArrowDataType::LargeList(f)
                | ArrowDataType::FixedSizeList(f, _) => f.data_type(),
                // The text of an array: its elements are strings.
                other => other,
            };
            let list = cast.as_list::<i32>();
            // A slice shares its values with rows outside it, which must
            // not fail this one.
            let offsets = list.value_offsets();
            let (first, last) = (offsets[0], offsets[list.len()]);
            let values = list.values().slice(first as usize, (last - first) as usize);
            Ok(Arc::new(ListArray::new(
                Arc::clone(field),
                OffsetBuffer::new(offsets.iter().map(|o| o - first).collect()),
                apply_varchar_length(source, values, element)?,
                list.nulls().cloned(),
            )))
        }
        _ => Ok(cast),
    }
}

fn first_characters(value: &str, length: usize) -> &str {
    value
        .char_indices()
        .nth(length)
        .map_or(value, |(end, _)| &value[..end])
}

fn is_string(source: &ArrowDataType) -> bool {
    match source {
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => true,
        ArrowDataType::Dictionary(_, values) => is_string(values),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, Int32Builder, ListBuilder};
    use arrow::compute::cast;

    fn apply(source: ArrayRef, target: DataType) -> Result<ArrayRef, String> {
        let text = cast(&source, &target.clone().into()).unwrap();
        apply_varchar_length(source.data_type(), text, &target)
    }

    fn strings(array: &dyn Array) -> Vec<Option<&str>> {
        array.as_string::<i32>().iter().collect()
    }

    #[test]
    fn a_string_is_cut_and_a_number_has_to_fit() {
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("é中xy"), None, Some("a")]));
        let dictionary = ArrowDataType::Dictionary(
            Box::new(ArrowDataType::Int32),
            Box::new(ArrowDataType::Utf8),
        );
        for source in [cast(&text, &dictionary).unwrap(), text] {
            let cut = apply(source, DataType::Varchar(2)).unwrap();
            assert_eq!(strings(&cut), [Some("é中"), None, Some("a")]);
        }

        let numbers: ArrayRef = Arc::new(Int32Array::from(vec![Some(-12), None, Some(1234)]));
        assert_eq!(
            apply(numbers.clone(), DataType::Varchar(3)).unwrap_err(),
            "Value 1234 cannot be represented as varchar(3)"
        );
        let fits = apply(numbers, DataType::Varchar(4)).unwrap();
        assert_eq!(strings(&fits), [Some("-12"), None, Some("1234")]);
    }

    #[test]
    fn the_elements_of_an_array_follow_the_same_rules() {
        let mut lists = ListBuilder::new(Int32Builder::new());
        lists.append_value([Some(1234)]);
        lists.append_value([Some(12), None]);
        lists.append_null();
        let lists: ArrayRef = Arc::new(lists.finish());
        let target = DataType::List(Box::new(DataType::Varchar(3)));
        assert!(apply(lists.clone(), target.clone()).is_err());
        // The row that does not fit is outside this slice.
        let rest = apply(lists.slice(1, 2), target).unwrap();
        let rest = rest.as_list::<i32>();
        assert_eq!(strings(&rest.value(0)), [Some("12"), None]);
        assert!(rest.is_null(1));
    }
}
