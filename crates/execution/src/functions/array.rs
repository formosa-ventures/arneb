//! Functions over arrays.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arneb_common::comparison::CompareOp;
use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray, MapArray,
    StringBuilder, StructArray, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{cast, take, SortOptions};
use arrow::datatypes::{DataType as ArrowDataType, Field, Float32Type, Float64Type};
use arrow::row::{RowConverter, Rows, SortField};

use super::args::{check_arity, int64, invalid};
use super::ScalarFunction;
use crate::expression;

fn array_join() -> Arc<dyn ScalarFunction> {
    Arc::new(ArrayJoin)
}

pub(crate) fn all_array_functions() -> Vec<Arc<dyn ScalarFunction>> {
    use Function as F;
    let mut all: Vec<Arc<dyn ScalarFunction>> = vec![array_join()];
    for function in [
        F::Cardinality,
        F::ElementAt,
        F::Contains,
        F::Position,
        F::Distinct,
        F::Sort,
        F::Max,
        F::Min,
        F::Slice,
        F::Sequence,
        F::MapKeys,
        F::MapValues,
        F::MapEntries,
    ] {
        all.push(Arc::new(function));
    }
    all
}

/// Trino's functions over arrays and maps. The analyzer
/// (`array_functions.rs`) has checked the types of the arguments and
/// converted the second one of `contains`, `array_position` and
/// `element_at(map, key)` to that of the elements or keys.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Function {
    /// `cardinality(array | map)`: the number of elements or entries.
    Cardinality,
    /// `element_at(array, n)`: like a subscript, but a negative `n` counts
    /// from the end and 0 is an error. `element_at(map, key)` is `map[key]`.
    ElementAt,
    /// `contains(array, x)`: NULL when `x` is not found among elements of
    /// which one is NULL.
    Contains,
    /// `array_position(array, x)`: from 1, and 0 when `x` is not there.
    Position,
    /// `array_distinct(array)`: the first of each group of equal elements.
    Distinct,
    /// `array_sort(array)`: ascending, NULLs last.
    Sort,
    /// `array_max(array)`: NULL when an element is NULL or there is none.
    /// NaN counts only when there is nothing else.
    Max,
    Min,
    /// `slice(array, start, length)`: a negative `start` counts from the end.
    Slice,
    /// `sequence(start, stop [, step])`, of integers or dates.
    Sequence,
    MapKeys,
    MapValues,
    /// `map_entries(map)`: the entries as structs of `key` and `value`.
    MapEntries,
}

/// The most elements `sequence` makes, as in Trino.
const MAX_SEQUENCE: i128 = 10_000;

impl ScalarFunction for Function {
    fn name(&self) -> &str {
        match self {
            Function::Cardinality => "CARDINALITY",
            Function::ElementAt => "ELEMENT_AT",
            Function::Contains => "CONTAINS",
            Function::Position => "ARRAY_POSITION",
            Function::Distinct => "ARRAY_DISTINCT",
            Function::Sort => "ARRAY_SORT",
            Function::Max => "ARRAY_MAX",
            Function::Min => "ARRAY_MIN",
            Function::Slice => "SLICE",
            Function::Sequence => "SEQUENCE",
            Function::MapKeys => "MAP_KEYS",
            Function::MapValues => "MAP_VALUES",
            Function::MapEntries => "MAP_ENTRIES",
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        use DataType as T;
        use Function as F;
        let list = |t: &DataType| T::List(Box::new(t.clone()));
        Ok(match (self, arg_types.first().unwrap_or(&T::Null)) {
            (F::Cardinality | F::Position, _) => T::Int64,
            (F::Contains, _) => T::Boolean,
            (F::Sequence, T::Date32) => list(&T::Date32),
            (F::Sequence, _) => list(&T::Int64),
            (_, T::Null) => T::Null,
            (F::ElementAt | F::Max | F::Min, T::List(element)) => (**element).clone(),
            (F::ElementAt, T::Map(_, value)) => (**value).clone(),
            (F::Distinct | F::Sort | F::Slice, array @ T::List(_)) => array.clone(),
            (F::MapKeys, T::Map(key, _)) => list(key),
            (F::MapValues, T::Map(_, value)) => list(value),
            (F::MapEntries, T::Map(key, value)) => list(&T::Struct(vec![
                ("key".to_string(), (**key).clone()),
                ("value".to_string(), (**value).clone()),
            ])),
            (_, other) => return Err(self.wrong_type(other)),
        })
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        use Function as F;
        let (min, max) = match self {
            F::Slice => (3, 3),
            F::Sequence => (2, 3),
            F::ElementAt | F::Contains | F::Position => (2, 2),
            _ => (1, 1),
        };
        check_arity(self.name(), args, min, max)?;
        if *self == F::Sequence {
            return sequence(args);
        }
        let array = &args[0];
        if array.data_type().is_null() {
            let result = self.return_type(&[DataType::Null])?;
            return Ok(new_null_array(&result.into(), array.len()));
        }
        if let Some(map) = array.as_map_opt() {
            return self.evaluate_map(map, args);
        }
        let Some(list) = array.as_list_opt::<i32>() else {
            return Err(self.wrong_type(array.data_type()));
        };
        match self {
            F::Cardinality => Ok(lengths(list.offsets(), list.nulls())),
            F::ElementAt => element_at(list, &int64(&args[1], "element_at")?),
            F::Contains => contains(list, &args[1]),
            F::Position => position(list, &args[1]),
            F::Distinct => distinct(list),
            F::Sort => sort(list),
            F::Max => extreme(list, Ordering::Greater),
            F::Min => extreme(list, Ordering::Less),
            F::Slice => slice(list, &int64(&args[1], "slice")?, &int64(&args[2], "slice")?),
            _ => Err(self.wrong_type(array.data_type())),
        }
    }
}

impl Function {
    fn wrong_type(&self, found: impl std::fmt::Display) -> ExecutionError {
        invalid(format!(
            "{} does not take a value of type {found}",
            self.name().to_lowercase()
        ))
    }

    fn evaluate_map(&self, map: &MapArray, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let part: ArrayRef = match self {
            Function::Cardinality => return Ok(lengths(map.offsets(), map.nulls())),
            Function::ElementAt => return expression::map_element(map, &args[1]),
            Function::MapKeys => map.keys().clone(),
            Function::MapValues => map.values().clone(),
            Function::MapEntries => {
                let field = |name: &str, column: &ArrayRef| {
                    Field::new(name, column.data_type().clone(), true)
                };
                Arc::new(StructArray::try_new(
                    vec![field("key", map.keys()), field("value", map.values())].into(),
                    vec![map.keys().clone(), map.values().clone()],
                    None,
                )?)
            }
            _ => return Err(self.wrong_type(args[0].data_type())),
        };
        new_list(map.offsets().clone(), part, map.nulls().cloned())
    }
}

fn new_list(
    offsets: OffsetBuffer<i32>,
    values: ArrayRef,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef, ExecutionError> {
    let field = Field::new("item", values.data_type().clone(), true);
    Ok(Arc::new(ListArray::try_new(
        Arc::new(field),
        offsets,
        values,
        nulls,
    )?))
}

/// The rows of `list` with other elements: for each row, `pick` appends the
/// positions of its elements in `list.values()`.
fn picked(
    list: &ListArray,
    nulls: Option<NullBuffer>,
    mut pick: impl FnMut(usize, Range<usize>, &mut Vec<u32>) -> Result<(), ExecutionError>,
) -> Result<ArrayRef, ExecutionError> {
    let mut positions = Vec::new();
    let mut offsets = Vec::with_capacity(list.len() + 1);
    offsets.push(0);
    for row in 0..list.len() {
        if nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row)) {
            pick(row, elements_of(list, row), &mut positions)?;
        }
        offsets.push(positions.len() as i32);
    }
    let values = take(list.values(), &UInt32Array::from(positions), None)?;
    new_list(OffsetBuffer::new(offsets.into()), values, nulls)
}

/// Where the elements of a row are in `list.values()`.
fn elements_of(list: &ListArray, row: usize) -> Range<usize> {
    let offsets = list.value_offsets();
    offsets[row] as usize..offsets[row + 1] as usize
}

fn lengths(offsets: &OffsetBuffer<i32>, nulls: Option<&NullBuffer>) -> ArrayRef {
    let lengths = offsets.lengths().map(|n| n as i64);
    Arc::new(Int64Array::new(lengths.collect(), nulls.cloned()))
}

fn starts_at_one() -> ExecutionError {
    invalid("SQL array indices start at 1")
}

fn element_at(list: &ListArray, index: &Int64Array) -> Result<ArrayRef, ExecutionError> {
    let positions = (0..list.len())
        .map(|row| {
            if list.is_null(row) || index.is_null(row) {
                return Ok(None);
            }
            let elements = elements_of(list, row);
            let index = index.value(row);
            if index == 0 {
                return Err(starts_at_one());
            }
            let offset = usize::try_from(index.unsigned_abs()).unwrap_or(usize::MAX);
            Ok(if offset > elements.len() {
                None
            } else if index > 0 {
                Some((elements.start + offset - 1) as u32)
            } else {
                Some((elements.end - offset) as u32)
            })
        })
        .collect::<Result<UInt32Array, ExecutionError>>()?;
    Ok(take(list.values(), &positions, None)?)
}

/// Whether each element of `list.values()` equals the value of its row; NULL
/// where either is. Elements of no row are arbitrary.
fn equal_elements(list: &ListArray, value: &ArrayRef) -> Result<BooleanArray, ExecutionError> {
    let elements = list.values();
    let mut owner = vec![0u32; elements.len()];
    for row in 0..list.len() {
        owner[elements_of(list, row)].fill(row as u32);
    }
    let wanted = take(value, &UInt32Array::from(owner), None)?;
    let wanted = if wanted.data_type() == elements.data_type() {
        wanted
    } else {
        cast(&wanted, elements.data_type())?
    };
    if !elements.data_type().is_nested() {
        return expression::compare_op(elements, &wanted, CompareOp::Eq);
    }
    let converter = row_converter(elements)?;
    let left = converter.convert_columns(&[one_form_of_floats(elements)?])?;
    let right = converter.convert_columns(&[one_form_of_floats(&wanted)?])?;
    let equal = left.iter().zip(right.iter()).map(|(l, r)| l == r);
    Ok(BooleanArray::new(
        equal.collect(),
        NullBuffer::union(elements.nulls(), wanted.nulls()),
    ))
}

fn contains(list: &ListArray, value: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let equal = equal_elements(list, value)?;
    let value_nulls = value.logical_nulls();
    let found: BooleanArray = (0..list.len())
        .map(|row| {
            let no_value = value_nulls.as_ref().is_some_and(|nulls| nulls.is_null(row));
            if list.is_null(row) || no_value {
                return None;
            }
            let mut elements = elements_of(list, row);
            if elements
                .clone()
                .any(|i| equal.is_valid(i) && equal.value(i))
            {
                Some(true)
            } else if elements.any(|i| equal.is_null(i)) {
                None
            } else {
                Some(false)
            }
        })
        .collect();
    Ok(Arc::new(found))
}

fn position(list: &ListArray, value: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let equal = equal_elements(list, value)?;
    let value_nulls = value.logical_nulls();
    let positions: Int64Array = (0..list.len())
        .map(|row| {
            let no_value = value_nulls.as_ref().is_some_and(|nulls| nulls.is_null(row));
            if list.is_null(row) || no_value {
                return None;
            }
            let found = elements_of(list, row).position(|i| equal.is_valid(i) && equal.value(i));
            Some(found.map_or(0, |i| i as i64 + 1))
        })
        .collect();
    Ok(Arc::new(positions))
}

/// Compares values of the type of `values` byte by byte: ascending, NULLs
/// last, NaN above all numbers.
fn row_converter(values: &ArrayRef) -> Result<RowConverter, ExecutionError> {
    let options = SortOptions {
        descending: false,
        nulls_first: false,
    };
    Ok(RowConverter::new(vec![SortField::new_with_options(
        values.data_type().clone(),
        options,
    )])?)
}

/// `values` with one NaN and one zero, so that equal ones have equal bytes.
fn one_form_of_floats(values: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    Ok(match values.data_type() {
        ArrowDataType::Float32 => {
            let one_form = |v: f32| if v.is_nan() { f32::NAN } else { v + 0.0 };
            let values = values.as_primitive::<Float32Type>();
            Arc::new(values.unary::<_, Float32Type>(one_form))
        }
        ArrowDataType::Float64 => {
            let one_form = |v: f64| if v.is_nan() { f64::NAN } else { v + 0.0 };
            let values = values.as_primitive::<Float64Type>();
            Arc::new(values.unary::<_, Float64Type>(one_form))
        }
        ArrowDataType::List(field) => {
            let list = values.as_list::<i32>();
            Arc::new(ListArray::try_new(
                field.clone(),
                list.offsets().clone(),
                one_form_of_floats(list.values())?,
                list.nulls().cloned(),
            )?)
        }
        ArrowDataType::Struct(fields) => {
            let row = values.as_struct();
            let columns = row.columns().iter().map(one_form_of_floats);
            Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns.collect::<Result<_, _>>()?,
                row.nulls().cloned(),
                row.len(),
            )?)
        }
        _ => values.clone(),
    })
}

fn rows_of(values: &ArrayRef) -> Result<Rows, ExecutionError> {
    let converter = row_converter(values)?;
    Ok(converter.convert_columns(&[one_form_of_floats(values)?])?)
}

fn distinct(list: &ListArray) -> Result<ArrayRef, ExecutionError> {
    let rows = rows_of(list.values())?;
    let mut seen = HashSet::new();
    picked(list, list.nulls().cloned(), |_, elements, out| {
        seen.clear();
        out.extend(
            elements
                .filter(|&i| seen.insert(rows.row(i)))
                .map(|i| i as u32),
        );
        Ok(())
    })
}

fn sort(list: &ListArray) -> Result<ArrayRef, ExecutionError> {
    let rows = rows_of(list.values())?;
    picked(list, list.nulls().cloned(), |_, elements, out| {
        let first = out.len();
        out.extend(elements.map(|i| i as u32));
        out[first..].sort_by(|&a, &b| rows.row(a as usize).cmp(&rows.row(b as usize)));
        Ok(())
    })
}

/// The element of each row that compares as `wanted` with all others.
fn extreme(list: &ListArray, wanted: Ordering) -> Result<ArrayRef, ExecutionError> {
    let values = list.values();
    let rows = rows_of(values)?;
    let is_nan: Option<BooleanArray> = match values.data_type() {
        ArrowDataType::Float32 => Some(BooleanArray::from_unary(
            values.as_primitive::<Float32Type>(),
            f32::is_nan,
        )),
        ArrowDataType::Float64 => Some(BooleanArray::from_unary(
            values.as_primitive::<Float64Type>(),
            f64::is_nan,
        )),
        _ => None,
    };
    let is_nan = |i: usize| is_nan.as_ref().is_some_and(|nan| nan.value(i));
    let nulls = values.logical_nulls();
    let positions: UInt32Array = (0..list.len())
        .map(|row| {
            let mut elements = elements_of(list, row);
            if list.is_null(row)
                || nulls
                    .as_ref()
                    .is_some_and(|nulls| elements.clone().any(|i| nulls.is_null(i)))
            {
                return None;
            }
            let mut best = elements.next()?;
            for i in elements {
                if is_nan(i) {
                    continue;
                }
                if is_nan(best) || rows.row(i).cmp(&rows.row(best)) == wanted {
                    best = i;
                }
            }
            Some(best as u32)
        })
        .collect();
    Ok(take(values, &positions, None)?)
}

fn slice(
    list: &ListArray,
    start: &Int64Array,
    length: &Int64Array,
) -> Result<ArrayRef, ExecutionError> {
    let nulls = NullBuffer::union(
        NullBuffer::union(list.nulls(), start.nulls()).as_ref(),
        length.nulls(),
    );
    picked(list, nulls, |row, elements, out| {
        let (start, length) = (start.value(row), length.value(row));
        if start == 0 {
            return Err(starts_at_one());
        }
        let length = usize::try_from(length)
            .map_err(|_| invalid("length must be greater than or equal to 0"))?;
        let offset = usize::try_from(start.unsigned_abs()).unwrap_or(usize::MAX);
        let first = if start > 0 {
            offset - 1
        } else if offset <= elements.len() {
            elements.len() - offset
        } else {
            // Before the first element, where Trino gives nothing.
            return Ok(());
        };
        out.extend(elements.skip(first).take(length).map(|i| i as u32));
        Ok(())
    })
}

fn sequence(args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
    let dates = args
        .iter()
        .any(|arg| arg.data_type() == &ArrowDataType::Date32);
    let numbers = |arg: &ArrayRef| {
        if arg.data_type() == &ArrowDataType::Date32 {
            int64(&cast(arg, &ArrowDataType::Int32)?, "sequence")
        } else {
            int64(arg, "sequence")
        }
    };
    let (start, stop) = (numbers(&args[0])?, numbers(&args[1])?);
    let step = args.get(2).map(numbers).transpose()?;
    let nulls = NullBuffer::union(
        NullBuffer::union(start.nulls(), stop.nulls()).as_ref(),
        step.as_ref().and_then(|step| step.nulls()),
    );
    let mut values: Vec<i64> = Vec::new();
    let mut offsets = vec![0];
    for row in 0..start.len() {
        if nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row)) {
            let (start, stop) = (start.value(row), stop.value(row));
            let step = match &step {
                Some(step) => step.value(row),
                None if start <= stop => 1,
                None => -1,
            };
            if step == 0 {
                return Err(invalid("step must not be zero"));
            }
            if start != stop && (start < stop) != (step > 0) {
                return Err(invalid(
                    "sequence stop value should be greater than or equal to start value if step \
                     is greater than zero otherwise stop should be less than or equal to start",
                ));
            }
            let count = (i128::from(stop) - i128::from(start)) / i128::from(step) + 1;
            if count > MAX_SEQUENCE {
                return Err(invalid(format!(
                    "result of sequence function must not have more than {MAX_SEQUENCE} entries"
                )));
            }
            values.extend((0..count as i64).map(|k| start + k * step));
        }
        let end = i32::try_from(values.len())
            .map_err(|_| invalid("sequence makes too many elements in one batch"))?;
        offsets.push(end);
    }
    let values: ArrayRef = Arc::new(Int64Array::from(values));
    let values = if dates {
        cast(
            &cast(&values, &ArrowDataType::Int32)?,
            &ArrowDataType::Date32,
        )?
    } else {
        values
    };
    new_list(OffsetBuffer::new(offsets.into()), values, nulls)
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
