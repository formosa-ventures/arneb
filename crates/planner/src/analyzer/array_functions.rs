//! Checks and converts the arguments of the array and map functions, whose
//! types follow from each other: `contains(array(double), 1)` compares
//! doubles, and `element_at(map, key)` takes a key of the map's type.

use arneb_common::error::PlanError;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_sql_parser::Span;

use super::type_coercion::{coerce_map_key, unify_array_contains, CoercionContext};
use super::{json, plan_expr_type};
use crate::plan::PlanExpr;

/// What a function takes as its first argument.
#[derive(Clone, Copy, PartialEq)]
enum Takes {
    Array,
    Map,
    ArrayOrMap,
}

impl Takes {
    fn accepts(self, t: &DataType) -> bool {
        match t {
            DataType::Null => true,
            DataType::List(_) => self != Takes::Map,
            DataType::Map(..) => self != Takes::Array,
            _ => false,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Takes::Array => "an array",
            Takes::Map => "a map",
            Takes::ArrayOrMap => "an array or a map",
        }
    }
}

/// What a function does with the elements, which not every type allows.
#[derive(Clone, Copy, PartialEq)]
enum Elements {
    Any,
    Compared,
    Ordered,
}

fn error(message: String, span: Option<Span>) -> PlanError {
    PlanError::InvalidExpression {
        message,
        location: span.map(|s| s.start),
    }
}

fn contains_json(t: &DataType) -> bool {
    match t {
        DataType::Json => true,
        DataType::List(element) => contains_json(element),
        DataType::Struct(fields) => fields.iter().any(|(_, t)| contains_json(t)),
        DataType::Map(key, value) => contains_json(key) || contains_json(value),
        _ => false,
    }
}

/// The arguments of a call of `name`, converted where it is a function over
/// arrays or maps. Those of any other function are returned as they are.
#[inline(never)]
pub(super) fn coerce_arguments(
    name: &str,
    mut args: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    span: Option<Span>,
    ctx: &mut CoercionContext<'_>,
) -> Result<Vec<PlanExpr>, PlanError> {
    use Elements as E;
    use Takes as T;
    let upper = name.to_ascii_uppercase();
    let (takes, count, elements) = match upper.as_str() {
        "CARDINALITY" => (T::ArrayOrMap, 1, E::Any),
        "ELEMENT_AT" => (T::ArrayOrMap, 2, E::Any),
        "MAP_KEYS" | "MAP_VALUES" | "MAP_ENTRIES" => (T::Map, 1, E::Any),
        "SLICE" => (T::Array, 3, E::Any),
        "CONTAINS" | "ARRAY_POSITION" => (T::Array, 2, E::Compared),
        "ARRAY_DISTINCT" => (T::Array, 1, E::Compared),
        "ARRAY_SORT" | "ARRAY_MAX" | "ARRAY_MIN" => (T::Array, 1, E::Ordered),
        "SEQUENCE" => {
            check_sequence(&args, schema, span)?;
            return Ok(args);
        }
        _ => return Ok(args),
    };
    let function = name.to_ascii_lowercase();
    if args.len() != count {
        return Err(error(
            format!("{function} takes {count} argument(s), got {}", args.len()),
            span,
        ));
    }
    let first = plan_expr_type(&args[0], schema);
    if let Some(t) = first.as_ref().filter(|t| !takes.accepts(t)) {
        return Err(error(
            format!("{function} takes {}, not {t}", takes.name()),
            span,
        ));
    }
    if let (Some(DataType::List(element)), true) = (&first, elements != E::Any) {
        if element.contains_map() || contains_json(element) {
            let does = match elements {
                E::Ordered => "order",
                _ => "compare",
            };
            return Err(error(
                format!("{function} cannot {does} elements of type {element}"),
                span,
            ));
        }
    }
    match upper.as_str() {
        "CONTAINS" | "ARRAY_POSITION" => {
            let value = args.pop().expect("two arguments");
            let array = args.pop().expect("two arguments");
            let location = span.map(|s| s.start);
            let (value, array) = unify_array_contains(value, array, schema, location, ctx)?;
            Ok(vec![array, value])
        }
        "ELEMENT_AT" => {
            if let Some(DataType::Map(key, _)) = &first {
                let index = args.pop().expect("two arguments");
                args.push(coerce_map_key(index, key, schema, ctx)?);
            } else {
                check_integers(&function, &args[1..], schema, span)?;
            }
            Ok(args)
        }
        "SLICE" => {
            check_integers(&function, &args[1..], schema, span)?;
            Ok(args)
        }
        _ => Ok(args),
    }
}

fn is_integer(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Null | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn check_integers(
    function: &str,
    args: &[PlanExpr],
    schema: &[ColumnInfo],
    span: Option<Span>,
) -> Result<(), PlanError> {
    match args
        .iter()
        .filter_map(|arg| plan_expr_type(arg, schema))
        .find(|t| !is_integer(t))
    {
        Some(t) => Err(error(
            format!("{function} takes an integer here, not {t}"),
            span,
        )),
        None => Ok(()),
    }
}

/// `sequence(integer, integer [, step])` or `sequence(date, date)`.
fn check_sequence(
    args: &[PlanExpr],
    schema: &[ColumnInfo],
    span: Option<Span>,
) -> Result<(), PlanError> {
    let types: Vec<DataType> = args
        .iter()
        .filter_map(|arg| plan_expr_type(arg, schema))
        .collect();
    let dates = types.contains(&DataType::Date32);
    let fits = |t: &DataType| {
        if dates {
            matches!(t, DataType::Date32 | DataType::Null)
        } else {
            is_integer(t)
        }
    };
    let count = if dates { 2..=2 } else { 2..=3 };
    if count.contains(&args.len()) && types.iter().all(fits) {
        return Ok(());
    }
    Err(error(
        "sequence takes two integers and an optional step, or two dates".to_string(),
        span,
    ))
}

/// The result type of an array or map function over a first argument of type
/// `arg`; `None` for any other function. NULL for an untyped argument.
pub(super) fn return_type(name: &str, arg: Option<DataType>) -> Option<DataType> {
    use DataType as T;
    let list = |t: DataType| T::List(Box::new(t));
    let arg = arg.unwrap_or(T::Null);
    Some(match (name, arg) {
        ("CARDINALITY" | "ARRAY_POSITION", _) => T::Int64,
        ("CONTAINS", _) => T::Boolean,
        ("SEQUENCE", T::Date32) => list(T::Date32),
        ("SEQUENCE", _) => list(T::Int64),
        ("ELEMENT_AT" | "ARRAY_MAX" | "ARRAY_MIN", T::List(element)) => *element,
        ("ELEMENT_AT", T::Map(_, value)) => *value,
        ("ARRAY_DISTINCT" | "ARRAY_SORT" | "SLICE", array @ T::List(_)) => array,
        ("MAP_KEYS", T::Map(key, _)) => T::List(key),
        ("MAP_VALUES", T::Map(_, value)) => T::List(value),
        ("MAP_ENTRIES", T::Map(key, value)) => list(T::Struct(vec![
            ("key".to_string(), *key),
            ("value".to_string(), *value),
        ])),
        (
            "ELEMENT_AT" | "ARRAY_MAX" | "ARRAY_MIN" | "ARRAY_DISTINCT" | "ARRAY_SORT" | "SLICE"
            | "MAP_KEYS" | "MAP_VALUES" | "MAP_ENTRIES",
            _,
        ) => T::Null,
        _ => return None,
    })
}

/// `CAST(expr AS JSON)`. JSON is stored as text, so the call says which
/// strings inside an array, map or struct are JSON already.
///
/// Text is refused: Trino makes a JSON string of it, PostgreSQL parses it.
#[inline(never)]
pub(super) fn cast_to_json(
    expr: PlanExpr,
    schema: &[ColumnInfo],
    span: Option<Span>,
) -> Result<PlanExpr, PlanError> {
    let from = plan_expr_type(&expr, schema);
    let from = match &from {
        Some(DataType::Null) => {
            return Ok(PlanExpr::Cast {
                expr: Box::new(expr),
                data_type: DataType::Json,
                span,
            })
        }
        None if !matches!(expr, PlanExpr::Parameter { .. }) => {
            return Err(error(
                "cannot determine the type of the value to cast to json".to_string(),
                span,
            ))
        }
        None | Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Varchar(_)) => {
            return Err(error(
                "cannot cast text to json: use json_parse to read JSON text".to_string(),
                span,
            ))
        }
        Some(from) => from,
    };
    if let Some(t) = without_json_form(from) {
        return Err(error(
            if t == from {
                format!("cannot cast {from} to json")
            } else {
                format!("cannot cast {from} to json: {t} has no JSON form there")
            },
            span,
        ));
    }
    let shape = serde_json::to_string(from).expect("a type is serializable");
    Ok(json::call(
        "__to_json",
        vec![
            expr,
            PlanExpr::Literal {
                value: arneb_common::types::ScalarValue::Utf8(shape),
                span: None,
            },
        ],
        span,
    ))
}

/// The first type in `t` that JSON cannot hold, as in Trino.
fn without_json_form(t: &DataType) -> Option<&DataType> {
    use DataType as T;
    let is_scalar = |t: &DataType| {
        matches!(
            t,
            T::Null
                | T::Boolean
                | T::Int8
                | T::Int16
                | T::Int32
                | T::Int64
                | T::Float32
                | T::Float64
                | T::Decimal128 { .. }
                | T::Utf8
                | T::LargeUtf8
                | T::Varchar(_)
        )
    };
    match t {
        T::List(element) => without_json_form(element),
        T::Struct(fields) => fields.iter().find_map(|(_, t)| without_json_form(t)),
        T::Map(key, _) if !is_scalar(key) => Some(key),
        T::Map(_, value) => without_json_form(value),
        T::Json | T::Date32 | T::Timestamp { timezone: None, .. } => None,
        t if is_scalar(t) => None,
        t => Some(t),
    }
}
