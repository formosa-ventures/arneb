//! The argument types of the scalar functions that take only those Trino
//! takes: `split(5, ',')` is an error, not a split of `'5'`. Other functions
//! convert what they get while running.

use arneb_common::error::PlanError;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_sql_parser::Span;

use super::plan_expr_type;
use super::type_coercion::{
    record_and_annotate_parameter, untyped_parameter_index, CoercionContext,
};
use crate::plan::PlanExpr;

#[derive(Clone, Copy)]
enum Arg {
    Integer,
    Number,
    Text,
    Bytes,
    Date,
}

impl Arg {
    fn accepts(self, t: &DataType) -> bool {
        use DataType as T;
        let integer = matches!(t, T::Int8 | T::Int16 | T::Int32 | T::Int64);
        *t == T::Null
            || match self {
                Arg::Integer => integer,
                Arg::Number => {
                    integer
                        || matches!(
                            t,
                            T::Float32 | T::Float64 | T::Decimal128 { .. } | T::Decimal64 { .. }
                        )
                }
                Arg::Text => matches!(t, T::Utf8 | T::LargeUtf8 | T::Varchar(_) | T::Char(_)),
                Arg::Bytes => *t == T::Binary,
                Arg::Date => matches!(t, T::Date32 | T::Timestamp { .. }),
            }
    }

    /// The type a parameter gets that has no other.
    fn of_parameter(self) -> DataType {
        match self {
            Arg::Integer => DataType::Int64,
            Arg::Number => DataType::Float64,
            Arg::Text => DataType::Utf8,
            Arg::Bytes => DataType::Binary,
            Arg::Date => DataType::Date32,
        }
    }

    fn expected(self) -> &'static str {
        match self {
            Arg::Integer => "an integer",
            Arg::Number => "a number",
            Arg::Text => "a varchar",
            Arg::Bytes => "a varbinary",
            Arg::Date => "a date or timestamp",
        }
    }
}

/// The arguments of `function` and how many of them it needs.
fn signature(function: &str) -> Option<(&'static [Arg], usize)> {
    use Arg::*;
    let args: &[Arg] = match function {
        "md5" | "sha1" | "sha256" | "sha512" | "xxhash64" | "crc32" | "to_hex" | "to_base64"
        | "from_utf8" => &[Bytes],
        "hmac_md5" | "hmac_sha1" | "hmac_sha256" | "hmac_sha512" => &[Bytes, Bytes],
        "bitwise_not" => &[Integer],
        "bitwise_and"
        | "bitwise_or"
        | "bitwise_xor"
        | "bitwise_left_shift"
        | "bitwise_right_shift"
        | "bitwise_right_shift_arithmetic"
        | "bit_count"
        | "to_base" => &[Integer, Integer],
        "from_base" => &[Text, Integer],
        "width_bucket" => &[Number, Number, Number, Integer],
        "split" => return Some((&[Text, Text, Integer], 2)),
        "url_extract_protocol"
        | "url_extract_host"
        | "url_extract_port"
        | "url_extract_path"
        | "url_extract_query"
        | "url_extract_fragment"
        | "url_encode"
        | "url_decode"
        | "from_iso8601_date" => &[Text],
        "url_extract_parameter" => &[Text, Text],
        "to_iso8601" => &[Date],
        _ => return None,
    };
    Some((args, args.len()))
}

/// Checks the arguments of a call of `name` and gives parameters without a
/// type the one the function takes.
#[inline(never)]
pub(super) fn check_arguments(
    name: &str,
    args: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    span: Option<Span>,
    ctx: &mut CoercionContext<'_>,
) -> Result<Vec<PlanExpr>, PlanError> {
    let function = name.to_ascii_lowercase();
    let Some((expected, needed)) = signature(&function) else {
        return Ok(args);
    };
    let location = span.map(|s| s.start);
    let error = |message| PlanError::InvalidExpression { message, location };
    if !(needed..=expected.len()).contains(&args.len()) {
        let count = match needed {
            n if n == expected.len() => n.to_string(),
            n => format!("{n} or {}", expected.len()),
        };
        return Err(error(format!(
            "{function} takes {count} argument(s), got {}",
            args.len()
        )));
    }
    args.into_iter()
        .zip(expected)
        .map(|(arg, expected)| {
            if untyped_parameter_index(&arg).is_some() {
                let t = expected.of_parameter();
                return record_and_annotate_parameter(arg, &t, location, ctx);
            }
            match plan_expr_type(&arg, schema) {
                Some(t) if !expected.accepts(&t) => {
                    let hint = match (expected, &t) {
                        (Arg::Bytes, t) if Arg::Text.accepts(t) => {
                            ": use to_utf8 for the bytes of a text"
                        }
                        _ => "",
                    };
                    Err(error(format!(
                        "{function} takes {}, not {}{hint}",
                        expected.expected(),
                        t.sql_name()
                    )))
                }
                _ => Ok(arg),
            }
        })
        .collect()
}
