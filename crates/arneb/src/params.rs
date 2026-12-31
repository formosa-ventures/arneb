//! Values bound to a prepared statement's `$N` placeholders.

use arneb_common::types::ScalarValue;

/// A value for a `$N` placeholder of a [`crate::Statement`].
///
/// Each becomes a typed SQL literal: a string is quoted with its quotes
/// doubled, so it stays one value whatever it contains.
///
/// New variants may be added, so a `match` needs a wildcard arm.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// SQL `NULL`.
    Null,
    /// `BOOLEAN`.
    Bool(bool),
    /// `BIGINT`.
    Int(i64),
    /// `DOUBLE`.
    Float(f64),
    /// `VARCHAR`.
    Text(String),
    /// `DATE`, as `YYYY-MM-DD`.
    Date(String),
    /// `TIMESTAMP`, as `YYYY-MM-DD HH:MM:SS[.fff]`.
    Timestamp(String),
    /// `DECIMAL`, as its digits (`-12.50`): precision and scale come from
    /// them, as for a `DECIMAL '...'` literal.
    Decimal(String),
    /// `VARBINARY`.
    Bytes(Vec<u8>),
}

impl Value {
    /// The value as a SQL literal of its type.
    pub fn to_sql_literal(&self) -> String {
        match self {
            Value::Null => "NULL".to_string(),
            Value::Bool(b) => b.to_string(),
            // Parenthesized, so `x-$1` cannot become the comment `x--1`.
            Value::Int(i) if *i < 0 => format!("({i})"),
            Value::Int(i) => i.to_string(),
            // The same spellings pgwire's parameter binding uses.
            Value::Float(f) if f.is_nan() => "nan()".to_string(),
            Value::Float(f) if f.is_infinite() && *f > 0.0 => "infinity()".to_string(),
            Value::Float(f) if f.is_infinite() => "(-infinity())".to_string(),
            // `{:?}` keeps a decimal point or exponent; the cast makes the
            // literal a DOUBLE rather than a DECIMAL.
            Value::Float(f) => format!("CAST({f:?} AS DOUBLE)"),
            Value::Text(s) => quote(s),
            Value::Date(s) => format!("DATE {}", quote(s)),
            Value::Timestamp(s) => format!("TIMESTAMP {}", quote(s)),
            Value::Decimal(s) => format!("DECIMAL {}", quote(s)),
            Value::Bytes(bytes) => ScalarValue::Binary(bytes.clone()).to_string(),
        }
    }
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

macro_rules! from_int {
    ($($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(v: $t) -> Self {
                Value::Int(i64::from(v))
            }
        }
    )*};
}
from_int!(i8, i16, i32, i64, u8, u16, u32);

impl From<f32> for Value {
    fn from(v: f32) -> Self {
        Value::Float(f64::from(v))
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Value::Float(v)
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Value::Bool(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::Text(v.to_string())
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Value::Text(v)
    }
}

impl From<&[u8]> for Value {
    fn from(v: &[u8]) -> Self {
        Value::Bytes(v.to_vec())
    }
}

impl From<Vec<u8>> for Value {
    fn from(v: Vec<u8>) -> Self {
        Value::Bytes(v)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map_or(Value::Null, Into::into)
    }
}

/// Builds a `&[Value]` from mixed Rust values: `params![1, "x", None::<i64>]`.
#[macro_export]
macro_rules! params {
    ($($value:expr),* $(,)?) => {
        &[$($crate::Value::from($value)),*][..]
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_become_typed_literals() {
        assert_eq!(Value::Null.to_sql_literal(), "NULL");
        assert_eq!(Value::from(true).to_sql_literal(), "true");
        assert_eq!(Value::from(42).to_sql_literal(), "42");
        assert_eq!(Value::from(-3i64).to_sql_literal(), "(-3)");
        assert_eq!(Value::from(1.5).to_sql_literal(), "CAST(1.5 AS DOUBLE)");
        assert_eq!(Value::from(1e300).to_sql_literal(), "CAST(1e300 AS DOUBLE)");
        assert_eq!(
            Value::from(f64::NEG_INFINITY).to_sql_literal(),
            "(-infinity())"
        );
        assert_eq!(Value::from("it's").to_sql_literal(), "'it''s'");
        assert_eq!(
            Value::Date("2026-12-03".into()).to_sql_literal(),
            "DATE '2026-12-03'"
        );
        assert_eq!(
            Value::Decimal("-12.50".into()).to_sql_literal(),
            "DECIMAL '-12.50'"
        );
        assert_eq!(Value::from(None::<i32>).to_sql_literal(), "NULL");
        assert_eq!(Value::from(&b"a'\0"[..]).to_sql_literal(), "X'612700'");
        assert_eq!(Value::from(Some("x")).to_sql_literal(), "'x'");
    }
}
