//! SQL type names: an Arrow type spelled as Trino spells it (what the
//! server's `/api/v2` reports for the same column), and the Arrow type a
//! Trino type name reads into.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, TimeUnit};

fn precision(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

/// The Trino name of the type of a column with Arrow type `dt`: `bigint`,
/// `decimal(12,2)`, `timestamp(6)`, `array(varchar)`, ...
pub(crate) fn sql_name(dt: &DataType) -> String {
    match dt {
        DataType::Null => "unknown".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Int8 => "tinyint".into(),
        DataType::Int16 | DataType::UInt8 => "smallint".into(),
        DataType::Int32 | DataType::UInt16 => "integer".into(),
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "bigint".into(),
        DataType::Float16 | DataType::Float32 => "real".into(),
        DataType::Float64 => "double".into(),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => format!("decimal({p},{s})"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "varchar".into(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "varbinary".into(),
        DataType::Date32 | DataType::Date64 => "date".into(),
        DataType::Time32(unit) | DataType::Time64(unit) => format!("time({})", precision(unit)),
        DataType::Timestamp(unit, None) => format!("timestamp({})", precision(unit)),
        DataType::Timestamp(unit, Some(_)) => {
            format!("timestamp({}) with time zone", precision(unit))
        }
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            format!("array({})", sql_name(f.data_type()))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => format!(
                "map({}, {})",
                sql_name(fields[0].data_type()),
                sql_name(fields[1].data_type())
            ),
            _ => "varchar".into(),
        },
        DataType::Struct(fields) => {
            let inner: Vec<String> = fields
                .iter()
                .map(|f| {
                    format!(
                        "\"{}\" {}",
                        f.name().replace('"', "\"\""),
                        sql_name(f.data_type())
                    )
                })
                .collect();
            format!("row({})", inner.join(", "))
        }
        DataType::Dictionary(_, value) => sql_name(value),
        _ => "varchar".into(),
    }
}

/// The base name of a type (`decimal` for `decimal(12,2)`), which the
/// DB-API type objects compare against.
pub(crate) fn base_name(name: &str) -> &str {
    let end = name.find('(').unwrap_or(name.len());
    name[..end].trim()
}

/// Splits `s` at top-level commas (not inside parentheses or quotes).
fn split_top(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut quoted = false;
    let mut start = 0;
    for (i, c) in s.char_indices() {
        match c {
            '"' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => depth -= 1,
            ',' if !quoted && depth == 0 => {
                parts.push(s[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(s[start..].trim());
    parts
}

/// The Arrow type a remote column of Trino type `name` reads into. Types
/// whose JSON form Arrow cannot read back exactly (`varbinary` as base64,
/// `time`, intervals, ...) read as `varchar`, holding the server's text.
pub(crate) fn from_trino(name: &str) -> DataType {
    let name = name.trim();
    let lower = name.to_ascii_lowercase();
    let args = || {
        let open = name.find('(')?;
        let close = name.rfind(')')?;
        Some(&name[open + 1..close])
    };
    let unit_of = |p: u32| match p {
        0 => TimeUnit::Second,
        1..=3 => TimeUnit::Millisecond,
        4..=6 => TimeUnit::Microsecond,
        _ => TimeUnit::Nanosecond,
    };
    let base = base_name(&lower);
    match base {
        "boolean" => DataType::Boolean,
        "tinyint" => DataType::Int8,
        "smallint" => DataType::Int16,
        "integer" | "int" => DataType::Int32,
        "bigint" => DataType::Int64,
        "real" => DataType::Float32,
        "double" => DataType::Float64,
        "decimal" => {
            let parsed = args().and_then(|a| {
                let mut it = a.split(',').map(|x| x.trim().parse::<u8>());
                Some((it.next()?.ok()?, it.next().unwrap_or(Ok(0)).ok()?))
            });
            match parsed {
                Some((p, s)) if p <= 38 => DataType::Decimal128(p, s as i8),
                _ => DataType::Utf8,
            }
        }
        "date" => DataType::Date32,
        "timestamp" if !lower.contains("with time zone") => {
            let p = args().and_then(|a| a.trim().parse().ok()).unwrap_or(3);
            DataType::Timestamp(unit_of(p), None)
        }
        "timestamp" => {
            let p = args().and_then(|a| a.trim().parse().ok()).unwrap_or(3);
            DataType::Timestamp(unit_of(p), Some("UTC".into()))
        }
        "unknown" => DataType::Null,
        "array" => match args() {
            Some(inner) => DataType::List(Arc::new(Field::new("item", from_trino(inner), true))),
            None => DataType::Utf8,
        },
        "map" => match args().map(split_top).as_deref() {
            Some([key, value]) => DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("key", from_trino(key), false),
                        Field::new("value", from_trino(value), true),
                    ])),
                    false,
                )),
                false,
            ),
            _ => DataType::Utf8,
        },
        "row" => match args() {
            Some(inner) => {
                let fields: Vec<Field> = split_top(inner)
                    .into_iter()
                    .enumerate()
                    .map(|(i, part)| row_field(i, part))
                    .collect();
                DataType::Struct(Fields::from(fields))
            }
            None => DataType::Utf8,
        },
        _ => DataType::Utf8,
    }
}

/// A `row(...)` field: `"name" type`, `name type` or a bare type.
fn row_field(i: usize, part: &str) -> Field {
    if let Some(rest) = part.strip_prefix('"') {
        // `"a""b" type`: the name ends at a quote not doubled.
        let mut name = String::new();
        let mut chars = rest.char_indices().peekable();
        while let Some((at, c)) = chars.next() {
            if c == '"' {
                if matches!(chars.peek(), Some((_, '"'))) {
                    name.push('"');
                    chars.next();
                    continue;
                }
                return Field::new(name, from_trino(&rest[at + 1..]), true);
            }
            name.push(c);
        }
        return Field::new(format!("field{i}"), DataType::Utf8, true);
    }
    match part.split_once(' ') {
        Some((name, ty)) if !name.contains('(') => Field::new(name, from_trino(ty), true),
        _ => Field::new(format!("field{i}"), from_trino(part), true),
    }
}
