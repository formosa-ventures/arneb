//! Hive type string to Arrow DataType mapping.

use arrow::datatypes::{DataType as ArrowDataType, TimeUnit};

use arneb_common::error::ConnectorError;
use arneb_common::types::DataType;

/// Convert a Hive type string to an Arrow DataType.
///
/// Returns an error for `uniontype`, also inside another type.
pub fn hive_type_to_arrow(hive_type: &str) -> Result<ArrowDataType, ConnectorError> {
    if let Some(nested) = nested_type(hive_type) {
        return Ok(nested?.into());
    }
    let normalized = hive_type.trim().to_uppercase();

    // Handle parameterized types first
    if normalized.starts_with("DECIMAL") || normalized.starts_with("NUMERIC") {
        return parse_decimal(&normalized);
    }
    if normalized.starts_with("VARCHAR") || normalized.starts_with("CHAR") {
        return Ok(ArrowDataType::Utf8);
    }

    match normalized.as_str() {
        // Integer types
        "TINYINT" => Ok(ArrowDataType::Int8),
        "SMALLINT" | "SHORT" => Ok(ArrowDataType::Int16),
        "INT" | "INTEGER" => Ok(ArrowDataType::Int32),
        "BIGINT" | "LONG" => Ok(ArrowDataType::Int64),

        // Floating point types
        "FLOAT" => Ok(ArrowDataType::Float32),
        "DOUBLE" | "DOUBLE PRECISION" => Ok(ArrowDataType::Float64),

        // Boolean
        "BOOLEAN" => Ok(ArrowDataType::Boolean),

        // String types
        "STRING" => Ok(ArrowDataType::Utf8),

        // Binary
        "BINARY" => Ok(ArrowDataType::Binary),

        // Date/time types
        "DATE" => Ok(ArrowDataType::Date32),
        "TIMESTAMP" => Ok(ArrowDataType::Timestamp(TimeUnit::Microsecond, None)),

        t if t.starts_with("UNIONTYPE") => Err(ConnectorError::UnsupportedOperation(format!(
            "unsupported Hive type: {hive_type}"
        ))),

        _ => Err(ConnectorError::UnsupportedOperation(format!(
            "unknown Hive type: {hive_type}"
        ))),
    }
}

/// Convert a Hive type string to an Arneb DataType.
///
/// Same mapping as [`hive_type_to_arrow`], except that `char(n)` keeps its
/// length as [`DataType::Char`]; in Arrow it is indistinguishable from
/// varchar. Inside an array, map or struct a `char(n)` is a varchar.
pub fn hive_type_to_data_type(hive_type: &str) -> Result<DataType, ConnectorError> {
    if let Some(nested) = nested_type(hive_type) {
        return nested;
    }
    let normalized = hive_type.trim().to_uppercase();
    if let Some(rest) = normalized.strip_prefix("CHAR") {
        return rest
            .trim()
            .strip_prefix('(')
            .and_then(|r| r.strip_suffix(')'))
            .and_then(|n| n.trim().parse::<u32>().ok())
            .filter(|&n| n > 0)
            .map(DataType::Char)
            .ok_or_else(|| {
                ConnectorError::UnsupportedOperation(format!("invalid CHAR length: {hive_type}"))
            });
    }
    let arrow_dt = hive_type_to_arrow(hive_type)?;
    DataType::try_from(arrow_dt)
        .map_err(|e| ConnectorError::UnsupportedOperation(format!("{hive_type}: {e}")))
}

/// The type of an `array<...>`, `map<..., ...>` or `struct<name:...>`, `None`
/// for any other.
fn nested_type(hive_type: &str) -> Option<Result<DataType, ConnectorError>> {
    let (kind, rest) = hive_type.trim().split_once('<')?;
    let kind = kind.trim().to_lowercase();
    if !["array", "map", "struct"].contains(&kind.as_str()) {
        return None;
    }
    let invalid =
        || ConnectorError::UnsupportedOperation(format!("invalid Hive type: {hive_type}"));
    let part = |t: &str| {
        hive_type_to_data_type(t).map(|t| match t {
            DataType::Char(_) => DataType::Utf8,
            t => t,
        })
    };
    let parse = || {
        let parts = split_parts(rest.strip_suffix('>').ok_or_else(invalid)?);
        match (kind.as_str(), parts.as_slice()) {
            ("array", [element]) => Ok(DataType::List(Box::new(part(element)?))),
            ("map", [key, value]) => {
                Ok(DataType::Map(Box::new(part(key)?), Box::new(part(value)?)))
            }
            ("struct", fields) => {
                let field = |f: &&str| {
                    let (name, t) = f.split_once(':').ok_or_else(invalid)?;
                    Ok((name.trim().to_string(), part(t)?))
                };
                let fields: Result<_, ConnectorError> = fields.iter().map(field).collect();
                Ok(DataType::Struct(fields?))
            }
            _ => Err(invalid()),
        }
    };
    Some(parse())
}

/// Splits at the commas that are not inside brackets.
fn split_parts(s: &str) -> Vec<&str> {
    let mut depth = 0;
    s.split(|c: char| {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            _ => {}
        }
        c == ',' && depth == 0
    })
    .collect()
}

fn parse_decimal(normalized: &str) -> Result<ArrowDataType, ConnectorError> {
    // DECIMAL or DECIMAL(p) or DECIMAL(p,s)
    if normalized == "DECIMAL" || normalized == "NUMERIC" {
        return Ok(ArrowDataType::Decimal128(38, 18)); // Hive default
    }

    let inner = normalized
        .trim_start_matches("DECIMAL")
        .trim_start_matches("NUMERIC")
        .trim_start_matches('(')
        .trim_end_matches(')');

    let parts: Vec<&str> = inner.split(',').map(|s| s.trim()).collect();
    match parts.len() {
        1 => {
            let precision: u8 = parts[0].parse().map_err(|_| {
                ConnectorError::UnsupportedOperation(format!(
                    "invalid DECIMAL precision: {normalized}"
                ))
            })?;
            Ok(ArrowDataType::Decimal128(precision, 0))
        }
        2 => {
            let precision: u8 = parts[0].parse().map_err(|_| {
                ConnectorError::UnsupportedOperation(format!(
                    "invalid DECIMAL precision: {normalized}"
                ))
            })?;
            let scale: i8 = parts[1].parse().map_err(|_| {
                ConnectorError::UnsupportedOperation(format!("invalid DECIMAL scale: {normalized}"))
            })?;
            Ok(ArrowDataType::Decimal128(precision, scale))
        }
        _ => Err(ConnectorError::UnsupportedOperation(format!(
            "invalid DECIMAL format: {normalized}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn char_columns_keep_their_length() {
        use arneb_common::types::DataType;
        assert_eq!(
            hive_type_to_data_type("char(50)").unwrap(),
            DataType::Char(50)
        );
        assert_eq!(
            hive_type_to_data_type("CHAR(1)").unwrap(),
            DataType::Char(1)
        );
        assert_eq!(
            hive_type_to_data_type("varchar(255)").unwrap(),
            DataType::Utf8
        );
        assert_eq!(hive_type_to_data_type("string").unwrap(), DataType::Utf8);
        assert_eq!(hive_type_to_data_type("int").unwrap(), DataType::Int32);
        assert!(hive_type_to_data_type("char(x)").is_err());
    }

    #[test]
    fn test_integer_types() {
        assert_eq!(hive_type_to_arrow("tinyint").unwrap(), ArrowDataType::Int8);
        assert_eq!(
            hive_type_to_arrow("smallint").unwrap(),
            ArrowDataType::Int16
        );
        assert_eq!(hive_type_to_arrow("int").unwrap(), ArrowDataType::Int32);
        assert_eq!(hive_type_to_arrow("integer").unwrap(), ArrowDataType::Int32);
        assert_eq!(hive_type_to_arrow("bigint").unwrap(), ArrowDataType::Int64);
    }

    #[test]
    fn test_float_types() {
        assert_eq!(hive_type_to_arrow("float").unwrap(), ArrowDataType::Float32);
        assert_eq!(
            hive_type_to_arrow("double").unwrap(),
            ArrowDataType::Float64
        );
    }

    #[test]
    fn test_boolean() {
        assert_eq!(
            hive_type_to_arrow("boolean").unwrap(),
            ArrowDataType::Boolean
        );
    }

    #[test]
    fn test_string_types() {
        assert_eq!(hive_type_to_arrow("string").unwrap(), ArrowDataType::Utf8);
        assert_eq!(
            hive_type_to_arrow("varchar(255)").unwrap(),
            ArrowDataType::Utf8
        );
        assert_eq!(hive_type_to_arrow("char(10)").unwrap(), ArrowDataType::Utf8);
    }

    #[test]
    fn test_date_time_types() {
        assert_eq!(hive_type_to_arrow("date").unwrap(), ArrowDataType::Date32);
        assert_eq!(
            hive_type_to_arrow("timestamp").unwrap(),
            ArrowDataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn test_decimal() {
        assert_eq!(
            hive_type_to_arrow("decimal").unwrap(),
            ArrowDataType::Decimal128(38, 18)
        );
        assert_eq!(
            hive_type_to_arrow("decimal(10,2)").unwrap(),
            ArrowDataType::Decimal128(10, 2)
        );
        assert_eq!(
            hive_type_to_arrow("DECIMAL(18)").unwrap(),
            ArrowDataType::Decimal128(18, 0)
        );
    }

    #[test]
    fn test_binary() {
        assert_eq!(hive_type_to_arrow("binary").unwrap(), ArrowDataType::Binary);
    }

    #[test]
    fn nested_types() {
        let of = |t: &str| hive_type_to_data_type(t).unwrap();
        assert_eq!(
            of("array<char(3)>"),
            DataType::List(Box::new(DataType::Utf8))
        );
        let price = DataType::Decimal128 {
            precision: 10,
            scale: 2,
        };
        let row = DataType::Struct(vec![
            ("Name".into(), DataType::Utf8),
            (
                "prices".into(),
                DataType::Map(Box::new(DataType::Date32), Box::new(price)),
            ),
        ]);
        let text = "struct<Name:varchar(20),prices:map<date,decimal(10,2)>>";
        assert_eq!(of(text), row);
        assert_eq!(
            of(&format!("MAP<int, array<{text}>>")),
            DataType::Map(
                Box::new(DataType::Int32),
                Box::new(DataType::List(Box::new(row)))
            )
        );
        assert_eq!(hive_type_to_arrow(text).unwrap(), of(text).into());
        for bad in [
            "uniontype<int,string>",
            "array<uniontype<int,string>>",
            "struct<a:int,b:foo>",
            "array<int",
            "array<int,int>",
            "map<int>",
            "struct<int>",
        ] {
            assert!(hive_type_to_data_type(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn test_unknown_type() {
        let err = hive_type_to_arrow("foobar").unwrap_err();
        assert!(err.to_string().contains("unknown Hive type"));
    }

    #[test]
    fn test_case_insensitive() {
        assert_eq!(hive_type_to_arrow("INT").unwrap(), ArrowDataType::Int32);
        assert_eq!(hive_type_to_arrow("Int").unwrap(), ArrowDataType::Int32);
        assert_eq!(hive_type_to_arrow("STRING").unwrap(), ArrowDataType::Utf8);
    }
}
