//! Oracle type → Arneb type mapping.
//!
//! [`RemoteColumn::remote_type`](arneb_rdbms::RemoteColumn) holds the tag of
//! a [`Kind`], which tells the dialect how to read the column and which
//! filters on it may run in Oracle. A type that cannot be read is still a
//! column (as VARCHAR), so the others stay queryable; reading it fails
//! naming the type.

use arneb_common::types::{DataType, TimeUnit};

/// How a column is read and compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    /// `NUMBER`, read as the column's DECIMAL type.
    Number,
    /// `FLOAT(p)` (a `NUMBER` in Oracle), `BINARY_FLOAT`, `BINARY_DOUBLE`.
    Float,
    Boolean,
    /// A `VARCHAR2` whose values Oracle compares byte by byte in UTF-8, as
    /// Arneb does.
    Text,
    /// Any other character type that is read as it is stored.
    LocalText,
    /// `CHAR` and `NCHAR`, which Oracle pads with spaces.
    PaddedText,
    /// `RAW`.
    Binary,
    /// `BLOB`.
    Blob,
    /// `CLOB`, `NCLOB`.
    Clob,
    /// `DATE`: a time of day too, in whole seconds.
    Date,
    /// `TIMESTAMP(p)`. Digits after the sixth are cut.
    Timestamp {
        precision: u8,
    },
    /// `TIMESTAMP(p) WITH [LOCAL] TIME ZONE`, read as the instant.
    TimestampTz {
        precision: u8,
    },
    /// A type Arneb cannot read.
    Unsupported(String),
}

impl Kind {
    pub(crate) fn tag(&self) -> String {
        match self {
            Kind::Number => "number".into(),
            Kind::Float => "float".into(),
            Kind::Boolean => "boolean".into(),
            Kind::Text => "text".into(),
            Kind::LocalText => "localtext".into(),
            Kind::PaddedText => "char".into(),
            Kind::Binary => "binary".into(),
            Kind::Blob => "blob".into(),
            Kind::Clob => "clob".into(),
            Kind::Date => "date".into(),
            Kind::Timestamp { precision } => format!("timestamp {precision}"),
            Kind::TimestampTz { precision } => format!("timestamptz {precision}"),
            Kind::Unsupported(name) => format!("!{name}"),
        }
    }

    pub(crate) fn from_tag(tag: &str) -> Option<Self> {
        if let Some(name) = tag.strip_prefix('!') {
            return Some(Kind::Unsupported(name.into()));
        }
        Some(match tag {
            "number" => Kind::Number,
            "float" => Kind::Float,
            "boolean" => Kind::Boolean,
            "text" => Kind::Text,
            "localtext" => Kind::LocalText,
            "char" => Kind::PaddedText,
            "binary" => Kind::Binary,
            "blob" => Kind::Blob,
            "clob" => Kind::Clob,
            "date" => Kind::Date,
            _ => {
                let (name, precision) = tag.split_once(' ')?;
                let precision = precision.parse().ok()?;
                match name {
                    "timestamp" => Kind::Timestamp { precision },
                    "timestamptz" => Kind::TimestampTz { precision },
                    _ => return None,
                }
            }
        })
    }
}

/// One `ALL_TAB_COLS` row, as the type mapping reads it.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnMeta<'a> {
    /// `DATA_TYPE`, such as `NUMBER` or `TIMESTAMP(6) WITH TIME ZONE`.
    pub(crate) data_type: &'a str,
    /// Whether the type is an object type of some schema.
    pub(crate) user_defined: bool,
    /// Length in characters of a character type.
    pub(crate) char_length: u32,
    pub(crate) precision: Option<i32>,
    pub(crate) scale: Option<i32>,
    /// The column's collation (Oracle 12.2 and later).
    pub(crate) collation: Option<&'a str>,
}

/// What the whole catalog decides about its columns.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Mapping {
    /// The scale of a `NUMBER` column that declares none.
    pub(crate) unconstrained_scale: i8,
    /// Whether the database character set is `AL32UTF8`.
    pub(crate) utf8: bool,
}

/// Maps a column to its Arneb type and [`Kind`].
pub(crate) fn map_type(meta: &ColumnMeta<'_>, mapping: Mapping) -> (DataType, Kind) {
    let unsupported = |name: String| (DataType::Utf8, Kind::Unsupported(name));
    if meta.user_defined {
        return unsupported(meta.data_type.into());
    }
    let timestamp = |timezone: Option<&str>| DataType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: timezone.map(String::from),
    };
    match meta.data_type {
        "NUMBER" => match number_type(meta, mapping) {
            Some(data_type) => (data_type, Kind::Number),
            None => unsupported(format!(
                "NUMBER({},{})",
                meta.precision.unwrap_or(38),
                meta.scale.unwrap_or(0)
            )),
        },
        "FLOAT" | "BINARY_DOUBLE" => (DataType::Float64, Kind::Float),
        "BINARY_FLOAT" => (DataType::Float32, Kind::Float),
        "BOOLEAN" => (DataType::Boolean, Kind::Boolean),
        "VARCHAR2" | "VARCHAR" => {
            // The session compares `USING_NLS_COMP` columns in binary.
            let binary = matches!(meta.collation, None | Some("USING_NLS_COMP" | "BINARY"));
            let kind = match mapping.utf8 && binary {
                true => Kind::Text,
                false => Kind::LocalText,
            };
            (DataType::Utf8, kind)
        }
        "NVARCHAR2" => (DataType::Utf8, Kind::LocalText),
        "CHAR" | "NCHAR" => (DataType::Char(meta.char_length), Kind::PaddedText),
        "CLOB" | "NCLOB" => (DataType::Utf8, Kind::Clob),
        "RAW" => (DataType::Binary, Kind::Binary),
        "BLOB" => (DataType::Binary, Kind::Blob),
        "DATE" => (timestamp(None), Kind::Date),
        other => match timestamp_type(other) {
            Some((precision, false)) => (timestamp(None), Kind::Timestamp { precision }),
            Some((precision, true)) => (timestamp(Some("UTC")), Kind::TimestampTz { precision }),
            None => unsupported(other.into()),
        },
    }
}

/// The DECIMAL type of a `NUMBER` column, or `None` if it has more than 38
/// digits.
fn number_type(meta: &ColumnMeta<'_>, mapping: Mapping) -> Option<DataType> {
    let (precision, scale) = match (meta.precision, meta.scale) {
        (None, None) => (38, i32::from(mapping.unconstrained_scale)),
        // `NUMBER(*, s)`; `INTEGER` is one of these, with s = 0.
        (precision, scale) => (precision.unwrap_or(38), scale.unwrap_or(0)),
    };
    // NUMBER(3,-2) holds 99900, NUMBER(2,4) 0.0099.
    let (precision, scale) = match scale {
        ..0 => (precision - scale, 0),
        _ => (precision.max(scale), scale),
    };
    (1..=38)
        .contains(&precision)
        .then_some(DataType::Decimal128 {
            precision: precision as u8,
            scale: scale as i8,
        })
}

/// The precision of `TIMESTAMP(p)[ WITH [LOCAL] TIME ZONE]` and whether it
/// has a time zone.
fn timestamp_type(name: &str) -> Option<(u8, bool)> {
    let (precision, rest) = name.strip_prefix("TIMESTAMP(")?.split_once(')')?;
    let zoned = match rest {
        "" => false,
        " WITH TIME ZONE" | " WITH LOCAL TIME ZONE" => true,
        _ => return None,
    };
    Some((precision.parse().ok()?, zoned))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAPPING: Mapping = Mapping {
        unconstrained_scale: 10,
        utf8: true,
    };

    fn map(data_type: &str) -> (DataType, Kind) {
        let meta = ColumnMeta {
            data_type,
            char_length: 10,
            ..Default::default()
        };
        map_type(&meta, MAPPING)
    }

    fn number(precision: Option<i32>, scale: Option<i32>) -> Option<(u8, i8)> {
        let meta = ColumnMeta {
            data_type: "NUMBER",
            precision,
            scale,
            ..Default::default()
        };
        match map_type(&meta, MAPPING) {
            (DataType::Decimal128 { precision, scale }, Kind::Number) => Some((precision, scale)),
            (DataType::Utf8, Kind::Unsupported(_)) => None,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn plain_types() {
        let ts = |tz: Option<&str>| DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: tz.map(String::from),
        };
        for (name, t, kind) in [
            ("FLOAT", DataType::Float64, Kind::Float),
            ("BINARY_DOUBLE", DataType::Float64, Kind::Float),
            ("BINARY_FLOAT", DataType::Float32, Kind::Float),
            ("BOOLEAN", DataType::Boolean, Kind::Boolean),
            ("VARCHAR2", DataType::Utf8, Kind::Text),
            ("NVARCHAR2", DataType::Utf8, Kind::LocalText),
            ("CHAR", DataType::Char(10), Kind::PaddedText),
            ("NCLOB", DataType::Utf8, Kind::Clob),
            ("RAW", DataType::Binary, Kind::Binary),
            ("BLOB", DataType::Binary, Kind::Blob),
            ("DATE", ts(None), Kind::Date),
            ("TIMESTAMP(9)", ts(None), Kind::Timestamp { precision: 9 }),
            (
                "TIMESTAMP(6) WITH TIME ZONE",
                ts(Some("UTC")),
                Kind::TimestampTz { precision: 6 },
            ),
            (
                "TIMESTAMP(0) WITH LOCAL TIME ZONE",
                ts(Some("UTC")),
                Kind::TimestampTz { precision: 0 },
            ),
        ] {
            assert_eq!(map(name), (t, kind), "{name}");
        }
    }

    #[test]
    fn numbers() {
        assert_eq!(number(Some(15), Some(2)), Some((15, 2)));
        assert_eq!(number(Some(38), Some(0)), Some((38, 0)));
        // INTEGER, and NUMBER(*, 5).
        assert_eq!(number(None, Some(0)), Some((38, 0)));
        assert_eq!(number(None, Some(5)), Some((38, 5)));
        assert_eq!(number(None, None), Some((38, 10)));
        assert_eq!(number(Some(3), Some(-2)), Some((5, 0)));
        assert_eq!(number(Some(2), Some(4)), Some((4, 4)));
        assert_eq!(number(Some(38), Some(-1)), None);
        assert_eq!(number(Some(38), Some(127)), None);
    }

    #[test]
    fn only_binary_utf8_text_is_compared_remotely() {
        let kind = |collation, utf8| {
            let meta = ColumnMeta {
                data_type: "VARCHAR2",
                collation,
                ..Default::default()
            };
            map_type(&meta, Mapping { utf8, ..MAPPING }).1
        };
        assert_eq!(kind(Some("USING_NLS_COMP"), true), Kind::Text);
        assert_eq!(kind(Some("BINARY_CI"), true), Kind::LocalText);
        assert_eq!(kind(None, false), Kind::LocalText);
    }

    #[test]
    fn types_that_cannot_be_read_name_themselves() {
        for name in ["LONG", "ROWID", "JSON", "INTERVAL DAY(2) TO SECOND(6)"] {
            let (t, kind) = map(name);
            assert_eq!(t, DataType::Utf8);
            assert_eq!(kind, Kind::Unsupported(name.into()));
        }
        // An object type may have any name.
        let meta = ColumnMeta {
            data_type: "NUMBER",
            user_defined: true,
            ..Default::default()
        };
        assert!(matches!(map_type(&meta, MAPPING).1, Kind::Unsupported(_)));
    }

    #[test]
    fn tags_round_trip() {
        for kind in [
            Kind::Number,
            Kind::Float,
            Kind::Boolean,
            Kind::Text,
            Kind::LocalText,
            Kind::PaddedText,
            Kind::Binary,
            Kind::Blob,
            Kind::Clob,
            Kind::Date,
            Kind::Timestamp { precision: 9 },
            Kind::TimestampTz { precision: 0 },
            Kind::Unsupported("LONG RAW".into()),
        ] {
            assert_eq!(Kind::from_tag(&kind.tag()), Some(kind));
        }
        assert_eq!(Kind::from_tag("NUMBER"), None);
    }
}
