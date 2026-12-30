//! SQL Server type → Arneb type mapping.
//!
//! [`RemoteColumn::remote_type`](arneb_rdbms::RemoteColumn) holds the tag of
//! a [`Kind`], which tells the dialect how to read the column and which
//! filters on it may run in SQL Server. A type that cannot be read is still a
//! column (as VARCHAR), so the others stay queryable; reading it fails
//! naming the type.

use arneb_common::types::{DataType, TimeUnit};

/// How a column is read and compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    Bit,
    /// `tinyint` (unsigned in SQL Server) to `bigint`.
    Int,
    Float,
    Decimal {
        precision: u8,
        scale: u8,
    },
    /// `money` / `smallmoney`. The driver reads them as doubles, so they are
    /// converted to `decimal` in the select list.
    Money {
        precision: u8,
    },
    /// A string the driver decodes: UTF-16, or a single-byte Windows code
    /// page.
    Text,
    /// A `char`/`varchar`/`text` column in another code page, read as
    /// `nvarchar` of this many characters (`None` = `max`): the server
    /// converts it.
    ConvertedText(Option<u16>),
    Guid,
    Xml,
    Binary,
    Date,
    /// `datetime` and `smalldatetime`: 1/300 s ticks, read as milliseconds.
    DateTime,
    /// `datetime2(p)`. Seven digits are cut to the microsecond.
    DateTime2 {
        precision: u8,
    },
    /// `datetimeoffset(p)`, read as the instant.
    DateTimeOffset {
        precision: u8,
    },
    /// A type Arneb cannot read.
    Unsupported(String),
}

impl Kind {
    pub(crate) fn tag(&self) -> String {
        match self {
            Kind::Bit => "bit".into(),
            Kind::Int => "int".into(),
            Kind::Float => "float".into(),
            Kind::Decimal { precision, scale } => format!("decimal {precision} {scale}"),
            Kind::Money { precision } => format!("money {precision}"),
            Kind::Text => "text".into(),
            Kind::ConvertedText(None) => "converted max".into(),
            Kind::ConvertedText(Some(n)) => format!("converted {n}"),
            Kind::Guid => "guid".into(),
            Kind::Xml => "xml".into(),
            Kind::Binary => "binary".into(),
            Kind::Date => "date".into(),
            Kind::DateTime => "datetime".into(),
            Kind::DateTime2 { precision } => format!("datetime2 {precision}"),
            Kind::DateTimeOffset { precision } => format!("datetimeoffset {precision}"),
            Kind::Unsupported(name) => format!("!{name}"),
        }
    }

    pub(crate) fn from_tag(tag: &str) -> Option<Self> {
        if let Some(name) = tag.strip_prefix('!') {
            return Some(Kind::Unsupported(name.into()));
        }
        let parts: Vec<&str> = tag.split(' ').collect();
        Some(match parts[..] {
            ["bit"] => Kind::Bit,
            ["int"] => Kind::Int,
            ["float"] => Kind::Float,
            ["decimal", p, s] => Kind::Decimal {
                precision: p.parse().ok()?,
                scale: s.parse().ok()?,
            },
            ["money", p] => Kind::Money {
                precision: p.parse().ok()?,
            },
            ["text"] => Kind::Text,
            ["converted", "max"] => Kind::ConvertedText(None),
            ["converted", n] => Kind::ConvertedText(Some(n.parse().ok()?)),
            ["guid"] => Kind::Guid,
            ["xml"] => Kind::Xml,
            ["binary"] => Kind::Binary,
            ["date"] => Kind::Date,
            ["datetime"] => Kind::DateTime,
            ["datetime2", p] => Kind::DateTime2 {
                precision: p.parse().ok()?,
            },
            ["datetimeoffset", p] => Kind::DateTimeOffset {
                precision: p.parse().ok()?,
            },
            _ => return None,
        })
    }
}

/// One `sys.columns` row, as the type mapping reads it.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnMeta<'a> {
    /// The name of the column's system type (that of an alias type's base).
    pub(crate) type_name: &'a str,
    /// `max_length` in bytes; -1 for `(max)`.
    pub(crate) max_length: i16,
    pub(crate) precision: u8,
    pub(crate) scale: u8,
    /// The code page of the collation of a non-Unicode string.
    pub(crate) code_page: Option<i32>,
    /// Always Encrypted: the server only has ciphertext.
    pub(crate) encrypted: bool,
}

/// Maps a column to its Arneb type and [`Kind`].
pub(crate) fn map_type(meta: &ColumnMeta<'_>) -> (DataType, Kind) {
    let unsupported = |name: String| (DataType::Utf8, Kind::Unsupported(name));
    if meta.encrypted {
        return unsupported(format!("{} (Always Encrypted)", meta.type_name));
    }
    let timestamp = |timezone: Option<&str>| DataType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: timezone.map(String::from),
    };
    let decimal = |precision: u8, scale: u8| DataType::Decimal128 {
        precision,
        scale: scale as i8,
    };
    match meta.type_name {
        "bit" => (DataType::Boolean, Kind::Bit),
        "tinyint" | "smallint" => (DataType::Int16, Kind::Int),
        "int" => (DataType::Int32, Kind::Int),
        "bigint" => (DataType::Int64, Kind::Int),
        "real" => (DataType::Float32, Kind::Float),
        "float" => (DataType::Float64, Kind::Float),
        "decimal" | "numeric" => (
            decimal(meta.precision, meta.scale),
            Kind::Decimal {
                precision: meta.precision,
                scale: meta.scale,
            },
        ),
        "money" => (decimal(19, 4), Kind::Money { precision: 19 }),
        "smallmoney" => (decimal(10, 4), Kind::Money { precision: 10 }),
        "char" => (
            DataType::Char(length(meta.max_length)),
            code_page_text(meta),
        ),
        "varchar" | "text" => (DataType::Utf8, code_page_text(meta)),
        "nchar" => (DataType::Char(length(meta.max_length) / 2), Kind::Text),
        "nvarchar" | "ntext" => (DataType::Utf8, Kind::Text),
        "uniqueidentifier" => (DataType::Utf8, Kind::Guid),
        "xml" => (DataType::Utf8, Kind::Xml),
        // `timestamp` is `rowversion`: an 8-byte counter, not a time.
        "binary" | "varbinary" | "image" | "timestamp" => (DataType::Binary, Kind::Binary),
        "date" => (DataType::Date32, Kind::Date),
        "datetime" | "smalldatetime" => (timestamp(None), Kind::DateTime),
        "datetime2" => (
            timestamp(None),
            Kind::DateTime2 {
                precision: meta.scale,
            },
        ),
        "datetimeoffset" => (
            timestamp(Some("UTC")),
            Kind::DateTimeOffset {
                precision: meta.scale,
            },
        ),
        other => unsupported(other.to_string()),
    }
}

fn length(max_length: i16) -> u32 {
    u32::try_from(max_length).unwrap_or_default()
}

/// How a `char`, `varchar` or `text` column is read. The driver decodes the
/// single-byte Windows code pages as SQL Server does. It does not know the
/// OEM ones, reads UTF-8 as if it were the collation's code page, and
/// differs in rare characters of the East Asian ones.
fn code_page_text(meta: &ColumnMeta<'_>) -> Kind {
    match meta.code_page {
        Some(874 | 1250..=1258) => Kind::Text,
        _ => Kind::ConvertedText(match (meta.type_name, u16::try_from(meta.max_length)) {
            // At most one UTF-16 unit per byte in every code page.
            ("char" | "varchar", Ok(n)) if n <= 4000 => Some(n),
            _ => None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(type_name: &str) -> ColumnMeta<'_> {
        ColumnMeta {
            type_name,
            max_length: 10,
            code_page: Some(1252),
            ..Default::default()
        }
    }

    #[test]
    fn plain_types() {
        for (name, t, kind) in [
            ("bit", DataType::Boolean, Kind::Bit),
            ("tinyint", DataType::Int16, Kind::Int),
            ("smallint", DataType::Int16, Kind::Int),
            ("int", DataType::Int32, Kind::Int),
            ("bigint", DataType::Int64, Kind::Int),
            ("real", DataType::Float32, Kind::Float),
            ("float", DataType::Float64, Kind::Float),
            ("char", DataType::Char(10), Kind::Text),
            ("nchar", DataType::Char(5), Kind::Text),
            ("varchar", DataType::Utf8, Kind::Text),
            ("nvarchar", DataType::Utf8, Kind::Text),
            ("uniqueidentifier", DataType::Utf8, Kind::Guid),
            ("xml", DataType::Utf8, Kind::Xml),
            ("timestamp", DataType::Binary, Kind::Binary),
            ("date", DataType::Date32, Kind::Date),
        ] {
            assert_eq!(map_type(&meta(name)), (t, kind), "{name}");
        }
    }

    #[test]
    fn types_that_cannot_be_read_name_themselves() {
        for name in ["time", "sql_variant", "geography", "hierarchyid"] {
            let (t, kind) = map_type(&meta(name));
            assert_eq!(t, DataType::Utf8);
            assert_eq!(kind, Kind::Unsupported(name.into()));
        }
        let encrypted = ColumnMeta {
            encrypted: true,
            ..meta("int")
        };
        let Kind::Unsupported(name) = map_type(&encrypted).1 else {
            panic!("ciphertext is not an int");
        };
        assert!(name.contains("Always Encrypted"), "{name}");
    }

    #[test]
    fn other_code_pages_are_converted_by_the_server() {
        let text = |type_name, max_length, code_page| {
            map_type(&ColumnMeta {
                type_name,
                max_length,
                code_page: Some(code_page),
                ..Default::default()
            })
            .1
        };
        for code_page in [437, 850, 932, 936, 949, 950, 65001] {
            assert_eq!(
                text("varchar", 4000, code_page),
                Kind::ConvertedText(Some(4000))
            );
        }
        assert_eq!(text("varchar", 4001, 65001), Kind::ConvertedText(None));
        assert_eq!(text("varchar", -1, 65001), Kind::ConvertedText(None));
        assert_eq!(text("text", 16, 950), Kind::ConvertedText(None));
        assert_eq!(text("varchar", -1, 1252), Kind::Text);
    }

    #[test]
    fn tags_round_trip() {
        for kind in [
            Kind::Bit,
            Kind::Int,
            Kind::Float,
            Kind::Decimal {
                precision: 38,
                scale: 10,
            },
            Kind::Money { precision: 19 },
            Kind::Text,
            Kind::ConvertedText(None),
            Kind::ConvertedText(Some(20)),
            Kind::Guid,
            Kind::Xml,
            Kind::Binary,
            Kind::Date,
            Kind::DateTime,
            Kind::DateTime2 { precision: 7 },
            Kind::DateTimeOffset { precision: 0 },
            Kind::Unsupported("int (Always Encrypted)".into()),
        ] {
            assert_eq!(Kind::from_tag(&kind.tag()), Some(kind));
        }
        assert_eq!(Kind::from_tag("varchar"), None);
    }
}
