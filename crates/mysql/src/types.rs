//! MySQL type → Arneb type mapping, following Trino's MySQL connector.
//!
//! The mapped [`RemoteColumn::remote_type`](arneb_rdbms::RemoteColumn) is a
//! small tag the row decoder and the dialect read: the column's
//! `information_schema.COLUMNS.DATA_TYPE`, then `unsigned` for an unsigned
//! integer, then `bin` for a text column whose collation compares bytes
//! exactly (a `*_bin` or `binary` collation with `NO PAD`): only those may
//! have string comparisons pushed down. A type that cannot be read is
//! recorded as `!<description>`: the column still appears (as VARCHAR) so
//! other columns stay queryable, and reading it fails naming the type.

use arneb_common::types::{DataType, TimeUnit};

use crate::Product;

/// Marker prefix for an unsupported remote type.
pub(crate) const UNSUPPORTED_PREFIX: char = '!';

/// The largest decimal precision Arneb carries (Decimal128).
const MAX_PRECISION: u64 = 38;

/// One `information_schema.COLUMNS` row, as the type mapping reads it.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnMeta<'a> {
    /// The server's product.
    pub product: Product,
    /// `DATA_TYPE`, e.g. `int`, `varchar`, `decimal`.
    pub data_type: &'a str,
    /// `COLUMN_TYPE`, e.g. `int unsigned`, `tinyint(1)`, `bit(1)`.
    pub column_type: &'a str,
    /// `NUMERIC_PRECISION` (`decimal`) or the bit count (`bit`).
    pub precision: Option<u64>,
    /// `NUMERIC_SCALE`.
    pub scale: Option<u64>,
    /// `CHARACTER_MAXIMUM_LENGTH` in characters.
    pub char_length: Option<u64>,
    /// `COLLATION_NAME`.
    pub collation: Option<&'a str>,
    /// `information_schema.COLLATIONS.PAD_ATTRIBUTE` of the collation.
    pub pad_attribute: Option<&'a str>,
    /// `CHARACTER_OCTET_LENGTH`: the longest value in bytes.
    pub octet_length: Option<u64>,
    /// The server's `max_sort_length`: how many bytes of a string its sort
    /// keys hold.
    pub max_sort_length: Option<u64>,
}

/// Map a column to (Arneb type, remote type tag).
pub(crate) fn map_type(meta: &ColumnMeta<'_>) -> (DataType, String) {
    let data_type = meta.data_type.to_ascii_lowercase();
    let column_type = meta.column_type.to_ascii_lowercase();
    let unsigned = column_type.contains("unsigned");
    let tag = |extra: Option<&str>| match extra {
        Some(extra) => format!("{data_type} {extra}"),
        None => data_type.clone(),
    };
    let int = |signed: DataType, wide: DataType| {
        if unsigned {
            (wide, tag(Some("unsigned")))
        } else {
            (signed, tag(None))
        }
    };
    // StarRocks does not parse `TIMESTAMP '...'`.
    let datetime_literal = (meta.product == Product::StarRocks).then_some("castliteral");
    match data_type.as_str() {
        // StarRocks and Doris describe LARGEINT (128 bits) this way.
        "bigint unsigned" if meta.product.is_columnar() => unsupported("largeint"),
        // Trino maps TINYINT(1) / BOOLEAN to TINYINT as well.
        "tinyint" => int(DataType::Int8, DataType::Int16),
        "smallint" => int(DataType::Int16, DataType::Int32),
        "mediumint" => int(DataType::Int32, DataType::Int32),
        "int" | "integer" => int(DataType::Int32, DataType::Int64),
        "bigint" => int(
            DataType::Int64,
            DataType::Decimal128 {
                precision: 20,
                scale: 0,
            },
        ),
        "bit" if meta.precision == Some(1) => (DataType::Boolean, tag(None)),
        "float" => (DataType::Float32, tag(None)),
        "double" | "real" => (DataType::Float64, tag(None)),
        "decimal" | "numeric" => {
            let (Some(p), Some(s)) = (meta.precision, meta.scale) else {
                return unsupported(&column_type);
            };
            if p > MAX_PRECISION || s > p {
                return unsupported(&column_type);
            }
            (
                DataType::Decimal128 {
                    precision: p as u8,
                    scale: s as i8,
                },
                "decimal".to_string(),
            )
        }
        "char" => {
            let Some(n) = meta.char_length.and_then(|n| u32::try_from(n).ok()) else {
                return unsupported(&column_type);
            };
            (DataType::Char(n), text_tag(&data_type, meta))
        }
        "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
            (DataType::Utf8, text_tag(&data_type, meta))
        }
        "enum" | "set" | "json" => (DataType::Utf8, tag(None)),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
            (DataType::Binary, tag(None))
        }
        "date" => (DataType::Date32, tag(datetime_literal)),
        "datetime" => (
            DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None,
            },
            tag(datetime_literal),
        ),
        // Read in the session time zone, which the connector sets to UTC.
        "timestamp" => (
            DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: Some("UTC".to_string()),
            },
            tag(None),
        ),
        _ => unsupported(&column_type),
    }
}

/// `<type> bin` when the collation compares exactly like Arneb (bytes, no
/// trailing-space padding), plus ` sortkey` when every value also fits in
/// the server's sort key; else `<type>`.
fn text_tag(data_type: &str, meta: &ColumnMeta<'_>) -> String {
    let exact = match meta.product {
        Product::Mysql => {
            meta.collation
                .is_some_and(|c| c == "binary" || c.ends_with("_bin"))
                && meta
                    .pad_attribute
                    .is_some_and(|p| p.eq_ignore_ascii_case("NO PAD"))
        }
        // By name: MariaDB has no PAD_ATTRIBUTE. Only character sets whose
        // byte order is code-point order.
        Product::MariaDb => meta.collation.is_some_and(|c| {
            matches!(
                c,
                "utf8mb4_nopad_bin"
                    | "utf8mb4_0900_bin"
                    | "utf8mb3_nopad_bin"
                    | "utf8_nopad_bin"
                    | "ascii_nopad_bin"
            )
        }),
        // They compare bytes whatever the collation says. CHAR(n) stays
        // out: its trailing spaces count there and not in Arneb.
        Product::StarRocks | Product::Doris => data_type != "char",
    };
    let fits = meta.product.is_columnar()
        || meta
            .octet_length
            .zip(meta.max_sort_length)
            .is_some_and(|(len, max)| len <= max);
    match (exact, fits) {
        (true, true) => format!("{data_type} bin sortkey"),
        (true, false) => format!("{data_type} bin"),
        (false, _) => data_type.to_string(),
    }
}

fn unsupported(description: &str) -> (DataType, String) {
    (DataType::Utf8, format!("{UNSUPPORTED_PREFIX}{description}"))
}

/// The unsupported type's description, if `remote_type` is one.
pub(crate) fn unsupported_type(remote_type: &str) -> Option<&str> {
    remote_type.strip_prefix(UNSUPPORTED_PREFIX)
}

/// The `DATA_TYPE` part of a remote type tag.
pub(crate) fn base_type(remote_type: &str) -> &str {
    remote_type.split(' ').next().unwrap_or_default()
}

/// Whether a remote type tag marks an unsigned integer.
pub(crate) fn is_unsigned(remote_type: &str) -> bool {
    remote_type.split(' ').any(|t| t == "unsigned")
}

/// Whether a remote type tag marks a text column with an exact collation.
pub(crate) fn has_exact_collation(remote_type: &str) -> bool {
    remote_type.split(' ').skip(1).any(|t| t == "bin")
}

/// Whether a remote type tag marks a column whose server wants a timestamp
/// literal written as a cast.
pub(crate) fn wants_cast_literal(remote_type: &str) -> bool {
    remote_type.split(' ').skip(1).any(|t| t == "castliteral")
}

/// Whether a remote type tag marks a text column whose values all fit in
/// the server's sort key (`max_sort_length`).
pub(crate) fn fits_sort_key(remote_type: &str) -> bool {
    remote_type.split(' ').skip(1).any(|t| t == "sortkey")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta<'a>(data_type: &'a str, column_type: &'a str) -> ColumnMeta<'a> {
        ColumnMeta {
            data_type,
            column_type,
            ..Default::default()
        }
    }

    #[test]
    fn integers_follow_trino() {
        let cases = [
            ("tinyint", "tinyint(1)", DataType::Int8, "tinyint"),
            (
                "tinyint",
                "tinyint unsigned",
                DataType::Int16,
                "tinyint unsigned",
            ),
            ("smallint", "smallint", DataType::Int16, "smallint"),
            (
                "smallint",
                "smallint unsigned",
                DataType::Int32,
                "smallint unsigned",
            ),
            (
                "mediumint",
                "mediumint unsigned",
                DataType::Int32,
                "mediumint unsigned",
            ),
            ("int", "int", DataType::Int32, "int"),
            ("int", "int unsigned", DataType::Int64, "int unsigned"),
            ("bigint", "bigint", DataType::Int64, "bigint"),
            (
                "bigint",
                "bigint unsigned",
                DataType::Decimal128 {
                    precision: 20,
                    scale: 0,
                },
                "bigint unsigned",
            ),
        ];
        for (dt, ct, want, tag) in cases {
            assert_eq!(map_type(&meta(dt, ct)), (want, tag.to_string()), "{ct}");
        }
        assert!(is_unsigned("bigint unsigned"));
        assert!(!is_unsigned("bigint"));
        assert_eq!(base_type("bigint unsigned"), "bigint");
    }

    #[test]
    fn decimals_and_floats() {
        let d = ColumnMeta {
            precision: Some(15),
            scale: Some(2),
            ..meta("decimal", "decimal(15,2)")
        };
        assert_eq!(
            map_type(&d),
            (
                DataType::Decimal128 {
                    precision: 15,
                    scale: 2
                },
                "decimal".into()
            )
        );
        let wide = ColumnMeta {
            precision: Some(65),
            scale: Some(2),
            ..meta("decimal", "decimal(65,2)")
        };
        assert_eq!(map_type(&wide).1, "!decimal(65,2)");
        assert_eq!(map_type(&meta("float", "float")).0, DataType::Float32);
        assert_eq!(map_type(&meta("double", "double")).0, DataType::Float64);
    }

    #[test]
    fn text_collations() {
        let text = |collation, pad| ColumnMeta {
            char_length: Some(25),
            collation: Some(collation),
            pad_attribute: Some(pad),
            ..meta("varchar", "varchar(25)")
        };
        assert_eq!(
            map_type(&text("utf8mb4_0900_ai_ci", "NO PAD")),
            (DataType::Utf8, "varchar".into())
        );
        assert_eq!(map_type(&text("utf8mb4_bin", "PAD SPACE")).1, "varchar");
        assert_eq!(
            map_type(&text("utf8mb4_0900_bin", "NO PAD")).1,
            "varchar bin"
        );
        assert!(has_exact_collation("varchar bin"));
        assert!(!has_exact_collation("varchar"));
        let c = ColumnMeta {
            char_length: Some(10),
            collation: Some("utf8mb4_0900_bin"),
            pad_attribute: Some("NO PAD"),
            ..meta("char", "char(10)")
        };
        assert_eq!(map_type(&c), (DataType::Char(10), "char bin".into()));
    }

    #[test]
    fn other_products() {
        let text = |product, data_type, collation| {
            map_type(&ColumnMeta {
                product,
                char_length: Some(5),
                octet_length: Some(20),
                max_sort_length: Some(1024),
                collation,
                ..meta(data_type, data_type)
            })
            .1
        };
        let maria = |collation| text(Product::MariaDb, "varchar", Some(collation));
        assert_eq!(maria("utf8mb4_nopad_bin"), "varchar bin sortkey");
        assert_eq!(maria("utf8mb4_bin"), "varchar");
        assert_eq!(maria("utf8mb4_general_nopad_ci"), "varchar");
        // UTF-16 byte order is not code-point order.
        assert_eq!(maria("utf16_nopad_bin"), "varchar");
        for product in [Product::StarRocks, Product::Doris] {
            assert_eq!(text(product, "varchar", None), "varchar bin sortkey");
            assert_eq!(text(product, "char", None), "char");
            let large = ColumnMeta {
                product,
                ..meta("bigint unsigned", "bigint(20) unsigned")
            };
            assert_eq!(map_type(&large).1, "!largeint");
            let array = ColumnMeta {
                product,
                ..meta("array", "array<int(11)>")
            };
            assert_eq!(map_type(&array).1, "!array<int(11)>");
        }
        let datetime = |product| {
            map_type(&ColumnMeta {
                product,
                ..meta("datetime", "datetime")
            })
            .1
        };
        assert!(wants_cast_literal(&datetime(Product::StarRocks)));
        assert_eq!(datetime(Product::Doris), "datetime");
    }

    #[test]
    fn sort_key_fit() {
        let exact = |data_type, octet_length| ColumnMeta {
            collation: Some("utf8mb4_0900_bin"),
            pad_attribute: Some("NO PAD"),
            octet_length,
            max_sort_length: Some(1024),
            ..meta(data_type, data_type)
        };
        let tag = |data_type, octet_length| map_type(&exact(data_type, octet_length)).1;
        // varchar(256) in utf8mb4 is 1024 bytes; varchar(257) is 1028.
        assert_eq!(tag("varchar", Some(1024)), "varchar bin sortkey");
        assert_eq!(tag("varchar", Some(1028)), "varchar bin");
        assert_eq!(tag("tinytext", Some(255)), "tinytext bin sortkey");
        assert_eq!(tag("text", Some(65535)), "text bin");
        assert_eq!(tag("longtext", Some(4294967295)), "longtext bin");
        assert_eq!(tag("varchar", None), "varchar bin");
        let unknown = ColumnMeta {
            max_sort_length: None,
            ..exact("varchar", Some(40))
        };
        assert_eq!(map_type(&unknown).1, "varchar bin");
        let ci = ColumnMeta {
            collation: Some("utf8mb4_0900_ai_ci"),
            ..exact("varchar", Some(40))
        };
        assert_eq!(map_type(&ci).1, "varchar");
        assert!(fits_sort_key("varchar bin sortkey"));
        assert!(has_exact_collation("varchar bin sortkey"));
        assert!(!fits_sort_key("varchar bin"));
    }

    #[test]
    fn other_types() {
        let bit1 = ColumnMeta {
            precision: Some(1),
            ..meta("bit", "bit(1)")
        };
        assert_eq!(map_type(&bit1).0, DataType::Boolean);
        let bit8 = ColumnMeta {
            precision: Some(8),
            ..meta("bit", "bit(8)")
        };
        assert_eq!(map_type(&bit8).1, "!bit(8)");
        assert_eq!(map_type(&meta("blob", "blob")).0, DataType::Binary);
        assert_eq!(
            map_type(&meta("json", "json")),
            (DataType::Utf8, "json".into())
        );
        assert_eq!(
            map_type(&meta("enum", "enum('a','b')")),
            (DataType::Utf8, "enum".into())
        );
        assert_eq!(
            map_type(&meta("timestamp", "timestamp(6)")).0,
            DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: Some("UTC".into())
            }
        );
        assert_eq!(
            map_type(&meta("datetime", "datetime")).0,
            DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None
            }
        );
        let (t, tag) = map_type(&meta("time", "time(3)"));
        assert_eq!(t, DataType::Utf8);
        assert_eq!(unsupported_type(&tag), Some("time(3)"));
        assert_eq!(unsupported_type("int"), None);
        assert_eq!(map_type(&meta("geometry", "geometry")).1, "!geometry");
    }
}
