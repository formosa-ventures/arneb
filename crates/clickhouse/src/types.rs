//! ClickHouse type → Arneb type mapping.
//!
//! A column's type arrives as text (`system.columns.type`), for example
//! `LowCardinality(Nullable(String))`. `Nullable`, `LowCardinality` and
//! `SimpleAggregateFunction` are looked through.
//!
//! [`RemoteColumn::remote_type`](arneb_rdbms::RemoteColumn) holds a
//! [`Kind`], which tells the dialect how to read the column and whether a
//! filter on it may run in ClickHouse.

use arneb_common::types::{DataType, TimeUnit};

/// The largest decimal precision Arneb carries (Decimal128).
const MAX_PRECISION: u8 = 38;

/// How a column is read and compared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    Bool,
    /// Any integer up to 64 bits, signed or not.
    Int,
    Float,
    Decimal,
    /// `String`.
    Str,
    /// `FixedString(n)`: ClickHouse ignores trailing NUL bytes when it
    /// compares one, Arneb does not.
    FixedStr,
    /// A type read as its text form (`Enum`, `UUID`, `IPv4`, `IPv6`).
    Text,
    Date,
    /// An instant with up to microseconds: a `DateTime` or `DateTime64` with
    /// a time zone of its own, or any on a server whose zone is UTC.
    Instant,
    /// The same with 7 to 9 fractional digits.
    InstantNanos,
    /// A `DateTime` or `DateTime64` without a time zone of its own, on a
    /// server in this zone, which is not UTC: read as that zone's wall
    /// clock.
    Wall(String),
    /// The same with 7 to 9 fractional digits.
    WallNanos(String),
}

impl Kind {
    pub(crate) fn tag(&self) -> String {
        match self {
            Kind::Bool => "bool".into(),
            Kind::Int => "int".into(),
            Kind::Float => "float".into(),
            Kind::Decimal => "decimal".into(),
            Kind::Str => "string".into(),
            Kind::FixedStr => "fixedstring".into(),
            Kind::Text => "text".into(),
            Kind::Date => "date".into(),
            Kind::Instant => "instant".into(),
            Kind::InstantNanos => "instant_nanos".into(),
            Kind::Wall(zone) => format!("wall {zone}"),
            Kind::WallNanos(zone) => format!("wall_nanos {zone}"),
        }
    }

    pub(crate) fn from_tag(tag: &str) -> Option<Self> {
        Some(match tag {
            "bool" => Kind::Bool,
            "int" => Kind::Int,
            "float" => Kind::Float,
            "decimal" => Kind::Decimal,
            "string" => Kind::Str,
            "fixedstring" => Kind::FixedStr,
            "text" => Kind::Text,
            "date" => Kind::Date,
            "instant" => Kind::Instant,
            "instant_nanos" => Kind::InstantNanos,
            _ => match tag.split_once(' ')? {
                ("wall", zone) => Kind::Wall(zone.into()),
                ("wall_nanos", zone) => Kind::WallNanos(zone.into()),
                _ => return None,
            },
        })
    }
}

/// A column Arneb can read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Mapped {
    pub(crate) data_type: DataType,
    pub(crate) nullable: bool,
    pub(crate) kind: Kind,
}

/// Maps a ClickHouse type on a server whose time zone is `server_zone`, or
/// `None` when Arneb cannot read it.
pub(crate) fn map_type(remote: &str, server_zone: &str) -> Option<Mapped> {
    let mut nullable = false;
    let mut ty = remote.trim();
    loop {
        match call(ty) {
            Some(("Nullable", args)) => {
                nullable = true;
                ty = args.trim();
            }
            Some(("LowCardinality", args)) => ty = args.trim(),
            Some(("SimpleAggregateFunction", args)) => match split_args(args)[..] {
                [_, value] => ty = value,
                _ => return None,
            },
            _ => break,
        }
    }
    let (data_type, kind) = map_plain(ty, server_zone)?;
    Some(Mapped {
        data_type,
        nullable,
        kind,
    })
}

fn map_plain(ty: &str, server_zone: &str) -> Option<(DataType, Kind)> {
    let (name, args) = match call(ty) {
        Some((name, args)) => (name, split_args(args)),
        None => (ty, Vec::new()),
    };
    Some(match (name, args.as_slice()) {
        ("Bool", []) => (DataType::Boolean, Kind::Bool),
        ("Int8", []) => (DataType::Int8, Kind::Int),
        ("UInt8" | "Int16", []) => (DataType::Int16, Kind::Int),
        ("UInt16" | "Int32", []) => (DataType::Int32, Kind::Int),
        ("UInt32" | "Int64", []) => (DataType::Int64, Kind::Int),
        ("UInt64", []) => (
            DataType::Decimal128 {
                precision: 20,
                scale: 0,
            },
            Kind::Int,
        ),
        ("Float32", []) => (DataType::Float32, Kind::Float),
        ("Float64", []) => (DataType::Float64, Kind::Float),
        ("Decimal", [precision, scale]) => {
            let precision: u8 = precision.parse().ok()?;
            let scale: i8 = scale.parse().ok()?;
            if precision > MAX_PRECISION {
                return None;
            }
            (DataType::Decimal128 { precision, scale }, Kind::Decimal)
        }
        ("String", []) => (DataType::Utf8, Kind::Str),
        ("FixedString", [_]) => (DataType::Utf8, Kind::FixedStr),
        ("Enum8" | "Enum16", _) | ("UUID" | "IPv4" | "IPv6", []) => (DataType::Utf8, Kind::Text),
        ("Date" | "Date32", []) => (DataType::Date32, Kind::Date),
        ("DateTime", zone @ ([] | [_])) => timestamp(false, zone.first().copied(), server_zone),
        ("DateTime64", [precision, zone @ ..]) if zone.len() <= 1 => {
            let precision: u8 = precision.parse().ok()?;
            timestamp(precision > 6, zone.first().copied(), server_zone)
        }
        _ => return None,
    })
}

/// A column with a time zone of its own is an instant. One without is what
/// ClickHouse shows for it: the wall clock in the server's zone.
fn timestamp(nanos: bool, own_zone: Option<&str>, server_zone: &str) -> (DataType, Kind) {
    let data_type = DataType::Timestamp {
        unit: if nanos {
            TimeUnit::Nanosecond
        } else {
            TimeUnit::Microsecond
        },
        timezone: own_zone.map(|_| "UTC".to_string()),
    };
    let kind = match (own_zone.is_some() || is_utc(server_zone), nanos) {
        (true, false) => Kind::Instant,
        (true, true) => Kind::InstantNanos,
        (false, false) => Kind::Wall(server_zone.to_string()),
        (false, true) => Kind::WallNanos(server_zone.to_string()),
    };
    (data_type, kind)
}

fn is_utc(zone: &str) -> bool {
    matches!(
        zone,
        "UTC" | "Etc/UTC" | "UCT" | "Etc/UCT" | "Zulu" | "Etc/Zulu" | "GMT" | "Etc/GMT"
    )
}

/// `Name(args)` as its two parts.
fn call(ty: &str) -> Option<(&str, &str)> {
    let (name, rest) = ty.split_once('(')?;
    Some((name.trim(), rest.strip_suffix(')')?))
}

/// The arguments of a type, split at the commas outside parentheses and
/// quoted strings.
fn split_args(args: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let (mut depth, mut quoted, mut escaped, mut start) = (0usize, false, false, 0);
    for (i, c) in args.char_indices() {
        if quoted {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '\'' => quoted = false,
                _ => {}
            }
            continue;
        }
        match c {
            '\'' => quoted = true,
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                out.push(args[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(args[start..].trim());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapped(remote: &str) -> (DataType, bool, String) {
        let m = map_type(remote, "UTC").unwrap_or_else(|| panic!("{remote}"));
        (m.data_type, m.nullable, m.kind.tag())
    }

    fn ts(unit: TimeUnit, timezone: Option<&str>) -> DataType {
        DataType::Timestamp {
            unit,
            timezone: timezone.map(String::from),
        }
    }

    #[test]
    fn numbers() {
        let dec = |precision, scale| DataType::Decimal128 { precision, scale };
        for (remote, want, tag) in [
            ("Bool", DataType::Boolean, "bool"),
            ("Int8", DataType::Int8, "int"),
            ("UInt8", DataType::Int16, "int"),
            ("Int16", DataType::Int16, "int"),
            ("UInt16", DataType::Int32, "int"),
            ("Int32", DataType::Int32, "int"),
            ("UInt32", DataType::Int64, "int"),
            ("Int64", DataType::Int64, "int"),
            ("UInt64", dec(20, 0), "int"),
            ("Float32", DataType::Float32, "float"),
            ("Float64", DataType::Float64, "float"),
            ("Decimal(15, 2)", dec(15, 2), "decimal"),
            ("Decimal(38, 0)", dec(38, 0), "decimal"),
        ] {
            assert_eq!(mapped(remote), (want, false, tag.into()), "{remote}");
        }
    }

    #[test]
    fn wrappers_are_looked_through() {
        assert_eq!(
            mapped("LowCardinality(Nullable(String))"),
            (DataType::Utf8, true, "string".into())
        );
        assert_eq!(
            mapped("Nullable(Decimal(9, 3))"),
            (
                DataType::Decimal128 {
                    precision: 9,
                    scale: 3
                },
                true,
                "decimal".into()
            )
        );
        assert_eq!(
            mapped("SimpleAggregateFunction(sum, Int64)"),
            (DataType::Int64, false, "int".into())
        );
        assert_eq!(
            mapped("SimpleAggregateFunction(anyLast, Nullable(DateTime64(3, 'UTC')))"),
            (
                ts(TimeUnit::Microsecond, Some("UTC")),
                true,
                "instant".into()
            )
        );
    }

    #[test]
    fn text_types() {
        assert_eq!(mapped("FixedString(3)").2, "fixedstring");
        for remote in [
            "UUID",
            "IPv4",
            "IPv6",
            "Enum8('a' = 1, 'b)' = 2)",
            "Enum16('it\\'s, (' = -5)",
        ] {
            assert_eq!(
                mapped(remote),
                (DataType::Utf8, false, "text".into()),
                "{remote}"
            );
        }
    }

    #[test]
    fn dates_and_times() {
        let us = TimeUnit::Microsecond;
        let ns = TimeUnit::Nanosecond;
        assert_eq!(mapped("Date").0, DataType::Date32);
        assert_eq!(mapped("Date32").0, DataType::Date32);
        for (remote, zone, want, tag) in [
            ("DateTime", "UTC", ts(us, None), "instant"),
            ("DateTime", "Asia/Taipei", ts(us, None), "wall Asia/Taipei"),
            (
                "DateTime('Asia/Taipei')",
                "UTC",
                ts(us, Some("UTC")),
                "instant",
            ),
            (
                "DateTime('Asia/Taipei')",
                "Asia/Taipei",
                ts(us, Some("UTC")),
                "instant",
            ),
            ("DateTime64(3)", "Etc/UTC", ts(us, None), "instant"),
            ("DateTime64(9)", "UTC", ts(ns, None), "instant_nanos"),
            (
                "DateTime64(9)",
                "Europe/Paris",
                ts(ns, None),
                "wall_nanos Europe/Paris",
            ),
            (
                "DateTime64(6, 'Europe/Paris')",
                "Asia/Taipei",
                ts(us, Some("UTC")),
                "instant",
            ),
        ] {
            let m = map_type(remote, zone).unwrap();
            assert_eq!((m.data_type, m.kind.tag()), (want, tag.into()), "{remote}");
        }
    }

    #[test]
    fn tags_round_trip() {
        for kind in [
            Kind::Bool,
            Kind::Int,
            Kind::Float,
            Kind::Decimal,
            Kind::Str,
            Kind::FixedStr,
            Kind::Text,
            Kind::Date,
            Kind::Instant,
            Kind::InstantNanos,
            Kind::Wall("Asia/Taipei".into()),
            Kind::WallNanos("Asia/Taipei".into()),
        ] {
            assert_eq!(Kind::from_tag(&kind.tag()), Some(kind));
        }
        assert_eq!(Kind::from_tag("varchar"), None);
    }

    #[test]
    fn unreadable_types() {
        for remote in [
            "Int128",
            "UInt256",
            "Decimal(76, 10)",
            "Array(String)",
            "Map(String, Int32)",
            "Tuple(a Int32, b String)",
            "AggregateFunction(sum, Int64)",
            "JSON",
            "Time",
            "BFloat16",
            "Nothing",
            "Point",
            "Nullable(Array(Int8))",
        ] {
            assert_eq!(map_type(remote, "UTC"), None, "{remote}");
        }
    }
}
