//! Past states of a table, as `FOR VERSION AS OF` and `FOR TIMESTAMP AS OF`
//! name them.

use std::fmt;

/// Table property that marks a scan of a past state of its table, with what
/// the query asked for ([`TableVersion`]'s text). One query can read a table
/// at several versions, and this is what tells their scans apart.
pub const TABLE_VERSION_PROPERTY: &str = "table_version";

/// Table property that marks the scan of [`TableProvider::with_row_ids`]: it
/// has more columns than another scan of the table in the same statement.
///
/// [`TableProvider::with_row_ids`]: crate::TableProvider::with_row_ids
pub const ROW_IDS_PROPERTY: &str = "row_ids";

/// Which past state of a table to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableVersion {
    /// `FOR VERSION AS OF 123`: the version with this ID.
    Id(i64),
    /// `FOR VERSION AS OF 'name'`: the version a tag or branch points to.
    Name(String),
    /// `FOR TIMESTAMP AS OF ...`: the state at this time, in microseconds
    /// since the epoch (UTC).
    Timestamp(i64),
}

impl fmt::Display for TableVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableVersion::Id(id) => write!(f, "FOR VERSION AS OF {id}"),
            TableVersion::Name(name) => {
                write!(f, "FOR VERSION AS OF '{}'", name.replace('\'', "''"))
            }
            TableVersion::Timestamp(micros) => {
                write!(f, "FOR TIMESTAMP AS OF ")?;
                match arrow::temporal_conversions::timestamp_us_to_datetime(*micros) {
                    Some(at) => write!(f, "TIMESTAMP '{}'", at.format("%Y-%m-%d %H:%M:%S%.f UTC")),
                    None => write!(f, "{micros} us"),
                }
            }
        }
    }
}
