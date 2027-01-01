//! Which server answers behind the MySQL protocol.
//!
//! MariaDB, StarRocks and Doris accept MySQL clients but differ from MySQL
//! in their metadata and in what they compute, and their version numbers
//! say nothing about that: StarRocks calls itself `8.0.33`, Doris `5.7.99`.

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Row};

/// The product behind the MySQL protocol.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Product {
    /// MySQL, and any server not recognized as one of the others.
    #[default]
    Mysql,
    /// MariaDB.
    MariaDb,
    /// StarRocks.
    StarRocks,
    /// Apache Doris.
    Doris,
}

impl std::fmt::Display for Product {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Mysql => "MySQL",
            Self::MariaDb => "MariaDB",
            Self::StarRocks => "StarRocks",
            Self::Doris => "Doris",
        })
    }
}

impl Product {
    /// Asks the server what it is, without a statement any of them refuses.
    pub(crate) async fn detect(conn: &mut Conn) -> mysql_async::Result<Self> {
        let names: Option<(String, String)> = conn
            .query_first("SELECT VERSION(), @@version_comment")
            .await?;
        let (version, comment) = names.unwrap_or_default();
        if let Some(product) = Self::from_names(&version, &comment) {
            return Ok(product);
        }
        // StarRocks names itself in neither; only it has this variable
        // (Doris, which grew from the same code, is recognized above).
        let dop: Option<Row> = conn
            .query_first("SHOW VARIABLES LIKE 'pipeline_dop'")
            .await?;
        Ok(if dop.is_some() {
            Self::StarRocks
        } else {
            Self::Mysql
        })
    }

    fn from_names(version: &str, comment: &str) -> Option<Self> {
        let has = |name: &str| {
            [version, comment]
                .iter()
                .any(|s| s.to_ascii_lowercase().contains(name))
        };
        if has("mariadb") {
            Some(Self::MariaDb)
        } else if has("starrocks") {
            Some(Self::StarRocks)
        } else if has("doris") {
            Some(Self::Doris)
        } else {
            None
        }
    }

    /// StarRocks and Doris: columnar engines that compare strings by their
    /// bytes, have no `@@max_sort_length`, and carry at most 38 digits in a
    /// decimal.
    pub(crate) fn is_columnar(self) -> bool {
        matches!(self, Self::StarRocks | Self::Doris)
    }

    /// Whether `information_schema.COLLATIONS` has `PAD_ATTRIBUTE`. MariaDB
    /// says it in the collation's name instead; StarRocks and Doris have
    /// one string comparison.
    pub(crate) fn has_pad_attribute(self) -> bool {
        self == Self::Mysql
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn products_by_name() {
        let cases = [
            ("8.4.13", "MySQL Community Server - GPL", None),
            ("8.0.36-28", "Percona Server (GPL), Release 28", None),
            (
                "11.8.10-MariaDB-ubu2404",
                "mariadb.org binary distribution",
                Some(Product::MariaDb),
            ),
            (
                "5.7.99",
                "doris version doris-4.1.5-release-917b20be838",
                Some(Product::Doris),
            ),
            // Told apart from MySQL by a variable.
            ("8.0.33", "4.2.1-fa60c05", None),
        ];
        for (version, comment, want) in cases {
            assert_eq!(Product::from_names(version, comment), want, "{comment}");
        }
    }
}
