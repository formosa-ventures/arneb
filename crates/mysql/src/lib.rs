//! MySQL connector: a remote MySQL server mounted as a read-only Arneb
//! catalog (`[[catalogs]] type = "mysql"`), each database a schema.
//!
//! - Discovery and type mapping from `information_schema` ([`MysqlCatalog`]),
//!   following Trino's MySQL type mapping.
//! - Filter / projection / limit pushdown through the shared
//!   [`arneb_rdbms`] framework with [`MysqlDialect`], which keeps string
//!   comparisons local unless the column's collation compares bytes exactly.
//! - Primary-key range splits planned on the coordinator.
//! - Reads over the binary protocol (`mysql_async`), decoded straight into
//!   Arrow builders.
//!
//! MariaDB, StarRocks and Doris speak the same protocol and are read
//! through this catalog too; [`Product`] holds how they differ.
//!
//! See `docs/connectors/mysql.md`.

mod catalog;
mod config;
mod decode;
mod dialect;
mod product;
mod pushdown;
mod source;
mod time;
mod types;

pub use arneb_rdbms::tls::SslMode;
pub use catalog::{MysqlCatalog, MysqlSchema, MysqlTable};
pub use config::{
    MysqlConfig, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_SPLITS,
    DEFAULT_POOL_WAIT_TIMEOUT_SECS, DEFAULT_SPLIT_MIN_ROWS,
};
pub use dialect::MysqlDialect;
pub use product::Product;
pub use source::{MysqlConnectorFactory, MysqlDataSource};

/// A driver error as text. Server errors carry MySQL's code and message;
/// nothing here contains connection credentials.
pub(crate) fn mysql_error(e: &mysql_async::Error) -> String {
    match e {
        mysql_async::Error::Server(s) => {
            format!("ERROR {} ({}): {}", s.code, s.state, s.message)
        }
        // A URL error can echo URL parts; the config was validated before
        // any connection, so this is not expected.
        mysql_async::Error::Url(_) => "invalid connection_url".to_string(),
        other => {
            let mut msg = other.to_string();
            let mut source = std::error::Error::source(other);
            while let Some(s) = source {
                let text = s.to_string();
                if !msg.contains(&text) {
                    msg.push_str(": ");
                    msg.push_str(&text);
                }
                source = s.source();
            }
            msg
        }
    }
}
