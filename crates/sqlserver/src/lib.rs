//! SQL Server connector: one database of a remote SQL Server mounted as a
//! read-only Arneb catalog (`[[catalogs]] type = "sqlserver"`).
//!
//! - Discovery and type mapping from the `sys` views ([`SqlServerCatalog`]).
//! - Filter / projection / limit pushdown through the shared
//!   [`arneb_rdbms`] framework with [`SqlServerDialect`]. String
//!   comparisons stay in Arneb: SQL Server ignores trailing spaces under
//!   every collation, and case under the default ones.
//! - Primary-key range splits planned on the coordinator.
//! - Reads over TDS (`tiberius`), decoded straight into Arrow builders.
//!
//! See `docs/connectors/sqlserver.md`.

mod catalog;
mod client;
mod config;
mod decode;
mod dialect;
mod source;
mod types;

pub use arneb_rdbms::tls::SslMode;
pub use catalog::{SqlServerCatalog, SqlServerSchema, SqlServerTable};
pub use config::{
    SqlServerConfig, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_SPLITS,
    DEFAULT_POOL_WAIT_TIMEOUT_SECS, DEFAULT_SPLIT_MIN_ROWS,
};
pub use dialect::SqlServerDialect;
pub use source::{SqlServerConnectorFactory, SqlServerDataSource};
