//! Oracle Database connector: one service (a pluggable database) of a remote
//! server mounted as a read-only Arneb catalog (`[[catalogs]] type =
//! "oracle"`).
//!
//! - Discovery and type mapping from the `ALL_*` dictionary views
//!   ([`OracleCatalog`]). Names stored in upper case are shown in lower case.
//! - Filter / projection / limit pushdown through the shared
//!   [`arneb_rdbms`] framework with [`OracleDialect`]. The empty string is
//!   NULL in Oracle, so no comparison with one is sent.
//! - Primary-key range splits planned on the coordinator.
//! - Reads with Oracle's own pure-Rust driver (`oracledb`), which decodes
//!   into Arrow and needs no Oracle client libraries.
//!
//! See `docs/connectors/oracle.md`.

mod catalog;
mod client;
mod config;
mod decode;
mod dialect;
mod source;
mod types;

pub use arneb_rdbms::tls::SslMode;
pub use catalog::{OracleCatalog, OracleSchema, OracleTable};
pub use config::{
    OracleConfig, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_SPLITS,
    DEFAULT_POOL_WAIT_TIMEOUT_SECS, DEFAULT_SPLIT_MIN_ROWS, DEFAULT_UNCONSTRAINED_NUMERIC_SCALE,
};
pub use dialect::OracleDialect;
pub use source::{OracleConnectorFactory, OracleDataSource};
