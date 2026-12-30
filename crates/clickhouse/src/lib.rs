//! ClickHouse connector: a remote ClickHouse server mounted as a read-only
//! Arneb catalog (`[[catalogs]] type = "clickhouse"`), each database a
//! schema.
//!
//! - Discovery and type mapping from `system.databases`, `system.tables` and
//!   `system.columns` ([`ClickhouseCatalog`]).
//! - Filter / projection / limit pushdown through the shared
//!   [`arneb_rdbms`] framework with [`ClickhouseDialect`].
//! - Aggregates that ClickHouse computes exactly as Arneb does run there.
//! - Reads over the HTTP interface with `FORMAT ArrowStream`: the answer is
//!   already Arrow and is decoded as it arrives.
//!
//! See `docs/connectors/clickhouse.md`.

mod catalog;
mod client;
mod config;
mod decode;
mod dialect;
mod pushdown;
mod source;
mod types;

pub use catalog::{ClickhouseCatalog, ClickhouseSchema, ClickhouseTable};
pub use config::{
    ClickhouseConfig, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_MAX_CONNECTIONS,
    DEFAULT_POOL_WAIT_TIMEOUT_SECS,
};
pub use dialect::ClickhouseDialect;
pub use source::{ClickhouseConnectorFactory, ClickhouseDataSource};
