//! Hive Metastore connector for Arneb.
//!
//! Discover tables through Apache Hive Metastore or AWS Glue. Read Parquet,
//! ORC and redirected Iceberg tables through the shared storage registry.

pub mod catalog;
pub mod datasource;
pub mod glue;
pub mod hms;
pub mod metastore;
mod orc;
mod types;
mod writes;

pub use types::{hive_type_to_arrow, hive_type_to_data_type};

#[cfg(test)]
mod scan_tests;
