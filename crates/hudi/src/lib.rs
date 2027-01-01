//! Apache Hudi copy-on-write tables for Arneb, read-only.
//!
//! The table's properties ([`config`]) say what kind of table it is, its
//! timeline ([`timeline`]) which commits completed, and the names of its data
//! files which commit wrote them. From these, [`snapshot`] finds the files
//! that hold the table's rows; they are read through the shared Parquet scan
//! ([`arneb_connectors::parquet_scan`]), like Delta Lake's and Iceberg's.
//!
//! What a query reads is chosen when it is planned and travels in the plan,
//! so every node reads the same files.
//!
//! A table that needs more, a merge-on-read table above all, is an error that
//! says so, never wrong rows.

mod commit;
mod config;
mod datasource;
mod partition;
mod schema;
mod snapshot;
mod table;
mod timeline;

pub use datasource::HudiDataSource;
pub use table::{HudiTable, HudiTableProvider, HudiTables};
