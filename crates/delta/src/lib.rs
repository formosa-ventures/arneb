//! Delta Lake tables for Arneb, read-only.
//!
//! The transaction log is read with [`delta_kernel`]: it finds the last
//! checkpoint, applies the commits after it, checks the table's protocol and
//! names the live files. The files themselves are read through the shared
//! Parquet scan ([`arneb_connectors::parquet_scan`]), like Hive's and
//! Iceberg's, with partition values, column mapping and deletion vectors
//! applied by [`DeltaDataSource`].
//!
//! A table is its directory ([`DeltaTable`]), named in a configuration file, a
//! Hive Metastore ([`DeltaTables`]) or a query ([`DeltaFilesResolver`]). The version a query reads is
//! chosen when it is planned and travels in the plan, so every node reads the
//! same files.
//!
//! A table that needs a reader feature `delta_kernel` does not have is an
//! error naming the feature, never wrong rows.

mod datasource;
mod files;
mod prune;
mod schema;
mod snapshot;
mod table;

pub use datasource::DeltaDataSource;
pub use files::{DeltaConnectorFactory, DeltaFilesResolver, DELTA_CATALOG};
pub use table::{DeltaTable, DeltaTableProvider, DeltaTables};
