//! The catalog an embedded connection reads: one schema in which in-memory
//! tables (registered batches and `CREATE TABLE`) and registered files sit
//! side by side, so SQL names either kind without a catalog prefix.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arneb_catalog::{CatalogProvider, SchemaProvider, TableProvider};
use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::file::{FileConnectorFactory, FileSchema};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::{ConnectorFactory, DDLProvider};
use arneb_execution::DataSource;
use async_trait::async_trait;

/// The catalog every embedded connection resolves unqualified names in.
pub(crate) const CATALOG: &str = "memory";
/// Its only schema.
pub(crate) const SCHEMA: &str = "default";

/// In-memory tables and registered files of one connection.
pub(crate) struct LocalTables {
    pub(crate) memory: Arc<MemorySchema>,
    memory_catalog: Arc<MemoryCatalog>,
    pub(crate) files: Arc<FileConnectorFactory>,
}

impl LocalTables {
    pub(crate) fn new(files: Arc<FileConnectorFactory>) -> Self {
        let memory = Arc::new(MemorySchema::new());
        let memory_catalog = Arc::new(MemoryCatalog::new());
        memory_catalog.register_schema(SCHEMA, Arc::clone(&memory));
        Self {
            memory,
            memory_catalog,
            files,
        }
    }

    /// The catalog to register under [`CATALOG`].
    pub(crate) fn catalog(self: &Arc<Self>) -> Arc<dyn CatalogProvider> {
        Arc::new(LocalCatalog(Arc::clone(self)))
    }

    /// The connector to register under [`CATALOG`].
    pub(crate) fn connector(self: &Arc<Self>) -> Arc<dyn ConnectorFactory> {
        Arc::new(LocalConnector {
            tables: Arc::clone(self),
            memory: MemoryConnectorFactory::new(Arc::clone(&self.memory_catalog), SCHEMA),
        })
    }

    /// The schema every table of the connection sits in.
    pub(crate) fn schema(self: &Arc<Self>) -> Arc<dyn SchemaProvider> {
        Arc::new(LocalSchema(Arc::clone(self)))
    }

    pub(crate) fn has_memory_table(&self, name: &str) -> bool {
        self.memory.get_memory_table(name).is_some()
    }

    pub(crate) async fn has_file_table(&self, name: &str) -> bool {
        FileSchema::new(Arc::clone(&self.files))
            .table(name)
            .await
            .is_some()
    }
}

struct LocalCatalog(Arc<LocalTables>);

impl fmt::Debug for LocalCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalCatalog")
    }
}

#[async_trait]
impl CatalogProvider for LocalCatalog {
    async fn schema_names(&self) -> Vec<String> {
        vec![SCHEMA.to_string()]
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        (name == SCHEMA).then(|| self.0.schema())
    }
}

struct LocalSchema(Arc<LocalTables>);

impl fmt::Debug for LocalSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalSchema")
    }
}

#[async_trait]
impl SchemaProvider for LocalSchema {
    async fn table_names(&self) -> Vec<String> {
        let mut names = self.0.memory.table_names().await;
        names.extend(
            FileSchema::new(Arc::clone(&self.0.files))
                .table_names()
                .await,
        );
        names.sort();
        names.dedup();
        names
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.0.memory.table(name).await {
            Some(table) => Some(table),
            None => FileSchema::new(Arc::clone(&self.0.files)).table(name).await,
        }
    }

    fn canonical_name(&self) -> Option<String> {
        None
    }
}

/// Reads a scanned table through the memory or the file connector, by
/// which one holds its name.
struct LocalConnector {
    tables: Arc<LocalTables>,
    memory: MemoryConnectorFactory,
}

impl fmt::Debug for LocalConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalConnector")
    }
}

#[async_trait]
impl ConnectorFactory for LocalConnector {
    fn name(&self) -> &str {
        "local"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        if self.tables.has_memory_table(&table.table) {
            self.memory
                .create_data_source(table, schema, properties)
                .await
        } else {
            self.tables
                .files
                .create_data_source(table, schema, properties)
                .await
        }
    }

    /// `CREATE TABLE`, `INSERT INTO` and friends write in-memory tables.
    fn ddl_provider(&self) -> Option<Arc<dyn DDLProvider>> {
        self.memory.ddl_provider()
    }
}
