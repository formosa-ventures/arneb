//! `read_delta('path')`: a table that a query names by its directory.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{FileResolver, FileScanRequest, FileSink, FileWriteRequest, TableProvider};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::DataSource;
use async_trait::async_trait;

use crate::table::DeltaTables;

/// The catalog name in the [`TableReference`] of a `read_delta` scan. Only
/// [`DeltaConnectorFactory`] is registered under it, never a catalog, so SQL
/// cannot name it.
pub const DELTA_CATALOG: &str = "$delta";

/// Resolves `read_delta` on the planning node, and leaves every other file
/// request to another resolver.
#[derive(Debug)]
pub struct DeltaFilesResolver {
    files: Arc<dyn FileResolver>,
    tables: Arc<DeltaTables>,
}

impl DeltaFilesResolver {
    /// `files` gets the requests that are not for Delta tables.
    pub fn new(files: Arc<dyn FileResolver>, tables: Arc<DeltaTables>) -> Self {
        Self { files, tables }
    }
}

#[async_trait]
impl FileResolver for DeltaFilesResolver {
    async fn resolve(
        &self,
        request: &FileScanRequest,
    ) -> Result<(TableReference, Arc<dyn TableProvider>), CatalogError> {
        if request.format.as_deref() != Some("delta") {
            return self.files.resolve(request).await;
        }
        let path = &request.path;
        if let Some((option, _)) = request.options.first() {
            return Err(CatalogError::Files(format!(
                "read_delta: unknown option {option}; it takes no options"
            )));
        }
        let provider = self.tables.provider(path, None).await;
        let provider =
            provider.map_err(|e| CatalogError::Files(format!("read_delta('{path}'): {e}")))?;
        let reference = TableReference {
            catalog: Some(DELTA_CATALOG.to_string()),
            schema: Some("delta".to_string()),
            table: path.clone(),
        };
        Ok((reference, provider))
    }

    async fn create(&self, request: &FileWriteRequest) -> Result<Box<dyn FileSink>, CatalogError> {
        self.files.create(request).await
    }
}

/// Builds the data source of a `read_delta` scan, on any node, from its
/// planned properties.
#[derive(Debug)]
pub struct DeltaConnectorFactory {
    tables: Arc<DeltaTables>,
}

impl DeltaConnectorFactory {
    /// A factory that shares what planning read with `tables`.
    pub fn new(tables: Arc<DeltaTables>) -> Self {
        Self { tables }
    }
}

#[async_trait]
impl ConnectorFactory for DeltaConnectorFactory {
    fn name(&self) -> &str {
        DELTA_CATALOG
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        _schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        match self.tables.data_source(properties).await {
            Some(source) => source,
            None => Err(ConnectorError::ReadError(format!(
                "the plan has no directory for the Delta table '{}'",
                table.table
            ))),
        }
    }
}
