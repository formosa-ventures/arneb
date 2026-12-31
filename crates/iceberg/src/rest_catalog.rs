//! An Arneb catalog over an Iceberg REST catalog.
//!
//! Every top-level namespace is a schema. Tables are read from their
//! metadata file, as the ones a Hive Metastore redirects here, with the
//! storage settings of the catalog.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use arneb_catalog::{CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{ConnectorFactory, TableWriteProvider};
use arneb_execution::DataSource;
use tracing::warn;

use crate::catalog::{IcebergTableProvider, METADATA_LOCATION_PARAM, TABLE_TYPE_PARAM};
use crate::metadata_tables::MetadataTable;
use crate::rest::RestClient;
use crate::write_provider::IcebergWriteProvider;

/// How long a name found in a listing is taken to exist. Only names that
/// were found are kept, so a new table is visible at once.
const KNOWN_TTL: Duration = Duration::from_secs(10);
/// Names kept; the map is emptied when it is full.
const KNOWN_MAX: usize = 1024;

/// A namespace, or a table in one.
type Name = (String, Option<String>);

#[derive(Debug)]
struct State {
    client: Arc<RestClient>,
    storage: Arc<StorageRegistry>,
    known: Mutex<HashMap<Name, Instant>>,
}

fn unavailable(e: ConnectorError) -> CatalogError {
    CatalogError::Unavailable(e.to_string())
}

impl State {
    /// Whether the catalog lists exactly this name. A server may answer to
    /// other spellings of a name than the stored one, and access rules are
    /// checked on the stored one, so finding an object is not enough.
    async fn listed(&self, namespace: &str, table: Option<&str>) -> Result<bool, CatalogError> {
        let key: Name = (namespace.to_string(), table.map(str::to_string));
        let known = |now: Instant| {
            let known = self.known.lock().unwrap_or_else(|p| p.into_inner());
            known
                .get(&key)
                .is_some_and(|at| now.duration_since(*at) < KNOWN_TTL)
        };
        if known(Instant::now()) {
            return Ok(true);
        }
        let (names, wanted) = match table {
            None => (self.client.namespaces().await, namespace),
            Some(table) => (self.client.tables(namespace).await, table),
        };
        let found = names.map_err(unavailable)?.iter().any(|n| n == wanted);
        if found {
            let mut known = self.known.lock().unwrap_or_else(|p| p.into_inner());
            if known.len() >= KNOWN_MAX {
                known.clear();
            }
            known.insert(key, Instant::now());
        }
        Ok(found)
    }
}

/// Catalog provider over an Iceberg REST catalog.
#[derive(Debug, Clone)]
pub struct IcebergRestCatalog {
    state: Arc<State>,
}

impl IcebergRestCatalog {
    /// Serve the catalog `client` is connected to, reading table files
    /// through `storage`.
    pub fn new(client: impl Into<Arc<RestClient>>, storage: Arc<StorageRegistry>) -> Self {
        Self {
            state: Arc::new(State {
                client: client.into(),
                storage,
                known: Mutex::new(HashMap::new()),
            }),
        }
    }
}

#[async_trait]
impl CatalogProvider for IcebergRestCatalog {
    async fn schema_names(&self) -> Vec<String> {
        self.try_schema_names().await.unwrap_or_else(|e| {
            warn!("failed to list Iceberg namespaces: {e}");
            Vec::new()
        })
    }

    async fn try_schema_names(&self) -> Result<Vec<String>, CatalogError> {
        self.state.client.namespaces().await.map_err(unavailable)
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.try_schema(name).await.unwrap_or_else(|e| {
            warn!("failed to look up Iceberg namespace '{name}': {e}");
            None
        })
    }

    async fn try_schema(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaProvider>>, CatalogError> {
        if !self.state.listed(name, None).await? {
            return Ok(None);
        }
        Ok(Some(Arc::new(IcebergRestSchema {
            state: self.state.clone(),
            namespace: name.to_string(),
        })))
    }
}

/// One namespace of an [`IcebergRestCatalog`].
#[derive(Debug)]
struct IcebergRestSchema {
    state: Arc<State>,
    namespace: String,
}

#[async_trait]
impl SchemaProvider for IcebergRestSchema {
    async fn table_names(&self) -> Vec<String> {
        self.try_table_names().await.unwrap_or_else(|e| {
            warn!("failed to list Iceberg tables in '{}': {e}", self.namespace);
            Vec::new()
        })
    }

    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        self.state
            .client
            .tables(&self.namespace)
            .await
            .map_err(unavailable)
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.table_if_allowed(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                warn!(
                    "failed to load Iceberg table '{}.{name}': {e}",
                    self.namespace
                );
                None
            }
        }
    }

    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        let (name, metadata_table) = match MetadataTable::split(name) {
            Some((table, which)) if self.state.listed(&self.namespace, Some(table)).await? => {
                (table, Some(which))
            }
            _ if self.state.listed(&self.namespace, Some(name)).await? => (name, None),
            _ => return Ok(TableLookup::Missing),
        };
        if !allowed(&self.namespace, name) {
            return Ok(TableLookup::Denied);
        }
        let qualified = format!("{}.{name}", self.namespace);
        // One table that cannot be read must not look like an outage of the
        // catalog, which would fail every listing it is in.
        let unreadable =
            |e: ConnectorError| CatalogError::TableUnreadable(format!("{qualified}: {e}"));
        let location = match self
            .state
            .client
            .metadata_location(&self.namespace, name)
            .await
        {
            Ok(Some(location)) => location,
            Ok(None) => return Ok(TableLookup::Missing),
            Err(e @ ConnectorError::ConnectionFailed(_)) => return Err(unavailable(e)),
            Err(e) => return Err(unreadable(e)),
        };
        let parameters = HashMap::from([
            (TABLE_TYPE_PARAM.to_string(), "ICEBERG".to_string()),
            (METADATA_LOCATION_PARAM.to_string(), location),
        ]);
        let table = IcebergTableProvider::resolve(&self.state.storage, &qualified, &parameters)
            .await
            .map_err(unreadable)?;
        let table = table.with_canonical_name(self.namespace.clone(), name.to_string());
        Ok(TableLookup::Found(table.or_metadata_table(metadata_table)))
    }

    fn canonical_name(&self) -> Option<String> {
        Some(self.namespace.clone())
    }
}

/// Creates the data sources of an [`IcebergRestCatalog`]'s tables from the
/// metadata location and snapshot in the plan. It does not ask the catalog
/// again, so every node reads what the coordinator planned.
#[derive(Debug)]
pub struct IcebergConnectorFactory {
    storage: Arc<StorageRegistry>,
    writes: Option<Arc<dyn TableWriteProvider>>,
}

impl IcebergConnectorFactory {
    /// Read files through `storage`.
    pub fn new(storage: Arc<StorageRegistry>) -> Self {
        Self {
            storage,
            writes: None,
        }
    }

    /// Also write tables, committing through `client`.
    pub fn with_writes(mut self, client: Arc<RestClient>) -> Self {
        let storage = Arc::clone(&self.storage);
        self.writes = Some(Arc::new(IcebergWriteProvider::new(client, storage)));
        self
    }
}

#[async_trait]
impl ConnectorFactory for IcebergConnectorFactory {
    fn name(&self) -> &str {
        "iceberg"
    }

    fn write_provider(&self) -> Option<Arc<dyn TableWriteProvider>> {
        self.writes.clone()
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        _schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        crate::datasource::create_data_source(&self.storage, table, properties).await
    }
}
