//! Connector abstraction traits.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use arneb_catalog::ViewDefinition;
use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_common::CatalogVersion;
use arneb_execution::DataSource;
use async_trait::async_trait;

use crate::write::TableWriteProvider;

/// Track the current source under each execution key for one query or task.
/// Borrow the plan so large partition properties need no extra copies.
#[derive(Default)]
pub struct ScanRegistrations<'a> {
    sources: HashMap<String, ScanSpec<'a>>,
}

#[derive(PartialEq)]
struct ScanSpec<'a> {
    table: &'a TableReference,
    schema: &'a [ColumnInfo],
    properties: &'a HashMap<String, String>,
}

impl<'a> ScanRegistrations<'a> {
    /// Record a scan and return its key when the caller needs to open a source.
    /// Only the latest registration for a key is active in the execution context.
    pub fn record_scan(
        &mut self,
        table: &'a TableReference,
        schema: &'a [ColumnInfo],
        properties: &'a HashMap<String, String>,
    ) -> Option<String> {
        let key = arneb_planner::scan_name(table, properties);
        let spec = ScanSpec {
            table,
            schema,
            properties,
        };

        if self.sources.get(&key) == Some(&spec) {
            return None;
        }

        self.sources.insert(key.clone(), spec);
        Some(key)
    }
}

/// A provider for DDL/DML operations (create, drop, insert, delete).
///
/// Connectors that support write operations implement this trait.
/// Read-only connectors do not need to implement it.
pub trait DDLProvider: Send + Sync + Debug {
    /// Create a new table with the given schema. `table` names the schema
    /// to create it in (the connector's default when unset); a table that
    /// already exists is [`ConnectorError::TableAlreadyExists`].
    fn create_table(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
    ) -> Result<(), ConnectorError>;

    /// Drop an existing table.
    fn drop_table(&self, table: &TableReference) -> Result<(), ConnectorError>;

    /// Insert record batches into an existing table. Returns the number of rows inserted.
    fn insert_into(
        &self,
        table: &TableReference,
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<u64, ConnectorError>;

    /// Delete rows matching a predicate. None means delete all. Returns the number of rows deleted.
    fn delete_from(
        &self,
        table: &TableReference,
        predicate: Option<&str>,
    ) -> Result<u64, ConnectorError>;

    /// Create a table and populate it with the given record batches.
    fn create_table_as_select(
        &self,
        table: &TableReference,
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<(), ConnectorError>;

    /// Create the table `table` with the columns `schema` and the rows of
    /// `batches` (each with those columns), as one change: a reader never
    /// sees the table without its rows. Returns the number of rows. `CREATE
    /// TABLE ... AS SELECT` runs through it.
    ///
    /// The default creates the table, inserts the rows, and drops the table
    /// again when the insert fails; a provider that persists its tables
    /// overrides it to commit both at once.
    fn create_table_with_rows(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        self.create_table(table, schema)?;
        match self.insert_into(table, batches) {
            Ok(rows) => Ok(rows),
            Err(e) => {
                let _ = self.drop_table(table);
                Err(e)
            }
        }
    }

    /// Replace every row of `table` with the rows of `batches`, as one
    /// change. Returns the number of rows removed: the rows before, less
    /// the rows kept. `DELETE ... WHERE` runs through it with the rows
    /// that stay.
    ///
    /// `read` holds the planned properties of the scan `batches` were read
    /// from (empty when unknown). A provider whose table can change
    /// between that scan and this call checks them and fails rather than
    /// replace rows another write added meanwhile.
    ///
    /// The default deletes every row and inserts `batches`; a provider that
    /// persists its tables overrides it to commit both at once.
    fn replace_rows(
        &self,
        table: &TableReference,
        read: &HashMap<String, String>,
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        let _ = read;
        let before = self.delete_from(table, None)?;
        let kept = self.insert_into(table, batches)?;
        Ok(before.saturating_sub(kept))
    }

    /// Create the view `name`. Views and tables share one set of names: one
    /// that is taken is [`ConnectorError::TableAlreadyExists`], unless it is
    /// a view's and `or_replace` is set. The schema then lists the view
    /// ([`arneb_catalog::SchemaProvider::views`]). Unsupported by default.
    fn create_view(
        &self,
        name: &TableReference,
        view: ViewDefinition,
        or_replace: bool,
    ) -> Result<(), ConnectorError> {
        let _ = (view, or_replace);
        Err(ConnectorError::UnsupportedOperation(format!(
            "cannot create view {name}: its catalog keeps no views"
        )))
    }

    /// Drop an existing view. A table of that name is
    /// [`ConnectorError::WrongObjectType`].
    fn drop_view(&self, name: &TableReference) -> Result<(), ConnectorError> {
        Err(crate::relation_errors::view_not_found(name))
    }
}

/// Factory that creates [`DataSource`] instances for a connector type.
#[async_trait]
pub trait ConnectorFactory: Send + Sync + Debug {
    /// Returns the connector type name (e.g., "memory", "file").
    fn name(&self) -> &str;

    /// Return only the scan properties changed by static pruning, or
    /// `None` to keep the original properties. The engine retains the row
    /// filters and skips this hook when scans share a registration key.
    fn prune_scan(
        &self,
        _scan: &arneb_planner::pushdown::ScanPath<'_>,
    ) -> Option<HashMap<String, String>> {
        None
    }

    /// Check the final scan properties after static pruning, before any
    /// source is opened. Also runs for unfiltered and shared scans.
    fn validate_scan(
        &self,
        _table: &TableReference,
        _properties: &HashMap<String, String>,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Creates a data source for the given table.
    ///
    /// `properties` contains connector-specific metadata from the catalog
    /// (e.g., storage location for Hive tables). Connectors that don't
    /// need extra properties can ignore this parameter.
    ///
    /// `async` since multi-partition sources (Hive) must list their
    /// underlying files before reporting their partition count to the
    /// physical planner.
    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &std::collections::HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError>;

    /// Returns the DDL provider for this connector, if it supports write operations.
    fn ddl_provider(&self) -> Option<Arc<dyn DDLProvider>> {
        None
    }

    /// Returns the two-phase write provider for this connector, if its
    /// tables are written as files and then committed.
    fn write_provider(&self) -> Option<Arc<dyn TableWriteProvider>> {
        None
    }
}

/// Registry mapping connector names to their factories. Shared as
/// `Arc<ConnectorRegistry>`; factories can be registered and removed at
/// runtime through a shared reference. The lock is held only to clone or
/// swap an `Arc`, so lookups stay cheap.
///
/// A catalog swap changes a connector and the matching catalog provider
/// (held elsewhere, in a `CatalogManager`) together; [`swap`](Self::swap)
/// and [`pinned`](Self::pinned) exclude each other, so a statement that
/// pins both never sees one half-swapped.
#[derive(Debug, Default)]
pub struct ConnectorRegistry {
    factories: RwLock<HashMap<String, Arc<dyn ConnectorFactory>>>,
    /// Written across a [`swap`](Self::swap), read across a
    /// [`pinned`](Self::pinned) snapshot.
    swaps: RwLock<()>,
    /// The version of the catalog set these factories belong to (its
    /// `(epoch, generation)`, each catalog's fingerprint and the default
    /// catalog and schema), as the runtime catalog manager tagged them;
    /// `None` until it does. A [`pinned`](Self::pinned) copy keeps the tag
    /// it was taken with.
    version: RwLock<Option<Arc<CatalogVersion>>>,
}

impl ConnectorRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a connector factory under the given name, replacing any
    /// factory already registered under it.
    pub fn register(&self, name: impl Into<String>, factory: Arc<dyn ConnectorFactory>) {
        self.factories
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(name.into(), factory);
    }

    /// Removes the factory registered under `name`, returning it.
    pub fn deregister(&self, name: &str) -> Option<Arc<dyn ConnectorFactory>> {
        self.factories
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name)
    }

    /// Returns the factory for the given connector name, if registered.
    pub fn get(&self, name: &str) -> Option<Arc<dyn ConnectorFactory>> {
        self.factories
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .cloned()
    }

    /// Tags the registry with the version of the catalog set it now
    /// holds. Call it inside the [`swap`](Self::swap) that installs the
    /// set, so a pinned copy never pairs one set's factories with another's
    /// tag.
    pub fn set_version(&self, version: Option<CatalogVersion>) {
        *self.version.write().unwrap_or_else(|p| p.into_inner()) = version.map(Arc::new);
    }

    /// The version tag ([`set_version`](Self::set_version)).
    pub fn version(&self) -> Option<Arc<CatalogVersion>> {
        self.version
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Runs `f`, which registers or removes connectors together with their
    /// catalog providers, with every [`pinned`](Self::pinned) snapshot
    /// excluded, so none sees the change half done.
    pub fn swap<R>(&self, f: impl FnOnce() -> R) -> R {
        let _swap = self.swaps.write().unwrap_or_else(|p| p.into_inner());
        f()
    }

    /// Runs `f`, which reads state that a [`swap`](Self::swap) changes
    /// (such as the catalog specs and the version tag), never in the middle
    /// of a swap. Like [`pinned`](Self::pinned) without copying the
    /// factories.
    pub fn consistent<R>(&self, f: impl FnOnce() -> R) -> R {
        let _swap = self.swaps.read().unwrap_or_else(|p| p.into_inner());
        f()
    }

    /// A frozen copy of the registered factories, taken together with what
    /// `f` snapshots (such as the catalog providers) and never in the
    /// middle of a [`swap`](Self::swap). A statement plans and executes
    /// against the pair, so a catalog change while it runs does not give
    /// it another connector than the provider it was planned with.
    pub fn pinned<R>(&self, f: impl FnOnce() -> R) -> (ConnectorRegistry, R) {
        let _swap = self.swaps.read().unwrap_or_else(|p| p.into_inner());
        let pinned = f();
        let factories = self
            .factories
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        (
            ConnectorRegistry {
                factories: RwLock::new(factories),
                swaps: RwLock::new(()),
                version: RwLock::new(self.version()),
            },
            pinned,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct DummyFactory;

    #[async_trait]
    impl ConnectorFactory for DummyFactory {
        fn name(&self) -> &str {
            "dummy"
        }

        async fn create_data_source(
            &self,
            _table: &TableReference,
            _schema: &[ColumnInfo],
            _properties: &std::collections::HashMap<String, String>,
        ) -> Result<Arc<dyn DataSource>, ConnectorError> {
            Err(ConnectorError::UnsupportedOperation("dummy".to_string()))
        }
    }

    #[test]
    fn only_identical_scans_reuse_a_registration() {
        let table = TableReference::table("t");
        let first = HashMap::from([("partitions".into(), "[1]".into())]);
        let second = HashMap::from([("partitions".into(), "[2]".into())]);
        let schema = [ColumnInfo {
            name: "id".into(),
            data_type: arneb_common::types::DataType::Int32,
            nullable: true,
        }];

        let mut scans = ScanRegistrations::default();

        assert!(scans.record_scan(&table, &schema, &first).is_some());
        assert!(scans.record_scan(&table, &schema, &first).is_none());
        assert!(scans.record_scan(&table, &schema, &second).is_some());
        assert!(scans.record_scan(&table, &[], &second).is_some());
        assert!(scans.record_scan(&table, &schema, &first).is_some());
    }

    #[test]
    fn pinned_copy_keeps_the_factories_it_was_taken_with() {
        let registry = ConnectorRegistry::new();
        let old: Arc<dyn ConnectorFactory> = Arc::new(DummyFactory);
        registry.register("c", Arc::clone(&old));
        let version = |generation| CatalogVersion {
            epoch: 1,
            generation,
            ..Default::default()
        };
        registry.set_version(Some(version(4)));
        let (pinned, seen) = registry.pinned(|| 7);
        assert_eq!(seen, 7);
        registry.swap(|| {
            registry.register("c", Arc::new(DummyFactory));
            registry.register("d", Arc::new(DummyFactory));
            registry.set_version(Some(version(5)));
        });
        assert_eq!(pinned.version().unwrap().generation, 4);
        assert_eq!(registry.version().unwrap().generation, 5);
        assert!(Arc::ptr_eq(&pinned.get("c").unwrap(), &old));
        assert!(pinned.get("d").is_none());
        assert!(!Arc::ptr_eq(&registry.get("c").unwrap(), &old));
    }

    #[test]
    fn registry_register_and_get() {
        let registry = ConnectorRegistry::new();
        let factory: Arc<dyn ConnectorFactory> = Arc::new(DummyFactory);
        registry.register("dummy", factory);
        let retrieved = registry.get("dummy");
        assert!(retrieved.is_some());
        let factory = retrieved.unwrap();
        assert_eq!(factory.name(), "dummy");
        // A connector is read-only unless it says otherwise.
        assert!(factory.ddl_provider().is_none());
        assert!(factory.write_provider().is_none());
    }

    #[test]
    fn registry_register_and_deregister_through_shared_ref() {
        let registry = Arc::new(ConnectorRegistry::new());
        let shared = Arc::clone(&registry);
        shared.register("dummy", Arc::new(DummyFactory));
        assert_eq!(registry.get("dummy").unwrap().name(), "dummy");
        let removed = shared.deregister("dummy");
        assert_eq!(removed.unwrap().name(), "dummy");
        assert!(registry.get("dummy").is_none());
        assert!(shared.deregister("dummy").is_none());
    }

    #[test]
    fn registry_get_unregistered() {
        let registry = ConnectorRegistry::new();
        assert!(registry.get("nonexistent").is_none());
    }
}
