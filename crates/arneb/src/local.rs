//! The catalog an embedded connection reads: one schema in which in-memory
//! tables (registered batches, and `CREATE TABLE` without a database),
//! the tables of an open database (`CREATE TABLE` with one) and registered
//! files sit side by side, so SQL names any kind without a catalog prefix.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, ViewDefinition,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::file::{FileConnectorFactory, FileFormat, FileSchema};
use arneb_connectors::files::{file_uri, FilesConnectorFactory};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::relation_errors::is_a_table;
use arneb_connectors::{ConnectorFactory, DDLProvider, StorageRegistry, StorageUri};
use arneb_execution::DataSource;
use async_trait::async_trait;

use crate::database::{Database, RegisteredFile, RegisteredFormat};
use crate::roots::Roots;

/// The catalog every embedded connection resolves unqualified names in.
pub(crate) const CATALOG: &str = "memory";
/// Its only schema.
pub(crate) const SCHEMA: &str = "default";

/// In-memory tables, database tables and registered files of one
/// connection.
pub(crate) struct LocalTables {
    pub(crate) memory: Arc<MemorySchema>,
    memory_catalog: Arc<MemoryCatalog>,
    pub(crate) files: Arc<FileConnectorFactory>,
    /// The open database, whose tables `CREATE TABLE` and the other writes
    /// go to; `None` for an in-memory connection.
    pub(crate) db: Option<Arc<Database>>,
    /// Scans the database's Parquet files.
    db_reader: FilesConnectorFactory,
    storage: Arc<StorageRegistry>,
    /// Where files the database keeps registered may be read, when that is
    /// limited: another session registered them, not this one's caller.
    roots: Option<Arc<Roots>>,
}

impl LocalTables {
    pub(crate) fn new(
        storage: &Arc<StorageRegistry>,
        files: Arc<FileConnectorFactory>,
        db: Option<Arc<Database>>,
        roots: Option<Arc<Roots>>,
    ) -> Self {
        let memory = Arc::new(MemorySchema::new());
        let memory_catalog = Arc::new(MemoryCatalog::new());
        memory_catalog.register_schema(SCHEMA, Arc::clone(&memory));
        Self {
            memory,
            memory_catalog,
            files,
            db,
            db_reader: FilesConnectorFactory::new(Arc::clone(storage)),
            storage: Arc::clone(storage),
            roots,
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

    pub(crate) fn has_db_table(&self, name: &str) -> bool {
        self.db.as_ref().is_some_and(|db| db.has_table(name))
    }

    /// Whether `CREATE VIEW` made a view of that name, in the open database
    /// or, without one, in memory.
    pub(crate) fn has_view(&self, name: &str) -> bool {
        self.memory.has_view(name) || self.db.as_ref().is_some_and(|db| db.has_view(name))
    }

    /// The path of the file registered as `name`, in this session or kept
    /// by the database.
    pub(crate) fn file_path(&self, name: &str) -> Option<String> {
        self.files
            .table_path(name)
            .or_else(|| Some(self.db.as_ref()?.file(name)?.path))
    }

    /// Registers the file at `path` as `name`, and keeps it registered in
    /// the database when one is open for writing.
    pub(crate) async fn register_file(
        &self,
        name: &str,
        path: &str,
        format: RegisteredFormat,
    ) -> Result<(), String> {
        self.open_file(name, path, format).await?;
        let Some(db) = self.db.as_ref().filter(|db| !db.is_read_only()) else {
            return Ok(());
        };
        // Absolute: the next session may start in another directory.
        let uri = StorageUri::parse(path).map_err(|e| e.to_string())?;
        let path = file_uri(&uri, &uri.object_path());
        db.register_file(name, RegisteredFile { path, format })
            .map_err(|e| {
                self.files.unregister_table(name);
                e.to_string()
            })
    }

    /// Reads the columns of the file at `path` and adds it as `name` to this
    /// session.
    async fn open_file(
        &self,
        name: &str,
        path: &str,
        format: RegisteredFormat,
    ) -> Result<(), String> {
        let (format, columns) = match format {
            RegisteredFormat::Parquet => (FileFormat::Parquet, None),
            RegisteredFormat::Csv => {
                let columns = crate::csv_columns(&self.storage, path).await?;
                (FileFormat::Csv, Some(columns))
            }
        };
        self.files
            .register_table(name, path, format, columns)
            .await
            .map_err(|e| e.to_string())
    }

    /// Opens the file the database keeps registered as `name`, unless this
    /// session has done so or has registered another one. Not when the
    /// database opens: a file that is gone fails only the statements that
    /// read it.
    async fn open_kept_file(&self, name: &str) -> Result<(), CatalogError> {
        if self.files.table_path(name).is_some() {
            return Ok(());
        }
        let Some((db, kept)) = self.db.as_ref().and_then(|db| Some((db, db.file(name)?))) else {
            return Ok(());
        };
        let path = match &self.roots {
            Some(roots) => {
                let uri = roots.check(&kept.path, "read")?;
                file_uri(&uri, &uri.object_path())
            }
            None => kept.path.clone(),
        };
        self.open_file(name, &path, kept.format)
            .await
            .map_err(|e| {
                CatalogError::TableUnreadable(format!(
                    "{name}: cannot read the registered file {}: {e}",
                    kept.path
                ))
            })?;
        // Dropped meanwhile by a clone of the connection.
        if db.file(name).is_none() {
            self.files.unregister_table(name);
        }
        Ok(())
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
        if let Some(db) = &self.0.db {
            names.extend(db.table_names());
        }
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
        match self.table_if_allowed(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                tracing::warn!("{e}");
                None
            }
        }
    }

    /// A registered file that cannot be read says why, instead of looking
    /// like a missing table.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        if let Some(table) = self.0.memory.table(name).await {
            return Ok(TableLookup::Found(table));
        }
        if let Some(table) = self.0.db.as_ref().and_then(|db| db.table(name)) {
            return Ok(TableLookup::Found(table));
        }
        if let Some(view) = self.0.db.as_ref().and_then(|db| db.view(name)) {
            return Ok(TableLookup::Found(view));
        }
        self.0.open_kept_file(name).await?;
        FileSchema::new(Arc::clone(&self.0.files))
            .table_if_allowed(name, allowed)
            .await
    }

    async fn views(&self) -> HashMap<String, Arc<ViewDefinition>> {
        let mut views = self.0.memory.views().await;
        if let Some(db) = &self.0.db {
            views.extend(db.views());
        }
        views
    }

    fn canonical_name(&self) -> Option<String> {
        None
    }
}

/// Reads a scanned table through the memory connector, the database's
/// Parquet files or the file connector, by which one holds its name.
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
        } else if let Some(db_table) = self
            .tables
            .db
            .as_ref()
            .and_then(|db| db.table(&table.table))
        {
            // The files the table had when the statement was planned (its
            // properties), or else its files now.
            let mut properties = properties.clone();
            for (key, value) in db_table.properties() {
                properties.entry(key).or_insert(value);
            }
            self.tables
                .db_reader
                .create_data_source(table, schema, &properties)
                .await
        } else {
            self.tables
                .files
                .create_data_source(table, schema, properties)
                .await
        }
    }

    /// `CREATE TABLE`, `INSERT INTO` and friends write the open
    /// database's tables, or in-memory tables without one (and in-memory
    /// tables by name with one); a registered file's name is refused, not
    /// looked up as a missing table.
    fn ddl_provider(&self) -> Option<Arc<dyn DDLProvider>> {
        let memory = self.memory.ddl_provider()?;
        Some(Arc::new(LocalDdl {
            tables: Arc::clone(&self.tables),
            memory,
        }))
    }
}

/// The writes of a connection: to the open database's tables, or to
/// in-memory tables, refusing the names of registered files.
struct LocalDdl {
    tables: Arc<LocalTables>,
    memory: Arc<dyn DDLProvider>,
}

impl fmt::Debug for LocalDdl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalDdl")
    }
}

/// Where a write to an existing table goes.
enum Target<'a> {
    Memory(&'a dyn DDLProvider),
    Db(&'a Database),
}

impl LocalDdl {
    /// Fails when `table` is a registered file: it can be read, not
    /// written, dropped or replaced.
    fn writable(&self, table: &TableReference) -> Result<(), ConnectorError> {
        let Some(path) = self.tables.file_path(&table.table) else {
            return Ok(());
        };
        let file = path.rsplit('/').next().unwrap_or(&path);
        Err(ConnectorError::ReadOnly(format!(
            "table {} is a read-only file table ({file}): write the result to a new \
             table with CREATE TABLE ... AS SELECT",
            table.table
        )))
    }

    /// Fails when `table` names a registered file, which a new table would
    /// hide, or (with a database open) an in-memory table.
    fn free(&self, table: &TableReference) -> Result<(), ConnectorError> {
        if let Some(path) = self.tables.file_path(&table.table) {
            return Err(ConnectorError::TableAlreadyExists(format!(
                "{} (a file table, {})",
                table.table,
                path.rsplit('/').next().unwrap_or(&path)
            )));
        }
        if self.tables.db.is_some() && self.tables.has_memory_table(&table.table) {
            return Err(ConnectorError::TableAlreadyExists(format!(
                "{} (an in-memory table)",
                table.table
            )));
        }
        Ok(())
    }

    /// The table a write to the existing `table` goes to: an in-memory one
    /// by that name, else the database's.
    fn target(&self, table: &TableReference) -> Result<Target<'_>, ConnectorError> {
        self.writable(table)?;
        Ok(match &self.tables.db {
            Some(db) if !self.tables.has_memory_table(&table.table) => Target::Db(db),
            _ => Target::Memory(self.memory.as_ref()),
        })
    }

    /// Where a new table goes.
    fn new_table(&self, table: &TableReference) -> Result<Target<'_>, ConnectorError> {
        self.free(table)?;
        Ok(match &self.tables.db {
            Some(db) => Target::Db(db),
            None => Target::Memory(self.memory.as_ref()),
        })
    }
}

impl DDLProvider for LocalDdl {
    fn create_view(
        &self,
        name: &TableReference,
        view: ViewDefinition,
        or_replace: bool,
    ) -> Result<(), ConnectorError> {
        match self.new_table(name)? {
            Target::Memory(memory) => memory.create_view(name, view, or_replace),
            Target::Db(db) => db.create_view(name, view, or_replace),
        }
    }

    fn drop_view(&self, name: &TableReference) -> Result<(), ConnectorError> {
        if self.tables.file_path(&name.table).is_some() {
            return Err(is_a_table(name));
        }
        match self.target(name)? {
            Target::Memory(memory) => memory.drop_view(name),
            Target::Db(db) => db.drop_view(name),
        }
    }

    fn create_table(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
    ) -> Result<(), ConnectorError> {
        match self.new_table(table)? {
            Target::Memory(memory) => memory.create_table(table, schema),
            Target::Db(db) => db.create_table(table, schema),
        }
    }

    /// Of a file the database keeps registered, drops the registration, so
    /// that the name can be used again; the file stays.
    fn drop_table(&self, table: &TableReference) -> Result<(), ConnectorError> {
        if let Some(db) = &self.tables.db {
            if db.file(&table.table).is_some() {
                db.unregister_file(table)?;
                self.tables.files.unregister_table(&table.table);
                return Ok(());
            }
        }
        match self.target(table)? {
            Target::Memory(memory) => memory.drop_table(table),
            Target::Db(db) => db.drop_table(table),
        }
    }

    fn insert_into(
        &self,
        table: &TableReference,
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        match self.target(table)? {
            Target::Memory(memory) => memory.insert_into(table, batches),
            Target::Db(db) => db.insert_into(table, batches),
        }
    }

    fn delete_from(
        &self,
        table: &TableReference,
        predicate: Option<&str>,
    ) -> Result<u64, ConnectorError> {
        match self.target(table)? {
            Target::Memory(memory) => memory.delete_from(table, predicate),
            Target::Db(db) => db.delete_all(table),
        }
    }

    fn create_table_as_select(
        &self,
        table: &TableReference,
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<(), ConnectorError> {
        match self.new_table(table)? {
            Target::Memory(memory) => memory.create_table_as_select(table, batches),
            Target::Db(db) => {
                let schema = batches
                    .first()
                    .map(|batch| crate::columns_of(&batch.schema()))
                    .transpose()
                    .map_err(ConnectorError::UnsupportedOperation)?
                    .unwrap_or_default();
                db.create_table_with_rows(table, &schema, batches)
                    .map(|_| ())
            }
        }
    }

    fn create_table_with_rows(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        match self.new_table(table)? {
            Target::Memory(memory) => memory.create_table_with_rows(table, schema, batches),
            Target::Db(db) => db.create_table_with_rows(table, schema, batches),
        }
    }

    fn replace_rows(
        &self,
        table: &TableReference,
        read: &HashMap<String, String>,
        batches: Vec<arrow::record_batch::RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        match self.target(table)? {
            Target::Memory(memory) => memory.replace_rows(table, read, batches),
            Target::Db(db) => db.replace_rows(table, read, batches),
        }
    }
}
