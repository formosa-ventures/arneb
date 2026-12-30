//! Catalog side: schema/table discovery and coordinator-side split planning.
//!
//! One database is a catalog, and its schemas are Arneb schemas. Everything
//! is read from the `sys` views, which show a login only what it may access.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use arneb_rdbms::tls::install_default_provider;
use arneb_rdbms::{plan_splits, Dialect, RemoteColumn, RemoteTable, SplitPlan};
use async_trait::async_trait;
use tiberius::{FromSql, Row};

use crate::client::{Connections, Lease};
use crate::config::SqlServerConfig;
use crate::source::SqlServerConnectorFactory;
use crate::types::{map_type, ColumnMeta, Kind};
use crate::SqlServerDialect;

/// Shared state of one mounted SQL Server catalog.
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) config: SqlServerConfig,
    pub(crate) connections: Connections,
}

impl std::fmt::Debug for CatalogState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogState")
            .field("name", &self.name)
            .field("config", &self.config)
            .field("server", &self.connections.server)
            .finish()
    }
}

/// One SQL Server database mounted as an Arneb catalog.
#[derive(Debug, Clone)]
pub struct SqlServerCatalog {
    state: Arc<CatalogState>,
}

impl SqlServerCatalog {
    /// Connect once to check the settings, and build the connection pool.
    pub async fn connect(name: &str, config: SqlServerConfig) -> Result<Self, ConnectorError> {
        // The driver builds its rustls configuration with the default one.
        install_default_provider();
        let connections = Connections::open(name, &config).await.map_err(|e| {
            ConnectorError::ConnectionFailed(format!(
                "sqlserver catalog '{name}' ({}): {e}",
                config.display_target()
            ))
        })?;
        Ok(Self {
            state: Arc::new(CatalogState {
                name: name.to_string(),
                config,
                connections,
            }),
        })
    }

    /// Whether connections to the server are encrypted.
    pub fn encrypted(&self) -> bool {
        self.state.connections.encrypted
    }

    /// Whether tables are read under `SNAPSHOT` isolation.
    pub fn snapshot_isolation(&self) -> bool {
        self.state.connections.snapshot
    }

    /// The server's version, such as `16.0.4335.5`.
    pub fn server_version(&self) -> &str {
        &self.state.connections.server.version
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> SqlServerConnectorFactory {
        SqlServerConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &SqlServerConfig {
        &self.state.config
    }

    /// Every schema but the system's own: `guest`, `INFORMATION_SCHEMA` and
    /// `sys` (2 to 4) and those of the fixed roles (from 16384).
    async fn list_schemas(&self) -> Result<Vec<String>, String> {
        let sql = "SELECT name FROM sys.schemas \
                   WHERE schema_id NOT IN (2, 3, 4) AND schema_id < 16384 ORDER BY name";
        let mut lease = self.state.connections.get().await?;
        strings(&lease.rows(sql, &[]).await?)
    }
}

#[async_trait]
impl CatalogProvider for SqlServerCatalog {
    async fn schema_names(&self) -> Vec<String> {
        self.try_schema_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, error = %e, "failed to list schemas");
            Vec::new()
        })
    }

    /// A server that cannot be reached is an error, not an empty catalog.
    async fn try_schema_names(&self) -> Result<Vec<String>, CatalogError> {
        self.list_schemas()
            .await
            .map_err(|e| CatalogError::Unavailable(format!("{}: {e}", self.state.name)))
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.try_schema(name).await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, schema = name, error = %e, "failed to look up schema");
            None
        })
    }

    /// A server that cannot be reached is an error, not a missing schema.
    async fn try_schema(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaProvider>>, CatalogError> {
        let names = self.try_schema_names().await?;
        Ok(resolve_name(&names, name).map(|resolved| {
            Arc::new(SqlServerSchema {
                state: self.state.clone(),
                name: resolved,
            }) as Arc<dyn SchemaProvider>
        }))
    }
}

/// One schema of the database.
#[derive(Debug)]
pub struct SqlServerSchema {
    state: Arc<CatalogState>,
    name: String,
}

impl SqlServerSchema {
    fn unavailable(&self, e: String) -> CatalogError {
        CatalogError::Unavailable(format!("{}.{}: {e}", self.state.name, self.name))
    }

    /// User tables and views.
    async fn list_tables(&self) -> Result<Vec<String>, String> {
        let sql = "SELECT o.name FROM sys.objects o \
                   JOIN sys.schemas s ON s.schema_id = o.schema_id \
                   WHERE o.type IN ('U', 'V') \
                   AND s.name = @P1 COLLATE Latin1_General_100_BIN2 ORDER BY o.name";
        let mut lease = self.state.connections.get().await?;
        strings(&lease.rows(sql, &[&self.name.as_str()]).await?)
    }
}

#[async_trait]
impl SchemaProvider for SqlServerSchema {
    async fn table_names(&self) -> Vec<String> {
        self.try_table_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, schema = %self.name, error = %e, "failed to list tables");
            Vec::new()
        })
    }

    /// A server that cannot be reached is an error, not an empty schema.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        self.list_tables().await.map_err(|e| self.unavailable(e))
    }

    /// The schema was found by [`resolve_name`], which also accepts a
    /// unique case-insensitive match.
    fn canonical_name(&self) -> Option<String> {
        Some(self.name.clone())
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.table_if_allowed(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                tracing::warn!(catalog = %self.state.name, schema = %self.name, table = name, error = %e, "failed to load table");
                None
            }
        }
    }

    /// Asks `allowed` once the name is resolved, before the columns and
    /// splits are loaded. A failed metadata query is `Unavailable`, not a
    /// missing table.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        load_table(&self.state, &self.name, name, allowed)
            .await
            .map_err(|e| self.unavailable(format!("{name}: {e}")))
    }
}

/// A remote table, resolved at planning time on the coordinator.
#[derive(Debug)]
pub struct SqlServerTable {
    columns: Vec<ColumnInfo>,
    remote: RemoteTable,
    split: SplitPlan,
    row_count: Option<u64>,
}

impl TableProvider for SqlServerTable {
    /// The table was found by [`resolve_name`], which also accepts a
    /// unique case-insensitive match.
    fn canonical_name(&self) -> Option<(String, String)> {
        Some((self.remote.schema.clone(), self.remote.name.clone()))
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn properties(&self) -> HashMap<String, String> {
        let mut props = HashMap::new();
        self.remote.write_properties(&mut props);
        self.split.write_properties(&mut props);
        props
    }

    fn statistics(&self) -> Option<TableStatistics> {
        self.row_count.map(|rows| TableStatistics {
            row_count: Some(rows),
            ..Default::default()
        })
    }
}

/// Exact match first, then a unique case-insensitive one (unquoted SQL
/// identifiers may arrive folded).
fn resolve_name(names: &[String], wanted: &str) -> Option<String> {
    if names.iter().any(|n| n == wanted) {
        return Some(wanted.to_string());
    }
    let mut matches = names.iter().filter(|n| n.eq_ignore_ascii_case(wanted));
    let first = matches.next()?;
    matches.next().is_none().then(|| first.clone())
}

/// Column `i` of a metadata row.
fn optional<'a, T: FromSql<'a>>(row: &'a Row, i: usize) -> Result<Option<T>, String> {
    row.try_get(i)
        .map_err(|e| format!("metadata column {i}: {e}"))
}

fn required<'a, T: FromSql<'a>>(row: &'a Row, i: usize) -> Result<T, String> {
    optional(row, i)?.ok_or_else(|| format!("unexpected NULL in metadata column {i}"))
}

fn strings(rows: &[Row]) -> Result<Vec<String>, String> {
    rows.iter()
        .map(|row| required::<&str>(row, 0).map(String::from))
        .collect()
}

async fn load_table(
    state: &CatalogState,
    schema: &str,
    name: &str,
    allowed: TableGate<'_>,
) -> Result<TableLookup, String> {
    let mut lease = state.connections.get().await?;
    // The database's own collation decides whether `=` on names ignores
    // case, so `resolve_name` chooses among all spellings.
    let found = lease
        .rows(
            "SELECT o.name, o.object_id, \
             (SELECT SUM(p.rows) FROM sys.partitions p \
              WHERE p.object_id = o.object_id AND p.index_id IN (0, 1)) \
             FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id \
             WHERE o.type IN ('U', 'V') AND s.name = @P1 COLLATE Latin1_General_100_BIN2 \
             AND LOWER(o.name) = LOWER(@P2)",
            &[&schema, &name],
        )
        .await?;
    let names = strings(&found)?;
    let Some(resolved) = resolve_name(&names, name) else {
        return Ok(TableLookup::Missing);
    };
    if !allowed(schema, &resolved) {
        return Ok(TableLookup::Denied);
    }
    let index = names
        .iter()
        .position(|n| *n == resolved)
        .expect("resolved name comes from names");
    let object_id: i32 = required(&found[index], 1)?;
    // NULL for a view.
    let row_count = optional::<i64>(&found[index], 2)?.and_then(|n| u64::try_from(n).ok());

    // An alias type (`CREATE TYPE ... FROM`) is read as its base; a CLR type
    // such as `geography` has no base row and keeps its own name.
    let cols = lease
        .rows(
            "SELECT c.name, COALESCE(b.name, t.name), c.max_length, c.precision, c.scale, \
             c.is_nullable, CAST(COLLATIONPROPERTY(c.collation_name, 'CodePage') AS int), \
             c.encryption_type, k.key_ordinal, \
             (SELECT COUNT(*) FROM sys.index_columns n JOIN sys.indexes x \
              ON x.object_id = n.object_id AND x.index_id = n.index_id \
              WHERE x.object_id = c.object_id AND x.is_primary_key = 1 AND n.key_ordinal > 0) \
             FROM sys.columns c \
             JOIN sys.types t ON t.user_type_id = c.user_type_id \
             LEFT JOIN sys.types b ON b.user_type_id = c.system_type_id \
             LEFT JOIN (sys.index_columns k JOIN sys.indexes i \
              ON i.object_id = k.object_id AND i.index_id = k.index_id AND i.is_primary_key = 1) \
              ON k.object_id = c.object_id AND k.column_id = c.column_id AND k.key_ordinal > 0 \
             WHERE c.object_id = @P1 ORDER BY c.column_id",
            &[&object_id],
        )
        .await?;
    let mut columns = Vec::with_capacity(cols.len());
    let mut remote_columns = Vec::with_capacity(cols.len());
    let mut split_key = None;
    for row in &cols {
        let col_name = required::<&str>(row, 0)?.to_string();
        let (data_type, kind) = map_type(&ColumnMeta {
            type_name: required(row, 1)?,
            max_length: required(row, 2)?,
            precision: required(row, 3)?,
            scale: required(row, 4)?,
            code_page: optional(row, 6)?,
            encrypted: optional::<i32>(row, 7)?.is_some(),
        });
        let in_key = optional::<u8>(row, 8)?.is_some();
        if in_key && required::<i32>(row, 9)? == 1 && kind == Kind::Int {
            split_key = Some(col_name.clone());
        }
        columns.push(ColumnInfo {
            name: col_name.clone(),
            data_type,
            nullable: required(row, 5)?,
        });
        remote_columns.push(RemoteColumn {
            name: col_name,
            remote_type: kind.tag(),
        });
    }
    let remote = RemoteTable {
        schema: schema.to_string(),
        name: resolved,
        columns: remote_columns,
    };

    // Splitting is an optimisation: if the min/max lookup fails, read the
    // table as one split rather than report it missing.
    let split = match split_key {
        Some(key) => plan_table_splits(state, &mut lease, &remote, &key, row_count.unwrap_or(0))
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(
                    catalog = %state.name,
                    schema = %schema,
                    table = %name,
                    error = %e,
                    "split planning failed; reading the table as one split"
                );
                SplitPlan::single()
            }),
        None => SplitPlan::single(),
    };
    tracing::debug!(
        target: "arneb::rdbms",
        catalog = %state.name,
        table = %format!("{}.{}", remote.schema, remote.name),
        estimated_rows = ?row_count,
        partitions = split.partition_count(),
        "resolved sqlserver table"
    );
    Ok(TableLookup::Found(Arc::new(SqlServerTable {
        columns,
        remote,
        split,
        row_count,
    })))
}

/// Range splits of a large table over `key`, its single integer
/// primary-key column.
async fn plan_table_splits(
    state: &CatalogState,
    lease: &mut Lease,
    remote: &RemoteTable,
    key: &str,
    estimated_rows: u64,
) -> Result<SplitPlan, String> {
    let config = &state.config;
    if config.max_splits <= 1 || estimated_rows < config.split_min_rows {
        return Ok(SplitPlan::single());
    }
    let q = |s: &str| SqlServerDialect.quote_identifier(s);
    let sql = format!(
        "SELECT CAST(MIN({c}) AS bigint), CAST(MAX({c}) AS bigint) FROM {}.{}",
        q(&remote.schema),
        q(&remote.name),
        c = q(key)
    );
    let rows = lease.rows(&sql, &[]).await?;
    let Some(row) = rows.first() else {
        return Ok(SplitPlan::single());
    };
    let (Some(min), Some(max)) = (optional::<i64>(row, 0)?, optional::<i64>(row, 1)?) else {
        return Ok(SplitPlan::single());
    };
    let bounds = plan_splits(
        min,
        max,
        estimated_rows,
        config.split_min_rows,
        config.max_splits,
    );
    Ok(SplitPlan::new(key, bounds))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_resolution_prefers_exact_then_unique_case_insensitive() {
        let names = vec!["Nation".to_string(), "orders".to_string()];
        assert_eq!(resolve_name(&names, "Nation").as_deref(), Some("Nation"));
        assert_eq!(resolve_name(&names, "nation").as_deref(), Some("Nation"));
        assert_eq!(resolve_name(&names, "missing"), None);
        let ambiguous = vec!["Ab".to_string(), "aB".to_string()];
        assert_eq!(resolve_name(&ambiguous, "ab"), None);
    }
}
