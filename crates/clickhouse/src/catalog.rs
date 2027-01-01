//! Catalog side: schema and table discovery from ClickHouse's `system`
//! database. A ClickHouse database is an Arneb schema.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use arneb_rdbms::{RemoteColumn, RemoteTable, SplitPlan};
use async_trait::async_trait;

use crate::client::HttpClient;
use crate::config::ClickhouseConfig;
use crate::dialect::quote_string;
use crate::pushdown::write_topn_properties;
use crate::source::ClickhouseConnectorFactory;
use crate::types::map_type;

/// Shared state of one mounted ClickHouse catalog.
#[derive(Debug)]
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) client: HttpClient,
    pub(crate) config: ClickhouseConfig,
    /// The server's (or the user profile's) time zone, read once when the
    /// catalog connects.
    time_zone: String,
    /// Tables whose hidden columns were already logged.
    warned: Mutex<HashSet<(String, String)>>,
}

/// A ClickHouse server mounted as an Arneb catalog; each database is a
/// schema.
#[derive(Debug, Clone)]
pub struct ClickhouseCatalog {
    state: Arc<CatalogState>,
}

impl ClickhouseCatalog {
    /// Checks that the server answers and lets this user read.
    pub async fn connect(name: &str, config: ClickhouseConfig) -> Result<Self, ConnectorError> {
        let fail = |e: String| {
            ConnectorError::ConnectionFailed(format!(
                "clickhouse catalog '{name}' ({}): {e}",
                config.display_target()
            ))
        };
        let client = HttpClient::new(&config).map_err(fail)?;
        if config.sends_password_in_clear() {
            tracing::warn!(
                catalog = name,
                "the ClickHouse password is sent unencrypted; use an https:// connection_url"
            );
        }
        // Without settings first: a user who may not give any gets an
        // explanation, not a failure on every query.
        let row = client
            .rows_without_settings("SELECT version(), timezone(), toString(getSetting('readonly'))")
            .await
            .map_err(fail)?
            .pop()
            .unwrap_or_default();
        let [Some(version), Some(time_zone), Some(readonly)] = &row[..] else {
            return Err(fail("unexpected answer to the version query".into()));
        };
        if readonly == "1" {
            return Err(fail(
                "the user's profile has readonly = 1, which refuses the settings Arneb sends \
                 with each query; use readonly = 2"
                    .into(),
            ));
        }
        client.rows("SELECT '1'").await.map_err(fail)?;
        tracing::debug!(catalog = name, %version, %time_zone, "connected to ClickHouse");
        let state = Arc::new(CatalogState {
            name: name.to_string(),
            client,
            time_zone: time_zone.clone(),
            config,
            warned: Mutex::default(),
        });
        Ok(Self { state })
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> ClickhouseConnectorFactory {
        ClickhouseConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &ClickhouseConfig {
        &self.state.config
    }

    async fn list_schemas(&self) -> Result<Vec<String>, String> {
        names(
            &self.state,
            "SELECT name FROM system.databases \
             WHERE name NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA') \
             ORDER BY name",
        )
        .await
    }
}

#[async_trait]
impl CatalogProvider for ClickhouseCatalog {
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
            Arc::new(ClickhouseSchema {
                state: self.state.clone(),
                name: resolved,
            }) as Arc<dyn SchemaProvider>
        }))
    }
}

/// One remote database.
#[derive(Debug)]
pub struct ClickhouseSchema {
    state: Arc<CatalogState>,
    name: String,
}

#[async_trait]
impl SchemaProvider for ClickhouseSchema {
    async fn table_names(&self) -> Vec<String> {
        self.try_table_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, schema = %self.name, error = %e, "failed to list tables");
            Vec::new()
        })
    }

    /// A server that cannot be reached is an error, not an empty schema.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        // A materialized view keeps its rows in a table named `.inner...`.
        let sql = format!(
            "SELECT name FROM system.tables WHERE database = {} AND NOT is_temporary \
             AND NOT startsWith(name, '.inner') ORDER BY name",
            quote_string(&self.name)
        );
        names(&self.state, &sql).await.map_err(|e| {
            CatalogError::Unavailable(format!("{}.{}: {e}", self.state.name, self.name))
        })
    }

    /// The database was found by [`resolve_name`], which also accepts a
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

    /// Asks `allowed` once the name is resolved, before the columns are
    /// loaded. A failed metadata query is `Unavailable`, not a missing table.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        load_table(&self.state, &self.name, name, allowed)
            .await
            .map_err(|e| {
                CatalogError::Unavailable(format!("{}.{}.{name}: {e}", self.state.name, self.name))
            })
    }
}

/// A remote table, resolved at planning time on the coordinator.
#[derive(Debug)]
pub struct ClickhouseTable {
    columns: Vec<ColumnInfo>,
    remote: RemoteTable,
    row_count: Option<u64>,
    /// Whether to offer the planner columns to sort by.
    topn: bool,
}

impl TableProvider for ClickhouseTable {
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
        SplitPlan::single().write_properties(&mut props);
        if self.topn {
            write_topn_properties(self.columns.len(), &mut props);
        }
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

/// The first column of a metadata query.
async fn names(state: &CatalogState, sql: &str) -> Result<Vec<String>, String> {
    let rows = state.client.rows(sql).await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| row.into_iter().next().flatten())
        .collect())
}

async fn load_table(
    state: &CatalogState,
    schema: &str,
    name: &str,
    allowed: TableGate<'_>,
) -> Result<TableLookup, String> {
    let database = quote_string(schema);
    let found = state
        .client
        .rows(&format!(
            "SELECT name, toString(total_rows) FROM system.tables \
             WHERE database = {database} AND lower(name) = lower({}) AND NOT is_temporary",
            quote_string(name)
        ))
        .await?;
    let mut rows_of: HashMap<String, Option<u64>> = found
        .into_iter()
        .filter_map(|row| match <[Option<String>; 2]>::try_from(row) {
            Ok([Some(name), rows]) => Some((name, rows.and_then(|r| r.parse().ok()))),
            _ => None,
        })
        .collect();
    let names: Vec<String> = rows_of.keys().cloned().collect();
    let Some(resolved) = resolve_name(&names, name) else {
        return Ok(TableLookup::Missing);
    };
    if !allowed(schema, &resolved) {
        return Ok(TableLookup::Denied);
    }
    let row_count = rows_of.remove(&resolved).flatten();

    // An EPHEMERAL column holds no values and cannot be read.
    let described = state
        .client
        .rows(&format!(
            "SELECT name, type FROM system.columns \
             WHERE database = {database} AND table = {} AND default_kind != 'EPHEMERAL' \
             ORDER BY position",
            quote_string(&resolved)
        ))
        .await?;
    let mut columns = Vec::with_capacity(described.len());
    let mut remote_columns = Vec::with_capacity(described.len());
    let mut hidden = Vec::new();
    for row in described {
        let Ok([Some(name), Some(remote_type)]) = <[Option<String>; 2]>::try_from(row) else {
            return Err("unexpected answer to the column query".into());
        };
        let Some(mapped) = map_type(&remote_type, &state.time_zone) else {
            hidden.push(format!("{name} {remote_type}"));
            continue;
        };
        columns.push(ColumnInfo {
            name: name.clone(),
            data_type: mapped.data_type,
            nullable: mapped.nullable,
        });
        remote_columns.push(RemoteColumn {
            name,
            remote_type: mapped.kind.tag(),
        });
    }
    if !hidden.is_empty() {
        let first = state
            .warned
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert((schema.to_string(), resolved.clone()));
        if first {
            tracing::warn!(
                catalog = %state.name,
                table = %format!("{schema}.{resolved}"),
                columns = %hidden.join(", "),
                "hiding columns whose ClickHouse type Arneb cannot read"
            );
        }
    }
    if columns.is_empty() {
        return Err("no column has a type Arneb can read".into());
    }
    Ok(TableLookup::Found(Arc::new(ClickhouseTable {
        columns,
        remote: RemoteTable {
            schema: schema.to_string(),
            name: resolved,
            columns: remote_columns,
        },
        row_count,
        topn: state.config.topn_pushdown_enabled,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_resolve_exactly_then_by_case() {
        let names = ["Events", "events", "Users"].map(String::from);
        assert_eq!(resolve_name(&names, "events").as_deref(), Some("events"));
        assert_eq!(resolve_name(&names, "users").as_deref(), Some("Users"));
        assert_eq!(resolve_name(&names, "EVENTS"), None, "two candidates");
        assert_eq!(resolve_name(&names, "missing"), None);
    }
}
