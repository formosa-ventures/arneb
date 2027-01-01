//! Catalog side: schema/table discovery and coordinator-side split planning.
//!
//! Oracle's users are Arneb schemas. Everything is read from the `ALL_*`
//! views, which show a user only what it may access.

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
use oracledb::Connection;

use crate::client::{rows, Connections};
use crate::config::OracleConfig;
use crate::source::OracleConnectorFactory;
use crate::types::{map_type, ColumnMeta, Kind, Mapping};
use crate::OracleDialect;

/// Shared state of one mounted Oracle catalog.
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) config: OracleConfig,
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

/// One Oracle service mounted as an Arneb catalog.
#[derive(Debug, Clone)]
pub struct OracleCatalog {
    state: Arc<CatalogState>,
}

impl OracleCatalog {
    /// Connect once to check the settings, and build the connection pool.
    pub async fn connect(name: &str, config: OracleConfig) -> Result<Self, ConnectorError> {
        // The driver builds its rustls configuration with the default one.
        install_default_provider();
        let connections = Connections::open(&config).await.map_err(|e| {
            ConnectorError::ConnectionFailed(format!(
                "oracle catalog '{name}' ({}): {e}",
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

    /// The server's version, such as `19.23.0.0.0`.
    pub fn server_version(&self) -> &str {
        &self.state.connections.server.version
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> OracleConnectorFactory {
        OracleConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &OracleConfig {
        &self.state.config
    }

    /// Every user but Oracle's own.
    async fn list_schemas(&self) -> Result<Names, String> {
        let sql = "SELECT username FROM all_users \
                   WHERE oracle_maintained = 'N' ORDER BY username";
        let names = self.state.connections.run(|c| strings(rows(c, sql, &[])?));
        Ok(Names(names.await?))
    }
}

#[async_trait]
impl CatalogProvider for OracleCatalog {
    async fn schema_names(&self) -> Vec<String> {
        self.try_schema_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, error = %e, "failed to list schemas");
            Vec::new()
        })
    }

    /// A server that cannot be reached is an error, not an empty catalog.
    async fn try_schema_names(&self) -> Result<Vec<String>, CatalogError> {
        match self.list_schemas().await {
            Ok(names) => Ok(names.shown()),
            Err(e) => Err(CatalogError::Unavailable(format!(
                "{}: {e}",
                self.state.name
            ))),
        }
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
        let names = self
            .list_schemas()
            .await
            .map_err(|e| CatalogError::Unavailable(format!("{}: {e}", self.state.name)))?;
        Ok(names.resolve(name).map(|name| {
            Arc::new(OracleSchema {
                state: self.state.clone(),
                name,
            }) as Arc<dyn SchemaProvider>
        }))
    }
}

/// One user's tables and views.
#[derive(Debug)]
pub struct OracleSchema {
    state: Arc<CatalogState>,
    name: Name,
}

/// Tables and views of the owner `:1` (and `:2`). `ALL_TABLES` also has the
/// storage of nested tables, of domain indexes and of index-organized tables.
const TABLES: &str = "SELECT table_name AS name, TO_CHAR(num_rows) AS num_rows FROM all_tables \
     WHERE owner = :1 AND nested = 'NO' AND secondary = 'N' AND dropped = 'NO' \
     AND (iot_type IS NULL OR iot_type = 'IOT') \
     UNION ALL SELECT view_name, NULL FROM all_views WHERE owner = :2";

impl OracleSchema {
    fn unavailable(&self, e: String) -> CatalogError {
        CatalogError::Unavailable(format!("{}.{}: {e}", self.state.name, self.name.shown))
    }

    async fn list_tables(&self) -> Result<Names, String> {
        let owner = self.name.stored.clone();
        let sql = format!("SELECT name FROM ({TABLES}) ORDER BY name");
        let names = self.state.connections.run(move |c| {
            let owner = owner.as_str();
            strings(rows(c, &sql, &[owner, owner])?)
        });
        Ok(Names(names.await?))
    }
}

#[async_trait]
impl SchemaProvider for OracleSchema {
    async fn table_names(&self) -> Vec<String> {
        self.try_table_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, schema = %self.name.shown, error = %e, "failed to list tables");
            Vec::new()
        })
    }

    /// A server that cannot be reached is an error, not an empty schema.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        match self.list_tables().await {
            Ok(names) => Ok(names.shown()),
            Err(e) => Err(self.unavailable(e)),
        }
    }

    /// The schema was found by [`Names::resolve`], which also accepts a
    /// unique case-insensitive match.
    fn canonical_name(&self) -> Option<String> {
        Some(self.name.shown.clone())
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.table_if_allowed(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                tracing::warn!(catalog = %self.state.name, schema = %self.name.shown, table = name, error = %e, "failed to load table");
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
pub struct OracleTable {
    /// The names Arneb shows; `remote` has those Oracle stores.
    name: (String, String),
    columns: Vec<ColumnInfo>,
    remote: RemoteTable,
    split: SplitPlan,
    row_count: Option<u64>,
}

impl TableProvider for OracleTable {
    /// The table was found by [`Names::resolve`], which also accepts a
    /// unique case-insensitive match.
    fn canonical_name(&self) -> Option<(String, String)> {
        Some(self.name.clone())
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

/// A name as Oracle stores it and as Arneb shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Name {
    stored: String,
    shown: String,
}

/// The names of one scope, as stored. Oracle stores a name written without
/// quotes in upper case; such a name is shown in lower case, unless another
/// one is stored that way.
struct Names(Vec<String>);

impl Names {
    fn show(&self, stored: &str) -> String {
        let lower = stored.to_lowercase();
        let ordinary = !stored.chars().any(char::is_lowercase);
        if ordinary && (lower == stored || !self.0.contains(&lower)) {
            lower
        } else {
            stored.to_string()
        }
    }

    fn shown(&self) -> Vec<String> {
        self.0.iter().map(|name| self.show(name)).collect()
    }

    /// The name shown as `wanted`, or else the only one that differs from it
    /// in case alone (unquoted SQL identifiers may arrive folded).
    fn resolve(&self, wanted: &str) -> Option<Name> {
        let shown = self.shown();
        let index = shown.iter().position(|n| n == wanted).or_else(|| {
            let mut matches = (0..shown.len()).filter(|&i| shown[i].eq_ignore_ascii_case(wanted));
            let first = matches.next()?;
            matches.next().is_none().then_some(first)
        })?;
        Some(Name {
            stored: self.0[index].clone(),
            shown: shown[index].clone(),
        })
    }
}

/// The first column of each row.
fn strings(rows: Vec<Vec<Option<String>>>) -> Result<Vec<String>, String> {
    rows.into_iter()
        .map(|row| Fields(row).required(0))
        .collect()
}

/// One row of a metadata query.
struct Fields(Vec<Option<String>>);

impl Fields {
    fn text(&self, i: usize) -> Option<&str> {
        self.0.get(i)?.as_deref()
    }

    fn required(&self, i: usize) -> Result<String, String> {
        self.text(i)
            .map(String::from)
            .ok_or_else(|| format!("unexpected NULL in metadata column {i}"))
    }

    fn number<T: std::str::FromStr>(&self, i: usize) -> Result<Option<T>, String> {
        self.text(i)
            .map(|text| text.trim().parse())
            .transpose()
            .map_err(|_| format!("metadata column {i} is not a number"))
    }
}

async fn load_table(
    state: &Arc<CatalogState>,
    schema: &Name,
    name: &str,
    allowed: TableGate<'_>,
) -> Result<TableLookup, String> {
    let owner = schema.stored.clone();
    let wanted = name.to_string();
    let found = state.connections.run(move |c| {
        let sql = format!("SELECT name, num_rows FROM ({TABLES}) WHERE UPPER(name) = UPPER(:3)");
        rows(c, &sql, &[&owner, &owner, &wanted])
    });
    let found = found.await?;
    let names = Names(strings(found.clone())?);
    let Some(table) = names.resolve(name) else {
        return Ok(TableLookup::Missing);
    };
    if !allowed(&schema.shown, &table.shown) {
        return Ok(TableLookup::Denied);
    }
    // NULL for a view, and for a table whose statistics were never gathered.
    let row_count: Option<u64> = found
        .into_iter()
        .map(Fields)
        .find(|row| row.text(0) == Some(&table.stored))
        .and_then(|row| row.number(1).ok().flatten());

    let canonical = (schema.shown.clone(), table.shown.clone());
    let (owner, stored) = (schema.stored.clone(), table.stored);
    let state = state.clone();
    let connections = state.connections.clone();
    let loaded = connections.run(move |c| load_columns(c, &state, owner, stored, row_count));
    let (columns, remote, split) = loaded.await?;
    if columns.is_empty() {
        // Dropped since its name was read.
        return Ok(TableLookup::Missing);
    }
    Ok(TableLookup::Found(Arc::new(OracleTable {
        name: canonical,
        columns,
        remote,
        split,
        row_count,
    })))
}

/// The columns and splits of a table, by its stored name.
fn load_columns(
    connection: &Connection,
    state: &CatalogState,
    schema: String,
    name: String,
    row_count: Option<u64>,
) -> Result<(Vec<ColumnInfo>, RemoteTable, SplitPlan), String> {
    let server = &state.connections.server;
    let collation = match server.has_collations {
        true => "collation",
        false => "NULL",
    };
    let sql = format!(
        "SELECT column_name, data_type, data_type_owner, TO_CHAR(data_precision), \
         TO_CHAR(data_scale), TO_CHAR(char_length), nullable, {collation} \
         FROM all_tab_cols WHERE owner = :1 AND table_name = :2 AND hidden_column = 'NO' \
         ORDER BY column_id"
    );
    let fields: Vec<Fields> = rows(connection, &sql, &[&schema, &name])?
        .into_iter()
        .map(Fields)
        .collect();
    let mapping = Mapping {
        unconstrained_scale: state.config.unconstrained_numeric_scale,
        utf8: server.charset == "AL32UTF8",
    };
    let stored = fields.iter().map(|row| row.required(0));
    let names = Names(stored.collect::<Result<_, _>>()?);
    let mut columns = Vec::with_capacity(fields.len());
    let mut remote_columns = Vec::with_capacity(fields.len());
    let mut numbers = Vec::new();
    for (row, stored) in fields.iter().zip(&names.0) {
        let (data_type, kind) = map_type(
            &ColumnMeta {
                data_type: row.text(1).unwrap_or("unknown"),
                user_defined: row.text(2).is_some(),
                precision: row.number(3)?,
                scale: row.number(4)?,
                char_length: row.number(5)?.unwrap_or(0),
                collation: row.text(7),
            },
            mapping,
        );
        if kind == Kind::Number {
            numbers.push(stored.clone());
        }
        columns.push(ColumnInfo {
            name: names.show(stored),
            data_type,
            nullable: row.text(6) != Some("N"),
        });
        remote_columns.push(RemoteColumn {
            name: stored.clone(),
            remote_type: kind.tag(),
        });
    }
    let remote = RemoteTable {
        schema,
        name,
        columns: remote_columns,
    };

    // Splitting is an optimisation: if its lookups fail, read the table as
    // one split rather than report it missing.
    let split = plan_table_splits(
        connection,
        &state.config,
        &remote,
        &numbers,
        row_count.unwrap_or(0),
    )
    .unwrap_or_else(|e| {
        tracing::warn!(
            catalog = %state.name,
            schema = %remote.schema,
            table = %remote.name,
            error = %e,
            "split planning failed; reading the table as one split"
        );
        SplitPlan::single()
    });
    tracing::debug!(
        target: "arneb::rdbms",
        catalog = %state.name,
        table = %format!("{}.{}", remote.schema, remote.name),
        estimated_rows = ?row_count,
        partitions = split.partition_count(),
        "resolved oracle table"
    );
    Ok((columns, remote, split))
}

/// Range splits of a large table over its primary key, if that is a single
/// column among `numbers`.
fn plan_table_splits(
    connection: &Connection,
    config: &OracleConfig,
    remote: &RemoteTable,
    numbers: &[String],
    estimated_rows: u64,
) -> Result<SplitPlan, String> {
    if config.max_splits <= 1 || estimated_rows < config.split_min_rows || numbers.is_empty() {
        return Ok(SplitPlan::single());
    }
    let key = rows(
        connection,
        "SELECT k.column_name FROM all_constraints c \
         JOIN all_cons_columns k ON k.owner = c.owner AND k.constraint_name = c.constraint_name \
         WHERE c.owner = :1 AND c.table_name = :2 AND c.constraint_type = 'P' \
         AND c.status = 'ENABLED' AND c.validated = 'VALIDATED'",
        &[&remote.schema, &remote.name],
    )?;
    let key = match strings(key)?.as_slice() {
        [key] if numbers.contains(key) => key.clone(),
        _ => return Ok(SplitPlan::single()),
    };
    let q = |s: &str| OracleDialect.quote_identifier(s);
    // One subquery each, so that both read only an end of the key's index.
    let end = |function: &str, round: &str| {
        format!(
            "(SELECT TO_CHAR({round}({function}({})), 'TM9') FROM {}.{})",
            q(&key),
            q(&remote.schema),
            q(&remote.name)
        )
    };
    let sql = format!(
        "SELECT {}, {} FROM dual",
        end("MIN", "FLOOR"),
        end("MAX", "CEIL")
    );
    let row = Fields(rows(connection, &sql, &[])?.pop().unwrap_or_default());
    // Keys may have more digits than a split boundary can.
    let (Ok(Some(min)), Ok(Some(max))) = (row.number(0), row.number(1)) else {
        return Ok(SplitPlan::single());
    };
    let bounds = plan_splits(
        min,
        max,
        estimated_rows,
        config.split_min_rows,
        config.max_splits,
    );
    Ok(SplitPlan::new(&key, bounds))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upper_case_names_are_shown_in_lower_case() {
        let names = Names(
            ["ORDERS", "Nation", "T1", "t1", "A_$1", "\u{c9}T\u{c9}"]
                .map(String::from)
                .into(),
        );
        let shown = ["orders", "Nation", "T1", "t1", "a_$1", "\u{e9}t\u{e9}"];
        assert_eq!(names.shown(), shown);
        let stored = |wanted: &str| names.resolve(wanted).map(|n| n.stored);
        assert_eq!(stored("orders").as_deref(), Some("ORDERS"));
        assert_eq!(stored("Orders").as_deref(), Some("ORDERS"));
        assert_eq!(stored("nation").as_deref(), Some("Nation"));
        assert_eq!(stored("t1").as_deref(), Some("t1"));
        assert_eq!(stored("T1").as_deref(), Some("T1"));
        assert_eq!(stored("missing"), None);
        // Two names that differ in case alone.
        let names = Names(vec!["Ab".into(), "aB".into()]);
        assert_eq!(names.resolve("ab"), None);
    }
}
