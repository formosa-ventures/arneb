//! Catalog side: schema/table discovery and coordinator-side split planning.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use arneb_rdbms::tls::{client_config, SslMode};
use arneb_rdbms::{plan_splits, RemoteColumn, RemoteTable, SplitPlan};
use async_trait::async_trait;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
use tokio_postgres::config::{SslMode as DriverSslMode, SslNegotiation};
use tokio_postgres::error::SqlState;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::config::PostgresConfig;
use crate::source::PostgresConnectorFactory;
use crate::types::map_type;
use crate::{pg_error, PostgresDialect};

/// Shared state of one mounted PostgreSQL catalog.
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) pool: Pool,
    pub(crate) config: PostgresConfig,
    /// For connections outside the pool (cancel requests).
    pub(crate) tls: MakeRustlsConnect,
    /// Whether the connection made at mount was encrypted; `None` if the
    /// server cannot tell.
    encrypted: Option<bool>,
}

impl std::fmt::Debug for CatalogState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogState")
            .field("name", &self.name)
            .field("config", &self.config)
            .finish()
    }
}

/// A PostgreSQL database mounted as an Arneb catalog.
#[derive(Debug, Clone)]
pub struct PostgresCatalog {
    state: Arc<CatalogState>,
}

impl PostgresCatalog {
    /// Build the connection pool and check that the database answers.
    ///
    /// Under `ssl_mode = "prefer"`, a server that offers TLS but cannot be
    /// used with it is connected to unencrypted, with a warning.
    pub async fn connect(name: &str, config: PostgresConfig) -> Result<Self, ConnectorError> {
        let fail = |e: String| {
            ConnectorError::ConnectionFailed(format!("postgresql catalog '{name}': {e}"))
        };
        let mut driver = config.driver_config().map_err(fail)?;
        config.validate_tls().map_err(fail)?;
        let mode = config.effective_ssl_mode();
        let mut tls = client_config(mode, config.ssl_root_cert.clone()).map_err(fail)?;
        if driver.get_ssl_negotiation() == SslNegotiation::Direct {
            // The server refuses a direct TLS connection without it.
            tls.alpn_protocols = vec![b"postgresql".to_vec()];
        }
        let tls = MakeRustlsConnect::new(tls);
        let mut pool = build_pool(&config, driver.clone(), tls.clone()).map_err(fail)?;
        let mut first = pool.get().await;
        if let Err(tls_error) = &first {
            if mode == SslMode::Prefer && unencrypted_may_work(tls_error) {
                driver.ssl_mode(DriverSslMode::Disable);
                let plain = build_pool(&config, driver, tls.clone()).map_err(fail)?;
                // If this fails too, the first error is the one to report.
                if let Ok(client) = plain.get().await {
                    tracing::warn!(
                        catalog = name,
                        error = %pool_error(tls_error),
                        "TLS to PostgreSQL failed; ssl_mode = prefer connects unencrypted"
                    );
                    first = Ok(client);
                    pool = plain;
                }
            }
        }
        let client = first.map_err(|e| {
            ConnectorError::ConnectionFailed(format!(
                "postgresql catalog '{name}' ({}): {}",
                config.display_target(),
                pool_error(&e)
            ))
        })?;
        client
            .simple_query("SELECT 1")
            .await
            .map_err(|e| fail(pg_error(&e)))?;
        // Not every server that speaks the protocol has this view.
        let encrypted = client
            .query_one(
                "SELECT ssl FROM pg_catalog.pg_stat_ssl WHERE pid = pg_backend_pid()",
                &[],
            )
            .await
            .ok()
            .and_then(|row| row.try_get(0).ok());
        drop(client);
        let state = Arc::new(CatalogState {
            name: name.to_string(),
            pool,
            config,
            tls,
            encrypted,
        });
        Ok(Self { state })
    }

    /// Whether connections to the server are encrypted, as it reported when
    /// the catalog was mounted; `None` if it could not tell.
    pub fn encrypted(&self) -> Option<bool> {
        self.state.encrypted
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> PostgresConnectorFactory {
        PostgresConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &PostgresConfig {
        &self.state.config
    }
}

/// The catalog's connection pool.
fn build_pool(
    config: &PostgresConfig,
    driver: tokio_postgres::Config,
    tls: MakeRustlsConnect,
) -> Result<Pool, String> {
    let manager = Manager::from_config(
        driver,
        tls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    // Without these a full pool or an unresponsive host makes a query
    // (or planning, which needs a connection for metadata) wait forever.
    Pool::builder(manager)
        .max_size(config.max_connections.max(1))
        .runtime(Runtime::Tokio1)
        .wait_timeout(Some(Duration::from_secs(config.pool_wait_timeout_secs)))
        .create_timeout(Some(Duration::from_secs(config.connect_timeout_secs)))
        .build()
        .map_err(|e| e.to_string())
}

/// Whether an unencrypted connection may work where one that tried TLS
/// failed with `e`: the handshake failed, or `pg_hba.conf` has no entry for
/// encrypted connections (`hostnossl`). A wrong password does not count.
fn unencrypted_may_work(e: &deadpool_postgres::PoolError) -> bool {
    match e {
        deadpool_postgres::PoolError::Backend(e) => {
            // The driver has no accessor for this kind of error.
            e.code() == Some(&SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
                || e.to_string().starts_with("error performing TLS handshake")
        }
        _ => false,
    }
}

/// SQL for a column's type name as `map_type` reads it: the bare `typname`
/// for built-in types, schema-qualified otherwise, so a user type that
/// shares a built-in's name (`public.date`) is unsupported, not misread.
const TYPE_NAME: &str = "CASE WHEN t.typnamespace = 'pg_catalog'::regnamespace \
     THEN t.typname::text ELSE t.typnamespace::regnamespace::text || '.' || t.typname END";

pub(crate) fn pool_error(e: &deadpool_postgres::PoolError) -> String {
    match e {
        deadpool_postgres::PoolError::Backend(e) => pg_error(e),
        deadpool_postgres::PoolError::Timeout(deadpool_postgres::TimeoutType::Wait) => {
            "no free connection within pool_wait_timeout_secs (all max_connections busy)"
                .to_string()
        }
        deadpool_postgres::PoolError::Timeout(deadpool_postgres::TimeoutType::Create) => {
            "connecting took longer than connect_timeout_secs".to_string()
        }
        other => other.to_string(),
    }
}

impl PostgresCatalog {
    async fn list_schemas(&self) -> Result<Vec<String>, String> {
        let sql = "SELECT nspname FROM pg_namespace \
                   WHERE nspname NOT IN ('pg_catalog', 'information_schema') \
                   AND nspname NOT LIKE 'pg\\_toast%' AND nspname NOT LIKE 'pg\\_temp\\_%' \
                   ORDER BY 1";
        query_strings(&self.state, sql, &[]).await
    }
}

#[async_trait]
impl CatalogProvider for PostgresCatalog {
    async fn schema_names(&self) -> Vec<String> {
        match self.try_schema_names().await {
            Ok(names) => names,
            Err(e) => {
                tracing::warn!(catalog = %self.state.name, error = %e, "failed to list schemas");
                Vec::new()
            }
        }
    }

    /// A server that cannot be reached is an error, not an empty catalog.
    async fn try_schema_names(&self) -> Result<Vec<String>, CatalogError> {
        self.list_schemas()
            .await
            .map_err(|e| CatalogError::Unavailable(format!("{}: {e}", self.state.name)))
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        match self.try_schema(name).await {
            Ok(schema) => schema,
            Err(e) => {
                tracing::warn!(catalog = %self.state.name, schema = name, error = %e, "failed to look up schema");
                None
            }
        }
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
        Ok(resolve_name(&names, name).map(|resolved| {
            Arc::new(PostgresSchema {
                state: self.state.clone(),
                name: resolved,
            }) as Arc<dyn SchemaProvider>
        }))
    }
}

/// One remote schema.
#[derive(Debug)]
pub struct PostgresSchema {
    state: Arc<CatalogState>,
    name: String,
}

/// Relation kinds read as tables: ordinary, view, materialized view,
/// foreign, partitioned.
const RELKINDS: &str = "('r', 'v', 'm', 'f', 'p')";

#[async_trait]
impl SchemaProvider for PostgresSchema {
    async fn table_names(&self) -> Vec<String> {
        match self.try_table_names().await {
            Ok(names) => names,
            Err(e) => {
                tracing::warn!(catalog = %self.state.name, schema = %self.name, error = %e, "failed to list tables");
                Vec::new()
            }
        }
    }

    /// A server that cannot be reached is an error, not an empty schema.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        let sql = format!(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relkind IN {RELKINDS} ORDER BY 1"
        );
        query_strings(&self.state, &sql, &[&self.name])
            .await
            .map_err(|e| {
                CatalogError::Unavailable(format!("{}.{}: {e}", self.state.name, self.name))
            })
    }

    /// The schema was found by [`resolve_name`], which also accepts a
    /// unique case-insensitive match.
    fn canonical_name(&self) -> Option<String> {
        Some(self.name.clone())
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.load(name, &|_, _| true).await {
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
        self.load(name, allowed).await
    }
}

impl PostgresSchema {
    async fn load(&self, name: &str, allowed: TableGate<'_>) -> Result<TableLookup, CatalogError> {
        load_table(&self.state, &self.name, name, allowed)
            .await
            .map_err(|e| {
                CatalogError::Unavailable(format!("{}.{}.{name}: {e}", self.state.name, self.name))
            })
    }
}

/// A remote table, resolved at planning time on the coordinator.
#[derive(Debug)]
pub struct PostgresTable {
    columns: Vec<ColumnInfo>,
    remote: RemoteTable,
    /// Each column's `pg_attribute.atttypmod`.
    typmods: Vec<i32>,
    split: SplitPlan,
    primary_key: Option<String>,
    topn_pushdown_enabled: bool,
    /// The catalog name when join pushdown is enabled.
    join_group: Option<String>,
    row_count: Option<u64>,
}

impl TableProvider for PostgresTable {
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
        if let Some(group) = &self.join_group {
            use arneb_planner::remote_join::{JOIN_GROUP_PROPERTY, JOIN_KEY_COLUMNS_PROPERTY};
            let keys = self
                .remote
                .columns
                .iter()
                .zip(&self.columns)
                .zip(&self.typmods)
                .enumerate()
                .filter(|(_, ((remote, input), typmod))| {
                    crate::dialect::join_key_column(remote, input, **typmod)
                })
                .map(|(index, _)| index.to_string())
                .collect::<Vec<_>>();
            props.insert(JOIN_GROUP_PROPERTY.into(), group.clone());
            props.insert(JOIN_KEY_COLUMNS_PROPERTY.into(), keys.join(","));
        }
        if self.topn_pushdown_enabled {
            let additional = self
                .remote
                .columns
                .iter()
                .zip(&self.columns)
                .enumerate()
                .filter(|(_, (remote, input))| {
                    !arneb_planner::topn::is_integer_type(&input.data_type)
                        && crate::dialect::column_ordering(remote, input).is_some()
                })
                .map(|(index, _)| index.to_string())
                .collect::<Vec<_>>();
            if !additional.is_empty() {
                props.insert(
                    arneb_planner::topn::TOPN_ORDERED_COLUMNS.into(),
                    additional.join(","),
                );
            }
            props.insert(
                arneb_planner::topn::TOPN_KEY.into(),
                self.primary_key.clone().unwrap_or_default(),
            );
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

async fn query_strings(
    state: &CatalogState,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> Result<Vec<String>, String> {
    let client = state.pool.get().await.map_err(|e| pool_error(&e))?;
    let rows = client.query(sql, params).await.map_err(|e| pg_error(&e))?;
    Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
}

async fn load_table(
    state: &CatalogState,
    schema: &str,
    name: &str,
    allowed: TableGate<'_>,
) -> Result<TableLookup, String> {
    let client = state.pool.get().await.map_err(|e| pool_error(&e))?;
    let rel_sql = format!(
        "SELECT c.oid, c.relname, c.reltuples::float8 FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relkind IN {RELKINDS} AND lower(c.relname) = lower($2)"
    );
    let rels = client
        .query(&rel_sql, &[&schema, &name])
        .await
        .map_err(|e| pg_error(&e))?;
    let names: Vec<String> = rels.iter().map(|r| r.get(1)).collect();
    let Some(resolved) = resolve_name(&names, name) else {
        return Ok(TableLookup::Missing);
    };
    if !allowed(schema, &resolved) {
        return Ok(TableLookup::Denied);
    }
    let rel = rels
        .iter()
        .find(|r| r.get::<_, String>(1) == resolved)
        .expect("resolved name comes from rels");
    let oid: u32 = rel.get(0);
    let reltuples: f64 = rel.get(2);

    let cols = client
        .query(
            &format!(
                "SELECT a.attname, {TYPE_NAME}, a.atttypmod, a.attnotnull FROM pg_attribute a \
             JOIN pg_type t ON t.oid = a.atttypid \
             WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum"
            ),
            &[&oid],
        )
        .await
        .map_err(|e| pg_error(&e))?;
    let mut columns = Vec::with_capacity(cols.len());
    let mut remote_columns = Vec::with_capacity(cols.len());
    let mut typmods = Vec::with_capacity(cols.len());
    for row in &cols {
        let col_name: String = row.get(0);
        let typname: String = row.get(1);
        let typmod: i32 = row.get(2);
        let not_null: bool = row.get(3);
        let (data_type, remote_type) =
            map_type(&typname, typmod, state.config.unconstrained_numeric_scale);
        typmods.push(typmod);
        columns.push(ColumnInfo {
            name: col_name.clone(),
            data_type,
            nullable: !not_null,
        });
        remote_columns.push(RemoteColumn {
            name: col_name,
            remote_type,
        });
    }
    let remote = RemoteTable {
        schema: schema.to_string(),
        name: resolved,
        columns: remote_columns,
    };

    // reltuples is -1 for a never-analyzed table (PostgreSQL 14+).
    let row_count = (reltuples >= 0.0).then_some(reltuples as u64);
    // Splitting is an optimisation: if its key or min/max lookup fails (a
    // permission on the key, a transient error), read the table as one split
    // rather than report it missing.
    let (primary_key, split) =
        match plan_table_splits(state, &client, oid, &remote, row_count.unwrap_or(0)).await {
            Ok(split) => split,
            Err(e) => {
                tracing::warn!(
                    catalog = %state.name,
                    schema = %schema,
                    table = %name,
                    error = %e,
                    "split planning failed; reading the table as one split"
                );
                (None, SplitPlan::single())
            }
        };
    tracing::debug!(
        target: "arneb::rdbms",
        catalog = %state.name,
        table = %format!("{}.{}", remote.schema, remote.name),
        estimated_rows = ?row_count,
        partitions = split.partition_count(),
        "resolved postgresql table"
    );
    Ok(TableLookup::Found(Arc::new(PostgresTable {
        columns,
        remote,
        typmods,
        split,
        primary_key,
        topn_pushdown_enabled: state.config.topn_pushdown_enabled,
        join_group: state
            .config
            .join_pushdown_enabled
            .then(|| state.name.clone()),
        row_count,
    })))
}

/// Primary-key range splits for large tables with a single integer key.
async fn plan_table_splits(
    state: &CatalogState,
    client: &tokio_postgres::Client,
    oid: u32,
    remote: &RemoteTable,
    estimated_rows: u64,
) -> Result<(Option<String>, SplitPlan), String> {
    let config = &state.config;
    let keys = client
        .query(
            &format!(
                "SELECT a.attname, {TYPE_NAME} FROM pg_index i \
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
             JOIN pg_type t ON t.oid = a.atttypid \
             WHERE i.indrelid = $1 AND i.indisprimary AND i.indnkeyatts = 1"
            ),
            &[&oid],
        )
        .await
        .map_err(|e| pg_error(&e))?;
    let [key] = keys.as_slice() else {
        return Ok((None, SplitPlan::single()));
    };
    let column: String = key.get(0);
    let typname: String = key.get(1);
    if !matches!(typname.as_str(), "int2" | "int4" | "int8") {
        return Ok((None, SplitPlan::single()));
    }
    if config.max_splits <= 1 || estimated_rows < config.split_min_rows {
        return Ok((Some(column), SplitPlan::single()));
    }
    let q = |s: &str| arneb_rdbms::Dialect::quote_identifier(&PostgresDialect, s);
    let sql = format!(
        "SELECT min({c})::int8, max({c})::int8 FROM {}.{}",
        q(&remote.schema),
        q(&remote.name),
        c = q(&column)
    );
    let row = client
        .query_one(&sql, &[])
        .await
        .map_err(|e| pg_error(&e))?;
    let (Some(min), Some(max)) = (row.get::<_, Option<i64>>(0), row.get::<_, Option<i64>>(1))
    else {
        return Ok((Some(column), SplitPlan::single()));
    };
    let bounds = plan_splits(
        min,
        max,
        estimated_rows,
        config.split_min_rows,
        config.max_splits,
    );
    Ok((Some(column.clone()), SplitPlan::new(column, bounds)))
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
        let ambiguous = vec!["T".to_string(), "t2".to_string(), "t".to_string()];
        assert_eq!(resolve_name(&ambiguous, "t").as_deref(), Some("t"));
        let ambiguous = vec!["Ab".to_string(), "aB".to_string()];
        assert_eq!(resolve_name(&ambiguous, "ab"), None);
    }
}
