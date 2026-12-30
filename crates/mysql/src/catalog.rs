//! Catalog side: schema/table discovery and coordinator-side split planning.
//!
//! A MySQL database is an Arneb schema. Everything is read from
//! `information_schema` (MySQL 8.0 or later: the text-column pushdown rule
//! needs `information_schema.COLLATIONS.PAD_ATTRIBUTE`; see
//! [`Product`](crate::Product) for the other servers).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use arneb_rdbms::tls::{install_default_provider, SslMode};
use arneb_rdbms::{plan_splits, Dialect, RemoteColumn, RemoteTable, SplitPlan};
use async_trait::async_trait;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Pool, Row};

use crate::config::MysqlConfig;
use crate::source::MysqlConnectorFactory;
use crate::types::{base_type, is_unsigned, map_type, ColumnMeta};
use crate::{mysql_error, MysqlDialect, Product};

/// Shared state of one mounted MySQL catalog.
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) pool: Pool,
    pub(crate) config: MysqlConfig,
    /// What the server reported when the catalog connected.
    pub(crate) server: ServerInfo,
    /// Whether the pool's connections use TLS.
    encrypted: bool,
}

/// Server settings that decide what may be pushed down, read once when the
/// catalog connects.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ServerInfo {
    /// The product that answered.
    pub(crate) product: Product,
    /// `VERSION()`, e.g. `8.4.13` or `8.0.36-0ubuntu0.22.04.1`.
    pub(crate) version: String,
    /// `@@max_sort_length`: how many bytes of a string MySQL's sort keys
    /// hold (see [`crate::pushdown::exact_order`]). `None` if unreadable.
    pub(crate) max_sort_length: Option<u64>,
}

impl ServerInfo {
    /// Reads the settings of the server behind `conn`.
    async fn read(conn: &mut Conn) -> Result<Self, ConnectError> {
        let product = Product::detect(conn).await.map_err(ConnectError::Driver)?;
        let sql = if product.is_columnar() {
            "SELECT @@version_comment, NULL"
        } else {
            "SELECT VERSION(), @@max_sort_length"
        };
        let row: Option<Row> = conn.query_first(sql).await.map_err(ConnectError::Driver)?;
        let mut info = row
            .map_or(Ok(Self::default()), |row| Self::from_row(&row))
            .map_err(ConnectError::Other)?;
        info.product = product;
        Ok(info)
    }

    #[cfg(test)]
    pub(crate) fn new(version: &str, max_sort_length: Option<u64>) -> Self {
        Self {
            product: Product::default(),
            version: version.to_string(),
            max_sort_length,
        }
    }

    fn from_row(row: &Row) -> Result<Self, String> {
        Ok(Self {
            product: Product::default(),
            version: opt_text(row, 0)?.unwrap_or_default(),
            max_sort_length: opt_u64(row, 1)?,
        })
    }

    /// `major.minor.patch` of a MySQL server; `None` for another product
    /// (whose version numbers mean other features) or a version that does
    /// not parse.
    pub(crate) fn mysql_version(&self) -> Option<(u32, u32, u32)> {
        if self.product != Product::Mysql {
            return None;
        }
        let number = self.version.split(['-', ' ']).next()?;
        let mut parts = number.split('.').map(|p| p.parse::<u32>().ok());
        Some((parts.next()??, parts.next()??, parts.next()??))
    }

    /// Whether `CAST(… AS DOUBLE)` parses: MySQL 8.0.17 and later, and
    /// every other product. Before that it is a syntax error, so `AVG` (pushed as
    /// `AVG(CAST(col AS DOUBLE))`) runs in Arneb.
    pub(crate) fn cast_as_double(&self) -> bool {
        self.product != Product::Mysql || self.mysql_version().is_some_and(|v| v >= (8, 0, 17))
    }

    /// The widest `decimal` whose `SUM` cannot overflow on the server.
    /// MySQL and MariaDB sum in 65 digits. StarRocks and Doris sum in 38
    /// and return a wrong number past that, without an error, so there
    /// 20 digits stay free for the row count.
    pub(crate) fn max_sum_precision(&self) -> u8 {
        if self.product.is_columnar() {
            18
        } else {
            37
        }
    }
}

impl std::fmt::Debug for CatalogState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogState")
            .field("name", &self.name)
            .field("config", &self.config)
            .field("server", &self.server)
            .finish()
    }
}

impl CatalogState {
    /// A pooled connection, waiting at most `pool_wait_timeout_secs` (which
    /// includes opening a new connection when the pool has room).
    pub(crate) async fn conn(&self) -> Result<Conn, String> {
        let wait = Duration::from_secs(self.config.pool_wait_timeout_secs);
        match tokio::time::timeout(wait, self.pool.get_conn()).await {
            Ok(Ok(conn)) => Ok(conn),
            Ok(Err(e)) => Err(mysql_error(&e)),
            Err(_) => Err("no connection within pool_wait_timeout_secs (all \
                 max_connections busy, or the server did not answer)"
                .to_string()),
        }
    }
}

/// Why a catalog could not read the server's settings.
enum ConnectError {
    Driver(mysql_async::Error),
    Other(String),
}

impl std::fmt::Display for ConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Driver(e) => f.write_str(&mysql_error(e)),
            Self::Other(e) => f.write_str(e),
        }
    }
}

/// Opens a connection and reads [`ServerInfo`], within
/// `connect_timeout_secs`.
async fn server_info(pool: &Pool, config: &MysqlConfig) -> Result<ServerInfo, ConnectError> {
    let check = async {
        let mut conn = pool.get_conn().await.map_err(ConnectError::Driver)?;
        ServerInfo::read(&mut conn).await
    };
    tokio::time::timeout(config.connect_timeout(), check)
        .await
        .unwrap_or_else(|_| {
            Err(ConnectError::Other(
                "connecting took longer than connect_timeout_secs".into(),
            ))
        })
}

/// Whether an unencrypted connection may work where one that asked for TLS
/// failed with `e`: the server does not offer TLS, or the connection broke
/// (a failed handshake is not always told apart from other I/O errors).
/// An answer from the server, such as a wrong password, does not count.
fn unencrypted_may_work(e: &mysql_async::Error) -> bool {
    matches!(
        e,
        mysql_async::Error::Driver(mysql_async::DriverError::NoClientSslFlagFromServer)
            | mysql_async::Error::Io(_)
    )
}

/// A MySQL server mounted as an Arneb catalog; each database is a schema.
#[derive(Debug, Clone)]
pub struct MysqlCatalog {
    state: Arc<CatalogState>,
}

impl MysqlCatalog {
    /// Build the connection pool and check that the server answers.
    pub async fn connect(name: &str, config: MysqlConfig) -> Result<Self, ConnectorError> {
        let invalid =
            |e: String| ConnectorError::ConnectionFailed(format!("mysql catalog '{name}': {e}"));
        let fail = |e: String| {
            ConnectorError::ConnectionFailed(format!(
                "mysql catalog '{name}' ({}): {e}",
                config.display_target()
            ))
        };
        // The driver builds its rustls configuration with the default one.
        install_default_provider();
        let mut encrypted = config.ssl_mode != SslMode::Disable;
        let mut pool = Pool::new(config.driver_opts(true).map_err(invalid)?);
        let mut server = server_info(&pool, &config).await;
        if let Err(ConnectError::Driver(e)) = &server {
            if config.ssl_mode == SslMode::Prefer && unencrypted_may_work(e) {
                let plain = Pool::new(config.driver_opts(false).map_err(invalid)?);
                // If this fails too, the first error is the one to report.
                if let Ok(info) = server_info(&plain, &config).await {
                    tracing::warn!(
                        catalog = name,
                        error = %mysql_error(e),
                        "TLS to MySQL failed; ssl_mode = prefer connects unencrypted"
                    );
                    server = Ok(info);
                    pool = plain;
                    encrypted = false;
                }
            }
        }
        let server = server.map_err(|e| fail(e.to_string()))?;
        if config.aggregation_pushdown_enabled && !server.cast_as_double() {
            tracing::info!(
                catalog = name,
                version = %server.version,
                "MySQL before 8.0.17 (no CAST AS DOUBLE): AVG runs in Arneb"
            );
        }
        if server.product != Product::Mysql {
            tracing::info!(
                catalog = name,
                product = %server.product,
                version = %server.version,
                "connected to a MySQL-compatible server"
            );
        }
        let state = Arc::new(CatalogState {
            name: name.to_string(),
            pool,
            config,
            server,
            encrypted,
        });
        Ok(Self { state })
    }

    /// The product the server turned out to be.
    pub fn product(&self) -> Product {
        self.state.server.product
    }

    /// Whether connections to the server are encrypted.
    pub fn encrypted(&self) -> bool {
        self.state.encrypted
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> MysqlConnectorFactory {
        MysqlConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &MysqlConfig {
        &self.state.config
    }

    async fn list_schemas(&self) -> Result<Vec<String>, String> {
        let sql = "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA \
                   WHERE SCHEMA_NAME NOT IN ('information_schema', 'mysql', \
                   'performance_schema', 'sys', '_statistics_', \
                   '__internal_schema') ORDER BY 1";
        query_strings(&self.state, sql, ()).await
    }
}

#[async_trait]
impl CatalogProvider for MysqlCatalog {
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
            Arc::new(MysqlSchema {
                state: self.state.clone(),
                name: resolved,
            }) as Arc<dyn SchemaProvider>
        }))
    }
}

/// One remote database.
#[derive(Debug)]
pub struct MysqlSchema {
    state: Arc<CatalogState>,
    name: String,
}

/// Relation kinds read as tables (`SYSTEM VERSIONED` is a MariaDB table
/// that keeps its history; a plain `SELECT` reads its current rows).
const TABLE_TYPES: &str = "('BASE TABLE', 'VIEW', 'SYSTEM VIEW', 'SYSTEM VERSIONED')";

#[async_trait]
impl SchemaProvider for MysqlSchema {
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
            "SELECT TABLE_NAME FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_TYPE IN {TABLE_TYPES} ORDER BY 1"
        );
        query_strings(&self.state, &sql, (self.name.as_str(),))
            .await
            .map_err(|e| {
                CatalogError::Unavailable(format!("{}.{}: {e}", self.state.name, self.name))
            })
    }

    /// The database was found by [`resolve_name`], which also accepts a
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

impl MysqlSchema {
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
pub struct MysqlTable {
    columns: Vec<ColumnInfo>,
    remote: RemoteTable,
    split: SplitPlan,
    row_count: Option<u64>,
    /// The single integer primary-key column, if any.
    primary_key: Option<String>,
    topn_pushdown_enabled: bool,
    /// The join-pushdown group (the catalog name) when join pushdown is on.
    join_group: Option<String>,
}

impl TableProvider for MysqlTable {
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
        if self.topn_pushdown_enabled {
            // Integer columns are always orderable; list the others whose
            // MySQL order equals Arneb's (see `pushdown::exact_order`).
            let additional = self
                .remote
                .columns
                .iter()
                .zip(&self.columns)
                .enumerate()
                .filter(|(_, (remote, input))| {
                    !arneb_planner::topn::is_integer_type(&input.data_type)
                        && crate::pushdown::exact_order(remote, input)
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
        if let Some(group) = &self.join_group {
            use arneb_planner::remote_join::{JOIN_GROUP_PROPERTY, JOIN_KEY_COLUMNS_PROPERTY};
            let keys = self
                .remote
                .columns
                .iter()
                .zip(&self.columns)
                .enumerate()
                .filter(|(_, (remote, input))| crate::pushdown::join_key_column(remote, input))
                .map(|(index, _)| index.to_string())
                .collect::<Vec<_>>();
            props.insert(JOIN_GROUP_PROPERTY.into(), group.clone());
            props.insert(JOIN_KEY_COLUMNS_PROPERTY.into(), keys.join(","));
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

async fn query_rows(
    conn: &mut Conn,
    sql: &str,
    params: impl Into<mysql_async::Params> + Send,
) -> Result<Vec<Row>, String> {
    conn.exec::<Row, _, _>(sql, params)
        .await
        .map_err(|e| mysql_error(&e))
}

async fn query_strings(
    state: &CatalogState,
    sql: &str,
    params: impl Into<mysql_async::Params> + Send,
) -> Result<Vec<String>, String> {
    let mut conn = state.conn().await?;
    query_rows(&mut conn, sql, params)
        .await?
        .into_iter()
        .map(|r| text(&r, 0))
        .collect()
}

/// Column `i` of `row` as text (information_schema values may arrive as
/// binary strings).
fn text(row: &Row, i: usize) -> Result<String, String> {
    opt_text(row, i)?.ok_or_else(|| format!("unexpected NULL in metadata column {i}"))
}

fn opt_text(row: &Row, i: usize) -> Result<Option<String>, String> {
    match row.as_ref(i) {
        None | Some(mysql_async::Value::NULL) => Ok(None),
        Some(mysql_async::Value::Bytes(b)) => String::from_utf8(b.clone())
            .map(Some)
            .map_err(|_| format!("metadata column {i} is not UTF-8")),
        Some(other) => Ok(Some(other.as_sql(true).trim_matches('\'').to_string())),
    }
}

fn opt_u64(row: &Row, i: usize) -> Result<Option<u64>, String> {
    match row.as_ref(i) {
        None | Some(mysql_async::Value::NULL) => Ok(None),
        Some(mysql_async::Value::Int(v)) => Ok(u64::try_from(*v).ok()),
        Some(mysql_async::Value::UInt(v)) => Ok(Some(*v)),
        Some(mysql_async::Value::Bytes(b)) => Ok(std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.trim().parse().ok())),
        Some(_) => Err(format!("metadata column {i} is not a number")),
    }
}

async fn load_table(
    state: &CatalogState,
    schema: &str,
    name: &str,
    allowed: TableGate<'_>,
) -> Result<TableLookup, String> {
    let mut conn = state.conn().await?;
    let rels = query_rows(
        &mut conn,
        &format!(
            "SELECT TABLE_NAME, TABLE_ROWS FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND LOWER(TABLE_NAME) = LOWER(?) \
             AND TABLE_TYPE IN {TABLE_TYPES}"
        ),
        (schema, name),
    )
    .await?;
    let names = rels
        .iter()
        .map(|r| text(r, 0))
        .collect::<Result<Vec<_>, _>>()?;
    let Some(resolved) = resolve_name(&names, name) else {
        return Ok(TableLookup::Missing);
    };
    if !allowed(schema, &resolved) {
        return Ok(TableLookup::Denied);
    }
    let index = names
        .iter()
        .position(|n| *n == resolved)
        .expect("resolved name comes from rels");
    let product = state.server.product;
    // StarRocks and Doris report 0 rows until their statistics catch up
    // with a load, so there 0 means unknown, not empty.
    let table_rows = opt_u64(&rels[index], 1)?.filter(|&rows| rows > 0 || !product.is_columnar());

    let (pad, join) = if product.has_pad_attribute() {
        (
            "co.PAD_ATTRIBUTE",
            "LEFT JOIN information_schema.COLLATIONS co ON co.COLLATION_NAME = c.COLLATION_NAME",
        )
    } else {
        ("NULL", "")
    };
    let cols = query_rows(
        &mut conn,
        &format!(
            "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE, c.NUMERIC_PRECISION, \
             c.NUMERIC_SCALE, c.CHARACTER_MAXIMUM_LENGTH, c.IS_NULLABLE, c.COLLATION_NAME, \
             {pad}, c.CHARACTER_OCTET_LENGTH \
             FROM information_schema.COLUMNS c {join} \
             WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ? ORDER BY c.ORDINAL_POSITION"
        ),
        (schema, resolved.as_str()),
    )
    .await?;
    let mut columns = Vec::with_capacity(cols.len());
    let mut remote_columns = Vec::with_capacity(cols.len());
    for row in &cols {
        let col_name = text(row, 0)?;
        let data_type = text(row, 1)?;
        let column_type = text(row, 2)?;
        let collation = opt_text(row, 7)?;
        let pad = opt_text(row, 8)?;
        let meta = ColumnMeta {
            product,
            data_type: &data_type,
            column_type: &column_type,
            precision: opt_u64(row, 3)?,
            scale: opt_u64(row, 4)?,
            char_length: opt_u64(row, 5)?,
            collation: collation.as_deref(),
            pad_attribute: pad.as_deref(),
            octet_length: opt_u64(row, 9)?,
            max_sort_length: state.server.max_sort_length,
        };
        // BIT(n) reports its width as NUMERIC_PRECISION.
        let (arneb_type, remote_type) = map_type(&meta);
        columns.push(ColumnInfo {
            name: col_name.clone(),
            data_type: arneb_type,
            nullable: text(row, 6)? != "NO",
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

    // Splitting is an optimisation: if its key or min/max lookup fails, read
    // the table as one split rather than report it missing.
    let (primary_key, split) =
        match plan_table_splits(state, &mut conn, &remote, table_rows.unwrap_or(0)).await {
            Ok(planned) => planned,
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
        estimated_rows = ?table_rows,
        partitions = split.partition_count(),
        "resolved mysql table"
    );
    Ok(TableLookup::Found(Arc::new(MysqlTable {
        columns,
        remote,
        split,
        row_count: table_rows,
        primary_key,
        topn_pushdown_enabled: state.config.topn_pushdown_enabled,
        join_group: state
            .config
            .join_pushdown_enabled
            .then(|| state.name.clone()),
    })))
}

/// The single signed-range integer primary key (`BIGINT UNSIGNED` keys may
/// exceed the i64 bounds), and primary-key range splits for large tables
/// that have one.
async fn plan_table_splits(
    state: &CatalogState,
    conn: &mut Conn,
    remote: &RemoteTable,
    estimated_rows: u64,
) -> Result<(Option<String>, SplitPlan), String> {
    let config = &state.config;
    let keys = query_rows(
        conn,
        "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY' \
         ORDER BY SEQ_IN_INDEX",
        (remote.schema.as_str(), remote.name.as_str()),
    )
    .await?;
    let [key] = keys.as_slice() else {
        return Ok((None, SplitPlan::single()));
    };
    let column = text(key, 0)?;
    let Some(remote_column) = remote.columns.iter().find(|c| c.name == column) else {
        return Ok((None, SplitPlan::single()));
    };
    let integer = matches!(
        base_type(&remote_column.remote_type),
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
    );
    if !integer
        || (base_type(&remote_column.remote_type) == "bigint"
            && is_unsigned(&remote_column.remote_type))
    {
        return Ok((None, SplitPlan::single()));
    }
    if config.max_splits <= 1 || estimated_rows < config.split_min_rows {
        return Ok((Some(column), SplitPlan::single()));
    }
    let q = |s: &str| MysqlDialect.quote_identifier(s);
    let sql = format!(
        "SELECT CAST(MIN({c}) AS SIGNED), CAST(MAX({c}) AS SIGNED) FROM {}.{}",
        q(&remote.schema),
        q(&remote.name),
        c = q(&column)
    );
    let rows = query_rows(conn, &sql, ()).await?;
    let bounds = rows.first().map(|r| {
        let get = |i| match r.as_ref(i) {
            Some(mysql_async::Value::Int(v)) => Some(*v),
            Some(mysql_async::Value::UInt(v)) => i64::try_from(*v).ok(),
            _ => None,
        };
        (get(0), get(1))
    });
    let Some((Some(min), Some(max))) = bounds else {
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
    fn server_version() {
        let cases = [
            ("8.4.13", Some((8, 4, 13)), true),
            ("8.0.17", Some((8, 0, 17)), true),
            ("8.0.36-0ubuntu0.22.04.1", Some((8, 0, 36)), true),
            ("9.1.0-commercial", Some((9, 1, 0)), true),
            ("8.0.16", Some((8, 0, 16)), false),
            ("8.0.11-log", Some((8, 0, 11)), false),
            ("5.7.44", Some((5, 7, 44)), false),
            ("8.0", None, false),
            ("", None, false),
        ];
        for (version, parsed, cast) in cases {
            let server = ServerInfo::new(version, None);
            assert_eq!(server.mysql_version(), parsed, "{version}");
            assert_eq!(server.cast_as_double(), cast, "{version}");
            assert_eq!(server.max_sum_precision(), 37, "{version}");
        }
        // Another product's version number says nothing about MySQL.
        for (product, version, sum) in [
            (Product::MariaDb, "10.11.6-MariaDB", 37),
            (Product::StarRocks, "8.0.33", 18),
            (Product::Doris, "5.7.99", 18),
        ] {
            let server = ServerInfo {
                product,
                ..ServerInfo::new(version, None)
            };
            assert_eq!(server.mysql_version(), None, "{version}");
            assert!(server.cast_as_double(), "{version}");
            assert_eq!(server.max_sum_precision(), sum, "{version}");
        }
    }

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
