//! Catalog side: indices, aliases and data streams as tables.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use async_trait::async_trait;
use serde::Deserialize;

use crate::client::RestClient;
use crate::config::ElasticsearchConfig;
use crate::mapping::{self, Index, Table};
use crate::pushdown::write_topn_properties;
use crate::source::{count, ElasticsearchConnectorFactory};

/// The one schema of a catalog.
pub const SCHEMA: &str = "default";
/// Documents per page of a scan.
const PAGE_SIZE: usize = 1000;

/// Shared state of one mounted catalog.
#[derive(Debug)]
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) client: Arc<RestClient>,
    pub(crate) config: ElasticsearchConfig,
    pub(crate) opensearch: bool,
    /// Tables whose hidden fields were already logged.
    warned: Mutex<HashSet<String>>,
}

/// An Elasticsearch or OpenSearch cluster mounted as an Arneb catalog.
#[derive(Debug, Clone)]
pub struct ElasticsearchCatalog {
    state: Arc<CatalogState>,
}

impl ElasticsearchCatalog {
    /// Checks that the server answers and is one Arneb can read.
    pub async fn connect(name: &str, config: ElasticsearchConfig) -> Result<Self, ConnectorError> {
        #[derive(Deserialize)]
        struct Info {
            version: Version,
        }
        #[derive(Deserialize)]
        struct Version {
            number: String,
            distribution: Option<String>,
        }
        let fail = |e: String| {
            ConnectorError::ConnectionFailed(format!(
                "elasticsearch catalog '{name}' ({}): {e}",
                config.display_target()
            ))
        };
        let client = RestClient::new(&config).map_err(fail)?;
        if config.sends_password_in_clear() {
            tracing::warn!(
                catalog = name,
                "the password or API key is sent unencrypted; use an https:// connection_url"
            );
        }
        let info: Info = client.get(&[], &[]).await.map_err(|e| fail(e.message))?;
        let opensearch = info.version.distribution.as_deref() == Some("opensearch");
        if !opensearch && !has_fields_option(&info.version.number) {
            return Err(fail(format!(
                "Elasticsearch {} is too old, 7.10 or later is needed",
                info.version.number
            )));
        }
        tracing::debug!(
            catalog = name, version = %info.version.number, opensearch, "connected"
        );
        Ok(Self {
            state: Arc::new(CatalogState {
                name: name.to_string(),
                client: Arc::new(client),
                config,
                opensearch,
                warned: Mutex::default(),
            }),
        })
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> ElasticsearchConnectorFactory {
        ElasticsearchConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &ElasticsearchConfig {
        &self.state.config
    }
}

/// Whether a version has the `fields` option of a search (7.10).
fn has_fields_option(version: &str) -> bool {
    let mut parts = version.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
    let version = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
    version >= (7, 10)
}

#[async_trait]
impl CatalogProvider for ElasticsearchCatalog {
    async fn schema_names(&self) -> Vec<String> {
        vec![SCHEMA.into()]
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        name.eq_ignore_ascii_case(SCHEMA).then(|| {
            Arc::new(ElasticsearchSchema {
                state: self.state.clone(),
            }) as Arc<dyn SchemaProvider>
        })
    }
}

/// The schema holding every table.
#[derive(Debug)]
pub struct ElasticsearchSchema {
    state: Arc<CatalogState>,
}

#[async_trait]
impl SchemaProvider for ElasticsearchSchema {
    async fn table_names(&self) -> Vec<String> {
        self.try_table_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, error = %e, "failed to list tables");
            Vec::new()
        })
    }

    /// A server that cannot be reached is an error, not an empty schema.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        names(&self.state)
            .await
            .map_err(|e| CatalogError::Unavailable(format!("{}: {e}", self.state.name)))
    }

    fn canonical_name(&self) -> Option<String> {
        Some(SCHEMA.into())
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.table_if_allowed(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                tracing::warn!(catalog = %self.state.name, table = name, error = %e, "failed to load table");
                None
            }
        }
    }

    /// Asks `allowed` once the name is resolved, before the mapping is
    /// loaded. A failed metadata request is `Unavailable`, not a missing
    /// table.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        load_table(&self.state, name, allowed)
            .await
            .map_err(|e| CatalogError::Unavailable(format!("{}.{name}: {e}", self.state.name)))
    }
}

/// A table, resolved at planning time on the coordinator.
#[derive(Debug)]
pub struct ElasticsearchTable {
    table: Table,
    row_count: Option<u64>,
    /// Whether to offer the planner columns to sort by.
    topn: bool,
    opensearch: bool,
}

impl TableProvider for ElasticsearchTable {
    /// The table was found by [`resolve_name`], which also accepts a unique
    /// case-insensitive match.
    fn canonical_name(&self) -> Option<(String, String)> {
        Some((SCHEMA.into(), self.table.name.clone()))
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.table.columns.iter().map(|c| c.info()).collect()
    }

    fn properties(&self) -> HashMap<String, String> {
        let mut props = HashMap::new();
        self.table.write_properties(&mut props);
        if self.topn {
            write_topn_properties(&self.table.columns, self.opensearch, &mut props);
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

/// The open indices, aliases and data streams. Those whose name starts with
/// a dot belong to the server.
async fn names(state: &CatalogState) -> Result<Vec<String>, String> {
    #[derive(Deserialize)]
    struct Named {
        name: String,
    }
    #[derive(Deserialize)]
    struct Resolved {
        indices: Vec<Named>,
        aliases: Vec<Named>,
        #[serde(default)]
        data_streams: Vec<Named>,
    }
    let found: Resolved = state
        .client
        .get(&["_resolve", "index", "*"], &[("expand_wildcards", "open")])
        .await?;
    let names: BTreeSet<String> = found
        .indices
        .into_iter()
        .chain(found.aliases)
        .chain(found.data_streams)
        .map(|n| n.name)
        // A remote cluster's are `cluster:index`.
        .filter(|name| !name.starts_with('.') && !name.contains(':'))
        .collect();
    Ok(names.into_iter().collect())
}

/// Exact match first, then a unique case-insensitive one.
fn resolve_name(names: Vec<String>, wanted: &str) -> Option<String> {
    if names.iter().any(|n| n == wanted) {
        return Some(wanted.to_string());
    }
    let mut matches = names.into_iter().filter(|n| n.eq_ignore_ascii_case(wanted));
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

async fn load_table(
    state: &CatalogState,
    name: &str,
    allowed: TableGate<'_>,
) -> Result<TableLookup, String> {
    let Some(name) = resolve_name(names(state).await?, name) else {
        return Ok(TableLookup::Missing);
    };
    if !allowed(SCHEMA, &name) {
        return Ok(TableLookup::Denied);
    }
    let indices: BTreeMap<String, Index> = state
        .client
        .get(&[&name], &[("flat_settings", "true")])
        .await?;
    let found = mapping::columns(&indices, state.opensearch)?;
    if !found.hidden.is_empty() {
        let first = state
            .warned
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(name.clone());
        if first {
            tracing::warn!(
                catalog = %state.name,
                table = %name,
                fields = %found.hidden.join(", "),
                "hiding fields Arneb cannot read"
            );
        }
    }
    // Only an estimate; a scan does its own counting.
    let row_count = count(state, &name).await.ok();
    let shards = indices.values().map(Index::shards).sum();
    let page_size = indices
        .values()
        .filter_map(Index::max_result_window)
        .fold(PAGE_SIZE, usize::min)
        .max(1);
    Ok(TableLookup::Found(Arc::new(ElasticsearchTable {
        table: Table {
            name,
            columns: found.columns,
            slices: slices(&state.config, shards, row_count),
            page_size,
        },
        row_count,
        topn: state.config.topn_pushdown_enabled,
        opensearch: state.opensearch,
    })))
}

/// Scan partitions. More slices than shards would make the server look at
/// every document of a shard once per slice.
fn slices(config: &ElasticsearchConfig, shards: usize, rows: Option<u64>) -> usize {
    let by_rows = rows.unwrap_or(0).div_ceil(config.split_min_rows.max(1));
    usize::try_from(by_rows)
        .unwrap_or(usize::MAX)
        .min(config.max_splits)
        .min(shards)
        .max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_resolve_exactly_then_by_case() {
        let names = || ["Events", "events", "Users"].map(String::from).to_vec();
        assert_eq!(resolve_name(names(), "events").as_deref(), Some("events"));
        assert_eq!(resolve_name(names(), "users").as_deref(), Some("Users"));
        assert_eq!(resolve_name(names(), "EVENTS"), None, "two candidates");
        assert_eq!(resolve_name(names(), "missing"), None);
    }

    #[test]
    fn versions() {
        for (version, ok) in [
            ("7.9.3", false),
            ("6.8.0", false),
            ("7.10.2", true),
            ("7.17.29", true),
            ("9.2.3-SNAPSHOT", true),
        ] {
            assert_eq!(has_fields_option(version), ok, "{version}");
        }
    }

    #[test]
    fn slices_follow_shards_and_rows() {
        let mut config = ElasticsearchConfig::new("http://h");
        config.split_min_rows = 100;
        config.max_splits = 4;
        assert_eq!(slices(&config, 3, Some(1000)), 3);
        assert_eq!(slices(&config, 9, Some(1000)), 4);
        assert_eq!(slices(&config, 9, Some(150)), 2);
        assert_eq!(slices(&config, 9, Some(0)), 1);
        assert_eq!(slices(&config, 0, None), 1);
    }
}
