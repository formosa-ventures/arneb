//! Catalog side: every topic is a table of the schema [`SCHEMA`].

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use async_trait::async_trait;

use crate::client::{Client, Lookup, Topic, EARLIEST, LATEST};
use crate::config::KafkaConfig;
use crate::decode::{Schemas, Table};
use crate::registry::Registry;
use crate::source::KafkaConnectorFactory;
use crate::split::{plan_splits, OffsetRange, ReadPlan};

/// The only schema of a Kafka catalog.
pub const SCHEMA: &str = "default";

/// Shared state of one mounted Kafka catalog.
#[derive(Debug)]
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) client: Client,
    pub(crate) registry: Option<Arc<Registry>>,
    config: KafkaConfig,
}

/// A Kafka cluster mounted as an Arneb catalog.
#[derive(Debug, Clone)]
pub struct KafkaCatalog {
    state: Arc<CatalogState>,
}

impl KafkaCatalog {
    /// Checks that a bootstrap server answers and accepts the login.
    pub async fn connect(name: &str, config: KafkaConfig) -> Result<Self, ConnectorError> {
        let fail = |e: String| {
            ConnectorError::ConnectionFailed(format!(
                "kafka catalog '{name}' ({}): {e}",
                config.display_target()
            ))
        };
        let client = Client::new(&config).map_err(fail)?;
        if config.sends_password_in_clear() {
            tracing::warn!(
                catalog = name,
                "the Kafka password is sent unencrypted; use ssl_mode or a SCRAM sasl_mechanism"
            );
        }
        client.check().await.map_err(fail)?;
        config.validate_registry().map_err(fail)?;
        let registry = Registry::new(&config).map_err(fail)?.map(Arc::new);
        if let Some(registry) = &registry {
            if config.sends_registry_password_in_clear() {
                tracing::warn!(
                    catalog = name,
                    "the schema registry password is sent unencrypted; use an https:// URL"
                );
            }
            registry.check().await.map_err(fail)?;
        }
        Ok(Self {
            state: Arc::new(CatalogState {
                name: name.to_string(),
                client,
                registry,
                config,
            }),
        })
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> KafkaConnectorFactory {
        KafkaConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &KafkaConfig {
        &self.state.config
    }
}

#[async_trait]
impl CatalogProvider for KafkaCatalog {
    async fn schema_names(&self) -> Vec<String> {
        vec![SCHEMA.into()]
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        name.eq_ignore_ascii_case(SCHEMA).then(|| {
            Arc::new(KafkaSchema {
                state: self.state.clone(),
            }) as Arc<dyn SchemaProvider>
        })
    }
}

/// The topics of the cluster.
#[derive(Debug)]
pub struct KafkaSchema {
    state: Arc<CatalogState>,
}

#[async_trait]
impl SchemaProvider for KafkaSchema {
    async fn table_names(&self) -> Vec<String> {
        self.try_table_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, error = %e, "failed to list topics");
            Vec::new()
        })
    }

    /// A cluster that cannot be reached is an error, not an empty schema.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        self.state
            .client
            .topic_names()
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
                tracing::warn!(catalog = %self.state.name, topic = name, error = %e, "failed to load topic");
                None
            }
        }
    }

    /// Asks `allowed` once the name is resolved, before the offsets are
    /// read. A failed request is `Unavailable`, not a missing table.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        load_table(&self.state, name, allowed).await.map_err(|e| {
            CatalogError::Unavailable(format!("{}.{SCHEMA}.{name}: {e}", self.state.name))
        })
    }
}

/// A topic and the messages it held when the query was planned.
#[derive(Debug)]
pub struct KafkaTable {
    columns: Vec<ColumnInfo>,
    plan: ReadPlan,
}

impl TableProvider for KafkaTable {
    /// The topic may have been found by a unique case-insensitive match.
    fn canonical_name(&self) -> Option<(String, String)> {
        Some((SCHEMA.into(), self.plan.topic.clone()))
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn properties(&self) -> HashMap<String, String> {
        let mut props = HashMap::new();
        self.plan.write_properties(&mut props);
        props
    }

    fn statistics(&self) -> Option<TableStatistics> {
        Some(TableStatistics {
            row_count: Some(self.plan.message_count()),
            ..Default::default()
        })
    }
}

/// The topic called `name`, or else the only one that differs in case.
async fn find_topic(state: &CatalogState, name: &str) -> Result<Option<Topic>, String> {
    if let Lookup::Found(topic) = state.client.topic_with_retries(name).await? {
        return Ok(Some(topic));
    }
    let names = state.client.topic_names().await?;
    let mut matches = names.iter().filter(|n| n.eq_ignore_ascii_case(name));
    let (Some(other), None) = (matches.next(), matches.next()) else {
        return Ok(None);
    };
    match state.client.topic_with_retries(other).await? {
        Lookup::Found(topic) => Ok(Some(topic)),
        Lookup::Missing => Ok(None),
    }
}

async fn load_table(
    state: &CatalogState,
    name: &str,
    allowed: TableGate<'_>,
) -> Result<TableLookup, String> {
    let Some(topic) = find_topic(state, name).await? else {
        return Ok(TableLookup::Missing);
    };
    if !allowed(SCHEMA, &topic.name) {
        return Ok(TableLookup::Denied);
    }
    let schemas = match &state.registry {
        Some(registry) => Schemas::look_up(registry, &topic.name).await?,
        None => Schemas::default(),
    };
    let table = Table::new(&schemas, |schema, fields| {
        if state
            .registry
            .as_ref()
            .is_some_and(|r| r.first_warning(schema.id))
        {
            tracing::warn!(
                catalog = %state.name,
                topic = %topic.name,
                schema = schema.id,
                fields = fields.join(", "),
                "fields without an SQL type are left out"
            );
        }
    })?;
    let at = |time: i64| topic.leaders.keys().map(|p| (*p, time)).collect::<Vec<_>>();
    // The end first: retention can move the start past an end read later,
    // never the other way around.
    let ends = state.client.offsets(&topic, &at(LATEST)).await?;
    let starts = state.client.offsets(&topic, &at(EARLIEST)).await?;
    let ranges: Vec<OffsetRange> = topic
        .leaders
        .keys()
        .map(|partition| OffsetRange {
            partition: *partition,
            start: starts[partition],
            end: ends[partition],
        })
        .collect();
    let splits = plan_splits(
        &ranges,
        state.config.split_min_rows,
        state.config.max_splits,
    );
    Ok(TableLookup::Found(Arc::new(KafkaTable {
        columns: table.columns,
        plan: ReadPlan {
            topic: topic.name,
            topic_id: topic.id,
            schemas,
            splits,
        },
    })))
}
