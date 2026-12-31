//! Catalog side: databases as schemas, collections and views as tables.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use async_trait::async_trait;
use bson::spec::ElementType;
use bson::{doc, Bson, Document, RawDocumentBuf};
use futures::stream::{StreamExt, TryStreamExt};
use mongodb::error::ErrorKind;
use mongodb::results::{CollectionSpecification, CollectionType};
use mongodb::{Client, Collection};
use serde::{Deserialize, Serialize};

use crate::config::MongodbConfig;
use crate::schema::{Declared, Field, Sample};
use crate::source::MongodbConnectorFactory;

/// The collection of a database in which Trino, or a person, declares the
/// columns of the others. Arneb only reads it.
pub const SCHEMA_COLLECTION: &str = "_schema";
/// `TableScan.properties` key holding the JSON-encoded [`Table`].
const TABLE_PROPERTY: &str = "mongodb.table";
/// Databases of the server itself.
const SYSTEM_DATABASES: &[&str] = &["admin", "config", "local"];
/// The sample ends after this many bytes of documents.
const MAX_SAMPLE_BYTES: usize = 16 << 20;
/// Random `_id`s looked at for each scan partition. With more of them the
/// partitions differ less in size.
const IDS_PER_SPLIT: usize = 20;
/// How long mounting a catalog looks for a server that answers.
const PROBE_TIMEOUT: Duration = Duration::from_secs(8);
/// The server's error code for a missing privilege.
const UNAUTHORIZED: i32 = 13;

/// Shared state of one mounted catalog.
#[derive(Debug)]
pub(crate) struct CatalogState {
    pub(crate) name: String,
    pub(crate) client: Client,
    pub(crate) config: MongodbConfig,
}

impl CatalogState {
    pub(crate) fn documents(&self, table: &Table) -> Collection<RawDocumentBuf> {
        self.client
            .database(&table.database)
            .collection(&table.collection)
    }
}

/// The driver's message without its labels.
pub(crate) fn message(e: mongodb::error::Error) -> String {
    e.kind.to_string()
}

/// A MongoDB deployment mounted as an Arneb catalog.
#[derive(Debug, Clone)]
pub struct MongodbCatalog {
    state: Arc<CatalogState>,
}

impl MongodbCatalog {
    /// Checks that a server answers and accepts the login.
    pub async fn connect(name: &str, config: MongodbConfig) -> Result<Self, ConnectorError> {
        let fail = |e: String| {
            ConnectorError::ConnectionFailed(format!(
                "mongodb catalog '{name}' ({}): {e}",
                config.display_target()
            ))
        };
        arneb_rdbms::tls::install_default_provider();
        if config.sends_password_in_clear() {
            tracing::warn!(
                catalog = name,
                "authMechanism=PLAIN sends the password unencrypted; add tls=true"
            );
        }
        let options = config.client_options().await.map_err(fail)?;
        // A client of its own, that gives up before the server does with
        // mounting the catalog: only the driver knows why no server answers.
        let mut probe = options.clone();
        probe.server_selection_timeout =
            Some(PROBE_TIMEOUT.min(options.server_selection_timeout.unwrap_or(PROBE_TIMEOUT)));
        let probe = Client::with_options(probe).map_err(|e| fail(message(e)))?;
        // Any command needs the login. The ping goes where queries go.
        let admin = probe.database("admin");
        let mut ping = admin.run_command(doc! {"ping": 1});
        if let Some(criteria) = options.selection_criteria.clone() {
            ping = ping.selection_criteria(criteria);
        }
        ping.await.map_err(|e| fail(message(e)))?;
        let client = Client::with_options(options).map_err(|e| fail(message(e)))?;
        Ok(Self {
            state: Arc::new(CatalogState {
                name: name.to_string(),
                client,
                config,
            }),
        })
    }

    /// The connector factory reading this catalog's tables.
    pub fn connector_factory(&self) -> MongodbConnectorFactory {
        MongodbConnectorFactory::new(self.state.clone())
    }

    /// The configuration the catalog runs with.
    pub fn config(&self) -> &MongodbConfig {
        &self.state.config
    }

    fn unavailable(&self, e: mongodb::error::Error) -> CatalogError {
        CatalogError::Unavailable(format!("{}: {}", self.state.name, message(e)))
    }
}

#[async_trait]
impl CatalogProvider for MongodbCatalog {
    async fn schema_names(&self) -> Vec<String> {
        self.try_schema_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, error = %e, "failed to list databases");
            Vec::new()
        })
    }

    /// The databases the user may read. A server that cannot be reached is
    /// an error, not an empty catalog.
    async fn try_schema_names(&self) -> Result<Vec<String>, CatalogError> {
        let mut names = self
            .state
            .client
            .list_database_names()
            .await
            .map_err(|e| self.unavailable(e))?;
        names.retain(|name| !SYSTEM_DATABASES.contains(&name.as_str()));
        names.sort();
        Ok(names)
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.try_schema(name).await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, schema = name, error = %e, "failed to look up database");
            None
        })
    }

    /// A server that cannot be reached is an error, not a missing schema.
    async fn try_schema(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn SchemaProvider>>, CatalogError> {
        let names = self.try_schema_names().await?;
        Ok(resolve_name(names, name).map(|name| {
            Arc::new(MongodbSchema {
                state: self.state.clone(),
                name,
            }) as Arc<dyn SchemaProvider>
        }))
    }
}

/// One database.
#[derive(Debug)]
pub struct MongodbSchema {
    state: Arc<CatalogState>,
    name: String,
}

#[async_trait]
impl SchemaProvider for MongodbSchema {
    async fn table_names(&self) -> Vec<String> {
        self.try_table_names().await.unwrap_or_else(|e| {
            tracing::warn!(catalog = %self.state.name, database = %self.name, error = %e, "failed to list collections");
            Vec::new()
        })
    }

    /// A server that cannot be reached is an error, not an empty schema.
    async fn try_table_names(&self) -> Result<Vec<String>, CatalogError> {
        self.names().await.map_err(|e| self.unavailable(None, e))
    }

    fn canonical_name(&self) -> Option<String> {
        Some(self.name.clone())
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.table_if_allowed(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                tracing::warn!(catalog = %self.state.name, table = name, error = %e, "failed to load collection");
                None
            }
        }
    }

    /// Asks `allowed` once the name is resolved, before any document is
    /// read. A failed request is `Unavailable`, not a missing table.
    async fn table_if_allowed(
        &self,
        name: &str,
        allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        self.load(name, allowed)
            .await
            .map_err(|e| self.unavailable(Some(name), e))
    }
}

impl MongodbSchema {
    fn unavailable(&self, table: Option<&str>, e: String) -> CatalogError {
        let dot = if table.is_some() { "." } else { "" };
        CatalogError::Unavailable(format!(
            "{}.{}{dot}{}: {e}",
            self.state.name,
            self.name,
            table.unwrap_or_default()
        ))
    }

    async fn names(&self) -> Result<Vec<String>, String> {
        let mut names = self
            .state
            .client
            .database(&self.name)
            .list_collection_names()
            .authorized_collections(true)
            .await
            .map_err(message)?;
        names.retain(|name| !name.starts_with("system.") && name != SCHEMA_COLLECTION);
        names.sort();
        Ok(names)
    }

    async fn load(&self, name: &str, allowed: TableGate<'_>) -> Result<TableLookup, String> {
        let Some(name) = resolve_name(self.names().await?, name) else {
            return Ok(TableLookup::Missing);
        };
        if !allowed(&self.name, &name) {
            return Ok(TableLookup::Denied);
        }
        let Some(traits) = self.traits(&name).await? else {
            return Ok(TableLookup::Missing);
        };
        let mut table = Table {
            database: self.name.clone(),
            collection: name,
            columns: Vec::new(),
            bounds: Vec::new(),
            strings: !traits.collation,
        };
        let documents = self.state.documents(&table);
        table.columns = match self.declared(&table.collection).await? {
            Some(columns) => columns,
            None => self.sampled(&documents, &traits).await?,
        };
        if table.columns.is_empty() {
            return Err("the collection is empty, so its columns are not known".into());
        }
        // Counting a view would run its query.
        let row_count = match traits.view {
            true => None,
            // Only an estimate, so a failure does not matter.
            false => documents.estimated_document_count().await.ok(),
        };
        if traits.has_id_ranges() {
            let splits = splits(&self.state.config, row_count);
            table.bounds = bounds(&documents, splits).await?;
        }
        Ok(TableLookup::Found(Arc::new(MongodbTable {
            table,
            row_count,
        })))
    }

    /// `None` if the collection is gone.
    async fn traits(&self, name: &str) -> Result<Option<Traits>, String> {
        let database = self.state.client.database(&self.name);
        match database
            .list_collections()
            .filter(doc! {"name": name})
            .await
        {
            Ok(mut found) => {
                let spec = found.try_next().await.map_err(message)?;
                Ok(spec.as_ref().map(Traits::of))
            }
            Err(e) if unauthorized(&e) => {
                tracing::debug!(
                    catalog = %self.state.name, database = %self.name, collection = name,
                    "no privilege listCollections: reading the collection in one piece"
                );
                Ok(Some(Traits::UNKNOWN))
            }
            Err(e) => Err(message(e)),
        }
    }

    /// The columns declared for a collection in [`SCHEMA_COLLECTION`].
    async fn declared(&self, collection: &str) -> Result<Option<Vec<Field>>, String> {
        let found = self
            .state
            .client
            .database(&self.name)
            .collection::<Document>(SCHEMA_COLLECTION)
            .find_one(doc! {"table": collection})
            .await;
        let document = match found {
            Ok(document) => document,
            // A user who may read only some collections.
            Err(e) if unauthorized(&e) => {
                tracing::debug!(
                    catalog = %self.state.name, database = %self.name,
                    "no privilege to read {SCHEMA_COLLECTION}"
                );
                None
            }
            Err(e) => return Err(message(e)),
        };
        let Some(document) = document else {
            return Ok(None);
        };
        let declared: Declared = bson::deserialize_from_document(document).map_err(|e| {
            format!("cannot read what {SCHEMA_COLLECTION} says about '{collection}': {e}")
        })?;
        declared.columns().map(Some)
    }

    /// The columns of the first and the last documents by `_id`. An index
    /// finds both; the last ones have the fields added over time.
    async fn sampled(
        &self,
        documents: &Collection<RawDocumentBuf>,
        traits: &Traits,
    ) -> Result<Vec<Field>, String> {
        let size = self.state.config.schema_sample_size.max(1);
        let mut sample = Sample::default();
        let orders: &[Option<i32>] = match traits.view || traits.time_series {
            // Without that index the server would sort everything.
            true => &[None],
            false => &[Some(1), Some(-1)],
        };
        let share = size.div_ceil(orders.len());
        for order in orders {
            let mut find = documents.find(doc! {}).limit(share as i64);
            if let Some(order) = order {
                find = find.sort(doc! {"_id": *order});
            }
            let mut cursor = find.await.map_err(message)?;
            let (mut count, mut bytes) = (0, 0);
            while bytes < MAX_SAMPLE_BYTES / orders.len()
                && cursor.advance().await.map_err(message)?
            {
                let document = cursor.current();
                sample
                    .add(document)
                    .map_err(|e| format!("invalid document: {e}"))?;
                count += 1;
                bytes += document.as_bytes().len();
            }
            if count < share && bytes < MAX_SAMPLE_BYTES / orders.len() {
                // That was the whole collection.
                break;
            }
        }
        Ok(sample.columns())
    }
}

fn unauthorized(e: &mongodb::error::Error) -> bool {
    matches!(*e.kind, ErrorKind::Command(ref c) if c.code == UNAUTHORIZED)
}

/// What decides how a collection can be read.
#[derive(Debug, Clone, Copy)]
struct Traits {
    view: bool,
    time_series: bool,
    /// Strings compare by a language's rules.
    collation: bool,
}

impl Traits {
    /// Reads every kind of collection correctly.
    const UNKNOWN: Self = Self {
        view: true,
        time_series: true,
        collation: true,
    };

    fn of(spec: &CollectionSpecification) -> Self {
        Self {
            view: spec.collection_type == CollectionType::View,
            time_series: spec.collection_type == CollectionType::Timeseries,
            collation: spec.options.collation.is_some(),
        }
    }

    /// Whether ranges of `_id` divide the collection, found by an index that
    /// has them in their plain order.
    fn has_id_ranges(self) -> bool {
        !(self.view || self.time_series || self.collation)
    }
}

/// What the scan of a collection needs to know. Made once, on the
/// coordinator, and carried in the plan, so every node agrees.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub(crate) database: String,
    pub(crate) collection: String,
    pub(crate) columns: Vec<Field>,
    /// The `_id`s at which the second and later scan partitions start, in
    /// ascending order and all of one type, as canonical extended JSON.
    bounds: Vec<serde_json::Value>,
    /// Whether the server compares strings as Arneb does.
    pub(crate) strings: bool,
}

impl Table {
    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> Result<Self, String> {
        let json = properties
            .get(TABLE_PROPERTY)
            .ok_or_else(|| format!("missing '{TABLE_PROPERTY}' table property"))?;
        serde_json::from_str(json).map_err(|e| format!("invalid '{TABLE_PROPERTY}': {e}"))
    }

    pub(crate) fn partitions(&self) -> usize {
        self.bounds.len() + 1
    }

    /// The condition on `_id` for one scan partition, `None` if it is the
    /// only one.
    ///
    /// `$gte` and `$lt` match only values of the bound's type. The first
    /// partition is therefore everything that is *not* from the first bound
    /// on: `_id`s of any other type are there too.
    pub(crate) fn id_range(&self, partition: usize) -> Result<Option<Document>, String> {
        let bound = |i: usize| -> Result<Option<Bson>, String> {
            self.bounds
                .get(i)
                .map(|json| Bson::try_from(json.clone()).map_err(|e| e.to_string()))
                .transpose()
        };
        let end = bound(partition)?;
        let start = match partition.checked_sub(1) {
            Some(i) => bound(i)?,
            None => None,
        };
        Ok(match (start, end) {
            (None, None) => None,
            (None, Some(end)) => Some(doc! {"_id": {"$not": {"$gte": end}}}),
            (Some(start), None) => Some(doc! {"_id": {"$gte": start}}),
            (Some(start), Some(end)) => Some(doc! {"_id": {"$gte": start, "$lt": end}}),
        })
    }
}

/// A collection, resolved at planning time on the coordinator.
#[derive(Debug)]
pub struct MongodbTable {
    table: Table,
    row_count: Option<u64>,
}

impl TableProvider for MongodbTable {
    /// The collection may have been found by a unique case-insensitive match.
    fn canonical_name(&self) -> Option<(String, String)> {
        Some((self.table.database.clone(), self.table.collection.clone()))
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.table.columns.iter().map(Field::info).collect()
    }

    fn properties(&self) -> HashMap<String, String> {
        let json = serde_json::to_string(&self.table).expect("Table serializes");
        HashMap::from([(TABLE_PROPERTY.to_string(), json)])
    }

    fn statistics(&self) -> Option<TableStatistics> {
        self.row_count.map(|rows| TableStatistics {
            row_count: Some(rows),
            ..Default::default()
        })
    }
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

/// Scan partitions for a collection of about `rows` documents.
fn splits(config: &MongodbConfig, rows: Option<u64>) -> usize {
    let by_rows = rows.unwrap_or(0) / config.split_min_rows.max(1);
    usize::try_from(by_rows)
        .unwrap_or(usize::MAX)
        .clamp(1, config.max_splits.max(1))
}

/// `_id`s that divide the collection into at most `splits` parts of about the
/// same size, from a random sample.
async fn bounds(
    documents: &Collection<RawDocumentBuf>,
    splits: usize,
) -> Result<Vec<serde_json::Value>, String> {
    if splits < 2 {
        return Ok(Vec::new());
    }
    let size = i64::try_from(splits.saturating_mul(IDS_PER_SPLIT)).unwrap_or(i64::MAX);
    let ids: Vec<Bson> = documents
        .aggregate([
            doc! {"$sample": {"size": size}},
            doc! {"$project": {"_id": 1}},
            doc! {"$sort": {"_id": 1}},
        ])
        .with_type::<Document>()
        .await
        .map_err(message)?
        .map(|document| {
            document
                .map_err(message)?
                .remove("_id")
                .ok_or_else(|| "a document has no _id".to_string())
        })
        .try_collect()
        .await?;
    Ok(pick_bounds(ids, splits))
}

/// Picks bounds from sorted `_id`s of the type that most of them have. Those
/// of other types are all read by the first partition, see
/// [`Table::id_range`]. There are no bounds if `$gte` and `$lt` do not follow
/// one order for that type.
fn pick_bounds(ids: Vec<Bson>, splits: usize) -> Vec<serde_json::Value> {
    let class = |id: &Bson| match id.element_type() {
        ElementType::Int32 | ElementType::Int64 => ElementType::Int64,
        class => class,
    };
    // Sorted, so equal types stand together.
    let Some(ids) = ids
        .chunk_by(|a, b| class(a) == class(b))
        .max_by_key(|run| run.len())
    else {
        return Vec::new();
    };
    let ordered = matches!(
        class(&ids[0]),
        ElementType::Int64
            | ElementType::ObjectId
            | ElementType::String
            | ElementType::Binary
            | ElementType::DateTime
    );
    if !ordered {
        return Vec::new();
    }
    let mut picked: Vec<Bson> = (1..splits)
        .map(|i| ids[i * ids.len() / splits].clone())
        .collect();
    picked.dedup();
    picked
        .into_iter()
        .map(Bson::into_canonical_extjson)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Kind;

    fn table(bounds: Vec<serde_json::Value>) -> Table {
        Table {
            database: "shop".into(),
            collection: "orders".into(),
            columns: vec![Field {
                name: "a.b".into(),
                kind: Kind::Array(Box::new(Kind::Row(vec![Field {
                    name: "x".into(),
                    kind: Kind::Decimal {
                        precision: 38,
                        scale: 2,
                    },
                }]))),
            }],
            bounds,
            strings: true,
        }
    }

    #[test]
    fn names_resolve_exactly_then_by_case() {
        let names = || ["Events", "events", "Users"].map(String::from).to_vec();
        assert_eq!(resolve_name(names(), "events").as_deref(), Some("events"));
        assert_eq!(resolve_name(names(), "users").as_deref(), Some("Users"));
        assert_eq!(resolve_name(names(), "EVENTS"), None, "two candidates");
        assert_eq!(resolve_name(names(), "missing"), None);
    }

    #[test]
    fn splits_follow_rows() {
        let mut config = MongodbConfig::new("mongodb://h");
        config.split_min_rows = 100;
        config.max_splits = 4;
        for (rows, wanted) in [
            (None, 1),
            (Some(0), 1),
            (Some(199), 1),
            (Some(200), 2),
            (Some(9999), 4),
        ] {
            assert_eq!(splits(&config, rows), wanted, "{rows:?}");
        }
    }

    #[test]
    fn ranges_survive_the_plan() {
        let ids: Vec<Bson> = (0..40).map(|i| Bson::Int64(i * 10)).collect();
        let t = table(pick_bounds(ids, 4));
        let properties = MongodbTable {
            table: t.clone(),
            row_count: None,
        }
        .properties();
        let t = {
            let read = Table::from_properties(&properties).unwrap();
            assert_eq!(read, t);
            read
        };
        assert_eq!(t.partitions(), 4);
        let ranges: Vec<Document> = (0..4).map(|i| t.id_range(i).unwrap().unwrap()).collect();
        assert_eq!(
            ranges,
            [
                doc! {"_id": {"$not": {"$gte": 100_i64}}},
                doc! {"_id": {"$gte": 100_i64, "$lt": 200_i64}},
                doc! {"_id": {"$gte": 200_i64, "$lt": 300_i64}},
                doc! {"_id": {"$gte": 300_i64}},
            ]
        );
        assert_eq!(table(Vec::new()).id_range(0).unwrap(), None);
    }

    #[test]
    fn bounds_have_the_most_common_type() {
        let mixed = vec![Bson::Int32(1), "a".into(), "b".into()];
        assert_eq!(pick_bounds(mixed, 2), ["b"]);
        let doubles = vec![Bson::Double(1.0), Bson::Double(2.0)];
        assert!(pick_bounds(doubles, 2).is_empty());
        assert!(pick_bounds(Vec::new(), 2).is_empty());
        let same = vec![Bson::Int32(1); 9];
        assert_eq!(pick_bounds(same, 4).len(), 1);
        let few = vec![Bson::Int32(1), Bson::Int64(2)];
        assert!(pick_bounds(few, 8).len() <= 2);
    }
}
