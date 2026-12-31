//! The REST client and catalog against a scripted server on localhost.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use serde_json::{json, Value};

use arneb_catalog::conformance::check_name_resolution;
use arneb_catalog::{CatalogProvider, TableLookup};
use arneb_common::error::CatalogError;
use arneb_common::stream::collect_stream;
use arneb_common::types::TableReference;
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::ConnectorFactory;
use arneb_execution::ScanContext;

use crate::rest::{RestCatalogConfig, RestClient};
use crate::rest_catalog::{IcebergConnectorFactory, IcebergRestCatalog};

type Answer = Box<dyn Fn(&Seen) -> Option<(u16, Value)> + Send + Sync>;

/// One request as the server got it.
#[derive(Debug, Clone)]
struct Seen {
    path: String,
    query: String,
    auth: Option<String>,
    body: String,
}

struct Server {
    seen: Mutex<Vec<Seen>>,
    /// Asked first; `None` falls through to the catalog below.
    script: Answer,
}

/// A catalog with prefix `p/x` and namespaces `sales` (`orders`, `broken`,
/// `lost`), `Mixed` (empty) and the nested `sales.eu`, listed one a page.
/// It ignores the case of names, as some servers do.
fn catalog(seen: &Seen) -> (u16, Value) {
    let missing = || {
        (
            404,
            json!({"error": {"message": "no such thing", "code": 404}}),
        )
    };
    let page = |names: &[Value], key: &str| {
        let at: usize = seen
            .query
            .split('&')
            .find_map(|q| q.strip_prefix("pageToken=")?.parse().ok())
            .unwrap_or(0);
        let next = (at + 1 < names.len()).then(|| (at + 1).to_string());
        (200, json!({key: [names[at]], "next-page-token": next}))
    };
    match seen.path.to_lowercase().as_str() {
        "/api/v1/config" => (
            200,
            json!({"defaults": {"prefix": "unused"}, "overrides": {"prefix": "p/x"}}),
        ),
        "/api/v1/p/x/namespaces" => page(
            &[json!(["sales"]), json!(["sales", "eu"]), json!(["Mixed"])],
            "namespaces",
        ),
        "/api/v1/p/x/namespaces/sales/tables" => page(
            &["orders", "broken", "lost"].map(|t| json!({"namespace": ["sales"], "name": t})),
            "identifiers",
        ),
        "/api/v1/p/x/namespaces/mixed/tables" => (200, json!({"identifiers": []})),
        "/api/v1/p/x/namespaces/sales/tables/orders" => (
            200,
            json!({"metadata-location": "s3://lake/orders/v1.metadata.json", "metadata": {}}),
        ),
        "/api/v1/p/x/namespaces/sales/tables/broken" => (
            200,
            json!({"metadata-location": "s3://lake/gone.metadata.json", "metadata": {}}),
        ),
        "/api/v1/p/x/namespaces/sales/tables/lost" => (200, json!({"metadata": {}})),
        _ => missing(),
    }
}

async fn handle(State(server): State<Arc<Server>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
    let seen = Seen {
        path: parts.uri.path().to_string(),
        query: parts.uri.query().unwrap_or_default().to_string(),
        auth: parts
            .headers
            .get(header::AUTHORIZATION)
            .map(|v| v.to_str().unwrap().to_string()),
        body: String::from_utf8(body.to_vec()).unwrap(),
    };
    server.seen.lock().unwrap().push(seen.clone());
    let (status, body) = (server.script)(&seen).unwrap_or_else(|| catalog(&seen));
    let status = StatusCode::from_u16(status).unwrap();
    if status.is_redirection() {
        let to = body.as_str().unwrap().to_string();
        return (status, [(header::LOCATION, to)]).into_response();
    }
    (status, axum::Json(body)).into_response()
}

struct Running {
    server: Arc<Server>,
    uri: String,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    async fn start(script: impl Fn(&Seen) -> Option<(u16, Value)> + Send + Sync + 'static) -> Self {
        let server = Arc::new(Server {
            seen: Mutex::new(Vec::new()),
            script: Box::new(script),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}/api/", listener.local_addr().unwrap());
        let app = Router::new().fallback(handle).with_state(server.clone());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { server, uri, task }
    }

    fn seen(&self) -> Vec<Seen> {
        self.server.seen.lock().unwrap().clone()
    }

    fn count(&self, path_end: &str) -> usize {
        self.seen()
            .iter()
            .filter(|s| s.path.ends_with(path_end))
            .count()
    }

    fn config(&self) -> RestCatalogConfig {
        RestCatalogConfig::new(&self.uri)
    }

    async fn catalog(
        &self,
        config: RestCatalogConfig,
    ) -> (IcebergRestCatalog, Arc<StorageRegistry>) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &ObjectPath::from("orders/v1.metadata.json"),
                PutPayload::from(EMPTY_TABLE.to_string()),
            )
            .await
            .unwrap();
        let storage = Arc::new(StorageRegistry::new());
        storage.register_store("s3://lake", store);
        let client = RestClient::connect(config).await.unwrap();
        (IcebergRestCatalog::new(client, storage.clone()), storage)
    }
}

const EMPTY_TABLE: &str = r#"{
  "format-version": 2, "table-uuid": "00000000-0000-0000-0000-000000000001",
  "location": "s3://lake/orders", "last-sequence-number": 0, "last-updated-ms": 1,
  "last-column-id": 1, "current-schema-id": 0,
  "schemas": [{"type": "struct", "schema-id": 0, "fields": [
    {"id": 1, "name": "id", "required": false, "type": "long"}]}],
  "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
  "last-partition-id": 999, "properties": {}, "current-snapshot-id": null, "snapshots": []
}"#;

async fn lookup(catalog: &IcebergRestCatalog, table: &str) -> Result<TableLookup, CatalogError> {
    let schema = catalog.try_schema("sales").await?.expect("schema sales");
    schema.table_if_allowed(table, &|_, _| true).await
}

#[tokio::test]
async fn serves_namespaces_and_tables() {
    let server = Running::start(|_| None).await;
    let mut config = server.config();
    config.warehouse = Some("a/b c".into());
    let (catalog, storage) = server.catalog(config).await;
    assert_eq!(server.seen()[0].query, "warehouse=a%2Fb%20c");

    // Every page is read; a nested namespace is left out.
    assert_eq!(
        catalog.try_schema_names().await.unwrap(),
        ["sales", "Mixed"]
    );
    let sales = catalog.try_schema("sales").await.unwrap().unwrap();
    assert_eq!(
        sales.try_table_names().await.unwrap(),
        ["orders", "broken", "lost"]
    );

    let table = lookup(&catalog, "orders").await.unwrap().found().unwrap();
    assert_eq!(table.schema()[0].name, "id");
    assert_eq!(
        table.canonical_name(),
        Some(("sales".to_string(), "orders".to_string()))
    );
    // The scan needs the plan's properties only, not the catalog.
    let asked = server.seen().len();
    let source = IcebergConnectorFactory::new(storage)
        .create_data_source(
            &TableReference::table("orders"),
            &table.schema(),
            &table.properties(),
        )
        .await
        .unwrap();
    let rows = collect_stream(source.scan(&ScanContext::default(), 0).await.unwrap())
        .await
        .unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
    assert_eq!(server.seen().len(), asked);
}

/// Access rules see the table that a metadata table is about.
#[tokio::test]
async fn metadata_tables_are_found_under_the_name_of_their_table() {
    let server = Running::start(|_| None).await;
    let (catalog, _) = server.catalog(server.config()).await;
    let snapshots = lookup(&catalog, "orders$snapshots").await.unwrap();
    let table = snapshots.found().unwrap();
    assert_eq!(table.schema()[1].name, "snapshot_id");
    assert_eq!(
        table.canonical_name(),
        Some(("sales".to_string(), "orders".to_string()))
    );
    for name in ["orders$nope", "nope$snapshots"] {
        let found = lookup(&catalog, name).await.unwrap();
        assert!(matches!(found, TableLookup::Missing), "{name}");
    }
    let sales = catalog.try_schema("sales").await.unwrap().unwrap();
    let denied = sales
        .table_if_allowed("orders$refs", &|_, table| table != "orders")
        .await;
    assert!(matches!(denied.unwrap(), TableLookup::Denied));
}

/// The server answers to `SALES` and `Orders`; access rules are checked on
/// stored names, so these must not resolve.
#[tokio::test]
async fn only_listed_spellings_resolve() {
    let server = Running::start(|s| {
        // The conformance check loads every table: leave the good one.
        s.path.ends_with("/sales/tables").then(|| {
            (
                200,
                json!({"identifiers": [{"namespace": ["sales"], "name": "orders"}]}),
            )
        })
    })
    .await;
    let (catalog, _) = server.catalog(server.config()).await;
    check_name_resolution(&catalog).await.unwrap();
    assert!(catalog.try_schema("SALES").await.unwrap().is_none());
    assert!(catalog.try_schema("sales\u{1F}eu").await.unwrap().is_none());
    assert!(matches!(
        lookup(&catalog, "Orders").await.unwrap(),
        TableLookup::Missing
    ));
}

#[tokio::test]
async fn a_table_the_user_may_not_read_is_not_loaded() {
    let server = Running::start(|_| None).await;
    let (catalog, _) = server.catalog(server.config()).await;
    let sales = catalog.try_schema("sales").await.unwrap().unwrap();
    let lookup = sales.table_if_allowed("orders", &|_, _| false).await;
    assert!(matches!(lookup.unwrap(), TableLookup::Denied));
    assert_eq!(server.count("/tables/orders"), 0);
}

#[tokio::test]
async fn a_table_that_cannot_be_read_is_not_an_outage() {
    let server = Running::start(|_| None).await;
    let (catalog, _) = server.catalog(server.config()).await;
    for (table, reason) in [
        ("broken", "gone.metadata.json"),
        ("lost", "did not say where"),
    ] {
        match lookup(&catalog, table).await {
            Err(CatalogError::TableUnreadable(m)) => assert!(m.contains(reason), "{m}"),
            other => panic!("{table}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn refusals_read_as_missing_and_failures_as_outages() {
    let status = Arc::new(AtomicUsize::new(0));
    let script = status.clone();
    let server = Running::start(move |_| match script.load(Ordering::SeqCst) {
        0 => None,
        s => Some((s as u16, json!({"error": {"message": "because\nof this"}}))),
    })
    .await;
    let (catalog, _) = server.catalog(server.config()).await;
    // Known from here on, so that the lookups below reach the table.
    lookup(&catalog, "orders").await.unwrap();
    for refused in [403, 404] {
        status.store(refused, Ordering::SeqCst);
        assert!(catalog.try_schema_names().await.unwrap().is_empty());
        let table = lookup(&catalog, "orders").await.unwrap();
        assert!(matches!(table, TableLookup::Missing), "{refused}");
    }
    for failed in [401, 500] {
        status.store(failed, Ordering::SeqCst);
        for result in [
            catalog.try_schema_names().await.map(|_| ()),
            lookup(&catalog, "orders").await.map(|_| ()),
        ] {
            let message = match result {
                Err(CatalogError::Unavailable(m)) => m,
                other => panic!("{failed}: {other:?}"),
            };
            assert!(
                message.contains(&format!("HTTP {failed}: because of this")),
                "{message}"
            );
        }
    }
    server.task.abort();
    let _ = server.task.await;
    status.store(0, Ordering::SeqCst);
    assert!(matches!(
        catalog.try_schema_names().await,
        Err(CatalogError::Unavailable(_))
    ));
}

#[tokio::test]
async fn an_overloaded_server_is_asked_again() {
    let requests = AtomicUsize::new(0);
    let server = Running::start(move |_| {
        (requests.fetch_add(1, Ordering::SeqCst) < 2).then(|| (503, json!({})))
    })
    .await;
    server.catalog(server.config()).await;
    assert_eq!(server.count("/config"), 3);
}

#[tokio::test]
async fn a_bearer_token_is_sent_and_a_wrong_one_fails_the_connection() {
    let server =
        Running::start(|s| (s.auth.as_deref() != Some("Bearer good")).then(|| (401, json!({}))))
            .await;
    let mut config = server.config();
    config.secret = Some("good".into());
    server.catalog(config.clone()).await;
    config.secret = Some("bad-token".into());
    let err = RestClient::connect(config).await.unwrap_err().to_string();
    assert!(err.contains("401") && !err.contains("bad-token"), "{err}");
}

#[tokio::test]
async fn oauth2_tokens_are_shared_and_replaced_when_refused() {
    // Tokens are t1, t2, ...; the server accepts the latest one from
    // `oldest` on.
    let issued = Arc::new(AtomicUsize::new(0));
    let oldest = Arc::new(AtomicUsize::new(1));
    let (i, o) = (issued.clone(), oldest.clone());
    let server = Running::start(move |s| {
        if s.path == "/token" {
            let right = s.body
                == "grant_type=client_credentials&client_id=arneb\
                    &client_secret=p%26w%3D1&scope=PRINCIPAL_ROLE%3AALL";
            if !right {
                return Some((
                    401,
                    json!({"error": "invalid_client", "error_description": s.body}),
                ));
            }
            let n = i.fetch_add(1, Ordering::SeqCst) + 1;
            return Some((
                200,
                json!({"access_token": format!("t{n}"), "token_type": "bearer", "expires_in": 3600}),
            ));
        }
        let n: usize = s
            .auth
            .as_deref()
            .and_then(|a| a.strip_prefix("Bearer t")?.parse().ok())
            .unwrap_or(0);
        (n < o.load(Ordering::SeqCst)).then(|| (419, json!({})))
    })
    .await;
    let mut config = server.config();
    config.client_id = Some("arneb".into());
    config.secret = Some("p&w=1".into());
    config.oauth2_server_uri = Some(server.uri.replace("/api/", "/token"));
    config.oauth2_scope = Some("PRINCIPAL_ROLE:ALL".into());
    let (catalog, _) = server.catalog(config.clone()).await;
    assert_eq!(issued.load(Ordering::SeqCst), 1);

    oldest.store(2, Ordering::SeqCst);
    let lists = (0..8).map(|_| catalog.try_schema_names());
    for names in futures::future::join_all(lists).await {
        assert_eq!(names.unwrap().len(), 2);
    }
    assert_eq!(issued.load(Ordering::SeqCst), 2, "one new token for all");

    // A server that refuses every token is asked with one new one only.
    oldest.store(99, Ordering::SeqCst);
    let err = catalog.try_schema_names().await.unwrap_err().to_string();
    assert!(err.contains("419"), "{err}");
    assert_eq!(issued.load(Ordering::SeqCst), 3);

    config.secret = Some("wrong-s3cret".into());
    let err = RestClient::connect(config).await.unwrap_err().to_string();
    assert!(err.contains("invalid_client"), "{err}");
    assert!(!err.contains("wrong-s3cret"), "{err}");
}

#[tokio::test]
async fn a_token_that_expires_is_replaced_before_it_is_refused() {
    let issued = Arc::new(AtomicUsize::new(0));
    let i = issued.clone();
    let server = Running::start(move |s| {
        s.path.ends_with("/v1/oauth/tokens").then(|| {
            i.fetch_add(1, Ordering::SeqCst);
            (200, json!({"access_token": "t", "expires_in": 0}))
        })
    })
    .await;
    let mut config = server.config();
    config.client_id = Some("id".into());
    config.secret = Some("s".into());
    let (catalog, _) = server.catalog(config).await;
    let before = issued.load(Ordering::SeqCst);
    catalog.try_schema_names().await.unwrap();
    assert!(issued.load(Ordering::SeqCst) > before);
}

#[tokio::test]
async fn a_redirect_is_not_followed() {
    let other = Running::start(|_| None).await;
    let to = other.uri.clone();
    let server = Running::start(move |_| Some((307, json!(to)))).await;
    let mut config = server.config();
    config.secret = Some("token".into());
    let err = RestClient::connect(config).await.unwrap_err().to_string();
    assert!(err.contains("307"), "{err}");
    assert!(other.seen().is_empty());
}

#[tokio::test]
async fn a_configuration_or_listing_that_makes_no_sense_is_refused() {
    let server = Running::start(|s| {
        s.path
            .ends_with("/config")
            .then(|| (200, json!({"overrides": {"prefix": "a/../../admin"}})))
    })
    .await;
    let err = RestClient::connect(server.config()).await.unwrap_err();
    assert!(err.to_string().contains("invalid prefix"), "{err}");

    let server = Running::start(|s| {
        s.path.ends_with("/namespaces").then(|| {
            (
                200,
                json!({"namespaces": [["a"]], "next-page-token": "same"}),
            )
        })
    })
    .await;
    let err = RestClient::connect(server.config()).await.unwrap_err();
    assert!(err.to_string().contains("repeats a page"), "{err}");
}
