//! The documented `minimum`, `maximum` and `default` of each query parameter
//! against what the real router does. Those live in handler code, not in the
//! query structs, so [`super::query_params`] cannot see them.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::agent::{AgentLimits, AgentQueryService};
use arneb_protocol::ScramVerifier;
use arneb_state::{AuditOutcome, AuditRecord, CatalogRecord};
use arrow::array::Int64Array;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use axum::http::{Method, StatusCode};
use serde_json::{json, Value};

use super::query_params::documented_query;
use super::{concrete, full_state, spec_operations};
use crate::web::manage::DryRun;
use crate::web::openapi::spec;
use crate::web::v2::tests::call;
use crate::web::WebState;

/// Where a parameter with a default shows how much it returned: a list, or a
/// count of rows. A new parameter with a default needs a line here.
fn returned(path: &str, name: &str) -> &'static str {
    match (path.rsplit('/').next().unwrap(), name) {
        ("audit", "limit") => "/entries",
        ("workers", "limit") => "/workers",
        ("users", "limit") => "/users",
        ("tokens", "limit") => "/tokens",
        ("catalog-configs", "limit") => "/catalogs",
        ("sample", "rows") => "/first_page/rows",
        ("profile", "rows") => "/rows",
        ("results", "cursor") => "/rows",
        _ => panic!("{path}: add where `{name}` shows its effect to `returned`"),
    }
}

fn amount(value: &Value) -> Option<u64> {
    match value {
        Value::Array(items) => Some(items.len() as u64),
        other => other.as_u64(),
    }
}

/// `memory.default.lineitem(n)` with `rows` rows.
fn agent(state: &WebState, rows: i64) -> AgentQueryService {
    let schema = Schema::new(vec![Field::new("n", ArrowDataType::Int64, false)]);
    let column = Arc::new(Int64Array::from_iter_values(0..rows));
    let batch = RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap();
    let info = ColumnInfo {
        name: "n".into(),
        data_type: DataType::Int64,
        nullable: false,
    };
    let tables = Arc::new(MemorySchema::new());
    tables.register_table(
        "lineitem",
        Arc::new(MemoryTable::new(vec![info], vec![batch])),
    );
    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", tables);
    let catalogs = CatalogManager::new("memory", "default");
    catalogs.register_catalog("memory", memory.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory, "default")),
    );
    AgentQueryService::new(
        Arc::new(catalogs),
        Arc::new(registry),
        state.query_tracker.clone(),
        AgentLimits::default(),
    )
}

/// A server with more of everything than any default returns (tokens: as many
/// as a user may have), and root's credentials.
fn crowded_state() -> (WebState, String) {
    let mut state = full_state(true);
    state.agent = Some(agent(&state, 50_010));
    let store = state.state.clone().unwrap();
    let verifier = ScramVerifier::from_password("pw", b"0123456789abcdef", 4096);
    for i in 0..110 {
        store
            .create_user(&format!("user{i}"), verifier.clone())
            .unwrap();
        state
            .node_registry
            .heartbeat(format!("worker{i}"), "http://127.0.0.1:1".into(), 256);
    }
    let catalogs = (0..110).map(|i| CatalogRecord {
        name: format!("catalog{i}"),
        spec: json!({"name": format!("catalog{i}"), "type": "postgresql",
            "connection_url": "postgresql://arneb@127.0.0.1:1/arneb"}),
        from_config: false,
    });
    store.replace_catalogs(catalogs.collect()).unwrap();
    for _ in 0..100 {
        store.issue_token("alice", None, None).unwrap();
    }
    for i in 0..60 {
        let record = AuditRecord {
            user: "root".into(),
            via: "token".into(),
            action: "query.cancel".into(),
            target: i.to_string(),
            parameters: json!({}),
            outcome: AuditOutcome::Ok,
        };
        state.audit.append(record).unwrap();
    }
    let token = store.issue_token("root", None, None).unwrap();
    (state, format!("Bearer {}", token.token))
}

struct Client {
    state: WebState,
    auth: String,
}

impl Client {
    async fn send(&self, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
        let method = Method::from_bytes(method.to_uppercase().as_bytes()).unwrap();
        call(&self.state, method, uri, Some(&self.auth), body).await
    }

    /// Calls the operation with `query`, on a statement of its own when the
    /// path names one: fetching its last page may release it.
    async fn call(&self, method: &str, path: &str, query: &str) -> (StatusCode, Value) {
        let submit = json!({"sql": "SELECT n FROM lineitem LIMIT 5"});
        let mut uri = concrete(path);
        if path.starts_with("/api/v2/statements/{id}") {
            let (status, body) = self
                .send(
                    "post",
                    "/api/v2/statements?wait_ms=10000",
                    Some(submit.clone()),
                )
                .await;
            assert_eq!(status, StatusCode::CREATED, "{body}");
            uri = path.replace("{id}", body["id"].as_str().unwrap());
        }
        let body = (method == "post").then_some(submit);
        self.send(method, &format!("{uri}{query}"), body).await
    }

    /// Whether the server takes `name=value`: a success, or a refusal of
    /// exactly that. Any other answer means the check tested nothing.
    async fn accepts(&self, method: &str, path: &str, name: &str, value: i64) -> bool {
        let (status, body) = self.call(method, path, &format!("?{name}={value}")).await;
        let refused = status == StatusCode::BAD_REQUEST
            && body["error"]["code"] == "invalid_argument"
            && body.to_string().contains(name);
        assert!(
            status.is_success() || refused,
            "{method} {path}?{name}={value}: {status} {body}"
        );
        !refused
    }

    async fn amount(&self, method: &str, path: &str, name: &str, query: &str) -> u64 {
        let (status, body) = self.call(method, path, query).await;
        assert!(status.is_success(), "{method} {path}{query}: {body}");
        body.pointer(returned(path, name))
            .and_then(amount)
            .unwrap_or_else(|| panic!("{method} {path}{query}: no amount in {body}"))
    }

    /// Where `spec` and the server disagree about a minimum, a maximum or a
    /// default, as `<operation id> <name> <keyword>`; and how many were
    /// compared.
    async fn disagreements(&self, spec: &Value) -> (Vec<String>, usize) {
        let mut wrong = Vec::new();
        let mut compared = 0;
        for (method, path) in spec_operations(spec) {
            for (name, p) in documented_query(spec, &method, &path) {
                let schema = &p["schema"];
                let id = spec["paths"][&path][&method]["operationId"]
                    .as_str()
                    .unwrap();
                assert!(
                    schema.get("enum").is_none(),
                    "{id} {name}: compare the documented values with the handler's here"
                );
                if schema["type"] != "integer" {
                    continue;
                }
                let minimum = schema["minimum"]
                    .as_i64()
                    .unwrap_or_else(|| panic!("{id} {name}: no documented minimum"));
                compared += 1;
                if !self.accepts(&method, &path, &name, minimum).await
                    || self.accepts(&method, &path, &name, minimum - 1).await
                {
                    wrong.push(format!("{id} {name} minimum"));
                }
                if let Some(maximum) = schema["maximum"].as_i64() {
                    compared += 1;
                    if !self.accepts(&method, &path, &name, maximum).await
                        || self.accepts(&method, &path, &name, maximum + 1).await
                    {
                        wrong.push(format!("{id} {name} maximum"));
                    }
                }
                if let Some(default) = schema["default"].as_i64() {
                    compared += 1;
                    let omitted = self.amount(&method, &path, &name, "").await;
                    let given = format!("?{name}={default}");
                    let given = self.amount(&method, &path, &name, &given).await;
                    // One value further the answer differs, so there is
                    // enough data to tell the default apart.
                    let next = if default > minimum {
                        default - 1
                    } else {
                        default + 1
                    };
                    let other = format!("?{name}={next}");
                    let other = self.amount(&method, &path, &name, &other).await;
                    if omitted != given || omitted == other {
                        wrong.push(format!("{id} {name} default"));
                    }
                }
            }
        }
        (wrong, compared)
    }
}

#[tokio::test]
async fn handlers_keep_to_the_documented_limits() {
    let (state, auth) = crowded_state();
    let client = Client { state, auth };
    let mut spec = spec();
    let (wrong, compared) = client.disagreements(&spec).await;
    assert_eq!(wrong, Vec::<String>::new());
    assert!(compared > 20, "only {compared} limits were compared");

    // The comparison notices a document that is off by one.
    let paths = &mut spec["paths"];
    let schema = |paths: &mut Value, path: &str, i: usize, keyword: &str, value: i64| {
        paths[path]["get"]["parameters"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .filter(|p| p["in"] == "query")
            .nth(i)
            .unwrap()["schema"][keyword] = json!(value);
    };
    schema(paths, "/api/v2/audit", 0, "default", 51);
    schema(paths, "/api/v2/users", 0, "maximum", 1001);
    schema(paths, "/api/v2/workers", 0, "minimum", 2);
    schema(paths, "/api/v2/catalog-configs", 0, "maximum", 999);
    let (mut wrong, _) = client.disagreements(&spec).await;
    wrong.sort();
    assert_eq!(
        wrong,
        [
            "audit limit default",
            "listCatalogConfigs limit maximum",
            "listUsers limit maximum",
            "listWorkers limit minimum",
        ]
    );
}

#[test]
fn dry_run_defaults_to_what_the_document_says() {
    let documented = &spec()["components"]["parameters"]["dry_run"]["schema"]["default"];
    let omitted: DryRun = serde_json::from_value(json!({})).unwrap();
    assert_eq!(documented, &json!(omitted.dry_run));
}
