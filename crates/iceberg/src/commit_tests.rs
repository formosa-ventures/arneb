//! Commits against a catalog on localhost that applies them as the REST
//! specification says, or fails before or after doing so.

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::CommitOutcome;
use axum::extract::{Request, State};
use axum::http::{header, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::{json, Value};

use crate::commit::{Append, TableState};
use crate::manifest_writer::{read_manifest_list_entries, NewDataFile};
use crate::rest::{RestCatalogConfig, RestClient};
use crate::table_catalog::TableCatalog;

/// What happens to one commit request.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Fault {
    None,
    /// The request is applied (or not) and answered with this status.
    Status {
        applied: bool,
        status: u16,
    },
    /// Applied (or not), then the connection breaks.
    Disconnect {
        applied: bool,
    },
    /// Not answered within the client's patience.
    Timeout {
        applied: bool,
    },
    /// Another writer's snapshot gets in first.
    Overtaken,
    /// The same, and it also changes this field of the metadata.
    Changed(&'static str),
    /// The metadata changes in this field only.
    Altered(&'static str),
    /// Applied, built upon this many times by another writer and expired
    /// with all but the last of those, all before a 504.
    Expired {
        after: usize,
    },
    /// Answered with this status, then applied when the next request comes.
    Late(u16),
}

struct Catalog {
    /// Null when the table does not exist.
    metadata: Mutex<Value>,
    /// The answer to the next stage-create, if not the proper one.
    staging: Mutex<Option<(u16, Value)>>,
    faults: Mutex<VecDeque<Fault>>,
    late: Mutex<Option<Value>>,
    /// Bodies of the commits as they came.
    commits: Mutex<Vec<Value>>,
    /// Manifest list that `Expired` leaves the last snapshot with.
    rewritten: Mutex<Option<Value>>,
    /// Status of the loads of the table to come, 200 when empty.
    loads: Mutex<VecDeque<u16>>,
}

impl Catalog {
    /// Applies a commit if its requirements hold.
    fn apply(&self, commit: &Value) -> u16 {
        let mut table = self.metadata.lock().unwrap();
        for r in commit["requirements"].as_array().unwrap() {
            let holds = match r["type"].as_str().unwrap() {
                "assert-table-uuid" => r["uuid"] == table["table-uuid"],
                "assert-ref-snapshot-id" => {
                    r["ref"] == "main" && r["snapshot-id"] == table["current-snapshot-id"]
                }
                "assert-current-schema-id" => r["current-schema-id"] == table["current-schema-id"],
                "assert-default-spec-id" => r["default-spec-id"] == table["default-spec-id"],
                "assert-create" => table.is_null(),
                other => panic!("{other}"),
            };
            if !holds {
                return 409;
            }
        }
        let mut updates = commit["updates"].as_array().unwrap().as_slice();
        if table.is_null() {
            let (creation, rest) = updates.split_at(10);
            updates = rest;
            *table = created(creation);
            if updates.is_empty() {
                return 200;
            }
        }
        let snapshot = updates[0]["snapshot"].clone();
        assert_eq!(updates[0]["action"], "add-snapshot");
        assert_eq!(updates[1]["action"], "set-snapshot-ref");
        if snapshot["sequence-number"].as_i64() <= table["last-sequence-number"].as_i64() {
            return 400;
        }
        table["last-sequence-number"] = snapshot["sequence-number"].clone();
        table["last-updated-ms"] = snapshot["timestamp-ms"].clone();
        table["current-snapshot-id"] = updates[1]["snapshot-id"].clone();
        table["snapshots"].as_array_mut().unwrap().push(snapshot);
        200
    }

    /// A commit of a writer that adds nothing.
    fn overtake(&self) {
        let mut table = self.metadata.lock().unwrap();
        let sequence = table["last-sequence-number"].as_i64().unwrap() + 1;
        let id = 1000 + sequence;
        let parent = table["current-snapshot-id"].clone();
        let list = table["snapshots"].as_array().unwrap().last().unwrap()["manifest-list"].clone();
        table["last-sequence-number"] = sequence.into();
        table["current-snapshot-id"] = id.into();
        table["snapshots"].as_array_mut().unwrap().push(json!({
            "snapshot-id": id, "parent-snapshot-id": parent, "sequence-number": sequence,
            "timestamp-ms": 1, "manifest-list": list, "summary": {"operation": "append"}
        }));
    }
}

/// The new table that the updates of a create describe.
fn created(updates: &[Value]) -> Value {
    let update = |action: &str| updates.iter().find(|u| u["action"] == action).unwrap();
    assert_eq!(update("set-current-schema")["schema-id"], -1);
    assert_eq!(update("set-default-spec")["spec-id"], -1);
    assert_eq!(update("set-default-sort-order")["sort-order-id"], -1);
    json!({
        "format-version": update("upgrade-format-version")["format-version"],
        "table-uuid": update("assign-uuid")["uuid"],
        "location": update("set-location")["location"],
        "last-sequence-number": 0, "last-updated-ms": 1,
        "current-schema-id": 0, "schemas": [update("add-schema")["schema"]],
        "default-spec-id": 0, "partition-specs": [update("add-spec")["spec"]],
        "default-sort-order-id": 0, "sort-orders": [update("add-sort-order")["sort-order"]],
        "properties": update("set-properties")["updates"],
        "current-snapshot-id": null, "snapshots": []
    })
}

async fn handle(State(catalog): State<Arc<Catalog>>, request: Request) -> Response {
    let answer = |status: u16, body: Value| {
        (StatusCode::from_u16(status).unwrap(), axum::Json(body)).into_response()
    };
    let (parts, body) = request.into_parts();
    let path = parts.uri.path();
    if parts.method == Method::POST && path.ends_with("/tables") {
        if let Some((status, body)) = catalog.staging.lock().unwrap().take() {
            return answer(status, body);
        }
        let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["stage-create"], true);
        assert_eq!(request["name"], "t");
        let mut staged = no_rows();
        staged["table-uuid"] = "staged".into();
        staged["schemas"] = json!([request["schema"]]);
        staged["properties"] = json!({"from": "the catalog"});
        return answer(200, json!({"metadata": staged}));
    }
    if path.ends_with("/tables") {
        let tables = match catalog.metadata.lock().unwrap().is_null() {
            true => json!([]),
            false => json!([{"namespace": ["s"], "name": "t"}]),
        };
        return answer(200, json!({"identifiers": tables}));
    }
    if !path.ends_with("/tables/t") {
        // Closed so that a client starts without an open connection.
        let close = [(header::CONNECTION, "close")];
        return (close, axum::Json(json!({"namespaces": [["s"]]}))).into_response();
    }
    if parts.method == Method::GET {
        return match catalog.loads.lock().unwrap().pop_front() {
            None => {
                let table = catalog.metadata.lock().unwrap().clone();
                if table.is_null() {
                    return answer(404, json!({}));
                }
                answer(
                    200,
                    json!({"metadata-location": "s3://lake/x", "metadata": table}),
                )
            }
            Some(status) => answer(status, json!({})),
        };
    }
    if parts.method == Method::DELETE {
        assert_eq!(parts.uri.query(), Some("purgeRequested=false"));
        let fault = catalog.faults.lock().unwrap().pop_front();
        let (status, applied) = match fault {
            None => (204, true),
            Some(Fault::Status { status, applied }) => (status, applied),
            Some(other) => panic!("{other:?}"),
        };
        let mut table = catalog.metadata.lock().unwrap();
        if fault.is_none() && table.is_null() {
            return answer(404, json!({}));
        }
        if applied {
            *table = Value::Null;
        }
        return answer(status, json!({"error": {"message": "no"}}));
    }
    let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
    let commit: Value = serde_json::from_slice(&body).unwrap();
    catalog.commits.lock().unwrap().push(commit.clone());
    if let Some(late) = catalog.late.lock().unwrap().take() {
        catalog.apply(&late);
    }
    let fault = catalog.faults.lock().unwrap().pop_front();
    let fault = fault.unwrap_or(Fault::None);
    if let Fault::Status { applied: true, .. }
    | Fault::Disconnect { applied: true }
    | Fault::Timeout { applied: true } = fault
    {
        assert_eq!(catalog.apply(&commit), 200);
    }
    match fault {
        Fault::None => {}
        Fault::Status { status, .. } => return answer(status, json!({})),
        // The server drops a connection whose handler panics.
        Fault::Disconnect { .. } => std::panic::resume_unwind(Box::new(())),
        Fault::Timeout { .. } => {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        Fault::Overtaken => catalog.overtake(),
        Fault::Changed(field) => {
            catalog.overtake();
            let mut table = catalog.metadata.lock().unwrap();
            table[field] = match field {
                "table-uuid" => json!("another"),
                _ => json!(3),
            };
        }
        Fault::Altered(field) => {
            catalog.metadata.lock().unwrap()[field] = json!(3);
        }
        Fault::Expired { after } => {
            assert_eq!(catalog.apply(&commit), 200);
            for _ in 0..after {
                catalog.overtake();
            }
            let mut table = catalog.metadata.lock().unwrap();
            let snapshots = table["snapshots"].as_array_mut().unwrap();
            let last = snapshots.len() - 1;
            snapshots.drain(last - after..last);
            if let Some(list) = catalog.rewritten.lock().unwrap().take() {
                snapshots.last_mut().unwrap()["manifest-list"] = list;
            }
            return answer(504, json!({}));
        }
        Fault::Late(status) => {
            *catalog.late.lock().unwrap() = Some(commit);
            return answer(status, json!({}));
        }
    }
    let status = catalog.apply(&commit);
    answer(status, json!({"error": {"message": "requirement failed"}}))
}

fn no_rows() -> Value {
    json!({
        "format-version": 2, "table-uuid": "u", "location": "s3://lake/t",
        "last-sequence-number": 0, "last-updated-ms": 1, "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "n", "required": false, "type": "long"}]}],
        "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
        "properties": {}, "current-snapshot-id": null, "snapshots": []
    })
}

pub(crate) struct Env {
    catalog: Arc<Catalog>,
    pub(crate) uri: String,
    client: RestClient,
    storage: StorageRegistry,
    pub(crate) store: Arc<InMemory>,
    server: tokio::task::JoinHandle<()>,
}

pub(crate) async fn connect(uri: &str) -> RestClient {
    let config = RestCatalogConfig::new(uri);
    let mut client = RestClient::connect(config).await.unwrap();
    client.commit_timeout = Duration::from_millis(500);
    client
}

impl Env {
    /// A table with one snapshot, made by a commit of its own.
    pub(crate) async fn new() -> Self {
        let env = Self::empty().await;
        assert!(matches!(env.append("seed").await, CommitOutcome::Committed));
        env.catalog.commits.lock().unwrap().clear();
        env
    }

    pub(crate) async fn empty() -> Self {
        let catalog = Arc::new(Catalog {
            metadata: Mutex::new(no_rows()),
            staging: Mutex::default(),
            faults: Mutex::default(),
            late: Mutex::default(),
            commits: Mutex::default(),
            rewritten: Mutex::default(),
            loads: Mutex::default(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(handle).with_state(catalog.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let store = Arc::new(InMemory::new());
        let storage = StorageRegistry::new();
        storage.register_store("s3://lake", store.clone());
        Self {
            catalog,
            client: connect(&uri).await,
            uri,
            storage,
            store,
            server,
        }
    }

    /// A catalog without the table.
    pub(crate) async fn without_table() -> Self {
        let env = Self::empty().await;
        *env.catalog.metadata.lock().unwrap() = Value::Null;
        env
    }

    pub(crate) fn table(&self) -> Value {
        self.catalog.metadata.lock().unwrap().clone()
    }

    pub(crate) fn answer_staging(&self, status: u16, body: Value) {
        *self.catalog.staging.lock().unwrap() = Some((status, body));
    }

    /// Creates the table with one file of two rows.
    async fn create(&self) -> CommitOutcome {
        let mut staged = no_rows();
        staged["table-uuid"] = "staged".into();
        let staged = serde_json::from_value(staged).unwrap();
        self.write(staged, "ctas", true).await
    }

    /// Changes the table's metadata, as another engine would.
    pub(crate) fn set(&self, field: &str, value: Value) {
        self.catalog.metadata.lock().unwrap()[field] = value;
    }

    pub(crate) fn fail(&self, faults: impl IntoIterator<Item = Fault>) {
        self.catalog.faults.lock().unwrap().extend(faults);
    }

    async fn state(&self) -> TableState {
        let state = TableCatalog::load(&self.client, "s", "t").await;
        state.unwrap().unwrap()
    }

    /// Appends one file of two rows, named after the query.
    pub(crate) async fn append(&self, query_id: &str) -> CommitOutcome {
        self.append_to(self.state().await, query_id).await
    }

    async fn append_to(&self, base: TableState, query_id: &str) -> CommitOutcome {
        self.write(base, query_id, false).await
    }

    async fn write(&self, base: TableState, query_id: &str, creates: bool) -> CommitOutcome {
        let files = [NewDataFile {
            file_path: format!("s3://lake/t/data/{query_id}.parquet"),
            record_count: 2,
            file_size_in_bytes: 100,
            ..Default::default()
        }];
        let append = Append {
            catalog: &self.client,
            storage: &self.storage,
            namespace: "s",
            table: "t",
            query_id,
            files: &files,
            scanned: None,
            read_empty: false,
        };
        match creates {
            true => append.create(base).await,
            false => append.commit(base).await,
        }
    }

    pub(crate) fn snapshots(&self) -> Vec<Value> {
        let table = self.catalog.metadata.lock().unwrap();
        table["snapshots"].as_array().unwrap().clone()
    }

    /// The statements whose rows the table's current snapshot has. Fails if
    /// one is there twice.
    async fn rows_of(&self) -> BTreeSet<String> {
        let snapshots = self.snapshots();
        let current = self.catalog.metadata.lock().unwrap()["current-snapshot-id"].clone();
        let of = |id: &Value| snapshots.iter().find(|s| &s["snapshot-id"] == id).unwrap();
        let entries = self.list(of(&current)).await;
        let names: Vec<String> = entries
            .iter()
            .map(|e| {
                let id = json!(e.added_snapshot_id);
                let snapshot = of(&id);
                assert_eq!(snapshot["sequence-number"], json!(e.sequence_number));
                let name = &snapshot["summary"]["arneb.query-id"];
                name.as_str().unwrap().to_owned()
            })
            .collect();
        let set: BTreeSet<String> = names.iter().cloned().collect();
        assert_eq!(set.len(), names.len(), "{names:?}");
        set
    }

    pub(crate) async fn list(
        &self,
        snapshot: &Value,
    ) -> Vec<crate::manifest_writer::ManifestListEntry> {
        let uri = snapshot["manifest-list"].as_str().unwrap();
        let path = uri.strip_prefix("s3://lake/").unwrap().into();
        let bytes = self.store.get(&path).await.unwrap().bytes().await.unwrap();
        read_manifest_list_entries(&bytes).unwrap()
    }

    /// Checks that the metadata files are exactly those the snapshots name.
    async fn no_file_left_over(&self) {
        let mut named = BTreeSet::new();
        for snapshot in self.snapshots() {
            named.insert(snapshot["manifest-list"].as_str().unwrap().to_owned());
            named.extend(
                self.list(&snapshot)
                    .await
                    .into_iter()
                    .map(|e| e.manifest_path),
            );
        }
        assert_eq!(self.stored().await, named);
    }

    pub(crate) async fn stored(&self) -> BTreeSet<String> {
        let files: Vec<_> = self.store.list(None).try_collect().await.unwrap();
        let uri = |f: object_store::ObjectMeta| format!("s3://lake/{}", f.location);
        files.into_iter().map(uri).collect()
    }

    fn requests(&self) -> usize {
        self.catalog.commits.lock().unwrap().len()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

fn committed(outcome: &CommitOutcome) -> bool {
    matches!(outcome, CommitOutcome::Committed)
}

#[track_caller]
fn refused(outcome: CommitOutcome, reason: &str) {
    match outcome {
        CommitOutcome::NotCommitted(e) => {
            assert!(!matches!(e, ConnectorError::WriteConflict(_)), "{e}");
            let message = e.to_string();
            assert!(message.contains(reason), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

/// Other writers were first: the statement can be run again.
#[track_caller]
fn lost(outcome: CommitOutcome, reason: &str) {
    match outcome {
        CommitOutcome::NotCommitted(ConnectorError::WriteConflict(message)) => {
            assert!(message.contains(reason), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_append_adds_a_snapshot() {
    let env = Env::empty().await;
    let before = env.state().await;
    assert!(committed(&env.append("a").await));
    assert!(committed(&env.append("b").await));
    assert_eq!(env.rows_of().await, names(&["a", "b"]));
    env.no_file_left_over().await;

    let [first, second] = &env.snapshots()[..] else {
        panic!()
    };
    assert_eq!(first.get("parent-snapshot-id"), None);
    assert_eq!(second["parent-snapshot-id"], first["snapshot-id"]);
    assert_eq!(second["schema-id"], 0);
    let summary = &second["summary"];
    for (key, value) in [
        ("operation", "append"),
        ("added-data-files", "1"),
        ("added-records", "2"),
        ("added-files-size", "100"),
        ("total-data-files", "2"),
        ("total-records", "4"),
        ("total-files-size", "200"),
        ("total-delete-files", "0"),
        ("arneb.query-id", "b"),
    ] {
        assert_eq!(summary[key], value, "{key}");
    }

    // A base from before both: the 409 leads to the current one.
    assert!(committed(&env.append_to(before, "c").await));
    assert_eq!(env.rows_of().await, names(&["a", "b", "c"]));
    env.no_file_left_over().await;
}

/// Every way to leave the outcome open, for a request that was applied and
/// for one that was not: the rows are there once, and success is reported.
#[tokio::test]
async fn an_open_outcome_is_settled() {
    let faults = |applied| {
        [500, 502, 503, 504, 408]
            .map(|status| Fault::Status { applied, status })
            .into_iter()
            .chain([Fault::Disconnect { applied }, Fault::Timeout { applied }])
    };
    let cases = [true, false]
        .into_iter()
        .flat_map(|a| faults(a).map(move |f| (a, f)));
    let runs = cases.map(|(applied, fault)| async move {
        let env = Env::new().await;
        env.fail([fault]);
        let outcome = env.append("a").await;
        assert!(committed(&outcome), "{fault:?}: {outcome:?}");
        assert_eq!(env.rows_of().await, names(&["a", "seed"]), "{fault:?}");
        assert_eq!(env.requests(), if applied { 1 } else { 2 }, "{fault:?}");
        env.no_file_left_over().await;
        // The same request, not a new one that could succeed as well.
        let commits = env.catalog.commits.lock().unwrap();
        assert!(commits.iter().all(|c| c == &commits[0]));
    });
    futures::future::join_all(runs).await;
}

/// A proxy that repeats a request answers with the failure of the second.
#[tokio::test]
async fn a_conflict_with_its_own_commit_is_a_success() {
    for status in [409, 504] {
        let env = Env::new().await;
        env.fail([Fault::Status {
            applied: true,
            status,
        }]);
        assert!(committed(&env.append("a").await));
        assert_eq!(env.rows_of().await, names(&["a", "seed"]));
    }
}

#[tokio::test]
async fn a_request_applied_late_is_not_added_twice() {
    for status in [503, 504] {
        let env = Env::new().await;
        env.fail([Fault::Late(status)]);
        assert!(committed(&env.append("a").await));
        assert_eq!(env.rows_of().await, names(&["a", "seed"]));
        env.no_file_left_over().await;
    }
}

#[tokio::test]
async fn another_commit_is_built_upon() {
    let env = Env::new().await;
    env.fail([Fault::Overtaken, Fault::Overtaken]);
    assert!(committed(&env.append("a").await));
    assert_eq!(env.requests(), 3);
    assert_eq!(env.rows_of().await, names(&["a", "seed"]));
    let snapshots = env.snapshots();
    assert_eq!(snapshots.len(), 4);
    assert_eq!(
        snapshots[3]["parent-snapshot-id"],
        snapshots[2]["snapshot-id"]
    );
    // The totals of a parent that has none are not made up.
    assert_eq!(snapshots[3]["summary"].get("total-records"), None);
    env.no_file_left_over().await;
}

#[tokio::test]
async fn the_branch_keeps_how_long_its_snapshots_live() {
    let env = Env::new().await;
    let main = json!({"type": "branch", "snapshot-id": 1, "min-snapshots-to-keep": 3,
                      "max-snapshot-age-ms": 5, "max-ref-age-ms": 7});
    env.set(
        "refs",
        json!({"main": main, "audit": {"type": "tag", "snapshot-id": 1}}),
    );
    assert!(committed(&env.append("q").await));
    let commits = env.catalog.commits.lock().unwrap();
    let mut expected = main.clone();
    expected["action"] = "set-snapshot-ref".into();
    expected["ref-name"] = "main".into();
    expected["snapshot-id"] = env.table()["current-snapshot-id"].clone();
    assert_eq!(commits[0]["updates"][1], expected);
}

#[tokio::test]
async fn files_that_no_longer_fit_are_not_committed() {
    for (field, reason) in [
        ("current-schema-id", "schema has changed"),
        ("default-spec-id", "partition spec has changed"),
        ("format-version", "format version has changed"),
    ] {
        let env = Env::new().await;
        env.fail([Fault::Changed(field)]);
        lost(env.append("a").await, reason);
        assert_eq!(env.rows_of().await, names(&["seed"]));
        env.no_file_left_over().await;
    }
}

/// `ALTER TABLE` makes no snapshot.
#[tokio::test]
async fn an_altered_table_is_a_conflict() {
    let env = Env::new().await;
    env.fail([Fault::Altered("current-schema-id")]);
    lost(env.append("a").await, "schema has changed");
    assert_eq!(env.requests(), 1);
    env.no_file_left_over().await;
}

#[tokio::test]
async fn losing_to_other_writers_again_and_again_is_a_conflict() {
    let env = Env::new().await;
    env.fail([const { Fault::Overtaken }; 5]);
    lost(env.append("a").await, "HTTP 409");
    assert_eq!(env.requests(), 5);
    env.no_file_left_over().await;
}

#[tokio::test]
async fn a_refused_commit_is_not_sent_again() {
    for status in [400, 401, 403, 404, 409, 307] {
        let env = Env::new().await;
        env.fail([Fault::Status {
            applied: false,
            status,
        }]);
        refused(env.append("a").await, &format!("HTTP {status}"));
        assert_eq!(env.requests(), 1);
        env.no_file_left_over().await;
    }
}

#[tokio::test]
async fn a_throttled_commit_is_sent_again() {
    let env = Env::new().await;
    env.fail([Fault::Status {
        applied: false,
        status: 429,
    }]);
    assert!(committed(&env.append("a").await));
    env.fail(
        [Fault::Status {
            applied: false,
            status: 429,
        }; 5],
    );
    refused(env.append("b").await, "HTTP 429");
    env.no_file_left_over().await;
}

/// The first request may still be applied, whatever the second one is told.
#[tokio::test]
async fn an_unresolved_request_keeps_the_files() {
    let open = Fault::Status {
        applied: false,
        status: 504,
    };
    let refusals = [400, 403, 409].map(|status| {
        let applied = false;
        vec![open, Fault::Status { applied, status }]
    });
    let runs = refusals
        .into_iter()
        .chain([vec![open; 5]])
        .map(|faults| async move {
            let env = Env::new().await;
            let before = env.stored().await.len();
            env.fail(faults.clone());
            let message = match env.append("a").await {
                CommitOutcome::Unknown(e) => e.to_string(),
                other => panic!("{faults:?}: {other:?}"),
            };
            assert_eq!(env.requests(), faults.len());
            assert_eq!(env.stored().await.len(), before + 2);
            let commit = env.catalog.commits.lock().unwrap()[0].clone();
            let snapshot = &commit["updates"][0]["snapshot"];
            assert!(message.contains(&snapshot["snapshot-id"].to_string()));
            assert!(message.contains(snapshot["manifest-list"].as_str().unwrap()));
            // And it is indeed still good.
            assert_eq!(env.catalog.apply(&commit), 200);
            assert_eq!(env.rows_of().await, names(&["a", "seed"]));
        });
    futures::future::join_all(runs).await;
}

/// Once `main` has moved, the open request cannot succeed any more.
#[tokio::test]
async fn an_unresolved_request_is_settled_by_another_commit() {
    let status = |status| Fault::Status {
        applied: false,
        status,
    };
    let env = Env::new().await;
    env.fail([status(504), Fault::Overtaken, status(403)]);
    refused(env.append("a").await, "HTTP 403");
    env.no_file_left_over().await;
}

#[tokio::test]
async fn a_failed_reload_decides_nothing() {
    let open = |applied| Fault::Status {
        applied,
        status: 504,
    };
    let env = Env::new().await;
    let base = env.state().await;
    env.fail([open(true)]);
    env.catalog.loads.lock().unwrap().extend([500, 403]);
    assert!(committed(&env.append_to(base, "a").await));

    // A table that is not found may be a catalog in trouble.
    let base = env.state().await;
    env.fail([open(true)]);
    env.catalog.loads.lock().unwrap().push_back(404);
    let outcome = env.append_to(base, "b").await;
    assert!(matches!(outcome, CommitOutcome::Unknown(_)));

    assert_eq!(env.rows_of().await, names(&["a", "b", "seed"]));
    env.no_file_left_over().await;
}

/// A proxy that repeats a request may answer 409 to one that was applied.
#[tokio::test]
async fn a_conflict_decides_nothing_until_the_table_is_seen() {
    for loads in [vec![404], vec![500; 10], vec![403; 10]] {
        let env = Env::new().await;
        let base = env.state().await;
        env.fail([Fault::Status {
            applied: true,
            status: 409,
        }]);
        env.catalog.loads.lock().unwrap().extend(&loads);
        let outcome = env.append_to(base, "a").await;
        assert!(
            matches!(outcome, CommitOutcome::Unknown(_)),
            "{loads:?}: {outcome:?}"
        );
        env.catalog.loads.lock().unwrap().clear();
        assert_eq!(env.rows_of().await, names(&["a", "seed"]));
        env.no_file_left_over().await;
    }
    // Another table may have the name because ours was renamed.
    let env = Env::new().await;
    env.fail([Fault::Changed("table-uuid")]);
    let outcome = env.append("a").await;
    assert!(matches!(outcome, CommitOutcome::Unknown(_)), "{outcome:?}");
}

#[tokio::test]
async fn a_catalog_that_is_gone_has_committed_nothing() {
    let mut env = Env::new().await;
    let base = env.state().await;
    // Its connections are closed again.
    env.client = connect(&env.uri).await;
    env.server.abort();
    let _ = (&mut env.server).await;
    refused(env.append_to(base, "a").await, "error");
    assert_eq!(env.requests(), 0);
    env.no_file_left_over().await;
}

/// Nothing but the parent of a later snapshot tells of an expired one.
#[tokio::test]
async fn a_snapshot_that_has_expired_was_committed() {
    let env = Env::new().await;
    env.fail([Fault::Expired { after: 1 }]);
    assert!(committed(&env.append("a").await));
    assert_eq!(env.requests(), 1);
}

/// Nothing names the snapshot any more, but its manifest is still there.
#[tokio::test]
async fn a_snapshot_that_expired_with_its_child_is_not_added_twice() {
    let env = Env::new().await;
    env.fail([Fault::Expired { after: 2 }]);
    assert!(committed(&env.append("a").await));
    assert_eq!(env.requests(), 1);
}

/// The same after another writer has also rewritten the manifests: the rows
/// may be there or not.
#[tokio::test]
async fn a_history_with_a_gap_leaves_the_outcome_open() {
    let env = Env::new().await;
    let list = env.snapshots()[0]["manifest-list"].clone();
    env.fail([Fault::Expired { after: 2 }]);
    *env.catalog.rewritten.lock().unwrap() = Some(list);
    let outcome = env.append("a").await;
    assert!(matches!(outcome, CommitOutcome::Unknown(_)), "{outcome:?}");
    assert_eq!(env.requests(), 1);

    // After a plain conflict the gap does not matter.
    let env = Env::new().await;
    let base = env.state().await;
    for other in ["x", "y", "z"] {
        assert!(committed(&env.append(other).await));
    }
    let last = env.snapshots().pop().unwrap();
    env.catalog.metadata.lock().unwrap()["snapshots"] = json!([last]);
    assert!(committed(&env.append_to(base, "a").await));
    assert_eq!(env.snapshots().len(), 2);
}

#[tokio::test]
async fn a_table_that_does_not_fit_the_files_is_refused_first() {
    let env = Env::new().await;
    env.set("format-version", json!(3));
    refused(env.append("a").await, "format version 3");
    env.set("format-version", json!(2));
    let field = json!({"source-id": 1, "field-id": 1000, "name": "n", "transform": "identity"});
    env.set(
        "partition-specs",
        json!([{"spec-id": 0, "fields": [field]}]),
    );
    refused(env.append("a").await, "0 partition values");
    assert_eq!(env.requests(), 0);
    env.no_file_left_over().await;
}

/// Writers that run into each other and into every fault: the table has the
/// rows of those that were told so, and maybe those of an unknown outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_lose_and_repeat_nothing() {
    const WRITERS: usize = 8;
    const STATEMENTS: usize = 5;
    let env = Env::new().await;
    let kinds = [
        Fault::None,
        Fault::Status {
            applied: false,
            status: 503,
        },
        Fault::Late(504),
        Fault::Disconnect { applied: false },
        Fault::None,
        Fault::Status {
            applied: false,
            status: 500,
        },
    ];
    env.fail(kinds.into_iter().cycle().take(60));
    let writers = (0..WRITERS).map(|w| {
        let env = &env;
        async move {
            let mut outcomes = Vec::new();
            for s in 0..STATEMENTS {
                let name = format!("{w}-{s}");
                outcomes.push((env.append(&name).await, name));
            }
            outcomes
        }
    });
    let outcomes = futures::future::join_all(writers)
        .await
        .into_iter()
        .flatten();
    let in_table = env.rows_of().await;
    let mut successes = 0;
    for (outcome, name) in outcomes {
        match outcome {
            CommitOutcome::Committed => {
                successes += 1;
                assert!(in_table.contains(&name), "{name} is lost");
            }
            CommitOutcome::NotCommitted(e) => assert!(!in_table.contains(&name), "{name}: {e}"),
            CommitOutcome::Unknown(_) => {}
        }
    }
    assert!(successes >= STATEMENTS, "{successes}");
}

#[tokio::test]
async fn a_new_table_comes_with_its_rows() {
    let env = Env::without_table().await;
    assert!(matches!(env.create().await, CommitOutcome::Committed));
    assert_eq!(env.table()["table-uuid"], "staged");
    assert_eq!(env.rows_of().await, BTreeSet::from(["ctas".to_owned()]));
    assert_eq!(env.snapshots()[0]["summary"]["total-records"], "2");
    env.no_file_left_over().await;
}

#[tokio::test]
async fn an_open_outcome_of_a_create_is_settled_by_the_uuid() {
    for (fault, requests) in [
        (
            Fault::Status {
                applied: true,
                status: 504,
            },
            1,
        ),
        (Fault::Disconnect { applied: true }, 1),
        (Fault::Timeout { applied: true }, 1),
        (
            Fault::Status {
                applied: false,
                status: 504,
            },
            2,
        ),
        (
            Fault::Status {
                applied: false,
                status: 429,
            },
            2,
        ),
        (Fault::Disconnect { applied: false }, 2),
        // Applied just before the second request, which then conflicts.
        (Fault::Late(504), 2),
    ] {
        let env = Env::without_table().await;
        env.fail([fault]);
        let outcome = env.create().await;
        assert!(
            matches!(outcome, CommitOutcome::Committed),
            "{fault:?}: {outcome:?}"
        );
        assert_eq!(env.requests(), requests, "{fault:?}");
        assert_eq!(env.rows_of().await, BTreeSet::from(["ctas".to_owned()]));
        env.no_file_left_over().await;
    }
}

#[tokio::test]
async fn a_name_that_was_taken_meanwhile_is_a_conflict() {
    // The other table came first; the request for ours fails, or gets no
    // answer.
    for faults in [
        vec![],
        vec![Fault::Status {
            applied: false,
            status: 504,
        }],
    ] {
        let env = Env::empty().await;
        env.fail(faults);
        let outcome = env.create().await;
        let CommitOutcome::NotCommitted(e) = outcome else {
            panic!("{outcome:?}");
        };
        assert!(matches!(e, ConnectorError::TableAlreadyExists(_)), "{e}");
        assert_eq!(env.table()["table-uuid"], "u");
        assert!(env.stored().await.is_empty());
    }
}

#[tokio::test]
async fn a_create_that_fails_leaves_no_table() {
    let refused = Fault::Status {
        applied: false,
        status: 403,
    };
    let env = Env::without_table().await;
    env.fail([refused]);
    let outcome = env.create().await;
    assert!(
        matches!(outcome, CommitOutcome::NotCommitted(_)),
        "{outcome:?}"
    );
    assert_eq!(env.requests(), 1);
    assert!(env.table().is_null());
    assert!(env.stored().await.is_empty());

    // Nothing says whether the first one is still on its way.
    let env = Env::without_table().await;
    env.fail(
        [Fault::Status {
            applied: false,
            status: 504,
        }; 10],
    );
    let outcome = env.create().await;
    let CommitOutcome::Unknown(e) = outcome else {
        panic!("{outcome:?}");
    };
    assert!(e.to_string().contains("with the UUID staged"), "{e}");
    assert_eq!(env.stored().await.len(), 2);
}

#[tokio::test]
async fn a_conflict_of_a_create_decides_nothing_until_the_table_is_seen() {
    for loads in [vec![404], vec![500; 10], vec![403; 10]] {
        let env = Env::without_table().await;
        env.fail([Fault::Status {
            applied: true,
            status: 409,
        }]);
        env.catalog.loads.lock().unwrap().extend(&loads);
        let outcome = env.create().await;
        assert!(
            matches!(outcome, CommitOutcome::Unknown(_)),
            "{loads:?}: {outcome:?}"
        );
        env.no_file_left_over().await;
    }
}
