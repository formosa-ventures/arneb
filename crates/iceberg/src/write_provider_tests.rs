//! The write provider against the catalog of [`commit_tests`].
//!
//! [`commit_tests`]: crate::commit_tests

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::ConnectorError;
use arneb_common::identifiers::QueryId;
use arneb_common::types::TableReference;
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{CommitOutcome, ConnectorFactory, TableWriteProvider, WriteHandle};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use serde_json::{json, Value};

use crate::commit_tests::{connect, Env};
use crate::rest_catalog::IcebergConnectorFactory;

async fn provider(env: &Env) -> Arc<dyn TableWriteProvider> {
    let storage = Arc::new(StorageRegistry::new());
    storage.register_store("s3://lake", env.store.clone());
    let factory = IcebergConnectorFactory::new(storage);
    assert!(factory.write_provider().is_none());
    let factory = factory.with_writes(Arc::new(connect(&env.uri).await));
    factory.write_provider().unwrap()
}

async fn begin(
    provider: &Arc<dyn TableWriteProvider>,
    planned: &[(&str, &str)],
) -> Result<WriteHandle, ConnectorError> {
    let planned: HashMap<_, _> = planned
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let table = TableReference {
        catalog: Some("lake".into()),
        schema: Some("s".into()),
        table: "t".into(),
    };
    provider
        .begin_insert(QueryId::new(), &table, &planned)
        .await
}

fn batch() -> RecordBatch {
    let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    RecordBatch::try_from_iter([("n", n)]).unwrap()
}

fn pool() -> Arc<dyn MemoryPool> {
    Arc::new(UnboundedMemoryPool::default())
}

#[tokio::test]
async fn an_insert_writes_to_its_own_directory_and_commits() {
    let env = Env::new().await;
    env.set(
        "properties",
        json!({"write.data.path": "s3://lake/elsewhere/", "write.format.default": "PARQUET"}),
    );
    let provider = provider(&env).await;
    let planned = [("table_uuid", "u"), ("schema_id", "0")];
    let handle = begin(&provider, &planned).await.unwrap();
    assert_eq!(handle.schema[0].name, "n");
    // It goes to other nodes as JSON.
    let handle: WriteHandle =
        serde_json::from_str(&serde_json::to_string(&handle).unwrap()).unwrap();

    let mut files = Vec::new();
    for _ in 0..2 {
        let mut writer = provider.writer(&handle, &pool()).await.unwrap();
        writer.write(batch()).await.unwrap();
        files.extend(writer.finish().await.unwrap());
    }
    // Another commit has come in between.
    assert!(matches!(env.append("x").await, CommitOutcome::Committed));
    let outcome = provider.commit(&handle, files).await;
    assert!(matches!(outcome, CommitOutcome::Committed), "{outcome:?}");

    let summary = env.snapshots()[2]["summary"].clone();
    assert_eq!(summary["added-records"], "6");
    assert_eq!(summary["arneb.query-id"], handle.query_id.to_string());
    let directory = format!("s3://lake/elsewhere/{}/", handle.query_id);
    let stored = env.stored().await;
    assert_eq!(
        stored.iter().filter(|f| f.starts_with(&directory)).count(),
        2
    );

    // Without files there is nothing to say.
    let outcome = provider.commit(&handle, Vec::new()).await;
    assert!(matches!(outcome, CommitOutcome::Committed));
    assert_eq!(env.snapshots().len(), 3);
}

#[tokio::test]
async fn an_aborted_write_leaves_the_files_of_others() {
    let env = Env::new().await;
    let provider = provider(&env).await;
    let before = env.stored().await;
    let ours = begin(&provider, &[]).await.unwrap();
    let theirs = begin(&provider, &[]).await.unwrap();
    for handle in [&ours, &ours, &theirs] {
        let mut writer = provider.writer(handle, &pool()).await.unwrap();
        writer.write(batch()).await.unwrap();
        writer.finish().await.unwrap();
    }
    assert_eq!(env.stored().await.len(), before.len() + 3);
    provider.abort(&ours).await;
    let left = env.stored().await;
    assert_eq!(left.len(), before.len() + 1);
    let directory = format!("s3://lake/t/data/{}/", theirs.query_id);
    assert!(left.iter().any(|f| f.starts_with(&directory)), "{left:?}");
}

#[tokio::test]
async fn a_table_that_cannot_be_written_faithfully_is_refused() {
    let column = |name: &str, field_type: Value| {
        let fields = json!([
            {"id": 1, "name": "n", "required": false, "type": "long"},
            {"id": 2, "name": name, "required": false, "type": field_type},
        ]);
        json!([{"type": "struct", "schema-id": 0, "fields": fields}])
    };
    let nested = json!({"type": "struct", "fields": []});
    let partition = json!({"source-id": 1, "field-id": 1000, "name": "n", "transform": "identity"});
    for (field, value, reason) in [
        ("format-version", json!(1), "format version is 1"),
        ("format-version", json!(3), "format version is 3"),
        (
            "partition-specs",
            json!([{"spec-id": 0, "fields": [partition]}]),
            "partitioned",
        ),
        (
            "properties",
            json!({"write.format.default": "orc"}),
            "write.format.default is 'orc'",
        ),
        ("schemas", column("address", nested), "column 'address'"),
        ("schemas", column("at", json!("time")), "column 'at'"),
        (
            "schemas",
            column("ns", json!("timestamp_ns")),
            "column 'ns'",
        ),
    ] {
        let env = Env::new().await;
        env.set(field, value);
        let provider = provider(&env).await;
        let e = begin(&provider, &[]).await.unwrap_err().to_string();
        assert!(e.contains(reason), "{e}");
    }
}

#[tokio::test]
async fn a_table_that_changed_since_planning_is_refused() {
    let env = Env::new().await;
    let provider = provider(&env).await;
    for planned in [("table_uuid", "another"), ("schema_id", "1")] {
        let e = begin(&provider, &[planned]).await.unwrap_err().to_string();
        assert!(e.contains("have changed"), "{e}");
    }
}
