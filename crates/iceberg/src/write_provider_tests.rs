//! The write provider against the catalog of [`commit_tests`].
//!
//! [`commit_tests`]: crate::commit_tests

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::ConnectorError;
use arneb_common::identifiers::QueryId;
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{CommitOutcome, ConnectorFactory, TableWriteProvider, WriteHandle};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use serde_json::{json, Value};

use crate::commit_tests::{connect, Env, Fault};
use crate::rest_catalog::IcebergConnectorFactory;

pub(crate) async fn provider(env: &Env) -> Arc<dyn TableWriteProvider> {
    let storage = Arc::new(StorageRegistry::new());
    storage.register_store("s3://lake", env.store.clone());
    let factory = IcebergConnectorFactory::new(storage);
    assert!(factory.write_provider().is_none());
    let factory = factory.with_writes(Arc::new(connect(&env.uri).await));
    factory.write_provider().unwrap()
}

pub(crate) async fn begin(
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

pub(crate) fn batch() -> RecordBatch {
    let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    RecordBatch::try_from_iter([("n", n)]).unwrap()
}

pub(crate) fn pool() -> Arc<dyn MemoryPool> {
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
async fn the_files_of_a_repeated_query_are_kept_apart() {
    let env = Env::new().await;
    let provider = provider(&env).await;
    let before = env.stored().await;
    let first = begin(&provider, &[]).await.unwrap();
    let second = provider.renew(&first).unwrap();
    let mut files = Vec::new();
    for handle in [&first, &second] {
        let mut writer = provider.writer(handle, &pool()).await.unwrap();
        writer.write(batch()).await.unwrap();
        files = writer.finish().await.unwrap();
    }
    assert_eq!(env.stored().await.len(), before.len() + 2);
    provider.abort(&first).await;
    let twice = [files.clone(), files.clone()].concat();
    match provider.commit(&second, twice).await {
        CommitOutcome::NotCommitted(e) => assert!(e.to_string().contains("reported twice"), "{e}"),
        outcome => panic!("{outcome:?}"),
    }
    let outcome = provider.commit(&second, files.clone()).await;
    assert!(matches!(outcome, CommitOutcome::Committed), "{outcome:?}");
    let path = files[0].state["file_path"].as_str().unwrap();
    assert!(path.contains("-again/"), "{path}");
    let stored = env.stored().await;
    assert!(
        stored.iter().any(|p| path.ends_with(p.as_str())),
        "{stored:?}"
    );
    provider.abort(&provider.renew(&second).unwrap()).await;
    assert_eq!(env.stored().await, stored);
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
    let partition = json!({"source-id": 1, "field-id": 1000, "name": "n", "transform": "day"});
    for (field, value, reason) in [
        ("format-version", json!(1), "format version is 1"),
        ("format-version", json!(3), "format version is 3"),
        (
            "partition-specs",
            json!([{"spec-id": 0, "fields": [partition]}]),
            "partition field 'n' (day)",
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

async fn begin_create(
    provider: &Arc<dyn TableWriteProvider>,
    columns: &[(&str, DataType)],
) -> Result<WriteHandle, ConnectorError> {
    let columns: Vec<_> = columns
        .iter()
        .map(|(name, data_type)| ColumnInfo {
            name: (*name).to_owned(),
            data_type: data_type.clone(),
            nullable: true,
        })
        .collect();
    let table = TableReference {
        catalog: Some("lake".into()),
        schema: Some("s".into()),
        table: "t".into(),
    };
    provider
        .begin_create(QueryId::new(), &table, &columns)
        .await
}

#[tokio::test]
async fn a_table_is_created_by_the_commit() {
    for rows in [true, false] {
        let env = Env::without_table().await;
        let provider = provider(&env).await;
        let handle = begin_create(&provider, &[("n", DataType::Int64)])
            .await
            .unwrap();
        let mut files = Vec::new();
        if rows {
            let mut writer = provider.writer(&handle, &pool()).await.unwrap();
            writer.write(batch()).await.unwrap();
            files = writer.finish().await.unwrap();
        }
        assert!(env.table().is_null());
        let outcome = provider.commit(&handle, files).await;
        assert!(matches!(outcome, CommitOutcome::Committed), "{outcome:?}");
        let table = env.table();
        assert_eq!(table["properties"], json!({"from": "the catalog"}));
        assert_eq!(env.snapshots().len(), usize::from(rows));
    }
}

#[tokio::test]
async fn a_new_table_gets_the_types_iceberg_has() {
    use arneb_common::types::TimeUnit;
    let timestamp = |unit, zone: Option<&str>| DataType::Timestamp {
        unit,
        timezone: zone.map(str::to_owned),
    };
    let decimal = |precision, scale| DataType::Decimal128 { precision, scale };
    let micros = TimeUnit::Microsecond;
    let cases = [
        (DataType::Boolean, DataType::Boolean),
        (DataType::Int8, DataType::Int32),
        (DataType::Int16, DataType::Int32),
        (DataType::Int32, DataType::Int32),
        (DataType::Int64, DataType::Int64),
        (DataType::Float32, DataType::Float32),
        (DataType::Float64, DataType::Float64),
        (decimal(38, 10), decimal(38, 10)),
        (
            DataType::Decimal64 {
                precision: 9,
                scale: 2,
            },
            decimal(9, 2),
        ),
        (DataType::Date32, DataType::Date32),
        (timestamp(TimeUnit::Second, None), timestamp(micros, None)),
        (
            timestamp(TimeUnit::Nanosecond, Some("Asia/Taipei")),
            timestamp(micros, Some("UTC")),
        ),
        (DataType::Utf8, DataType::Utf8),
        (DataType::Char(3), DataType::Utf8),
        (DataType::Binary, DataType::Binary),
    ];
    let env = Env::without_table().await;
    let provider = provider(&env).await;
    let names: Vec<_> = (0..cases.len()).map(|n| format!("c{n}")).collect();
    let columns: Vec<_> = names
        .iter()
        .zip(&cases)
        .map(|(n, (given, _))| (n.as_str(), given.clone()))
        .collect();
    let handle = begin_create(&provider, &columns).await.unwrap();
    for ((column, name), (_, stored)) in handle.schema.iter().zip(&names).zip(&cases) {
        assert_eq!((&column.name, &column.data_type), (name, stored));
        assert!(column.nullable);
    }

    let list = DataType::List(Box::new(DataType::Int64));
    for (columns, reason) in [
        (vec![("a", list)], "column 'a' has the type"),
        (vec![("a", DataType::Null)], "column 'a' has the type"),
        (
            vec![("a", DataType::Int64), ("A", DataType::Int64)],
            "two columns named 'A'",
        ),
    ] {
        let e = begin_create(&provider, &columns).await.unwrap_err();
        assert!(e.to_string().contains(reason), "{e}");
    }
}

#[tokio::test]
async fn a_catalog_that_does_not_stage_gets_a_clear_error() {
    let metadata = Env::empty().await.table();
    for (status, body, reason) in [
        (409, json!({}), "already exists"),
        (406, json!({}), "did not stage the new table 's.t'"),
        (
            404,
            json!({"error": {"message": "Namespace does not exist: s"}}),
            "Namespace does not exist: s",
        ),
        (
            200,
            json!({"metadata-location": "s3://lake/t/1.json", "metadata": metadata}),
            "has created the empty table 's.t'",
        ),
    ] {
        let env = Env::without_table().await;
        let provider = provider(&env).await;
        env.answer_staging(status, body);
        let e = begin_create(&provider, &[("n", DataType::Int64)]).await;
        let e = e.unwrap_err().to_string();
        assert!(e.contains(reason), "{e}");
    }
    // One that is only busy is asked again.
    let env = Env::without_table().await;
    let provider = provider(&env).await;
    env.answer_staging(503, json!({}));
    begin_create(&provider, &[("n", DataType::Int64)])
        .await
        .unwrap();
}

fn named(schema: &str, table: &str) -> TableReference {
    TableReference {
        catalog: Some("lake".into()),
        schema: Some(schema.into()),
        table: table.into(),
    }
}

#[tokio::test]
async fn a_new_table_keeps_not_null_and_has_a_column() {
    let env = Env::without_table().await;
    let provider = provider(&env).await;
    let column = |name: &str, nullable| ColumnInfo {
        name: name.into(),
        data_type: DataType::Int64,
        nullable,
    };
    let columns = [column("a", false), column("b", true)];
    let table = named("s", "t");
    let handle = provider.begin_create(QueryId::new(), &table, &columns);
    let handle = handle.await.unwrap();
    assert_eq!(handle.schema, columns);
    let outcome = provider.commit(&handle, Vec::new()).await;
    assert!(matches!(outcome, CommitOutcome::Committed), "{outcome:?}");
    let fields = &env.table()["schemas"][0]["fields"];
    assert_eq!(fields[0]["required"], true);
    assert_eq!(fields[1]["required"], false);

    let e = provider.begin_create(QueryId::new(), &table, &[]).await;
    assert!(e.unwrap_err().to_string().contains("no columns"));
}

/// `t$refs` is read as the refs of `t`, so a table of that name could not be
/// read as soon as there is a `t`.
#[tokio::test]
async fn a_new_table_does_not_take_the_name_of_a_metadata_table() {
    let env = Env::without_table().await;
    let provider = provider(&env).await;
    let columns = [ColumnInfo {
        name: "n".into(),
        data_type: DataType::Int64,
        nullable: true,
    }];
    for name in ["t$snapshots", "t$history", "t$refs"] {
        let table = named("s", name);
        let e = provider.begin_create(QueryId::new(), &table, &columns);
        let e = e.await.unwrap_err().to_string();
        assert!(e.contains("a metadata table of 't'"), "{e}");
    }
}

#[tokio::test]
async fn a_table_is_dropped_once() {
    let env = Env::new().await;
    let provider = provider(&env).await;
    let files = env.stored().await;
    provider.drop_table(&named("s", "t")).await.unwrap();
    assert!(env.table().is_null());
    assert_eq!(env.stored().await, files);
    let e = provider.drop_table(&named("s", "t")).await.unwrap_err();
    assert!(matches!(e, ConnectorError::TableNotFound(_)), "{e}");
}

/// The test catalog answers to `S`, as one that ignores case would. Access
/// rules know only the names it lists.
#[tokio::test]
async fn other_spellings_of_a_name_are_not_found() {
    let env = Env::new().await;
    let provider = provider(&env).await;
    for (schema, table) in [("S", "t"), ("s", "T")] {
        let e = provider.drop_table(&named(schema, table)).await;
        let e = e.unwrap_err();
        assert!(matches!(e, ConnectorError::TableNotFound(_)), "{e}");
    }
    assert!(!env.table().is_null());
    let n = ColumnInfo {
        name: "n".into(),
        data_type: DataType::Int64,
        nullable: true,
    };
    let table = named("S", "u");
    let e = provider.begin_create(QueryId::new(), &table, &[n]).await;
    let e = e.unwrap_err().to_string();
    assert!(e.contains("no namespace 'S'"), "{e}");
}

#[tokio::test]
async fn a_drop_without_an_answer_is_looked_up() {
    let status = |status, applied| Fault::Status { status, applied };
    for (fault, reason) in [
        (status(504, true), None),
        (status(429, false), None),
        (status(504, false), Some("unknown whether")),
        (status(403, false), Some("cannot drop")),
    ] {
        let env = Env::new().await;
        let provider = provider(&env).await;
        env.fail([fault]);
        let dropped = provider.drop_table(&named("s", "t")).await;
        assert_eq!(env.table().is_null(), reason.is_none(), "{fault:?}");
        match reason {
            None => dropped.unwrap(),
            Some(reason) => {
                let e = dropped.unwrap_err().to_string();
                assert!(e.contains(reason), "{e}");
            }
        }
    }
}
