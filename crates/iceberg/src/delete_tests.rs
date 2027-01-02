//! Changes of rows, from the scan that finds them to the scan that misses
//! them, against the catalog of [`commit_tests`](crate::commit_tests).

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::ROW_IDS_PROPERTY;
use arneb_common::error::{ConnectorError, DataErrorKind};
use arneb_common::identifiers::QueryId;
use arneb_common::memory_pool::{GreedyMemoryPool, MemoryPool};
use arneb_common::stream::collect_stream;
use arneb_common::types::{ScalarValue, TableReference};
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{CommitOutcome, TableWriteProvider, WriteHandle, WrittenFile};
use arneb_execution::{DataSource, ScanContext};
use arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use object_store::ObjectStoreExt;
use serde_json::{json, Value};

use crate::commit_tests::{Env, Fault};
use crate::datasource::create_data_source;
use crate::scan_tests::{eq, scan_rows};
use crate::write_provider_tests::{begin, pool, provider};

/// The table `t` with the column `n`, and a writer of it.
struct Lake {
    env: Env,
    provider: Arc<dyn TableWriteProvider>,
}

impl Lake {
    /// A table with a data file for each of `files`.
    async fn new(files: &[&[i64]]) -> Self {
        let env = Env::empty().await;
        let provider = provider(&env).await;
        let lake = Self { env, provider };
        for rows in files {
            lake.insert(rows).await;
        }
        lake
    }

    async fn insert(&self, rows: &[i64]) {
        let handle = begin(&self.provider, &[]).await.unwrap();
        let n: ArrayRef = Arc::new(Int64Array::from(rows.to_vec()));
        let batch = RecordBatch::try_from_iter([("n", n)]).unwrap();
        let files = self.write(&handle, [batch], &pool()).await;
        committed(self.provider.commit(&handle, files).await);
    }

    async fn write(
        &self,
        handle: &WriteHandle,
        batches: impl IntoIterator<Item = RecordBatch>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Vec<WrittenFile> {
        let mut writer = self.provider.writer(handle, pool).await.unwrap();
        for batch in batches {
            writer.write(batch).await.unwrap();
        }
        writer.finish().await.unwrap()
    }

    async fn source(&self, more: &[(&str, &str)]) -> Arc<dyn DataSource> {
        let metadata = serde_json::to_vec(&self.env.table()).unwrap();
        let path = "metadata.json".into();
        self.env.store.put(&path, metadata.into()).await.unwrap();
        let storage = Arc::new(StorageRegistry::new());
        storage.register_store("s3://lake", self.env.store.clone());
        let location = [("metadata_location", "s3://lake/metadata.json")];
        let properties = location.iter().chain(more);
        let properties: HashMap<_, _> = properties
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        create_data_source(&storage, &TableReference::table("t"), &properties)
            .await
            .unwrap()
    }

    async fn rows(&self) -> Vec<String> {
        scan_rows(&self.source(&[]).await, ScanContext::default()).await
    }

    /// Finds the rows `n` in the table as it is now.
    async fn find(&self, rows: &[i64]) -> Result<Found, ConnectorError> {
        let source = self.source(&[(ROW_IDS_PROPERTY, "true")]).await;
        let mut batches = Vec::new();
        for n in rows {
            let filter = eq(0, ScalarValue::Int64(*n));
            let scan = ScanContext::default()
                .with_projection(vec![1, 2, 3])
                .with_filters(vec![filter]);
            for p in 0..source.partition_count() {
                let stream = source.scan(&scan, p).await.unwrap();
                batches.extend(collect_stream(stream).await.unwrap());
            }
        }
        Ok(Found {
            handle: self.begin_delete().await?,
            batches,
        })
    }

    async fn begin_delete(&self) -> Result<WriteHandle, ConnectorError> {
        let snapshot = &self.env.table()["current-snapshot-id"];
        self.begin_delete_of(snapshot).await
    }

    async fn begin_delete_of(&self, snapshot: &Value) -> Result<WriteHandle, ConnectorError> {
        let snapshot = snapshot.as_i64();
        let planned = snapshot.map(|id| ("snapshot_id".to_owned(), id.to_string()));
        let table = TableReference {
            schema: Some("s".into()),
            ..TableReference::table("t")
        };
        let planned = planned.into_iter().collect();
        let handle = self
            .provider
            .begin_delete(QueryId::new(), &table, &planned)
            .await?;
        // It goes to other nodes as JSON.
        Ok(serde_json::from_str(&serde_json::to_string(&handle).unwrap()).unwrap())
    }

    /// Finds the rows `n`, to add 100 to each.
    async fn find_to_update(&self, rows: &[i64]) -> Found {
        let found = self.find(rows).await.unwrap();
        let updated = found.batches.into_iter().zip(rows).map(|(ids, n)| {
            let new: ArrayRef = Arc::new(Int64Array::from(vec![n + 100]));
            let mut columns = vec![("n".to_owned(), new)];
            let fields = ids.schema();
            let names = fields.fields().iter().map(|f| f.name().clone());
            columns.extend(names.zip(ids.columns().iter().cloned()));
            RecordBatch::try_from_iter(columns).unwrap()
        });
        Found {
            batches: updated.collect(),
            handle: self.begin_update().await.unwrap(),
        }
    }

    async fn begin_update(&self) -> Result<WriteHandle, ConnectorError> {
        let snapshot = self.env.table()["current-snapshot-id"].clone();
        let planned = HashMap::from([("snapshot_id".to_owned(), snapshot.to_string())]);
        let table = TableReference {
            schema: Some("s".into()),
            ..TableReference::table("t")
        };
        self.provider
            .begin_update(QueryId::new(), &table, &planned)
            .await
    }

    async fn apply(&self, found: Found) -> CommitOutcome {
        let files = self.write(&found.handle, found.batches, &pool()).await;
        self.provider.commit(&found.handle, files).await
    }

    fn summary(&self) -> Value {
        self.env.snapshots().last().unwrap()["summary"].clone()
    }

    /// A commit of another engine that leaves the manifests `kept`.
    async fn keep_manifests(&self, kept: impl Fn(usize) -> bool) {
        let snapshot = self.env.snapshots().last().unwrap().clone();
        let entries = self.env.list(&snapshot).await;
        let entries = entries.into_iter().enumerate();
        let entries: Vec<_> = entries.filter(|(i, _)| kept(*i)).map(|(_, e)| e).collect();
        let list = crate::manifest_writer::ManifestListInfo {
            snapshot_id: 99,
            parent_snapshot_id: None,
            sequence_number: 50,
        };
        let bytes = crate::manifest_writer::write_manifest_list(&list, &entries).unwrap();
        self.env
            .store
            .put(&"kept.avro".into(), bytes.into())
            .await
            .unwrap();
        let mut snapshots = self.env.snapshots();
        snapshots.push(json!({
            "snapshot-id": 99, "sequence-number": 50, "timestamp-ms": 1,
            "manifest-list": "s3://lake/kept.avro", "summary": {"operation": "overwrite"}
        }));
        self.env.set("snapshots", snapshots.into());
        self.env.set("current-snapshot-id", 99.into());
        self.env.set("last-sequence-number", 50.into());
    }
}

/// Rows that are about to be changed.
struct Found {
    handle: WriteHandle,
    batches: Vec<RecordBatch>,
}

#[track_caller]
fn committed(outcome: CommitOutcome) {
    assert!(matches!(outcome, CommitOutcome::Committed), "{outcome:?}");
}

#[track_caller]
fn lost(outcome: CommitOutcome, reason: &str) {
    match outcome {
        CommitOutcome::NotCommitted(ConnectorError::WriteConflict(why)) => {
            assert!(why.contains(reason), "{why}");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn deleted_rows_are_gone_after_the_commit() {
    let lake = Lake::new(&[&[1, 2, 3], &[4, 5]]).await;
    let found = lake.find(&[1, 3, 5]).await.unwrap();
    let files = lake.write(&found.handle, found.batches, &pool()).await;
    // One for each data file, which counts as a statement's rows.
    assert_eq!(files.len(), 2);
    assert_eq!(files.iter().map(|f| f.rows).sum::<u64>(), 3);
    assert_eq!(lake.rows().await, ["1", "2", "3", "4", "5"]);
    committed(lake.provider.commit(&found.handle, files).await);
    assert_eq!(lake.rows().await, ["2", "4"]);

    let summary = lake.summary();
    for (key, value) in [
        ("operation", "delete"),
        ("added-delete-files", "2"),
        ("added-position-delete-files", "2"),
        ("added-position-deletes", "3"),
        ("total-delete-files", "2"),
        ("total-position-deletes", "3"),
        ("total-equality-deletes", "0"),
        ("total-data-files", "2"),
        ("total-records", "5"),
    ] {
        assert_eq!(summary[key], value, "{key}");
    }
    assert_eq!(summary.get("added-data-files"), None);

    // Rows are found at their place in the file, whatever is deleted there.
    let found = lake.find(&[2]).await.unwrap();
    committed(lake.apply(found).await);
    assert_eq!(lake.rows().await, ["4"]);
    assert_eq!(lake.summary()["total-position-deletes"], "4");
    // And rows added later are not deleted.
    lake.insert(&[1, 2]).await;
    assert_eq!(lake.rows().await, ["1", "2", "4"]);
}

#[tokio::test]
async fn deletes_at_the_same_time_add_up() {
    let lake = Lake::new(&[&[1, 2, 3, 4]]).await;
    let first = lake.find(&[1, 2]).await.unwrap();
    let second = lake.find(&[2, 3]).await.unwrap();
    committed(lake.apply(first).await);
    committed(lake.apply(second).await);
    assert_eq!(lake.rows().await, ["4"]);
}

#[tokio::test]
async fn a_commit_that_changes_nothing_is_built_upon() {
    let lake = Lake::new(&[&[1, 2]]).await;
    let found = lake.find(&[1]).await.unwrap();
    lake.env.fail([Fault::Overtaken]);
    committed(lake.apply(found).await);
    assert_eq!(lake.rows().await, ["2"]);
}

/// The statement would have deleted them, or not, had it come second.
#[tokio::test]
async fn rows_added_meanwhile_are_a_conflict_if_serializable() {
    let lake = Lake::new(&[&[1, 2]]).await;
    let before = lake.find(&[1]).await.unwrap();
    lake.insert(&[1]).await;
    lost(lake.apply(before).await, "has added rows");
    assert_eq!(lake.rows().await, ["1", "1", "2"]);

    let isolation = json!({"write.delete.isolation-level": "snapshot"});
    lake.env.set("properties", isolation);
    let before = lake.find(&[1]).await.unwrap();
    lake.insert(&[1]).await;
    committed(lake.apply(before).await);
    assert_eq!(lake.rows().await, ["1", "2"]);
}

/// The deleted positions would be those of no file: the rows might be in
/// another one now.
#[tokio::test]
async fn a_data_file_that_is_gone_is_a_conflict() {
    let lake = Lake::new(&[&[1, 2], &[3, 4]]).await;
    let isolation = json!({"write.delete.isolation-level": "snapshot"});
    lake.env.set("properties", isolation);
    let of_first = lake.find(&[1]).await.unwrap();
    let of_second = lake.find(&[3]).await.unwrap();
    // The newest manifest comes first.
    lake.keep_manifests(|i| i == 0).await;
    lost(
        lake.apply(of_first).await,
        "removed or rewritten the data file",
    );
    committed(lake.apply(of_second).await);
    assert_eq!(lake.rows().await, ["4"]);
}

#[tokio::test]
async fn deleted_rows_that_are_back_are_a_conflict() {
    let lake = Lake::new(&[&[1, 2, 3]]).await;
    let found = lake.find(&[1]).await.unwrap();
    committed(lake.apply(found).await);
    let found = lake.find(&[2]).await.unwrap();
    lake.keep_manifests(|i| i == 1).await;
    lost(lake.apply(found).await, "has removed delete files");
    assert_eq!(lake.rows().await, ["1", "2", "3"]);
}

#[tokio::test]
async fn a_delete_needs_the_snapshot_it_was_planned_for() {
    let lake = Lake::new(&[&[1, 2]]).await;
    match lake.begin_delete_of(&json!(5)).await {
        Err(ConnectorError::WriteConflict(why)) => assert!(why.contains("has expired"), "{why}"),
        other => panic!("{other:?}"),
    }
    // The history may go while the statement runs.
    let found = lake.find(&[1]).await.unwrap();
    lake.insert(&[3]).await;
    let isolation = json!({"write.delete.isolation-level": "snapshot"});
    lake.env.set("properties", isolation);
    let last = lake.env.snapshots().pop().unwrap();
    lake.env.set("snapshots", json!([last]));
    lost(lake.apply(found).await, "has added rows");
}

#[tokio::test]
async fn an_empty_table_has_nothing_to_delete() {
    let lake = Lake::new(&[]).await;
    let found = lake.find(&[1]).await.unwrap();
    assert!(found.batches.is_empty());
    lake.insert(&[1]).await;
    committed(lake.apply(found).await);
    assert_eq!(lake.env.snapshots().len(), 1);
}

#[tokio::test]
async fn a_table_that_takes_no_position_deletes_is_refused() {
    let orc = json!({"write.format.default": "orc"});
    let orc_deletes = json!({"write.delete.format.default": "orc"});
    for (field, value, reason) in [
        ("format-version", json!(1), "format version is 1"),
        ("format-version", json!(3), "format version is 3"),
        ("properties", orc, "write.format.default is 'orc'"),
        (
            "properties",
            orc_deletes,
            "write.delete.format.default is 'orc'",
        ),
    ] {
        let lake = Lake::new(&[]).await;
        lake.env.set(field, value);
        let e = lake.begin_delete().await.unwrap_err().to_string();
        assert!(e.contains(reason), "{e}");
    }
}

/// Columns that Arneb cannot write are not written by a delete.
#[tokio::test]
async fn a_column_of_any_type_does_not_stand_in_the_way() {
    let lake = Lake::new(&[&[1, 2]]).await;
    let fields = json!([
        {"id": 1, "name": "n", "required": false, "type": "long"},
        {"id": 2, "name": "at", "required": false, "type": "time"},
    ]);
    let schemas = json!([{"type": "struct", "schema-id": 0, "fields": fields}]);
    lake.env.set("schemas", schemas);
    begin(&lake.provider, &[]).await.unwrap_err();
    lake.begin_delete().await.unwrap();
}

/// A file that was written with an older partition spec, whose source column
/// the table no longer has.
#[tokio::test]
async fn a_delete_file_has_the_partition_of_its_data_file() {
    let lake = Lake::new(&[]).await;
    let fields = json!([
        {"id": 1, "name": "n", "required": false, "type": "long"},
        {"id": 2, "name": "old", "required": false, "type": "long"},
    ]);
    let schema =
        |id: i64, fields: Value| json!({"type": "struct", "schema-id": id, "fields": fields});
    let partition =
        json!({"source-id": 2, "field-id": 1000, "name": "old", "transform": "identity"});
    lake.env.set("schemas", json!([schema(0, fields.clone())]));
    lake.env.set(
        "partition-specs",
        json!([{"spec-id": 0, "fields": [partition]}]),
    );

    let handle = begin(&lake.provider, &[]).await.unwrap();
    let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
    let old: ArrayRef = Arc::new(Int64Array::from(vec![7, 7, 8, 8]));
    let batch = RecordBatch::try_from_iter([("n", n), ("old", old)]).unwrap();
    let files = lake.write(&handle, [batch], &pool()).await;
    committed(lake.provider.commit(&handle, files).await);

    lake.env.set(
        "schemas",
        json!([schema(0, fields.clone()), schema(1, json!([fields[0]]))]),
    );
    lake.env.set("current-schema-id", 1.into());
    lake.env.set(
        "partition-specs",
        json!([{"spec-id": 0, "fields": [partition]}, {"spec-id": 1, "fields": []}]),
    );
    lake.env.set("default-spec-id", 1.into());
    lake.insert(&[5, 6]).await;

    let found = lake.find(&[1, 4, 5]).await.unwrap();
    committed(lake.apply(found).await);
    assert_eq!(lake.rows().await, ["2", "3", "6"]);
    let entries = lake.env.list(lake.env.snapshots().last().unwrap()).await;
    let specs: Vec<_> = entries[..2].iter().map(|e| e.partition_spec_id).collect();
    assert_eq!(specs, [0, 1]);
    assert_eq!(lake.summary()["changed-partition-count"], "3");
}

/// Short of memory it writes what it has, and no delete is lost.
#[tokio::test]
async fn deletes_are_written_early_when_memory_is_short() {
    let lake = Lake::new(&[&[1]]).await;
    let handle = lake.begin_delete().await.unwrap();
    let batch = |from: i64| {
        let text = |v: &str| Arc::new(StringArray::from(vec![v; 8192])) as ArrayRef;
        // Every other row: no runs.
        let positions = Int64Array::from_iter_values((0..8192).map(|i| (from + i) * 2));
        let columns = [
            ("$path", text("s3://lake/t/data/x.parquet")),
            ("$pos", Arc::new(positions) as ArrayRef),
            ("$partition", text(r#"{"spec_id":0,"values":[]}"#)),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    };
    let limited: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
    let batches = || (0..600).map(|i| batch(i * 8192));
    let files = lake.write(&handle, batches(), &limited).await;
    assert!(files.len() > 1 && files.len() < 20, "{}", files.len());
    assert_eq!(files.iter().map(|f| f.rows).sum::<u64>(), 600 * 8192);
    assert_eq!(limited.reserved(), 0);
    let files = lake.write(&handle, batches().take(50), &pool()).await;
    assert_eq!(files.len(), 1);
}

#[tokio::test]
async fn updated_rows_take_the_place_of_the_old_ones() {
    let lake = Lake::new(&[&[1, 2, 3], &[4, 5]]).await;
    let found = lake.find_to_update(&[1, 4, 5]).await;
    let files = lake.write(&found.handle, found.batches, &pool()).await;
    // Each row counts once.
    assert_eq!(files.iter().map(|f| f.rows).sum::<u64>(), 3);
    committed(lake.provider.commit(&found.handle, files).await);
    assert_eq!(lake.rows().await, ["101", "104", "105", "2", "3"]);
    assert_eq!(lake.env.snapshots().len(), 3);
    let summary = lake.summary();
    for (key, value) in [
        ("operation", "overwrite"),
        ("added-data-files", "1"),
        ("added-records", "3"),
        ("added-delete-files", "2"),
        ("added-position-deletes", "3"),
        ("total-data-files", "3"),
    ] {
        assert_eq!(summary[key], value, "{key}");
    }
    // The new rows can be changed like any.
    let found = lake.find_to_update(&[104]).await;
    committed(lake.apply(found).await);
    assert_eq!(lake.rows().await, ["101", "105", "2", "204", "3"]);
}

/// Otherwise a deleted row comes back, or a row is there twice.
#[tokio::test]
async fn an_update_of_rows_changed_meanwhile_is_a_conflict() {
    let isolation = json!({"write.update.isolation-level": "snapshot"});
    for update in [false, true] {
        let lake = Lake::new(&[&[1, 2], &[3, 4]]).await;
        lake.env.set("properties", isolation.clone());
        let of_first = lake.find_to_update(&[1]).await;
        let of_second = lake.find_to_update(&[3]).await;
        let first = match update {
            true => lake.find_to_update(&[1]).await,
            false => lake.find(&[1]).await.unwrap(),
        };
        committed(lake.apply(first).await);
        lost(lake.apply(of_first).await, "deleted or changed rows");
        // Rows of another file are not concerned.
        committed(lake.apply(of_second).await);
        let rows = lake.rows().await;
        assert_eq!(rows[rows.len() - 2..], ["2", "4"]);
        assert_eq!(rows.len(), 3 + usize::from(update));
    }
}

#[tokio::test]
async fn an_update_has_its_own_isolation_level() {
    let lake = Lake::new(&[&[1, 2]]).await;
    let of_deletes = json!({"write.delete.isolation-level": "snapshot"});
    lake.env.set("properties", of_deletes);
    let found = lake.find_to_update(&[1]).await;
    lake.insert(&[3]).await;
    lost(lake.apply(found).await, "has added rows");
}

#[tokio::test]
async fn an_update_needs_columns_that_arneb_can_write() {
    let lake = Lake::new(&[&[1, 2]]).await;
    let fields = json!([
        {"id": 1, "name": "n", "required": false, "type": "long"},
        {"id": 2, "name": "at", "required": false, "type": "time"},
    ]);
    let schemas = json!([{"type": "struct", "schema-id": 0, "fields": fields}]);
    lake.env.set("schemas", schemas);
    let e = lake.begin_update().await.unwrap_err().to_string();
    assert!(e.contains("column 'at'"), "{e}");
}

/// A row to merge: the one it is about, if any, and the new `n`.
type Merged = (Option<i64>, Option<i64>);

impl Lake {
    /// Finds the rows to merge in the table as it is now. A row without a new
    /// `n` is deleted.
    async fn find_to_merge(&self, rows: &[Merged]) -> Found {
        let mut batches = Vec::new();
        for (old, new) in rows {
            let n: ArrayRef = Arc::new(Int64Array::from(vec![*new]));
            let ids = match old {
                Some(old) => {
                    let found = self.find(&[*old]).await.unwrap().batches.remove(0);
                    found.columns().to_vec()
                }
                None => vec![
                    Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![None])),
                    Arc::new(StringArray::from(vec![None::<&str>])),
                ],
            };
            let written: ArrayRef = Arc::new(BooleanArray::from(vec![new.is_some()]));
            let columns = [vec![n], ids, vec![written]].concat();
            let names = ["n", "$path", "$pos", "$partition", "written"];
            batches.push(RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap());
        }
        let handle = self.begin_merge().await.unwrap();
        Found { handle, batches }
    }

    async fn begin_merge(&self) -> Result<WriteHandle, ConnectorError> {
        let snapshot = self.env.table()["current-snapshot-id"].as_i64();
        let snapshot = snapshot.filter(|id| *id >= 0);
        let planned = snapshot.map(|id| ("snapshot_id".to_owned(), id.to_string()));
        let table = TableReference {
            schema: Some("s".into()),
            ..TableReference::table("t")
        };
        self.provider
            .begin_merge(QueryId::new(), &table, &planned.into_iter().collect())
            .await
    }
}

#[tokio::test]
async fn merged_rows_are_added_replaced_and_deleted_at_once() {
    let lake = Lake::new(&[&[1, 2, 3], &[4, 5]]).await;
    let rows = [
        (Some(1), Some(101)),
        (Some(3), None),
        (Some(4), None),
        (None, Some(7)),
        (None, Some(8)),
    ];
    let found = lake.find_to_merge(&rows).await;
    let files = lake.write(&found.handle, found.batches, &pool()).await;
    assert_eq!(files.iter().map(|f| f.rows).sum::<u64>(), 5);
    committed(lake.provider.commit(&found.handle, files).await);
    assert_eq!(lake.rows().await, ["101", "2", "5", "7", "8"]);
    assert_eq!(lake.summary()["operation"], "overwrite");
    assert_eq!(lake.env.snapshots().len(), 3);
}

#[tokio::test]
async fn a_row_is_merged_once_at_most() {
    let lake = Lake::new(&[&[1, 2, 3]]).await;
    let several = |e: &ConnectorError| {
        let kind = DataErrorKind::MultipleMatches;
        matches!(e, ConnectorError::Data { kind: k, .. } if *k == kind)
    };
    // By one writer.
    let rows = [(Some(1), Some(101)), (Some(2), None), (Some(1), None)];
    let found = lake.find_to_merge(&rows).await;
    let pool = pool();
    let mut writer = lake.provider.writer(&found.handle, &pool).await.unwrap();
    let mut batches = found.batches.into_iter();
    writer.write(batches.next().unwrap()).await.unwrap();
    writer.write(batches.next().unwrap()).await.unwrap();
    let e = writer.write(batches.next().unwrap()).await.unwrap_err();
    assert!(several(&e), "{e}");
    writer.abort().await;

    // By two, which the commit finds out.
    for (second, once) in [(Some(1), false), (Some(3), true)] {
        let rows = [(Some(1), Some(101)), (second, None)];
        let mut found = lake.find_to_merge(&rows).await;
        let of_second = found.batches.split_off(1);
        let mut files = lake.write(&found.handle, found.batches, &pool).await;
        files.extend(lake.write(&found.handle, of_second, &pool).await);
        match lake.provider.commit(&found.handle, files).await {
            CommitOutcome::Committed => assert!(once),
            CommitOutcome::NotCommitted(e) => assert!(!once && several(&e), "{e}"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(lake.rows().await, ["101", "2"]);
}

/// Somebody else may have added the very rows that matched nothing.
#[tokio::test]
async fn a_merge_into_a_table_that_was_empty_is_a_conflict() {
    let lake = Lake::new(&[]).await;
    let (first, second) = (
        lake.find_to_merge(&[(None, Some(1))]).await,
        lake.find_to_merge(&[(None, Some(1))]).await,
    );
    committed(lake.apply(first).await);
    lost(lake.apply(second).await, "has added rows");
    assert_eq!(lake.rows().await, ["1"]);

    let rows = [(None, Some(2))];
    let found = lake.find_to_merge(&rows).await;
    lake.insert(&[2]).await;
    lost(lake.apply(found).await, "has added rows");

    let isolation = json!({"write.merge.isolation-level": "snapshot"});
    lake.env.set("properties", isolation);
    let found = lake.find_to_merge(&rows).await;
    lake.insert(&[3]).await;
    committed(lake.apply(found).await);
    assert_eq!(lake.rows().await, ["1", "2", "2", "3"]);
}

#[tokio::test]
async fn a_merge_checks_the_nulls_of_new_rows_only() {
    let lake = Lake::new(&[&[1, 2]]).await;
    let schema = json!([{"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "n", "required": true, "type": "long"}
    ]}]);
    lake.env.set("schemas", schema);
    let mut found = lake.find_to_merge(&[(Some(1), None)]).await;
    let mut columns = found.batches[0].columns().to_vec();
    columns[4] = Arc::new(BooleanArray::from(vec![true]));
    let null = RecordBatch::try_new(found.batches[0].schema(), columns).unwrap();
    let mut writer = lake.provider.writer(&found.handle, &pool()).await.unwrap();
    let e = writer.write(null).await.unwrap_err();
    assert!(e.to_string().contains("violates not-null"), "{e}");
    found.batches.truncate(1);
    committed(lake.apply(found).await);
    assert_eq!(lake.rows().await, ["2"]);
}
