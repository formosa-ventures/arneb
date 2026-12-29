//! End-to-end scan tests over an in-memory object store: metadata JSON →
//! manifest list → manifest → Parquet data files, exercised through the
//! connector factory exactly as the engine calls it.

use std::collections::HashMap;
use std::sync::Arc;

use apache_avro::types::Value;
use arrow::array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;

use arneb_catalog::TableProvider;
use arneb_common::stream::collect_stream;
use arneb_common::types::{ScalarValue, TableReference};
use arneb_connectors::storage::StorageRegistry;
use arneb_execution::{DataSource, ScanContext};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;

use crate::catalog::{IcebergTableProvider, SNAPSHOT_ID_PROP};
use crate::datasource::create_data_source;
use crate::manifest::fixtures::*;

const BASE: &str = "s3://warehouse/db/t";

/// Current schema: `id long` (files store it as `int` — promotion),
/// `name string` (files call it `old_name` — rename), `region long`,
/// `note string` (added later — absent in files).
fn metadata_json(manifest_list: Option<&str>) -> String {
    let snapshot = match manifest_list {
        Some(ml) => format!(
            r#""current-snapshot-id": 7,
               "snapshots": [{{"snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 1,
                 "manifest-list": "{ml}",
                 "summary": {{"operation": "append", "total-records": "6", "total-files-size": "2048"}}}}]"#
        ),
        None => r#""current-snapshot-id": null, "snapshots": []"#.to_string(),
    };
    format!(
        r#"{{
      "format-version": 2,
      "table-uuid": "00000000-0000-0000-0000-000000000001",
      "location": "{BASE}",
      "last-sequence-number": 1, "last-updated-ms": 1, "last-column-id": 4,
      "current-schema-id": 1,
      "schemas": [{{"type": "struct", "schema-id": 1, "fields": [
        {{"id": 1, "name": "id", "required": false, "type": "long"}},
        {{"id": 2, "name": "name", "required": false, "type": "string"}},
        {{"id": 3, "name": "region", "required": false, "type": "long"}},
        {{"id": 4, "name": "note", "required": false, "type": "string"}}
      ]}}],
      "default-spec-id": 0,
      "partition-specs": [{{"spec-id": 0, "fields": []}}],
      "last-partition-id": 999,
      "properties": {{}},
      {snapshot}
    }}"#
    )
}

pub(crate) fn field(name: &str, dt: ArrowDataType, id: i32) -> Field {
    Field::new(name, dt, true).with_metadata(HashMap::from([(
        "PARQUET:field_id".to_string(),
        id.to_string(),
    )]))
}

/// A data file whose physical layout differs from the table schema.
/// `rewritten = false`: an old file — `id` stored as `int` (before the
/// `int -> long` promotion). `rewritten = true`: a newer file — `id` stored
/// as `long` and the columns physically reversed. Both use the old column
/// name `old_name` for field 2.
fn data_file(ids: Vec<i64>, names: Vec<&str>, region: i64, rewritten: bool) -> Vec<u8> {
    let n = ids.len();
    let id_col: (Field, arrow::array::ArrayRef) = if rewritten {
        (
            field("id", ArrowDataType::Int64, 1),
            Arc::new(Int64Array::from(ids)),
        )
    } else {
        (
            field("id", ArrowDataType::Int32, 1),
            Arc::new(Int32Array::from(
                ids.into_iter().map(|v| v as i32).collect::<Vec<_>>(),
            )),
        )
    };
    let name_col: (Field, arrow::array::ArrayRef) = (
        field("old_name", ArrowDataType::Utf8, 2),
        Arc::new(StringArray::from(names)),
    );
    let region_col: (Field, arrow::array::ArrayRef) = (
        field("region", ArrowDataType::Int64, 3),
        Arc::new(Int64Array::from(vec![region; n])),
    );
    let mut cols = vec![id_col, name_col, region_col];
    if rewritten {
        cols.reverse();
    }
    let schema = Arc::new(Schema::new(
        cols.iter().map(|(f, _)| f.clone()).collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), cols.into_iter().map(|(_, a)| a).collect()).unwrap();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    buf
}

struct Fixture {
    storage: Arc<StorageRegistry>,
    store: Arc<dyn ObjectStore>,
}

impl Fixture {
    /// Stores `bytes` under the key `uri` names, literally, as S3 does.
    async fn put(&self, uri: &str, bytes: Vec<u8>) {
        let path = uri.strip_prefix("s3://warehouse/").unwrap();
        self.store
            .put(&ObjectPath::parse(path).unwrap(), PutPayload::from(bytes))
            .await
            .unwrap();
    }

    /// Table with two live files (region 1 and 2) plus a tombstoned file
    /// that does not exist in storage (reading it would fail the test).
    async fn new() -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let storage = Arc::new(StorageRegistry::new());
        storage.register_store("s3://warehouse", store.clone());
        let f = Fixture { storage, store };

        let a = format!("{BASE}/data/region=1/a.parquet");
        let b = format!("{BASE}/data/region=2/b.parquet");
        f.put(&a, data_file(vec![1, 2, 3], vec!["a", "b", "c"], 1, false))
            .await;
        f.put(
            &b,
            data_file(vec![10, 11, 12], vec!["x", "y", "z"], 2, true),
        )
        .await;

        let manifest = manifest_bytes(&[
            Entry {
                status: 1,
                content: 0,
                path: &a,
            },
            Entry {
                status: 0,
                content: 0,
                path: &b,
            },
            Entry {
                status: 2,
                content: 0,
                path: "s3://warehouse/db/t/data/gone.parquet",
            },
        ]);
        let m_path = format!("{BASE}/metadata/m0.avro");
        f.put(&m_path, manifest).await;

        let list_rows = vec![manifest_list_row(&m_path, 0, 1, 1)];
        let ml_path = format!("{BASE}/metadata/snap-7.avro");
        f.put(&ml_path, avro_file(MANIFEST_LIST_SCHEMA, list_rows))
            .await;
        f.put(
            &format!("{BASE}/metadata/00001.metadata.json"),
            metadata_json(Some(&ml_path)).into_bytes(),
        )
        .await;
        f.put(
            &format!("{BASE}/metadata/00000.metadata.json"),
            metadata_json(None).into_bytes(),
        )
        .await;
        f
    }

    async fn provider(&self, metadata_file: &str) -> IcebergTableProvider {
        let params = HashMap::from([
            ("table_type".to_string(), "ICEBERG".to_string()),
            (
                "metadata_location".to_string(),
                format!("{BASE}/metadata/{metadata_file}"),
            ),
        ]);
        IcebergTableProvider::resolve(&self.storage, "db.t", &params)
            .await
            .unwrap()
    }

    async fn source(&self, metadata_file: &str) -> Result<Arc<dyn DataSource>, String> {
        let p = self.provider(metadata_file).await;
        create_data_source(&self.storage, &TableReference::table("t"), &p.properties())
            .await
            .map_err(|e| e.to_string())
    }
}

/// Scan every partition and return rows as display strings, sorted.
pub(crate) async fn scan_rows(ds: &Arc<dyn DataSource>, ctx: ScanContext) -> Vec<String> {
    let mut rows = Vec::new();
    for p in 0..ds.partition_count() {
        let batches = collect_stream(ds.scan(&ctx, p).await.unwrap())
            .await
            .unwrap();
        for b in batches {
            for r in 0..b.num_rows() {
                let cells: Vec<String> = b
                    .columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(r) {
                            "NULL".to_string()
                        } else {
                            arrow::util::display::array_value_to_string(c, r).unwrap()
                        }
                    })
                    .collect();
                rows.push(cells.join("|"));
            }
        }
    }
    rows.sort();
    rows
}

fn col(index: usize) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: String::new(),
        span: None,
    }
}

pub(crate) fn eq(index: usize, value: ScalarValue) -> PlanExpr {
    PlanExpr::BinaryOp {
        left: Box::new(col(index)),
        op: BinaryOp::Eq,
        right: Box::new(PlanExpr::Literal { value, span: None }),
        span: None,
    }
}

#[tokio::test]
async fn provider_exposes_current_schema_snapshot_and_stats() {
    let f = Fixture::new().await;
    let p = f.provider("00001.metadata.json").await;
    let names: Vec<_> = p.schema().into_iter().map(|c| c.name).collect();
    assert_eq!(names, ["id", "name", "region", "note"]);
    assert_eq!(
        p.properties().get(SNAPSHOT_ID_PROP).map(String::as_str),
        Some("7")
    );
    let stats = p.statistics().unwrap();
    assert_eq!(stats.row_count, Some(6));
    assert_eq!(stats.size_bytes, Some(2048));
}

#[tokio::test]
async fn full_scan_resolves_columns_by_field_id() {
    let f = Fixture::new().await;
    let ds = f.source("00001.metadata.json").await.unwrap();
    // `id` is promoted int→long, `name` is read from `old_name`, file b
    // has reversed column order, `note` is null-filled; the tombstoned
    // file is never opened.
    assert_eq!(
        ds.schema()[0].data_type,
        arneb_common::types::DataType::Int64
    );
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        [
            "10|x|2|NULL",
            "11|y|2|NULL",
            "12|z|2|NULL",
            "1|a|1|NULL",
            "2|b|1|NULL",
            "3|c|1|NULL",
        ]
    );
}

/// Iceberg writers escape a partition value in the directory name
/// (`\u{53f0}\u{5317}` is `%E5%8F%B0%E5%8C%97`, `a/b` is `a%2Fb`), and the
/// manifest gives the file's path with the `%` that is in the key.
#[tokio::test]
async fn a_file_in_an_escaped_partition_directory_is_read() {
    let f = Fixture::new().await;
    let a = format!("{BASE}/data/city=%E5%8F%B0%E5%8C%97/a.parquet");
    let b = format!("{BASE}/data/city=a%2Fb+c/b.parquet");
    f.put(&a, data_file(vec![1], vec!["a"], 1, false)).await;
    f.put(&b, data_file(vec![2], vec!["b"], 2, true)).await;
    let entry = |path| Entry {
        status: 1,
        content: 0,
        path,
    };
    f.put(
        &format!("{BASE}/metadata/m0.avro"),
        manifest_bytes(&[entry(a.as_str()), entry(b.as_str())]),
    )
    .await;
    let ds = f.source("00001.metadata.json").await.unwrap();
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        ["1|a|1|NULL", "2|b|2|NULL"]
    );
}

#[tokio::test]
async fn projection_in_requested_order() {
    let f = Fixture::new().await;
    let ds = f.source("00001.metadata.json").await.unwrap();
    let rows = scan_rows(&ds, ScanContext::default().with_projection(vec![3, 1])).await;
    assert_eq!(
        rows,
        ["NULL|a", "NULL|b", "NULL|c", "NULL|x", "NULL|y", "NULL|z"]
    );
    // Only the null-filled column: row counts must survive.
    let rows = scan_rows(&ds, ScanContext::default().with_projection(vec![3])).await;
    assert_eq!(rows.len(), 6);
}

#[tokio::test]
async fn row_filter_pushdown_uses_file_column_index() {
    let f = Fixture::new().await;
    let ds = f.source("00001.metadata.json").await.unwrap();
    // id = 11: file b stores `id` as its *last* physical column, so the
    // pushed Parquet predicate must follow the field ID, not table
    // position 0. File a stores `id` as `int`, so the predicate is not
    // pushed into it (physical type differs) and all its rows come back;
    // the engine's FilterExec above the scan does the rest.
    let rows = scan_rows(
        &ds,
        ScanContext::default().with_filters(vec![eq(0, ScalarValue::Int64(11))]),
    )
    .await;
    assert_eq!(
        rows,
        ["11|y|2|NULL", "1|a|1|NULL", "2|b|1|NULL", "3|c|1|NULL"]
    );
}

#[tokio::test]
async fn mismatched_literal_type_is_not_pushed() {
    let f = Fixture::new().await;
    let ds = f.source("00001.metadata.json").await.unwrap();
    // An Int32 literal against a long column must not reach the Parquet
    // comparison kernel (which would fail on Int64 vs Int32); the scan
    // still succeeds and returns a superset.
    let rows = scan_rows(
        &ds,
        ScanContext::default().with_filters(vec![eq(2, ScalarValue::Int32(2))]),
    )
    .await;
    assert_eq!(rows.len(), 6);
}

#[tokio::test]
async fn empty_table_scans_no_rows() {
    let f = Fixture::new().await;
    let p = f.provider("00000.metadata.json").await;
    assert!(!p.properties().contains_key(SNAPSHOT_ID_PROP));
    assert_eq!(p.statistics().unwrap().row_count, Some(0));
    let ds = f.source("00000.metadata.json").await.unwrap();
    assert!(scan_rows(&ds, ScanContext::default()).await.is_empty());
}

/// The manifest list numbers the files, so what it says has to hold.
#[tokio::test]
async fn a_manifest_with_another_number_of_files_is_an_error() {
    let f = Fixture::new().await;
    let entry = Entry {
        status: 0,
        content: 0,
        path: "s3://warehouse/db/t/data/a.parquet",
    };
    let m0 = format!("{BASE}/metadata/m0.avro");
    f.put(&m0, manifest_bytes(&[entry])).await;
    let ds = f.source("00001.metadata.json").await.unwrap();
    let error = ds.scan(&ScanContext::default(), 0).await.err().unwrap();
    let error = error.to_string();
    assert!(error.contains("has 1 live files"), "{error}");
}

/// Format v1 may leave the counts out of the manifest list.
#[tokio::test]
async fn files_are_counted_when_the_manifest_list_does_not() {
    let f = Fixture::new().await;
    let schema = r#"{"type": "record", "name": "manifest_file", "fields": [
        {"name": "manifest_path", "type": "string"},
        {"name": "manifest_length", "type": "long"},
        {"name": "partition_spec_id", "type": "int"}]}"#;
    let row = |path: String| {
        Value::Record(vec![
            ("manifest_path".into(), Value::String(path)),
            ("manifest_length".into(), Value::Long(1)),
            ("partition_spec_id".into(), Value::Int(0)),
        ])
    };
    // The first and the last one have no live file.
    let gone = Entry {
        status: 2,
        content: 0,
        path: "s3://warehouse/db/t/data/gone.parquet",
    };
    let m1 = format!("{BASE}/metadata/m1.avro");
    f.put(&m1, manifest_bytes(&[gone])).await;
    let m0 = format!("{BASE}/metadata/m0.avro");
    let rows = [&m1, &m0, &m1].map(|m| row(m.clone())).to_vec();
    let list = format!("{BASE}/metadata/snap-7.avro");
    f.put(&list, avro_file(schema, rows)).await;
    let ds = f.source("00001.metadata.json").await.unwrap();
    assert_eq!(scan_rows(&ds, ScanContext::default()).await.len(), 6);
}

/// The table as `metadata_json` has it, made by the second of its snapshots.
/// The first one, 6, has file `a` only and the columns of that time; it was
/// current until 2 ms, and again from 4 ms to 5 ms (a rollback). The tag
/// `v1` points to it.
fn metadata_with_history(first: &str, second: &str) -> String {
    let mut md: serde_json::Value = serde_json::from_str(&metadata_json(Some(second))).unwrap();
    md["schemas"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!(
            {"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "int"},
                {"id": 2, "name": "old_name", "required": false, "type": "string"},
                {"id": 5, "name": "dropped", "required": false, "type": "string"}
            ]}
        ));
    let snapshots = md["snapshots"].as_array_mut().unwrap();
    snapshots[0]["schema-id"] = 1.into();
    snapshots.push(serde_json::json!({
        "snapshot-id": 6, "sequence-number": 1, "timestamp-ms": 1, "schema-id": 0,
        "manifest-list": first, "summary": {"operation": "append", "total-records": "3"}
    }));
    md["snapshot-log"] = serde_json::json!([
        {"timestamp-ms": 1, "snapshot-id": 6},
        {"timestamp-ms": 2, "snapshot-id": 7},
        {"timestamp-ms": 4, "snapshot-id": 6},
        {"timestamp-ms": 5, "snapshot-id": 5},
        {"timestamp-ms": 6, "snapshot-id": 6},
        {"timestamp-ms": 6, "snapshot-id": 7}
    ]);
    md["refs"] = serde_json::json!({
        "v1": {"snapshot-id": 6, "type": "tag"},
        "main": {"snapshot-id": 7, "type": "branch"}
    });
    md.to_string()
}

#[tokio::test]
async fn a_past_version_has_its_own_files_and_columns() {
    use arneb_catalog::TableVersion as V;

    let f = Fixture::new().await;
    let entries = manifest_bytes(&[Entry {
        status: 1,
        content: 0,
        path: &format!("{BASE}/data/region=1/a.parquet"),
    }]);
    let (manifest, list) = (
        format!("{BASE}/metadata/first.avro"),
        format!("{BASE}/metadata/snap-6.avro"),
    );
    f.put(&manifest, entries).await;
    let rows = vec![manifest_list_row(&manifest, 0, 1, 0)];
    f.put(&list, avro_file(MANIFEST_LIST_SCHEMA, rows)).await;
    let second = format!("{BASE}/metadata/snap-7.avro");
    let md = metadata_with_history(&list, &second);
    f.put(&format!("{BASE}/metadata/00002.metadata.json"), md.into())
        .await;
    let current = f.provider("00002.metadata.json").await;

    let read = async |version: V| -> Result<(Vec<String>, Vec<String>), String> {
        let table = current.at_version(&version).map_err(|e| e.to_string())?;
        let table = table.expect("Iceberg tables keep versions");
        let ds = create_data_source(&f.storage, &TableReference::table("t"), &table.properties())
            .await
            .map_err(|e| e.to_string())?;
        // The planned columns are the ones the scan has.
        assert_eq!(ds.schema(), table.schema());
        let names = table.schema().into_iter().map(|c| c.name).collect();
        Ok((names, scan_rows(&ds, ScanContext::default()).await))
    };

    let first = (
        vec!["id".into(), "old_name".into(), "dropped".into()],
        vec!["1|a|NULL".into(), "2|b|NULL".into(), "3|c|NULL".into()],
    );
    let micros = |ms: i64| V::Timestamp(ms * 1000);
    for version in [
        V::Id(6),
        V::Name("v1".into()),
        micros(1),
        V::Timestamp(1_999),
        micros(4),
    ] {
        assert_eq!(read(version.clone()).await.unwrap(), first, "{version}");
    }
    for version in [
        V::Id(7),
        V::Name("main".into()),
        micros(2),
        micros(6),
        micros(900),
    ] {
        let (names, rows) = read(version.clone()).await.unwrap();
        assert_eq!(names, ["id", "name", "region", "note"], "{version}");
        assert_eq!(rows.len(), 6, "{version}");
    }
    for (version, why) in [
        (V::Id(8), "no such snapshot"),
        (V::Name("V1".into()), "no tag or branch 'V1'"),
        (micros(0), "no snapshot from that time or earlier"),
        // Expired since.
        (micros(5), "snapshot 5 is no longer there"),
    ] {
        let error = read(version).await.unwrap_err();
        assert!(error.contains("db.t") && error.contains(why), "{error}");
    }
    let past = current.at_version(&V::Id(6)).unwrap().unwrap();
    assert_eq!(past.statistics().unwrap().row_count, Some(3));
}

/// Metadata without a snapshot log, refs or schema IDs (format v1).
#[tokio::test]
async fn metadata_without_history_still_has_its_snapshots() {
    use arneb_catalog::TableVersion as V;

    let f = Fixture::new().await;
    let current = f.provider("00001.metadata.json").await;
    for version in [V::Id(7), V::Name("main".into())] {
        let table = current.at_version(&version).unwrap().unwrap();
        assert_eq!(table.schema(), current.schema());
    }
    assert!(current.at_version(&V::Timestamp(i64::MAX)).is_err());
}
