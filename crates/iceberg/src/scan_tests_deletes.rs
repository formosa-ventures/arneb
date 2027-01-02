//! Row-level deletes, scanned through the connector factory over an
//! in-memory object store.
//!
//! The table has `id long` (files may store it as `int`), `name string`
//! (files call it `old_name`), `region long`, `note string` and `level int`,
//! which is 42 in files without it. Spec 0 does
//! not partition; spec 1 partitions by `region`.

use std::collections::HashMap;
use std::sync::Arc;

use apache_avro::types::Value;
use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::Schema;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

use arneb_catalog::ROW_IDS_PROPERTY;
use arneb_common::memory_pool::{GreedyMemoryPool, MemoryPool};
use arneb_common::types::{ScalarValue, TableReference};
use arneb_connectors::parquet_scan::SCAN_PARALLELISM_PROPERTY;
use arneb_connectors::storage::StorageRegistry;
use arneb_execution::{DataSource, ScanContext};

use crate::datasource::create_data_source;
use crate::deletion_vector::encode;
use crate::manifest::fixtures::{avro_file, MANIFEST_LIST_SCHEMA};
use crate::manifest::{DELETE_FILE_PATH_ID, DELETE_FILE_POS_ID};
use crate::scan_tests::{eq, field, scan_rows};

const BASE: &str = "s3://warehouse/db/t";

const MANIFEST_SCHEMA: &str = r#"{
  "type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int"},
    {"name": "sequence_number", "type": ["null", "long"], "default": null},
    {"name": "data_file", "type": {
      "type": "record", "name": "r2", "fields": [
        {"name": "content", "type": "int"},
        {"name": "file_path", "type": "string"},
        {"name": "file_format", "type": "string"},
        {"name": "file_size_in_bytes", "type": ["null", "long"]},
        {"name": "partition", "type": {"type": "record", "name": "r102", "fields": [
          {"name": "region", "type": ["null", "long"], "default": null}]}},
        {"name": "lower_bounds", "type": ["null", {"type": "array", "items": {
          "type": "record", "name": "k126_v127", "fields": [
            {"name": "key", "type": "int"}, {"name": "value", "type": "bytes"}]}}]},
        {"name": "upper_bounds", "type": ["null", {"type": "array", "items": "k126_v127"}]},
        {"name": "equality_ids", "type": ["null", {"type": "array", "items": "int"}]},
        {"name": "referenced_data_file", "type": ["null", "string"]},
        {"name": "record_count", "type": ["null", "long"]},
        {"name": "content_offset", "type": ["null", "long"]},
        {"name": "content_size_in_bytes", "type": ["null", "long"]}
      ]}}
  ]}"#;

/// `partitions` of a manifest list entry.
const PARTITIONS_FIELD: &str = r#"
  {"name": "partitions", "default": null, "type": ["null", {"type": "array", "items": {
    "type": "record", "name": "r508", "fields": [
      {"name": "contains_null", "type": "boolean"},
      {"name": "contains_nan", "type": ["null", "boolean"], "default": null},
      {"name": "lower_bound", "type": ["null", "bytes"], "default": null},
      {"name": "upper_bound", "type": ["null", "bytes"], "default": null}]}}]}"#;

/// A file of the table and how its manifest describes it.
#[derive(Clone, Default)]
pub(crate) struct File {
    /// 0 data, 1 position deletes, 2 equality deletes.
    pub(crate) content: i32,
    pub(crate) name: &'static str,
    pub(crate) sequence_number: i64,
    /// Partition of spec 1; `None` = written with spec 0.
    pub(crate) region: Option<i64>,
    pub(crate) equality_ids: Vec<i32>,
    pub(crate) referenced: Option<String>,
    /// Bounds of a position delete file's paths or a data file's `id`.
    pub(crate) bounds: Option<(Vec<u8>, Vec<u8>)>,
    pub(crate) format: Option<&'static str>,
    pub(crate) record_count: Option<i64>,
    /// Offset and length of a deletion vector.
    pub(crate) blob: Option<(i64, i64)>,
    /// `None`: the file does not exist, so reading it fails.
    pub(crate) bytes: Option<Vec<u8>>,
    /// The manifest list has a summary of the file's partition.
    pub(crate) summary: bool,
    /// The file's manifest does not exist, so reading it fails.
    pub(crate) no_manifest: bool,
}

pub(crate) fn uri(name: &str) -> String {
    format!("{BASE}/data/{name}")
}

fn parquet(columns: Vec<(&str, i32, ArrayRef)>) -> Vec<u8> {
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, id, a)| field(name, a.data_type().clone(), *id))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays = columns.into_iter().map(|(_, _, a)| a).collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10))
        .build();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, schema, Some(properties)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    buf
}

fn longs(v: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(v))
}

/// Rows `(id, name)`.
pub(crate) fn data(name: &'static str, sequence_number: i64, rows: &[(i64, Option<&str>)]) -> File {
    let names: StringArray = rows.iter().map(|(_, n)| *n).collect();
    File {
        name,
        sequence_number,
        bytes: Some(parquet(vec![
            ("id", 1, longs(rows.iter().map(|(id, _)| *id))),
            ("old_name", 2, Arc::new(names)),
        ])),
        ..Default::default()
    }
}

/// Deletes of `(data file, position)`.
pub(crate) fn positions(name: &'static str, sequence_number: i64, rows: &[(&str, i64)]) -> File {
    let paths = StringArray::from_iter_values(rows.iter().map(|(f, _)| uri(f)));
    File {
        content: 1,
        name,
        sequence_number,
        bytes: Some(parquet(vec![
            ("file_path", DELETE_FILE_PATH_ID, Arc::new(paths)),
            (
                "pos",
                DELETE_FILE_POS_ID,
                longs(rows.iter().map(|(_, p)| *p)),
            ),
        ])),
        ..Default::default()
    }
}

/// The deletion vector of `data_file`, in a Puffin file with other bytes
/// around it.
fn vector(name: &'static str, sequence_number: i64, data_file: &str, rows: &[u64]) -> File {
    let blob = encode(rows.iter().copied());
    File {
        content: 1,
        name,
        sequence_number,
        format: Some("PUFFIN"),
        referenced: Some(uri(data_file)),
        record_count: Some(rows.len() as i64),
        blob: Some((4, blob.len() as i64)),
        bytes: Some([b"PFA1", &blob[..], b"footer"].concat()),
        ..Default::default()
    }
}

fn equality(name: &'static str, sequence_number: i64, columns: Vec<(&str, i32, ArrayRef)>) -> File {
    File {
        content: 2,
        name,
        sequence_number,
        equality_ids: columns.iter().map(|(_, id, _)| *id).collect(),
        bytes: Some(parquet(columns)),
        ..Default::default()
    }
}

impl File {
    pub(crate) fn in_region(mut self, region: i64) -> Self {
        self.region = Some(region);
        self
    }

    fn partition_summary(&self) -> Value {
        let some = |v| Value::Union(1, Box::new(v));
        let none = || Value::Union(0, Box::new(Value::Null));
        if !self.summary {
            return none();
        }
        let field = self.region.map(|region| {
            let bound = || some(Value::Bytes(region.to_le_bytes().into()));
            Value::Record(vec![
                ("contains_null".into(), Value::Boolean(false)),
                ("contains_nan".into(), some(Value::Boolean(false))),
                ("lower_bound".into(), bound()),
                ("upper_bound".into(), bound()),
            ])
        });
        some(Value::Array(field.into_iter().collect()))
    }

    fn entry(&self) -> Value {
        let some = |v: Option<Value>| match v {
            Some(v) => Value::Union(1, Box::new(v)),
            None => Value::Union(0, Box::new(Value::Null)),
        };
        let bounded = if self.content == 1 {
            DELETE_FILE_PATH_ID
        } else {
            1
        };
        let bound = |b: Option<&Vec<u8>>| {
            some(b.map(|b| {
                Value::Array(vec![Value::Record(vec![
                    ("key".into(), Value::Int(bounded)),
                    ("value".into(), Value::Bytes(b.clone())),
                ])])
            }))
        };
        let ids = self.equality_ids.iter().map(|&i| Value::Int(i)).collect();
        Value::Record(vec![
            ("status".into(), Value::Int(1)),
            // Taken from the manifest.
            ("sequence_number".into(), some(None)),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(self.content)),
                    ("file_path".into(), Value::String(uri(self.name))),
                    (
                        "file_format".into(),
                        Value::String(self.format.unwrap_or("PARQUET").into()),
                    ),
                    (
                        "file_size_in_bytes".into(),
                        some(self.bytes.as_ref().map(|b| Value::Long(b.len() as i64))),
                    ),
                    (
                        "partition".into(),
                        Value::Record(vec![("region".into(), some(self.region.map(Value::Long)))]),
                    ),
                    (
                        "lower_bounds".into(),
                        bound(self.bounds.as_ref().map(|b| &b.0)),
                    ),
                    (
                        "upper_bounds".into(),
                        bound(self.bounds.as_ref().map(|b| &b.1)),
                    ),
                    (
                        "equality_ids".into(),
                        some((!self.equality_ids.is_empty()).then_some(Value::Array(ids))),
                    ),
                    (
                        "referenced_data_file".into(),
                        some(self.referenced.clone().map(Value::String)),
                    ),
                    (
                        "record_count".into(),
                        some(self.record_count.map(Value::Long)),
                    ),
                    (
                        "content_offset".into(),
                        some(self.blob.map(|b| Value::Long(b.0))),
                    ),
                    (
                        "content_size_in_bytes".into(),
                        some(self.blob.map(|b| Value::Long(b.1))),
                    ),
                ]),
            ),
        ])
    }
}

pub(crate) struct Table {
    store: Arc<dyn ObjectStore>,
    storage: Arc<StorageRegistry>,
}

impl Table {
    /// A table of `files`, each in a manifest of its own.
    pub(crate) async fn new(files: &[File]) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let storage = Arc::new(StorageRegistry::new());
        storage.register_store("s3://warehouse", store.clone());
        let table = Table { store, storage };
        let mut list = Vec::new();
        for (i, f) in files.iter().enumerate() {
            if let Some(bytes) = &f.bytes {
                table.put(&uri(f.name), bytes.clone()).await;
            }
            let manifest = format!("{BASE}/metadata/m{i}.avro");
            if !f.no_manifest {
                table
                    .put(&manifest, avro_file(MANIFEST_SCHEMA, vec![f.entry()]))
                    .await;
            }
            list.push(Value::Record(vec![
                ("manifest_path".into(), Value::String(manifest)),
                ("manifest_length".into(), Value::Long(1)),
                (
                    "partition_spec_id".into(),
                    Value::Int(f.region.is_some().into()),
                ),
                ("content".into(), Value::Int((f.content != 0).into())),
                ("sequence_number".into(), Value::Long(f.sequence_number)),
                ("min_sequence_number".into(), Value::Long(1)),
                ("added_snapshot_id".into(), Value::Long(7)),
                ("added_files_count".into(), Value::Int(1)),
                ("existing_files_count".into(), Value::Int(0)),
                ("deleted_files_count".into(), Value::Int(0)),
                ("partitions".into(), f.partition_summary()),
            ]));
        }
        let snapshot = format!("{BASE}/metadata/snap-7.avro");
        let schema = MANIFEST_LIST_SCHEMA.trim_end().strip_suffix("]}").unwrap();
        let schema = format!("{schema}, {PARTITIONS_FIELD}]}}");
        table.put(&snapshot, avro_file(&schema, list)).await;
        let metadata = format!(
            r#"{{"format-version": 2, "current-schema-id": 1, "schemas": [
                {{"schema-id": 0, "fields": [
                  {{"id": 1, "name": "id", "type": "int"}},
                  {{"id": 9, "name": "dropped", "type": "long"}}]}},
                {{"schema-id": 1, "fields": [
                  {{"id": 1, "name": "id", "type": "long"}},
                  {{"id": 2, "name": "name", "type": "string"}},
                  {{"id": 3, "name": "region", "type": "long"}},
                  {{"id": 4, "name": "note", "type": "string"}},
                  {{"id": 5, "name": "level", "required": true, "type": "int",
                    "initial-default": 42}}]}}],
              "partition-specs": [
                {{"spec-id": 0, "fields": [{{"name": "x", "transform": "void"}}]}},
                {{"spec-id": 1, "fields": [{{"name": "region", "source-id": 3, "transform": "identity"}}]}}],
              "current-snapshot-id": 7,
              "snapshots": [{{"snapshot-id": 7, "manifest-list": "{snapshot}"}}]}}"#
        );
        table
            .put(&format!("{BASE}/metadata/v1.json"), metadata.into_bytes())
            .await;
        table
    }

    fn path(uri: &str) -> ObjectPath {
        ObjectPath::parse(uri.strip_prefix("s3://warehouse/").unwrap()).unwrap()
    }

    async fn put(&self, uri: &str, bytes: Vec<u8>) {
        let bytes = PutPayload::from(bytes);
        self.store.put(&Self::path(uri), bytes).await.unwrap();
    }

    /// The table, split for `parallelism` readers.
    pub(crate) async fn source(&self, parallelism: usize) -> Result<Arc<dyn DataSource>, String> {
        self.source_with(parallelism, []).await
    }

    async fn source_with(
        &self,
        parallelism: usize,
        more: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Arc<dyn DataSource>, String> {
        let mut properties = HashMap::from([
            (
                "metadata_location".to_string(),
                format!("{BASE}/metadata/v1.json"),
            ),
            (
                SCAN_PARALLELISM_PROPERTY.to_string(),
                parallelism.to_string(),
            ),
        ]);
        properties.extend(more);
        create_data_source(&self.storage, &TableReference::table("t"), &properties)
            .await
            .map_err(|e| e.to_string())
    }
}

/// The rows of `id`, `name` in a table of `files`, whatever the splits.
async fn rows(files: &[File]) -> Vec<String> {
    let table = Table::new(files).await;
    let scan = || ScanContext::default().with_projection(vec![0, 1]);
    let one = scan_rows(&table.source(1).await.unwrap(), scan()).await;
    let many = scan_rows(&table.source(16).await.unwrap(), scan()).await;
    assert_eq!(one, many);
    one
}

pub(crate) const ABC: [(i64, Option<&str>); 3] = [(1, Some("a")), (2, Some("b")), (3, Some("c"))];

#[tokio::test]
async fn position_deletes_of_several_files_add_up() {
    let files = [
        data("a", 1, &ABC),
        data("b", 1, &[(10, Some("x")), (11, None)]),
        positions("p1", 2, &[("a", 0), ("b", 1)]),
        // Unsorted, and a row deleted twice.
        positions("p2", 3, &[("a", 2), ("a", 0), ("gone", 5)]),
    ];
    assert_eq!(rows(&files).await, ["10|x", "2|b"]);
}

#[tokio::test]
async fn a_position_delete_applies_up_to_its_own_sequence_number() {
    for (number, left) in [(4, 3), (5, 2), (6, 2)] {
        let files = [data("a", 5, &ABC), positions("p", number, &[("a", 1)])];
        assert_eq!(rows(&files).await.len(), left, "{number}");
    }
}

#[tokio::test]
async fn an_equality_delete_applies_to_older_files_only() {
    for (number, left) in [(4, 3), (5, 3), (6, 2)] {
        let files = [
            data("a", 5, &ABC),
            equality("e", number, vec![("id", 1, longs([2]))]),
        ];
        assert_eq!(rows(&files).await.len(), left, "{number}");
    }
    // One key in several delete files: the newest counts for each file.
    let files = [
        data("a", 1, &[(1, Some("old"))]),
        equality("e1", 2, vec![("id", 1, longs([1]))]),
        data("b", 2, &[(1, Some("mid"))]),
        equality("e2", 3, vec![("id", 1, longs([1]))]),
        data("c", 3, &[(1, Some("new"))]),
    ];
    assert_eq!(rows(&files).await, ["1|new"]);
}

#[tokio::test]
async fn deletes_stay_in_their_partition() {
    let missing = |f: File| File { bytes: None, ..f };
    let one = equality("e1", 2, vec![("id", 1, longs([1, 2]))]);
    let files = [
        data("a", 1, &ABC).in_region(1),
        data("b", 1, &ABC).in_region(2),
        one.in_region(1),
        positions("p1", 2, &[("b", 2)]).in_region(2),
        // Of a partition without data: never read.
        missing(positions("p3", 2, &[])).in_region(3),
        missing(equality("e3", 2, vec![("id", 1, longs([1]))])).in_region(3),
    ];
    assert_eq!(rows(&files).await, ["1|a", "2|b", "3|c"]);
}

#[tokio::test]
async fn an_unpartitioned_equality_delete_applies_everywhere() {
    let files = [
        data("a", 1, &ABC).in_region(1),
        data("b", 1, &ABC),
        equality("e", 2, vec![("id", 1, longs([1, 2]))]),
        // An unpartitioned position delete does not.
        positions("p", 2, &[("a", 2), ("b", 2)]),
    ];
    assert_eq!(rows(&files).await, ["3|c"]);
}

#[tokio::test]
async fn a_position_delete_file_can_name_its_data_file() {
    let deletes = |f: File| async {
        rows(&[
            data("a", 1, &ABC).in_region(1),
            data("b", 1, &ABC).in_region(1),
            f,
        ])
        .await
        .len()
    };
    let p = positions("p", 2, &[("a", 0), ("b", 0)]);
    // Named files are found whatever the partition, and only they are.
    let named = File {
        referenced: Some(uri("a")),
        ..p.clone()
    };
    assert_eq!(deletes(named).await, 5);
    let bounds = |lower: &str, upper: &str| File {
        bounds: Some((lower.into(), upper.into())),
        ..p.clone()
    };
    assert_eq!(deletes(bounds(&uri("a"), &uri("a"))).await, 5);
    // A range only rules files out.
    let p = bounds(&uri("a"), &uri("b")).in_region(1);
    assert_eq!(deletes(p).await, 4);
    let p = File {
        bytes: None,
        ..bounds(&uri("c"), &uri("d"))
    };
    assert_eq!(deletes(p.in_region(1)).await, 6);
}

#[tokio::test]
async fn equality_compares_nulls_renamed_and_missing_columns() {
    let rows_ = [(1, Some("a")), (2, None), (3, Some("c"))];
    let names = |v: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(v)) };
    // NULL equals NULL. The column has yet another name in this file.
    let files = [
        data("a", 1, &rows_),
        equality("e", 2, vec![("label", 2, names(vec![None, Some("c")]))]),
    ];
    assert_eq!(rows(&files).await, ["1|a"]);
    // All the columns have to be equal; a narrower type compares as its own.
    let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 3]));
    let files = [
        data("a", 1, &rows_),
        equality(
            "e",
            2,
            vec![
                ("id", 1, ids),
                ("name", 2, names(vec![Some("a"), Some("z")])),
            ],
        ),
    ];
    assert_eq!(rows(&files).await, ["2|NULL", "3|c"]);
    // A column the data file does not have is NULL, one dropped from the
    // table included.
    for id in [4, 9] {
        let column = |null: bool| -> ArrayRef {
            match (id, null) {
                (4, true) => names(vec![None]),
                (4, false) => names(vec![Some("n")]),
                (_, true) => Arc::new(Int64Array::from(vec![None])),
                (_, false) => longs([1]),
            }
        };
        for (null, left) in [(true, 0), (false, 3)] {
            let files = [
                data("a", 1, &rows_),
                equality("e", 2, vec![("c", id, column(null))]),
            ];
            assert_eq!(rows(&files).await.len(), left, "field {id}, {null}");
        }
    }
}

#[tokio::test]
async fn a_column_the_file_does_not_have_is_its_default() {
    let with_level = File {
        bytes: Some(parquet(vec![
            ("id", 1, longs([7, 8])),
            ("level", 5, Arc::new(Int32Array::from(vec![1, 42]))),
        ])),
        ..data("b", 1, &[])
    };
    let level = |level: i32| ScanContext {
        filters: vec![eq(4, ScalarValue::Int32(level))],
        ..ScanContext::default().with_projection(vec![0, 4])
    };
    let files = [data("a", 1, &ABC), with_level];
    let source = Table::new(&files).await.source(1).await.unwrap();
    // The filters run again above the scan, so it may return more.
    let all = scan_rows(&source, ScanContext::default().with_projection(vec![0, 4]));
    assert_eq!(all.await, ["1|42", "2|42", "3|42", "7|1", "8|42"]);
    let found = scan_rows(&source, level(42)).await;
    for row in ["1|42", "2|42", "3|42", "8|42"] {
        assert!(found.contains(&row.to_string()), "{row}: {found:?}");
    }
    // Equality deletes compare the default.
    for (deleted, left) in [(42, 1), (1, 4)] {
        let value: ArrayRef = Arc::new(Int32Array::from(vec![deleted]));
        let delete = equality("e", 2, vec![("level", 5, value)]);
        let files = [&files[..], &[delete]].concat();
        assert_eq!(rows(&files).await.len(), left, "{deleted}");
    }
}

#[tokio::test]
async fn deletes_combine_with_filters_splits_and_projections() {
    let all: Vec<(i64, Option<&str>)> = (0..95).map(|i| (i, Some("n"))).collect();
    let table = Table::new(&[
        data("a", 1, &all),
        positions(
            "p",
            2,
            &(0..95)
                .step_by(7)
                .map(|i| ("a", i))
                .collect::<Vec<(&str, i64)>>(),
        ),
        equality("e", 2, vec![("id", 1, longs((0..95).step_by(5)))]),
    ])
    .await;
    let live = |i: &i64| i % 7 != 0 && i % 5 != 0;
    for parallelism in [1, 3, 10, 40] {
        let ds = table.source(parallelism).await.unwrap();
        // The column compared is not returned.
        let names = ScanContext::default().with_projection(vec![1]);
        assert_eq!(
            scan_rows(&ds, names).await.len(),
            (0..95).filter(live).count()
        );
        let nothing = ScanContext::default().with_projection(vec![]);
        assert_eq!(
            scan_rows(&ds, nothing).await.len(),
            (0..95).filter(live).count()
        );
        for id in [33, 35, 94] {
            let one = ScanContext::default()
                .with_projection(vec![0])
                .with_filters(vec![eq(0, ScalarValue::Int64(id))]);
            let expected: Vec<String> = Some(id).filter(live).iter().map(i64::to_string).collect();
            assert_eq!(scan_rows(&ds, one).await, expected);
        }
    }
}

/// Positions count rows that deletes, filters and splits leave out.
#[tokio::test]
async fn a_scan_says_where_its_rows_are() {
    let all: Vec<(i64, Option<&str>)> = (0..95).map(|i| (1000 + i, Some("n"))).collect();
    let table = Table::new(&[
        data("a", 1, &all),
        data("b", 1, &ABC).in_region(7),
        positions("p", 2, &[("a", 0), ("a", 41)]),
    ])
    .await;
    for parallelism in [1, 10] {
        let row_ids = [(ROW_IDS_PROPERTY.to_owned(), "true".to_owned())];
        let ds = table.source_with(parallelism, row_ids).await.unwrap();
        assert_eq!(ds.schema().len(), 8);
        let of_columns = |columns| ScanContext::default().with_projection(columns);
        let rows = scan_rows(&ds, of_columns(vec![6, 0])).await;
        let mut expected: Vec<String> = (0..95)
            .filter(|i| ![0, 41].contains(i))
            .map(|i| format!("{i}|{}", 1000 + i))
            .chain(["0|1", "1|2", "2|3"].map(str::to_owned))
            .collect();
        expected.sort();
        assert_eq!(rows, expected);

        let of =
            |id: i64| of_columns(vec![5, 6, 7]).with_filters(vec![eq(0, ScalarValue::Int64(id))]);
        assert_eq!(
            scan_rows(&ds, of(1042)).await,
            [format!(
                "{}|42|{{\"spec_id\":0,\"values\":[\"Null\"]}}",
                uri("a")
            )]
        );
        assert_eq!(
            scan_rows(&ds, of(3)).await,
            [format!(
                "{}|2|{{\"spec_id\":1,\"values\":[{{\"Integer\":7}}]}}",
                uri("b")
            )]
        );
    }
}

/// Partitions that read the data file `name`, by the rows with its IDs.
async fn partitions_with(source: &Arc<dyn DataSource>, ids: std::ops::Range<i64>) -> usize {
    let mut found = 0;
    for partition in 0..source.partition_count() {
        let ctx = ScanContext::default().with_projection(vec![0]);
        let stream = source.scan(&ctx, partition).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let of_file = batches.iter().any(|b| {
            let column = b.column(0).as_any().downcast_ref::<Int64Array>();
            column.unwrap().values().iter().any(|id| ids.contains(id))
        });
        found += usize::from(of_file);
    }
    found
}

#[tokio::test]
async fn a_large_file_is_cut_finer_than_the_others() {
    let many = |ids: std::ops::Range<i64>| ids.map(|i| (i, Some("n"))).collect::<Vec<_>>();
    let big = many(0..2000);
    let mut files = vec![
        data("small", 1, &many(5000..5002)),
        data("big", 1, &big),
        data("other", 1, &many(6000..6002)),
        // In the first, a middle and the last part of the file, and across
        // row groups of ten.
        positions("p", 2, &[0, 5, 9, 10, 995, 1000, 1999].map(|i| ("big", i))),
        positions("q", 2, &[("other", 1)]),
        equality("e", 2, vec![("id", 1, longs([1, 1001, 1998, 5000]))]),
    ];
    let deleted = [0, 5, 9, 10, 995, 1000, 1999, 1, 1001, 1998];
    let mut expected: Vec<String> = (0..2000)
        .filter(|i| !deleted.contains(i))
        .chain([5001, 6000])
        .map(|i| i.to_string())
        .collect();
    expected.sort();
    for parallelism in [1, 2, 4, 9] {
        let table = Table::new(&files).await;
        let source = table.source(parallelism).await.unwrap();
        let ids = ScanContext::default().with_projection(vec![0]);
        let mut read = scan_rows(&source, ids).await;
        read.sort();
        assert_eq!(read, expected, "parallelism {parallelism}");
        // Another node makes the same partitions.
        let other = table.source(parallelism).await.unwrap();
        assert_eq!(source.partition_count(), other.partition_count());
        assert_eq!(partitions_with(&source, 5000..5002).await, 1);
        let of_big = partitions_with(&source, 0..2000).await;
        // With as many files as tasks, a file this small is left whole.
        let cut = if parallelism <= 3 { 1 } else { parallelism };
        assert_eq!(of_big, cut, "parallelism {parallelism}");
    }

    // A manifest that says nothing about the size: all files alike.
    files.push(data("none", 1, &many(7000..7001)));
    let table = Table::new(&files).await;
    let manifest = format!("{BASE}/metadata/m6.avro");
    let unsized_file = File {
        bytes: None,
        ..files[6].clone()
    };
    let entry = avro_file(MANIFEST_SCHEMA, vec![unsized_file.entry()]);
    table.put(&manifest, entry).await;
    let source = table.source(8).await.unwrap();
    assert_eq!(source.partition_count(), 4 * 2);
}

#[tokio::test]
async fn delete_files_are_read_once_and_counted() {
    let all: Vec<(i64, Option<&str>)> = (0..95).map(|i| (i, None)).collect();
    let table = Table::new(&[
        data("a", 1, &all),
        positions("p", 2, &[("a", 1)]),
        equality("e", 2, vec![("id", 1, longs([2]))]),
    ])
    .await;
    let context = |bytes| {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes));
        let ctx = ScanContext {
            memory_pool: pool.clone(),
            ..Default::default()
        };
        (ctx, pool)
    };
    let ds = table.source(5).await.unwrap();
    let (ctx, _) = context(8);
    let error = ds.scan(&ctx, 0).await.err().unwrap();
    assert!(
        matches!(
            error,
            arneb_common::error::ExecutionError::ResourceExhausted { .. }
        ),
        "{error:?}"
    );
    let (ctx, pool) = context(1 << 20);
    drop(ds.scan(&ctx, 0).await.unwrap());
    assert!(pool.reserved() > 0);
    // Gone now, but every other split has what it needs.
    for name in ["p", "e"] {
        table.store.delete(&Table::path(&uri(name))).await.unwrap();
    }
    assert_eq!(scan_rows(&ds, ctx).await.len(), 93);
    drop(ds);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn a_deletion_vector_deletes_rows_of_its_data_file() {
    let files = [
        data("a", 1, &ABC).in_region(1),
        data("b", 1, &ABC),
        vector("va", 2, "a", &[0, 2]).in_region(1),
        vector("vb", 2, "b", &[1]),
        // Of a file that is not in the table: never read.
        File {
            bytes: None,
            ..vector("vc", 2, "gone", &[1])
        },
    ];
    assert_eq!(rows(&files).await, ["1|a", "2|b", "3|c"]);
    // Also when the table has the file twice.
    let files = [
        data("a", 1, &ABC),
        data("a", 1, &ABC),
        vector("v", 2, "a", &[0, 1]),
    ];
    assert_eq!(rows(&files).await, ["3|c", "3|c"]);
    // As with position deletes, up to its own sequence number.
    for (number, left) in [(4, 3), (5, 2), (6, 2)] {
        let files = [data("a", 5, &ABC), vector("v", number, "a", &[1])];
        assert_eq!(rows(&files).await.len(), left, "{number}");
    }
}

#[tokio::test]
async fn a_deletion_vector_replaces_position_deletes_only() {
    let files = [
        data("a", 1, &ABC),
        data("b", 1, &ABC),
        // Still applies to `b`.
        positions("p", 2, &[("a", 0), ("b", 0), ("b", 1)]),
        vector("v", 3, "a", &[1]),
        equality("e", 3, vec![("id", 1, longs([3]))]),
    ];
    assert_eq!(rows(&files).await, ["1|a"]);
    let files = [
        data("a", 1, &ABC),
        File {
            bytes: None,
            ..positions("p", 2, &[("a", 0)])
        },
        vector("v", 3, "a", &[1]),
    ];
    assert_eq!(rows(&files).await, ["1|a", "3|c"]);
}

#[tokio::test]
async fn a_deletion_vector_combines_with_filters_and_splits() {
    let all: Vec<(i64, Option<&str>)> = (0..95).map(|i| (i, None)).collect();
    let deleted: Vec<u64> = (0..95).filter(|i| i % 7 == 0 || *i > 60).collect();
    let table = Table::new(&[data("a", 1, &all), vector("v", 2, "a", &deleted)]).await;
    for parallelism in [1, 3, 10, 40] {
        let ds = table.source(parallelism).await.unwrap();
        let nothing = ScanContext::default().with_projection(vec![]);
        assert_eq!(scan_rows(&ds, nothing).await.len(), 95 - deleted.len());
        for id in [33, 35, 94] {
            let one = ScanContext::default()
                .with_projection(vec![0])
                .with_filters(vec![eq(0, ScalarValue::Int64(id))]);
            let live = !deleted.contains(&(id as u64));
            assert_eq!(scan_rows(&ds, one).await.len(), usize::from(live));
        }
    }
}

#[tokio::test]
async fn a_deletion_vector_is_read_once_and_counted() {
    let all: Vec<(i64, Option<&str>)> = (0..95).map(|i| (i, None)).collect();
    let table = Table::new(&[data("a", 1, &all), vector("v", 2, "a", &[1, 2])]).await;
    let context = |bytes| {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes));
        let ctx = ScanContext {
            memory_pool: pool.clone(),
            ..Default::default()
        };
        (ctx, pool)
    };
    let ds = table.source(5).await.unwrap();
    let error = ds.scan(&context(8).0, 0).await.err().unwrap();
    assert!(
        matches!(
            error,
            arneb_common::error::ExecutionError::ResourceExhausted { .. }
        ),
        "{error:?}"
    );
    let (ctx, pool) = context(1 << 20);
    drop(ds.scan(&ctx, 0).await.unwrap());
    assert!(pool.reserved() > 0);
    table.store.delete(&Table::path(&uri("v"))).await.unwrap();
    assert_eq!(scan_rows(&ds, ctx).await.len(), 93);
    drop(ds);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn deletes_that_cannot_be_applied_are_an_error() {
    let good = || vector("v", 2, "a", &[0]);
    let orc = File {
        format: Some("ORC"),
        ..positions("p", 2, &[("a", 0)])
    };
    let equality_puffin = File {
        content: 2,
        ..good()
    };
    let nowhere = File {
        blob: None,
        ..good()
    };
    let of_no_file = File {
        referenced: None,
        ..good()
    };
    let miscounted = File {
        record_count: Some(2),
        ..good()
    };
    let misplaced = File {
        blob: good().blob.map(|(at, length)| (at + 1, length)),
        ..good()
    };
    let nested = equality("e", 2, vec![("x", 77, longs([1]))]);
    for (files, says) in [
        (vec![orc], "delete files in ORC format"),
        (vec![equality_puffin], "delete files in PUFFIN format"),
        (vec![nowhere], "content_offset"),
        (vec![of_no_file], "referenced_data_file"),
        (vec![miscounted], "the manifest says 2"),
        (vec![misplaced], "deletion vector at byte 5"),
        (
            vec![good(), vector("v2", 3, "a", &[1])],
            "has 2 deletion vectors",
        ),
        (vec![nested], "field 77"),
    ] {
        let table = Table::new(&[vec![data("a", 1, &ABC)], files].concat()).await;
        let source = table.source(1).await.unwrap();
        let error = source.scan(&ScanContext::default(), 0).await.err();
        let error = error.unwrap().to_string();
        assert!(error.contains(says), "{error}");
    }
}
