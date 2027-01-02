//! Scan tests for ORC tables, partitioned tables and the unsupported
//! layouts (ACID, other formats), through [`HiveConnectorFactory`] the way
//! the planner drives it.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Date32Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType as ArrowDataType, Field, Int32Type, Schema, TimeUnit};
use arrow::util::display::array_value_to_string;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use arneb_catalog::TableProvider;
use arneb_common::stream::collect_stream;
use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference};
use arneb_common::{BloomFilter, Domain};
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::ConnectorFactory;
use arneb_execution::{DataSource, DynamicFilterDomain, ScanContext};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;

use crate::catalog::HiveTableProvider;
use crate::datasource::{props, HiveConnectorFactory, HiveFileFormat, HivePartition};

mod pruning;

const ORC_INPUT: &str = "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat";
const ORC_SERDE: &str = "org.apache.hadoop.hive.ql.io.orc.OrcSerde";
const PARQUET_INPUT: &str = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";

fn col(name: &str, data_type: DataType) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: true,
    }
}

/// Encode batches as one ORC file, one stripe per batch.
fn orc_bytes(batches: &[RecordBatch]) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut writer = orc_rust::ArrowWriterBuilder::new(&mut buf, batches[0].schema())
        .try_build()
        .unwrap();
    for b in batches {
        writer.write(b).unwrap();
        writer.flush_stripe().unwrap();
    }
    writer.close().unwrap();
    buf
}

pub(crate) fn parquet_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
    buf
}

/// File columns `ID` (int32), `Name` (string), `day` (date), `ts`
/// (timestamp) — mixed case on purpose.
fn people(ids: &[i32]) -> RecordBatch {
    let names: Vec<Option<String>> = ids
        .iter()
        .map(|i| (i % 3 != 0).then(|| format!("n{i}")))
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("ID", ArrowDataType::Int32, true),
            Field::new("Name", ArrowDataType::Utf8, true),
            Field::new("day", ArrowDataType::Date32, true),
            Field::new(
                "ts",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
        ])),
        vec![
            Arc::new(Int32Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names)),
            Arc::new(Date32Array::from(
                ids.iter().map(|&i| Some(19_000 + i)).collect::<Vec<_>>(),
            )),
            Arc::new(TimestampMicrosecondArray::from(
                ids.iter()
                    .map(|&i| Some(1_700_000_000_000_000 + i as i64 * 1_000))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// Table schema for `people` files, with `id` widened to BIGINT.
fn people_columns() -> Vec<ColumnInfo> {
    vec![
        col("id", DataType::Int64),
        col("name", DataType::Utf8),
        col("day", DataType::Date32),
        col(
            "ts",
            DataType::Timestamp {
                unit: arneb_common::types::TimeUnit::Microsecond,
                timezone: None,
            },
        ),
    ]
}

struct Table {
    /// `s3://lake`, where the tables live.
    store: Arc<dyn ObjectStore>,
    /// `s3://other`, for partitions stored outside the table's bucket.
    other: Arc<dyn ObjectStore>,
    factory: HiveConnectorFactory,
}

impl Table {
    fn new() -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://lake", store.clone());
        registry.register_store("s3://other", other.clone());
        Self {
            store,
            other,
            factory: HiveConnectorFactory::new(registry),
        }
    }

    async fn put(&self, path: &str, bytes: Vec<u8>) {
        put(&self.store, path, bytes).await;
    }

    /// Create the data source the way the planner does: schema and
    /// properties from a `HiveTableProvider`.
    async fn open(&self, name: &str, provider: HiveTableProvider) -> Arc<dyn DataSource> {
        self.try_open(name, provider).await.unwrap()
    }

    async fn try_open(
        &self,
        name: &str,
        provider: HiveTableProvider,
    ) -> Result<Arc<dyn DataSource>, String> {
        self.factory
            .create_data_source(
                &TableReference::table(name),
                &provider.schema(),
                &provider.properties(),
            )
            .await
            .map_err(|e| e.to_string())
    }
}

async fn put(store: &Arc<dyn ObjectStore>, path: &str, bytes: Vec<u8>) {
    store
        .put(&ObjectPath::parse(path).unwrap(), PutPayload::from(bytes))
        .await
        .unwrap();
}

fn partition(values: &[&str], location: &str) -> HivePartition {
    HivePartition {
        values: values.iter().map(|v: &&str| v.to_string()).collect(),
        location: location.to_string(),
        format: None,
    }
}

fn orc_table(location: &str, columns: Vec<ColumnInfo>) -> HiveTableProvider {
    HiveTableProvider::new(columns, location.to_string(), ORC_INPUT.to_string())
        .with_serde_lib(ORC_SERDE)
}

/// Every row of every scan partition, cells rendered as text (`NULL` for
/// nulls), sorted.
async fn try_scan_rows(ds: &Arc<dyn DataSource>, ctx: ScanContext) -> Result<Vec<String>, String> {
    let mut rows = Vec::new();
    for p in 0..ds.partition_count() {
        let stream = ds.scan(&ctx, p).await.map_err(|e| e.to_string())?;
        let batches = collect_stream(stream).await.map_err(|e| e.to_string())?;
        for b in &batches {
            for r in 0..b.num_rows() {
                let cells: Vec<String> = b
                    .columns()
                    .iter()
                    .map(|c: &ArrayRef| {
                        if c.is_null(r) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(c, r).unwrap()
                        }
                    })
                    .collect();
                rows.push(cells.join("|"));
            }
        }
    }
    rows.sort();
    Ok(rows)
}

pub(crate) async fn scan_rows(ds: &Arc<dyn DataSource>, ctx: ScanContext) -> Vec<String> {
    try_scan_rows(ds, ctx).await.unwrap()
}

pub(crate) fn eq(index: usize, name: &str, value: ScalarValue) -> PlanExpr {
    PlanExpr::BinaryOp {
        left: Box::new(PlanExpr::Column {
            index,
            name: name.to_string(),
            span: None,
        }),
        op: BinaryOp::Eq,
        right: Box::new(PlanExpr::Literal { value, span: None }),
        span: None,
    }
}

#[tokio::test]
async fn orc_full_scan_maps_columns_case_insensitively_and_widens() {
    let t = Table::new();
    t.put("w/people/f0.orc", orc_bytes(&[people(&[1, 2, 3])]))
        .await;
    let ds = t
        .open("people", orc_table("s3://lake/w/people", people_columns()))
        .await;
    let rows = scan_rows(&ds, ScanContext::default()).await;
    assert_eq!(
        rows,
        vec![
            "1|n1|2022-01-09|2023-11-14T22:13:20.001",
            "2|n2|2022-01-10|2023-11-14T22:13:20.002",
            "3|NULL|2022-01-11|2023-11-14T22:13:20.003",
        ]
    );
    // BIGINT table column read from an int32 file column.
    let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
    let batches = collect_stream(stream).await.unwrap();
    let b = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    assert!(b.column(0).as_any().downcast_ref::<Int64Array>().is_some());
}

#[tokio::test]
async fn orc_projection_in_requested_order_and_missing_column_is_null() {
    let t = Table::new();
    t.put("w/people/f0.orc", orc_bytes(&[people(&[1, 2])]))
        .await;
    let mut columns = people_columns();
    columns.push(col("added_later", DataType::Int32));
    let ds = t
        .open("people", orc_table("s3://lake/w/people", columns))
        .await;
    let rows = scan_rows(&ds, ScanContext::default().with_projection(vec![4, 1, 0])).await;
    assert_eq!(rows, vec!["NULL|n1|1", "NULL|n2|2"]);
    // Empty projection (count(*)) still yields the row count.
    let mut n = 0;
    for p in 0..ds.partition_count() {
        let s = ds
            .scan(&ScanContext::default().with_projection(vec![]), p)
            .await
            .unwrap();
        n += collect_stream(s)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>();
    }
    assert_eq!(n, 2);
}

#[tokio::test]
async fn orc_filters_are_left_to_the_filter_operator() {
    // The ORC scan does not evaluate pushed filters; it must not drop or
    // break on them (FilterExec above the scan applies them).
    let t = Table::new();
    t.put("w/people/f0.orc", orc_bytes(&[people(&[1, 2, 3])]))
        .await;
    let ds = t
        .open("people", orc_table("s3://lake/w/people", people_columns()))
        .await;
    let ctx = ScanContext::default()
        .with_projection(vec![0])
        .with_filters(vec![eq(0, "id", ScalarValue::Int64(2))]);
    assert_eq!(scan_rows(&ds, ctx).await, vec!["1", "2", "3"]);
}

#[tokio::test]
async fn orc_multi_stripe_files_split_without_loss_or_duplication() {
    // 7 stripes x 100 rows in one file, plus a 1-stripe file: whatever
    // splits_per_file this machine picks, every row is read exactly once.
    let t = Table::new();
    let stripes: Vec<RecordBatch> = (0..7)
        .map(|s| people(&((s * 100)..(s * 100 + 100)).collect::<Vec<_>>()))
        .collect();
    t.put("w/people/big.orc", orc_bytes(&stripes)).await;
    t.put("w/people/small.orc", orc_bytes(&[people(&[1000, 1001])]))
        .await;
    let ds = t
        .open("people", orc_table("s3://lake/w/people", people_columns()))
        .await;
    let rows = scan_rows(&ds, ScanContext::default().with_projection(vec![0])).await;
    let mut ids: Vec<i64> = rows.iter().map(|r| r.parse().unwrap()).collect();
    ids.sort_unstable();
    let mut expected: Vec<i64> = (0..700).collect();
    expected.extend([1000, 1001]);
    assert_eq!(ids, expected);
}

#[tokio::test]
async fn orc_row_slices_longer_than_a_batch_are_read_exactly() {
    // One stripe of 5000 rows read as 3 row-range splits with 100-row
    // batches: each split must return exactly its slice (orc-rust would
    // otherwise read from the slice start to the end of the stripe).
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = ObjectPath::from("f.orc");
    let ids: Vec<i32> = (0..5000).collect();
    store
        .put(&path, PutPayload::from(orc_bytes(&[people(&ids)])))
        .await
        .unwrap();
    let columns = people_columns();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "id",
        ArrowDataType::Int64,
        true,
    )]));
    let mut seen = Vec::new();
    for split_idx in 0..3 {
        let stream = crate::orc::scan(crate::orc::OrcScan {
            store: &store,
            path: &path,
            data_columns: &columns,
            data_ordinals: None,
            projection: &[0],
            partition_values: &[],
            output_schema: schema.clone(),
            batch_size: 100,
            split_idx,
            splits_per_file: 3,
        })
        .await
        .unwrap();
        let mut split_ids = Vec::new();
        for b in collect_stream(stream).await.unwrap() {
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            split_ids.extend(col.values().iter().copied());
        }
        assert_eq!(split_ids.len(), [1667, 1667, 1666][split_idx]);
        seen.extend(split_ids);
    }
    assert_eq!(seen, (0..5000).collect::<Vec<i64>>());
}

#[tokio::test]
async fn orc_incompatible_type_is_a_clear_error() {
    let t = Table::new();
    t.put("w/people/f0.orc", orc_bytes(&[people(&[1])])).await;
    let mut columns = people_columns();
    columns[1] = col("name", DataType::Int64);
    let ds = t
        .open("people", orc_table("s3://lake/w/people", columns))
        .await;
    let err = try_scan_rows(&ds, ScanContext::default())
        .await
        .unwrap_err();
    assert!(
        err.contains("column 'name' has ORC type") && err.contains("cannot be read"),
        "{err}"
    );
}

#[tokio::test]
async fn orc_positional_hive_column_names_map_by_position() {
    let t = Table::new();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("_col0", ArrowDataType::Int64, true),
            Field::new("_col1", ArrowDataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringArray::from(vec!["x"])),
        ],
    )
    .unwrap();
    t.put("w/old/f.orc", orc_bytes(&[batch])).await;
    let table = orc_table(
        "s3://lake/w/old",
        vec![col("k", DataType::Int64), col("v", DataType::Utf8)],
    );
    let ds = t.open("old", table).await;
    assert_eq!(scan_rows(&ds, ScanContext::default()).await, vec!["7|x"]);
}

#[tokio::test]
async fn partition_format_overrides_the_table_format() {
    let t = Table::new();
    t.put("w/a/part", parquet_bytes(&ints(&[("id", &[11])])))
        .await;
    t.put("w/b/part", orc_bytes(&[ints(&[("id", &[22])])]))
        .await;

    let first = partition(&["1"], "s3://lake/w/a");
    let mut second = partition(&["2"], "s3://lake/w/b");
    second.format = HiveFileFormat::declared_format(None, Some(ORC_SERDE));

    let table = HiveTableProvider::new(
        vec![col("id", DataType::Int32)],
        "s3://lake/w".into(),
        PARQUET_INPUT.into(),
    )
    .with_partition_columns(vec![col("p", DataType::Int32)])
    .with_partitions(vec![first, second]);

    let ds = t.open("mixed", table).await;
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        ["11|1", "22|2"]
    );
}

#[test]
fn partition_format_can_be_inherited_but_not_guessed() {
    assert_eq!(HiveFileFormat::declared_format(None, None), None);
    assert_eq!(
        HiveFileFormat::detect(" ", "").unwrap(),
        HiveFileFormat::Parquet
    );

    assert_eq!(
        HiveFileFormat::declared_format(Some(ORC_INPUT), None),
        Some(HiveFileFormat::Orc)
    );
    assert!(matches!(
        HiveFileFormat::declared_format(Some("TextInputFormat"), None),
        Some(HiveFileFormat::Unsupported(_))
    ));

    let legacy: HivePartition =
        serde_json::from_str(r#"{"values":["a"],"location":"s3://lake/a"}"#).unwrap();
    assert_eq!(legacy.format, None);
}

#[tokio::test]
async fn orc_partitioned_table_reads_values_from_paths() {
    let t = Table::new();
    t.put(
        "w/pt/ds=2024-01-01/region=us/f.orc",
        orc_bytes(&[people(&[1])]),
    )
    .await;
    t.put(
        "w/pt/ds=2024-01-02/region=a%2Fb/f.orc",
        orc_bytes(&[people(&[2])]),
    )
    .await;
    t.put(
        "w/pt/ds=__HIVE_DEFAULT_PARTITION__/region=eu/f.orc",
        orc_bytes(&[people(&[3])]),
    )
    .await;
    // Hidden staging output must be ignored.
    t.put("w/pt/.trino-staging/ds=x/region=y/f.orc", vec![1, 2, 3])
        .await;
    let table = orc_table(
        "s3://lake/w/pt",
        people_columns().into_iter().take(2).collect(),
    )
    .with_partition_columns(vec![
        col("ds", DataType::Date32),
        col("REGION", DataType::Utf8),
    ]);
    let ds = t.open("pt", table).await;
    assert_eq!(ds.schema().len(), 4);
    let rows = scan_rows(&ds, ScanContext::default()).await;
    assert_eq!(
        rows,
        vec![
            "1|n1|2024-01-01|us",
            "2|n2|2024-01-02|a/b",
            "3|NULL|NULL|eu"
        ]
    );
    // Partition columns only, in a different order, with a partition filter.
    let ctx = ScanContext::default()
        .with_projection(vec![3, 0])
        .with_filters(vec![eq(3, "region", ScalarValue::Utf8("us".into()))]);
    assert_eq!(scan_rows(&ds, ctx).await, vec!["us|1"]);
}

#[tokio::test]
async fn parquet_partitioned_table_reads_values_from_paths() {
    let t = Table::new();
    let batch = |id: i64| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "id",
                ArrowDataType::Int64,
                true,
            )])),
            vec![Arc::new(Int64Array::from(vec![id]))],
        )
        .unwrap()
    };
    t.put("w/pq/p=1/a.parquet", parquet_bytes(&batch(10))).await;
    t.put("w/pq/p=2/b.parquet", parquet_bytes(&batch(20))).await;
    let table = HiveTableProvider::new(
        vec![col("id", DataType::Int64)],
        "s3://lake/w/pq".to_string(),
        PARQUET_INPUT.to_string(),
    )
    .with_partition_columns(vec![col("p", DataType::Int32)]);
    let ds = t.open("pq", table).await;
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        vec!["10|1", "20|2"]
    );
    // A filter on the partition column picks the files.
    let ctx = ScanContext::default()
        .with_projection(vec![1, 0])
        .with_filters(vec![eq(1, "p", ScalarValue::Int32(2))]);
    assert_eq!(scan_rows(&ds, ctx).await, vec!["2|20"]);
}

/// Only the file of `p = 2` is readable, so a scan that opens another one
/// fails.
#[tokio::test]
async fn files_of_partitions_the_filter_excludes_are_not_opened() {
    for (input, serde, good) in [
        (PARQUET_INPUT, "", parquet_bytes(&people(&[20, 21]))),
        (ORC_INPUT, ORC_SERDE, orc_bytes(&[people(&[20, 21])])),
    ] {
        let t = Table::new();
        for p in ["1", "3", "__HIVE_DEFAULT_PARTITION__"] {
            t.put(&format!("w/x/p={p}/f"), b"not a data file".to_vec())
                .await;
        }
        t.put("w/x/p=2/f", good).await;
        let table = HiveTableProvider::new(
            vec![col("ID", DataType::Int32)],
            "s3://lake/w/x".to_string(),
            input.to_string(),
        )
        .with_serde_lib(serde)
        .with_partition_columns(vec![col("p", DataType::Int32)])
        .with_partitions(
            ["1", "2", "3", "__HIVE_DEFAULT_PARTITION__"]
                .map(|p| partition(&[p], &format!("s3://lake/w/x/p={p}")))
                .to_vec(),
        );
        let ds = t.open("x", table).await;
        assert!(try_scan_rows(&ds, ScanContext::default()).await.is_err());

        let partitions = ds.partition_count();
        let filter = eq(1, "p", ScalarValue::Int32(2));
        let ctx = ScanContext::default().with_filters(vec![filter.clone()]);
        assert_eq!(scan_rows(&ds, ctx).await, vec!["20|2", "21|2"], "{input}");
        // Excluded files still count: every node must see the same partitions.
        assert_eq!(ds.partition_count(), partitions);

        // Next to a filter on a data column, and without reading `p`.
        let both = PlanExpr::BinaryOp {
            left: Box::new(eq(0, "ID", ScalarValue::Int32(20))),
            op: BinaryOp::And,
            right: Box::new(filter),
            span: None,
        };
        let ctx = ScanContext::default()
            .with_projection(vec![0])
            .with_filters(vec![both]);
        let rows = scan_rows(&ds, ctx).await;
        assert!(rows.contains(&"20".to_string()), "{input}: {rows:?}");
    }
}

#[tokio::test]
async fn unsupported_partition_format_fails_only_after_scan_filters() {
    let t = Table::new();
    t.put("data/a/f", parquet_bytes(&people(&[7]))).await;
    t.put("data/b/f", b"bad".to_vec()).await;
    t.put("data/c/f", orc_bytes(&[people(&[9])])).await;

    let mut text = partition(&["2"], "s3://lake/data/b");
    text.format = HiveFileFormat::declared_format(Some("TextInputFormat"), None);
    let mut orc = partition(&["3"], "s3://lake/data/c");
    orc.format = HiveFileFormat::declared_format(None, Some(ORC_SERDE));

    let table = HiveTableProvider::new(
        vec![col("id", DataType::Int32)],
        "s3://lake/data".into(),
        PARQUET_INPUT.into(),
    )
    .with_partition_columns(vec![col("p", DataType::Int32)])
    .with_partitions(vec![partition(&["1"], "s3://lake/data/a"), text, orc]);

    let ds = t.open("mixed", table).await;
    let filter =
        |p: i32| ScanContext::default().with_filters(vec![eq(1, "p", ScalarValue::Int32(p))]);

    assert_eq!(scan_rows(&ds, filter(1)).await, ["7|1"]);
    assert_eq!(scan_rows(&ds, filter(3)).await, ["9|3"]);

    for ctx in [filter(2), ScanContext::default()] {
        let error = try_scan_rows(&ds, ctx).await.unwrap_err();

        assert!(
            error.contains("TextInputFormat") && error.contains("p=2"),
            "{error}"
        );
    }
}

/// A batch of INTEGER columns.
pub(crate) fn ints(columns: &[(&str, &[i32])]) -> RecordBatch {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, _)| Field::new(*name, ArrowDataType::Int32, true))
        .collect();
    let arrays = columns
        .iter()
        .map(|(_, values)| Arc::new(Int32Array::from(values.to_vec())) as ArrayRef)
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

/// A Parquet table with the data columns `columns` and one file per batch:
/// first with every file in the table's directory, then with a partition
/// `p` for each file. `p` comes after the data columns.
async fn parquet_tables(
    files: &[RecordBatch],
    columns: &[ColumnInfo],
) -> [(&'static str, Arc<dyn DataSource>); 2] {
    let t = Table::new();
    let mut partitions = Vec::new();
    for (i, file) in files.iter().enumerate() {
        t.put(&format!("w/flat/{i}.parquet"), parquet_bytes(file))
            .await;
        t.put(&format!("w/parts/p={i}/0.parquet"), parquet_bytes(file))
            .await;
        partitions.push(partition(
            &[&i.to_string()],
            &format!("s3://lake/w/parts/p={i}"),
        ));
    }
    let table = |location: &str| {
        HiveTableProvider::new(
            columns.to_vec(),
            location.to_string(),
            PARQUET_INPUT.to_string(),
        )
    };
    let parts = table("s3://lake/w/parts")
        .with_partition_columns(vec![col("p", DataType::Int32)])
        .with_partitions(partitions);
    [
        ("flat", t.open("flat", table("s3://lake/w/flat")).await),
        ("partitioned", t.open("parts", parts).await),
    ]
}

/// A scan of the columns `projection` with the condition `name = value`, in
/// each form a condition can reach a scan: a filter of the query, and the
/// keys of a join as a list or as a Bloom filter.
fn conditions(
    projection: &[usize],
    index: usize,
    name: &str,
    value: ScalarValue,
) -> [(&'static str, ScanContext); 3] {
    let ctx = || ScanContext::default().with_projection(projection.to_vec());
    let keys = PlanExpr::InList {
        expr: Box::new(PlanExpr::Column {
            index,
            name: name.to_string(),
            span: None,
        }),
        list: vec![PlanExpr::Literal {
            value: value.clone(),
            span: None,
        }],
        negated: false,
        span: None,
    };
    let mut bloom = BloomFilter::with_fixed_params();
    bloom.insert(&value);
    let domain = DynamicFilterDomain {
        column_index: index,
        column_name: name.to_string(),
        domain: Domain::Bloom(bloom),
    };
    [
        ("filter", ctx().with_filters(vec![eq(index, name, value)])),
        ("join keys", ctx().with_filters(vec![keys])),
        (
            "Bloom filter",
            ctx().with_dynamic_filter_domains(vec![domain]),
        ),
    ]
}

/// The table's columns are `id` and `b`. Its files were written before the
/// column `a` was dropped, by a writer with another column order, and with a
/// column the catalog leaves out because it does not support the type.
#[tokio::test]
async fn parquet_columns_are_found_by_name() {
    let tags = ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(7), Some(8)])]);
    let with_tags = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("tags", tags.data_type().clone(), true),
            Field::new("b", ArrowDataType::Int32, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![3])),
            Arc::new(tags),
            Arc::new(Int32Array::from(vec![300])),
        ],
    )
    .unwrap();
    let files = [
        ints(&[("id", &[1]), ("a", &[10]), ("b", &[100])]),
        ints(&[("b", &[200]), ("id", &[2])]),
        with_tags,
    ];
    let columns = [col("id", DataType::Int32), col("b", DataType::Int32)];
    for (layout, ds) in parquet_tables(&files, &columns).await {
        for (projection, expected) in [
            (vec![0, 1], ["1|100", "2|200", "3|300"]),
            (vec![1], ["100", "200", "300"]),
            (vec![0], ["1", "2", "3"]),
            (vec![1, 0], ["100|1", "200|2", "300|3"]),
            (vec![1, 0, 1], ["100|1|100", "200|2|200", "300|3|300"]),
        ] {
            let ctx = ScanContext::default().with_projection(projection.clone());
            assert_eq!(
                try_scan_rows(&ds, ctx).await,
                Ok(expected.map(String::from).to_vec()),
                "{layout}, projection {projection:?}"
            );
        }
    }
}

/// A pushed condition reads the column of that name too, both for the row
/// groups it skips and for the rows it drops. `a` is where the table has
/// `b`, and none of its values fits.
#[tokio::test]
async fn parquet_conditions_read_the_column_of_that_name() {
    let files = [ints(&[
        ("id", &[1, 2, 3]),
        ("a", &[10, 20, 30]),
        ("b", &[100, 200, 300]),
    ])];
    let columns = [col("id", DataType::Int32), col("b", DataType::Int32)];
    for (layout, ds) in parquet_tables(&files, &columns).await {
        for (what, ctx) in conditions(&[0, 1], 1, "b", ScalarValue::Int32(200)) {
            assert_eq!(
                try_scan_rows(&ds, ctx).await,
                Ok(vec!["2|200".to_string()]),
                "{layout}, {what}"
            );
        }
    }
}

/// `b` was added to the table after the first file was written.
#[tokio::test]
async fn parquet_column_missing_in_a_file_is_null() {
    let files = [ints(&[("id", &[1])]), ints(&[("id", &[2]), ("b", &[200])])];
    let columns = [col("id", DataType::Int32), col("b", DataType::Int32)];
    for (layout, ds) in parquet_tables(&files, &columns).await {
        for (projection, expected) in [
            (vec![0, 1], ["1|NULL", "2|200"]),
            (vec![1], ["200", "NULL"]),
            (vec![1, 0], ["200|2", "NULL|1"]),
        ] {
            let ctx = ScanContext::default().with_projection(projection.clone());
            assert_eq!(
                try_scan_rows(&ds, ctx).await,
                Ok(expected.map(String::from).to_vec()),
                "{layout}, projection {projection:?}"
            );
        }

        for (what, ctx) in conditions(&[0, 1], 0, "id", ScalarValue::Int32(1)) {
            assert_eq!(
                try_scan_rows(&ds, ctx).await,
                Ok(vec!["1|NULL".to_string()]),
                "{layout}, {what} on a column every file has"
            );
        }
        // Nothing to push into the first file: its row may come back, the
        // filter or the join above the scan drops it.
        for (what, ctx) in conditions(&[0, 1], 1, "b", ScalarValue::Int32(200)) {
            let mut rows = try_scan_rows(&ds, ctx).await.unwrap();
            rows.retain(|row| row != "1|NULL");
            assert_eq!(rows, ["2|200"], "{layout}, {what} on the added column");
        }
    }
}

/// The file has `ID` and `Name`, and `id` is INTEGER in the file and BIGINT
/// in the table.
#[tokio::test]
async fn parquet_names_match_in_any_case_and_types_widen() {
    for (layout, ds) in parquet_tables(&[people(&[1, 2, 3])], &people_columns()).await {
        let ctx = || ScanContext::default().with_projection(vec![1, 0]);
        assert_eq!(
            try_scan_rows(&ds, ctx()).await,
            Ok(["NULL|3", "n1|1", "n2|2"].map(String::from).to_vec()),
            "{layout}"
        );
        let stream = ds.scan(&ctx(), 0).await.unwrap();
        for batch in collect_stream(stream).await.unwrap() {
            assert_eq!(
                batch.column(1).data_type(),
                &ArrowDataType::Int64,
                "{layout}"
            );
        }
        // Pushed into the file or not, no row that passes may get lost.
        for (what, ctx) in conditions(&[1, 0], 0, "id", ScalarValue::Int64(2)) {
            let mut rows = try_scan_rows(&ds, ctx).await.unwrap();
            rows.retain(|row| row == "n2|2");
            assert_eq!(rows, ["n2|2"], "{layout}, {what} on the widened column");
        }
    }
}

#[tokio::test]
async fn positional_scans_keep_the_original_ordinals_after_skipping_a_column() {
    let t = Table::new();
    let batch = ints(&[("_col0", &[11]), ("_col1", &[22])]);
    let schema = vec![col("id", DataType::Int32)];

    for (name, format, bytes) in [
        ("pq", PARQUET_INPUT, parquet_bytes(&batch)),
        ("orc", ORC_INPUT, orc_bytes(std::slice::from_ref(&batch))),
    ] {
        t.put(&format!("w/{name}/part"), bytes).await;
        let provider =
            HiveTableProvider::new(schema.clone(), format!("s3://lake/w/{name}"), format.into());
        let mut properties = provider.properties();
        properties.insert(props::DATA_ORDINALS.into(), "[1]".into());

        let table = TableReference::table(name);
        let ds = t
            .factory
            .create_data_source(&table, &schema, &properties)
            .await
            .unwrap();

        assert_eq!(scan_rows(&ds, ScanContext::default()).await, ["22"]);

        for (_, ctx) in conditions(&[0], 0, "id", ScalarValue::Int32(22)) {
            assert_eq!(scan_rows(&ds, ctx).await, ["22"]);
        }
    }
}

#[tokio::test]
async fn invalid_data_ordinals_are_rejected_before_listing_files() {
    let t = Table::new();
    // Listing this directory would report an unsupported ACID layout.
    t.put("w/acid/delta_0000001_0000001_0000/bucket_00000", vec![])
        .await;

    let table = TableReference::table("acid");
    let schema = vec![col("id", DataType::Int32), col("v", DataType::Int32)];
    let mut properties = orc_table("s3://lake/w/acid", schema.clone()).properties();

    for encoded in ["invalid", "[0]", "[1,1]", "[2,0]"] {
        properties.insert(props::DATA_ORDINALS.into(), encoded.into());

        let err = t
            .factory
            .create_data_source(&table, &schema, &properties)
            .await
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("invalid Hive data ordinals"),
            "{encoded}: {err}"
        );
    }
}

#[tokio::test]
async fn parquet_positional_hive_column_names_map_by_position() {
    let files = [ints(&[("_col0", &[7]), ("_col1", &[70])])];
    let columns = [col("k", DataType::Int32), col("v", DataType::Int32)];
    for (layout, ds) in parquet_tables(&files, &columns).await {
        let ctx = ScanContext::default().with_projection(vec![1, 0]);
        assert_eq!(
            try_scan_rows(&ds, ctx).await,
            Ok(vec!["70|7".to_string()]),
            "{layout}"
        );
    }
}

/// A file with exactly the table's columns: conditions still drop rows inside
/// the scan, not only above it.
#[tokio::test]
async fn parquet_conditions_are_pushed_when_the_columns_are_the_same() {
    let files = [ints(&[("id", &[1, 2, 3]), ("b", &[100, 200, 300])])];
    let columns = [col("id", DataType::Int32), col("b", DataType::Int32)];
    for (layout, ds) in parquet_tables(&files, &columns).await {
        for (what, ctx) in conditions(&[0, 1], 1, "b", ScalarValue::Int32(200)) {
            assert_eq!(scan_rows(&ds, ctx).await, ["2|200"], "{layout}, {what}");
        }
    }
}

/// Of file columns that differ only in case, the one spelled as in the table
/// is read, else the first.
#[tokio::test]
async fn parquet_exact_spelling_wins_over_another_case() {
    let files = [
        ints(&[("ID", &[-1]), ("id", &[1])]),
        ints(&[("Id", &[2]), ("ID", &[-2])]),
    ];
    for (layout, ds) in parquet_tables(&files, &[col("id", DataType::Int32)]).await {
        let ctx = ScanContext::default().with_projection(vec![0]);
        assert_eq!(scan_rows(&ds, ctx).await, ["1", "2"], "{layout}");
    }
}

/// A file of an old Hive version, written before `v` was added.
#[tokio::test]
async fn parquet_positional_file_with_fewer_columns_reads_null() {
    let columns = [col("k", DataType::Int32), col("v", DataType::Int32)];
    for (layout, ds) in parquet_tables(&[ints(&[("_col0", &[7])])], &columns).await {
        let ctx = ScanContext::default().with_projection(vec![0, 1]);
        assert_eq!(scan_rows(&ds, ctx).await, ["7|NULL"], "{layout}");
    }
}

/// Some writers also put the partition column into the file; the value of
/// the partition counts.
#[tokio::test]
async fn parquet_partition_value_wins_over_a_file_column() {
    let files = [ints(&[("p", &[99]), ("id", &[1])])];
    let [_, (_, ds)] = parquet_tables(&files, &[col("id", DataType::Int32)]).await;
    assert_eq!(
        try_scan_rows(&ds, ScanContext::default()).await,
        Ok(vec!["1|0".to_string()])
    );
}

#[tokio::test]
async fn without_hms_partitions_files_outside_partition_directories_are_skipped() {
    // Directory discovery (no HMS partitions): a stray file at the table
    // root must not make the table unreadable; Trino ignores it.
    let t = Table::new();
    t.put("w/pt/stray.orc", orc_bytes(&[people(&[1])])).await;
    t.put("w/pt/ds=a/f.orc", orc_bytes(&[people(&[2])])).await;
    let table = orc_table(
        "s3://lake/w/pt",
        people_columns().into_iter().take(1).collect(),
    )
    .with_partition_columns(vec![col("ds", DataType::Utf8)]);
    let ds = t.open("pt", table).await;
    assert_eq!(scan_rows(&ds, ScanContext::default()).await, vec!["2|a"]);
}

/// A table partitioned by `ds` (varchar), one ORC file per directory.
async fn ds_partitioned(t: &Table, root: &str, dirs: &[(&str, i32)]) -> HiveTableProvider {
    for (dir, id) in dirs {
        t.put(&format!("{root}/{dir}/f.orc"), orc_bytes(&[people(&[*id])]))
            .await;
    }
    orc_table(
        &format!("s3://lake/{root}"),
        people_columns().into_iter().take(1).collect(),
    )
    .with_partition_columns(vec![col("ds", DataType::Utf8)])
}

#[tokio::test]
async fn hms_partitions_ignore_unregistered_directories_and_stray_files() {
    let t = Table::new();
    let table = ds_partitioned(&t, "w/hp", &[("ds=a", 1), ("ds=b", 2), ("ds=ghost", 3)]).await;
    // Files at the table root belong to no partition.
    t.put("w/hp/strayfile", orc_bytes(&[people(&[4])])).await;
    let table = table.with_partitions(vec![
        partition(&["a"], "s3://lake/w/hp/ds=a"),
        partition(&["b"], "s3://lake/w/hp/ds=b"),
    ]);
    let ds = t.open("hp", table).await;
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        vec!["1|a", "2|b"]
    );
}

#[tokio::test]
async fn hms_partition_outside_the_table_directory_is_read() {
    let t = Table::new();
    let table = ds_partitioned(&t, "w/hp", &[("ds=a", 1)]).await;
    // `ALTER TABLE ... ADD PARTITION ... LOCATION` in another bucket, under
    // a directory name that says nothing about the partition.
    put(&t.other, "elsewhere/data/f.orc", orc_bytes(&[people(&[5])])).await;
    let table = table.with_partitions(vec![
        partition(&["a"], "s3://lake/w/hp/ds=a"),
        partition(&["z"], "s3://other/elsewhere/data"),
    ]);
    let ds = t.open("hp", table).await;
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        vec!["1|a", "5|z"]
    );
}

#[tokio::test]
async fn hms_partition_without_location_uses_the_default_layout() {
    let t = Table::new();
    // Hive escapes '/' and ':' in partition directory names.
    t.put("w/dl/ds=x%2Fy%3Az/f.orc", orc_bytes(&[people(&[6])]))
        .await;
    t.put(
        "w/dl/ds=__HIVE_DEFAULT_PARTITION__/f.orc",
        orc_bytes(&[people(&[7])]),
    )
    .await;
    let table = orc_table(
        "s3://lake/w/dl/",
        people_columns().into_iter().take(1).collect(),
    )
    .with_partition_columns(vec![col("ds", DataType::Utf8)])
    .with_partitions(vec![
        partition(&["x/y:z"], ""),
        partition(&["__HIVE_DEFAULT_PARTITION__"], ""),
    ]);
    let ds = t.open("dl", table).await;
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        vec!["6|x/y:z", "7|NULL"]
    );
}

#[tokio::test]
async fn hms_partitions_empty_or_missing_data_read_as_empty() {
    let t = Table::new();
    let table = ds_partitioned(&t, "w/hp", &[("ds=a", 1)]).await;
    // A table with no registered partitions is empty, whatever its
    // directory holds; a registered partition with no files adds no rows.
    let ds = t.open("hp", table.clone().with_partitions(vec![])).await;
    assert!(scan_rows(&ds, ScanContext::default()).await.is_empty());
    let ds = t
        .open(
            "hp",
            table.with_partitions(vec![partition(&["b"], "s3://lake/w/hp/ds=b")]),
        )
        .await;
    assert!(scan_rows(&ds, ScanContext::default()).await.is_empty());
}

#[tokio::test]
async fn hms_partition_values_are_typed_and_validated() {
    let t = Table::new();
    t.put("w/ty/p=1/f.orc", orc_bytes(&[people(&[1])])).await;
    let table = |values: &[&str]| {
        orc_table(
            "s3://lake/w/ty",
            people_columns().into_iter().take(1).collect(),
        )
        .with_partition_columns(vec![col("p", DataType::Int32)])
        .with_partitions(vec![partition(values, "s3://lake/w/ty/p=1")])
    };
    let ds = t.open("ty", table(&["1"])).await;
    assert_eq!(scan_rows(&ds, ScanContext::default()).await, vec!["1|1"]);
    let err = t.try_open("ty", table(&["x"])).await.unwrap_err();
    assert!(err.contains("not a valid"), "{err}");
    let err = t.try_open("ty", table(&["1", "2"])).await.unwrap_err();
    assert!(err.contains("has 2 values"), "{err}");
}

#[tokio::test]
async fn transactional_tables_are_rejected() {
    let t = Table::new();
    let table = orc_table("s3://lake/w/acid", people_columns()).with_transactional(true);
    let err = t.try_open("acid", table).await.unwrap_err();
    assert!(err.contains("transactional (ACID)"), "{err}");
}

#[tokio::test]
async fn acid_directory_layout_is_rejected() {
    // An ACID table whose HMS flag was lost still must not be misread.
    let t = Table::new();
    t.put(
        "w/acid/delta_0000001_0000001_0000/bucket_00000",
        orc_bytes(&[people(&[1])]),
    )
    .await;
    let err = t
        .try_open("acid", orc_table("s3://lake/w/acid", people_columns()))
        .await
        .unwrap_err();
    assert!(
        err.contains("Hive ACID (transactional) tables are not supported"),
        "{err}"
    );
}

#[tokio::test]
async fn acid_orc_file_layout_is_rejected() {
    let t = Table::new();
    let fields = [
        ("operation", ArrowDataType::Int32),
        ("originalTransaction", ArrowDataType::Int64),
        ("bucket", ArrowDataType::Int32),
        ("rowId", ArrowDataType::Int64),
        ("currentTransaction", ArrowDataType::Int64),
        ("row", ArrowDataType::Int64),
    ];
    let schema = Arc::new(Schema::new(
        fields
            .iter()
            .map(|(n, t)| Field::new(*n, t.clone(), true))
            .collect::<Vec<_>>(),
    ));
    let columns: Vec<ArrayRef> = fields
        .iter()
        .map(|(_, t)| arrow::array::new_null_array(t, 1))
        .collect();
    t.put(
        "w/acid/bucket_00000",
        orc_bytes(&[RecordBatch::try_new(schema, columns).unwrap()]),
    )
    .await;
    let ds = t
        .open(
            "acid",
            orc_table("s3://lake/w/acid", vec![col("row", DataType::Int64)]),
        )
        .await;
    let err = try_scan_rows(&ds, ScanContext::default())
        .await
        .unwrap_err();
    assert!(err.contains("ACID"), "{err}");
}

#[tokio::test]
async fn unsupported_storage_format_is_rejected() {
    let t = Table::new();
    let table = HiveTableProvider::new(
        people_columns(),
        "s3://lake/w/text".to_string(),
        "org.apache.hadoop.mapred.TextInputFormat".to_string(),
    )
    .with_serde_lib("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe");
    let err = t.try_open("text", table).await.unwrap_err();
    assert!(err.contains("only Parquet and ORC"), "{err}");
}

#[tokio::test]
async fn provider_properties_carry_format_and_partitioning() {
    let table = orc_table("s3://lake/w/pt", people_columns())
        .with_partition_columns(vec![col("ds", DataType::Utf8)]);
    let p: HashMap<String, String> = table.properties();
    assert_eq!(p[props::INPUT_FORMAT], ORC_INPUT);
    assert_eq!(p[props::SERDE_LIB], ORC_SERDE);
    assert_eq!(p[props::PARTITION_COLUMNS], "1");
    assert!(!p.contains_key(props::PARTITIONS));
    assert!(!p.contains_key(props::TRANSACTIONAL));
    assert_eq!(table.schema().last().unwrap().name, "ds");

    // HMS partitions travel as JSON, distinguishing "none registered" from
    // "not fetched".
    let p = table.clone().with_partitions(vec![]).properties();
    assert_eq!(p[props::PARTITIONS], "[]");
    let parts = vec![partition(&["2024-01-01"], "s3://lake/w/pt/ds=2024-01-01")];
    let p = table.with_partitions(parts.clone()).properties();
    let decoded: Vec<HivePartition> = serde_json::from_str(&p[props::PARTITIONS]).unwrap();
    assert_eq!(decoded, parts);
}

/// Trino-written ORC file (Hive connector, default ZLIB), produced by
/// `CREATE TABLE hive.s.types AS SELECT * FROM (VALUES ...)` — see
/// `tests/fixtures/README.md`.
const TRINO_TYPES_ORC: &[u8] = include_bytes!("../tests/fixtures/trino_types.orc");

fn trino_types_columns() -> Vec<ColumnInfo> {
    let dec = |precision, scale| DataType::Decimal128 { precision, scale };
    vec![
        col("tiny", DataType::Int8),
        col("small", DataType::Int16),
        col("i", DataType::Int32),
        col("big", DataType::Int64),
        col("r", DataType::Float32),
        col("d", DataType::Float64),
        col("b", DataType::Boolean),
        col("s", DataType::Utf8),
        col("v", DataType::Utf8),
        col("bin", DataType::Binary),
        col("dec", dec(12, 2)),
        col("bigdec", dec(30, 10)),
        col("day", DataType::Date32),
        col(
            "ts",
            DataType::Timestamp {
                unit: arneb_common::types::TimeUnit::Microsecond,
                timezone: None,
            },
        ),
    ]
}

#[tokio::test]
async fn trino_written_orc_all_types() {
    let t = Table::new();
    t.put("w/types/f", TRINO_TYPES_ORC.to_vec()).await;
    let ds = t
        .open(
            "types",
            orc_table("s3://lake/w/types", trino_types_columns()),
        )
        .await;
    // Expected values are what Trino returns for the same table, including
    // its reading of the pre-1970 fractional timestamp
    // (`1969-12-31 23:59:59.999` comes back as `1970-01-01 00:00:00.999`).
    assert_eq!(
        scan_rows(&ds, ScanContext::default()).await,
        vec![
            "-128|-32768|-2147483648|-9223372036854775808|-1.5|-22500000000.0|false||é漢字|00ff|\
             -9999999999.99|-12345678901234567890.0123456789|1900-01-01|1970-01-01T00:00:00.999",
            "0|0|0|0|0.0|0.0|true|x|y|41|42.00|0.0000000000|1970-01-01|2262-04-11T23:47:16.854",
            "127|32767|2147483647|9223372036854775807|3.25|1e-300|true|hello|v||0.01|\
             1.0000000001|2024-02-29|2024-03-10T02:30:00.123",
            "NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL",
        ]
    );
}

/// `(id, ts)` with the timestamps as INT96 and no Arrow schema in the file,
/// the way Hive, Spark and Trino write Parquet: `9999-12-31` for even ids,
/// `0001-01-01` for odd ones.
fn int96_parquet(ids: &[i32]) -> Vec<u8> {
    use parquet::data_type::{Int32Type, Int96, Int96Type};
    let schema = parquet::schema::parser::parse_message_type(
        "message hive_schema { OPTIONAL INT32 id; OPTIONAL INT96 ts; }",
    )
    .unwrap();
    let mut buf = Vec::new();
    let mut file = parquet::file::writer::SerializedFileWriter::new(
        &mut buf,
        Arc::new(schema),
        Default::default(),
    )
    .unwrap();
    let mut group = file.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int32Type>()
        .write_batch(ids, Some(&vec![1; ids.len()]), None)
        .unwrap();
    column.close().unwrap();
    let days: Vec<Int96> = ids
        .iter()
        .map(|id| {
            // Julian day numbers, at midnight.
            let mut value = Int96::new();
            value.set_data(0, 0, if id % 2 == 0 { 5_373_484 } else { 1_721_426 });
            value
        })
        .collect();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int96Type>()
        .write_batch(&days, Some(&vec![1; ids.len()]), None)
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    file.close().unwrap();
    buf
}

#[tokio::test]
async fn parquet_int96_timestamps_outside_the_range_of_nanoseconds() {
    let micros = DataType::Timestamp {
        unit: arneb_common::types::TimeUnit::Microsecond,
        timezone: None,
    };
    let columns = vec![col("id", DataType::Int32), col("ts", micros)];
    let last_day = ScalarValue::Timestamp {
        value: 253_402_214_400_000_000, // 9999-12-31
        unit: arneb_common::types::TimeUnit::Microsecond,
        timezone: None,
    };

    let t = Table::new();
    t.put("w/plain/f0", int96_parquet(&[1, 2])).await;
    let plain = HiveTableProvider::new(
        columns.clone(),
        "s3://lake/w/plain".to_string(),
        PARQUET_INPUT.to_string(),
    );
    t.put("w/parts/p=1/f0", int96_parquet(&[1, 2])).await;
    let parts = HiveTableProvider::new(
        columns,
        "s3://lake/w/parts".to_string(),
        PARQUET_INPUT.to_string(),
    )
    .with_partition_columns(vec![col("p", DataType::Int32)])
    .with_partitions(vec![partition(&["1"], "s3://lake/w/parts/p=1")]);
    for (name, provider) in [("plain", plain), ("parts", parts)] {
        let ds = t.open(name, provider).await;
        let all = ScanContext::default().with_projection(vec![0, 1]);
        assert_eq!(
            scan_rows(&ds, all.clone()).await,
            ["1|0001-01-01T00:00:00", "2|9999-12-31T00:00:00"],
            "{name}"
        );
        // A pushed filter may leave rows to the filter above the scan, but
        // must not drop the row it asks for.
        let filtered = all.with_filters(vec![eq(1, "ts", last_day.clone())]);
        assert!(
            scan_rows(&ds, filtered)
                .await
                .contains(&"2|9999-12-31T00:00:00".to_string()),
            "{name}"
        );
    }
}

/// Columns of the table in `tests/fixtures/README.md`, read with
/// other fields in another order and in wider types.
fn trino_nested_columns() -> Vec<ColumnInfo> {
    let list = |t: DataType| DataType::List(Box::new(t));
    vec![
        col("id", DataType::Int64),
        col(
            "s",
            DataType::Struct(vec![
                ("C".into(), list(DataType::Int64)),
                ("added".into(), list(DataType::Utf8)),
                ("a".into(), DataType::Int64),
            ]),
        ),
        col(
            "m",
            DataType::Map(
                Box::new(DataType::Utf8),
                Box::new(DataType::Struct(vec![
                    ("n".into(), DataType::Int32),
                    ("v".into(), DataType::Int64),
                ])),
            ),
        ),
    ]
}

/// The rows as JSON, sorted.
fn json_rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut json = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::LineDelimited>(Vec::new());
    for batch in batches {
        json.write(batch).unwrap();
    }
    let json = String::from_utf8(json.into_inner()).unwrap();
    let mut rows: Vec<_> = json.lines().map(str::to_string).collect();
    rows.sort();
    rows
}

async fn scan_batches(ds: &Arc<dyn DataSource>) -> Vec<RecordBatch> {
    let mut batches = Vec::new();
    for p in 0..ds.partition_count() {
        let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
        batches.extend(collect_stream(stream).await.unwrap());
    }
    batches
}

#[tokio::test]
async fn nested_columns_are_read_by_field_name() {
    const FILE: &[u8] = include_bytes!("../tests/fixtures/trino_nested.orc");
    let null_or = |null: bool, value: String| if null { "null".into() } else { value };
    let mut expected: Vec<String> = (0..3000)
        .map(|i| {
            let a = null_or(i % 3 == 0, i.to_string());
            let c = null_or(i % 11 == 0, format!("[{i},null]"));
            let s = null_or(i % 7 == 0, format!(r#"{{"C":{c},"added":null,"a":{a}}}"#));
            let m = match i % 4 {
                0 => "null".to_string(),
                1 => "{}".to_string(),
                _ => format!(r#"{{"k":{{"n":null,"v":{i}}},"j":null}}"#),
            };
            format!(r#"{{"id":{i},"s":{s},"m":{m}}}"#)
        })
        .collect();
    expected.sort();

    // In splits that start and end inside the stripe.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = ObjectPath::from("f.orc");
    put(&store, "f.orc", FILE.to_vec()).await;
    let columns = trino_nested_columns();
    let fields: Vec<Field> = columns.iter().map(|c| Field::from(c.clone())).collect();
    let schema = Arc::new(Schema::new(fields));
    let mut batches = Vec::new();
    for split_idx in 0..3 {
        let stream = crate::orc::scan(crate::orc::OrcScan {
            store: &store,
            path: &path,
            data_columns: &columns,
            data_ordinals: None,
            projection: &[0, 1, 2],
            partition_values: &[],
            output_schema: schema.clone(),
            batch_size: 64,
            split_idx,
            splits_per_file: 3,
        })
        .await
        .unwrap();
        batches.extend(collect_stream(stream).await.unwrap());
    }
    assert_eq!(json_rows(&batches), expected);

    // The same rows in Parquet, with the file's own types.
    let mut file_columns = columns.clone();
    file_columns[1].data_type = DataType::Struct(vec![
        ("a".into(), DataType::Int32),
        ("B".into(), DataType::Utf8),
        ("c".into(), DataType::List(Box::new(DataType::Int32))),
    ]);
    file_columns[2].data_type = DataType::Map(
        Box::new(DataType::Utf8),
        Box::new(DataType::Struct(vec![("v".into(), DataType::Int32)])),
    );
    let t = Table::new();
    t.put("w/orc/f", FILE.to_vec()).await;
    let ds = t
        .open("orc", orc_table("s3://lake/w/orc", file_columns))
        .await;
    let batches = scan_batches(&ds).await;
    let mut parquet = Vec::new();
    let schema = batches[0].schema();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut parquet, schema, None).unwrap();
    for batch in &batches {
        writer.write(batch).unwrap();
    }
    writer.close().unwrap();
    t.put("w/parquet/f", parquet).await;
    let table = HiveTableProvider::new(
        columns,
        "s3://lake/w/parquet".to_string(),
        PARQUET_INPUT.to_string(),
    );
    let ds = t.open("parquet", table).await;
    assert_eq!(json_rows(&scan_batches(&ds).await), expected);
}

#[tokio::test]
async fn orc_incompatible_type_in_a_struct_is_a_clear_error() {
    const FILE: &[u8] = include_bytes!("../tests/fixtures/trino_nested.orc");
    let t = Table::new();
    t.put("w/nested/f", FILE.to_vec()).await;
    let mut columns = trino_nested_columns();
    columns[1].data_type = DataType::Struct(vec![("b".into(), DataType::Int64)]);
    let ds = t
        .open("nested", orc_table("s3://lake/w/nested", columns))
        .await;
    let err = try_scan_rows(&ds, ScanContext::default())
        .await
        .unwrap_err();
    assert!(err.contains("column 's' has ORC type"), "{err}");
}
