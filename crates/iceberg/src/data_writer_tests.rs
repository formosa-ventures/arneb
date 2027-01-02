//! Files are written to an in-memory store and read back through the scan
//! path a query uses.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as Atomic};

use arneb_common::stream::collect_stream;
use arneb_common::types::{ScalarValue, TableReference, TimeUnit};
use arneb_execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
use arneb_execution::{column_info_to_arrow_schema, ScanContext};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int32Array, Int64Array, Scalar, StringArray,
    TimestampMicrosecondArray,
};
use arrow::compute::kernels::cmp;
use arrow::compute::{concat_batches, filter_record_batch};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use serde_json::json;

use super::*;
use crate::catalog::METADATA_LOCATION_PARAM;
use crate::datasource::create_data_source;
use crate::manifest_writer::{
    write_manifest, write_manifest_list, ManifestInfo, ManifestListEntry, ManifestListInfo,
};

const TABLE: &str = "s3://warehouse/db/t";
const DATA: &str = "s3://warehouse/db/t/data/q1";

fn column(id: i32, name: &str, ty: &str) -> serde_json::Value {
    json!({"id": id, "name": name, "required": false, "type": ty})
}

fn fields(columns: &[serde_json::Value]) -> Vec<IcebergField> {
    serde_json::from_value(json!(columns)).unwrap()
}

/// An in-memory store that counts, and can fail, what an upload does.
#[derive(Debug, Default)]
struct Store {
    inner: InMemory,
    /// Uploads in parts that were begun and neither completed nor aborted.
    unfinished: Arc<AtomicUsize>,
    begun: AtomicUsize,
    fail_parts: Arc<AtomicBool>,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "test store")
    }
}

#[derive(Debug)]
struct CountedUpload {
    inner: Box<dyn MultipartUpload>,
    unfinished: Arc<AtomicUsize>,
    fail: Arc<AtomicBool>,
}

#[async_trait]
impl MultipartUpload for CountedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if self.fail.load(Atomic::SeqCst) {
            return Box::pin(async {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: "the disk is on fire".into(),
                })
            });
        }
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let result = self.inner.complete().await?;
        self.unfinished.fetch_sub(1, Atomic::SeqCst);
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.unfinished.fetch_sub(1, Atomic::SeqCst);
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.begun.fetch_add(1, Atomic::SeqCst);
        self.unfinished.fetch_add(1, Atomic::SeqCst);
        Ok(Box::new(CountedUpload {
            inner: self.inner.put_multipart_opts(path, opts).await?,
            unfinished: Arc::clone(&self.unfinished),
            fail: Arc::clone(&self.fail_parts),
        }))
    }

    async fn get_opts(&self, path: &ObjectPath, o: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(path, o).await
    }

    async fn get_ranges(
        &self,
        path: &ObjectPath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(paths)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

struct Env {
    store: Arc<Store>,
    storage: Arc<StorageRegistry>,
}

impl Env {
    fn new() -> Self {
        let store = Arc::new(Store::default());
        let storage = StorageRegistry::new();
        let key = arneb_connectors::StorageUri::parse(TABLE)
            .unwrap()
            .cache_key();
        storage.register_store(&key, Arc::clone(&store) as Arc<dyn ObjectStore>);
        Self {
            store,
            storage: Arc::new(storage),
        }
    }

    fn writer(&self, fields: &[IcebergField], limits: Limits) -> Box<IcebergDataWriter> {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        self.writer_in(fields, limits, &pool)
    }

    fn writer_in(
        &self,
        fields: &[IcebergField],
        limits: Limits,
        pool: &Arc<dyn MemoryPool>,
    ) -> Box<IcebergDataWriter> {
        self.partitioned(&json!([]), fields, limits, pool)
    }

    fn partitioned(
        &self,
        spec: &serde_json::Value,
        fields: &[IcebergField],
        limits: Limits,
        pool: &Arc<dyn MemoryPool>,
    ) -> Box<IcebergDataWriter> {
        let partitioning = Partitioning::new(&json!({"fields": spec}), fields).unwrap();
        let mut writer =
            IcebergDataWriter::new(&self.storage, DATA, fields, partitioning, pool).unwrap();
        writer.limits = limits;
        Box::new(writer)
    }

    async fn stored(&self) -> usize {
        use futures::StreamExt;
        self.store.inner.list(None).count().await
    }

    async fn footer(&self, file: &NewDataFile) -> ParquetMetaData {
        let (store, path) = resolve(&self.storage, &file.file_path).unwrap();
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(bytes.len() as i64, file.file_size_in_bytes);
        parquet::file::metadata::ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .unwrap()
    }

    /// Makes `files` a snapshot with this crate's manifest writers, and
    /// returns the table's properties.
    async fn commit(
        &self,
        columns: &[serde_json::Value],
        files: &[NewDataFile],
    ) -> HashMap<String, String> {
        self.commit_partitioned(columns, &json!([]), files).await
    }

    async fn commit_partitioned(
        &self,
        columns: &[serde_json::Value],
        spec: &serde_json::Value,
        files: &[NewDataFile],
    ) -> HashMap<String, String> {
        let put = |uri: String, bytes: Vec<u8>| async move {
            let (store, path) = resolve(&self.storage, &uri).unwrap();
            store.put(&path, bytes.into()).await.unwrap();
            uri
        };
        let schema = json!({"type": "struct", "schema-id": 0, "fields": columns});
        let spec = json!({"spec-id": 0, "fields": spec});
        let info = ManifestInfo {
            content: crate::manifest::ManifestContent::Data,
            snapshot_id: 7,
            schema: &schema,
            partition_spec: &spec,
        };
        let manifest = write_manifest(&info, files).unwrap();
        let length = manifest.len();
        let path = put(format!("{TABLE}/metadata/m0.avro"), manifest).await;
        let list = ManifestListInfo {
            snapshot_id: 7,
            parent_snapshot_id: None,
            sequence_number: 1,
        };
        let entry = ManifestListEntry::of_append(path, length, &info, files, &list).unwrap();
        let list = write_manifest_list(&list, &[entry]).unwrap();
        let list = put(format!("{TABLE}/metadata/l.avro"), list).await;
        let metadata = json!({
            "format-version": 2, "location": TABLE, "current-schema-id": 0,
            "schemas": [schema], "default-spec-id": 0, "partition-specs": [spec],
            "current-snapshot-id": 7,
            "snapshots": [{"snapshot-id": 7, "manifest-list": list}],
        });
        let location = format!("{TABLE}/metadata/v1.metadata.json");
        let location = put(location, metadata.to_string().into_bytes()).await;
        HashMap::from([(METADATA_LOCATION_PARAM.to_owned(), location)])
    }

    async fn scan(&self, table: &HashMap<String, String>, filters: Vec<PlanExpr>) -> RecordBatch {
        let source = create_data_source(&self.storage, &TableReference::table("t"), table)
            .await
            .unwrap();
        let schema = column_info_to_arrow_schema(&source.schema());
        let ctx = ScanContext::default().with_filters(filters);
        let mut batches = Vec::new();
        for partition in 0..source.partition_count() {
            let stream = source.scan(&ctx, partition).await.unwrap();
            batches.extend(collect_stream(stream).await.unwrap());
        }
        concat_batches(&schema, &batches).unwrap()
    }
}

fn described(files: &[WrittenFile]) -> Vec<NewDataFile> {
    files
        .iter()
        .map(|f| serde_json::from_value(f.state.clone()).unwrap())
        .collect()
}

fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
    let names = [
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n",
    ];
    RecordBatch::try_from_iter_with_nullable(
        columns
            .into_iter()
            .zip(names)
            .map(|(column, name)| (name, column, true)),
    )
    .unwrap()
}

fn decimals(values: Vec<Option<i128>>, precision: u8) -> ArrayRef {
    let array = Decimal128Array::from(values);
    Arc::new(array.with_precision_and_scale(precision, 2).unwrap())
}

#[tokio::test]
async fn every_type_is_read_back_with_its_bounds() {
    let columns = [
        column(11, "flag", "boolean"),
        column(12, "i", "int"),
        column(13, "l", "long"),
        column(14, "f", "float"),
        column(15, "d", "double"),
        column(16, "d9", "decimal(9,2)"),
        column(17, "d18", "decimal(18,2)"),
        column(18, "d38", "decimal(38,2)"),
        column(19, "day", "date"),
        column(20, "ts", "timestamp"),
        column(21, "tz", "timestamptz"),
        column(22, "s", "string"),
        column(23, "bin", "binary"),
        column(24, "id", "uuid"),
    ];
    let times = TimestampMicrosecondArray::from(vec![Some(-5), None, Some(1_000_000)]);
    let uuids: Vec<Option<&[u8]>> = vec![Some(&[7; 16]), None, Some(&[255; 16])];
    let rows = batch(vec![
        Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        Arc::new(Int32Array::from(vec![Some(-3), None, Some(9)])),
        Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(5)])),
        Arc::new(Float32Array::from(vec![Some(f32::NAN), None, Some(1.5)])),
        Arc::new(Float64Array::from(vec![Some(-0.0), None, Some(2.5)])),
        decimals(vec![Some(-150), None, Some(1)], 9),
        decimals(vec![Some(-1), None, Some(128)], 18),
        decimals(vec![Some(-(10i128.pow(37))), None, Some(0)], 38),
        Arc::new(Date32Array::from(vec![Some(-1), None, Some(20000)])),
        Arc::new(times.clone()),
        Arc::new(times.with_timezone("UTC")),
        Arc::new(StringArray::from(vec![Some("é"), None, Some("a")])),
        Arc::new(BinaryArray::from(vec![
            Some(&b"\xff\x00"[..]),
            None,
            Some(b""),
        ])),
        Arc::new(BinaryArray::from(uuids)),
    ]);
    let env = Env::new();
    let mut writer = env.writer(&fields(&columns), Limits::default());
    writer.write(rows.clone()).await.unwrap();
    let written = writer.finish().await.unwrap();
    assert_eq!((written.len(), written[0].rows), (1, 3));
    let files = described(&written);
    let file = &files[0];
    assert!(file.file_path.starts_with(&format!("{DATA}/")));
    assert_eq!(file.split_offsets, [4]);

    let bounds: Vec<_> = file
        .column_stats
        .iter()
        .map(|s| {
            assert_eq!((s.values, s.nulls, s.nans), (Some(3), Some(1), None));
            assert!(file.column_sizes[&s.field_id] > 0);
            (s.field_id, s.lower.as_deref(), s.upper.as_deref())
        })
        .collect();
    let (min, max) = (i64::MIN.to_le_bytes(), 5i64.to_le_bytes());
    let (early, late) = ((-5i64).to_le_bytes(), 1_000_000i64.to_le_bytes());
    let (day, last_day) = ((-1i32).to_le_bytes(), 20000i32.to_le_bytes());
    let huge = (-(10i128.pow(37))).to_be_bytes();
    type Bound<'a> = Option<&'a [u8]>;
    let expected: [(i32, Bound, Bound); 14] = [
        (11, Some(&[0]), Some(&[1])),
        (12, Some(&[0xFD, 0xFF, 0xFF, 0xFF]), Some(&[9, 0, 0, 0])),
        (13, Some(&min), Some(&max)),
        (14, None, None),
        (15, None, None),
        (16, Some(&[0xFF, 0x6A]), Some(&[1])),
        (17, Some(&[0xFF]), Some(&[0, 0x80])),
        (18, Some(minimal_twos_complement(&huge)), Some(&[0])),
        (19, Some(&day), Some(&last_day)),
        (20, Some(&early), Some(&late)),
        (21, Some(&early), Some(&late)),
        (22, Some(b"a"), Some("é".as_bytes())),
        (23, None, None),
        (24, None, None),
    ];
    assert_eq!(bounds, expected);

    let footer = env.footer(file).await;
    let schema = footer.file_metadata().schema_descr();
    for (i, field) in columns.iter().enumerate() {
        let info = schema.column(i).self_type().get_basic_info().clone();
        assert_eq!(json!(info.id()), field["id"]);
        assert_eq!(json!(info.name()), field["name"]);
    }
    assert_eq!(
        schema.column(13).logical_type_ref(),
        Some(&LogicalType::Uuid)
    );

    let table = env.commit(&columns, &files).await;
    let read = env.scan(&table, Vec::new()).await;
    for (i, (got, want)) in read.columns().iter().zip(rows.columns()).enumerate() {
        // NaN equals itself here, as arrays compare floats by their bits.
        assert_eq!(got, want, "column {i}");
    }
}

#[test]
fn long_strings_are_cut_and_rounded_up() {
    let bound = |s: &str, upper| {
        Extreme::String(s.into())
            .encode(&IcebergType::String, upper)
            .map(|b| String::from_utf8(b.into()).unwrap())
    };
    let exact = "0123456789abcdef";
    assert_eq!(bound(exact, true).unwrap(), exact);
    let long = format!("{exact}tail");
    assert_eq!(bound(&long, false).unwrap(), exact);
    assert_eq!(bound(&long, true).unwrap(), "0123456789abcdeg");
    // Characters are counted, not bytes.
    let wide = "é".repeat(17);
    assert_eq!(bound(&wide, false).unwrap(), "é".repeat(16));
    // Nothing is greater than the greatest character.
    let top = "\u{10FFFF}".repeat(17);
    assert_eq!(bound(&top, true), None);
    assert_eq!(bound(&top, false).unwrap(), "\u{10FFFF}".repeat(16));
}

#[tokio::test]
async fn statistics_cover_every_row_group() {
    let columns = [column(1, "a", "long"), column(2, "b", "string")];
    let env = Env::new();
    // Every batch closes its row group.
    let limits = Limits {
        row_group_bytes: 1,
        pending_bytes: 0,
        ..Default::default()
    };
    let mut writer = env.writer(&fields(&columns), limits);
    let long = "z".repeat(100);
    for (n, s) in [
        (Some(5), None),
        (None, Some("m")),
        (Some(-2), Some(long.as_str())),
    ] {
        writer
            .write(batch(vec![
                Arc::new(Int64Array::from(vec![n])),
                Arc::new(StringArray::from(vec![s])),
            ]))
            .await
            .unwrap();
    }
    let files = described(&writer.finish().await.unwrap());
    assert_eq!(env.footer(&files[0]).await.num_row_groups(), 3);
    assert_eq!(files[0].split_offsets.len(), 3);
    assert!(files[0].split_offsets.is_sorted());
    let [a, b] = files[0].column_stats.as_slice() else {
        panic!()
    };
    assert_eq!((a.values, a.nulls), (Some(3), Some(1)));
    assert_eq!(a.lower.as_deref(), Some(&(-2i64).to_le_bytes()[..]));
    assert_eq!(a.upper.as_deref(), Some(&5i64.to_le_bytes()[..]));
    assert_eq!(b.lower.as_deref(), Some(&b"m"[..]));
    let upper = format!("{}{{", "z".repeat(15));
    assert_eq!(b.upper.as_deref(), Some(upper.as_bytes()));
}

/// A repeatable stream of numbers without a pattern.
struct Numbers(u64);

impl Numbers {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % below
    }

    fn string(&mut self) -> String {
        const CHARS: [char; 6] = ['a', 'b', 'é', '\u{D7FF}', '\u{E000}', '\u{10FFFF}'];
        let length = self.next(22);
        // Long equal starts, so that cut bounds matter.
        let same = CHARS[self.next(6) as usize];
        (0..length)
            .map(|i| {
                if i < 15 {
                    same
                } else {
                    CHARS[self.next(6) as usize]
                }
            })
            .collect()
    }
}

/// Rows a filter keeps are the same whether files are skipped by the
/// statistics this writer recorded or not.
#[tokio::test]
async fn statistics_never_hide_a_row() {
    let columns = [
        column(1, "n", "int"),
        column(2, "s", "string"),
        column(3, "d", "decimal(30,2)"),
        column(4, "x", "double"),
    ];
    let env = Env::new();
    let mut numbers = Numbers(42);
    let mut files = Vec::new();
    for _ in 0..30 {
        let mut writer = env.writer(&fields(&columns), Limits::default());
        let base = numbers.next(50) as i32 - 25;
        for _ in 0..2 {
            let rows = 1 + numbers.next(3) as usize;
            let mut make =
                |null: u64| -> Vec<bool> { (0..rows).map(|_| numbers.next(null) == 0).collect() };
            let nulls = make(3);
            let n = nulls
                .iter()
                .map(|null| (!null).then(|| base + numbers.next(6) as i32));
            let n = Int32Array::from_iter(n);
            let s = nulls.iter().map(|null| (!null).then(|| numbers.string()));
            let s = StringArray::from_iter(s);
            let d = decimals(
                n.iter()
                    .map(|n| Some(i128::from(n?) * 10i128.pow(20)))
                    .collect(),
                30,
            );
            let x = n.iter().map(|n| match n? {
                n if n % 5 == 0 => Some(f64::NAN),
                n => Some(f64::from(n)),
            });
            let x = Float64Array::from_iter(x);
            let columns: Vec<ArrayRef> = vec![Arc::new(n), Arc::new(s), d, Arc::new(x)];
            writer.write(batch(columns)).await.unwrap();
        }
        files.extend(described(&writer.finish().await.unwrap()));
    }
    let table = env.commit(&columns, &files).await;
    let all = env.scan(&table, Vec::new()).await;
    assert_eq!(
        all.num_rows() as i64,
        files.iter().map(|f| f.record_count).sum::<i64>()
    );

    let mut skipped = 0;
    for _ in 0..60 {
        let (row, index) = (
            numbers.next(all.num_rows() as u64) as usize,
            numbers.next(4) as usize,
        );
        let column = all.column(index);
        if column.is_null(row) {
            continue;
        }
        let value = column.slice(row, 1);
        let floats = value.as_primitive_opt::<arrow::datatypes::Float64Type>();
        // What a comparison with NaN keeps is not the statistics' business.
        if floats.is_some_and(|x| x.value(0).is_nan()) {
            continue;
        }
        let literal = match index {
            0 => ScalarValue::Int32(value.as_primitive::<arrow::datatypes::Int32Type>().value(0)),
            1 => ScalarValue::Utf8(value.as_string::<i32>().value(0).to_owned()),
            2 => ScalarValue::Decimal128 {
                value: value
                    .as_primitive::<arrow::datatypes::Decimal128Type>()
                    .value(0),
                precision: 30,
                scale: 2,
            },
            _ => ScalarValue::Float64(
                value
                    .as_primitive::<arrow::datatypes::Float64Type>()
                    .value(0),
            ),
        };
        for op in [BinaryOp::Eq, BinaryOp::Lt, BinaryOp::GtEq] {
            // The filter runs again above a scan, so compare after it.
            let keep = |rows: &RecordBatch| {
                let (column, value) = (rows.column(index), Scalar::new(value.clone()));
                let mask = match op {
                    BinaryOp::Eq => cmp::eq(column, &value),
                    BinaryOp::Lt => cmp::lt(column, &value),
                    _ => cmp::gt_eq(column, &value),
                };
                let kept = filter_record_batch(rows, &mask.unwrap()).unwrap();
                // Arrow's comparison puts NaN above every number. In SQL it
                // is neither above nor below one, and scans leave it out.
                let x = kept
                    .column(3)
                    .as_primitive::<arrow::datatypes::Float64Type>();
                let is_number = x.iter().map(|x| Some(index != 3 || !x?.is_nan()));
                filter_record_batch(&kept, &BooleanArray::from_iter(is_number)).unwrap()
            };
            let filter = PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index,
                    name: "c".into(),
                    span: None,
                }),
                op,
                right: Box::new(PlanExpr::Literal {
                    value: literal.clone(),
                    span: None,
                }),
                span: None,
            };
            let scanned = env.scan(&table, vec![filter]).await;
            skipped += usize::from(scanned.num_rows() < all.num_rows());
            assert_eq!(
                keep(&scanned),
                keep(&all),
                "column {index} {op:?} {literal:?}"
            );
        }
    }
    assert!(skipped > 0, "no filter skipped anything");
}

fn noise(rows: usize, numbers: &mut Numbers) -> RecordBatch {
    batch(vec![Arc::new(Int64Array::from_iter_values((0..rows).map(
        |_| (numbers.next(1 << 31) << 31 | numbers.next(1 << 31)) as i64,
    )))])
}

fn small_limits() -> Limits {
    Limits {
        file_bytes: 400_000,
        row_group_bytes: 100_000,
        pending_bytes: 10_000,
        min_row_group_bytes: 10_000,
        part_bytes: 32_000,
        parts: 2,
        ..Default::default()
    }
}

#[tokio::test]
async fn large_writes_roll_over_and_upload_in_parts() {
    let columns = [column(1, "a", "long")];
    let env = Env::new();
    let mut writer = env.writer(&fields(&columns), small_limits());
    let mut numbers = Numbers(1);
    let batches: Vec<_> = (0..100).map(|_| noise(1000, &mut numbers)).collect();
    for b in &batches {
        writer.write(b.clone()).await.unwrap();
    }
    let files = described(&writer.finish().await.unwrap());
    // 800 KB that zstd cannot shrink.
    assert!(files.len() >= 2, "{}", files.len());
    assert!(files.iter().all(|f| f.file_size_in_bytes < 520_000));
    assert!(files[0].split_offsets.len() >= 3);
    assert_eq!(env.store.begun.load(Atomic::SeqCst), files.len());
    assert_eq!(env.store.unfinished.load(Atomic::SeqCst), 0);

    let table = env.commit(&columns, &files).await;
    let read = env.scan(&table, Vec::new()).await;
    let sorted = |b: &RecordBatch| {
        let mut v = b
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .values()
            .to_vec();
        v.sort_unstable();
        v
    };
    let all = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(sorted(&read), sorted(&all));
}

/// Short of memory, the writer closes row groups early instead of failing,
/// and gives everything back.
#[tokio::test]
async fn a_small_memory_limit_makes_smaller_row_groups() {
    let columns = [column(1, "a", "long")];
    let limits = Limits {
        file_bytes: usize::MAX,
        row_group_bytes: 4_000_000,
        ..small_limits()
    };
    let mut groups = Vec::new();
    for limit in [usize::MAX, 300_000] {
        let env = Env::new();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let mut writer = env.writer_in(&fields(&columns), limits, &pool);
        let mut numbers = Numbers(2);
        for _ in 0..100 {
            writer.write(noise(1000, &mut numbers)).await.unwrap();
            assert!(pool.reserved() > 0);
        }
        let files = described(&writer.finish().await.unwrap());
        assert_eq!(pool.reserved(), 0);
        assert_eq!(files[0].record_count, 100_000);
        groups.push(env.footer(&files[0]).await.num_row_groups());
    }
    assert_eq!(groups[0], 1);
    assert!((2..50).contains(&groups[1]), "{groups:?}");
}

#[tokio::test]
async fn nothing_to_write_makes_no_file() {
    let env = Env::new();
    let mut writer = env.writer(&fields(&[column(1, "a", "long")]), Limits::default());
    writer.write(noise(0, &mut Numbers(0))).await.unwrap();
    assert!(writer.finish().await.unwrap().is_empty());
    assert_eq!(env.stored().await, 0);
}

#[tokio::test]
async fn an_aborted_write_leaves_nothing_behind() {
    let env = Env::new();
    let mut writer = env.writer(&fields(&[column(1, "a", "long")]), small_limits());
    let mut numbers = Numbers(3);
    // One finished file, and one in the middle of its upload.
    while writer.done.is_empty() || env.store.unfinished.load(Atomic::SeqCst) == 0 {
        writer.write(noise(1000, &mut numbers)).await.unwrap();
    }
    assert_eq!(env.stored().await, 1);
    writer.abort().await;
    assert_eq!(env.stored().await, 0);
    assert_eq!(env.store.unfinished.load(Atomic::SeqCst), 0);
}

/// A cancelled query drops its writer.
#[tokio::test]
async fn a_dropped_writer_ends_its_upload() {
    let env = Env::new();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
    let mut writer = env.writer_in(&fields(&[column(1, "a", "long")]), small_limits(), &pool);
    let mut numbers = Numbers(4);
    while env.store.unfinished.load(Atomic::SeqCst) == 0 {
        writer.write(noise(1000, &mut numbers)).await.unwrap();
    }
    drop(writer);
    assert_eq!(pool.reserved(), 0);
    for _ in 0..1000 {
        if env.store.unfinished.load(Atomic::SeqCst) == 0 {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the upload was left open");
}

#[tokio::test]
async fn a_failed_upload_fails_the_write() {
    let env = Env::new();
    env.store.fail_parts.store(true, Atomic::SeqCst);
    let mut writer = env.writer(&fields(&[column(1, "a", "long")]), small_limits());
    let mut numbers = Numbers(5);
    let mut error = None;
    for _ in 0..100 {
        if let Err(e) = writer.write(noise(1000, &mut numbers)).await {
            error = Some(e.to_string());
            break;
        }
    }
    let error = error.expect("every part failed");
    assert!(error.contains(DATA) && error.contains("on fire"), "{error}");
    writer.abort().await;
    assert_eq!(env.store.unfinished.load(Atomic::SeqCst), 0);
    assert_eq!(env.stored().await, 0);
}

#[tokio::test]
async fn values_and_types_that_do_not_fit_are_refused() {
    let env = Env::new();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    for ty in [
        json!("time"),
        json!("timestamp_ns"),
        json!({"type": "struct", "fields": []}),
    ] {
        let column = json!({"id": 1, "name": "odd", "required": false, "type": ty});
        let none = Partitioning::new(&json!({"fields": []}), &[]).unwrap();
        let e = IcebergDataWriter::new(&env.storage, DATA, &fields(&[column]), none, &pool);
        let e = e.err().unwrap().to_string();
        assert!(e.contains("'odd'"), "{e}");
    }

    let required = json!({"id": 1, "name": "a", "required": true, "type": "long"});
    let mut writer = env.writer(&fields(&[required]), Limits::default());
    let nulls: ArrayRef = Arc::new(Int64Array::from(vec![None::<i64>]));
    assert!(writer.write(batch(vec![nulls])).await.is_err());

    let mut writer = env.writer(&fields(&[column(1, "a", "uuid")]), Limits::default());
    let short: ArrayRef = Arc::new(BinaryArray::from(vec![&b"short"[..]]));
    assert!(writer.write(batch(vec![short])).await.is_err());
    writer.abort().await;
    assert_eq!(env.stored().await, 0);
}

#[test]
fn a_description_survives_the_wire() {
    let file = NewDataFile {
        file_path: "s3://b/f.parquet".into(),
        column_sizes: [(1, 2)].into(),
        column_stats: vec![ColumnStats {
            field_id: 1,
            lower: Some([0, 255].into()),
            nulls: Some(i64::MAX),
            ..Default::default()
        }],
        ..Default::default()
    };
    let json = serde_json::to_string(&file).unwrap();
    assert_eq!(serde_json::from_str::<NewDataFile>(&json).unwrap(), file);
}

// ---------------------------------------------------------------------------
// Partitions
// ---------------------------------------------------------------------------

fn unbounded() -> Arc<dyn MemoryPool> {
    Arc::new(UnboundedMemoryPool::new())
}

fn partition_by(columns: &[(i32, &str)]) -> serde_json::Value {
    let fields = (1000..).zip(columns).map(|(id, (source, transform))| {
        json!({"source-id": source, "field-id": id, "name": format!("p{id}"), "transform": transform})
    });
    fields.collect()
}

fn longs(values: impl IntoIterator<Item = i64>) -> RecordBatch {
    batch(vec![Arc::new(Int64Array::from_iter_values(values))])
}

/// Rows of every partition come back, and a filter on the column loses none.
#[tokio::test]
async fn partitioned_rows_are_read_back_by_every_transform() {
    let columns = [
        column(1, "a", "long"),
        column(2, "b", "string"),
        column(3, "c", "timestamptz"),
        column(4, "d", "decimal(9, 2)"),
        column(5, "e", "date"),
    ];
    let longs = [i64::MIN, -11, -10, -1, 0, 1, 9, 10, i64::MAX];
    let strings = [
        "",
        "a",
        "abc",
        "abd",
        "\u{6f22}\u{5b57}\u{1F600}x",
        "\u{6f22}\u{5b57}\u{1F600}y",
    ];
    let hour = 3_600_000_000i64;
    let times = [-hour * 24 * 400, -1, 0, 1, hour - 1, hour, hour * 24 * 366];
    let some = |i: usize| !i.is_multiple_of(11);
    let rows = 120;
    let column_of = |f: &dyn Fn(usize) -> i64| -> Vec<Option<i64>> {
        (0..rows).map(|i| some(i).then(|| f(i))).collect()
    };
    let all = batch(vec![
        Arc::new(Int64Array::from(column_of(&|i| longs[i % longs.len()]))),
        Arc::new(StringArray::from_iter(
            (0..rows).map(|i| some(i).then(|| strings[i % strings.len()])),
        )),
        Arc::new(
            TimestampMicrosecondArray::from(column_of(&|i| times[i % times.len()]))
                .with_timezone("UTC"),
        ),
        decimals(
            (0..rows)
                .map(|i| some(i).then(|| (i as i128 - 60) * 37))
                .collect(),
            9,
        ),
        Arc::new(Date32Array::from_iter(
            (0..rows).map(|i| some(i).then(|| (i as i32 - 60) * 40)),
        )),
    ]);
    for (source, transform) in [
        (1, "identity"),
        (1, "bucket[4]"),
        (1, "truncate[10]"),
        (2, "identity"),
        (2, "bucket[3]"),
        (2, "truncate[3]"),
        (3, "identity"),
        (3, "year"),
        (3, "month"),
        (3, "day"),
        (3, "hour"),
        (3, "bucket[5]"),
        (4, "identity"),
        (4, "bucket[7]"),
        (4, "truncate[50]"),
        (5, "year"),
        (5, "month"),
        (5, "day"),
        (5, "bucket[5]"),
        (5, "void"),
    ] {
        let env = Env::new();
        let spec = partition_by(&[(source, transform)]);
        let limits = Limits {
            open_files: 1000,
            ..Limits::default()
        };
        let mut writer = env.partitioned(&spec, &fields(&columns), limits, &unbounded());
        for start in (0..rows).step_by(40) {
            writer.write(all.slice(start, 40)).await.unwrap();
        }
        let files = described(&writer.finish().await.unwrap());
        let partitions: std::collections::HashSet<_> = files.iter().map(|f| &f.partition).collect();
        assert_eq!(partitions.len(), files.len(), "{transform}");
        assert_eq!(files.len() == 1, transform == "void");
        let table = env.commit_partitioned(&columns, &spec, &files).await;
        assert_eq!(env.scan(&table, Vec::new()).await.num_rows(), rows);

        let index = source as usize - 1;
        for row in (1..rows).step_by(9) {
            let value = all.column(index).slice(row, 1);
            if value.is_null(0) {
                continue;
            }
            let literal = literal(&value);
            for op in [BinaryOp::Eq, BinaryOp::Lt, BinaryOp::GtEq] {
                // The filter runs again above a scan, so compare after it.
                let kept = |rows: &RecordBatch| {
                    let (column, value) = (rows.column(index), Scalar::new(value.clone()));
                    let mask = match op {
                        BinaryOp::Eq => cmp::eq(column, &value),
                        BinaryOp::Lt => cmp::lt(column, &value),
                        _ => cmp::gt_eq(column, &value),
                    };
                    mask.unwrap().true_count()
                };
                let filter = PlanExpr::BinaryOp {
                    left: Box::new(PlanExpr::Column {
                        index,
                        name: "c".into(),
                        span: None,
                    }),
                    op,
                    right: Box::new(PlanExpr::Literal {
                        value: literal.clone(),
                        span: None,
                    }),
                    span: None,
                };
                let scanned = env.scan(&table, vec![filter]).await;
                assert_eq!(
                    kept(&scanned),
                    kept(&all),
                    "{transform} of column {source}: {op:?} {literal:?}"
                );
            }
        }
    }
}

fn literal(value: &ArrayRef) -> ScalarValue {
    use arrow::datatypes::{Date32Type, Decimal128Type, Int64Type, TimestampMicrosecondType};
    match value.data_type() {
        ArrowDataType::Int64 => ScalarValue::Int64(value.as_primitive::<Int64Type>().value(0)),
        ArrowDataType::Utf8 => ScalarValue::Utf8(value.as_string::<i32>().value(0).to_owned()),
        ArrowDataType::Date32 => ScalarValue::Date32(value.as_primitive::<Date32Type>().value(0)),
        ArrowDataType::Decimal128(precision, scale) => ScalarValue::Decimal128 {
            value: value.as_primitive::<Decimal128Type>().value(0),
            precision: *precision,
            scale: *scale,
        },
        _ => ScalarValue::Timestamp {
            value: value.as_primitive::<TimestampMicrosecondType>().value(0),
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        },
    }
}

fn by_a(limits: Limits, env: &Env, pool: &Arc<dyn MemoryPool>) -> Box<IcebergDataWriter> {
    let columns = fields(&[column(1, "a", "long")]);
    env.partitioned(&partition_by(&[(1, "identity")]), &columns, limits, pool)
}

/// The files that have waited longest make room; their partitions may come
/// again, but not all the time.
#[tokio::test]
async fn open_files_are_limited() {
    let limits = Limits {
        open_files: 8,
        reopened: 20,
        ..Limits::default()
    };
    // In order, any number of partitions is fine.
    let env = Env::new();
    let mut writer = by_a(limits, &env, &unbounded());
    for start in 0..50 {
        let batch = longs(start * 2..start * 2 + 4);
        writer.write(batch).await.unwrap();
        assert!(writer.open.len() <= 8);
    }
    let files = described(&writer.finish().await.unwrap());
    let rows: i64 = files.iter().map(|f| f.record_count).sum();
    assert_eq!(rows, 200);
    // Two batches share two partitions; those files were still open.
    assert_eq!(files.len(), 102);

    // Back and forth, it is not.
    let env = Env::new();
    let mut writer = by_a(limits, &env, &unbounded());
    let mut failed = None;
    for _ in 0..10 {
        if let Err(e) = writer.write(longs(0..16)).await {
            failed = Some(e.to_string());
            break;
        }
    }
    assert!(failed.unwrap().contains("ORDER BY"));
    writer.abort().await;
    assert_eq!(env.stored().await, 0);
}

/// Short of memory, files of partitions end early instead of failing.
#[tokio::test]
async fn partitions_share_the_memory() {
    let env = Env::new();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1_500_000));
    let columns = [column(1, "a", "long"), column(2, "b", "long")];
    let spec = partition_by(&[(1, "identity")]);
    let mut writer = env.partitioned(&spec, &fields(&columns), small_limits(), &pool);
    let mut numbers = Numbers(5);
    for _ in 0..60 {
        let a = Int64Array::from_iter_values((0..2000).map(|i| i % 20));
        let b = noise(2000, &mut numbers).column(0).clone();
        writer.write(batch(vec![Arc::new(a), b])).await.unwrap();
        assert!(pool.reserved() <= 1_500_000 && pool.reserved() > 0);
    }
    let files = described(&writer.finish().await.unwrap());
    assert_eq!(pool.reserved(), 0);
    assert!(files.len() > 20, "{}", files.len());
    let rows: i64 = files.iter().map(|f| f.record_count).sum();
    assert_eq!(rows, 120_000);
    let table = env.commit_partitioned(&columns, &spec, &files).await;
    assert_eq!(env.scan(&table, Vec::new()).await.num_rows(), 120_000);
}
