//! Reads the tables under `tests/data`, which Spark (`spark_tables.py`) and
//! delta-rs (`delta_rs_tables.py`) wrote. The scripts say what is in them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arneb_common::memory_pool::{GreedyMemoryPool, MemoryPool};
use arneb_common::types::{DataType, ScalarValue};
use arneb_connectors::file::FormatTable;
use arneb_connectors::storage::StorageRegistry;
use arneb_delta::DeltaTable;
use arneb_execution::{DataSource, ScanContext};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::{Array, RecordBatch};
use arrow::util::display::{ArrayFormatter, FormatOptions};

fn data(table: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data")
        .join(table)
}

fn table(path: &Path) -> DeltaTable {
    DeltaTable::new(Arc::new(StorageRegistry::new()), path.to_str().unwrap()).unwrap()
}

/// Every row of `batches`, values separated by `|`, sorted.
fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let values: Vec<String> = columns.iter().map(|c| c.value(row).to_string()).collect();
            rows.push(values.join("|"));
        }
    }
    rows.sort();
    rows
}

async fn scan(source: &dyn DataSource, ctx: &ScanContext) -> Vec<RecordBatch> {
    let mut batches = Vec::new();
    for partition in 0..source.partition_count() {
        let stream = source.scan(ctx, partition).await.unwrap();
        batches.extend(arneb_common::stream::collect_stream(stream).await.unwrap());
    }
    batches
}

async fn source(table: &DeltaTable) -> Arc<dyn DataSource> {
    let provider = table.provider().await.unwrap();
    let source = table.data_source(&provider.properties()).await.unwrap();
    assert_eq!(source.schema(), provider.schema());
    source
}

/// Column names, all rows, and the row count in the statistics.
async fn read(path: &Path) -> (Vec<String>, Vec<String>, Option<u64>) {
    let table = table(path);
    let provider = table.provider().await.unwrap();
    let names = provider.schema().into_iter().map(|c| c.name).collect();
    let batches = scan(source(&table).await.as_ref(), &ScanContext::default()).await;
    let row_count = provider.statistics().unwrap().row_count;
    (names, rows(&batches), row_count)
}

#[tokio::test(flavor = "multi_thread")]
async fn every_type_is_read() {
    let (names, rows, count) = read(&data("spark/types")).await;
    assert_eq!(
        names.join(" "),
        "b i8 i16 i32 i64 f32 f64 d9 d38 s bin d ts ntz arr"
    );
    assert_eq!(
        rows,
        [
            vec!["NULL"; 15].join("|"),
            "true|1|2|3|4|1.5|2.5|12.34|1234567890.0123456789|x|0aff|2024-02-29|\
             2024-02-29T12:34:56.123456Z|1965-01-01T00:00:00.000001|[1, 2]"
                .to_string(),
        ]
    );
    assert_eq!(count, Some(2));
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_values_come_from_the_log() {
    let (names, rows, _) = read(&data("spark/partitioned")).await;
    assert_eq!(names, ["id", "day", "region", "at"]);
    assert_eq!(
        rows,
        [
            "1|2024-01-01|a/b %20é|2024-01-01T01:02:03.500Z",
            "2|NULL|NULL|NULL",
            "3|1969-12-31|plain|1969-12-31T23:59:59Z",
        ]
    );
}

/// After `DELETE`, `OPTIMIZE`, `UPDATE`, a checkpoint and a commit after it,
/// the directory has files that the log removed.
#[tokio::test(flavor = "multi_thread")]
async fn removed_files_are_not_read() {
    let (_, rows, count) = read(&data("spark/rewritten")).await;
    assert_eq!(rows, ["1|a", "3|z", "4|d", "5|e"]);
    assert_eq!(count, Some(4));

    let (_, rows, count) = read(&data("delta-rs/partitioned")).await;
    let row = |id: i32, day: i32| {
        format!("{id}|2024-01-{day:02}|2024-01-{day:02}T06:07:08.000009Z|v{id}")
    };
    assert_eq!(
        rows,
        [row(4, 2), row(5, 2), row(6, 2), row(7, 1), row(8, 3)]
    );
    assert_eq!(count, Some(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn deletion_vectors_are_applied_in_every_split() {
    let expected: Vec<String> = {
        let kept = (0..1000).filter(|id| id % 10 != 3 && !(500..600).contains(id));
        let mut rows: Vec<_> = kept
            .map(|id| match id {
                7 => "7|new".to_string(),
                _ => format!("{id}|v{id}"),
            })
            .collect();
        rows.sort();
        rows
    };
    let table = table(&data("spark/deletion_vectors"));
    let provider = table.provider().await.unwrap();
    let count = provider.statistics().unwrap().row_count;
    assert_eq!(count, Some(expected.len() as u64));
    for parallelism in ["1", "7"] {
        let mut properties = provider.properties();
        properties.insert("scan_parallelism".to_string(), parallelism.to_string());
        let source = table.data_source(&properties).await.unwrap();
        let batches = scan(source.as_ref(), &ScanContext::default()).await;
        assert_eq!(rows(&batches), expected, "parallelism {parallelism}");
    }

    // The deleted positions have to fit in the query's memory.
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
    let ctx = ScanContext::default().with_memory_pool(pool);
    let source = source(&table).await;
    let failed = futures::future::join_all(
        (0..source.partition_count()).map(|partition| source.scan(&ctx, partition)),
    );
    let failed = failed.await.into_iter().filter_map(Result::err).next();
    let error = failed.expect("100 bytes do not hold the positions");
    assert!(error.to_string().contains("DeltaDeletionVector"), "{error}");
}

/// Of the two files, one is 12 times the size of the other.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_file_is_cut_finer_than_the_others() {
    let table = table(&data("spark/deletion_vectors"));
    let mut properties = table.provider().await.unwrap().properties();
    properties.insert("scan_parallelism".to_string(), "10".to_string());
    let source = table.data_source(&properties).await.unwrap();
    assert_eq!(source.partition_count(), 10 + 1);
    let mut with_rows = 0;
    for partition in 0..source.partition_count() {
        let stream = source.scan(&ScanContext::default(), partition).await;
        let batches = arneb_common::stream::collect_stream(stream.unwrap()).await;
        let rows: usize = batches.unwrap().iter().map(|b| b.num_rows()).sum();
        assert!(rows <= 100, "partition {partition} has {rows} rows");
        with_rows += usize::from(rows > 0);
    }
    // Rows 500 to 599 are deleted: one partition of the large file.
    assert_eq!(with_rows, 10);
}

/// Renamed columns keep their values, and one dropped and added again does
/// not get the old ones back.
#[tokio::test(flavor = "multi_thread")]
async fn mapped_columns_follow_renames() {
    for mode in ["name", "id"] {
        let (names, rows, _) = read(&data(&format!("spark/mapped_by_{mode}"))).await;
        assert_eq!(names, ["id", "b", "part", "gone", "a"], "{mode}");
        assert_eq!(rows, ["1|one|x|NULL|NULL", "2|two|y|new|20"], "{mode}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn widened_columns_are_cast() {
    let (_, rows, _) = read(&data("spark/widened")).await;
    assert_eq!(
        rows,
        ["1|2|1.5|3.2500", "5000000000|70000|0.1|12345678.1234"]
    );
}

/// The fields of structs, also inside arrays and maps, follow the table's
/// schema as columns do: renamed, dropped, added and widened.
#[tokio::test(flavor = "multi_thread")]
async fn nested_columns_follow_schema_changes() {
    for (mode, city, sku, gone) in [
        ("none", "city", "sku", "old"),
        ("name", "town", "code", "NULL"),
        ("id", "town", "code", "NULL"),
    ] {
        let (names, rows, _) = read(&data(&format!("spark/nested_{mode}"))).await;
        assert_eq!(names, ["id", "s", "a", "m", "aa"], "{mode}");
        // Spark wrote the struct of row 2 as one of NULLs.
        let none = format!("{{{city}: NULL, gone: NULL, geo: {{lon: NULL, lat: NULL}}}}");
        let expected = [
            format!(
                "1|{{{city}: Taipei, gone: {gone}, geo: {{lon: NULL, lat: 25}}}}|\
                 [{{{sku}: x, qty: 1}}, {{{sku}: NULL, qty: NULL}}]|\
                 {{k: {{n: 7, added: NULL}}, z: NULL}}|[[1, NULL], NULL, []]"
            ),
            format!("2|{none}|NULL|NULL|NULL"),
            format!("3|{none}|[]|{{}}|[]"),
            format!(
                "4|{{{city}: Tainan, gone: new, geo: {{lon: 120, lat: 23}}}}|\
                 [{{{sku}: y, qty: 5000000000}}]|{{k: {{n: 8, added: yes}}}}|[[9]]"
            ),
        ];
        assert_eq!(rows, expected, "{mode}");

        // Next to other columns, out of order, with rows filtered out.
        let source = source(&table(&data(&format!("spark/nested_{mode}")))).await;
        let ctx = ScanContext::default()
            .with_projection(vec![4, 0])
            .with_filters(vec![compare(
                0,
                "id",
                BinaryOp::GtEq,
                ScalarValue::Int32(3),
            )]);
        let found = self::rows(&scan(source.as_ref(), &ctx).await);
        assert_eq!(found, ["[[9]]|4", "[]|3"], "{mode}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn v2_checkpoints_and_empty_tables_are_read() {
    let (_, rows, _) = read(&data("spark/v2_checkpoint")).await;
    assert_eq!(rows, ["1", "2", "3"]);
    let (names, rows, count) = read(&data("spark/empty")).await;
    assert_eq!((names.len(), rows.len(), count), (2, 0, Some(0)));
}

fn column(index: usize, name: &str) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: name.to_string(),
        span: None,
    }
}

fn compare(index: usize, name: &str, op: BinaryOp, value: ScalarValue) -> PlanExpr {
    PlanExpr::BinaryOp {
        left: Box::new(column(index, name)),
        op,
        right: Box::new(PlanExpr::Literal { value, span: None }),
        span: None,
    }
}

/// The rows of the files that `filter` does not rule out.
async fn not_skipped(source: &dyn DataSource, filter: PlanExpr) -> Vec<String> {
    let ctx = ScanContext::default().with_skip_filters([filter]);
    rows(&scan(source, &ctx).await)
}

#[tokio::test(flavor = "multi_thread")]
async fn files_are_skipped_by_partition_values_and_statistics() {
    let text = |s: &str| ScalarValue::Utf8(s.to_string());
    let int = ScalarValue::Int32;
    // Partition columns that are not next to each other, by delta-rs and by
    // Spark, one of them NULL in a file.
    let partitioned = source(&table(&data("spark/partitioned"))).await;
    let names: Vec<String> = partitioned.schema().into_iter().map(|c| c.name).collect();
    let region = names.iter().position(|n| n == "region").unwrap();
    let plain = compare(region, "region", BinaryOp::Eq, text("plain"));
    let found = not_skipped(partitioned.as_ref(), plain).await;
    assert_eq!(found.len(), 1);
    assert!(found[0].starts_with("3|"), "{found:?}");
    let null = PlanExpr::IsNull {
        expr: Box::new(column(region, "region")),
        span: None,
    };
    let found = not_skipped(partitioned.as_ref(), null).await;
    assert_eq!(found.len(), 1);
    assert!(found[0].starts_with("2|"), "{found:?}");

    // Statistics are under the mapped names, with mapping by ID as well, and
    // in checkpoints.
    for name in ["spark/mapped_by_name", "spark/mapped_by_id"] {
        let mapped = source(&table(&data(name))).await;
        let two = compare(0, "id", BinaryOp::Gt, int(1));
        assert_eq!(not_skipped(mapped.as_ref(), two).await.len(), 1, "{name}");
        let one = compare(1, "b", BinaryOp::Eq, text("one"));
        assert_eq!(not_skipped(mapped.as_ref(), one).await.len(), 1, "{name}");
        // The file written before the column was added says nothing of it.
        let old = compare(4, "a", BinaryOp::Eq, int(7));
        assert_eq!(not_skipped(mapped.as_ref(), old).await.len(), 1, "{name}");
    }
    let checkpoint = source(&table(&data("spark/v2_checkpoint"))).await;
    let two = compare(0, "id", BinaryOp::Eq, int(2));
    assert_eq!(not_skipped(checkpoint.as_ref(), two).await, ["2"]);
}

/// A file that is skipped is not opened: it does not even have to exist.
#[tokio::test(flavor = "multi_thread")]
async fn a_skipped_file_is_not_opened() {
    let dir = tempfile::tempdir().unwrap();
    copy(&data("spark/v2_checkpoint"), dir.path());
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "parquet") {
            std::fs::remove_file(path).unwrap();
        }
    }
    let source = source(&table(dir.path())).await;
    let ctx = |value| {
        let filter = compare(0, "id", BinaryOp::Eq, ScalarValue::Int32(value));
        ScanContext::default().with_skip_filters([filter])
    };
    assert!(scan(source.as_ref(), &ctx(9)).await.is_empty());
    let mut errors = 0;
    for partition in 0..source.partition_count() {
        errors += usize::from(source.scan(&ctx(2), partition).await.is_err());
    }
    assert!(errors > 0);
}

/// Value `row` of a column as a literal, `None` for types that filters have
/// no literal of here.
fn literal(array: &dyn Array, row: usize) -> Option<ScalarValue> {
    use arrow::array::AsArray;
    use arrow::datatypes::{DataType as ArrowType, *};
    Some(match array.data_type() {
        ArrowType::Int8 => ScalarValue::Int32(array.as_primitive::<Int8Type>().value(row).into()),
        ArrowType::Int16 => ScalarValue::Int32(array.as_primitive::<Int16Type>().value(row).into()),
        ArrowType::Int32 => ScalarValue::Int32(array.as_primitive::<Int32Type>().value(row)),
        ArrowType::Int64 => ScalarValue::Int64(array.as_primitive::<Int64Type>().value(row)),
        ArrowType::Float32 => ScalarValue::Float32(array.as_primitive::<Float32Type>().value(row)),
        ArrowType::Float64 => ScalarValue::Float64(array.as_primitive::<Float64Type>().value(row)),
        ArrowType::Date32 => ScalarValue::Date32(array.as_primitive::<Date32Type>().value(row)),
        ArrowType::Boolean => ScalarValue::Boolean(array.as_boolean().value(row)),
        ArrowType::Utf8 => ScalarValue::Utf8(array.as_string::<i32>().value(row).to_string()),
        ArrowType::Decimal128(precision, scale) => ScalarValue::Decimal128 {
            value: array.as_primitive::<Decimal128Type>().value(row),
            precision: *precision,
            scale: *scale,
        },
        ArrowType::Timestamp(_, timezone) => ScalarValue::Timestamp {
            value: array.as_primitive::<TimestampMicrosecondType>().value(row),
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: timezone.as_ref().map(|t| t.to_string()),
        },
        _ => return None,
    })
}

/// A row is found by each of its values, whatever the log says of its file:
/// timestamps lose digits there, for one.
#[tokio::test(flavor = "multi_thread")]
async fn no_row_is_lost_to_skipping() {
    let mut checked = 0;
    for name in [
        "spark/types",
        "spark/partitioned",
        "spark/rewritten",
        "spark/deletion_vectors",
        "spark/mapped_by_name",
        "spark/mapped_by_id",
        "spark/widened",
        "spark/nested_none",
        "spark/nested_name",
        "spark/nested_id",
        "delta-rs/partitioned",
    ] {
        let source = source(&table(&data(name))).await;
        for batch in scan(source.as_ref(), &ScanContext::default()).await {
            for row in (0..batch.num_rows()).step_by(97) {
                let wanted = &rows(&[batch.slice(row, 1)])[0];
                for (index, array) in batch.columns().iter().enumerate() {
                    let filters = if array.is_null(row) {
                        vec![PlanExpr::IsNull {
                            expr: Box::new(column(index, "c")),
                            span: None,
                        }]
                    } else {
                        let Some(value) = literal(array.as_ref(), row) else {
                            continue;
                        };
                        [BinaryOp::Eq, BinaryOp::LtEq, BinaryOp::GtEq]
                            .map(|op| compare(index, "c", op, value.clone()))
                            .into()
                    };
                    for filter in filters {
                        let context = format!("{name}: {filter:?}");
                        let found = not_skipped(source.as_ref(), filter).await;
                        assert!(found.contains(wanted), "{context}");
                        checked += 1;
                    }
                }
            }
        }
    }
    assert!(checked > 200, "{checked}");
}

#[tokio::test(flavor = "multi_thread")]
async fn projections_and_filters_use_table_columns() {
    // Columns out of order, one twice, and a filter on a column that is not
    // projected. In one of the files `a` does not exist.
    let source_of = |name: &str| table(&data(name));
    let source = source(&source_of("spark/mapped_by_name")).await;
    let filter = |index, name, value| compare(index, name, BinaryOp::Eq, value);
    let ctx = |projection: Vec<usize>, filters| {
        ScanContext::default()
            .with_projection(projection)
            .with_filters(filters)
    };
    let id = filter(0, "id", ScalarValue::Int32(2));
    let batches = scan(source.as_ref(), &ctx(vec![4, 2, 1, 4], vec![id])).await;
    assert_eq!(rows(&batches), ["20|y|two|20"]);

    // A filter on a partition column only skips files.
    let x = filter(2, "part", ScalarValue::Utf8("x".to_string()));
    let batches = scan(source.as_ref(), &ctx(vec![0], vec![x])).await;
    assert_eq!(rows(&batches), ["1"]);

    // No column at all, for COUNT(*).
    let batches = scan(source.as_ref(), &ctx(vec![], vec![])).await;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).unwrap();
        }
    }
}

fn commit(version: u64) -> String {
    format!("_delta_log/{version:020}.json")
}

/// The version is the planned one, also on a node that reads the table for
/// the first time, after others were committed and checkpointed.
#[tokio::test(flavor = "multi_thread")]
async fn a_planned_version_is_read_after_later_commits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t");
    copy(&data("spark/rewritten"), &path);
    let later: Vec<_> = std::fs::read_dir(path.join("_delta_log"))
        .unwrap()
        .map(|file| file.unwrap().path())
        .filter(|file| {
            let name = file.file_name().unwrap().to_str().unwrap();
            let version = name.split('.').next().unwrap().parse::<u64>();
            version.is_err() || version.is_ok_and(|v| v > 2)
        })
        .map(|file| (std::fs::read(&file).unwrap(), file))
        .collect();
    for (_, file) in &later {
        std::fs::remove_file(file).unwrap();
    }

    let coordinator = table(&path);
    let planned = coordinator.provider().await.unwrap();
    for (content, file) in &later {
        std::fs::write(file, content).unwrap();
    }
    for node in [&coordinator, &table(&path)] {
        let source = node.data_source(&planned.properties()).await.unwrap();
        let batches = scan(source.as_ref(), &ScanContext::default()).await;
        assert_eq!(rows(&batches), ["1|a", "2|b", "3|c", "4|d"]);
    }
    let now = scan(source(&coordinator).await.as_ref(), &ScanContext::default()).await;
    assert_eq!(rows(&now), ["1|a", "3|z", "4|d", "5|e"]);

    // Another table at the same path is not the planned one.
    std::fs::remove_dir_all(&path).unwrap();
    copy(&data("spark/deletion_vectors"), &path);
    let error = table(&path).data_source(&planned.properties()).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("was replaced by another"), "{error}");
}

/// Replaces the first commit's protocol with one that needs `feature`.
fn require(path: &Path, feature: &str) {
    let first = path.join(commit(0));
    let log = std::fs::read_to_string(&first).unwrap();
    let lines: Vec<String> = log
        .lines()
        .map(|line| match line.starts_with(r#"{"protocol""#) {
            true => serde_json::json!({"protocol": {
                "minReaderVersion": 3, "minWriterVersion": 7,
                "readerFeatures": [feature], "writerFeatures": [feature],
            }})
            .to_string(),
            false => line.to_string(),
        })
        .collect();
    std::fs::write(&first, lines.join("\n")).unwrap();
    // It also has the protocol.
    let _ = std::fs::remove_file(path.join("_delta_log/00000000000000000000.crc"));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_reader_feature_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    for feature in ["timeTravelling", "catalogManaged"] {
        let path = dir.path().join(feature);
        copy(&data("spark/empty"), &path);
        require(&path, feature);
        let error = table(&path).provider().await.unwrap_err().to_string();
        assert!(error.contains(feature), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn what_is_no_table_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    assert!(table(dir.path()).provider().await.is_err());
    let source = table(&data("spark/empty"))
        .data_source(&HashMap::new())
        .await;
    let error = source.unwrap_err().to_string();
    assert!(error.contains("no version"), "{error}");
}

/// A log in one storage cannot have this machine's files read, and a path
/// in the log is a URL.
#[tokio::test(flavor = "multi_thread")]
async fn a_log_names_files_of_its_own_storage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t");
    copy(&data("spark/v2_checkpoint"), &path);
    for file in std::fs::read_dir(path.join("_delta_log")).unwrap() {
        let file = file.unwrap().path();
        let name = file.file_name().unwrap().to_string_lossy().into_owned();
        if name.contains("checkpoint") || name.ends_with(".crc") {
            std::fs::remove_file(file).unwrap();
        }
    }
    let first = path.join(commit(1));
    let log = std::fs::read_to_string(&first).unwrap();
    let moved = log.replace(r#""path":""#, r#""path":"s3://elsewhere/"#);
    assert_ne!(log, moved);
    std::fs::write(&first, moved).unwrap();
    let error = table(&path).provider().await.unwrap_err().to_string();
    assert!(error.contains("s3://elsewhere/part"), "{error}");
}

#[tokio::test]
async fn a_current_thread_runtime_works() {
    let (_, rows, _) = read(&data("spark/deletion_vectors")).await;
    assert_eq!(rows.len(), 810);
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamps_have_their_types() {
    let provider = table(&data("spark/types")).provider().await.unwrap();
    let zones: Vec<_> = provider
        .schema()
        .into_iter()
        .filter_map(|c| match c.data_type {
            DataType::Timestamp { timezone, .. } => Some((c.name, timezone)),
            _ => None,
        })
        .collect();
    let utc = ("ts".to_string(), Some("UTC".to_string()));
    assert_eq!(zones, [utc, ("ntz".to_string(), None)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn read_delta_takes_a_path_and_no_options() {
    use arneb_catalog::{FileResolver, FileScanRequest};
    use arneb_delta::{DeltaFilesResolver, DeltaTables};

    let storage = Arc::new(StorageRegistry::new());
    let files = arneb_connectors::files::FilesResolver::new(storage.clone());
    let tables = Arc::new(DeltaTables::new(storage));
    let resolver = DeltaFilesResolver::new(Arc::new(files), tables);
    let request = |format: &str, options: &[(&str, &str)]| FileScanRequest {
        path: data("spark/rewritten").to_str().unwrap().to_string(),
        format: Some(format.to_string()),
        options: options
            .iter()
            .map(|(o, v)| (o.to_string(), v.to_string()))
            .collect(),
    };
    let (_, table) = resolver.resolve(&request("delta", &[])).await.unwrap();
    assert_eq!(table.statistics().unwrap().row_count, Some(4));

    let error = |request| {
        let resolver = &resolver;
        async move { resolver.resolve(&request).await.unwrap_err().to_string() }
    };
    let message = error(request("delta", &[("version", "1")])).await;
    assert!(message.contains("unknown option version"), "{message}");
    // Any other format is the other resolver's.
    let message = error(request("csv", &[("nope", "1")])).await;
    assert!(message.contains("read_csv"), "{message}");
}
