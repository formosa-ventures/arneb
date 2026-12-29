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
use arrow::array::RecordBatch;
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
    // Arrays are not supported, so `arr` is left out.
    assert_eq!(
        names,
        ["b", "i8", "i16", "i32", "i64", "f32", "f64", "d9", "d38", "s", "bin", "d", "ts", "ntz"]
    );
    assert_eq!(
        rows,
        [
            vec!["NULL"; 14].join("|"),
            "true|1|2|3|4|1.5|2.5|12.34|1234567890.0123456789|x|0aff|2024-02-29|\
             2024-02-29T12:34:56.123456Z|1965-01-01T00:00:00.000001"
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

#[tokio::test(flavor = "multi_thread")]
async fn projections_and_filters_use_table_columns() {
    // Columns out of order, one twice, and a filter on a column that is not
    // projected. In one of the files `a` does not exist.
    let source_of = |name: &str| table(&data(name));
    let source = source(&source_of("spark/mapped_by_name")).await;
    let filter = |index, name, value| PlanExpr::BinaryOp {
        left: Box::new(column(index, name)),
        op: BinaryOp::Eq,
        right: Box::new(PlanExpr::Literal { value, span: None }),
        span: None,
    };
    let ctx = |projection: Vec<usize>, filters| {
        ScanContext::default()
            .with_projection(projection)
            .with_filters(filters)
    };
    let id = filter(0, "id", ScalarValue::Int32(2));
    let batches = scan(source.as_ref(), &ctx(vec![4, 2, 1, 4], vec![id])).await;
    assert_eq!(rows(&batches), ["20|y|two|20"]);

    // A filter on a partition column is left to the engine.
    let x = filter(2, "part", ScalarValue::Utf8("x".to_string()));
    let batches = scan(source.as_ref(), &ctx(vec![0], vec![x])).await;
    assert_eq!(rows(&batches), ["1", "2"]);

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
