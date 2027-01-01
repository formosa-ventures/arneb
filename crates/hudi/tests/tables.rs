//! Reads the tables under `tests/data`, which Spark wrote with three versions
//! of Hudi (`spark_tables.py`). The script says what is in them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arneb_common::types::ScalarValue;
use arneb_connectors::file::FormatTable;
use arneb_connectors::storage::StorageRegistry;
use arneb_execution::{DataSource, ScanContext};
use arneb_hudi::HudiTable;
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};

/// Those with every table of the script.
const VERSIONS: [&str; 2] = ["v6", "v9"];
/// How many columns Hudi adds.
const META: usize = 5;

fn data(table: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data")
        .join(table)
}

fn table(path: &Path) -> HudiTable {
    HudiTable::new(Arc::new(StorageRegistry::new()), path.to_str().unwrap()).unwrap()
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

async fn source(table: &HudiTable) -> Arc<dyn DataSource> {
    let provider = table.provider().await.unwrap();
    let source = table.data_source(&provider.properties()).await.unwrap();
    assert_eq!(source.schema(), provider.schema());
    source
}

fn without_meta(source: &dyn DataSource) -> ScanContext {
    ScanContext {
        projection: Some((META..source.schema().len()).collect()),
        ..Default::default()
    }
}

/// Names of the table's own columns, all rows of them, and the row count in
/// the statistics.
async fn read(path: &Path) -> (Vec<String>, Vec<String>, Option<u64>) {
    let table = table(path);
    let provider = table.provider().await.unwrap();
    let names = provider.schema().into_iter().skip(META).map(|c| c.name);
    let source = source(&table).await;
    let batches = scan(source.as_ref(), &without_meta(source.as_ref())).await;
    let row_count = provider.statistics().unwrap().row_count;
    (names.collect(), rows(&batches), row_count)
}

async fn error(path: &Path) -> String {
    table(path).provider().await.unwrap_err().to_string()
}

#[tokio::test]
async fn every_type_is_read() {
    let values = |id: i32, i8: i32, arr: &str| {
        format!(
            "{id}|true|{i8}|2|4|1.5|2.5|12.34|1234567890.0123456789|x|0aff|2024-02-29|\
             2024-02-29T12:34:56.123456Z|{arr}|{{k: 7, n: NULL}}|\
             {{a: 1, l: [{{x: y, y: 2}}, {{x: NULL, y: 3}}]}}"
        )
    };
    let nulls = format!("2{}", "|NULL".repeat(15));
    for version in VERSIONS {
        let (names, rows, count) = read(&data(&format!("{version}/types"))).await;
        assert_eq!(
            names.join(" "),
            "id b i8 i16 i64 f32 f64 d9 d38 s bin d ts arr m st"
        );
        // This writer does not keep the order of a map.
        let first = rows[0].replace("{n: NULL, k: 7}", "{k: 7, n: NULL}");
        assert_eq!(first, values(1, 3, "[1, 2]"), "{version}");
        assert_eq!(rows[1..], [nulls.as_str()], "{version}");
        assert_eq!(count, Some(2));

        let (_, rows, count) = read(&data(&format!("{version}/types_bulk"))).await;
        let expected = [
            values(1, 1, "[1, 2]"),
            nulls.clone(),
            values(3, 1, "[1, NULL]"),
        ];
        assert_eq!(rows, expected, "{version}");
        assert_eq!(count, Some(3));
    }
}

#[tokio::test]
async fn hudis_own_columns_come_first() {
    for version in VERSIONS {
        let table = table(&data(&format!("{version}/partitioned")));
        let source = source(&table).await;
        let names: Vec<String> = source.schema().into_iter().map(|c| c.name).collect();
        assert_eq!(
            names[..META + 1],
            [
                "_hoodie_commit_time",
                "_hoodie_commit_seqno",
                "_hoodie_record_key",
                "_hoodie_partition_path",
                "_hoodie_file_name",
                "id"
            ]
        );
        let ctx = ScanContext {
            projection: Some(vec![5, 2, 3]),
            ..Default::default()
        };
        let rows = rows(&scan(source.as_ref(), &ctx).await);
        let key = if version == "v6" { "1" } else { "id:1" };
        assert_eq!(rows[0], format!("1|{key}|day=2024-01-01/region=x"));

        // The same columns when they have nothing.
        let table = self::table(&data(&format!("{version}/no_meta_columns")));
        let source = self::source(&table).await;
        assert_eq!(source.schema()[0].name, "_hoodie_commit_time");
        let ctx = ScanContext {
            projection: Some(vec![0, 5, 7]),
            ..Default::default()
        };
        let rows = self::rows(&scan(source.as_ref(), &ctx).await);
        let nothing = if version == "v6" { "" } else { "NULL" };
        let expected = ["1|x", "2|y"].map(|row| format!("{nothing}|{row}"));
        assert_eq!(rows, expected, "{version}");
    }
}

/// After updates, a delete, `INSERT OVERWRITE` and `DROP PARTITION`, the
/// directory has files whose rows are not in the table.
#[tokio::test]
async fn only_the_latest_files_are_read() {
    for version in ["v6", "v8", "v9"] {
        let (names, rows, count) = read(&data(&format!("{version}/partitioned"))).await;
        assert_eq!(names, ["id", "v", "day", "region"]);
        assert_eq!(
            rows,
            [
                "1|new|2024-01-01|x",
                "4|d|2024-01-02|y z",
                "5|e|NULL|NULL",
                "7|g|2024-01-02|x",
            ],
            "{version}"
        );
        assert_eq!(count, Some(4), "{version}");
    }
}

/// Clustered, cleaned, and with its first commits in the archive.
#[tokio::test]
async fn files_of_archived_commits_are_read() {
    for version in ["v6", "v8", "v9"] {
        let (_, rows, count) = read(&data(&format!("{version}/maintained"))).await;
        assert_eq!(rows, ["1|v1", "3|v3", "4|v4", "5|u3"], "{version}");
        // Estimated from the files whose commits are not archived.
        assert!(matches!(count, Some(1..=8)), "{version}: {count:?}");
    }
}

#[tokio::test]
async fn columns_change() {
    for version in VERSIONS {
        let (names, rows, _) = read(&data(&format!("{version}/evolved"))).await;
        assert_eq!(names, ["id", "n", "s", "added"]);
        let expected = match version {
            "v6" => ["1|10|{a: 1}|NULL", "2|20|{a: 2}|x", "3|5000000000|{a: 3}|z"],
            _ => [
                "1|10|{a: 1, b: NULL}|NULL",
                "2|20|{a: 2, b: NULL}|x",
                "3|5000000000|{a: 3, b: y}|z",
            ],
        };
        assert_eq!(rows, expected, "{version}");
    }
}

#[tokio::test]
async fn partition_columns_come_from_the_files_unless_dropped() {
    for version in VERSIONS {
        let read = |table: &str| {
            let path = data(&format!("{version}/{table}"));
            async move { read(&path).await.1 }
        };
        assert_eq!(
            read("dropped").await,
            ["1|1704067200000|x", "2|1706745600000|y"]
        );
        // Not the month in the path.
        assert_eq!(
            read("by_month").await,
            ["1|1704067200000|x", "2|1706745600000|y"]
        );
        assert_eq!(
            read("encoded").await,
            ["1|a/b %20é", "2|plain", "3|NULL", "4|"],
            "{version}"
        );
        assert_eq!(read("slashes").await, ["1|a/b é", "2|c"]);
    }
}

#[tokio::test]
async fn a_table_without_rows() {
    for version in VERSIONS {
        let (names, rows, count) = read(&data(&format!("{version}/empty"))).await;
        assert_eq!(names, ["id", "v"]);
        assert!(rows.is_empty());
        assert_eq!(count, Some(0));
    }
}

#[tokio::test]
async fn a_table_that_was_upgraded() {
    let (_, rows, _) = read(&data("v9/upgraded")).await;
    assert_eq!(rows, ["1|new", "3|c"]);
}

#[tokio::test]
async fn tables_that_cannot_be_read_say_why() {
    for version in VERSIONS {
        let e = error(&data(&format!("{version}/merge_on_read"))).await;
        assert!(e.contains("MERGE_ON_READ"), "{e}");
        let e = error(&data(&format!("{version}/renamed"))).await;
        assert!(e.contains("schema history"), "{e}");
    }
    let e = error(Path::new("/no/such/table")).await;
    assert!(
        e.contains("'/no/such/table'") && e.contains("hoodie.properties"),
        "{e}"
    );
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        match entry.file_type().unwrap().is_dir() {
            true => copy(&entry.path(), &to),
            false => drop(std::fs::copy(entry.path(), to).unwrap()),
        }
    }
}

/// The names of the completed commits of a table, in order.
fn completed(timeline: &Path) -> Vec<String> {
    let names = std::fs::read_dir(timeline).unwrap();
    let mut names: Vec<String> = names
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".commit") || n.ends_with(".replacecommit"))
        .collect();
    names.sort();
    names
}

/// Takes the commits of `partitioned` back one by one, as if they had not
/// completed yet.
#[tokio::test]
async fn files_of_a_commit_that_did_not_complete_are_not_read() {
    for (version, timeline) in [("v6", ".hoodie"), ("v9", ".hoodie/timeline")] {
        let dir = tempfile::tempdir().unwrap();
        copy(&data(&format!("{version}/partitioned")), dir.path());
        let timeline = dir.path().join(timeline);
        let table = table(dir.path());
        let mut seen = Vec::new();
        for name in completed(&timeline).iter().rev() {
            std::fs::remove_file(timeline.join(name)).unwrap();
            let source = source(&table).await;
            let batches = scan(source.as_ref(), &without_meta(source.as_ref())).await;
            let ids = rows(&batches).into_iter().map(|r| {
                let mut values = r.split('|');
                format!("{}{}", values.next().unwrap(), values.next().unwrap())
            });
            seen.push(ids.collect::<Vec<_>>().join(" "));
        }
        assert_eq!(
            seen,
            [
                "1new 4d 5e 6f 7g",
                "1new 3c 4d 5e 6f",
                "1new 2b 3c 4d 5e 6f",
                "1a 2b 3c 4d 5e 6f",
                "",
            ],
            "{version}"
        );
    }
}

/// A node that reads the table after the query was planned, when it has
/// changed.
#[tokio::test]
async fn every_node_reads_what_was_planned() {
    for (version, timeline) in [("v6", ".hoodie"), ("v9", ".hoodie/timeline")] {
        let dir = tempfile::tempdir().unwrap();
        copy(&data(&format!("{version}/partitioned")), dir.path());
        let timeline = dir.path().join(timeline);
        let names = completed(&timeline);
        // The last commit, and one before it, complete after planning.
        let late = [&names[4], &names[2]];
        for name in late {
            std::fs::rename(timeline.join(name), dir.path().join(name)).unwrap();
        }
        let planned = table(dir.path()).provider().await.unwrap().properties();
        let expected = {
            let source = table(dir.path()).data_source(&planned).await.unwrap();
            rows(&scan(source.as_ref(), &without_meta(source.as_ref())).await)
        };
        assert_eq!(expected.len(), 6);
        for name in late {
            std::fs::rename(dir.path().join(name), timeline.join(name)).unwrap();
        }
        let worker = table(dir.path());
        let source = worker.data_source(&planned).await.unwrap();
        let ctx = without_meta(source.as_ref());
        assert_eq!(rows(&scan(source.as_ref(), &ctx).await), expected);
        // Also after it read the table as it is now.
        assert_eq!(read(dir.path()).await.1.len(), 4);
        assert_eq!(self::source(&worker).await.partition_count() % 4, 0);
        let source = worker.data_source(&planned).await.unwrap();
        assert_eq!(rows(&scan(source.as_ref(), &ctx).await), expected);

        // A file that was planned is gone, or the last commit is.
        let changed = |planned: HashMap<String, String>| {
            let table = table(dir.path());
            async move { table.data_source(&planned).await.unwrap_err().to_string() }
        };
        let day = dir.path().join("day=2024-01-03");
        std::fs::rename(&day, dir.path().join(".hoodie/gone")).unwrap();
        assert!(changed(planned.clone()).await.contains("run it again"));
        std::fs::rename(dir.path().join(".hoodie/gone"), &day).unwrap();
        std::fs::remove_file(timeline.join(&names[3])).unwrap();
        assert!(changed(planned).await.contains("run it again"));
    }
}

fn column(source: &dyn DataSource, name: &str) -> PlanExpr {
    let index = source.schema().iter().position(|c| c.name == name).unwrap();
    PlanExpr::Column {
        index,
        name: name.to_string(),
        span: None,
    }
}

fn compare(left: PlanExpr, op: BinaryOp, value: ScalarValue) -> PlanExpr {
    PlanExpr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(PlanExpr::Literal { value, span: None }),
        span: None,
    }
}

/// Files of other partitions are not opened: they are broken here.
#[tokio::test]
async fn partitions_are_skipped() {
    let days = ScalarValue::Date32(19724); // 2024-01-02
    let text = |s: &str| ScalarValue::Utf8(s.to_string());
    // NULL and an empty string have the same partition, which is read.
    let plain = ["/plain/", "/__HIVE_DEFAULT_PARTITION__/"];
    for (name, keep, (column_name, value), expected) in [
        (
            "partitioned",
            &["/day=2024-01-02/"][..],
            ("day", days),
            "4 7",
        ),
        ("encoded", &plain[..], ("region", text("plain")), "2 3 4"),
        ("dropped", &["/x/"][..], ("p", text("x")), "1"),
    ] {
        for version in VERSIONS {
            let dir = tempfile::tempdir().unwrap();
            copy(&data(&format!("{version}/{name}")), dir.path());
            let mut left = vec![dir.path().to_path_buf()];
            while let Some(path) = left.pop() {
                for entry in std::fs::read_dir(path).unwrap() {
                    let path = entry.unwrap().path();
                    let text = path.to_str().unwrap().replace('\\', "/");
                    if path.is_dir() {
                        left.push(path);
                    } else if text.ends_with(".parquet") && !keep.iter().any(|k| text.contains(k)) {
                        std::fs::write(path, "broken").unwrap();
                    }
                }
            }
            let source = source(&table(dir.path())).await;
            let column = column(source.as_ref(), column_name);
            let ctx = ScanContext {
                projection: Some(vec![META]),
                filters: vec![compare(column, BinaryOp::Eq, value.clone())],
                ..Default::default()
            };
            let rows = rows(&scan(source.as_ref(), &ctx).await);
            assert_eq!(rows.join(" "), expected, "{version}/{name}");
        }
    }
}

/// Filters give the same rows as without skipping, whatever the path says.
#[tokio::test]
async fn filters_lose_no_rows() {
    for version in VERSIONS {
        let cases = [
            ("encoded", "region", "a/b %20é", "1"),
            ("encoded", "region", "", "4"),
            ("slashes", "region", "a/b é", "1"),
        ];
        for (name, column_name, value, id) in cases {
            let table = table(&data(&format!("{version}/{name}")));
            let source = source(&table).await;
            let column = column(source.as_ref(), column_name);
            let value = ScalarValue::Utf8(value.to_string());
            let ctx = ScanContext {
                projection: Some(vec![META]),
                filters: vec![compare(column, BinaryOp::Eq, value)],
                ..Default::default()
            };
            let rows = rows(&scan(source.as_ref(), &ctx).await);
            // A filter on text only leaves out files.
            assert!(rows.iter().any(|r| r == id), "{version}/{name}: {rows:?}");
        }
        let table = table(&data(&format!("{version}/by_month")));
        let source = source(&table).await;
        let column = column(source.as_ref(), "at");
        let value = ScalarValue::Int64(1_704_067_200_000);
        let ctx = ScanContext {
            projection: Some(vec![META]),
            filters: vec![compare(column, BinaryOp::Eq, value)],
            ..Default::default()
        };
        assert_eq!(rows(&scan(source.as_ref(), &ctx).await), ["1"]);
    }
}
