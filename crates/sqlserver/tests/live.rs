//! Discovery, reading and connections against a real SQL Server loaded with
//! `docker/sqlserver/init`.
//!
//! Skipped unless `ARNEB_TEST_SQLSERVER_URL` is set:
//!
//! ```text
//! docker compose up -d --wait sqlserver
//! ARNEB_TEST_SQLSERVER_URL=sqlserver://arneb:arneb@127.0.0.1:1434/arneb \
//!   cargo test -p arneb-sqlserver
//! ```

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arneb_catalog::CatalogProvider;
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::stream::collect_stream;
use arneb_common::types::{DataType, ScalarValue, TimeUnit};
use arneb_execution::ScanContext;
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arneb_sqlserver::{SqlServerCatalog, SqlServerConfig};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType,
};
use common::{bin, client, col, connect, lit, read, rows, scan_all, source, table};
use futures::StreamExt;

#[tokio::test]
async fn discovery() {
    let cat = connect(require_sqlserver!()).await;
    let schemas = cat.schema_names().await;
    for schema in ["dbo", "tpch", "arneb_test"] {
        assert!(schemas.contains(&schema.to_string()), "{schemas:?}");
    }
    for system in ["sys", "INFORMATION_SCHEMA", "guest", "db_owner"] {
        assert!(!schemas.contains(&system.to_string()), "{schemas:?}");
    }
    let tables = cat.schema("arneb_test").await.unwrap().table_names().await;
    for t in ["all_types", "keyed", "MixedCase", "keyed_view"] {
        assert!(tables.contains(&t.to_string()), "{t} in {tables:?}");
    }
    let mixed = table(&cat, "ARNEB_TEST", "mixedcase").await;
    assert_eq!(mixed.schema()[1].name, "Va]lue");
    assert_eq!(
        mixed.canonical_name(),
        Some(("arneb_test".to_string(), "MixedCase".to_string()))
    );
    assert_eq!(read(&cat, "MixedCase", vec![1]).await.num_rows(), 2);
    let schema = cat.schema("arneb_test").await.unwrap();
    assert!(schema.table("missing").await.is_none());

    let nation = table(&cat, "tpch", "nation").await;
    assert_eq!(nation.statistics().unwrap().row_count, Some(25));
    assert_eq!(nation.schema()[1].data_type, DataType::Char(25));
    assert!(!nation.schema()[1].nullable);
    let view = table(&cat, "arneb_test", "keyed_view").await;
    assert!(view.statistics().is_none());
}

/// The connector reports the stored name whenever it resolves loosely.
#[tokio::test]
async fn name_resolution_conforms() {
    let cat = connect(require_sqlserver!()).await;
    arneb_catalog::conformance::check_name_resolution(&cat)
        .await
        .unwrap();
}

/// Columns of `all_types` before the unsupported ones.
const READABLE: usize = 32;

#[tokio::test]
async fn every_mapped_type_round_trips() {
    let cat = connect(require_sqlserver!()).await;
    let t = table(&cat, "arneb_test", "all_types").await;
    let types: Vec<DataType> = t.schema().iter().map(|c| c.data_type.clone()).collect();
    let ts = |tz: Option<&str>| DataType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: tz.map(String::from),
    };
    let dec = |precision, scale| DataType::Decimal128 { precision, scale };
    use DataType::*;
    let mut expected = vec![
        Int32,
        Boolean,
        Int16,
        Int16,
        Int64,
        Float32,
        Float64,
        dec(15, 2),
        dec(38, 10),
        dec(19, 4),
        dec(10, 4),
        Char(5),
        Utf8,
        Utf8,
        Utf8,
        Char(5),
        Utf8,
        Utf8,
        Utf8,
        Utf8,
        Utf8,
        Utf8,
        Binary,
        Binary,
        Binary,
        Binary,
        Date32,
        ts(None),
        ts(None),
        ts(None),
        ts(None),
        ts(Some("UTC")),
    ];
    assert_eq!(expected.len(), READABLE);
    expected.extend([Utf8, Utf8, Utf8, Utf8]);
    assert_eq!(types, expected);

    let b = read(&cat, "all_types", (0..READABLE).collect()).await;
    let ids = b.column(0).as_primitive::<Int32Type>();
    let row = |id: i32| (0..3).find(|&r| ids.value(r) == id).unwrap();
    let (r1, r2, r3) = (row(1), row(2), row(3));

    assert!(b.column(1).as_boolean().value(r1) && !b.column(1).as_boolean().value(r2));
    assert_eq!(b.column(2).as_primitive::<Int16Type>().value(r1), 255);
    assert_eq!(b.column(3).as_primitive::<Int16Type>().value(r1), -32768);
    assert_eq!(b.column(4).as_primitive::<Int64Type>().value(r1), i64::MIN);
    assert_eq!(b.column(5).as_primitive::<Float32Type>().value(r1), 1.5);
    assert_eq!(b.column(6).as_primitive::<Float64Type>().value(r2), 1e300);
    let decimal = |c: usize| {
        let a = b.column(c).as_primitive::<Decimal128Type>();
        (a.value(r1), a.value(r2))
    };
    assert_eq!(decimal(7), (123_456_789_012_345, -5));
    assert_eq!(decimal(8), (-12345678901234567890123456780123456789, 1));
    assert_eq!(decimal(9), (i64::MAX as i128, i64::MIN as i128));
    assert_eq!(decimal(10), (i32::MIN as i128, 1));
    let text = |c: usize| {
        let a = b.column(c).as_string::<i32>();
        (a.value(r1).to_string(), a.value(r2).to_string())
    };
    let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
    // CHAR values arrive without their padding, as Arneb stores CHAR.
    assert_eq!(text(11), pair("ab", "abcde"));
    assert_eq!(text(12), pair("O'Brien", ""));
    assert_eq!(text(13), pair("max", ""));
    assert_eq!(text(14), pair("line1", ""));
    assert_eq!(text(15), pair("ab", "abcde"));
    assert_eq!(text(16), pair("naïve ✓", ""));
    assert_eq!(text(17), pair("中文 😀", ""));
    assert_eq!(text(18), pair("ntext", ""));
    assert_eq!(text(19), pair("555-0100", ""));
    assert_eq!(
        text(20),
        pair(
            "6F9619FF-8B86-D011-B42D-00C04FC964FF",
            "00000000-0000-0000-0000-000000000000"
        )
    );
    assert_eq!(text(21), pair("<a k=\"1\">x</a>", ""));
    let bytes = |c: usize, r: usize| b.column(c).as_binary::<i32>().value(r).to_vec();
    assert_eq!(bytes(22, r1), [0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(bytes(22, r2), [0; 4], "BINARY(n) is padded");
    assert_eq!(bytes(23, r1), [0x00, 0xff]);
    assert_eq!(bytes(24, r1), [0x01]);
    assert_eq!(bytes(25, r1).len(), 8);
    let dates = b.column(26).as_primitive::<Date32Type>();
    assert_eq!((dates.value(r1), dates.value(r2)), (10_471, -719_162));
    let time = |c: usize| {
        let a = b.column(c).as_primitive::<TimestampMicrosecondType>();
        (a.value(r1), a.value(r2))
    };
    let second = 981_173_106_000_000;
    let year_1 = -62_135_596_800_000_000;
    let year_9999 = 253_402_300_799_000_000;
    assert_eq!(time(27), (second - 6_000_000, -2_208_988_800_000_000));
    assert_eq!(time(28), (second + 787_000, -6_847_804_800_000_000));
    // The seventh digit is cut.
    assert_eq!(time(29), (second + 789_012, year_1));
    assert_eq!(time(30), (second, year_9999));
    // An instant, whatever offset it was stored with.
    assert_eq!(time(31), (second + 789_000 - 7_200_000_000, 17_999_999_000));
    for c in (1..READABLE).filter(|&c| c != 25) {
        assert!(b.column(c).is_null(r3), "column {c} of row 3 is NULL");
    }
}

#[tokio::test]
async fn text_of_every_code_page_is_read_as_written() {
    let cat = connect(require_sqlserver!()).await;
    let b = read(&cat, "code_pages", (1..11).collect()).await;
    let want = b.column(0).as_string::<i32>();
    for c in 1..10 {
        let got = b.column(c).as_string::<i32>();
        assert!(got.null_count() < got.len());
        for r in (0..got.len()).filter(|&r| got.is_valid(r)) {
            assert_eq!(got.value(r), want.value(r), "column {c}");
        }
    }
}

#[tokio::test]
async fn long_values_are_complete() {
    let cat = connect(require_sqlserver!()).await;
    let b = read(&cat, "long_values", (0..5).collect()).await;
    let text = |c: usize| b.column(c).as_string::<i32>().value(0);
    assert_eq!(text(1), "v".repeat(1_000_000));
    assert_eq!(text(2), "中".repeat(300_000));
    assert_eq!(text(3), "t".repeat(100_000));
    assert_eq!(b.column(4).as_binary::<i32>().value(0), [b'b'; 500_000]);
}

#[tokio::test]
async fn unsupported_types_fail_only_when_read() {
    let cat = connect(require_sqlserver!()).await;
    let ds = source(&cat, "arneb_test", "all_types").await;
    for (column, name) in [
        (32, "time"),
        (33, "sql_variant"),
        (34, "geography"),
        (35, "hierarchyid"),
    ] {
        let ctx = ScanContext::default().with_projection(vec![0, column]);
        let err = match ds.scan(&ctx, 0).await {
            Ok(_) => panic!("reading {name} should fail"),
            Err(e) => e.to_string(),
        };
        let expected = format!("unsupported SQL Server type '{name}'");
        assert!(err.contains(&expected), "{err}");
    }
}

fn split(config: &mut SqlServerConfig, rows: u64, splits: usize) {
    config.split_min_rows = rows;
    config.max_splits = splits;
}

#[tokio::test]
async fn split_scan_returns_every_row_once() {
    let mut config = require_sqlserver!();
    split(&mut config, 50_000, 4);
    let cat = connect(config).await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    assert_eq!(ds.partition_count(), 4);
    let ctx = ScanContext::default().with_projection(vec![0]);
    let mut ids = BTreeSet::new();
    let mut total = 0;
    for p in 0..4 {
        let batches = collect_stream(ds.scan(&ctx, p).await.unwrap())
            .await
            .unwrap();
        assert!(rows(&batches) > 0, "partition {p} is empty");
        assert!(batches.iter().all(|b| b.num_rows() <= 8192));
        total += rows(&batches);
        for b in &batches {
            ids.extend(b.column(0).as_primitive::<Int64Type>().values());
        }
    }
    assert_eq!((total, ids.len()), (200_000, 200_000));
    assert_eq!((ids.first(), ids.last()), (Some(&1), Some(&200_000)));

    // Small tables and views are not split.
    assert_eq!(source(&cat, "tpch", "nation").await.partition_count(), 1);
    let view = source(&cat, "arneb_test", "keyed_view").await;
    assert_eq!(view.partition_count(), 1);
}

#[tokio::test]
async fn limit_and_empty_projection() {
    let cat = connect(require_sqlserver!()).await;
    let ds = source(&cat, "tpch", "nation").await;
    let limited = scan_all(ds.as_ref(), &ScanContext::default().with_limit(5)).await;
    assert_eq!(rows(&limited), 5);
    // A filter that stays in Arneb disables the remote TOP.
    let text = lit(ScalarValue::Utf8("CHINA".into()));
    let ctx =
        ScanContext::default()
            .with_limit(5)
            .with_filters(vec![bin(col(1), BinaryOp::Eq, text)]);
    assert_eq!(rows(&scan_all(ds.as_ref(), &ctx).await), 25);
    // count(*)-style scan: no columns, all rows.
    let counted = scan_all(ds.as_ref(), &ScanContext::default().with_projection(vec![])).await;
    assert_eq!(rows(&counted), 25);
    assert_eq!(counted[0].num_columns(), 0);
}

#[tokio::test]
async fn small_pool_serves_many_partitions_and_survives_cancellation() {
    let mut config = require_sqlserver!();
    config.max_connections = 2;
    split(&mut config, 20_000, 8);
    let cat = connect(config).await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    assert_eq!(ds.partition_count(), 8);
    let ctx = ScanContext::default().with_projection(vec![0]);

    // Drop a stream mid-result: its connection must not poison the pool.
    let mut s = ds.scan(&ctx, 0).await.unwrap();
    assert!(s.next().await.unwrap().is_ok());
    drop(s);

    // All 8 partitions at once over 2 connections.
    let mut streams = Vec::new();
    for p in 0..8 {
        streams.push(collect_stream(ds.scan(&ctx, p).await.unwrap()));
    }
    let results = futures::future::join_all(streams).await;
    let total: usize = results.into_iter().map(|r| rows(&r.unwrap())).sum();
    assert_eq!(total, 200_000);
}

#[tokio::test]
async fn a_full_pool_fails_after_the_wait_timeout() {
    let mut config = require_sqlserver!();
    config.max_connections = 1;
    config.pool_wait_timeout_secs = 1;
    split(&mut config, 20_000, 2);
    let cat = connect(config).await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let ctx = ScanContext::default().with_projection(vec![0]);

    // Partition 0 holds the only connection mid-result.
    let mut first = ds.scan(&ctx, 0).await.unwrap();
    assert!(first.next().await.unwrap().is_ok());
    let started = Instant::now();
    let err = collect_stream(ds.scan(&ctx, 1).await.unwrap())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("pool_wait_timeout_secs"), "{err}");
    assert!(started.elapsed() < Duration::from_secs(10));
    drop(first);
}

#[tokio::test]
async fn decode_buffer_is_accounted_and_released() {
    let cat = connect(require_sqlserver!()).await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let ctx = ScanContext {
        memory_pool: pool.clone(),
        ..Default::default()
    };
    let mut s = ds.scan(&ctx, 0).await.unwrap();
    assert!(s.next().await.unwrap().is_ok());
    assert!(pool.reserved() > 0, "decode buffer tracked while streaming");
    while let Some(b) = s.next().await {
        b.unwrap();
    }
    assert_eq!(pool.reserved(), 0, "released at end of stream");
}

/// The server's sessions running a statement that contains `marker`.
async fn sessions(config: &SqlServerConfig, marker: &str) -> Vec<i16> {
    let rows = client(config)
        .await
        .query(
            "SELECT r.session_id FROM sys.dm_exec_requests r \
             CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t \
             WHERE t.text LIKE '%' + @P1 + '%' AND r.session_id <> @@SPID",
            &[&marker],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    rows.iter().map(|r| r.get(0).unwrap()).collect()
}

/// `column >= marker`, which every row passes and which marks the statement.
fn marked(column: usize, marker: i64) -> ScanContext {
    let marker = lit(ScalarValue::Int64(marker));
    ScanContext::default().with_filters(vec![bin(col(column), BinaryOp::GtEq, marker)])
}

/// A result cut short by the server is an error, not a shorter table.
#[tokio::test]
async fn a_killed_session_is_an_error() {
    let config = require_sqlserver!();
    let cat = connect(config.clone()).await;
    let ds = source(&cat, "arneb_test", "big_view").await;
    let mut s = ds.scan(&marked(0, -424_201), 0).await.unwrap();
    assert!(s.next().await.unwrap().is_ok());
    let found = sessions(&config, "-424201").await;
    assert_eq!(found.len(), 1);
    client(&config)
        .await
        .simple_query(format!("KILL {}", found[0]))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    let mut rows = 0;
    loop {
        match s.next().await {
            Some(Ok(batch)) => rows += batch.num_rows(),
            Some(Err(_)) => break,
            None => panic!("the stream ended without an error after {rows} rows"),
        }
    }
    drop(s);
    // The pool goes on with a new connection.
    let ds = source(&cat, "arneb_test", "keyed").await;
    let all = scan_all(ds.as_ref(), &ScanContext::default()).await;
    assert_eq!(common::rows(&all), 200_000);
}

#[tokio::test]
async fn dropping_a_scan_stops_its_statement() {
    let config = require_sqlserver!();
    let cat = connect(config.clone()).await;
    let ds = source(&cat, "arneb_test", "slow_view").await;
    let mut s = ds.scan(&marked(0, -424_202), 0).await.unwrap();
    // It runs, and sends nothing.
    let answer = tokio::time::timeout(Duration::from_secs(1), s.next()).await;
    assert!(answer.is_err());
    assert_eq!(sessions(&config, "-424202").await.len(), 1);
    drop(s);
    let started = Instant::now();
    while !sessions(&config, "-424202").await.is_empty() {
        assert!(started.elapsed() < Duration::from_secs(15), "still running");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Reads must not wait for writers, nor hold them up. The fixture's database
/// allows `SNAPSHOT` isolation and `tempdb` does not.
#[tokio::test]
async fn snapshot_isolation_reads_past_a_writer() {
    let mut config = require_sqlserver!();
    let cat = connect(config.clone()).await;
    assert!(cat.snapshot_isolation());
    assert!(cat.server_version().contains('.'));

    let mut writer = client(&config).await;
    let mut run = async |sql: &str| {
        let result = writer.simple_query(sql.to_string()).await.unwrap();
        result.into_results().await.unwrap();
    };
    run(
        "DROP TABLE IF EXISTS dbo.locked; CREATE TABLE dbo.locked (id int); \
         INSERT INTO dbo.locked VALUES (1)",
    )
    .await;
    let t = table(&cat, "dbo", "locked").await;
    assert_eq!(t.statistics().unwrap().row_count, Some(1));
    run("BEGIN TRANSACTION; UPDATE dbo.locked SET id = 2").await;
    let ds = source(&cat, "dbo", "locked").await;
    let all = ScanContext::default();
    let read = scan_all(ds.as_ref(), &all);
    let read = tokio::time::timeout(Duration::from_secs(5), read);
    let batches = read.await.expect("the read waits for the writer");
    assert_eq!(batches[0].column(0).as_primitive::<Int32Type>().value(0), 1);
    run("COMMIT").await;
    let batches = scan_all(ds.as_ref(), &ScanContext::default()).await;
    assert_eq!(batches[0].column(0).as_primitive::<Int32Type>().value(0), 2);
    run("DROP TABLE dbo.locked").await;

    config.snapshot_isolation_enabled = false;
    assert!(!connect(config.clone()).await.snapshot_isolation());
    config.snapshot_isolation_enabled = true;
    config.connection_url = format!(
        "{}/tempdb",
        config.connection_url.rsplit_once("/").unwrap().0
    );
    assert!(!connect(config).await.snapshot_isolation());
}

/// A pooled connection must not be left inside a transaction, which would
/// keep the snapshot of its first read.
#[tokio::test]
async fn pooled_connections_hold_no_transaction() {
    let mut config = require_sqlserver!();
    config.max_connections = 1;
    let cat = connect(config.clone()).await;
    let ds = source(&cat, "tpch", "nation").await;
    scan_all(ds.as_ref(), &ScanContext::default()).await;
    let row = client(&config)
        .await
        .simple_query(
            "SELECT COUNT(*) FROM sys.dm_exec_sessions \
             WHERE program_name = 'arneb' AND status = 'sleeping' AND open_transaction_count > 0",
        )
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.get::<i32, _>(0), Some(0));
}

#[tokio::test]
async fn unreachable_server_and_bad_password_are_connection_errors() {
    let config = require_sqlserver!();
    let refused = |config| async {
        let error = SqlServerCatalog::connect("ms", config).await.unwrap_err();
        error.to_string()
    };
    let mut unreachable = SqlServerConfig::new("sqlserver://127.0.0.1:1/arneb");
    unreachable.password = Some("do-not-log-me".into());
    let err = refused(unreachable).await;
    assert!(err.contains("connection failed"), "{err}");
    assert!(!err.contains("do-not-log-me"), "{err}");

    let mut wrong = config.clone();
    wrong.password = Some("do-not-log-me".into());
    let err = refused(wrong).await;
    assert!(err.contains("Login failed"), "{err}");
    assert!(!err.contains("do-not-log-me"), "{err}");

    let mut missing = config;
    missing.connection_url += "_missing";
    let err = refused(missing).await;
    assert!(err.contains("arneb_missing"), "{err}");
}

fn ids(batches: &[RecordBatch]) -> BTreeSet<i64> {
    let values = |b: &RecordBatch| b.column(0).as_primitive::<Int64Type>().values().to_vec();
    batches.iter().flat_map(values).collect()
}

#[tokio::test]
async fn dynamic_in_list_is_exact_under_the_threshold_and_a_range_over_it() {
    let mut config = require_sqlserver!();
    let keys = [5_i64, 17, 4_000, 4_001, 90_000];
    let dynamic = PlanExpr::InList {
        expr: Box::new(col(0)),
        list: keys.iter().map(|&k| lit(ScalarValue::Int64(k))).collect(),
        negated: false,
        span: None,
    };
    let ctx = ScanContext {
        filters: vec![dynamic],
        dynamic_filters_start: Some(0),
        ..Default::default()
    }
    .with_projection(vec![0]);
    config.domain_compaction_threshold = 10;
    let cat = connect(config.clone()).await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let exact = ids(&scan_all(ds.as_ref(), &ctx).await);
    assert_eq!(exact, keys.into_iter().collect());

    config.domain_compaction_threshold = 2;
    let cat = connect(config).await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let ranged = ids(&scan_all(ds.as_ref(), &ctx).await);
    assert_eq!(ranged, (5..=90_000).collect());
}
