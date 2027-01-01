//! Discovery, reading and connections against a real Oracle loaded with
//! `docker/oracle/init`.
//!
//! Skipped unless `ARNEB_TEST_ORACLE_URL` is set:
//!
//! ```text
//! docker compose up -d --wait oracle
//! ARNEB_TEST_ORACLE_URL=oracle://arneb:arneb@127.0.0.1:1522/FREEPDB1 \
//!   cargo test -p arneb-oracle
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
use arneb_oracle::{OracleCatalog, OracleConfig};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{Decimal128Type, Float32Type, Float64Type, TimestampMicrosecondType};
use common::{bin, client, col, connect, lit, read, rows, scan_all, source, table};
use futures::StreamExt;

#[tokio::test]
async fn discovery() {
    let cat = connect(require_oracle!()).await;
    assert!(cat.server_version().contains('.'));
    let schemas = cat.schema_names().await;
    for schema in ["arneb", "tpch", "arneb_test"] {
        assert!(schemas.contains(&schema.to_string()), "{schemas:?}");
    }
    for system in ["sys", "SYS", "system", "xdb"] {
        assert!(!schemas.contains(&system.to_string()), "{schemas:?}");
    }
    let tables = cat.schema("arneb_test").await.unwrap().table_names().await;
    for t in [
        "all_types",
        "keyed",
        "MixedCase",
        "keyed_view",
        "SAME",
        "same",
    ] {
        assert!(tables.contains(&t.to_string()), "{t} in {tables:?}");
    }
    // Not the tables Oracle keeps nested tables and the like in.
    assert!(tables.iter().all(|t| !t.contains('$')), "{tables:?}");
    let mixed = table(&cat, "ARNEB_TEST", "mixedcase").await;
    assert_eq!(mixed.schema()[1].name, "Va]lue");
    assert_eq!(
        mixed.canonical_name(),
        Some(("arneb_test".to_string(), "MixedCase".to_string()))
    );
    assert_eq!(read(&cat, "MixedCase", vec![1]).await.num_rows(), 2);
    // Names that differ in case alone are told apart.
    for (name, column) in [("SAME", "upper_one"), ("same", "lower_one")] {
        let t = table(&cat, "arneb_test", name).await;
        assert_eq!(t.schema()[0].name, column);
    }
    let schema = cat.schema("arneb_test").await.unwrap();
    assert!(schema.table("missing").await.is_none());
    assert!(schema.table("Same").await.is_none());

    let nation = table(&cat, "tpch", "nation").await;
    assert_eq!(nation.statistics().unwrap().row_count, Some(25));
    assert_eq!(nation.schema()[1].name, "n_name");
    assert_eq!(nation.schema()[1].data_type, DataType::Char(25));
    assert!(!nation.schema()[1].nullable);
    // Never analyzed.
    let times = table(&cat, "arneb_test", "times").await;
    assert!(times.statistics().is_none());
    let view = table(&cat, "arneb_test", "keyed_view").await;
    assert!(view.statistics().is_none());
}

/// The connector reports the stored name whenever it resolves loosely.
#[tokio::test]
async fn name_resolution_conforms() {
    let cat = connect(require_oracle!()).await;
    arneb_catalog::conformance::check_name_resolution(&cat)
        .await
        .unwrap();
}

/// Columns of `all_types` before the unsupported ones.
const READABLE: usize = 25;

#[tokio::test]
async fn every_mapped_type_round_trips() {
    let cat = connect(require_oracle!()).await;
    let t = table(&cat, "arneb_test", "all_types").await;
    let types: Vec<DataType> = t.schema().iter().map(|c| c.data_type.clone()).collect();
    let ts = |tz: Option<&str>| DataType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: tz.map(String::from),
    };
    let dec = |precision, scale| DataType::Decimal128 { precision, scale };
    use DataType::*;
    let mut expected = vec![
        dec(10, 0),
        dec(38, 10),
        dec(15, 2),
        dec(38, 10),
        dec(38, 0),
        dec(5, 0),
        dec(4, 4),
        Float64,
        Float32,
        Float64,
        Boolean,
        Char(5),
        Char(5),
        Utf8,
        Utf8,
        Utf8,
        Utf8,
        Binary,
        Binary,
        ts(None),
        ts(None),
        ts(None),
        ts(None),
        ts(Some("UTC")),
        ts(Some("UTC")),
    ];
    assert_eq!(expected.len(), READABLE);
    expected.extend([Utf8, Utf8, Utf8, Utf8, Utf8, Utf8, Utf8]);
    assert_eq!(types, expected);

    let b = read(&cat, "all_types", (0..READABLE).collect()).await;
    let ids = b.column(0).as_primitive::<Decimal128Type>();
    let row = |id: i128| (0..3).find(|&r| ids.value(r) == id).unwrap();
    let (r1, r2, r3) = (row(1), row(2), row(3));
    let decimal = |c: usize| {
        let a = b.column(c).as_primitive::<Decimal128Type>();
        (a.value(r1), a.value(r2))
    };
    assert_eq!(decimal(1), (12_345_678_901_234, -1));
    assert_eq!(decimal(2), (123_456_789_012_345, -5));
    assert_eq!(decimal(3), (-12345678901234567890123456780123456789, 1));
    assert_eq!(decimal(4), (10_i128.pow(38) - 1, -1));
    assert_eq!(decimal(5), (99_900, -100));
    assert_eq!(decimal(6), (99, -1));
    let double = |c: usize, r| b.column(c).as_primitive::<Float64Type>().value(r);
    assert_eq!((double(7, r1), double(7, r2)), (-2.25, 0.0));
    let floats = b.column(8).as_primitive::<Float32Type>();
    assert_eq!((floats.value(r1), floats.value(r2)), (1.5, -0.5));
    assert!(double(9, r1) == 1e300 && double(9, r2).is_nan());
    let bools = b.column(10).as_boolean();
    assert!(bools.value(r1) && !bools.value(r2));
    let text = |c: usize| {
        let a = b.column(c).as_string::<i32>();
        let value = |r: usize| a.is_valid(r).then(|| a.value(r).to_string());
        (value(r1), value(r2))
    };
    let pair = |a: &str, b: &str| (Some(a.to_string()), Some(b.to_string()));
    // CHAR values arrive without their padding, as Arneb stores CHAR.
    assert_eq!(text(11), pair("ab", "abcde"));
    assert_eq!(text(12), pair("ab", ""));
    // Oracle stored the empty string as NULL. It tells an empty LOB from
    // NULL, but the driver does not.
    assert_eq!(text(13), (Some("O'Brien".into()), None));
    assert_eq!(text(14), pair("中文 😀", "x "));
    assert_eq!(text(15), (Some("clob".into()), None));
    assert_eq!(text(16), (Some("naïve".into()), None));
    let bytes = |c: usize, r: usize| b.column(c).as_binary::<i32>().value(r).to_vec();
    assert_eq!((bytes(17, r1), bytes(17, r2)), (vec![0, 0xff], vec![0]));
    assert_eq!(bytes(18, r1), [0xde, 0xad, 0xbe, 0xef]);
    assert!(b.column(18).is_null(r2));
    let time = |c: usize| {
        let a = b.column(c).as_primitive::<TimestampMicrosecondType>();
        (a.value(r1), a.value(r2))
    };
    let second = 981_173_106_000_000;
    // DATE has a time of day.
    assert_eq!(time(19), (904_742_055_000_000, -62_135_596_800_000_000));
    assert_eq!(time(20), (second + 789_012, 253_402_300_799_999_999));
    assert_eq!(time(21), (second, -1_000_000));
    // The digits after the sixth are cut, before 1970 too.
    assert_eq!(time(22), (second + 789_012, -1));
    // An instant, whatever time zone it was stored with.
    assert_eq!(time(23), (second + 789_000 - 7_200_000_000, 17_999_999_000));
    assert_eq!(time(24), (second + 789_012 - 28_800_000_000, -1));
    for c in 1..READABLE {
        assert!(b.column(c).is_null(r3), "column {c} of row 3 is NULL");
    }
}

#[tokio::test]
async fn long_values_are_complete() {
    let cat = connect(require_oracle!()).await;
    let b = read(&cat, "long_values", (0..4).collect()).await;
    let text = |c: usize| b.column(c).as_string::<i32>().value(0);
    assert_eq!(text(1), "v".repeat(1_000_000));
    assert_eq!(text(2), "中".repeat(300_000));
    assert_eq!(b.column(3).as_binary::<i32>().value(0), [b'b'; 1_000_000]);
}

#[tokio::test]
async fn unsupported_types_fail_only_when_read() {
    let cat = connect(require_oracle!()).await;
    let ds = source(&cat, "arneb_test", "all_types").await;
    for (column, name) in [
        (25, "ROWID"),
        (26, "JSON"),
        (27, "INTERVAL YEAR(2) TO MONTH"),
        (28, "XMLTYPE"),
        (29, "VECTOR"),
        (30, "POINT"),
        (31, "LONG"),
    ] {
        let ctx = ScanContext::default().with_projection(vec![0, column]);
        let err = match ds.scan(&ctx, 0).await {
            Ok(_) => panic!("reading {name} should fail"),
            Err(e) => e.to_string(),
        };
        let expected = format!("unsupported Oracle type '{name}'");
        assert!(err.contains(&expected), "{err}");
    }
}

/// The error of reading the whole of a table.
async fn read_error(cat: &OracleCatalog, name: &str) -> String {
    let ds = source(cat, "arneb_test", name).await;
    let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
    collect_stream(stream).await.unwrap_err().to_string()
}

#[tokio::test]
async fn values_arneb_cannot_hold_are_errors() {
    let mut config = require_oracle!();
    let cat = connect(config.clone()).await;
    let e = read_error(&cat, "too_fine").await;
    assert!(e.contains("does not fit DECIMAL(38,10)"), "{e}");
    assert!(e.contains("unconstrained_numeric_scale"), "{e}");
    let e = read_error(&cat, "julian").await;
    assert!(e.contains("column 'd'") && e.contains("1500-02-29"), "{e}");

    config.unconstrained_numeric_scale = 2;
    let cat = connect(config).await;
    let t = table(&cat, "arneb_test", "all_types").await;
    let scale_2 = DataType::Decimal128 {
        precision: 38,
        scale: 2,
    };
    assert_eq!(t.schema()[1].data_type, scale_2);
}

fn split(config: &mut OracleConfig, rows: u64, splits: usize) {
    config.split_min_rows = rows;
    config.max_splits = splits;
}

#[tokio::test]
async fn split_scan_returns_every_row_once() {
    let mut config = require_oracle!();
    split(&mut config, 50_000, 4);
    let cat = connect(config.clone()).await;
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
            ids.extend(b.column(0).as_primitive::<Decimal128Type>().values());
        }
    }
    assert_eq!((total, ids.len()), (200_000, 200_000));
    assert_eq!((ids.first(), ids.last()), (Some(&1), Some(&200_000)));

    // Keys with fractions are all in some range; keys too long to split by
    // are read at once.
    config.split_min_rows = 100;
    let cat = connect(config).await;
    for (name, partitions) in [("odd_keys", 4), ("huge_keys", 1)] {
        let ds = source(&cat, "arneb_test", name).await;
        assert_eq!(ds.partition_count(), partitions, "{name}");
        let all = scan_all(ds.as_ref(), &ScanContext::default()).await;
        assert_eq!(rows(&all), 1000, "{name}");
    }

    // Small tables and views are not split.
    assert_eq!(source(&cat, "tpch", "nation").await.partition_count(), 1);
    let view = source(&cat, "arneb_test", "keyed_view").await;
    assert_eq!(view.partition_count(), 1);
}

#[tokio::test]
async fn limit_and_empty_projection() {
    let cat = connect(require_oracle!()).await;
    let ds = source(&cat, "tpch", "nation").await;
    let limited = scan_all(ds.as_ref(), &ScanContext::default().with_limit(5)).await;
    assert_eq!(rows(&limited), 5);
    // A filter that stays in Arneb disables the remote FETCH FIRST.
    let text = lit(ScalarValue::Utf8("CHINA".into())); // n_name is CHAR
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
    let mut config = require_oracle!();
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
    let mut config = require_oracle!();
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
    let cat = connect(require_oracle!()).await;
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

/// `sid,serial#` of the sessions whose last statement contains `marker`.
fn sessions(config: &OracleConfig, marker: &str) -> Vec<String> {
    let sql = format!(
        "SELECT DISTINCT s.sid || ',' || s.serial# FROM v$session s \
         JOIN v$sql q ON q.sql_id IN (s.sql_id, s.prev_sql_id) \
         WHERE q.sql_text LIKE '%{marker}%' AND s.program = 'arneb'"
    );
    let c = client(config);
    let rows = c.query(&sql, &[]).unwrap();
    rows.map(|row| row.unwrap().get(0).unwrap()).collect()
}

/// `column >= marker`, which every row passes and which marks the statement.
fn marked(column: usize, marker: i64) -> ScanContext {
    let marker = lit(ScalarValue::Int64(marker));
    ScanContext::default().with_filters(vec![bin(col(column), BinaryOp::GtEq, marker)])
}

/// A result cut short by the server is an error, not a shorter table.
#[tokio::test]
async fn a_killed_session_is_an_error() {
    let config = require_oracle!();
    let cat = connect(config.clone()).await;
    let ds = source(&cat, "arneb_test", "big_view").await;
    let mut s = ds.scan(&marked(0, -424_201), 0).await.unwrap();
    assert!(s.next().await.unwrap().is_ok());
    let found = sessions(&config, "-424201");
    assert_eq!(found.len(), 1);
    let kill = format!("ALTER SYSTEM KILL SESSION '{}' IMMEDIATE", found[0]);
    client(&config).execute(&kill, &[]).unwrap();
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

/// The driver cannot interrupt a statement, so a cancelled one goes on in
/// the background. Nothing else waits for it.
#[tokio::test]
async fn dropping_a_scan_does_not_wait_for_its_statement() {
    let config = require_oracle!();
    let cat = connect(config.clone()).await;
    let ds = source(&cat, "arneb_test", "slow_view").await;
    let mut s = ds.scan(&marked(0, -424_202), 0).await.unwrap();
    // It runs, and sends nothing.
    let answer = tokio::time::timeout(Duration::from_secs(1), s.next()).await;
    assert!(answer.is_err());
    let found = sessions(&config, "-424202");
    assert_eq!(found.len(), 1);
    let started = Instant::now();
    drop(s);
    let keyed = source(&cat, "arneb_test", "keyed").await;
    let all = scan_all(keyed.as_ref(), &ScanContext::default()).await;
    assert_eq!(rows(&all), 200_000);
    assert!(started.elapsed() < Duration::from_secs(20));
    let kill = format!("ALTER SYSTEM KILL SESSION '{}' IMMEDIATE", found[0]);
    // "Marked for kill" is an error.
    let _ = client(&config).execute(&kill, &[]);
}

/// A server that accepts a connection and then says nothing.
#[tokio::test]
async fn a_silent_server_is_given_up_on() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut config = OracleConfig::new(format!("oracle://127.0.0.1:{port}/x"));
    (config.user, config.password) = (Some("u".into()), Some("p".into()));
    config.connect_timeout_secs = 1;
    let started = Instant::now();
    let e = OracleCatalog::connect("ora", config).await.unwrap_err();
    assert!(e.to_string().contains("connect_timeout_secs"), "{e}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn unreachable_server_and_bad_password_are_connection_errors() {
    let config = require_oracle!();
    let refused = |config| async {
        let error = OracleCatalog::connect("ora", config).await.unwrap_err();
        error.to_string()
    };
    let mut unreachable = OracleConfig::new("oracle://127.0.0.1:1/x");
    unreachable.password = Some("do-not-log-me".into());
    let err = refused(unreachable).await;
    assert!(err.contains("connection failed"), "{err}");
    assert!(!err.contains("do-not-log-me"), "{err}");

    let mut wrong = config.clone();
    wrong.password = Some("do-not-log-me".into());
    let err = refused(wrong).await;
    assert!(err.contains("ORA-01017"), "{err}");
    assert!(!err.contains("do-not-log-me"), "{err}");

    let mut missing = config;
    missing.connection_url += "_missing";
    let err = refused(missing).await;
    assert!(err.contains("12514"), "{err}");
}

fn ids(batches: &[RecordBatch]) -> BTreeSet<i128> {
    let values = |b: &RecordBatch| {
        b.column(0)
            .as_primitive::<Decimal128Type>()
            .values()
            .to_vec()
    };
    batches.iter().flat_map(values).collect()
}

#[tokio::test]
async fn dynamic_in_list_is_exact_under_the_threshold_and_a_range_over_it() {
    let mut config = require_oracle!();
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
    assert_eq!(exact, keys.into_iter().map(i128::from).collect());

    config.domain_compaction_threshold = 2;
    let cat = connect(config).await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let ranged = ids(&scan_all(ds.as_ref(), &ctx).await);
    assert_eq!(ranged, (5..=90_000).collect());
}

/// Dates and times cross the wire as text, which follows the session's
/// calendar: another one as the default must not change a year.
#[tokio::test]
async fn another_default_calendar_changes_no_date() {
    let config = require_oracle!();
    let admin = client(&config);
    // Left over from a run that failed.
    let _ = admin.execute("DROP USER arneb_calendar CASCADE", &[]);
    for sql in [
        "CREATE USER arneb_calendar IDENTIFIED BY \"arneb\"",
        "GRANT CREATE SESSION, DBA TO arneb_calendar",
        "CREATE TRIGGER arneb_calendar.thai AFTER LOGON ON arneb_calendar.SCHEMA BEGIN \
         EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_CALENDAR = ''Thai Buddha'''; END;",
    ] {
        admin.execute(sql, &[]).unwrap();
    }
    let mut thai = config.clone();
    let mut url = url::Url::parse(&config.connection_url).unwrap();
    url.set_username("arneb_calendar").unwrap();
    (thai.connection_url, thai.password) = (url.into(), Some("arneb".into()));
    let session = client(&thai);
    let sql = "SELECT TO_CHAR(DATE '2024-01-01', 'YYYY') FROM dual";
    let mut years = session.query(sql, &[]).unwrap();
    let year: String = years.next().unwrap().unwrap().get(0).unwrap();
    assert_eq!(year, "2567");

    let (usual, thai) = (connect(config).await, connect(thai).await);
    let read_times = async |cat: &OracleCatalog| {
        let ds = source(cat, "arneb_test", "times").await;
        let columns = ScanContext::default().with_projection((0..ds.schema().len()).collect());
        let all = scan_all(ds.as_ref(), &columns).await;
        let first = all[0].column(1).as_primitive::<TimestampMicrosecondType>();
        let literal = lit(ScalarValue::Timestamp {
            value: first.value(0),
            unit: TimeUnit::Microsecond,
            timezone: None,
        });
        let filter = bin(col(1), BinaryOp::Eq, literal);
        let ctx = columns.with_filters(vec![filter]);
        (all, scan_all(ds.as_ref(), &ctx).await)
    };
    let expected = read_times(&usual).await;
    assert!(rows(&expected.1) > 0);
    assert_eq!(read_times(&thai).await, expected);
}
