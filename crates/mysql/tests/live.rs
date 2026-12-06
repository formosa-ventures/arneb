//! Tests against a real MySQL loaded with `docker/mysql/init`.
//!
//! Skipped unless `ARNEB_TEST_MYSQL_URL` is set, e.g.
//!
//! ```text
//! docker compose up -d mysql
//! ARNEB_TEST_MYSQL_URL=mysql://arneb:arneb@127.0.0.1:3307 \
//!   cargo test -p arneb-mysql --test live
//! ```
//!
//! The connector refuses a password inside its URL, so the helper moves
//! the test URL's password into the config's `password` field.

use std::collections::BTreeSet;
use std::sync::Arc;

use arneb_catalog::{CatalogProvider, TableProvider};
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::stream::collect_stream;
use arneb_common::types::{DataType, ScalarValue, TableReference, TimeUnit};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{DataSource, ScanContext};
use arneb_mysql::{MysqlCatalog, MysqlConfig};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Int8Type, TimestampMicrosecondType,
};
use futures::StreamExt;
use mysql_async::prelude::Queryable;

fn url() -> Option<String> {
    std::env::var("ARNEB_TEST_MYSQL_URL").ok()
}

macro_rules! require_mysql {
    () => {
        match url() {
            Some(u) => u,
            None => {
                eprintln!("ARNEB_TEST_MYSQL_URL not set; skipping");
                return;
            }
        }
    };
}

/// The test URL as a connector config: the password moves to its field.
fn config(url: &str) -> MysqlConfig {
    let opts = mysql_async::Opts::from_url(url).expect("ARNEB_TEST_MYSQL_URL");
    let mut config = MysqlConfig::new(format!(
        "mysql://{}:{}/{}",
        opts.ip_or_hostname(),
        opts.tcp_port(),
        opts.db_name().unwrap_or_default()
    ));
    config.user = opts.user().map(String::from);
    config.password = opts.pass().map(String::from);
    config
}

async fn catalog(url: &str, tweak: impl FnOnce(&mut MysqlConfig)) -> MysqlCatalog {
    let mut config = config(url);
    tweak(&mut config);
    MysqlCatalog::connect("my", config).await.unwrap()
}

async fn table(cat: &MysqlCatalog, schema: &str, name: &str) -> Arc<dyn TableProvider> {
    cat.schema(schema)
        .await
        .unwrap_or_else(|| panic!("schema {schema}"))
        .table(name)
        .await
        .unwrap_or_else(|| panic!("table {name}"))
}

async fn source(cat: &MysqlCatalog, schema: &str, name: &str) -> Arc<dyn DataSource> {
    let t = table(cat, schema, name).await;
    cat.connector_factory()
        .create_data_source(
            &TableReference {
                catalog: Some("my".into()),
                schema: Some(schema.into()),
                table: name.into(),
            },
            &t.schema(),
            &t.properties(),
        )
        .await
        .unwrap()
}

async fn scan_all(ds: &dyn DataSource, ctx: &ScanContext) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    for p in 0..ds.partition_count() {
        out.extend(
            collect_stream(ds.scan(ctx, p).await.unwrap())
                .await
                .unwrap(),
        );
    }
    out
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

fn col(index: usize) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: format!("c{index}"),
        span: None,
    }
}

fn lit(value: ScalarValue) -> PlanExpr {
    PlanExpr::Literal { value, span: None }
}

fn text(v: &str) -> PlanExpr {
    lit(ScalarValue::Utf8(v.into()))
}

fn bin(l: PlanExpr, op: BinaryOp, r: PlanExpr) -> PlanExpr {
    PlanExpr::BinaryOp {
        left: Box::new(l),
        op,
        right: Box::new(r),
        span: None,
    }
}

async fn remote_count(url: &str, sql: &str) -> i64 {
    let mut conn = mysql_async::Conn::from_url(url).await.unwrap();
    let n: Option<i64> = conn.query_first(sql).await.unwrap();
    conn.disconnect().await.unwrap();
    n.unwrap()
}

#[tokio::test]
async fn discovery() {
    let url = require_mysql!();
    let cat = catalog(&url, |_| {}).await;
    let schemas = cat.schema_names().await;
    assert!(schemas.contains(&"tpch".to_string()), "{schemas:?}");
    assert!(schemas.contains(&"arneb_test".to_string()));
    for system in ["mysql", "sys", "information_schema", "performance_schema"] {
        assert!(!schemas.contains(&system.to_string()), "{schemas:?}");
    }

    let tables = cat.schema("arneb_test").await.unwrap().table_names().await;
    for t in [
        "all_types",
        "keyed",
        "MixedCase",
        "keyed_view",
        "collations",
    ] {
        assert!(tables.contains(&t.to_string()), "{t} in {tables:?}");
    }
    // Case-insensitive fallback, and an unknown table.
    let mixed = table(&cat, "arneb_test", "mixedcase").await;
    assert_eq!(mixed.schema()[0].name, "Id");
    assert_eq!(
        mixed.canonical_name(),
        Some(("arneb_test".to_string(), "MixedCase".to_string()))
    );
    assert!(cat
        .schema("arneb_test")
        .await
        .unwrap()
        .table("missing")
        .await
        .is_none());

    let nation = table(&cat, "tpch", "nation").await;
    assert_eq!(nation.statistics().unwrap().row_count, Some(25));
    assert!(!nation.schema()[1].nullable, "n_name is NOT NULL");
    assert_eq!(nation.schema()[1].data_type, DataType::Char(25));
}

#[tokio::test]
async fn every_mapped_type_round_trips() {
    let url = require_mysql!();
    let cat = catalog(&url, |_| {}).await;
    let t = table(&cat, "arneb_test", "all_types").await;
    let types: Vec<DataType> = t.schema().iter().map(|c| c.data_type.clone()).collect();
    let ts = |tz: Option<&str>| DataType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: tz.map(String::from),
    };
    assert_eq!(
        types,
        vec![
            DataType::Int32,
            DataType::Int8,
            DataType::Int8,
            DataType::Int16,
            DataType::Int16,
            DataType::Int32,
            DataType::Int32,
            DataType::Int32,
            DataType::Int64,
            DataType::Int64,
            DataType::Decimal128 {
                precision: 20,
                scale: 0
            },
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal128 {
                precision: 15,
                scale: 2
            },
            DataType::Char(5),
            DataType::Utf8,
            DataType::Utf8,
            DataType::Utf8,
            DataType::Utf8,
            DataType::Boolean,
            DataType::Binary,
            DataType::Binary,
            DataType::Date32,
            ts(None),
            ts(Some("UTC")),
            DataType::Utf8, // TIME: unsupported, read fails
        ]
    );

    let ds = source(&cat, "arneb_test", "all_types").await;
    let ctx = ScanContext::default().with_projection((0..25).collect());
    let batches = scan_all(ds.as_ref(), &ctx).await;
    assert_eq!(rows(&batches), 3);
    let b = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let ids = b.column(0).as_primitive::<Int32Type>();
    let row = |id: i32| (0..3).find(|&r| ids.value(r) == id).unwrap();
    let (r1, r2, r3) = (row(1), row(2), row(3));

    assert_eq!(b.column(1).as_primitive::<Int8Type>().value(r1), 1);
    assert_eq!(b.column(2).as_primitive::<Int8Type>().value(r1), -128);
    assert_eq!(b.column(3).as_primitive::<Int16Type>().value(r1), 255);
    assert_eq!(b.column(4).as_primitive::<Int16Type>().value(r1), -32768);
    assert_eq!(b.column(5).as_primitive::<Int32Type>().value(r1), 65535);
    assert_eq!(b.column(6).as_primitive::<Int32Type>().value(r1), -8388608);
    assert_eq!(b.column(7).as_primitive::<Int32Type>().value(r1), i32::MAX);
    assert_eq!(
        b.column(8).as_primitive::<Int64Type>().value(r1),
        u32::MAX as i64
    );
    assert_eq!(b.column(9).as_primitive::<Int64Type>().value(r1), i64::MIN);
    assert_eq!(
        b.column(10).as_primitive::<Decimal128Type>().value(r1),
        u64::MAX as i128
    );
    assert_eq!(b.column(11).as_primitive::<Float32Type>().value(r1), 1.5);
    assert_eq!(b.column(12).as_primitive::<Float64Type>().value(r2), 1e300);
    assert_eq!(
        b.column(13).as_primitive::<Decimal128Type>().value(r1),
        123456789012345
    );
    assert_eq!(b.column(13).as_primitive::<Decimal128Type>().value(r2), -5);
    // CHAR values arrive without their padding, as Arneb stores CHAR.
    assert_eq!(b.column(14).as_string::<i32>().value(r1), "ab");
    assert_eq!(b.column(15).as_string::<i32>().value(r1), "O'Brien");
    assert_eq!(b.column(15).as_string::<i32>().value(r2), "");
    assert_eq!(b.column(16).as_string::<i32>().value(r2), "naïve ✓");
    assert_eq!(b.column(17).as_string::<i32>().value(r1), "large");
    assert_eq!(b.column(18).as_string::<i32>().value(r1), "{\"k\": 1}");
    assert!(b.column(19).as_boolean().value(r1));
    assert!(!b.column(19).as_boolean().value(r2));
    assert_eq!(
        b.column(20).as_binary::<i32>().value(r1),
        &[0xde, 0xad, 0xbe, 0xef]
    );
    assert_eq!(b.column(21).as_binary::<i32>().value(r1), &[0x00, 0xff]);
    assert_eq!(b.column(22).as_primitive::<Date32Type>().value(r1), 10471);
    assert_eq!(
        b.column(22).as_primitive::<Date32Type>().value(r2),
        -354_285
    );
    let dt = b.column(23).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(dt.value(r1), 981_173_106_789_012);
    assert_eq!(dt.value(r2), -1);
    // TIMESTAMP is read in UTC whatever the server's time zone.
    let tz = b.column(24).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(tz.value(r1), 981_165_906_000_000);
    assert_eq!(tz.value(r2), 1_000_000);
    assert!(
        (1..25).all(|c| b.column(c).is_null(r3)),
        "row 3 is all NULL"
    );
}

#[tokio::test]
async fn unsupported_type_fails_only_when_read() {
    let url = require_mysql!();
    let cat = catalog(&url, |_| {}).await;
    let ds = source(&cat, "arneb_test", "all_types").await;
    let err = match ds
        .scan(&ScanContext::default().with_projection(vec![0, 25]), 0)
        .await
    {
        Ok(_) => panic!("reading a TIME column should fail"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("unsupported MySQL type 'time'"), "{err}");
}

#[tokio::test]
async fn pushed_filters_match_remote_results() {
    let url = require_mysql!();
    let cat = catalog(&url, |c| {
        c.split_min_rows = 50_000;
        c.max_splits = 4;
    })
    .await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let filter = bin(
        bin(col(1), BinaryOp::Eq, lit(ScalarValue::Int32(3))),
        BinaryOp::And,
        PlanExpr::Between {
            expr: Box::new(col(0)),
            negated: false,
            low: Box::new(lit(ScalarValue::Int64(1_000))),
            high: Box::new(lit(ScalarValue::Int64(150_000))),
            span: None,
        },
    );
    let amount = bin(
        col(3),
        BinaryOp::Gt,
        lit(ScalarValue::Decimal128 {
            value: 5000,
            precision: 12,
            scale: 2,
        }),
    );
    let ctx = ScanContext::default().with_filters(vec![filter, amount]);
    let got = rows(&scan_all(ds.as_ref(), &ctx).await);
    let expected = remote_count(
        &url,
        "SELECT count(*) FROM arneb_test.keyed \
         WHERE grp = 3 AND id BETWEEN 1000 AND 150000 AND amount > 50.00",
    )
    .await;
    assert_eq!(got as i64, expected);
    assert!(got > 0);
}

/// Text predicates are pushed only to a NO PAD binary collation: on the
/// case-insensitive and the PAD SPACE columns MySQL would drop rows Arneb
/// keeps (`'ABC' <> 'abc'`, `'abc ' <> 'abc'`), so the source returns every
/// row and leaves the predicate to Arneb's filter above the scan.
#[tokio::test]
async fn text_conditions_push_only_to_exact_collations() {
    let url = require_mysql!();
    let cat = catalog(&url, |_| {}).await;
    let ds = source(&cat, "arneb_test", "collations").await;
    let count = |filter: PlanExpr| {
        let ds = ds.clone();
        async move {
            let ctx = ScanContext::default()
                .with_projection(vec![0])
                .with_filters(vec![filter]);
            rows(&scan_all(ds.as_ref(), &ctx).await)
        }
    };
    // Exact: pushed, and MySQL returns exactly Arneb's rows.
    assert_eq!(count(bin(col(3), BinaryOp::NotEq, text("abc"))).await, 4);
    assert_eq!(count(bin(col(3), BinaryOp::Eq, text("abc"))).await, 1);
    assert_eq!(count(bin(col(3), BinaryOp::Like, text("a_c"))).await, 2);
    assert_eq!(count(bin(col(3), BinaryOp::NotLike, text("a%"))).await, 2);
    // A LIKE pattern with a backslash is not pushed.
    assert_eq!(count(bin(col(3), BinaryOp::Like, text("a\\_c"))).await, 5);
    // Insensitive and PAD SPACE collations: nothing pushed.
    for column in [1, 2] {
        for filter in [
            bin(col(column), BinaryOp::NotEq, text("abc")),
            bin(col(column), BinaryOp::Eq, text("abc")),
            bin(col(column), BinaryOp::NotLike, text("a%")),
        ] {
            assert_eq!(count(filter).await, 5, "column {column}");
        }
    }
}

#[tokio::test]
async fn split_scan_returns_every_row_once() {
    let url = require_mysql!();
    let cat = catalog(&url, |c| {
        c.split_min_rows = 50_000;
        c.max_splits = 4;
    })
    .await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    assert_eq!(ds.partition_count(), 4);
    let ctx = ScanContext::default().with_projection(vec![0]);
    let mut ids = BTreeSet::new();
    let mut total = 0;
    for p in 0..4 {
        let batches = collect_stream(ds.scan(&ctx, p).await.unwrap())
            .await
            .unwrap();
        let n = rows(&batches);
        assert!(n > 0, "partition {p} is empty");
        for b in &batches {
            assert!(b.num_rows() <= 8192);
            ids.extend(
                b.column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied(),
            );
        }
        total += n;
    }
    assert_eq!(total, 200_000);
    assert_eq!(ids.len(), 200_000);
    assert_eq!(ids.first(), Some(&1));
    assert_eq!(ids.last(), Some(&200_000));

    // Small tables and views are not split.
    assert_eq!(source(&cat, "tpch", "nation").await.partition_count(), 1);
    assert_eq!(
        source(&cat, "arneb_test", "keyed_view")
            .await
            .partition_count(),
        1
    );
}

#[tokio::test]
async fn limit_and_empty_projection() {
    let url = require_mysql!();
    let cat = catalog(&url, |_| {}).await;
    let ds = source(&cat, "tpch", "nation").await;
    let limited = scan_all(ds.as_ref(), &ScanContext::default().with_limit(5)).await;
    assert_eq!(rows(&limited), 5);
    // An untranslatable filter disables the remote LIMIT.
    let local = PlanExpr::Function {
        order_by: None,
        name: "upper".into(),
        args: vec![col(1)],
        distinct: false,
        span: None,
    };
    let ctx = ScanContext::default().with_limit(5).with_filters(vec![bin(
        local,
        BinaryOp::Eq,
        text("X"),
    )]);
    assert_eq!(rows(&scan_all(ds.as_ref(), &ctx).await), 25);
    // count(*)-style scan: no columns, all rows.
    let counted = scan_all(ds.as_ref(), &ScanContext::default().with_projection(vec![])).await;
    assert_eq!(rows(&counted), 25);
    assert_eq!(counted[0].num_columns(), 0);
}

#[tokio::test]
async fn small_pool_serves_many_partitions_and_survives_cancellation() {
    let url = require_mysql!();
    let cat = catalog(&url, |c| {
        c.max_connections = 2;
        c.split_min_rows = 20_000;
        c.max_splits = 8;
    })
    .await;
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
    let url = require_mysql!();
    let cat = catalog(&url, |c| {
        c.max_connections = 1;
        c.pool_wait_timeout_secs = 1;
        c.split_min_rows = 20_000;
        c.max_splits = 2;
    })
    .await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let ctx = ScanContext::default().with_projection(vec![0]);

    // Partition 0 holds the only connection mid-result.
    let mut first = ds.scan(&ctx, 0).await.unwrap();
    assert!(first.next().await.unwrap().is_ok());

    let started = std::time::Instant::now();
    let err = match collect_stream(ds.scan(&ctx, 1).await.unwrap()).await {
        Ok(_) => panic!("a scan with no free connection should fail"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("pool_wait_timeout_secs"), "{err}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    drop(first);
}

#[tokio::test]
async fn decode_buffer_is_accounted_and_released() {
    let url = require_mysql!();
    let cat = catalog(&url, |_| {}).await;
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

#[tokio::test]
async fn unreachable_server_and_bad_password_are_connection_errors() {
    let Some(url) = url() else {
        return;
    };
    let mut unreachable = MysqlConfig::new("mysql://127.0.0.1:1/arneb");
    unreachable.password = Some("do-not-log-me".into());
    let err = MysqlCatalog::connect("my", unreachable)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("connection failed"), "{err}");
    assert!(!err.contains("do-not-log-me"), "{err}");

    let mut wrong = config(&url);
    wrong.password = Some("do-not-log-me".into());
    let err = MysqlCatalog::connect("my", wrong)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Access denied"), "{err}");
    assert!(!err.contains("do-not-log-me"), "{err}");
}

fn ids(batches: &[RecordBatch]) -> BTreeSet<i64> {
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

#[tokio::test]
async fn dynamic_in_list_is_exact_under_the_threshold_and_a_range_over_it() {
    let url = require_mysql!();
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

    let exact_cat = catalog(&url, |c| c.domain_compaction_threshold = 10).await;
    let exact = ids(&scan_all(&*source(&exact_cat, "arneb_test", "keyed").await, &ctx).await);
    assert_eq!(exact, keys.into_iter().collect());

    let compact_cat = catalog(&url, |c| c.domain_compaction_threshold = 2).await;
    let ranged = ids(&scan_all(&*source(&compact_cat, "arneb_test", "keyed").await, &ctx).await);
    assert_eq!(ranged, (5..=90_000).collect());
}

/// The connector reports the stored name whenever it resolves loosely.
#[tokio::test]
async fn name_resolution_conforms() {
    let url = require_mysql!();
    arneb_catalog::conformance::check_name_resolution(&catalog(&url, |_| {}).await)
        .await
        .unwrap();
}
