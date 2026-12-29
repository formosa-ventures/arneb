//! Tests against a real PostgreSQL loaded with `docker/postgres/init`.
//!
//! Skipped unless `ARNEB_TEST_POSTGRES_URL` is set, e.g.
//!
//! ```text
//! docker compose up -d postgres
//! ARNEB_TEST_POSTGRES_URL=postgresql://arneb:arneb@127.0.0.1:5433/arneb \
//!   cargo test -p arneb-postgresql --test live
//! ```

use std::collections::BTreeSet;
use std::sync::Arc;

use arneb_catalog::{CatalogProvider, TableProvider};
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::stream::collect_stream;
use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference, TimeUnit};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{AggregatePushdown, DataSource, ScanContext, TopNPushdown};
use arneb_planner::{PlanExpr, SortExpr};
use arneb_postgresql::{PostgresCatalog, PostgresConfig};
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::{
    Array, AsArray, BinaryArray, Decimal128Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{Date32Type, Float64Type, Int16Type, Int32Type, Int64Type};
use futures::StreamExt;

fn url() -> Option<String> {
    std::env::var("ARNEB_TEST_POSTGRES_URL").ok()
}

macro_rules! require_postgres {
    () => {
        match url() {
            Some(u) => u,
            None => {
                eprintln!("ARNEB_TEST_POSTGRES_URL not set; skipping");
                return;
            }
        }
    };
}

async fn catalog(url: &str, tweak: impl FnOnce(&mut PostgresConfig)) -> PostgresCatalog {
    let mut config = PostgresConfig::new(url);
    tweak(&mut config);
    PostgresCatalog::connect("pg", config).await.unwrap()
}

async fn table(cat: &PostgresCatalog, schema: &str, name: &str) -> Arc<dyn TableProvider> {
    cat.schema(schema)
        .await
        .unwrap_or_else(|| panic!("schema {schema}"))
        .table(name)
        .await
        .unwrap_or_else(|| panic!("table {name}"))
}

async fn source(cat: &PostgresCatalog, schema: &str, name: &str) -> Arc<dyn DataSource> {
    let t = table(cat, schema, name).await;
    cat.connector_factory()
        .create_data_source(
            &TableReference {
                catalog: Some("pg".into()),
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

fn func(name: &str, args: Vec<PlanExpr>) -> PlanExpr {
    PlanExpr::Function {
        name: name.into(),
        args,
        distinct: false,
        order_by: None,
        span: None,
    }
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
    let (client, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    client.query_one(sql, &[]).await.unwrap().get(0)
}

#[tokio::test]
async fn ordered_topn_ranges_share_a_snapshot() {
    let url = require_postgres!();
    let (writer, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let pid: i32 = writer
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let name = format!("topn_snapshot_{pid}");
    let relation = format!("arneb_test.{name}");
    writer
        .batch_execute(&format!(
            "CREATE TABLE {relation} (id integer PRIMARY KEY);
         INSERT INTO {relation} VALUES (1), (2), (3);
         ANALYZE {relation}"
        ))
        .await
        .unwrap();
    let cat = catalog(&url, |c| {
        c.split_min_rows = 1;
        c.max_splits = 3;
    })
    .await;
    let table = source(&cat, "arneb_test", &name).await;
    assert_eq!(table.partition_count(), 3);
    let schema = table.schema();
    let topn = table
        .pushdown_topn(&TopNPushdown {
            projection: &[0],
            output_schema: &schema,
            order_by: &[SortExpr {
                expr: col(0),
                asc: true,
                nulls_first: false,
            }],
            filters: &[bin(col(0), BinaryOp::GtEq, lit(ScalarValue::Int32(1)))],
            limit: 2,
            partial: false,
        })
        .unwrap();
    assert_eq!(topn.scan_name(), "RemoteRangeTopNExec");
    let mut stream = topn.scan(&ScanContext::default(), 0).await.unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(
        first
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[1]
    );
    writer
        .execute(&format!("DELETE FROM {relation} WHERE id = 2"), &[])
        .await
        .unwrap();
    let remaining = collect_stream(stream).await.unwrap();
    let ids: Vec<_> = remaining
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    writer
        .batch_execute(&format!("DROP TABLE {relation}"))
        .await
        .unwrap();
    assert_eq!(ids, [2]);
}

#[tokio::test]
async fn disabled_topn_pushdown_keeps_sorting_in_arneb() {
    use arneb_planner::LogicalPlan;
    let url = require_postgres!();
    let cat = catalog(&url, |c| {
        c.topn_pushdown_enabled = false;
        c.split_min_rows = 1;
        c.max_splits = 3;
    })
    .await;
    let provider = table(&cat, "arneb_test", "all_types").await;
    let source = source(&cat, "arneb_test", "all_types").await;
    let schema = provider.schema();
    let properties = provider.properties();
    assert!(!properties.contains_key(arneb_planner::topn::TOPN_KEY));
    let keys = [SortExpr {
        expr: col(0),
        asc: false,
        nulls_first: false,
    }];
    for partial in [false, true] {
        assert!(source
            .pushdown_topn(&TopNPushdown {
                projection: &[0],
                output_schema: &schema[..1],
                order_by: &keys,
                filters: &[],
                limit: 2,
                partial,
            })
            .is_none());
    }
    let plan = LogicalPlan::Limit {
        limit: Some(2),
        offset: None,
        input: Box::new(LogicalPlan::Sort {
            order_by: keys.to_vec(),
            input: Box::new(LogicalPlan::Projection {
                exprs: vec![col(0)],
                schema: schema[..1].to_vec(),
                input: Box::new(LogicalPlan::TableScan {
                    table: TableReference::table("all_types"),
                    schema,
                    properties,
                    alias: None,
                    dynamic_filters_consumed: vec![],
                }),
            }),
        }),
    };
    assert!(arneb_planner::topn::scan_topn(&plan).is_none());
    let mut ctx = arneb_execution::ExecutionContext::new();
    ctx.register_data_source("all_types", source);
    let exec = ctx.create_physical_plan(&plan).unwrap();
    assert_eq!(exec.display_name(), "TopKExec");
    let batches = collect_stream(exec.execute(0).await.unwrap())
        .await
        .unwrap();
    let ids: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids, [3, 2]);
}

#[tokio::test]
async fn topn_remaps_sort_keys_and_filters_through_projections() {
    use arneb_planner::LogicalPlan;

    let url = require_postgres!();
    let cat = catalog(&url, |_| {}).await;
    let source = source(&cat, "arneb_test", "all_types").await;
    let schema = source.schema();
    let scan = LogicalPlan::TableScan {
        table: TableReference::table("all_types"),
        schema: schema.clone(),
        alias: None,
        properties: Default::default(),
        dynamic_filters_consumed: vec![],
    };
    // Project [c_int4, id], filter on c_int4, then expose only id for sorting.
    let projected = LogicalPlan::Projection {
        input: Box::new(scan),
        exprs: vec![col(3), col(0)],
        schema: vec![schema[3].clone(), schema[0].clone()],
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(projected),
        predicate: bin(col(0), BinaryOp::Gt, lit(ScalarValue::Int32(0))),
    };
    let ordered = LogicalPlan::Sort {
        input: Box::new(LogicalPlan::Projection {
            input: Box::new(filtered),
            exprs: vec![col(1)],
            schema: vec![schema[0].clone()],
        }),
        order_by: vec![SortExpr {
            expr: col(0),
            asc: false,
            nulls_first: false,
        }],
    };
    let mut ctx = arneb_execution::ExecutionContext::new();
    ctx.register_data_source("all_types", source);
    let exec = ctx
        .create_physical_plan(&LogicalPlan::Limit {
            input: Box::new(ordered),
            limit: Some(1),
            offset: None,
        })
        .unwrap();
    assert_eq!(exec.display_name(), "RemotePrimaryKeyTopNExec");
    let batches = collect_stream(exec.execute(0).await.unwrap())
        .await
        .unwrap();
    let ids: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids, [1]);
}

#[tokio::test]
async fn topn_orders_nullable_noninteger_columns_across_splits() {
    use arneb_planner::{topn::scan_topn, LogicalPlan};
    let url = require_postgres!();
    let cat = catalog(&url, |c| {
        c.split_min_rows = 1;
        c.max_splits = 3;
    })
    .await;
    let table = table(&cat, "arneb_test", "all_types").await;
    let schema = table.schema();
    let reference = TableReference::parse("pg.arneb_test.all_types").unwrap();
    let properties = table.properties();
    let source = cat
        .connector_factory()
        .create_data_source(&reference, &schema, &properties)
        .await
        .unwrap();
    assert_eq!(source.partition_count(), 3);
    let mut ctx = arneb_execution::ExecutionContext::new();
    ctx.register_data_source(reference.to_string(), source);
    let (pg, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);

    for key in [
        "c_bool",
        "c_date",
        "c_ts",
        "c_tstz",
        "c_bytea",
        "c_dec",
        "c_text",
        "c_varchar",
    ] {
        let index = schema.iter().position(|c| c.name == key).unwrap();
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let input = LogicalPlan::Projection {
                input: Box::new(LogicalPlan::TableScan {
                    table: reference.clone(),
                    schema: schema.clone(),
                    properties: properties.clone(),
                    alias: None,
                    dynamic_filters_consumed: vec![],
                }),
                exprs: vec![col(index), col(0)],
                schema: vec![schema[index].clone(), schema[0].clone()],
            };
            let plan = LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(input),
                    order_by: vec![
                        SortExpr {
                            expr: col(0),
                            asc,
                            nulls_first,
                        },
                        SortExpr {
                            expr: col(1),
                            asc: true,
                            nulls_first: false,
                        },
                    ],
                }),
                limit: Some(2),
                offset: None,
            };
            assert!(!scan_topn(&plan).unwrap().primary_key);
            let collation = if matches!(key, "c_text" | "c_varchar") {
                r#" COLLATE "C""#
            } else {
                ""
            };
            let sql = format!("SELECT id FROM arneb_test.all_types ORDER BY {key}{collation} {} NULLS {}, id LIMIT 2",
                if asc {"ASC"} else {"DESC"}, if nulls_first {"FIRST"} else {"LAST"});
            let expected: Vec<i32> = pg
                .query(&sql, &[])
                .await
                .unwrap()
                .iter()
                .map(|r| r.get(0))
                .collect();
            let worker = ctx.with_scan_task_count(1);
            for (context, operator) in [(&ctx, "RemoteTopNExec"), (&worker, "TopKExec")] {
                let exec = context.create_physical_plan(&plan).unwrap();
                assert_eq!(exec.display_name(), operator, "{sql}");
                let batches = collect_stream(exec.execute(0).await.unwrap())
                    .await
                    .unwrap();
                let ids: Vec<_> = batches
                    .iter()
                    .flat_map(|b| {
                        b.column(1)
                            .as_primitive::<Int32Type>()
                            .values()
                            .iter()
                            .copied()
                    })
                    .collect();
                assert_eq!(ids, expected, "{operator}: {sql}");
            }
        }
    }
}

#[tokio::test]
async fn expression_topn_sql_plans_keep_global_candidates() {
    use arneb_catalog::CatalogManager;
    use arneb_execution::InMemoryDataSource;
    use arneb_planner::{LogicalOptimizer, LogicalPlan, PlanFragmenter, QueryPlanner};

    fn replace_exchange(plan: &mut LogicalPlan) {
        match plan {
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Sort { input, .. } => replace_exchange(input),
            LogicalPlan::ExchangeNode { schema, .. } => {
                *plan = LogicalPlan::TableScan {
                    table: TableReference::table("candidates"),
                    schema: schema.clone(),
                    alias: None,
                    properties: Default::default(),
                    dynamic_filters_consumed: vec![],
                };
            }
            _ => panic!("unexpected global TopN plan: {plan}"),
        }
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|b| {
                let cast =
                    arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Int32).unwrap();
                cast.as_primitive::<Int32Type>().values().to_vec()
            })
            .collect()
    }
    let url = require_postgres!();
    let cat = Arc::new(
        catalog(&url, |c| {
            c.split_min_rows = 1;
            c.max_splits = 3;
        })
        .await,
    );
    let keyed_source = source(&cat, "arneb_test", "keyed").await;
    let source = source(&cat, "arneb_test", "all_types").await;
    let manager = CatalogManager::new("pg", "arneb_test");
    manager.register_catalog("pg", cat);
    for (sql, expected) in [
        (
            "SELECT id FROM all_types ORDER BY id + 1 DESC LIMIT 2",
            vec![3, 2],
        ),
        (
            "SELECT id FROM all_types ORDER BY id + 1 ASC LIMIT 2",
            vec![1, 2],
        ),
        (
            "SELECT id FROM all_types ORDER BY (id + 1) * (id - 2) DESC LIMIT 2",
            vec![3, 2],
        ),
        (
            "SELECT id FROM all_types ORDER BY c_int4 + 0 DESC NULLS LAST LIMIT 2",
            vec![1, 2],
        ),
        (
            "SELECT id FROM all_types ORDER BY id + c_int2 DESC NULLS LAST LIMIT 2",
            vec![2, 1],
        ),
        (
            "SELECT id FROM all_types ORDER BY id + c_int2 DESC NULLS FIRST LIMIT 2",
            vec![3, 2],
        ),
        (
            "SELECT id + 1 AS score FROM all_types ORDER BY score DESC LIMIT 2",
            vec![4, 3],
        ),
        (
            "SELECT id FROM all_types WHERE id > 1 ORDER BY id * 2 DESC, id DESC LIMIT 2",
            vec![3, 2],
        ),
        ("SELECT id FROM all_types ORDER BY c_dec + CAST(1 AS DECIMAL(12,2)) DESC NULLS LAST LIMIT 2", vec![1, 2]),
        ("SELECT id FROM all_types ORDER BY LENGTH(c_text) DESC NULLS LAST LIMIT 2", vec![2, 1]),
        ("SELECT id FROM all_types ORDER BY LENGTH(c_text) + 1 DESC NULLS LAST LIMIT 2", vec![2, 1]),
        ("SELECT id FROM all_types ORDER BY (c_dec + CAST(1 AS DECIMAL(12,2))) * CAST(2 AS DECIMAL(12,2)) DESC NULLS LAST LIMIT 2", vec![1, 2]),
        ("SELECT id FROM all_types ORDER BY ABS(id - 2) DESC, id ASC LIMIT 2", vec![1, 3]),
        ("SELECT id FROM all_types ORDER BY c_int4 IS NULL DESC, id ASC LIMIT 2", vec![3, 1]),
        // Math functions keep the argument's type (#495) and are pushed at
        // the root of a sort key: `pg_catalog` functions on `numeric`, the
        // argument itself for CEIL/FLOOR/ROUND of an integer.
        ("SELECT id FROM all_types ORDER BY ABS(c_dec) ASC NULLS LAST LIMIT 2", vec![2, 1]),
        ("SELECT id FROM all_types ORDER BY CEIL(c_dec) ASC NULLS LAST LIMIT 2", vec![2, 1]),
        ("SELECT id FROM all_types ORDER BY FLOOR(c_dec) DESC NULLS FIRST LIMIT 2", vec![3, 1]),
        ("SELECT id FROM all_types ORDER BY ROUND(c_int8) DESC NULLS LAST LIMIT 2", vec![2, 1]),
        ("SELECT id FROM all_types ORDER BY CEILING(c_int2) ASC NULLS LAST LIMIT 2", vec![1, 2]),
        // Ties broken by id: FLOOR(0.99) is 0, ROUND(0.50) is 1 (half away
        // from zero in both systems).
        (
            "SELECT id FROM keyed ORDER BY FLOOR(amount) ASC, id DESC LIMIT 2",
            vec![200000, 190099],
        ),
        (
            "SELECT id FROM keyed ORDER BY ROUND(amount) ASC, id DESC LIMIT 2",
            vec![200000, 190049],
        ),
        (
            "SELECT id FROM keyed ORDER BY CEIL(amount) DESC, id ASC LIMIT 2",
            vec![9901, 9902],
        ),
        (
            "SELECT id FROM keyed ORDER BY FLOOR(grp) DESC, id DESC LIMIT 2",
            vec![199996, 199989],
        ),
        (
            "SELECT id FROM keyed ORDER BY grp * 2 DESC, id DESC LIMIT 2",
            vec![199996, 199989],
        ),
        // A TopN runs remotely only if its whole filter does, so these also
        // check that negative literals are pushed.
        (
            "SELECT id FROM keyed WHERE grp > -1 \
             ORDER BY grp * 2 DESC, id DESC LIMIT 2",
            vec![199996, 199989],
        ),
        (
            "SELECT id FROM all_types WHERE c_int4 IN (-2147483648, -1) \
             ORDER BY id + 1 DESC LIMIT 2",
            vec![2],
        ),
    ] {
        let statement = arneb_sql_parser::parse(sql).unwrap();
        let (plan, _) = QueryPlanner::new(&manager)
            .plan_statement_with_context(&statement)
            .await
            .unwrap();
        let plan = LogicalOptimizer::default_rules().optimize(plan).unwrap();
        let fragment = PlanFragmenter::new()
            .with_worker_count(2)
            .fragment(plan.clone());
        assert_eq!(fragment.source_fragments.len(), 1, "{sql}");
        let candidate = arneb_planner::topn::scan_topn(&fragment.source_fragments[0].root)
            .unwrap_or_else(|| panic!("no candidate for {sql}: {plan}"));
        assert!(!candidate.primary_key, "{sql}");

        let mut ctx = arneb_execution::ExecutionContext::new();
        ctx.register_data_source("all_types", source.clone());
        ctx.register_data_source("keyed", keyed_source.clone());
        let source_exec = ctx
            .create_physical_plan(&fragment.source_fragments[0].root)
            .unwrap();
        assert_eq!(
            source_exec.display_name(),
            "RemoteTopNExec",
            "{sql}: {source_exec:?}"
        );
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let batches = collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(ids(&batches), expected, "{sql}");

        // Run two source tasks and merge their candidates with the global TopN.
        let mut candidates = Vec::new();
        for worker in 0..2 {
            let worker_ctx = ctx.with_scan_task_count(2).with_consumer_partition_id(worker);
            let exec = worker_ctx.create_physical_plan(&fragment.source_fragments[0].root).unwrap();
            assert!(format!("{exec:?}").contains("TopNSource"), "{sql}: remote candidates required");
            candidates.extend(collect_stream(exec.execute(0).await.unwrap()).await.unwrap());
        }
        assert!(rows(&candidates) <= 4, "{sql}: too many worker candidates");
        let mut global = fragment.root;
        replace_exchange(&mut global);
        ctx.register_data_source("candidates", Arc::new(InMemoryDataSource::new(
            fragment.source_fragments[0].root.schema(), candidates,
        )));
        let exec = ctx.create_physical_plan(&global).unwrap();
        let actual = collect_stream(exec.execute(0).await.unwrap()).await.unwrap();
        assert_eq!(ids(&actual), expected, "distributed: {sql}");
    }
}

/// ABS of an integer keeps its type, so ABS of the type's smallest value is
/// an error whether PostgreSQL computes it (pushed TopN) or Arneb does.
#[tokio::test]
async fn abs_of_the_smallest_integer_fails_pushed_or_local() {
    use arneb_catalog::CatalogManager;
    use arneb_planner::{LogicalOptimizer, PlanFragmenter, QueryPlanner};

    let url = require_postgres!();
    for pushdown in [true, false] {
        let cat = Arc::new(catalog(&url, |c| c.topn_pushdown_enabled = pushdown).await);
        let source = source(&cat, "arneb_test", "all_types").await;
        let manager = CatalogManager::new("pg", "arneb_test");
        manager.register_catalog("pg", cat);
        // Row 2 holds -2147483648 in c_int4, row 1 -32768 and the smallest
        // BIGINT in c_int2 and c_int8.
        for column in ["c_int2", "c_int4", "c_int8"] {
            let sql = format!("SELECT id FROM all_types ORDER BY ABS({column}) DESC LIMIT 2");
            let statement = arneb_sql_parser::parse(&sql).unwrap();
            let (plan, _) = QueryPlanner::new(&manager)
                .plan_statement_with_context(&statement)
                .await
                .unwrap();
            let plan = LogicalOptimizer::default_rules().optimize(plan).unwrap();
            let mut ctx = arneb_execution::ExecutionContext::new();
            ctx.register_data_source("all_types", source.clone());
            // With pushdown, run the source fragment: PostgreSQL computes
            // ABS there. Without, Arneb computes it in the local plan.
            let exec = if pushdown {
                let fragment = PlanFragmenter::new()
                    .with_worker_count(2)
                    .fragment(plan.clone());
                let exec = ctx
                    .create_physical_plan(&fragment.source_fragments[0].root)
                    .unwrap();
                assert_eq!(exec.display_name(), "RemoteTopNExec", "{sql}");
                exec
            } else {
                ctx.create_physical_plan(&plan).unwrap()
            };
            let e = match exec.execute(0).await {
                Ok(stream) => collect_stream(stream)
                    .await
                    .expect_err(&format!("{sql} (pushdown {pushdown})"))
                    .to_string(),
                Err(e) => e.to_string(),
            };
            assert!(
                e.contains("out of range"),
                "{sql} (pushdown {pushdown}): {e}"
            );
        }
    }
}

#[tokio::test]
async fn expression_topn_rejects_inexact_orderings() {
    let url = require_postgres!();
    let cat = catalog(&url, |_| {}).await;
    let source = source(&cat, "arneb_test", "all_types").await;
    let schema = source.schema();
    let expressions = [
        bin(col(5), BinaryOp::Plus, lit(ScalarValue::Float32(1.0))),
        bin(col(7), BinaryOp::Divide, col(7)),
        PlanExpr::Function {
            name: "random".into(),
            args: vec![],
            distinct: false,
            order_by: None,
            span: None,
        },
        // Math functions of a decimal or integer are pushed at the root of
        // a sort key; not of a float, an unconstrained numeric (Arneb reads
        // it rounded), with digits, or below another operation.
        func("abs", vec![col(6)]),
        func("ceil", vec![col(8)]),
        func("round", vec![col(7), lit(ScalarValue::Int32(1))]),
        bin(
            func("floor", vec![col(7)]),
            BinaryOp::Plus,
            func("floor", vec![col(7)]),
        ),
        bin(
            func("round", vec![col(3)]),
            BinaryOp::Plus,
            lit(ScalarValue::Int32(1)),
        ),
    ];
    for expr in expressions {
        for partial in [false, true] {
            assert!(
                source
                    .pushdown_topn(&TopNPushdown {
                        projection: &[0],
                        output_schema: &schema[..1],
                        order_by: &[SortExpr {
                            expr: expr.clone(),
                            asc: true,
                            nulls_first: false
                        }],
                        filters: &[],
                        limit: 2,
                        partial,
                    })
                    .is_none(),
                "{expr:?}"
            );
        }
    }
}

#[tokio::test]
async fn expression_topn_uses_general_strategy_and_global_merge() {
    use arneb_planner::LogicalPlan;
    let url = require_postgres!();
    let cat = catalog(&url, |c| {
        c.split_min_rows = 1;
        c.max_splits = 3;
    })
    .await;
    let source = source(&cat, "arneb_test", "all_types").await;
    let schema = source.schema();
    let order_by = vec![SortExpr {
        expr: bin(col(0), BinaryOp::Plus, lit(ScalarValue::Int32(1))),
        asc: false,
        nulls_first: false,
    }];
    for (partial, strategy, count) in [
        (false, "RemoteTopNExec", 1),
        (true, "RemotePartialTopNExec", 3),
    ] {
        let remote = source
            .pushdown_topn(&TopNPushdown {
                projection: &[0],
                output_schema: &schema[..1],
                order_by: &order_by,
                filters: &[],
                limit: 2,
                partial,
            })
            .unwrap();
        assert_eq!(remote.scan_name(), strategy);
        assert_eq!(remote.partition_count(), count);
        let scan = LogicalPlan::TableScan {
            table: TableReference::table("all_types"),
            schema: schema.clone(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        let mut ctx = arneb_execution::ExecutionContext::new();
        ctx.register_data_source("all_types", source.clone());
        let ctx = if partial {
            ctx.with_scan_task_count(1)
        } else {
            ctx
        };
        let exec = ctx
            .create_physical_plan(&LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(LogicalPlan::Projection {
                        input: Box::new(scan),
                        exprs: vec![col(0)],
                        schema: schema[..1].to_vec(),
                    }),
                    order_by: order_by.clone(),
                }),
                limit: Some(2),
                offset: None,
            })
            .unwrap();
        assert_eq!(
            exec.display_name(),
            if partial {
                "TopKExec"
            } else {
                "RemoteTopNExec"
            },
            "partial={partial}: {exec:?}"
        );
        let batches = collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        let ids: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, [3, 2]);
    }
}

#[tokio::test]
async fn topn_over_primary_key_ranges_and_other_sort_columns() {
    let url = require_postgres!();
    let cat = catalog(&url, |c| {
        c.split_min_rows = 1;
        c.max_splits = 3;
    })
    .await;
    let table = source(&cat, "arneb_test", "all_types").await;
    assert_eq!(table.partition_count(), 3);
    let schema = [table.schema()[0].clone()];
    let descending = |index| SortExpr {
        expr: col(index),
        asc: false,
        nulls_first: false,
    };
    let pk = [descending(0)];
    let ordinary = [descending(3), descending(0)];
    let range = [bin(col(0), BinaryOp::GtEq, lit(ScalarValue::Int32(2)))];
    // c_int4 contains i32::MAX, i32::MIN and NULL in primary-key order.
    for (keys, filters, partial, strategy, expected) in [
        (
            &pk[..],
            &[][..],
            false,
            "RemotePrimaryKeyTopNExec",
            vec![vec![3, 2]],
        ),
        (
            &pk[..],
            &range[..],
            true,
            "RemoteRangeTopNExec",
            vec![vec![3, 2]],
        ),
        (
            &ordinary[..],
            &[][..],
            false,
            "RemoteTopNExec",
            vec![vec![1, 2]],
        ),
        (
            &ordinary[..],
            &range[..],
            true,
            "RemotePartialTopNExec",
            vec![vec![2], vec![3]],
        ),
    ] {
        let topn = table
            .pushdown_topn(&TopNPushdown {
                projection: &[0],
                output_schema: &schema,
                order_by: keys,
                filters,
                limit: 2,
                partial,
            })
            .unwrap();
        assert_eq!(topn.scan_name(), strategy);
        assert_eq!(topn.partition_count(), expected.len());
        for (partition, ids) in expected.into_iter().enumerate() {
            let batches =
                collect_stream(topn.scan(&ScanContext::default(), partition).await.unwrap())
                    .await
                    .unwrap();
            let actual: Vec<_> = batches
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_primitive::<Int32Type>()
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(actual, ids);
        }
    }
    let unsupported = [descending(9)]; // blank-padded char
    assert!(table
        .pushdown_topn(&TopNPushdown {
            projection: &[0],
            output_schema: &schema,
            order_by: &unsupported,
            filters: &[],
            limit: 1,
            partial: false,
        })
        .is_none());

    let view = source(&cat, "arneb_test", "keyed_view").await;
    let view_schema = [view.schema()[0].clone()];
    let topn = view
        .pushdown_topn(&TopNPushdown {
            projection: &[0],
            output_schema: &view_schema,
            order_by: &pk,
            filters: &[],
            limit: 1,
            partial: false,
        })
        .unwrap();
    assert_eq!(topn.scan_name(), "RemoteTopNExec");
}

#[tokio::test]
async fn boolean_aggregates_over_single_and_range_partitions() {
    let url = require_postgres!();
    let names = ["BOOL_AND", "BOOL_OR"];
    let aggregates = names.map(|name| PlanExpr::Function {
        name: name.into(),
        args: vec![col(1)],
        distinct: false,
        order_by: None,
        span: None,
    });
    let output_schema = names.map(|name| ColumnInfo {
        name: name.into(),
        data_type: DataType::Boolean,
        nullable: true,
    });
    let all_rows = (Some(false), Some(true));
    // all_types.c_bool in primary-key order: true, false, NULL.
    for splits in [1, 3] {
        let cat = catalog(&url, |config| {
            config.split_min_rows = 1;
            config.max_splits = splits;
        })
        .await;
        let table = source(&cat, "arneb_test", "all_types").await;
        assert_eq!(table.partition_count(), splits);
        for partial in [false, true] {
            let aggregate = table
                .pushdown_aggregate(&AggregatePushdown {
                    group_by: &[],
                    aggregates: &aggregates,
                    filters: &[],
                    output_schema: &output_schema,
                    partial,
                })
                .unwrap();
            let expected = if partial && splits == 3 {
                vec![
                    (Some(true), Some(true)),
                    (Some(false), Some(false)),
                    (None, None),
                ]
            } else {
                vec![all_rows]
            };
            assert_eq!(aggregate.partition_count(), expected.len());
            for (partition, row) in expected.into_iter().enumerate() {
                let batches = collect_stream(
                    aggregate
                        .scan(&ScanContext::default(), partition)
                        .await
                        .unwrap(),
                )
                .await
                .unwrap();
                let actual = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_boolean()
                            .iter()
                            .zip(batch.column(1).as_boolean().iter())
                    })
                    .collect::<Vec<_>>();
                assert_eq!(actual, [row], "partition {partition}");
            }
        }
    }
}

/// A GROUP BY without aggregate functions pushes down as `SELECT keys ...
/// GROUP BY keys`: every partition is free of duplicates, and together the
/// partitions hold each key once per split it occurs in.
#[tokio::test]
async fn group_by_without_aggregates_deduplicates_remotely() {
    let url = require_postgres!();
    // arneb_test.keyed: grp = id % 7, label = 'label-' || id % 100.
    let group_by = [col(1), col(2)];
    let output_schema = [
        ColumnInfo {
            name: "grp".into(),
            data_type: DataType::Int32,
            nullable: false,
        },
        ColumnInfo {
            name: "label".into(),
            data_type: DataType::Utf8,
            nullable: false,
        },
    ];
    let filters = [bin(col(1), BinaryOp::Lt, lit(ScalarValue::Int32(3)))];
    for splits in [1, 4] {
        let cat = catalog(&url, |config| {
            config.split_min_rows = 1;
            config.max_splits = splits;
        })
        .await;
        let table = source(&cat, "arneb_test", "keyed").await;
        assert_eq!(table.partition_count(), splits);
        for partial in [false, true] {
            let aggregate = table
                .pushdown_aggregate(&AggregatePushdown {
                    group_by: &group_by,
                    aggregates: &[],
                    filters: &filters,
                    output_schema: &output_schema,
                    partial,
                })
                .unwrap();
            let partitions = if partial { splits } else { 1 };
            assert_eq!(aggregate.partition_count(), partitions);
            let mut all = BTreeSet::new();
            for partition in 0..partitions {
                let batches = collect_stream(
                    aggregate
                        .scan(&ScanContext::default(), partition)
                        .await
                        .unwrap(),
                )
                .await
                .unwrap();
                let keys: Vec<(i32, String)> = batches
                    .iter()
                    .flat_map(|batch| {
                        let grp = batch.column(0).as_primitive::<Int32Type>();
                        let label = batch.column(1).as_string::<i32>();
                        (0..batch.num_rows())
                            .map(|i| (grp.value(i), label.value(i).to_string()))
                            .collect::<Vec<_>>()
                    })
                    .collect();
                let unique: BTreeSet<_> = keys.iter().cloned().collect();
                assert_eq!(unique.len(), keys.len(), "partition {partition}");
                all.extend(unique);
            }
            // 3 of the 7 groups, each with 100 / gcd(7, 100) labels.
            assert_eq!(all.len(), 300, "splits {splits}, partial {partial}");
        }
    }
}

#[tokio::test]
async fn discovery() {
    let url = require_postgres!();
    let cat = catalog(&url, |_| {}).await;
    let schemas = cat.schema_names().await;
    assert!(schemas.contains(&"tpch".to_string()), "{schemas:?}");
    assert!(schemas.contains(&"arneb_test".to_string()));
    assert!(!schemas
        .iter()
        .any(|s| s.starts_with("pg_") || s == "information_schema"));

    let tables = cat.schema("arneb_test").await.unwrap().table_names().await;
    for t in ["all_types", "keyed", "MixedCase", "keyed_view", "keyed_mv"] {
        assert!(tables.contains(&t.to_string()), "{t} in {tables:?}");
    }
    // Case-insensitive fallback, and an unknown table.
    let mixed = table(&cat, "arneb_test", "mixedcase").await;
    assert_eq!(mixed.schema()[0].name, "Id");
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
}

#[tokio::test]
async fn every_mapped_type_round_trips() {
    let url = require_postgres!();
    let cat = catalog(&url, |_| {}).await;
    let ds = source(&cat, "arneb_test", "all_types").await;
    // Every column but the jsonb one (17).
    let ctx = ScanContext::default().with_projection((0..17).collect());
    let batches = scan_all(ds.as_ref(), &ctx).await;
    assert_eq!(rows(&batches), 3);
    let b = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let by_id = |id: i32| {
        b.column(0)
            .as_primitive::<Int32Type>()
            .iter()
            .position(|v| v == Some(id))
            .unwrap()
    };
    let (r1, r2, r3) = (by_id(1), by_id(2), by_id(3));

    assert!(b.column(1).as_boolean().value(r1));
    assert_eq!(b.column(2).as_primitive::<Int16Type>().value(r1), -32768);
    assert_eq!(b.column(3).as_primitive::<Int32Type>().value(r2), i32::MIN);
    assert_eq!(b.column(4).as_primitive::<Int64Type>().value(r1), i64::MIN);
    assert_eq!(b.column(6).as_primitive::<Float64Type>().value(r2), 1e300);
    let dec = b
        .column(7)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(dec.value(r1), 123_456_789_012_345);
    assert_eq!(dec.value(r2), -5);
    let num = b
        .column(8)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(num.scale(), 10);
    assert_eq!(num.value(r1), 31_415_926_535);
    assert_eq!(num.value(r2), -123_456_789_012_345_678_905_000_000_000);
    let text = |c: usize| b.column(c).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(text(9).value(r1), "ab   ", "char(5) keeps its padding");
    assert_eq!(text(10).value(r1), "O'Brien");
    assert_eq!(text(10).value(r2), "");
    assert_eq!(text(11).value(r2), "naïve ✓");
    let dates = b.column(12).as_primitive::<Date32Type>();
    assert_eq!(dates.value(r1), 10_471); // 1998-09-02
    assert_eq!(dates.value(r2), -719_162); // 0001-01-01
    let ts = b
        .column(13)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(ts.value(r1), 981_173_106_789_012);
    assert_eq!(ts.value(r2), -1);
    let tstz = b
        .column(14)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(tstz.timezone(), Some("UTC"));
    assert_eq!(tstz.value(r1), 981_165_906_000_000); // 02:05:06 UTC
    assert_eq!(text(15).value(r1), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
    let bytes = b.column(16).as_any().downcast_ref::<BinaryArray>().unwrap();
    assert_eq!(bytes.value(r1), [0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(bytes.value(r2), b"");
    for c in 1..17 {
        assert!(b.column(c).is_null(r3), "column {c} NULL in row 3");
    }
    let _ = TimeUnit::Microsecond;
}

#[tokio::test]
async fn unsupported_type_fails_only_when_read() {
    let url = require_postgres!();
    let cat = catalog(&url, |_| {}).await;
    let ds = source(&cat, "arneb_test", "all_types").await;
    for ctx in [
        ScanContext::default(),
        ScanContext::default().with_projection(vec![0, 17]),
    ] {
        let err = match ds.scan(&ctx, 0).await {
            Ok(_) => panic!("scan with c_json should fail"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("c_json") && err.contains("jsonb"), "{err}");
    }
    let ok = scan_all(
        ds.as_ref(),
        &ScanContext::default().with_projection(vec![0]),
    )
    .await;
    assert_eq!(rows(&ok), 3);
}

#[tokio::test]
async fn user_type_named_like_a_builtin_is_unsupported() {
    let url = require_postgres!();
    let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    client
        .batch_execute(
            "DROP SCHEMA IF EXISTS arneb_shadow CASCADE; \
             CREATE SCHEMA arneb_shadow; \
             CREATE TYPE arneb_shadow.date AS ENUM ('x'); \
             CREATE TABLE arneb_shadow.t (id int, d arneb_shadow.date); \
             INSERT INTO arneb_shadow.t VALUES (1, 'x');",
        )
        .await
        .unwrap();
    let cat = catalog(&url, |_| {}).await;
    let ds = source(&cat, "arneb_shadow", "t").await;
    let err = match ds.scan(&ScanContext::default(), 0).await {
        Ok(_) => panic!("an enum named date must not be read as a date"),
        Err(e) => e.to_string(),
    };
    client
        .batch_execute("DROP SCHEMA arneb_shadow CASCADE")
        .await
        .unwrap();
    assert!(err.contains("arneb_shadow.date"), "{err}");
}

#[tokio::test]
async fn inexact_numeric_fails() {
    let url = require_postgres!();
    // At scale 0 the unconstrained numeric 3.1415926535 cannot be read exactly.
    let cat = catalog(&url, |c| c.unconstrained_numeric_scale = 0).await;
    let ds = source(&cat, "arneb_test", "all_types").await;
    let stream = ds
        .scan(&ScanContext::default().with_projection(vec![8]), 0)
        .await
        .unwrap();
    let err = collect_stream(stream).await.unwrap_err().to_string();
    assert!(err.contains("c_num") && err.contains("rounding"), "{err}");
}

#[tokio::test]
async fn pushed_filters_match_remote_results() {
    let url = require_postgres!();
    let cat = catalog(&url, |c| {
        c.split_min_rows = 50_000;
        c.max_splits = 4;
    })
    .await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    // grp = 3 AND label LIKE 'label-1%' AND id BETWEEN 1000 AND 150000
    // AND upper(label) = 'X' OR TRUE   (the last stays local)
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
    let like = bin(
        col(2),
        BinaryOp::Like,
        lit(ScalarValue::Utf8("label-1%".into())),
    );
    let ctx = ScanContext::default().with_filters(vec![filter, like]);
    let got = rows(&scan_all(ds.as_ref(), &ctx).await);
    let expected = remote_count(
        &url,
        "SELECT count(*) FROM arneb_test.keyed \
         WHERE grp = 3 AND id BETWEEN 1000 AND 150000 AND label LIKE 'label-1%'",
    )
    .await;
    assert_eq!(got as i64, expected);
    assert!(got > 0);
}

#[tokio::test]
async fn uuid_conditions_stay_local() {
    let url = require_postgres!();
    let cat = catalog(&url, |_| {}).await;
    let ds = source(&cat, "arneb_test", "all_types").await;
    // Pushed, PostgreSQL would compare as uuid: `<>` against the upper-case
    // spelling drops row 1, and `= 'xyz'` / LIKE would be errors. Kept local,
    // the source returns every row and FilterExec decides.
    let upper = lit(ScalarValue::Utf8(
        "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11".into(),
    ));
    for filter in [
        bin(col(15), BinaryOp::NotEq, upper),
        bin(col(15), BinaryOp::Eq, lit(ScalarValue::Utf8("xyz".into()))),
        bin(
            col(15),
            BinaryOp::Like,
            lit(ScalarValue::Utf8("a0%".into())),
        ),
    ] {
        let ctx = ScanContext::default()
            .with_projection(vec![0, 15])
            .with_filters(vec![filter]);
        assert_eq!(rows(&scan_all(ds.as_ref(), &ctx).await), 3);
    }
}

#[tokio::test]
async fn split_scan_returns_every_row_once() {
    let url = require_postgres!();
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
    let url = require_postgres!();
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
        lit(ScalarValue::Utf8("X".into())),
    )]);
    assert_eq!(rows(&scan_all(ds.as_ref(), &ctx).await), 25);
    // count(*)-style scan: no columns, all rows.
    let counted = scan_all(ds.as_ref(), &ScanContext::default().with_projection(vec![])).await;
    assert_eq!(rows(&counted), 25);
    assert_eq!(counted[0].num_columns(), 0);
}

#[tokio::test]
async fn small_pool_serves_many_partitions_and_survives_cancellation() {
    let url = require_postgres!();
    let cat = catalog(&url, |c| {
        c.max_connections = 2;
        c.split_min_rows = 20_000;
        c.max_splits = 8;
    })
    .await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    assert_eq!(ds.partition_count(), 8);
    let ctx = ScanContext::default().with_projection(vec![0]);

    // Drop a stream mid-COPY: its connection must not poison the pool.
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
    let url = require_postgres!();
    let cat = catalog(&url, |c| {
        c.max_connections = 1;
        c.pool_wait_timeout_secs = 1;
        c.split_min_rows = 20_000;
        c.max_splits = 2;
    })
    .await;
    let ds = source(&cat, "arneb_test", "keyed").await;
    let ctx = ScanContext::default().with_projection(vec![0]);

    // Partition 0 holds the only connection mid-COPY.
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
    let url = require_postgres!();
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
async fn unreachable_database_is_a_connection_error() {
    if url().is_none() {
        return;
    }
    let mut config = PostgresConfig::new("postgresql://127.0.0.1:1/arneb");
    config.password = Some("do-not-log-me".into());
    let err = PostgresCatalog::connect("pg", config)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("connection failed"), "{err}");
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
    let url = require_postgres!();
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

    // Over the threshold the scan returns the whole min..max range: a
    // superset the join above it narrows back down.
    let compact_cat = catalog(&url, |c| c.domain_compaction_threshold = 2).await;
    let ranged = ids(&scan_all(&*source(&compact_cat, "arneb_test", "keyed").await, &ctx).await);
    assert_eq!(ranged, (5..=90_000).collect());
    assert!(exact.is_subset(&ranged));
}

/// The planner's path: fold the reference's case, then resolve it.
async fn read(
    cm: &arneb_catalog::CatalogManager,
    schema: &str,
    table: &str,
) -> Result<Arc<dyn TableProvider>, String> {
    let reference = TableReference {
        catalog: Some("pg".into()),
        schema: Some(schema.into()),
        table: table.into(),
    };
    let folded = cm
        .fold_reference_case(&reference)
        .await
        .map_err(|e| e.to_string())?;
    cm.resolve_table(&folded).await.map_err(|e| e.to_string())
}

/// Access rules are checked on the table PostgreSQL resolved, not only on
/// the name as written: `KEYED` or `ARNEB_TEST.keyed` must not read a
/// denied `arneb_test.keyed`, and the denial reads as a missing table.
#[tokio::test]
async fn access_rules_apply_to_the_resolved_name() {
    use arneb_catalog::{AccessRules, CatalogManager};
    let url = require_postgres!();
    let root = CatalogManager::new("pg", "arneb_test");
    root.register_catalog("pg", Arc::new(catalog(&url, |_| {}).await));
    let view =
        |rules: &str| root.with_access("alice", Arc::new(AccessRules::from_json(rules).unwrap()));

    let alice = view(
        r#"{"tables": [
            {"user": "alice", "schema": "arneb_test", "table": "keyed", "privileges": []},
            {"privileges": ["SELECT"]}
        ]}"#,
    );
    assert!(read(&alice, "arneb_test", "keyed")
        .await
        .unwrap_err()
        .contains("Access Denied"));
    for (schema, table) in [
        ("arneb_test", "KEYED"),
        ("ARNEB_TEST", "keyed"),
        ("Arneb_Test", "Keyed"),
    ] {
        let err = read(&alice, schema, table).await.unwrap_err();
        let missing = read(&alice, schema, "no_such_table").await.unwrap_err();
        assert_eq!(
            err,
            missing.replace("no_such_table", table),
            "{schema}.{table}"
        );
    }
    assert!(!alice
        .visible_table_names("pg", "ARNEB_TEST")
        .await
        .contains(&"keyed".to_string()));

    // The connector reports the stored name whenever it resolves loosely.
    arneb_catalog::conformance::check_name_resolution(&catalog(&url, |_| {}).await)
        .await
        .unwrap();

    // The mixed-case "MixedCase" still reads through `mixedcase` when
    // allowed, and reports its stored name.
    let mixed = read(&alice, "arneb_test", "mixedcase").await.unwrap();
    assert_eq!(
        mixed.canonical_name(),
        Some(("arneb_test".to_string(), "MixedCase".to_string()))
    );
    let alice = view(
        r#"{"tables": [
            {"user": "alice", "table": "MixedCase", "privileges": []},
            {"privileges": ["SELECT"]}
        ]}"#,
    );
    assert!(read(&alice, "arneb_test", "mixedcase").await.is_err());
}
