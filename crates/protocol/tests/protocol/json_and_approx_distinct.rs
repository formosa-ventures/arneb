//! `json_extract` with the JSON type it returns, and `approx_distinct`.
//! Expected results were taken from Trino 484.

use std::error::Error;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use tokio_postgres::types::{FromSql, Type};

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_protocol::DistributedExecutor;

use super::group_by_rollup::{cells, Fragmented};
use super::support::{pg_connect, pg_server};

const ROWS: i64 = 6000;

/// `t(id, g, u, j)` in three batches: `g = id % 3`, `u = id / 2` (NULL for
/// every fifth row), and `j` a JSON text whose `$.v` is `id % 4`, written as
/// a decimal in every other batch.
fn setup() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let columns = [
        ("id", ArrowDataType::Int64, DataType::Int64),
        ("g", ArrowDataType::Int64, DataType::Int64),
        ("u", ArrowDataType::Int64, DataType::Int64),
        ("j", ArrowDataType::Utf8, DataType::Utf8),
    ];
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, arrow, _)| Field::new(*name, arrow.clone(), true))
            .collect::<Vec<_>>(),
    ));
    let batches = (0..3)
        .map(|part| {
            let ids = || part * ROWS / 3..(part + 1) * ROWS / 3;
            let json = |id: i64| match part % 2 {
                0 => format!(r#"{{"v": {}, "s": "k{}"}}"#, id % 4, id % 4),
                _ => format!(r#"{{"s": "k{}", "v": {}.0}}"#, id % 4, id % 4),
            };
            let arrays: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(ids())),
                Arc::new(Int64Array::from_iter_values(ids().map(|i| i % 3))),
                Arc::new(Int64Array::from_iter(
                    ids().map(|i| (i % 5 != 0).then_some(i / 2)),
                )),
                Arc::new(StringArray::from_iter_values(ids().map(json))),
            ];
            RecordBatch::try_new(schema.clone(), arrays).unwrap()
        })
        .collect();
    let table = MemoryTable::new(
        columns
            .iter()
            .map(|(name, _, data_type)| ColumnInfo {
                name: name.to_string(),
                data_type: data_type.clone(),
                nullable: true,
            })
            .collect(),
        batches,
    );
    let schema = Arc::new(MemorySchema::new());
    schema.register_table("t", Arc::new(table));
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
    let catalog_manager = Arc::new(CatalogManager::new("memory", "default"));
    catalog_manager.register_catalog("memory", catalog);
    let registry = ConnectorRegistry::new();
    registry.register("memory", Arc::new(factory));
    (catalog_manager, Arc::new(registry))
}

async fn run(
    sql: &str,
    executor: Option<&dyn DistributedExecutor>,
) -> Result<Vec<Vec<String>>, String> {
    let (cm, cr) = setup();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    arneb_protocol::__private::execute_query(sql, &cm, &cr, executor, &pool)
        .await
        .map(|(_plan, batches)| cells(&batches))
        .map_err(|e| e.to_string())
}

/// The rows of `sql` as text. They must be the same when the plan is split
/// into stages as on a cluster.
async fn rows(sql: &str) -> Vec<Vec<String>> {
    let standalone = run(sql, None)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}\n{e}"));
    let fragmented = run(sql, Some(&Fragmented::default())).await;
    assert_eq!(fragmented.as_ref(), Ok(&standalone), "{sql}");
    standalone
}

/// The one value of `SELECT <expr>`.
async fn value(expr: &str) -> String {
    rows(&format!("SELECT {expr}")).await[0][0].clone()
}

const DOC: &str = r#"json_parse('{"s":"x","i":"12","n":12.5,"b":true,"z":null,
    "d":"2024-02-03","o":{"b":2,"a":1.50}}')"#;

#[tokio::test]
async fn json_values_cast_by_value() {
    for (key, target, expected) in [
        ("s", "varchar", "x"),
        ("z", "varchar", "NULL"),
        ("b", "varchar", "true"),
        ("i", "bigint", "12"),
        ("n", "integer", "13"),
        ("b", "bigint", "1"),
        ("n", "decimal(5,2)", "12.50"),
        ("n", "double", "12.5"),
        ("b", "boolean", "true"),
        ("d", "date", "2024-02-03"),
        ("missing", "bigint", "NULL"),
    ] {
        let expr = format!("CAST(json_extract({DOC}, '$.{key}') AS {target})");
        assert_eq!(value(&expr).await, expected, "{expr}");
    }
    for (expr, expected) in [
        ("CAST(json_parse('0.49999999999999999999') AS bigint)", "0"),
        ("CAST(json_parse('-2.5') AS bigint)", "-3"),
        ("TRY_CAST(json_parse('\"x\"') AS bigint)", "NULL"),
    ] {
        assert_eq!(value(expr).await, expected, "{expr}");
    }
}

#[tokio::test]
async fn json_values_that_do_not_cast_are_errors() {
    for (expr, message) in [
        (
            format!("CAST(json_extract({DOC}, '$.o') AS varchar)"),
            r#"Cannot cast '{"b":2,"a":1.50}' to varchar"#,
        ),
        (
            format!("CAST(json_extract({DOC}, '$.s') AS bigint)"),
            "Cannot cast 'x' to bigint",
        ),
        ("json_parse('{')".into(), "Cannot convert value to JSON"),
        ("json_extract('{}', 'a')".into(), "Invalid JSON path: 'a'"),
        ("json_parse('1') < json_parse('2')".into(), "no order"),
        (
            "CAST(json_parse('1') AS timestamp)".into(),
            "Cannot cast json to",
        ),
    ] {
        let error = run(&format!("SELECT {expr}"), None).await.unwrap_err();
        assert!(error.contains(message), "{expr}: {error}");
    }
}

#[tokio::test]
async fn json_functions_match_trino() {
    for (expr, expected) in [
        // Numbers of a varchar argument are read as doubles, those of a JSON
        // argument keep their digits.
        (r#"json_extract('{"a":1.50}', '$.a')"#, "1.5"),
        (r#"json_extract(json_parse('{"a":1.50}'), '$.a')"#, "1.50"),
        (r#"json_extract('{', '$.a')"#, "NULL"),
        (r#"json_extract_scalar('{"a":[1,"q"]}', '$.a[1]')"#, "q"),
        (r#"json_extract_scalar('{"a":[1]}', '$.a')"#, "NULL"),
        (
            r#"json_format(json_parse(' {"b" : 1.50 , "a":[ ]}'))"#,
            r#"{"b":1.50,"a":[]}"#,
        ),
        ("TRY(json_parse('{'))", "NULL"),
    ] {
        assert_eq!(value(expr).await, expected, "{expr}");
    }
}

#[tokio::test]
async fn json_equality_is_by_value() {
    for (left, right, equal) in [
        ("1", "1.0", "true"),
        (r#"{"a":1,"b":2}"#, r#"{"b":2,"a":1}"#, "true"),
        ("[1,2]", "[2,1]", "false"),
        (r#""1""#, "1", "false"),
    ] {
        let (left, right) = (
            format!("json_parse('{left}')"),
            format!("json_parse('{right}')"),
        );
        assert_eq!(value(&format!("{left} = {right}")).await, equal);
        assert_eq!(value(&format!("{left} IN ({right})")).await, equal);
        assert_eq!(value(&format!("NOT ({left} <> {right})")).await, equal);
    }
    // `$.v` is written 1 and 1.0.
    let v = "json_extract(json_parse(j), '$.v')";
    assert_eq!(
        rows(&format!(
            "SELECT count(DISTINCT {v}), approx_distinct({v}) FROM t"
        ))
        .await,
        [["4", "4"]]
    );
}

#[tokio::test]
async fn every_equality_compares_json_by_value() {
    for (left, right) in [("1.0", "1"), (r#"{"a":1,"b":2}"#, r#"{"b":2, "a":1}"#)] {
        let (l, r) = (
            format!("json_parse('{left}')"),
            format!("json_parse('{right}')"),
        );
        for (expr, expected) in [
            (format!("CASE {l} WHEN {r} THEN 1 ELSE 0 END"), "1"),
            (format!("CASE WHEN {l} = {r} THEN 1 ELSE 0 END"), "1"),
            (format!("nullif({l}, {r}) IS NULL"), "true"),
            (format!("{l} = ANY (ARRAY[{r}])"), "true"),
            (format!("{l} <> ALL (ARRAY[{r}])"), "false"),
        ] {
            assert_eq!(value(&expr).await, expected, "{expr}");
        }
        let from = format!("FROM (VALUES ('{left}')) a(x)");
        let keys = format!("(SELECT json_parse(y) FROM (VALUES ('{right}')) b(y))");
        for (condition, expected) in [
            (format!("json_parse(x) IN {keys}"), "1"),
            (format!("json_parse(x) NOT IN {keys}"), "0"),
            (format!("x = 'none' OR json_parse(x) IN {keys}"), "1"),
            (format!("NOT (json_parse(x) IN {keys})"), "0"),
        ] {
            let sql = format!("SELECT count(*) {from} WHERE {condition}");
            assert_eq!(rows(&sql).await, [[expected]], "{sql}");
        }
        let sql = format!(
            "SELECT count(*) {from} JOIN (VALUES ('{right}')) b(y)
             ON json_parse(x) = json_parse(y)"
        );
        assert_eq!(rows(&sql).await, [["1"]], "{sql}");
    }
    // A table on both sides; the key is written 1 and 1.0.
    assert_eq!(
        rows(
            "SELECT count(*) FROM t WHERE json_extract(json_parse(j), '$.v') IN
               (SELECT json_extract(json_parse(j), '$.v') FROM t WHERE id IN (1, 2002))"
        )
        .await,
        // `$.v` is 1 or 2.
        [["3000"]]
    );
    assert_eq!(
        rows(
            "SELECT DISTINCT count(*) OVER (PARTITION BY json_extract(json_parse(j), '$.v'))
             FROM t"
        )
        .await,
        [["1500"]]
    );
}

#[tokio::test]
async fn json_values_have_no_order() {
    let j = "json_parse(j)";
    for sql in [
        format!("SELECT {j} BETWEEN {j} AND {j} FROM t"),
        format!("SELECT greatest({j}, {j}) FROM t"),
        format!("SELECT least({j}, {j}) FROM t"),
        format!("SELECT max({j}) FROM t"),
        format!("SELECT min({j}) OVER () FROM t"),
        format!("SELECT id FROM t ORDER BY {j}"),
        format!("SELECT {j} AS k FROM t ORDER BY k LIMIT 1"),
        format!("SELECT array_agg(id ORDER BY {j}) FROM t"),
        format!("SELECT rank() OVER (ORDER BY {j}) FROM t"),
    ] {
        let error = run(&sql, None).await.expect_err(&sql);
        assert!(
            error.contains("json values have no order"),
            "{sql}: {error}"
        );
    }
}

#[tokio::test]
async fn approx_distinct_is_exact_for_few_values_and_close_for_many() {
    assert_eq!(
        rows(
            "SELECT g, approx_distinct(id % 100), approx_distinct(json_extract_scalar(j, '$.s')),
                    count(*)
             FROM t GROUP BY g ORDER BY g"
        )
        .await,
        [
            ["0", "100", "4", "2000"],
            ["1", "100", "4", "2000"],
            ["2", "100", "4", "2000"],
        ]
    );
    let estimate: f64 = rows("SELECT approx_distinct(u) FROM t").await[0][0]
        .parse()
        .unwrap();
    assert!((estimate / 3000.0 - 1.0).abs() < 0.07, "{estimate}");
    let estimate: f64 = rows("SELECT approx_distinct(u, 0.005) FROM t").await[0][0]
        .parse()
        .unwrap();
    assert!((estimate / 3000.0 - 1.0).abs() < 0.015, "{estimate}");
}

#[tokio::test]
async fn approx_distinct_beside_other_aggregates_and_rollup() {
    assert_eq!(
        rows(
            "SELECT g, approx_distinct(id % 7), avg(id % 2), count(DISTINCT id % 5)
             FROM t GROUP BY ROLLUP (g) ORDER BY g NULLS LAST"
        )
        .await,
        [
            ["0", "7", "0.5", "5"],
            ["1", "7", "0.5", "5"],
            ["2", "7", "0.5", "5"],
            ["NULL", "7", "0.5", "5"],
        ]
    );
}

#[tokio::test]
async fn approx_distinct_of_no_rows_is_zero() {
    assert_eq!(
        rows("SELECT approx_distinct(u) FROM t WHERE id < 0").await,
        [["0"]]
    );
    assert_eq!(
        rows("SELECT approx_distinct(CAST(NULL AS bigint)) FROM t").await,
        [["0"]]
    );
    // Also in a correlated subquery that no row matches.
    assert_eq!(
        rows(
            "SELECT count(*) FROM t
             WHERE (SELECT approx_distinct(s.u) FROM t s WHERE s.id = t.id AND s.id >= 5990) = 0"
        )
        .await,
        // 10 rows match one; it counts 0 where `u` is NULL, twice.
        [["5992"]]
    );
}

#[tokio::test]
async fn approx_distinct_checks_its_arguments() {
    for (call, message) in [
        ("approx_distinct(*)", "requires an argument"),
        ("approx_distinct(u, 0.3)", "Max standard error must be in"),
        ("approx_distinct(u, 0.001)", "Max standard error must be in"),
        ("approx_distinct(u, g)", "must be a constant number"),
        ("approx_distinct(u, 0.1, 2)", "one or two arguments"),
    ] {
        let mut calls = vec![call.to_string()];
        // With FILTER the parser refuses `*` itself.
        if call != "approx_distinct(*)" {
            calls.push(format!("{call} FILTER (WHERE id > 1)"));
        }
        for call in calls {
            let error = run(&format!("SELECT {call} FROM t"), None)
                .await
                .expect_err(&call);
            assert!(error.contains(message), "{call}: {error}");
        }
    }
}

/// A `json` value as the text its binary form holds.
#[derive(Debug, PartialEq)]
struct Json(String);

impl<'a> FromSql<'a> for Json {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Json(std::str::from_utf8(raw)?.to_string()))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSON
    }
}

#[tokio::test]
async fn json_columns_over_pgwire() {
    let port = pg_server(setup(), |server| server).await;
    let client = pg_connect(port, "user=smoke").await;
    let sql = "SELECT json_extract(j, '$') AS j, json_extract(j, '$.none') FROM t WHERE id = 1";
    // Text.
    let messages = client.simple_query(sql).await.unwrap();
    let text = messages.iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
        _ => None,
    });
    assert_eq!(text.as_deref(), Some(r#"{"v":1,"s":"k1"}"#));
    // Binary.
    let row = client.query_one(sql, &[]).await.unwrap();
    assert_eq!(*row.columns()[0].type_(), Type::JSON);
    assert_eq!(row.get::<_, Json>(0), Json(r#"{"v":1,"s":"k1"}"#.into()));
    assert_eq!(row.get::<_, Option<Json>>(1), None);
}
