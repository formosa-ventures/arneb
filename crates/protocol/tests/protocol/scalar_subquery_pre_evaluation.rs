//! Uncorrelated scalar subqueries are evaluated before execution wherever
//! they sit: inside CASE (TPC-DS q09), BETWEEN under a join (q54), a HAVING
//! below a window function (q44), a UNION ALL branch (q23a/q23b) and function
//! arguments. Expected rows were taken from Trino 484.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

/// A table of non-nullable Int32 columns.
fn int_table(cols: &[(&str, Vec<i32>)]) -> Arc<MemoryTable> {
    let fields: Vec<Field> = cols
        .iter()
        .map(|(n, _)| Field::new(*n, ArrowDataType::Int32, false))
        .collect();
    let arrays: Vec<ArrayRef> = cols
        .iter()
        .map(|(_, v)| Arc::new(Int32Array::from(v.clone())) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    Arc::new(MemoryTable::new(
        cols.iter()
            .map(|(n, _)| ColumnInfo {
                name: n.to_string(),
                data_type: DataType::Int32,
                nullable: false,
            })
            .collect(),
        vec![batch],
    ))
}

/// t(k, v) = (1, 10), (2, 20), (3, 30), (4, 40)
/// u(uk, w) = (1, 100), (2, 200), (3, 300)
fn setup() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let schema = Arc::new(MemorySchema::new());
    schema.register_table(
        "t",
        int_table(&[("k", vec![1, 2, 3, 4]), ("v", vec![10, 20, 30, 40])]),
    );
    schema.register_table(
        "u",
        int_table(&[("uk", vec![1, 2, 3]), ("w", vec![100, 200, 300])]),
    );
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
    let catalog_manager = Arc::new(CatalogManager::new("memory", "default"));
    catalog_manager.register_catalog("memory", catalog);
    let registry = ConnectorRegistry::new();
    registry.register("memory", Arc::new(factory));
    (catalog_manager, Arc::new(registry))
}

async fn run(sql: &str) -> Result<Vec<Vec<String>>, String> {
    let (cm, cr) = setup();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, &cm, &cr, None, &pool)
        .await
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for batch in &batches {
        for r in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(r) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(c, r).unwrap()
                        }
                    })
                    .collect(),
            );
        }
    }
    Ok(out)
}

async fn rows(sql: &str) -> Vec<Vec<String>> {
    run(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}\n{e}"))
}

fn table(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect()
}

#[tokio::test]
async fn subqueries_in_case_condition_and_branches_as_in_tpcds_q09() {
    let sql = |threshold: i32| {
        format!(
            "SELECT CASE WHEN (SELECT count(*) FROM t WHERE v > 15) > {threshold} \
             THEN (SELECT sum(v) FROM t) ELSE (SELECT max(v) FROM t) END \
             FROM u WHERE uk = 1"
        )
    };
    assert_eq!(rows(&sql(2)).await, table(&[&["100"]]));
    assert_eq!(rows(&sql(3)).await, table(&[&["40"]]));
}

#[tokio::test]
async fn subqueries_as_between_bounds_under_a_join_as_in_tpcds_q54() {
    assert_eq!(
        rows(
            "SELECT t.k, u.w FROM t JOIN u ON t.k = u.uk \
             WHERE t.v BETWEEN (SELECT min(w) FROM u) / 10 \
             AND (SELECT max(w) FROM u) / 10 - 10 ORDER BY 1"
        )
        .await,
        table(&[&["1", "100"], &["2", "200"]])
    );
}

#[tokio::test]
async fn subquery_in_having_below_a_window_as_in_tpcds_q44() {
    assert_eq!(
        rows(
            "SELECT k, rank() OVER (ORDER BY s DESC) FROM \
             (SELECT k, sum(v) s FROM t GROUP BY k \
              HAVING sum(v) > 0.5 * (SELECT avg(v) FROM t)) x ORDER BY k"
        )
        .await,
        table(&[&["2", "3"], &["3", "2"], &["4", "1"]])
    );
}

#[tokio::test]
async fn subqueries_in_both_union_all_branches_as_in_tpcds_q23() {
    assert_eq!(
        rows(
            "SELECT k FROM t WHERE v > (SELECT avg(v) FROM t) \
             UNION ALL SELECT uk FROM u WHERE w < (SELECT max(w) FROM u) ORDER BY 1"
        )
        .await,
        table(&[&["1"], &["2"], &["3"], &["4"]])
    );
}

#[tokio::test]
async fn subquery_in_having_of_an_in_subquery() {
    assert_eq!(
        rows(
            "SELECT uk FROM u WHERE uk IN \
             (SELECT k FROM t GROUP BY k HAVING sum(v) > (SELECT max(v) FROM t) / 2) \
             ORDER BY uk"
        )
        .await,
        table(&[&["3"]])
    );
}

#[tokio::test]
async fn subquery_as_a_function_argument() {
    assert_eq!(
        rows("SELECT k FROM t WHERE abs(v - (SELECT max(v) FROM t) / 2) < 10 ORDER BY k").await,
        table(&[&["2"]])
    );
}

#[tokio::test]
async fn empty_subquery_inside_case_is_null() {
    assert_eq!(
        rows(
            "SELECT CASE WHEN (SELECT v FROM t WHERE k > 9) IS NULL THEN 1 ELSE 2 END \
             FROM u WHERE uk = 1"
        )
        .await,
        table(&[&["1"]])
    );
}

#[tokio::test]
async fn multi_row_subquery_inside_case_still_fails() {
    let err = run("SELECT CASE WHEN (SELECT v FROM t) > 0 THEN 1 END FROM u")
        .await
        .expect_err("a scalar subquery returning several rows must fail");
    assert!(err.contains("at most one row"), "unexpected error: {err}");
}

/// A subquery without a value is a NULL of the subquery's type (#594): `max`
/// over no rows, and no row at all. Around it, the query is planned with
/// that type, so an untyped NULL failed with `mismatched types`.
#[tokio::test]
async fn a_subquery_without_a_value_is_a_null_of_its_type() {
    for none in [
        "(SELECT max(v) FROM t WHERE v > 100)",
        "(SELECT v FROM t WHERE v > 100)",
    ] {
        for (sql, expected) in [
            // Comparisons are unknown for every row.
            ("SELECT count(*) FROM t WHERE v > {}", table(&[&["0"]])),
            ("SELECT count(*) FROM t WHERE {} = v", table(&[&["0"]])),
            (
                "SELECT count(*) FROM t WHERE NOT (v < {})",
                table(&[&["0"]]),
            ),
            (
                "SELECT count(*) FROM t WHERE v < {} OR k = 1",
                table(&[&["1"]]),
            ),
            (
                "SELECT count(*) FROM t WHERE v BETWEEN 0 AND {}",
                table(&[&["0"]]),
            ),
            (
                "SELECT count(*) FROM t WHERE v BETWEEN {} AND 100",
                table(&[&["0"]]),
            ),
            (
                "SELECT count(*) FROM t WHERE v IN (10, {})",
                table(&[&["1"]]),
            ),
            (
                "SELECT count(*) FROM t WHERE v NOT IN (10, {})",
                table(&[&["0"]]),
            ),
            // A list this long is looked up in a hash set when it holds
            // only literals; the NULL must not get lost there.
            (
                "SELECT count(*) FROM t WHERE v NOT IN \
                 (1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, {})",
                table(&[&["0"]]),
            ),
            ("SELECT sum(v) FROM t HAVING sum(v) > {}", table(&[])),
            // Arithmetic gives NULL.
            ("SELECT count(*) FROM t WHERE v > 1 + {}", table(&[&["0"]])),
            (
                "SELECT k, v + {} FROM t WHERE k < 3 ORDER BY k",
                table(&[&["1", "NULL"], &["2", "NULL"]]),
            ),
            (
                "SELECT uk, -{} FROM u WHERE uk = 1",
                table(&[&["1", "NULL"]]),
            ),
            // CASE takes its ELSE branch.
            (
                "SELECT CASE WHEN v > {} THEN 1 ELSE 0 END FROM t WHERE k = 1",
                table(&[&["0"]]),
            ),
            (
                "SELECT CASE {} WHEN 10 THEN 1 ELSE 0 END FROM t WHERE k = 1",
                table(&[&["0"]]),
            ),
            // These worked before.
            ("SELECT count(*) FROM t WHERE {} IS NULL", table(&[&["4"]])),
            (
                "SELECT COALESCE({}, 7) FROM u WHERE uk = 1",
                table(&[&["7"]]),
            ),
        ] {
            let sql = sql.replace("{}", none);
            assert_eq!(run(&sql).await, Ok(expected), "{sql}");
        }
    }
}

/// The same for types other than integers.
#[tokio::test]
async fn a_null_subquery_of_each_type_compares_as_null() {
    for (value, below) in [
        ("'m'", "'a'"),
        ("DATE '2020-06-01'", "DATE '1990-01-01'"),
        (
            "TIMESTAMP '2020-06-01 12:00:00'",
            "TIMESTAMP '1990-01-01 00:00:00'",
        ),
        ("1.50", "0.10"),
        ("CAST(1.5 AS DOUBLE)", "CAST(0.1 AS DOUBLE)"),
        ("CAST(1.5 AS REAL)", "CAST(0.1 AS REAL)"),
        ("CAST(3 AS SMALLINT)", "CAST(1 AS SMALLINT)"),
        ("CAST(3 AS BIGINT)", "CAST(1 AS BIGINT)"),
    ] {
        for op in ["=", ">", "<="] {
            let sql = format!(
                "SELECT count(*) FROM (VALUES ({value})) x(a) WHERE a {op} \
                 (SELECT max(b) FROM (VALUES ({value})) y(b) WHERE b < {below})"
            );
            assert_eq!(run(&sql).await, Ok(table(&[&["0"]])), "{sql}");
        }
    }
    let like = "SELECT count(*) FROM (VALUES ('m')) x(a) WHERE a LIKE \
                (SELECT max(b) FROM (VALUES ('m')) y(b) WHERE b < 'a')";
    assert_eq!(run(like).await, Ok(table(&[&["0"]])), "{like}");
}

/// `(SELECT NULL)` has no type of its own, and is still a NULL.
#[tokio::test]
async fn an_untyped_null_subquery_is_null() {
    for (sql, expected) in [
        ("SELECT count(*) FROM t WHERE (SELECT NULL) IS NULL", "4"),
        ("SELECT count(*) FROM t WHERE v > (SELECT NULL)", "0"),
        (
            "SELECT count(*) FROM t WHERE v = 10 OR v = (SELECT NULL)",
            "1",
        ),
        ("SELECT COALESCE((SELECT NULL), 7) FROM u WHERE uk = 1", "7"),
    ] {
        assert_eq!(run(sql).await, Ok(table(&[&[expected]])), "{sql}");
    }
}

/// The operators that evaluate an expression with a subquery in it (#601).
/// `u` is read by the subquery alone in most of these.
#[tokio::test]
async fn subqueries_in_the_expressions_of_every_operator() {
    let max_uk = "(SELECT max(uk) FROM u)"; // 3
    for (sql, expected) in [
        // Aggregate arguments, their FILTER and ORDER BY.
        ("SELECT sum(v * {}) FROM t", table(&[&["300"]])),
        ("SELECT count(DISTINCT k > {}) FROM t", table(&[&["2"]])),
        (
            "SELECT sum(v) FILTER (WHERE k > {}) FROM t",
            table(&[&["40"]]),
        ),
        (
            "SELECT array_agg(k ORDER BY abs(k - {}), k) FROM t",
            table(&[&["[3, 2, 4, 1]"]]),
        ),
        // Grouping keys.
        (
            "SELECT k > {}, count(*) FROM t GROUP BY k > {} ORDER BY 1",
            table(&[&["false", "3"], &["true", "1"]]),
        ),
        (
            "SELECT k > {}, count(*) FROM t GROUP BY ROLLUP (k > {}) ORDER BY 1",
            table(&[&["false", "3"], &["true", "1"], &["NULL", "4"]]),
        ),
        // ORDER BY, with and without LIMIT.
        (
            "SELECT k FROM t ORDER BY abs(k - {}), k",
            table(&[&["3"], &["2"], &["4"], &["1"]]),
        ),
        (
            "SELECT k FROM t ORDER BY abs(k - {}), k LIMIT 1",
            table(&[&["3"]]),
        ),
        // Window arguments, PARTITION BY and ORDER BY.
        (
            "SELECT k, sum(v * {}) OVER () FROM t WHERE k > 2 ORDER BY k",
            table(&[&["3", "210"], &["4", "210"]]),
        ),
        (
            "SELECT k, count(*) OVER (PARTITION BY k > {}) FROM t ORDER BY k",
            table(&[&["1", "3"], &["2", "3"], &["3", "3"], &["4", "1"]]),
        ),
        (
            "SELECT k, rank() OVER (ORDER BY k > {}) FROM t ORDER BY k",
            table(&[&["1", "1"], &["2", "1"], &["3", "1"], &["4", "4"]]),
        ),
        // Join conditions: a residual, a key, and no key at all.
        (
            "SELECT t.k FROM t JOIN u ON t.k = u.uk AND t.v > 5 * {} ORDER BY 1",
            table(&[&["2"], &["3"]]),
        ),
        (
            "SELECT t.k, u.uk FROM t LEFT JOIN u ON t.k = u.uk AND t.v > 5 * {} ORDER BY 1",
            table(&[&["1", "NULL"], &["2", "2"], &["3", "3"], &["4", "NULL"]]),
        ),
        (
            "SELECT t.k, u.uk FROM t RIGHT JOIN u ON t.k = u.uk AND t.v > 5 * {} ORDER BY 2",
            table(&[&["NULL", "1"], &["2", "2"], &["3", "3"]]),
        ),
        (
            "SELECT t.k, u.uk FROM t JOIN u ON t.k = u.uk + {} - 2 ORDER BY 1",
            table(&[&["2", "1"], &["3", "2"], &["4", "3"]]),
        ),
        (
            "SELECT count(*) FROM t LEFT JOIN u ON {} > 2",
            table(&[&["12"]]),
        ),
        // The keys and the condition of a semi join and an anti join.
        (
            "SELECT k FROM t WHERE k + {} IN (SELECT uk + 4 FROM u) ORDER BY 1",
            table(&[&["2"], &["3"], &["4"]]),
        ),
        (
            "SELECT k FROM t WHERE NOT EXISTS \
             (SELECT 1 FROM u WHERE u.uk = t.k AND t.v > 5 * {}) ORDER BY 1",
            table(&[&["1"], &["4"]]),
        ),
        // Below INTERSECT and EXCEPT.
        ("SELECT {} INTERSECT SELECT 3", table(&[&["3"]])),
        (
            "SELECT k FROM t EXCEPT SELECT {} ORDER BY 1",
            table(&[&["1"], &["2"], &["4"]]),
        ),
        // Arrays.
        ("SELECT ARRAY[1, {}]", table(&[&["[1, 3]"]])),
        (
            "SELECT count(*) FROM t WHERE k = ANY(ARRAY[1, {}])",
            table(&[&["2"]]),
        ),
        // A subquery without a row is NULL here too.
        (
            "SELECT sum(v * (SELECT uk FROM u WHERE uk > 9)) FROM t",
            table(&[&["NULL"]]),
        ),
    ] {
        let sql = sql.replace("{}", max_uk);
        assert_eq!(run(&sql).await, Ok(expected), "{sql}");
    }
    for sql in [
        "SELECT k FROM t ORDER BY k + (SELECT uk FROM u)",
        "SELECT sum(v * (SELECT uk FROM u)) FROM t",
    ] {
        let err = run(sql).await.expect_err(sql);
        assert!(err.contains("at most one row"), "{sql}: {err}");
    }
}
