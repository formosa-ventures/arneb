//! Aggregates as window functions beyond SUM, AVG, COUNT, MIN and MAX, and
//! LAG / LEAD with an offset from a column. Expected values were taken from
//! Trino 484.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::util::display::array_value_to_string;

/// The rows of `sql` as text, with `|` between columns.
async fn run(sql: &str) -> Result<Vec<String>, String> {
    let catalog = Arc::new(CatalogManager::new("memory", "default"));
    let registry = Arc::new(ConnectorRegistry::new());
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_, batches) =
        arneb_protocol::__private::execute_query(sql, &catalog, &registry, None, &pool)
            .await
            .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter();
            let cells = cells.map(|column| array_value_to_string(column, row).unwrap());
            rows.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    Ok(rows)
}

/// `expression` for each row, with `|` in between.
async fn values(expression: &str) -> Result<String, String> {
    let rows = "(VALUES (1, 'a', 4, 'x'), (2, 'a', NULL, 'y'), (3, 'a', 4, 'y'), (4, 'b', 9, NULL), (5, 'b', 2, 'x')) t(id, g, v, s)";
    let sql = format!("SELECT {expression} FROM {rows} ORDER BY id");
    Ok(run(&sql).await?.join("|"))
}

#[tokio::test]
async fn aggregates_over_windows() {
    for (expression, expected) in [
        (
            "round(stddev(v) OVER (ORDER BY id), 3)",
            "||0.0|2.887|2.986",
        ),
        (
            "bool_or(v > 4) OVER (ORDER BY id)",
            "false|false|false|true|true",
        ),
        (
            "every(v > 3) OVER (PARTITION BY g)",
            "true|true|true|false|false",
        ),
        (
            "array_agg(v) OVER (ORDER BY id ROWS 1 PRECEDING)",
            "[4]|[4, ]|[, 4]|[4, 9]|[9, 2]",
        ),
        (
            "array_agg(id ORDER BY s DESC NULLS LAST, id) OVER (PARTITION BY g ORDER BY id)",
            "[1]|[2, 1]|[2, 3, 1]|[4]|[5, 4]",
        ),
        (
            "array_agg(id) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING)",
            "[3, 4]|[4, 5]|[5]||",
        ),
        (
            "max_by(id, v) OVER (ORDER BY id)",
            "1|1|1|4|4",
        ),
        (
            "min_by(s, v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
            "x|y|y|x|x",
        ),
        (
            "arbitrary(s) OVER (ORDER BY id DESC)",
            "x|x|x|x|x",
        ),
        (
            "count(DISTINCT v) OVER (ORDER BY id)",
            "1|1|1|2|3",
        ),
        (
            "count(DISTINCT s) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
            "2|2|1|2|1",
        ),
        (
            "sum(DISTINCT v) OVER ()",
            "15|15|15|15|15",
        ),
        (
            "stddev_pop(DISTINCT v) OVER (PARTITION BY g)",
            "0.0|0.0|0.0|3.5|3.5",
        ),
        (
            "approx_distinct(s) OVER (ORDER BY id)",
            "1|2|2|2|2",
        ),
        (
            "approx_percentile(v, 0.5) OVER (PARTITION BY g)",
            "4|4|4|9|9",
        ),
        (
            "listagg(s, '-') WITHIN GROUP (ORDER BY id DESC) OVER (PARTITION BY g)",
            "y-y-x|y-y-x|y-y-x|x|x",
        ),
        (
            "listagg(DISTINCT s, '-') WITHIN GROUP (ORDER BY s) OVER ()",
            "x-y|x-y|x-y|x-y|x-y",
        ),
        (
            "lag(s, id - 1, '?') OVER (ORDER BY id)",
            "x|x|x|x|x",
        ),
        (
            "lead(s, id % 3) IGNORE NULLS OVER (ORDER BY id)",
            "y|x|y|x|",
        ),
    ] {
        assert_eq!(values(expression).await.unwrap(), expected, "{expression}");
    }
}

#[tokio::test]
async fn two_calls_that_differ_in_their_arguments_are_not_one() {
    let sql = "SELECT count(x) OVER (), count(DISTINCT x) OVER (), \
               array_agg(x ORDER BY x) OVER (), array_agg(x ORDER BY x DESC) OVER () \
               FROM (VALUES 1, 1, 2) t(x) LIMIT 1";
    assert_eq!(run(sql).await.unwrap(), ["3|2|[1, 1, 2]|[2, 1, 1]"]);
}

#[tokio::test]
async fn what_is_refused() {
    for (expression, message) in [
        ("sum(v ORDER BY id) OVER ()", "ORDER BY inside sum"),
        (
            "rank(DISTINCT v) OVER (ORDER BY id)",
            "wrong number of arguments",
        ),
        (
            "lag(DISTINCT v) OVER (ORDER BY id)",
            "does not take DISTINCT",
        ),
        ("stddev() OVER ()", "wrong number of arguments"),
        ("max_by(v) OVER ()", "two arguments"),
        (
            "percentile_cont(0.5) WITHIN GROUP (ORDER BY v) OVER ()",
            "window function",
        ),
        (
            "array_agg(DISTINCT v ORDER BY id) OVER ()",
            "must appear in arguments",
        ),
        ("lag(v, id - 3) OVER (ORDER BY id)", "must be at least 0"),
        ("lag(v, v) OVER (ORDER BY id)", "must not be NULL"),
    ] {
        let error = values(expression).await.expect_err(expression);
        assert!(error.contains(message), "{expression}: {error}");
    }
}
