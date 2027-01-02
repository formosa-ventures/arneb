//! EXISTS, IN and quantified comparisons (`> ALL (SELECT ...)`) as values:
//! in the SELECT list, under CASE, in HAVING, GROUP BY, ORDER BY and ON.
//! Expected values were taken from Trino 484, which refuses one of them.

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};

use arneb_catalog::CatalogManager;
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

/// Runs `query`, which may read `o` and `i`.
async fn run(query: &str) -> Result<Vec<RecordBatch>, String> {
    let sql = format!(
        "WITH o(id, x, y) AS (VALUES (1, 10, 1), (2, 20, 1), (3, 30, 2), \
                 (4, CAST(NULL AS INTEGER), 2), (5, 50, 3)), \
              i(k, x, y) AS (VALUES (1, 10, 1), (2, 10, 1), (3, 30, 1), \
                 (4, CAST(NULL AS INTEGER), 2), (5, 30, 2), (6, 7, 4)) \
         {query}"
    );
    let catalog = Arc::new(CatalogManager::new("memory", "default"));
    let registry = Arc::new(ConnectorRegistry::new());
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    arneb_protocol::__private::execute_query(&sql, &catalog, &registry, None, &pool)
        .await
        .map(|(_, batches)| batches)
        .map_err(|e| e.to_string())
}

/// What `expression` is for each row of `o`: T, F or N for NULL.
async fn values(expression: &str) -> String {
    let batches = run(&format!("SELECT {expression} FROM o ORDER BY id"))
        .await
        .unwrap_or_else(|e| panic!("{expression}: {e}"));
    let mut out = String::new();
    for batch in &batches {
        let column = batch.column(0).as_boolean();
        out.extend((0..column.len()).map(|row| match column.is_null(row) {
            true => 'N',
            false if column.value(row) => 'T',
            false => 'F',
        }));
    }
    out
}

/// The rows of `query` as text, with `|` between columns.
async fn rows(query: &str) -> Vec<String> {
    let batches = run(query).await.unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut out = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cell =
                |c: &Arc<dyn Array>| arrow::util::display::array_value_to_string(c, row).unwrap();
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(cell)
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    out
}

#[tokio::test]
async fn exists() {
    for (expression, expected) in [
        ("EXISTS (SELECT 1 FROM i WHERE i.x = o.x)", "TFTFF"),
        ("NOT EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND i.y = o.y)", "FTFTT"),
        ("EXISTS (SELECT 1 FROM i WHERE k > 9)", "FFFFF"),
        ("EXISTS (SELECT max(k) FROM i WHERE i.x = o.x)", "TTTTT"),
        ("EXISTS (SELECT 1 FROM i WHERE i.x = o.x GROUP BY i.y)", "TFTFF"),
        ("EXISTS (SELECT 1 WHERE o.x > 15)", "FTTFT"),
        ("EXISTS (SELECT 1 FROM i WHERE i.x = o.x AND EXISTS (SELECT 1 FROM i j WHERE j.y = i.y AND j.k > i.k))", "TFFFF"),
        ("EXISTS (VALUES 1)", "TTTTT"),
    ] {
        assert_eq!(values(expression).await, expected, "{expression}");
    }
}

#[tokio::test]
async fn in_subquery() {
    for (expression, expected) in [
        ("o.x IN (SELECT x FROM i)", "TNTNN"),
        ("o.x NOT IN (SELECT x FROM i)", "FNFNN"),
        ("o.x IN (SELECT x FROM i WHERE x IS NOT NULL)", "TFTNF"),
        ("o.x NOT IN (SELECT x FROM i WHERE x > 99)", "TTTTT"),
        ("o.x IN (SELECT x FROM i WHERE i.y = o.y)", "TFTNF"),
        (
            "o.x NOT IN (SELECT DISTINCT i.x FROM i WHERE i.y = o.y)",
            "FTFNT",
        ),
        ("x IN (SELECT i.x FROM i WHERE i.y = o.y)", "TFTNF"),
        ("o.x + 10 IN (SELECT x FROM i ORDER BY k LIMIT 3)", "FTFNF"),
        ("o.x IN (VALUES 10, 50)", "TFFNT"),
        ("(SELECT max(x) FROM i) IN (SELECT x FROM i)", "TTTTT"),
        ("30 IN (SELECT x FROM i)", "TTTTT"),
        ("o.x = ANY (SELECT x FROM i)", "TNTNN"),
        ("o.x <> ALL (SELECT x FROM i)", "FNFNN"),
        (
            "CASE WHEN o.x IN (SELECT x FROM i) THEN o.id > 1 ELSE o.id > 4 END",
            "FFTFT",
        ),
        ("(o.x IN (SELECT x FROM i)) IS NULL", "FTFTT"),
    ] {
        assert_eq!(values(expression).await, expected, "{expression}");
    }
}

#[tokio::test]
async fn quantified() {
    for (expression, expected) in [
        ("o.x > ALL (SELECT x FROM i WHERE x IS NOT NULL)", "FFFNT"),
        ("o.x > ALL (SELECT x FROM i)", "FFFNN"),
        ("o.x > ALL (SELECT x FROM i WHERE x > 99)", "TTTTT"),
        ("o.x <= ALL (SELECT x FROM i WHERE i.y = o.y)", "TFNNT"),
        ("o.x > ANY (SELECT x FROM i)", "TTTNT"),
        ("o.x < SOME (SELECT x FROM i)", "TTNNN"),
        ("o.x >= ANY (SELECT x FROM i WHERE i.y = o.y)", "TTTNF"),
        ("o.x < ANY (SELECT x FROM i WHERE x > 99)", "FFFFF"),
        ("o.x = ALL (SELECT x FROM i WHERE k < 3)", "TFFNF"),
        (
            "o.x = ALL (SELECT x FROM i WHERE x = 30 OR x IS NULL)",
            "FFNNF",
        ),
        ("o.x <> ANY (SELECT x FROM i WHERE k < 3)", "FTTNT"),
        (
            "o.x <> ANY (SELECT x FROM i WHERE x = 30 OR x IS NULL)",
            "TTNNT",
        ),
        ("o.y >= ALL (VALUES 1, 2)", "FFTTT"),
    ] {
        assert_eq!(values(expression).await, expected, "{expression}");
    }
}

#[tokio::test]
async fn in_every_clause() {
    for (query, expected) in [
        (
            "SELECT y, x IN (SELECT x FROM i WHERE k < 4), count(*) FROM o GROUP BY 1, 2 ORDER BY 1, 2",
            vec!["1|false|1", "1|true|1", "2|true|1", "2||1", "3|false|1"],
        ),
        (
            "SELECT y, sum(CASE WHEN x IN (SELECT x FROM i) THEN 1 ELSE 0 END) FROM o GROUP BY y ORDER BY y",
            vec!["1|1", "2|1", "3|0"],
        ),
        (
            "SELECT y FROM o GROUP BY y HAVING max(x) IN (SELECT x FROM i) OR count(*) < ALL (SELECT k FROM i WHERE k > 1) ORDER BY y",
            vec!["2", "3"],
        ),
        (
            "SELECT y FROM o GROUP BY y HAVING max(x) NOT IN (SELECT x FROM i WHERE k > 99) ORDER BY y",
            vec!["1", "2", "3"],
        ),
        (
            "SELECT id FROM o ORDER BY x IN (SELECT x FROM i WHERE x IS NOT NULL), id",
            vec!["2", "5", "1", "3", "4"],
        ),
        (
            "SELECT o.id, i.k FROM o LEFT JOIN i ON o.x = i.x AND i.k IN (SELECT y FROM i) ORDER BY 1, 2",
            vec!["1|1", "1|2", "2|", "3|", "4|", "5|"],
        ),
        (
            "SELECT id FROM o WHERE CASE WHEN EXISTS (SELECT 1 FROM i WHERE i.x = o.x) THEN id > 1 ELSE x > 20 END ORDER BY id",
            vec!["3", "5"],
        ),
        (
            "SELECT id FROM o WHERE (x IN (SELECT x FROM i)) IS NULL ORDER BY id",
            vec!["2", "4", "5"],
        ),
        (
            "SELECT id FROM o WHERE x > ALL (SELECT x FROM i WHERE i.y = o.y AND x IS NOT NULL) ORDER BY id",
            vec!["5"],
        ),
        (
            "SELECT id FROM o WHERE (SELECT count(*) FROM i WHERE i.x = o.x) = 0 OR y = (SELECT max(y) FROM i WHERE i.x = o.x) ORDER BY id",
            vec!["1", "2", "3", "4", "5"],
        ),
        (
            "SELECT row_number() OVER (ORDER BY id) IN (VALUES 1, 3) FROM o ORDER BY id LIMIT 3",
            vec!["true", "false", "true"],
        ),
        (
            "SELECT id + (VALUES 3) FROM o WHERE x = (VALUES (10))",
            vec!["4"],
        ),
    ] {
        assert_eq!(rows(query).await, expected, "{query}");
    }
}

#[tokio::test]
async fn what_is_not_supported_is_an_error() {
    for expression in [
        "EXISTS (SELECT 1 FROM i WHERE i.x > o.x)",
        "EXISTS (SELECT 1 FROM i WHERE i.x = o.x OFFSET 1)",
        "EXISTS (SELECT 1 FROM i WHERE i.x = o.x HAVING count(*) > 1)",
        "o.x IN (SELECT max(i.x) FROM i WHERE i.y = o.y)",
        "o.x > ALL (SELECT i.x FROM i WHERE i.y = o.y LIMIT 1)",
    ] {
        let error = run(&format!("SELECT {expression} FROM o")).await;
        let error = error.expect_err(expression);
        assert!(
            error.contains("correlated subquery"),
            "{expression}: {error}"
        );
    }
    let error = run("SELECT id IN (SELECT k, x FROM i) FROM o").await;
    assert!(error.unwrap_err().contains("one column"));
}
