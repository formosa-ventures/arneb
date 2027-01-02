//! `RANGE` and `GROUPS` window frames with ends other than the default ones.
//! Expected rows were taken from Trino 484.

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

#[tokio::test]
async fn range_and_groups_frames() {
    for (sql, expected) in [
        (
            "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1.5 PRECEDING AND 0.5 FOLLOWING) FROM (VALUES 1, 2, 3, 5) v(x) ORDER BY 1",
            vec!["1|1", "2|2", "3|2", "5|1"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM (VALUES 1.25, 2.0, 3.0, 4.75) v(x) ORDER BY 1",
            vec!["1.25|1", "2.00|2", "3.00|2", "4.75|1"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM (VALUES DOUBLE '1.25', 2.0, 3.0, 4.75, nan(), infinity()) v(x) ORDER BY 1",
            vec!["1.25|1", "2.0|2", "3.0|2", "4.75|1", "inf|1", "NaN|1"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND CURRENT ROW) FROM (VALUES DATE '2020-01-01', DATE '2020-01-02', DATE '2020-01-05', DATE '2020-01-06') v(x) ORDER BY 1",
            vec!["2020-01-01|1", "2020-01-02|2", "2020-01-05|1", "2020-01-06|2"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW) FROM (VALUES DATE '2020-01-31', DATE '2020-02-29', DATE '2020-03-29', DATE '2020-03-31') v(x) ORDER BY 1",
            vec!["2020-01-31|1", "2020-02-29|2", "2020-03-29|2", "2020-03-31|3"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x DESC RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW) FROM (VALUES DATE '2020-01-31', DATE '2020-02-29', DATE '2020-03-29', DATE '2020-03-31') v(x) ORDER BY 1",
            vec!["2020-01-31|2", "2020-02-29|2", "2020-03-29|2", "2020-03-31|1"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN INTERVAL '5' HOUR PRECEDING AND INTERVAL '30' MINUTE FOLLOWING) FROM (VALUES TIMESTAMP '2020-01-01 00:00:00', TIMESTAMP '2020-01-01 05:00:00', TIMESTAMP '2020-01-01 05:30:00.5') v(x) ORDER BY 1",
            vec!["2020-01-01T00:00:00|1", "2020-01-01T05:00:00|2", "2020-01-01T05:30:00.500|2"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING), count(*) OVER (ORDER BY x RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING), count(*) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND 3 PRECEDING) FROM (VALUES 1,2,2,5,NULL,NULL,9) v(x) ORDER BY 1",
            vec!["1|2|0|0", "2|1|1|0", "2|1|1|0", "5|0|2|0", "9|0|0|0", "|2|2|2", "|2|2|2"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x NULLS FIRST RANGE BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING), count(*) OVER (ORDER BY x NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM (VALUES 1,2,2,5,NULL,NULL,9) v(x) ORDER BY 1",
            vec!["1|4|2", "2|2|3", "2|2|3", "5|1|5", "9|0|6", "|7|2", "|7|2"],
        ),
        (
            "SELECT x, count(*) OVER (ORDER BY x GROUPS 1 PRECEDING), first_value(x) OVER (ORDER BY x GROUPS 1 PRECEDING), last_value(x) OVER (ORDER BY x GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), nth_value(x, 2) OVER (ORDER BY x GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM (VALUES 1,2,2,5,9,NULL) v(x) ORDER BY 1",
            vec!["1|1|1|5|2", "2|3|1|9|2", "2|3|1|9|2", "5|3|2||2", "9|2|5||9", "|2|9||"],
        ),
    ] {
        assert_eq!(run(sql).await.unwrap(), expected, "{sql}");
    }
}

#[tokio::test]
async fn what_does_not_fit_the_key_is_refused() {
    for (key, window) in [
        (
            "DATE '2020-01-01'",
            "ORDER BY x RANGE INTERVAL '5' HOUR PRECEDING",
        ),
        ("DATE '2020-01-01'", "ORDER BY x RANGE 1 PRECEDING"),
        ("1", "ORDER BY x RANGE INTERVAL '5' DAY PRECEDING"),
        ("'a'", "ORDER BY x RANGE 1 PRECEDING"),
        ("1", "ORDER BY x, x + 1 RANGE 1 PRECEDING"),
        ("1", "RANGE 1 PRECEDING"),
        ("1", "GROUPS 1 PRECEDING"),
        ("1", "ORDER BY x RANGE x PRECEDING"),
        ("1", "ORDER BY x RANGE -1 PRECEDING"),
    ] {
        let error = run(&format!(
            "SELECT sum(1) OVER ({window}) FROM (VALUES {key}) v(x)"
        ))
        .await;
        let error = error.expect_err(window);
        assert!(error.contains("window frame"), "{window}: {error}");
    }
    let sql = "SELECT lag(x) OVER (ORDER BY x GROUPS 1 PRECEDING) FROM (VALUES 1) v(x)";
    assert!(run(sql).await.unwrap_err().contains("frame clause"));
}
