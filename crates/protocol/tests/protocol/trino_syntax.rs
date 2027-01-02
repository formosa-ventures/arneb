//! Syntax of Trino that the parser turns into something simpler. The values
//! are those of Trino 484.

use crate::window_navigation::run;

async fn row(sql: &str) -> Vec<String> {
    let mut rows = run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), 1, "{sql}");
    rows.remove(0)
}

#[tokio::test]
async fn interval_ranges_and_factors() {
    for (sql, expected) in [
        (
            "DATE '2024-01-31' + INTERVAL '1-2' YEAR TO MONTH",
            "2025-03-31",
        ),
        (
            "DATE '2024-01-31' + INTERVAL -'1-2' YEAR TO MONTH",
            "2022-11-30",
        ),
        (
            "TIMESTAMP '2024-01-31 00:00:00' + INTERVAL '-1 02:03:04' DAY TO SECOND",
            "2024-01-29T21:56:56",
        ),
        (
            "TIMESTAMP '2024-01-31 00:00:00' + INTERVAL '90:70' MINUTE TO SECOND",
            "2024-01-31T01:31:10",
        ),
        (
            "TIMESTAMP '2024-01-31 00:00:00' + INTERVAL '1' DAY TO SECOND",
            "2024-02-01T00:00:00",
        ),
        (
            "DATE '2024-01-31' + INTERVAL '1 00:00:00' DAY TO SECOND",
            "2024-02-01",
        ),
        ("DATE '2024-01-31' - 1 * INTERVAL '1' MONTH", "2023-12-31"),
        ("INTERVAL '1' DAY * 2 + DATE '2024-01-01'", "2024-01-03"),
        ("DATE '2024-01-01' + - INTERVAL '1' DAY", "2023-12-31"),
        ("DATE '2024-01-01' + NULL * INTERVAL '1' DAY", "NULL"),
        (
            "(SELECT DATE '2024-01-01' + id * INTERVAL '2' DAY FROM t WHERE id = 3)",
            "2024-01-07",
        ),
    ] {
        assert_eq!(row(&format!("SELECT {sql}")).await, [expected], "{sql}");
    }
    for sql in [
        "SELECT DATE '2024-01-01' + 1.5 * INTERVAL '1' DAY",
        "SELECT DATE '2024-01-01' + INTERVAL '1:2' DAY TO SECOND",
        "SELECT DATE '2024-01-01' + INTERVAL '1' SECOND TO DAY",
        "SELECT 2 * INTERVAL '1' DAY",
    ] {
        assert!(run(sql).await.is_err(), "{sql}");
    }
}

#[tokio::test]
async fn table_samples() {
    assert_eq!(
        row("SELECT count(*) FROM t TABLESAMPLE BERNOULLI (0)").await,
        ["0"]
    );
    assert_eq!(
        row("SELECT count(*) FROM t a TABLESAMPLE SYSTEM (100) \
             JOIN (SELECT id FROM t) b (k) TABLESAMPLE BERNOULLI (100.0) ON a.id = b.k")
        .await,
        ["7"]
    );
    // 700 rows, of which 210 are expected.
    let rows = (0..99).map(|_| "SELECT * FROM t").collect::<Vec<_>>();
    let sql = format!(
        "SELECT count(*) FROM (TABLE t UNION ALL {}) x TABLESAMPLE BERNOULLI (30)",
        rows.join(" UNION ALL ")
    );
    let kept: i64 = row(&sql).await[0].parse().unwrap();
    assert!((100..350).contains(&kept), "{kept}");
    assert!(run("SELECT * FROM t TABLESAMPLE BERNOULLI (101)")
        .await
        .is_err());
}

#[tokio::test]
async fn literals_types_and_times() {
    assert_eq!(
        row("SELECT U&'\\0041\\+01F600b', JSON '{\"a\": 1}', \
             CAST(ARRAY[1, 2] AS ARRAY(VARCHAR)), typeof(CAST(ARRAY[1, 2] AS ARRAY(DOUBLE)))")
        .await,
        ["A\u{1F600}b", "{\"a\":1}", "[1, 2]", "array(double)"]
    );
    assert_eq!(
        row(
            "SELECT current_timestamp(0) = date_trunc('second', current_timestamp(0)), \
             localtimestamp(3) >= localtimestamp(0), current_timestamp(6) IS NULL"
        )
        .await,
        ["true", "true", "false"]
    );
    assert!(run("SELECT current_timestamp(2)").await.is_err());
}
