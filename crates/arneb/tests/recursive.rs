//! `WITH RECURSIVE`. The expected rows and failures are Trino 484's, except
//! where a test says otherwise.

use arneb::Connection;
use arrow::util::display::array_value_to_string;

async fn connection() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE emp (id INT, mgr INT, name VARCHAR)",
        "INSERT INTO emp VALUES (1, NULL, 'ann'), (2, 1, 'bob'), (3, 1, 'cat'), \
         (4, 2, 'dan'), (5, 4, 'eve'), (9, 9, 'loop')",
        // A table named like the query must never be read in its place.
        "CREATE TABLE t (n BIGINT)",
        "INSERT INTO t VALUES (1000)",
    ] {
        conn.sql(sql).await.unwrap();
    }
    conn
}

/// The rows of `sql`, columns joined by `,`, in order.
async fn rows(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in result.batches() {
        for row in 0..batch.num_rows() {
            let values: Vec<_> = batch
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, row).unwrap())
                .collect();
            rows.push(values.join(","));
        }
    }
    rows.sort();
    Ok(rows)
}

/// The rows of `SELECT n FROM t` for the recursive query `t(n)`.
async fn numbers(conn: &Connection, query: &str) -> Result<Vec<String>, String> {
    rows(
        conn,
        &format!("WITH RECURSIVE t(n) AS ({query}) SELECT n FROM t"),
    )
    .await
}

#[tokio::test]
async fn walks_a_tree() {
    let conn = connection().await;
    let down = "WITH RECURSIVE tree(id, depth, path) AS ( \
                  SELECT id, 0, name FROM emp WHERE mgr IS NULL \
                  UNION ALL \
                  SELECT e.id, tree.depth + 1, tree.path || '/' || e.name \
                  FROM tree JOIN emp e ON e.mgr = tree.id)";
    assert_eq!(
        rows(&conn, &format!("{down} SELECT * FROM tree"))
            .await
            .unwrap(),
        [
            "1,0,ann",
            "2,1,ann/bob",
            "3,1,ann/cat",
            "4,2,ann/bob/dan",
            "5,3,ann/bob/dan/eve"
        ]
    );
    // Read twice, filtered and aggregated like any other query.
    assert_eq!(
        rows(
            &conn,
            &format!(
                "{down} SELECT a.depth, count(*) FROM tree a JOIN tree b ON a.id = b.id \
                 WHERE b.depth > 0 GROUP BY a.depth"
            )
        )
        .await
        .unwrap(),
        ["1,2", "2,1", "3,1"]
    );
}

#[tokio::test]
async fn each_step_reads_the_rows_of_the_one_before() {
    let conn = connection().await;
    for (query, expected) in [
        (
            "SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 4",
            "1 2 3 4",
        ),
        (
            "SELECT 1 UNION ALL SELECT x.q + 1 FROM t AS x(q) WHERE q < 3",
            "1 2 3",
        ),
        (
            "SELECT 1 UNION ALL SELECT 5 UNION ALL SELECT n + 1 FROM t WHERE n < 3",
            "1 2 3 5",
        ),
        (
            "SELECT 1 UNION ALL SELECT n * 2 FROM t, (VALUES (1), (2)) v(x) WHERE n < 3",
            "1 2 2 4 4 4 4",
        ),
        (
            "SELECT * FROM (VALUES (1), (1), (2)) v(x) UNION SELECT n + 1 FROM t WHERE n < 3",
            "1 2 3",
        ),
        (
            "SELECT 1 UNION ALL SELECT max(n) + 1 FROM t HAVING max(n) < 4",
            "1 2 3 4",
        ),
        (
            "SELECT 1 UNION ALL SELECT n + 1 FROM (SELECT * FROM t LIMIT 1) x WHERE n < 3",
            "1 2 3",
        ),
        (
            "SELECT 1 UNION ALL SELECT n + 1 FROM (SELECT n FROM t EXCEPT SELECT 3) x WHERE n < 5",
            "1 2 3",
        ),
        (
            "SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < (SELECT max(id) - 5 FROM emp)",
            "1 2 3 4",
        ),
        // `t` is the inner query, which the step reads once.
        (
            "SELECT 1 UNION ALL SELECT n FROM (WITH t AS (SELECT 7 AS n) SELECT n FROM t) x",
            "1 7",
        ),
    ] {
        let rows = numbers(&conn, query).await;
        assert_eq!(
            rows.map(|r| r.join(" ")),
            Ok(expected.to_string()),
            "{query}"
        );
    }
}

#[tokio::test]
async fn a_later_step_may_be_null() {
    let conn = connection().await;
    let sql = "WITH RECURSIVE t(n, p) AS (SELECT 1, 1 UNION ALL \
               SELECT n + 1, nullif(n, 2) FROM t WHERE n < 4) SELECT n FROM t WHERE p IS NULL";
    assert_eq!(rows(&conn, sql).await.unwrap(), ["3"]);
}

#[tokio::test]
async fn a_recursion_past_the_limit_fails() {
    let conn = connection().await;
    let end = |last: u32| format!("SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < {last}");
    // The base and 10 steps.
    assert_eq!(numbers(&conn, &end(11)).await.unwrap().len(), 11);
    let too_deep = "Recursion depth limit exceeded (10)";
    assert!(numbers(&conn, &end(12))
        .await
        .unwrap_err()
        .contains(too_deep));

    // Nothing around the query hides that rows are missing.
    for outer in [
        "SELECT n FROM t WHERE n < 5",
        "SELECT count(*) FROM t",
        "SELECT emp.id FROM emp JOIN t ON emp.id = t.n",
        "SELECT n FROM t ORDER BY n LIMIT 2",
    ] {
        let sql =
            format!("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) {outer}");
        let error = rows(&conn, &sql).await.unwrap_err();
        assert!(error.contains(too_deep), "{outer}: {error}");
    }
    // UNION drops duplicates at the end, so a cycle does not end.
    let cycle = "SELECT 9 UNION SELECT e.id FROM emp e JOIN t ON e.mgr = t.n";
    assert!(numbers(&conn, cycle).await.unwrap_err().contains(too_deep));
}

#[tokio::test]
async fn the_base_sets_the_types() {
    let conn = connection().await;
    for (query, why) in [
        (
            "SELECT CAST(1 AS INTEGER) UNION ALL SELECT CAST(n AS BIGINT) FROM t",
            "column 1 is",
        ),
        ("SELECT 1.5 UNION ALL SELECT n * 2 FROM t", "column 1 is"),
        ("SELECT NULL UNION ALL SELECT 1 FROM t", "give it a type"),
        (
            "SELECT 1 UNION ALL SELECT n, n FROM t",
            "1 columns and its step 2",
        ),
        ("SELECT 1, 2 UNION ALL SELECT n, n FROM t", "column aliases"),
    ] {
        let error = numbers(&conn, query).await.unwrap_err();
        assert!(error.contains(why), "{query}: {error}");
    }
    // A step that fits is cast.
    let fits = "SELECT CAST(1 AS BIGINT) UNION ALL SELECT CAST(5 AS INTEGER) FROM t WHERE n < 4";
    assert_eq!(numbers(&conn, fits).await.unwrap(), ["1", "5"]);
}

/// Trino asks for the column names; PostgreSQL takes those of the base.
#[tokio::test]
async fn the_column_names_are_optional() {
    let conn = connection().await;
    let sql = "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 3) \
               SELECT n FROM t";
    assert_eq!(rows(&conn, sql).await.unwrap(), ["1", "2", "3"]);
}

#[tokio::test]
async fn a_view_can_be_recursive() {
    let conn = connection().await;
    conn.sql(
        "CREATE VIEW boss AS WITH RECURSIVE up(id, mgr) AS ( \
         SELECT id, mgr FROM emp WHERE id = 5 \
         UNION ALL SELECT e.id, e.mgr FROM emp e JOIN up ON e.id = up.mgr) SELECT id FROM up",
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&conn, "SELECT id FROM boss").await.unwrap(),
        ["1", "2", "4", "5"]
    );
}
