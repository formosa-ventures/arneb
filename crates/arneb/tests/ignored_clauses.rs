//! Clauses that were parsed and then dropped, so the statement ran as if
//! they were not there: each now has an effect or is an error.

use arneb::Connection;
use arrow::util::display::array_value_to_string;

async fn connection() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE t (x INT, b BOOLEAN)",
        "INSERT INTO t VALUES (1, true), (2, false), (3, NULL)",
    ] {
        conn.sql(sql).await.unwrap();
    }
    conn
}

/// The rows of `sql`, columns joined by `,`.
async fn rows(conn: &Connection, sql: &str) -> Vec<String> {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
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
    rows
}

#[tokio::test]
async fn fetch_first_limits_the_rows() {
    let conn = connection().await;
    for (clause, expected) in [
        ("FETCH FIRST 1 ROW ONLY", vec!["1"]),
        ("FETCH FIRST ROW ONLY", vec!["1"]),
        ("OFFSET 1 ROW FETCH NEXT 5 ROWS ONLY", vec!["2", "3"]),
        ("FETCH FIRST 0 ROWS ONLY", vec![]),
    ] {
        let sql = format!("SELECT x FROM t ORDER BY x {clause}");
        assert_eq!(rows(&conn, &sql).await, expected, "{sql}");
    }
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM (SELECT x FROM t FETCH FIRST 2 ROWS ONLY) s"
        )
        .await,
        ["2"]
    );
}

#[tokio::test]
async fn truth_tests_are_never_null() {
    let conn = connection().await;
    assert_eq!(
        rows(
            &conn,
            "SELECT b IS TRUE, b IS NOT TRUE, b IS FALSE, b IS NOT FALSE, b IS UNKNOWN, \
             b IS NOT UNKNOWN FROM t ORDER BY x"
        )
        .await,
        [
            "true,false,false,true,false,true",
            "false,true,true,false,false,true",
            "false,true,false,true,true,false",
        ]
    );
    for (filter, expected) in [
        ("b IS TRUE", vec!["1"]),
        ("b IS FALSE", vec!["2"]),
        ("b IS NOT TRUE", vec!["2", "3"]),
        ("b IS NOT FALSE", vec!["1", "3"]),
        ("b IS UNKNOWN", vec!["3"]),
        ("NOT (b IS TRUE)", vec!["2", "3"]),
        ("(b OR x = 2) IS FALSE", vec![]),
        ("(x = 2 OR x = 1) IS FALSE AND x > 0", vec!["3"]),
        ("x > 1 AND (b IS NULL) IS TRUE", vec!["3"]),
    ] {
        let sql = format!("SELECT x FROM t WHERE {filter} ORDER BY x");
        assert_eq!(rows(&conn, &sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn refused_writes_leave_the_table_alone() {
    let conn = connection().await;
    for sql in [
        "DELETE FROM t LIMIT 1",
        "DELETE FROM t ORDER BY x LIMIT 1",
        "DELETE FROM t WHERE x = 1 RETURNING x",
        "INSERT OVERWRITE t VALUES (9, true)",
        "INSERT INTO t VALUES (1, true) ON CONFLICT DO NOTHING",
        "INSERT INTO t BY NAME SELECT true AS b, 9 AS x",
    ] {
        let error = conn.sql(sql).await.map(|_| ()).unwrap_err().to_string();
        assert!(error.contains("unsupported feature"), "{sql}: {error}");
    }
    assert_eq!(
        rows(&conn, "SELECT x FROM t ORDER BY x").await,
        ["1", "2", "3"]
    );
}

#[tokio::test]
async fn a_recursive_query_does_not_read_a_table_of_its_name() {
    let conn = connection().await;
    let error = conn
        .sql("WITH RECURSIVE t AS (SELECT 7 AS x UNION ALL SELECT x + 1 FROM t WHERE x < 9) SELECT * FROM t")
        .await
        .map(|_| ())
        .unwrap_err()
        .to_string();
    assert!(error.contains("WITH RECURSIVE"), "{error}");

    // The keyword alone changes nothing.
    assert_eq!(
        rows(
            &conn,
            "WITH RECURSIVE a AS (SELECT 7 AS x), b AS (SELECT x FROM a) SELECT x FROM b"
        )
        .await,
        ["7"]
    );
    // Without it, the name is the table.
    assert_eq!(
        rows(
            &conn,
            "WITH t AS (SELECT x FROM t WHERE x > 1) SELECT x FROM t ORDER BY x"
        )
        .await,
        ["2", "3"]
    );
    assert_eq!(
        rows(&conn, "WITH c(\"a\") AS (SELECT 7) SELECT a FROM c").await,
        ["7"]
    );
}
