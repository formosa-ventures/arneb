//! A semi or anti join whose build joins a table to itself returns the same
//! rows when the build keeps one side instead of expanding the join (TPC-DS
//! q95's shape). The tables live in a database file, which reports the row
//! counts the rewrite needs.

use arneb::Connection;
use arrow::array::Array;

async fn tables(dir: &tempfile::TempDir) -> Connection {
    let conn = Connection::open(dir.path().join("t.db")).unwrap();
    for sql in [
        // Order 1 and 5 ship from several warehouses, 2 twice from one, 3 has
        // an unknown warehouse, 4 a single line; two lines have no order.
        "CREATE TABLE sales AS SELECT * FROM (VALUES \
           (1, 10, 1), (1, 20, 2), (2, 10, 1), (2, 10, 3), \
           (3, CAST(NULL AS INTEGER), 1), (3, 10, 2), (4, 10, 1), \
           (CAST(NULL AS INTEGER), 10, 1), (CAST(NULL AS INTEGER), 20, 2), \
           (5, 10, 1), (5, 20, 1), (5, 30, 1)) AS t(o, wh, item)",
        "CREATE TABLE returned AS SELECT * FROM (VALUES \
           (1), (2), (5), (CAST(NULL AS INTEGER)), (7), (1)) AS t(ro)",
        "CREATE TABLE probe AS SELECT * FROM (VALUES \
           (1), (1), (2), (3), (4), (5), (7), (CAST(NULL AS INTEGER))) AS t(p)",
    ] {
        conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn
}

async fn first_column(conn: &Connection, sql: &str) -> Vec<String> {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    result
        .batches()
        .iter()
        .flat_map(|b| {
            let column = b.column(0);
            (0..column.len())
                .map(|i| match column.is_null(i) {
                    true => "NULL".to_string(),
                    false => arrow::util::display::array_value_to_string(column, i).unwrap(),
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Orders shipped from more than one warehouse: 1 and 5.
const SPLIT_ORDERS: &str = "sales a JOIN sales b ON a.o = b.o AND a.wh <> b.wh";

#[tokio::test(flavor = "multi_thread")]
async fn builds_that_keep_one_side_return_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(&dir).await;
    let cases: [(String, &[&str]); 6] = [
        (
            format!("p IN (SELECT a.o FROM {SPLIT_ORDERS})"),
            &["1", "1", "5"],
        ),
        // The build reads the other side of the join.
        (
            format!("p IN (SELECT b.o FROM {SPLIT_ORDERS})"),
            &["1", "1", "5"],
        ),
        (
            format!("NOT EXISTS (SELECT 1 FROM {SPLIT_ORDERS} WHERE a.o = p)"),
            &["2", "3", "4", "7", "NULL"],
        ),
        // Order 5 has no line for another item than 1.
        (
            format!("EXISTS (SELECT 1 FROM {SPLIT_ORDERS} WHERE a.o = p AND a.item <> 1)"),
            &["1", "1"],
        ),
        // Item 2 of order 1 matches only through the other side's filter.
        (
            format!("p IN (SELECT a.o FROM {SPLIT_ORDERS} WHERE b.item = 2)"),
            &["1", "1"],
        ),
        (
            format!(
                "p IN (SELECT ro FROM returned JOIN \
                 (SELECT a.o AS o FROM {SPLIT_ORDERS}) s ON ro = s.o)"
            ),
            &["1", "1", "5"],
        ),
    ];
    for (condition, expected) in cases {
        let sql = format!("SELECT p FROM probe WHERE {condition} ORDER BY p NULLS LAST");
        assert_eq!(first_column(&conn, &sql).await, expected, "{sql}");
        let plan = first_column(&conn, &format!("EXPLAIN {sql}"))
            .await
            .join("\n");
        assert!(
            !plan
                .lines()
                .any(|l| l.contains("Join: Inner") && l.contains("!=")),
            "the build still expands the self-join: {sql}\n{plan}"
        );
    }
}

/// The extra condition of the join reads only the side that is kept, so the
/// semi join needs no column of the other side but its key.
#[tokio::test(flavor = "multi_thread")]
async fn a_condition_on_the_kept_side_returns_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(&dir).await;
    let cases: [(&str, &[&str]); 5] = [
        (
            "p IN (SELECT a.o FROM sales a JOIN sales b ON a.o = b.o AND a.wh <> 10)",
            &["1", "1", "5"],
        ),
        (
            "p IN (SELECT a.o FROM sales b JOIN sales a ON a.o = b.o AND a.item > 2)",
            &["2"],
        ),
        (
            "p IN (SELECT ro FROM returned JOIN sales ON ro = o AND ro + 0 < 5)",
            &["1", "1", "2"],
        ),
        (
            "NOT EXISTS (SELECT 1 FROM sales a JOIN sales b ON a.o = b.o AND a.wh <> 10 \
             WHERE a.o = p)",
            &["2", "3", "4", "7", "NULL"],
        ),
        // No row passes it.
        (
            "p IN (SELECT a.o FROM sales a JOIN sales b ON a.o = b.o AND a.wh > 30)",
            &[],
        ),
    ];
    for (condition, expected) in cases {
        let sql = format!("SELECT p FROM probe WHERE {condition} ORDER BY p NULLS LAST");
        assert_eq!(first_column(&conn, &sql).await, expected, "{sql}");
        let plan = first_column(&conn, &format!("EXPLAIN {sql}"))
            .await
            .join("\n");
        assert!(
            !plan.contains("Join: Inner"),
            "the build still expands the join: {sql}\n{plan}"
        );
    }
}
