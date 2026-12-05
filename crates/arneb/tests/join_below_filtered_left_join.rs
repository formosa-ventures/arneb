//! A dimension joined over a filtered LEFT JOIN (`sales LEFT JOIN returns
//! ... WHERE r IS NULL`, TPC-DS q78's shape) returns the same rows wherever
//! the planner puts the dimension join.

use arneb::Connection;
use arrow::array::Array;

async fn tables() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE sales AS SELECT * FROM (VALUES (1, 10, 5), (2, 10, 7), (3, 20, 1), (4, 10, 2), (5, 30, 9), (6, 40, 4)) AS t(sk, date_sk, qty)",
        // Sale 2 is returned twice, sale 3 once; sale 6's date is missing.
        "CREATE TABLE returns AS SELECT * FROM (VALUES (2, 1), (2, 1), (3, 1)) AS t(rsk, rqty)",
        "CREATE TABLE dates AS SELECT * FROM (VALUES (10, 2000), (20, 2000), (30, 2001)) AS t(d_sk, yr)",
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
                .map(|i| arrow::util::display::array_value_to_string(column, i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn sales_with_no_return_in_the_year() {
    let conn = tables().await;
    for sql in [
        "SELECT sk FROM sales LEFT JOIN returns ON sk = rsk \
         JOIN dates ON date_sk = d_sk WHERE rsk IS NULL AND yr = 2000 ORDER BY sk",
        "SELECT sk FROM dates JOIN \
         (SELECT * FROM sales LEFT JOIN returns ON sk = rsk WHERE rsk IS NULL) s \
         ON date_sk = d_sk WHERE yr = 2000 ORDER BY sk",
    ] {
        assert_eq!(first_column(&conn, sql).await, ["1", "4"], "{sql}");
    }
}

/// The filter keeps the rows the LEFT JOIN matched, each return once.
#[tokio::test]
async fn returned_sales_in_the_year_keep_every_match() {
    let conn = tables().await;
    let sql = "SELECT sk FROM sales LEFT JOIN returns ON sk = rsk \
               JOIN dates ON date_sk = d_sk WHERE rsk IS NOT NULL AND yr = 2000 ORDER BY sk";
    assert_eq!(first_column(&conn, sql).await, ["2", "2", "3"]);
}

/// A filter that reads both sides of the LEFT JOIN (a NULL-filled row
/// compares as unknown, so it is dropped).
#[tokio::test]
async fn a_filter_on_both_sides_drops_the_null_filled_rows() {
    let conn = tables().await;
    let sql = "SELECT sk FROM sales LEFT JOIN returns ON sk = rsk \
               JOIN dates ON date_sk = d_sk WHERE qty > rqty AND yr = 2000 ORDER BY sk";
    assert_eq!(first_column(&conn, sql).await, ["2", "2"]);
}
