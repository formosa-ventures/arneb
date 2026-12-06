//! A filter on an outer join's key (`a.y = 2000` with `b.y = a.y` in the ON
//! condition, TPC-DS q78's shape) returns the same rows whether or not the
//! planner also filters the side the join fills.

use arneb::Connection;

async fn tables() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE sa AS SELECT * FROM (VALUES (2000, 1, 5), (2000, 2, 3), (2001, 1, 7), (CAST(NULL AS INTEGER), 4, 1)) AS t(y, k, q)",
        // b's NULL year never matches a's NULL year.
        "CREATE TABLE sb AS SELECT * FROM (VALUES (2000, 1, 10), (2000, 1, 1), (2001, 1, 20), (2001, 2, 30), (CAST(NULL AS INTEGER), 4, 40), (2000, 3, 50)) AS t(y, k, q)",
    ] {
        conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn
}

/// Every row as `c1|c2|...`.
async fn rows(conn: &Connection, sql: &str) -> Vec<String> {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for batch in result.batches() {
        for i in 0..batch.num_rows() {
            let cells: Vec<String> = (0..batch.num_columns())
                .map(|c| arrow::util::display::array_value_to_string(batch.column(c), i).unwrap())
                .collect();
            out.push(cells.join("|"));
        }
    }
    out
}

const CTES: &str = "WITH a AS (SELECT y AS ay, k AS ak, sum(q) AS aq FROM sa GROUP BY y, k), \
                    b AS (SELECT y AS by_year, k AS bk, sum(q) AS bq FROM sb GROUP BY y, k) ";

#[tokio::test]
async fn the_store_year_selects_the_other_channel_rows() {
    let conn = tables().await;
    let sql = format!(
        "{CTES} SELECT ak, aq, coalesce(bq, 0) FROM a \
         LEFT JOIN b ON by_year = ay AND bk = ak WHERE ay = 2000 ORDER BY ak"
    );
    assert_eq!(rows(&conn, &sql).await, ["1|5|11", "2|3|0"]);
}

/// The rows the LEFT JOIN filled with NULLs, as q78 keeps them.
#[tokio::test]
async fn unmatched_rows_of_the_year_are_kept() {
    let conn = tables().await;
    let sql = format!(
        "{CTES} SELECT ak FROM a LEFT JOIN b ON by_year = ay AND bk = ak \
         WHERE ay = 2000 AND bq IS NULL ORDER BY ak"
    );
    assert_eq!(rows(&conn, &sql).await, ["2"]);
}

/// A NULL key matches nothing on either side.
#[tokio::test]
async fn a_null_key_matches_nothing() {
    let conn = tables().await;
    let sql = format!(
        "{CTES} SELECT ak, coalesce(bq, 0) FROM a \
         LEFT JOIN b ON by_year = ay AND bk = ak WHERE ay IS NULL ORDER BY ak"
    );
    assert_eq!(rows(&conn, &sql).await, ["4|0"]);
}
