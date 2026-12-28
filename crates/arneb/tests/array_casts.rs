//! `CAST` between array types converts each element as a cast of the element
//! does, over a column as over a literal, and an `INSERT` stores the same.

use arneb::Connection;

/// The rows of `sql`, one column each, or the error.
async fn rows(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for batch in result.batches() {
        let column = batch.column(0);
        for i in 0..batch.num_rows() {
            out.push(if column.is_null(i) {
                "NULL".to_string()
            } else {
                arrow::util::display::array_value_to_string(column, i).unwrap()
            });
        }
    }
    Ok(out)
}

/// `t(id, d, m, s, ts)`, with a NULL in each column.
async fn connection() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql(
        "CREATE TABLE t AS SELECT * FROM (VALUES \
         (1, 1.7e0, 2.5, 'abcdef', TIMESTAMP '2020-01-02 03:04:05'), \
         (2, -2.5e0, 9.9, 'x ', TIMESTAMP '2021-01-02 03:04:05'), \
         (3, NULL, NULL, NULL, NULL)) AS v(id, d, m, s, ts)",
    )
    .await
    .unwrap();
    conn
}

/// An array expression over `t`, the type to cast it to, and each row's value.
const CASES: &[(&str, &str, [&str; 3])] = &[
    (
        "ARRAY[d, 0.4e0]",
        "INTEGER[]",
        ["[2, 0]", "[-3, 0]", "[, 0]"],
    ),
    ("ARRAY[m]", "BIGINT[]", ["[3]", "[10]", "[]"]),
    ("ARRAY[m]", "SMALLINT[]", ["[3]", "[10]", "[]"]),
    (
        "CASE WHEN id < 3 THEN ARRAY[d] END",
        "BIGINT[]",
        ["[2]", "[-3]", "NULL"],
    ),
    (
        "ARRAY[ts]",
        "VARCHAR[]",
        ["[2020-01-02 03:04:05]", "[2021-01-02 03:04:05]", "[]"],
    ),
];

#[tokio::test]
async fn elements_convert_as_a_cast_of_the_element_does() {
    let conn = connection().await;
    for (array, data_type, expected) in CASES {
        let sql = format!("SELECT CAST({array} AS {data_type}) FROM t ORDER BY id");
        assert_eq!(rows(&conn, &sql).await.unwrap(), expected, "{sql}");
    }
}

#[tokio::test]
async fn an_insert_stores_what_the_cast_gives() {
    let conn = connection().await;
    for (n, (array, data_type, expected)) in CASES.iter().enumerate() {
        for sql in [
            format!("CREATE TABLE i{n} (id INTEGER, x {data_type})"),
            format!("INSERT INTO i{n} SELECT id, {array} FROM t"),
        ] {
            conn.sql(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let stored = rows(&conn, &format!("SELECT x FROM i{n} ORDER BY id")).await;
        assert_eq!(stored.unwrap(), expected, "{array} into {data_type}");
    }
}

/// `CHAR(n)[]` over a column cuts its elements, as over a literal.
#[tokio::test]
async fn char_elements_are_cut_to_their_length() {
    let conn = connection().await;
    for (sql, expected) in [
        (
            "SELECT CAST(ARRAY[s] AS CHAR(3)[]) FROM t WHERE id < 3 ORDER BY id",
            vec!["[abc]", "[x]"],
        ),
        ("SELECT CAST(ARRAY['abcdef'] AS CHAR(3)[])", vec!["[abc]"]),
    ] {
        assert_eq!(rows(&conn, sql).await.unwrap(), expected, "{sql}");
    }
}

#[tokio::test]
async fn an_element_out_of_range_fails_its_array() {
    let conn = connection().await;
    let cast = "CAST(ARRAY[0e0, CASE WHEN id = 1 THEN 32767.5e0 ELSE d END] AS SMALLINT[])";
    let error = rows(&conn, &format!("SELECT {cast} FROM t")).await;
    assert!(error.unwrap_err().contains("out of range"));
    assert_eq!(
        rows(&conn, &format!("SELECT TRY({cast}) FROM t ORDER BY id"))
            .await
            .unwrap(),
        ["NULL", "[0, -3]", "[0, ]"]
    );
}
