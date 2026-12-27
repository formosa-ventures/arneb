//! The length in `VARCHAR(n)` and `CHAR(n)`. A string is cut to its first `n`
//! characters, a number or date that needs more is an error, and a
//! `CHAR '...'` literal is as long as its text.

use std::sync::Arc;

use arneb::{params, Connection, RecordBatch};
use arrow::array::{ArrayRef, LargeStringArray};

async fn try_rows(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for batch in result.batches() {
        for i in 0..batch.num_rows() {
            let cells: Vec<String> = (0..batch.num_columns())
                .map(|c| {
                    let column = batch.column(c);
                    if column.is_null(i) {
                        return "NULL".to_string();
                    }
                    arrow::util::display::array_value_to_string(column, i).unwrap()
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    Ok(out)
}

/// Every wrong or failed case of `cases`, at once.
async fn check(conn: &Connection, cases: &[(&str, &[&str])]) {
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = try_rows(conn, sql).await;
        if got.as_deref().ok() != Some(&expected.iter().map(|s| s.to_string()).collect::<Vec<_>>())
        {
            wrong.push(format!("{sql}\n   {got:?}, expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `m(id, s, n, d)` in memory and `p`, the same rows in a Parquet file.
async fn tables(dir: &std::path::Path) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    let file = dir.join("p.parquet").display().to_string();
    for sql in [
        "CREATE TABLE m AS SELECT * FROM (VALUES \
         (1, 'abcdef', 7, DATE '2020-01-02'), \
         (2, 'abc', 12345, DATE '2021-03-04'), \
         (3, 'é中xyz', -12, DATE '2022-05-06'), \
         (4, 'ab', 123, DATE '2023-07-08'), \
         (5, 'abcxyz', NULL, NULL), \
         (6, NULL, 0, NULL)) AS t(id, s, n, d)"
            .to_string(),
        format!("COPY m TO '{file}'"),
    ] {
        conn.sql(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn.register_parquet("p", &file).await.unwrap();
    conn
}

#[tokio::test]
async fn a_string_is_cut_to_the_length_of_a_varchar() {
    let conn = Connection::open_in_memory().unwrap();
    check(
        &conn,
        &[
            ("SELECT CAST('abcdef' AS VARCHAR(3))", &["abc"]),
            ("SELECT 'abcdef'::varchar(3)", &["abc"]),
            ("SELECT CAST('abcdef' AS CHARACTER VARYING(3))", &["abc"]),
            ("SELECT TRY_CAST('abcdef' AS VARCHAR(3))", &["abc"]),
            ("SELECT CAST('ab' AS VARCHAR(3))", &["ab"]),
            ("SELECT CAST('abc' AS VARCHAR(3))", &["abc"]),
            ("SELECT CAST(NULL AS VARCHAR(3))", &["NULL"]),
            // Characters, not bytes; blanks are characters too.
            ("SELECT CAST('é中x' AS VARCHAR(2))", &["é中"]),
            ("SELECT CAST('a  b' AS VARCHAR(3)) || '.'", &["a  ."]),
            ("SELECT length(CAST('abcdef' AS VARCHAR(4)))", &["4"]),
            // The shortest of the lengths a value went through.
            (
                "SELECT CAST(CAST('abcdef' AS VARCHAR(3)) AS VARCHAR)",
                &["abc"],
            ),
            (
                "SELECT CAST(CAST('abcdef' AS VARCHAR(3)) AS VARCHAR(9))",
                &["abc"],
            ),
            (
                "SELECT CAST(CAST('abcdef' AS VARCHAR(9)) AS VARCHAR(2))",
                &["ab"],
            ),
            ("SELECT CAST('abcdef' AS VARCHAR(3)) = 'abc'", &["true"]),
            // No length, no cut.
            ("SELECT CAST('abcdef' AS VARCHAR)", &["abcdef"]),
            ("SELECT CAST('abcdef' AS TEXT)", &["abcdef"]),
            ("SELECT VARCHAR 'abcdef'", &["abcdef"]),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_char_literal_is_as_long_as_its_text() {
    let conn = Connection::open_in_memory().unwrap();
    check(
        &conn,
        &[
            ("SELECT CHAR 'ab'", &["ab"]),
            ("SELECT CHARACTER 'abc'", &["abc"]),
            ("SELECT length(CHAR 'ab')", &["2"]),
            ("SELECT CHAR 'é中' = 'é中'", &["true"]),
            ("SELECT CHAR 'ab' = 'ab', CHAR 'ab' = 'a'", &["true|false"]),
            (
                "SELECT x FROM (VALUES ('a'), ('ab'), ('abc')) AS t(x) WHERE x = CHAR 'ab'",
                &["ab"],
            ),
            // With a length, and in a cast, the length decides: one if it is
            // left out.
            ("SELECT CHAR(2) 'abc'", &["ab"]),
            ("SELECT CAST('abc' AS CHAR(2))", &["ab"]),
            ("SELECT CAST('abc' AS CHAR), 'abc'::char", &["a|a"]),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_column_is_cut_wherever_the_cast_stands() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    for t in ["m", "p"] {
        let cases: Vec<(String, &[&str])> = vec![
            (
                format!("SELECT id, CAST(s AS VARCHAR(3)) FROM {t} ORDER BY id"),
                &["1|abc", "2|abc", "3|é中x", "4|ab", "5|abc", "6|NULL"],
            ),
            (
                format!("SELECT id FROM {t} WHERE CAST(s AS VARCHAR(3)) = 'abc' ORDER BY id"),
                &["1", "2", "5"],
            ),
            (
                format!("SELECT id FROM {t} WHERE CAST(s AS VARCHAR(3)) <> 'abc' ORDER BY id"),
                &["3", "4"],
            ),
            (
                format!(
                    "SELECT id FROM {t} WHERE CAST(s AS VARCHAR(2)) IN ('é中', 'x') ORDER BY id"
                ),
                &["3"],
            ),
            (
                format!("SELECT id FROM {t} WHERE CAST(s AS VARCHAR(3)) LIKE '%c' ORDER BY id"),
                &["1", "2", "5"],
            ),
            (
                format!(
                    "SELECT CAST(s AS VARCHAR(3)) AS k, count(*) FROM {t} \
                     GROUP BY CAST(s AS VARCHAR(3)) ORDER BY k NULLS LAST"
                ),
                &["ab|1", "abc|3", "é中x|1", "NULL|1"],
            ),
            (
                format!("SELECT count(DISTINCT CAST(s AS VARCHAR(2))) FROM {t}"),
                &["2"],
            ),
            (
                format!("SELECT max(CAST(s AS VARCHAR(4))) FROM {t} WHERE id < 3"),
                &["abcd"],
            ),
            (
                format!(
                    "SELECT x.id, y.id FROM {t} x JOIN {t} y ON CAST(x.s AS VARCHAR(3)) = y.s \
                     ORDER BY 1, 2"
                ),
                &["1|2", "2|2", "4|4", "5|2"],
            ),
            (
                format!(
                    "SELECT k FROM (SELECT id, CAST(s AS VARCHAR(3)) AS k FROM {t}) AS u \
                     WHERE k = 'abc' AND id > 1 ORDER BY id"
                ),
                &["abc", "abc"],
            ),
        ];
        let cases: Vec<(&str, &[&str])> = cases.iter().map(|(q, e)| (q.as_str(), *e)).collect();
        check(&conn, &cases).await;
    }
}

/// The other type a table can hold its strings in.
#[tokio::test]
async fn large_strings_are_cut_too() {
    let conn = Connection::open_in_memory().unwrap();
    let values = vec![Some("abcdef"), None, Some("é中xyz"), Some("ab")];
    let large: ArrayRef = Arc::new(LargeStringArray::from(values));
    let batch = RecordBatch::try_from_iter_with_nullable([("l", large, true)]).unwrap();
    conn.register_batches("t", vec![batch]).await.unwrap();
    check(
        &conn,
        &[
            (
                "SELECT CAST(l AS VARCHAR(3)) FROM t",
                &["abc", "NULL", "é中x", "ab"],
            ),
            (
                "SELECT count(*) FROM t WHERE CAST(l AS VARCHAR(3)) = 'abc'",
                &["1"],
            ),
        ],
    )
    .await;
}

#[tokio::test]
async fn a_number_or_date_that_needs_more_characters_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    check(
        &conn,
        &[
            ("SELECT CAST(123 AS VARCHAR(3))", &["123"]),
            ("SELECT CAST(true AS VARCHAR(4))", &["true"]),
            (
                "SELECT CAST(DATE '2020-01-02' AS VARCHAR(10))",
                &["2020-01-02"],
            ),
            ("SELECT TRY_CAST(12345 AS VARCHAR(3))", &["NULL"]),
            ("SELECT TRY_CAST(DECIMAL '1.50' AS VARCHAR(3))", &["NULL"]),
            ("SELECT TRY(CAST(false AS VARCHAR(4)))", &["NULL"]),
            (
                "SELECT id, TRY_CAST(n AS VARCHAR(3)) FROM m ORDER BY id",
                &["1|7", "2|NULL", "3|-12", "4|123", "5|NULL", "6|0"],
            ),
            // Like any cast that can fail, only for the rows the conditions
            // before it leave.
            (
                "SELECT id FROM m WHERE n < 1000 AND CAST(n AS VARCHAR(3)) = '123'",
                &["4"],
            ),
            (
                "SELECT id FROM p WHERE n < 1000 AND CAST(n AS VARCHAR(3)) = '123'",
                &["4"],
            ),
            (
                "SELECT id, CAST(n AS VARCHAR(3)) FROM p WHERE id <> 2 ORDER BY id",
                &["1|7", "3|-12", "4|123", "5|NULL", "6|0"],
            ),
        ],
    )
    .await;
    let mut accepted = Vec::new();
    for sql in [
        "SELECT CAST(12345 AS VARCHAR(3))",
        "SELECT CAST(DATE '2020-01-02' AS VARCHAR(4))",
        "SELECT CAST(false AS VARCHAR(4))",
        "SELECT CAST(DECIMAL '1.50' AS VARCHAR(3))",
        "SELECT CAST(n AS VARCHAR(3)) FROM m",
        "SELECT CAST(d AS VARCHAR(4)) FROM p",
        "SELECT count(*) FROM p WHERE CAST(n AS VARCHAR(3)) = '123'",
    ] {
        match try_rows(&conn, sql).await {
            Err(e) if e.contains("varchar(3)") || e.contains("varchar(4)") => {}
            other => accepted.push(format!("{sql}: {other:?}")),
        }
    }
    assert!(accepted.is_empty(), "{}", accepted.join("\n"));
}

#[tokio::test]
async fn a_parameter_is_cut_too() {
    let conn = Connection::open_in_memory().unwrap();
    let cut = conn.prepare("SELECT CAST($1 AS VARCHAR(3)) = 'abc', length($1::varchar(2))");
    let result = cut.query(params!["abcdef"]).await.unwrap();
    let row: Vec<String> = (0..2)
        .map(|c| {
            arrow::util::display::array_value_to_string(result.batches()[0].column(c), 0).unwrap()
        })
        .collect();
    assert_eq!(row, ["true", "2"]);
}

/// The length of a column in `CREATE TABLE` is not enforced. An `INSERT` must
/// not lose characters without an error because of it.
#[tokio::test]
async fn an_insert_does_not_cut() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql("CREATE TABLE v (s VARCHAR(3))").await.unwrap();
    conn.sql("INSERT INTO v VALUES ('abcdef')").await.unwrap();
    conn.sql("CREATE TABLE w AS SELECT CAST(s AS VARCHAR(2)) AS s FROM v")
        .await
        .unwrap();
    conn.sql("INSERT INTO w SELECT s FROM v").await.unwrap();
    check(
        &conn,
        &[
            ("SELECT s FROM v", &["abcdef"]),
            ("SELECT s FROM w ORDER BY s", &["ab", "abcdef"]),
        ],
    )
    .await;
}
