//! `VARBINARY` columns as keys and operands (#708): comparisons, `IN`, joins,
//! `MIN` / `MAX`, and `X'...'` literals.

use std::sync::Arc;

use arneb::Connection;
use arrow::array::{Array, ArrayRef, BinaryArray, Int32Array, RecordBatch};

/// `t(id, k, g)`, `g` being `id % 2`. The bytes are not all UTF-8, one value is a prefix of another,
/// and `ff` sorts last only when bytes compare as unsigned.
async fn connection() -> Connection {
    let k: Vec<Option<&[u8]>> = vec![
        Some(b"ab"),
        Some(b"aa"),
        None,
        Some(b"\x00\xff"),
        Some(b"ab"),
        Some(b""),
        Some(b"\xff"),
        Some(b"a"),
    ];
    let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..8));
    let k: ArrayRef = Arc::new(BinaryArray::from(k));
    let g: ArrayRef = Arc::new(Int32Array::from_iter_values((0..8).map(|id| id % 2)));
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("id", ids, true),
        ("k", k, true),
        ("g", g, true),
    ]);
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("t", vec![batch.unwrap()])
        .await
        .unwrap();
    conn
}

/// The rows of `sql`, their columns joined with `|` and the rows with a space.
async fn rows(conn: &Connection, sql: &str) -> Result<String, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for batch in result.batches() {
        for i in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| match c.is_null(i) {
                    true => "NULL".to_string(),
                    false => arrow::util::display::array_value_to_string(c, i).unwrap(),
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    Ok(out.join(" "))
}

#[tokio::test]
async fn varbinary_compares_joins_and_aggregates_by_its_bytes() {
    let conn = connection().await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        // Comparisons and IN lists.
        ("SELECT id FROM t WHERE k = X'6162' ORDER BY id", "0 4"),
        (
            "SELECT id FROM t WHERE k <> X'6162' ORDER BY id",
            "1 3 5 6 7",
        ),
        ("SELECT id FROM t WHERE k < X'6162' ORDER BY id", "1 3 5 7"),
        ("SELECT id FROM t WHERE k >= X'6162' ORDER BY id", "0 4 6"),
        (
            "SELECT id FROM t WHERE k BETWEEN X'61' AND X'6162' ORDER BY id",
            "0 1 4 7",
        ),
        (
            "SELECT id FROM t WHERE k IN (X'6162', X'FF') ORDER BY id",
            "0 4 6",
        ),
        (
            "SELECT id FROM t WHERE k NOT IN (X'6162', X'ff') ORDER BY id",
            "1 3 5 7",
        ),
        ("SELECT id FROM t WHERE k NOT IN (X'6162', NULL)", ""),
        (
            "SELECT id FROM t WHERE k = CAST('ab' AS VARBINARY) ORDER BY id",
            "0 4",
        ),
        (
            "SELECT id FROM t WHERE coalesce(k, X'61') = X'61' ORDER BY id",
            "2 7",
        ),
        // Hash joins: inner, outer with a residual, and on two keys.
        (
            "SELECT a.id, b.id FROM t a JOIN t b ON a.k = b.k ORDER BY 1, 2",
            "0|0 0|4 1|1 3|3 4|0 4|4 5|5 6|6 7|7",
        ),
        (
            "SELECT a.id, b.id FROM t a LEFT JOIN t b ON a.k = b.k AND b.id > 3 ORDER BY 1, 2",
            "0|4 1|NULL 2|NULL 3|NULL 4|4 5|5 6|6 7|7",
        ),
        (
            "SELECT count(*) FROM t a JOIN t b ON a.k = b.k AND a.id = b.id",
            "7",
        ),
        // Semi and anti joins; a NULL in the subquery leaves NOT IN no rows.
        (
            "SELECT id FROM t WHERE k IN (SELECT k FROM t WHERE id IN (0, 3)) ORDER BY id",
            "0 3 4",
        ),
        (
            "SELECT id FROM t WHERE k NOT IN (SELECT k FROM t WHERE id IN (0, 3)) ORDER BY id",
            "1 5 6 7",
        ),
        (
            "SELECT id FROM t WHERE k NOT IN (SELECT k FROM t WHERE id < 3)",
            "",
        ),
        // `<>` between the sides, on VARBINARY and on another column.
        (
            "SELECT id FROM t a WHERE EXISTS \
             (SELECT 1 FROM t b WHERE a.k = b.k AND a.id <> b.id) ORDER BY id",
            "0 4",
        ),
        (
            "SELECT id FROM t a WHERE EXISTS \
             (SELECT 1 FROM t b WHERE a.g = b.g AND a.k <> b.k) ORDER BY id",
            "0 1 3 4 5 6 7",
        ),
        // Aggregates.
        ("SELECT min(k), max(k), count(DISTINCT k) FROM t", "|ff|6"),
        (
            "SELECT id % 2, max(k) FROM t GROUP BY 1 ORDER BY 1",
            "0|ff 1|6161",
        ),
        ("SELECT id FROM t WHERE k = (SELECT max(k) FROM t)", "6"),
        ("SELECT max_by(id, k), min_by(k, id) FROM t", "6|6162"),
        // Literals.
        ("SELECT X'65 68', x''", "6568|"),
    ] {
        let got = rows(&conn, sql).await;
        if got.as_deref() != Ok(expected) {
            wrong.push(format!("{sql}\n   {got:?}, expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A malformed literal is refused as in Trino, and one shows its bytes where a
/// plan names it.
#[tokio::test]
async fn varbinary_literals_are_checked_and_shown() {
    let conn = connection().await;
    let error = rows(&conn, "SELECT X'616'").await.unwrap_err();
    assert!(error.contains("even number of digits"), "{error}");
    let error = rows(&conn, "SELECT X'6g'").await.unwrap_err();
    assert!(error.contains("hexadecimal"), "{error}");
    let plan = rows(&conn, "EXPLAIN SELECT id FROM t WHERE k = X'00FF'").await;
    assert!(plan.as_ref().unwrap().contains("k = X'00ff'"), "{plan:?}");
}

/// `::bytea` reads PostgreSQL's text form of the bytes; `VARBINARY` takes the
/// bytes of the text, as in Trino.
#[tokio::test]
async fn a_cast_to_bytea_reads_its_text_as_postgresql_does() {
    let conn = connection().await;
    let same = rows(
        &conn,
        r"SELECT '\x6162'::bytea = X'6162', CAST('a\\\000' AS BYTEA) = X'615c00',
                 '\x6162'::varbinary = X'6162', NULL::bytea IS NULL",
    )
    .await
    .unwrap();
    let expected = rows(&conn, "SELECT true, true, false, true").await.unwrap();
    assert_eq!(same, expected);

    let same = rows(
        &conn,
        r#"SELECT ('{"\\x6162",NULL,b}'::bytea[])[1] = X'6162',
                  ('{"\\x6162",NULL,b}'::bytea[])[2] IS NULL,
                  X'62' = ANY ('{"\\x6162",NULL,b}'::bytea[]),
                  X'6162' = ANY (ARRAY['\x6162', X'63']::bytea[]),
                  cardinality('{}'::bytea[]) = 0, NULL::bytea[] IS NULL,
                  ('{NULL}'::bytea[])[1] IS NULL"#,
    )
    .await
    .unwrap();
    let expected = rows(&conn, "SELECT true, true, true, true, true, true, true").await;
    assert_eq!(same, expected.unwrap());
    let error = rows(&conn, r"SELECT '\x616'::bytea").await.unwrap_err();
    assert!(
        error.contains("invalid input syntax for type bytea"),
        "{error}"
    );
    let error = rows(&conn, "SELECT k::bytea FROM t").await.unwrap_err();
    assert!(error.contains("use VARBINARY"), "{error}");

    let found = conn.prepare("SELECT 1 WHERE $1 = X'00ff'");
    let result = found.query(arneb::params![vec![0u8, 255]]).await.unwrap();
    assert_eq!(result.num_rows(), 1);
}

/// `||`, `length`, `substring`, `reverse`, `lpad` and `rpad` work on bytes.
/// The expected values are those of Trino 484.
#[tokio::test]
async fn string_functions_work_on_the_bytes() {
    let conn = connection().await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("SELECT X'ff' || X'fe'", "fffe"),
        ("SELECT concat(X'ff', X'fe', X'61')", "fffe61"),
        ("SELECT X'ff' || CAST(NULL AS varbinary)", "NULL"),
        (
            "SELECT length(X'ff61'), length(X'c3a9'), length(X'')",
            "2|2|0",
        ),
        (
            "SELECT substr(X'ff6162', 2), substr(X'ff6162', 1, 2)",
            "6162|ff61",
        ),
        (
            "SELECT substr(X'ff6162', -2), substr(X'ff6162', -2, 1)",
            "6162|61",
        ),
        (
            "SELECT substr(X'ff61', 0), substr(X'ff61', 3), substr(X'ff61', -3)",
            "||",
        ),
        (
            "SELECT substr(X'ff61', 2, 0), substr(X'ff61', 2, -1), substr(X'ff61', 2, 9)",
            "||61",
        ),
        ("SELECT reverse(X'ff6162')", "6261ff"),
        (
            "SELECT lpad(X'ff', 3, X'6162'), rpad(X'ff', 4, X'6162')",
            "6162ff|ff616261",
        ),
        (
            "SELECT rpad(X'ff6162', 1, X'61'), lpad(X'ff', 0, X'61')",
            "ff|",
        ),
        // Columns, and the result as a key.
        (
            "SELECT id, length(k), k || k, reverse(k) FROM t WHERE id IN (1, 2, 3, 5) ORDER BY id",
            "1|2|61616161|6161 2|NULL|NULL|NULL 3|2|00ff00ff|ff00 5|0||",
        ),
        ("SELECT id FROM t WHERE k || X'ff' = X'ffff'", "6"),
        (
            "SELECT substr(k, 1, 1), count(*) FROM t GROUP BY 1 ORDER BY 1",
            "|1 00|1 61|4 ff|1 NULL|1",
        ),
        // Text, where a function has no VARBINARY form or an operand is text.
        ("SELECT upper(X'6162'), X'61' || 'b'", "AB|ab"),
    ] {
        let got = rows(&conn, sql).await;
        if got.as_deref() != Ok(expected) {
            wrong.push(format!("{sql}\n   {got:?}, expected {expected:?}"));
        }
    }
    // Bytes that are not text are an error there, not a NULL.
    for sql in [
        "SELECT upper(k) FROM t",
        "SELECT k || 'b' FROM t",
        "SELECT strpos(k, 'a') FROM t",
        "SELECT lpad(k, -1, X'61') FROM t",
        "SELECT rpad(k, 3, X'') FROM t",
    ] {
        if let Ok(got) = rows(&conn, sql).await {
            wrong.push(format!("{sql}\n   {got:?}, expected an error"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Expected values are Trino 484's.
#[tokio::test]
async fn varbinary_converts_to_and_from_text() {
    let conn = connection().await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("SELECT to_hex(X'ff00ab'), to_hex(X''), to_hex(NULL)", "FF00AB||NULL"),
        ("SELECT from_hex('ff00AB'), from_hex(X'6666'), from_hex('')", "ff00ab|ff|"),
        (
            "SELECT to_base64(X'ff00ab'), to_base64(X'ff'), to_base64(X'')",
            "/wCr|/w==|",
        ),
        // The padding may be left out.
        (
            "SELECT from_base64('/wCr'), from_base64('/w=='), from_base64('/w'), from_base64('/x==')",
            "ff00ab|ff|ff|ff",
        ),
        (
            "SELECT to_utf8('é'), to_utf8(CAST('a' AS char(3))), to_utf8(NULL)",
            "c3a9|612020|NULL",
        ),
        // One U+FFFD for a sequence, whole or cut: a stray byte, a cut
        // sequence, an encoded surrogate, an overlong NUL, five bytes.
        ("SELECT from_utf8(X'c3a9'), from_utf8(X'61ff62')", "é|a\u{fffd}b"),
        ("SELECT from_utf8(X'f0908061')", "\u{fffd}a"),
        (
            "SELECT from_utf8(X'eda080'), from_utf8(X'c080'), from_utf8(X'f880808080')",
            "\u{fffd}|\u{fffd}|\u{fffd}",
        ),
        ("SELECT TRY(from_hex('zz'))", "NULL"),
        (
            "SELECT to_hex(k), count(*) FROM t WHERE id < 5 GROUP BY 1 ORDER BY 1",
            "00FF|1 6161|1 6162|2 NULL|1",
        ),
        ("SELECT id FROM t WHERE k = from_hex('ff')", "6"),
    ] {
        let got = rows(&conn, sql).await;
        if got.as_deref() != Ok(expected) {
            wrong.push(format!("{sql}\n   {got:?}, expected {expected:?}"));
        }
    }
    for sql in [
        "SELECT to_hex('abc')",
        "SELECT to_base64(5)",
        "SELECT from_utf8('abc')",
        "SELECT from_hex(5)",
        "SELECT from_hex('fff')",
        "SELECT from_hex('zz')",
        "SELECT from_base64('a')",
        "SELECT from_base64('/w=')",
        "SELECT from_base64('_w==')",
        "SELECT typeof()",
    ] {
        if let Ok(got) = rows(&conn, sql).await {
            wrong.push(format!("{sql}\n   {got}, expected an error"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn typeof_names_the_type_without_reading_the_value() {
    let conn = connection().await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        (
            "SELECT typeof(k), typeof(id), typeof(k || k) FROM t LIMIT 1",
            "varbinary|integer|varbinary",
        ),
        (
            "SELECT typeof(CAST(1.5 AS decimal(5,2)) * 1.5), typeof(CAST('a' AS char(3)))",
            "decimal(7,3)|char(3)",
        ),
        (
            "SELECT typeof(ARRAY[id]), typeof(json_parse('1')), typeof(NULL) FROM t LIMIT 1",
            "array(integer)|json|unknown",
        ),
        ("SELECT typeof(id / 0) FROM t LIMIT 1", "bigint"),
        // With aggregates, windows, keys and subqueries.
        (
            "SELECT typeof(sum(id)), typeof(avg(id)) FROM t",
            "bigint|double",
        ),
        (
            "SELECT typeof(k), count(*) FROM t GROUP BY typeof(k)",
            "varbinary|8",
        ),
        ("SELECT count(*) FROM t WHERE typeof(k) = 'varbinary'", "8"),
        (
            "SELECT typeof(rank() OVER (ORDER BY id)) FROM t LIMIT 1",
            "bigint",
        ),
        ("SELECT typeof((SELECT max(k) FROM t))", "varbinary"),
    ] {
        let got = rows(&conn, sql).await;
        if got.as_deref() != Ok(expected) {
            wrong.push(format!("{sql}\n   {got:?}, expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
