//! `IS [NOT] DISTINCT FROM`, a comparison that is never NULL. The expected
//! values are what Trino 484 returns.

use arneb::Connection;
use arrow::array::{Array, AsArray};
use arrow::datatypes::Int64Type;

/// Conditions, and whether they hold. `NOT DISTINCT` of the same operands is
/// checked to be the opposite.
#[tokio::test]
async fn two_values() {
    let conn = Connection::open_in_memory().unwrap();
    let cases = [
        ("1", "1", false),
        ("1", "2", true),
        ("1", "NULL", true),
        ("NULL", "1", true),
        ("NULL", "NULL", false),
        ("CAST(NULL AS integer)", "CAST(NULL AS bigint)", false),
        ("CAST(NULL AS integer)", "0", true),
        // The operands take a common type, as those of `=`.
        ("1", "1.0", false),
        ("CAST(1.5 AS real)", "1.5e0", false),
        (
            "DATE '2024-01-01'",
            "TIMESTAMP '2024-01-01 00:00:00'",
            false,
        ),
        (
            "TIMESTAMP '2024-01-01 00:00:00.123456789'",
            "TIMESTAMP '2024-01-01 00:00:00.123'",
            true,
        ),
        ("'a'", "'a '", true),
        ("true", "false", true),
        // Unlike with `=`, NaN is NaN.
        ("nan()", "nan()", false),
        ("nan()", "1e0", true),
        ("-0e0", "0e0", false),
        ("ARRAY[1, NULL]", "ARRAY[1, NULL]", false),
        ("ARRAY[1, 2]", "ARRAY[1, NULL]", true),
        ("ARRAY[-0e0, nan()]", "ARRAY[0e0, nan()]", false),
        (
            r#"json_parse('{"a": 1, "b": 2}')"#,
            r#"json_parse('{"b": 2, "a": 1.0}')"#,
            false,
        ),
        // It binds tighter than AND and looser than `+`.
        ("1", "1 + 1", true),
        ("1", "1 AND false", false),
    ];
    let mut wrong = Vec::new();
    for (left, right, distinct) in cases {
        for (operator, expected) in [
            ("IS DISTINCT FROM", distinct),
            ("IS NOT DISTINCT FROM", !distinct && !right.contains("AND")),
        ] {
            let sql = format!("SELECT {left} {operator} {right}");
            match conn.sql(&sql).await {
                Ok(result) => {
                    let batch = &result.batches()[0];
                    let column = batch.column(0).as_boolean();
                    if column.is_null(0) || column.value(0) != expected {
                        wrong.push(format!("{sql}: {column:?}"));
                    }
                }
                Err(e) => wrong.push(format!("{sql}: {e}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// In filters, joins, aggregates and next to subqueries.
#[tokio::test]
async fn in_queries() {
    let conn = Connection::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE a AS SELECT * FROM (VALUES (1), (NULL), (2)) t(x)",
        "CREATE TABLE b AS SELECT * FROM (VALUES (1), (NULL), (3)) t(y)",
    ] {
        conn.sql(sql).await.unwrap();
    }
    let cases = [
        ("FROM a WHERE x IS DISTINCT FROM 1", 2),
        ("FROM a WHERE x IS NOT DISTINCT FROM 1", 1),
        ("FROM a WHERE x IS NOT DISTINCT FROM NULL", 1),
        (
            "FROM a WHERE x IS NOT DISTINCT FROM (SELECT y FROM b WHERE y IS NULL)",
            1,
        ),
        ("FROM a JOIN b ON x IS NOT DISTINCT FROM y", 2),
        ("FROM a JOIN b ON x IS DISTINCT FROM y", 7),
        ("FROM a LEFT JOIN b ON x IS NOT DISTINCT FROM y", 3),
        ("FROM a RIGHT JOIN b ON x IS NOT DISTINCT FROM y", 3),
        ("FROM a FULL JOIN b ON x IS NOT DISTINCT FROM y", 4),
        // The filter keeps the rows of `a` without a match, so the outer
        // join must stay one.
        ("FROM a LEFT JOIN b ON x = y WHERE y IS DISTINCT FROM 1", 2),
        (
            "FROM a LEFT JOIN b ON x = y WHERE y IS NOT DISTINCT FROM x",
            2,
        ),
    ];
    let mut wrong = Vec::new();
    for (rest, expected) in cases {
        let sql = format!("SELECT count(*) {rest}");
        match conn.sql(&sql).await {
            Ok(result) => {
                let count = result.batches()[0]
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .value(0);
                if count != expected {
                    wrong.push(format!("{sql}: {count}, expected {expected}"));
                }
            }
            Err(e) => wrong.push(format!("{sql}: {e}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Operands without a common type are refused, as with `=`.
#[tokio::test]
async fn a_type_mismatch_is_an_error() {
    let conn = Connection::open_in_memory().unwrap();
    for sql in [
        "SELECT true IS DISTINCT FROM 1",
        "SELECT DATE '2024-01-01' IS NOT DISTINCT FROM 1",
    ] {
        assert!(conn.sql(sql).await.is_err(), "{sql}");
    }
}

/// Without an alias a column is named after the operator, not after the
/// function it is planned as.
#[tokio::test]
async fn column_names() {
    let conn = Connection::open_in_memory().unwrap();
    for condition in ["x IS DISTINCT FROM 1", "x IS NOT DISTINCT FROM 1"] {
        let result = conn
            .sql(&format!("SELECT {condition} FROM (VALUES (1)) t(x)"))
            .await
            .unwrap();
        assert_eq!(result.schema().field(0).name(), condition);
    }
}
