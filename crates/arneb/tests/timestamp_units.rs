//! Timestamps in milliseconds, microseconds and nanoseconds side by side. A
//! Parquet file or a registered batch can hold any of them (pandas writes
//! nanoseconds), a `TIMESTAMP` literal is in microseconds. A comparison is
//! exact: digits below a microsecond count, and a date that a column's unit
//! cannot hold, like 9999-12-31 in nanoseconds, is just a later date.

use std::sync::Arc;

use arneb::{params, Connection, RecordBatch};
use arrow::array::{
    ArrayRef, Int32Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray,
};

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
async fn check(conn: &Connection, cases: &[(String, &[&str])]) {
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

/// 2020-01-03 06:00:00 in milliseconds.
const DAY3: i64 = 1_578_031_200_000;

/// The same four rows in each unit: 06:00:00, 06:00:00.123, NULL and
/// 1969-12-31 23:59:59. `ms`, `us` and `ns` are in memory, `pms`, `pus` and
/// `pns` in Parquet files.
async fn tables(dir: &std::path::Path) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    let ms = [Some(DAY3), Some(DAY3 + 123), None, Some(-1000)];
    let times = |factor: i64| ms.iter().map(|v| v.map(|v| v * factor)).collect::<Vec<_>>();
    let columns: [(&str, ArrayRef); 3] = [
        ("ms", Arc::new(TimestampMillisecondArray::from(times(1)))),
        ("us", Arc::new(TimestampMicrosecondArray::from(times(1000)))),
        (
            "ns",
            Arc::new(TimestampNanosecondArray::from(times(1_000_000))),
        ),
    ];
    for (unit, ts) in columns {
        let id: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let batch = RecordBatch::try_from_iter_with_nullable([("id", id, false), ("ts", ts, true)])
            .unwrap();
        conn.register_batches(unit, vec![batch]).await.unwrap();
        let file = dir.join(format!("{unit}.parquet")).display().to_string();
        conn.sql(&format!("COPY {unit} TO '{file}'")).await.unwrap();
        conn.register_parquet(&format!("p{unit}"), &file)
            .await
            .unwrap();
    }
    conn
}

const TABLES: [&str; 6] = ["ms", "us", "ns", "pms", "pus", "pns"];

#[tokio::test]
async fn a_column_of_any_unit_compares_with_a_literal() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    let conditions: [(&str, &[&str]); 21] = [
        ("ts = TIMESTAMP '2020-01-03 06:00:00'", &["1"]),
        ("TIMESTAMP '2020-01-03 06:00:00' = ts", &["1"]),
        ("ts = TIMESTAMP '2020-01-03 06:00:00.123'", &["2"]),
        ("ts <> TIMESTAMP '2020-01-03 06:00:00'", &["2", "4"]),
        ("ts > TIMESTAMP '2020-01-03 06:00:00'", &["2"]),
        ("ts >= TIMESTAMP '2020-01-03 06:00:00.123'", &["2"]),
        ("ts < TIMESTAMP '1970-01-01 00:00:00'", &["4"]),
        // A digit that milliseconds do not have.
        ("ts > TIMESTAMP '2020-01-03 06:00:00.122999'", &["2"]),
        ("ts < TIMESTAMP '2020-01-03 06:00:00.000001'", &["1", "4"]),
        ("ts = TIMESTAMP '2020-01-03 06:00:00.123001'", &[]),
        (
            "ts IN (TIMESTAMP '2020-01-03 06:00:00.123', TIMESTAMP '2021-01-01 00:00:00')",
            &["2"],
        ),
        (
            "ts NOT IN (TIMESTAMP '2020-01-03 06:00:00.123', TIMESTAMP '2021-01-01 00:00:00')",
            &["1", "4"],
        ),
        (
            "ts BETWEEN TIMESTAMP '2020-01-01 00:00:00' AND TIMESTAMP '2020-01-03 06:00:00'",
            &["1"],
        ),
        (
            "ts + INTERVAL '1' DAY > TIMESTAMP '2020-01-04 06:00:00'",
            &["2"],
        ),
        (
            "date_trunc('day', ts) = TIMESTAMP '2020-01-03 00:00:00'",
            &["1", "2"],
        ),
        (
            "coalesce(ts, TIMESTAMP '2020-01-03 06:00:00') = TIMESTAMP '2020-01-03 06:00:00'",
            &["1", "3"],
        ),
        (
            "nullif(ts, TIMESTAMP '2020-01-03 06:00:00') IS NULL",
            &["1", "3"],
        ),
        (
            "greatest(ts, TIMESTAMP '2020-01-03 06:00:00') = ts",
            &["1", "2"],
        ),
        // These worked before.
        ("ts >= DATE '2020-01-01'", &["1", "2"]),
        ("ts > '2020-01-03 06:00:00'", &["2"]),
        ("CAST(ts AS DATE) = DATE '2020-01-03'", &["1", "2"]),
    ];
    let mut cases = Vec::new();
    for t in TABLES {
        for (condition, expected) in conditions {
            cases.push((
                format!("SELECT id FROM {t} WHERE {condition} ORDER BY id"),
                expected,
            ));
        }
    }
    check(&conn, &cases).await;
}

/// Dates that nanoseconds in 64 bits cannot hold (outside 1677 to 2262).
#[tokio::test]
async fn a_far_date_is_not_a_wrong_date() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    let conditions: [(&str, &[&str]); 12] = [
        ("ts < TIMESTAMP '9999-12-31 23:59:59'", &["1", "2", "4"]),
        ("ts <= TIMESTAMP '9999-12-31 23:59:59'", &["1", "2", "4"]),
        ("ts <> TIMESTAMP '9999-12-31 23:59:59'", &["1", "2", "4"]),
        ("ts = TIMESTAMP '9999-12-31 23:59:59'", &[]),
        ("ts >= TIMESTAMP '9999-12-31 23:59:59'", &[]),
        ("ts > TIMESTAMP '0001-01-01 00:00:00'", &["1", "2", "4"]),
        ("ts < TIMESTAMP '0001-01-01 00:00:00'", &[]),
        (
            "ts BETWEEN TIMESTAMP '0001-01-01 00:00:00' AND TIMESTAMP '9999-12-31 00:00:00'",
            &["1", "2", "4"],
        ),
        (
            "ts IN (TIMESTAMP '9999-12-31 00:00:00', TIMESTAMP '2020-01-03 06:00:00')",
            &["1"],
        ),
        (
            "ts NOT IN (TIMESTAMP '9999-12-31 00:00:00', TIMESTAMP '2020-01-03 06:00:00')",
            &["2", "4"],
        ),
        // NULL compared with a far date stays NULL.
        ("(ts < TIMESTAMP '9999-12-31 00:00:00') IS NULL", &["3"]),
        (
            "NOT (ts = TIMESTAMP '9999-12-31 00:00:00')",
            &["1", "2", "4"],
        ),
    ];
    let mut cases = Vec::new();
    for t in TABLES {
        for (condition, expected) in conditions {
            cases.push((
                format!("SELECT id FROM {t} WHERE {condition} ORDER BY id"),
                expected,
            ));
        }
    }
    check(&conn, &cases).await;

    // Next to a column that holds such dates: the right rows or an error.
    conn.sql(
        "CREATE TABLE far AS SELECT * FROM (VALUES (1, TIMESTAMP '9999-12-31 00:00:00'), \
         (2, TIMESTAMP '2020-01-03 06:00:00'), (3, TIMESTAMP '1816-03-30 05:56:08.066277')) \
         AS t(id, ts)",
    )
    .await
    .unwrap();
    let mut wrong = Vec::new();
    for t in TABLES {
        for (sql, expected) in [
            (
                format!("SELECT {t}.id, far.id FROM {t} JOIN far ON {t}.ts = far.ts"),
                vec!["1|2"],
            ),
            (
                format!("SELECT {t}.id FROM {t}, far WHERE {t}.ts > far.ts AND far.id = 1"),
                vec![],
            ),
            (
                format!("SELECT max(ts) FROM (SELECT ts FROM {t} UNION ALL SELECT ts FROM far) u"),
                vec!["9999-12-31T00:00:00"],
            ),
            (
                format!(
                    "SELECT coalesce(ts, TIMESTAMP '9999-12-31 00:00:00') FROM {t} WHERE id = 3"
                ),
                vec!["9999-12-31T00:00:00"],
            ),
        ] {
            if let Ok(rows) = try_rows(&conn, &sql).await {
                if rows != expected {
                    wrong.push(format!("{sql}\n   {rows:?}, expected {expected:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn columns_of_different_units_work_together() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    let mut cases: Vec<(String, &[&str])> = Vec::new();
    for a in TABLES {
        for b in TABLES {
            cases.extend([
                (
                    format!("SELECT a.id, b.id FROM {a} a JOIN {b} b ON a.ts = b.ts ORDER BY 1"),
                    &["1|1", "2|2", "4|4"][..],
                ),
                (
                    format!("SELECT a.id, b.id FROM {a} a JOIN {b} b ON a.ts < b.ts ORDER BY 1, 2"),
                    &["1|2", "4|1", "4|2"],
                ),
                (
                    format!("SELECT id FROM {a} WHERE ts IN (SELECT ts FROM {b}) ORDER BY id"),
                    &["1", "2", "4"],
                ),
                (
                    format!("SELECT id FROM {a} WHERE ts = (SELECT max(ts) FROM {b})"),
                    &["2"],
                ),
                (
                    format!(
                        "SELECT count(*), count(DISTINCT ts) FROM \
                         (SELECT ts FROM {a} UNION ALL SELECT ts FROM {b}) AS u"
                    ),
                    &["8|3"],
                ),
                (
                    format!(
                        "SELECT count(*) FROM (SELECT ts FROM {a} EXCEPT SELECT ts FROM {b}) AS u"
                    ),
                    &["0"],
                ),
                (
                    format!(
                        "SELECT a.id FROM {a} a JOIN {b} b ON a.id = b.id \
                         WHERE CASE WHEN a.id < 2 THEN a.ts ELSE b.ts END = a.ts ORDER BY 1"
                    ),
                    &["1", "2", "4"],
                ),
            ]);
        }
    }
    check(&conn, &cases).await;
}

/// A literal with a time zone is a moment. A column without one reads as UTC,
/// the time zone of the session. `z` tables hold the rows of the others as
/// moments.
#[tokio::test]
async fn a_literal_with_a_time_zone_compares_with_any_unit() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    let ms = [Some(DAY3), Some(DAY3 + 123), None, Some(-1000)];
    let times = |factor: i64| ms.iter().map(|v| v.map(|v| v * factor)).collect::<Vec<_>>();
    let columns: [(&str, ArrayRef); 4] = [
        (
            "zms",
            Arc::new(TimestampMillisecondArray::from(times(1)).with_timezone("UTC")),
        ),
        (
            "zus",
            Arc::new(TimestampMicrosecondArray::from(times(1000)).with_timezone("UTC")),
        ),
        (
            "zns",
            Arc::new(TimestampNanosecondArray::from(times(1_000_000)).with_timezone("UTC")),
        ),
        (
            "taipei",
            Arc::new(TimestampNanosecondArray::from(times(1_000_000)).with_timezone("+08:00")),
        ),
    ];
    let mut names = TABLES.map(String::from).to_vec();
    for (name, ts) in columns {
        let id: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let batch = RecordBatch::try_from_iter_with_nullable([("id", id, false), ("ts", ts, true)])
            .unwrap();
        conn.register_batches(name, vec![batch]).await.unwrap();
        names.push(name.to_string());
    }
    let conditions: [(&str, &[&str]); 19] = [
        // Dates that nanoseconds in 64 bits cannot hold.
        ("ts < TIMESTAMP '9999-12-31 23:59:59 UTC'", &["1", "2", "4"]),
        ("TIMESTAMP '9999-12-31 23:59:59 UTC' > ts", &["1", "2", "4"]),
        ("ts < TIMESTAMP '9999-12-31 23:59:59 +08:00'", &["1", "2", "4"]),
        ("ts >= TIMESTAMP '9999-12-31 23:59:59 UTC'", &[]),
        ("ts = TIMESTAMP '9999-12-31 23:59:59 UTC'", &[]),
        ("ts <> TIMESTAMP '9999-12-31 23:59:59 UTC'", &["1", "2", "4"]),
        ("ts < TIMESTAMP '0001-01-01 00:00:00 UTC'", &[]),
        (
            "ts BETWEEN TIMESTAMP '0001-01-01 00:00:00 UTC' AND TIMESTAMP '9999-12-31 00:00:00 UTC'",
            &["1", "2", "4"],
        ),
        (
            "ts IN (TIMESTAMP '9999-12-31 00:00:00 UTC', TIMESTAMP '2020-01-03 06:00:00 UTC')",
            &["1"],
        ),
        (
            "ts NOT IN (TIMESTAMP '9999-12-31 00:00:00 UTC', TIMESTAMP '2020-01-03 06:00:00 UTC')",
            &["2", "4"],
        ),
        (
            "(ts < TIMESTAMP '9999-12-31 00:00:00 UTC') IS NULL",
            &["3"],
        ),
        ("ts < TIMESTAMP '9999-12-31 23:59:59'", &["1", "2", "4"]),
        // The same moment, written in two time zones.
        ("ts = TIMESTAMP '2020-01-03 06:00:00 UTC'", &["1"]),
        ("ts = TIMESTAMP '2020-01-03 14:00:00 +08:00'", &["1"]),
        ("ts > TIMESTAMP '2020-01-03 14:00:00 +08:00'", &["2"]),
        // A digit that milliseconds do not have.
        ("ts > TIMESTAMP '2020-01-03 06:00:00.122999 UTC'", &["2"]),
        ("ts = TIMESTAMP '2020-01-03 06:00:00.123001 UTC'", &[]),
        (
            "ts <= TIMESTAMP '2020-01-03 06:00:00.000001 UTC'",
            &["1", "4"],
        ),
        ("ts >= TIMESTAMP '2020-01-03 06:00:00.123 UTC'", &["2"]),
    ];
    let mut cases = Vec::new();
    for t in &names {
        for (condition, expected) in conditions {
            cases.push((
                format!("SELECT id FROM {t} WHERE {condition} ORDER BY id"),
                expected,
            ));
        }
    }
    check(&conn, &cases).await;

    // The column stays a plain column that a scan can filter on.
    for t in TABLES {
        let plan = try_rows(
            &conn,
            &format!("EXPLAIN SELECT id FROM {t} WHERE ts < TIMESTAMP '2020-01-03 06:00:00 UTC'"),
        )
        .await
        .unwrap()
        .join("\n");
        assert!(!plan.contains("CAST"), "{plan}");
    }
}

/// Digits below a microsecond are neither lost nor ignored.
#[tokio::test]
async fn nanoseconds_count() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    let id: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let base = (DAY3 + 123) * 1_000_000;
    let ts: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
        base,
        base + 1,
        // Before 1970, one nanosecond after the whole second.
        -999_999_999,
    ]));
    let batch = RecordBatch::try_from_iter([("id", id), ("ts", ts)]).unwrap();
    conn.register_batches("n", vec![batch]).await.unwrap();
    let file = dir.path().join("n.parquet").display().to_string();
    conn.sql(&format!("COPY n TO '{file}'")).await.unwrap();
    conn.register_parquet("pn", &file).await.unwrap();
    let mut cases: Vec<(String, &[&str])> = Vec::new();
    for t in ["n", "pn"] {
        for (condition, expected) in [
            ("ts = TIMESTAMP '2020-01-03 06:00:00.123'", &["1"][..]),
            ("ts > TIMESTAMP '2020-01-03 06:00:00.123'", &["2"]),
            ("ts <= TIMESTAMP '2020-01-03 06:00:00.123'", &["1", "3"]),
            ("ts IN (TIMESTAMP '2020-01-03 06:00:00.123')", &["1"]),
            ("ts > TIMESTAMP '1969-12-31 23:59:59'", &["1", "2", "3"]),
            ("ts = TIMESTAMP '1969-12-31 23:59:59'", &[]),
            ("ts IN (SELECT ts FROM us)", &["1"]),
            ("ts IN (SELECT ts FROM pms)", &["1"]),
        ] {
            cases.push((
                format!("SELECT id FROM {t} WHERE {condition} ORDER BY id"),
                expected,
            ));
        }
        cases.push((
            format!("SELECT coalesce(ts, TIMESTAMP '2020-01-01 00:00:00') FROM {t} WHERE id = 2"),
            &["2020-01-03T06:00:00.123000001"],
        ));
        cases.push((
            format!("SELECT count(DISTINCT ts) FROM (SELECT ts FROM {t} UNION ALL SELECT ts FROM us) AS u"),
            &["5"],
        ));
    }
    check(&conn, &cases).await;
}

#[tokio::test]
async fn a_parameter_compares_with_any_unit() {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    for t in TABLES {
        let query = conn.prepare(&format!(
            "SELECT count(*) FROM {t} WHERE ts >= CAST($1 AS TIMESTAMP)"
        ));
        let result = query
            .query(params!["2020-01-03 06:00:00.123"])
            .await
            .unwrap_or_else(|e| panic!("{t}: {e}"));
        let count =
            arrow::util::display::array_value_to_string(result.batches()[0].column(0), 0).unwrap();
        assert_eq!(count, "1", "{t}");
    }
}
