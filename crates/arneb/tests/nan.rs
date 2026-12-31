//! NaN is not equal to, less than or greater than any value, itself
//! included, in conditions and join keys. The same rows are checked as
//! `DOUBLE` and `REAL`, in memory and in a Parquet file, where the scan
//! filters too. The expected rows are what Trino 484 returns, except for
//! `NOT IN (SELECT ...)`: see `joins`.

use std::sync::Arc;

use arneb::{Connection, OpenOptions, RecordBatch};
use arrow::array::{Array, ArrayRef, AsArray, Float32Array, Float64Array, Int64Array};
use arrow::datatypes::Int64Type;

/// The single BIGINT column of a result.
async fn ids(conn: &Connection, sql: &str) -> Result<Vec<i64>, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    Ok(result
        .batches()
        .iter()
        .flat_map(|b| {
            let column = b.column(0).as_primitive::<Int64Type>();
            assert_eq!(column.null_count(), 0);
            column.values().to_vec()
        })
        .collect())
}

/// `(id, d)`: 1 is NaN, 2 is 1.0, 3 is 1.0, 4 is NaN with its sign bit set
/// and 5 is NULL. `d64` and `d32` are in memory, `p64` and `p32` in files.
async fn tables(dir: &std::path::Path) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    let values = [Some(f64::NAN), Some(1.0), Some(1.0), Some(-f64::NAN), None];
    let columns: [(&str, ArrayRef); 2] = [
        ("64", Arc::new(Float64Array::from(values.to_vec()))),
        (
            "32",
            Arc::new(Float32Array::from_iter(
                values.iter().map(|v| v.map(|v| v as f32)),
            )),
        ),
    ];
    for (width, d) in columns {
        let id: ArrayRef = Arc::new(Int64Array::from_iter_values(1..=5));
        let batch =
            RecordBatch::try_from_iter_with_nullable([("id", id, false), ("d", d, true)]).unwrap();
        conn.register_batches(&format!("d{width}"), vec![batch])
            .await
            .unwrap();
        let file = dir.join(format!("{width}.parquet")).display().to_string();
        conn.sql(&format!("COPY d{width} TO '{file}'"))
            .await
            .unwrap();
        conn.register_parquet(&format!("p{width}"), &file)
            .await
            .unwrap();
    }
    conn
}

/// Every wrong or failed query of `cases` over each table, at once. `{t}`
/// stands for the table.
async fn check(cases: &[(String, &[i64])]) {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    let mut wrong = Vec::new();
    for table in ["d64", "d32", "p64", "p32"] {
        for (sql, expected) in cases {
            let sql = sql.replace("{t}", table);
            let got = ids(&conn, &sql).await;
            if got.as_deref() != Ok(*expected) {
                wrong.push(format!("{sql}\n   {got:?}, expected {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn conditions() {
    let long_list = (0..20).map(|i| format!("{i}e0, ")).collect::<String>();
    let cases: Vec<(String, &[i64])> = [
        ("d = nan()", &[] as &[i64]),
        ("d = d", &[2, 3]),
        ("d <> d", &[1, 4]),
        ("d <> nan()", &[1, 2, 3, 4]),
        ("d < nan()", &[]),
        ("d >= nan()", &[]),
        ("d = 1e0", &[2, 3]),
        // The statistics of a Parquet file do not mention its NaN.
        ("d <> 1e0", &[1, 4]),
        ("1e0 <> d", &[1, 4]),
        ("d > 0e0", &[2, 3]),
        ("d >= 19e0", &[]),
        ("d < 19e0", &[2, 3]),
        ("d <= 19e0", &[2, 3]),
        ("19e0 <= d", &[]),
        ("NOT (d > 0e0)", &[1, 4]),
        ("NOT (d < 19e0)", &[1, 4]),
        ("d BETWEEN 0e0 AND infinity()", &[2, 3]),
        ("d BETWEEN 0e0 AND nan()", &[]),
        ("d NOT BETWEEN 0e0 AND 5e0", &[1, 4]),
        ("d IN (nan(), 1e0)", &[2, 3]),
        ("d NOT IN (nan(), 1e0)", &[1, 4]),
        ("d IN (nan(), 1e0, NULL)", &[2, 3]),
        ("(d IN (nan(), NULL)) IS NULL", &[1, 2, 3, 4, 5]),
        ("d IN ({long}nan())", &[2, 3]),
        ("d IN ({long}CAST('NaN' AS DOUBLE))", &[2, 3]),
        ("d NOT IN ({long}nan())", &[1, 4]),
        ("d NOT IN ({long}2e0)", &[1, 4]),
        ("d = ANY (ARRAY[nan(), 1e0])", &[2, 3]),
        ("d <> ALL (ARRAY[nan(), 1e0])", &[1, 4]),
        ("NULLIF(d, nan()) IS NOT NULL", &[1, 2, 3, 4]),
        ("CASE d WHEN nan() THEN true ELSE false END", &[]),
        ("is_nan(d)", &[1, 4]),
    ]
    .into_iter()
    .map(|(condition, ids)| {
        let condition = condition.replace("{long}", &long_list);
        (
            format!("SELECT id FROM {{t}} WHERE {condition} ORDER BY id"),
            ids,
        )
    })
    .collect();
    check(&cases).await;
}

/// Trino answers `d NOT IN (SELECT ...)` as if NaN were equal to itself,
/// unlike its `NOT IN (nan(), ...)` and `NOT EXISTS`. Here all three agree.
#[tokio::test]
async fn joins() {
    let cases: Vec<(String, &[i64])> = [
        ("SELECT count(*) FROM {t} a JOIN {t} b ON a.d = b.d", &[4_i64] as &[i64]),
        (
            "SELECT count(*) FROM {t} a JOIN {t} b ON a.d = b.d AND a.id = b.id",
            &[2],
        ),
        (
            "SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id AND a.d <> b.d",
            &[2],
        ),
        ("SELECT count(*) FROM {t} a JOIN {t} b ON a.d < b.d", &[0]),
        ("SELECT count(*) FROM {t} a JOIN {t} b ON a.d >= b.d", &[4]),
        (
            "SELECT a.id FROM {t} a LEFT JOIN {t} b ON a.d = b.d WHERE b.id IS NULL ORDER BY a.id",
            &[1, 4, 5],
        ),
        (
            "SELECT b.id FROM {t} a RIGHT JOIN {t} b ON a.d = b.d WHERE a.id IS NULL ORDER BY b.id",
            &[1, 4, 5],
        ),
        (
            "SELECT count(*) FROM {t} a FULL JOIN {t} b ON a.d = b.d",
            &[10],
        ),
        (
            "SELECT id FROM {t} WHERE d IN (SELECT d FROM {t}) ORDER BY id",
            &[2, 3],
        ),
        (
            "SELECT id FROM {t} WHERE d NOT IN (SELECT d FROM {t} WHERE id <= 2) ORDER BY id",
            &[1, 4],
        ),
        (
            "SELECT id FROM {t} a WHERE NOT EXISTS (SELECT 1 FROM {t} b WHERE b.d = a.d) ORDER BY id",
            &[1, 4, 5],
        ),
        // With a residual on the floating-point column.
        (
            "SELECT id FROM {t} a WHERE EXISTS (SELECT 1 FROM {t} b WHERE b.id = a.id AND b.d <> a.d) ORDER BY id",
            &[1, 4],
        ),
        (
            "SELECT id FROM {t} a WHERE EXISTS (SELECT 1 FROM {t} b WHERE b.id = a.id AND b.d >= a.d) ORDER BY id",
            &[2, 3],
        ),
        (
            "SELECT id FROM {t} a WHERE NOT EXISTS (SELECT 1 FROM {t} b WHERE b.d = a.d AND b.id <> a.id) ORDER BY id",
            &[1, 4, 5],
        ),
    ]
    .into_iter()
    .map(|(sql, ids)| (sql.to_string(), ids))
    .collect();
    check(&cases).await;
}

/// All NaNs are one value where rows are grouped or sorted, whatever their
/// bits: `0e0 / 0e0` has its sign bit set on x86, and `nan()` does not.
#[tokio::test]
async fn groups() {
    let cases: Vec<(String, &[i64])> = [
        (
            "SELECT count(*) FROM (SELECT DISTINCT d FROM {t}) x",
            &[3_i64] as &[i64],
        ),
        ("SELECT count(*) AS n FROM {t} GROUP BY d ORDER BY n", &[1, 2, 2]),
        ("SELECT count(DISTINCT d) FROM {t}", &[2]),
        (
            "SELECT count(*) FROM (SELECT d FROM {t} WHERE id = 1 INTERSECT SELECT d FROM {t} WHERE id = 4) x",
            &[1],
        ),
        (
            "SELECT count(*) FROM (SELECT d FROM {t} WHERE id = 1 EXCEPT SELECT d FROM {t} WHERE id = 4) x",
            &[0],
        ),
        ("SELECT count(*) FROM (SELECT d FROM {t} UNION SELECT d FROM {t}) x", &[3]),
        (
            "SELECT id FROM {t} WHERE d IS NOT NULL ORDER BY d, id",
            &[2, 3, 1, 4],
        ),
        (
            "SELECT id FROM {t} WHERE d IS NOT NULL ORDER BY d DESC, id LIMIT 3",
            &[1, 4, 2],
        ),
        (
            "SELECT count(*) OVER (PARTITION BY d) FROM {t} ORDER BY id",
            &[2, 2, 2, 2, 1],
        ),
        (
            "SELECT rank() OVER (ORDER BY d) FROM {t} WHERE d IS NOT NULL ORDER BY id",
            &[3, 1, 1, 3],
        ),
        (
            "SELECT count(*) FROM (SELECT DISTINCT ARRAY[d] AS a FROM {t}) x",
            &[3],
        ),
    ]
    .into_iter()
    .map(|(sql, ids)| (sql.to_string(), ids))
    .collect();
    check(&cases).await;
}

/// The joins that go to disk do not match NaN either, and an aggregate that
/// does keeps one group for all NaNs.
#[tokio::test]
async fn under_a_memory_limit() {
    const ROWS: i64 = 200_000;
    let conn =
        Connection::open_in_memory_with(OpenOptions::default().with_memory_limit(8 << 20)).unwrap();
    // Every thousandth key is NaN, every second of these with its sign bit set.
    let batches = (0..ROWS)
        .step_by(8_192)
        .map(|from| {
            let ids = from..(from + 8_192).min(ROWS);
            let d = ids.clone().map(|i| match i % 2000 {
                0 => f64::NAN,
                1000 => -f64::NAN,
                _ => i as f64,
            });
            let d: ArrayRef = Arc::new(Float64Array::from_iter_values(d));
            let id: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
            RecordBatch::try_from_iter([("id", id), ("d", d)]).unwrap()
        })
        .collect();
    conn.register_batches("big", batches).await.unwrap();
    let nans = ROWS / 1000;
    for (sql, expected) in [
        (
            "SELECT count(*) FROM big a JOIN big b ON a.d = b.d",
            ROWS - nans,
        ),
        (
            "SELECT count(*) FROM big a FULL JOIN big b ON a.d = b.d",
            ROWS + nans,
        ),
        (
            "SELECT count(*) FROM big WHERE d IN (SELECT d FROM big)",
            ROWS - nans,
        ),
        (
            "SELECT count(*) FROM big a WHERE NOT EXISTS (SELECT 1 FROM big b WHERE b.d = a.d)",
            nans,
        ),
        (
            "SELECT count(*) FROM (SELECT DISTINCT d FROM big) x",
            ROWS - nans + 1,
        ),
    ] {
        assert_eq!(ids(&conn, sql).await, Ok(vec![expected]), "{sql}");
    }
}
