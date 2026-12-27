//! `-0.0` and `0.0` are one value in every comparison: conditions, joins,
//! `GROUP BY`, `DISTINCT`, set operations, `ORDER BY` and windows (#602).
//! The same rows are checked as `DOUBLE` and `REAL`, in memory and in a
//! Parquet file, where the scan filters too.

use std::sync::Arc;

use arneb::{Connection, OpenOptions, RecordBatch};
use arrow::array::{ArrayRef, Float32Array, Float64Array, Int64Array};

async fn rows(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for batch in result.batches() {
        for i in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| {
                    if c.is_null(i) {
                        "NULL".to_string()
                    } else {
                        arrow::util::display::array_value_to_string(c, i).unwrap()
                    }
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    Ok(out)
}

/// `(id, d)`: 1 is `-0.0`, 2 is `0.0`, 3 is `-0.0`, 4 is 1.5, 5 is -1.5 and
/// 6 is NULL. `d64` and `d32` are in memory, `p64` and `p32` in files.
async fn tables(dir: &std::path::Path) -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    let values = [
        Some(-0.0),
        Some(0.0),
        Some(-0.0),
        Some(1.5),
        Some(-1.5),
        None,
    ];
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
        let id: ArrayRef = Arc::new(Int64Array::from_iter_values(1..=6));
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
async fn check(cases: &[(&str, &[&str])]) {
    let dir = tempfile::tempdir().unwrap();
    let conn = tables(dir.path()).await;
    let mut wrong = Vec::new();
    for table in ["d64", "d32", "p64", "p32"] {
        for (sql, expected) in cases {
            let sql = sql.replace("{t}", table);
            let got = rows(&conn, &sql).await;
            if got.as_ref().map(|r| r.iter().map(String::as_str).collect()) != Ok(expected.to_vec())
            {
                wrong.push(format!("{sql}\n   {got:?}, expected {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn conditions() {
    let all: &[&str] = &["1", "2", "3"];
    let cases: Vec<(String, &[&str])> = [
        ("d = 0e0", all),
        ("d = -0e0", all),
        ("0e0 = d", all),
        ("d <> 0e0", &["4", "5"]),
        ("d < 0e0", &["5"]),
        ("d <= 0e0", &["1", "2", "3", "5"]),
        ("d > -0e0", &["4"]),
        ("d >= 0e0", &["1", "2", "3", "4"]),
        ("d BETWEEN 0e0 AND 1e0", all),
        ("d IN (0e0)", all),
        ("d IN (0e0, 7e0)", all),
        ("d IN (-0e0, 7e0, NULL)", all),
        ("d NOT IN (0e0, 7e0)", &["4", "5"]),
        (
            "d IN (0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19)",
            all,
        ),
        ("d = ANY (ARRAY[0e0, 7e0])", all),
        ("NULLIF(d, 0e0) IS NULL", &["1", "2", "3", "6"]),
        ("CASE d WHEN 0e0 THEN true ELSE false END", all),
        ("round(d / 10) = 0", &["1", "2", "3", "4", "5"]),
    ]
    .into_iter()
    .map(|(condition, ids)| {
        (
            format!("SELECT id FROM {{t}} WHERE {condition} ORDER BY id"),
            ids,
        )
    })
    .collect();
    let cases: Vec<(&str, &[&str])> = cases.iter().map(|(s, r)| (s.as_str(), *r)).collect();
    check(&cases).await;
}

#[tokio::test]
async fn joins() {
    check(&[
        ("SELECT count(*) FROM {t} a JOIN {t} b ON a.d = b.d", &["11"]),
        // Two keys, and a residual on the floating-point column.
        (
            "SELECT count(*) FROM {t} a JOIN {t} b ON a.d = b.d AND a.id = b.id",
            &["5"],
        ),
        (
            "SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id + 1 AND a.d <> b.d",
            &["2"],
        ),
        (
            "SELECT count(*) FROM {t} a LEFT JOIN {t} b ON a.d = b.d AND b.id = 2 WHERE b.id IS NULL",
            &["3"],
        ),
        (
            "SELECT id FROM {t} WHERE d IN (SELECT d FROM {t} WHERE id = 2) ORDER BY id",
            &["1", "2", "3"],
        ),
        (
            "SELECT id FROM {t} WHERE d NOT IN (SELECT d FROM {t} WHERE id = 2) ORDER BY id",
            &["4", "5"],
        ),
        (
            "SELECT id FROM {t} a WHERE EXISTS (SELECT 1 FROM {t} b WHERE b.d = a.d AND b.id <> a.id) ORDER BY id",
            &["1", "2", "3"],
        ),
        // The residual compares the floating-point columns.
        (
            "SELECT id FROM {t} a WHERE EXISTS (SELECT 1 FROM (SELECT id + 1 AS next, d FROM {t}) b WHERE b.next = a.id AND b.d <> a.d) ORDER BY id",
            &["4", "5"],
        ),
        (
            "SELECT id FROM {t} a WHERE EXISTS (SELECT 1 FROM (SELECT id + 1 AS next, d FROM {t}) b WHERE b.next = a.id AND b.d < a.d) ORDER BY id",
            &["4"],
        ),
    ])
    .await;
}

#[tokio::test]
async fn groups_and_sets() {
    check(&[
        (
            "SELECT d = 0e0, count(*) FROM {t} GROUP BY d ORDER BY 1, 2",
            &["false|1", "false|1", "true|3", "NULL|1"],
        ),
        (
            "SELECT count(*) FROM (SELECT d, id > 3 FROM {t} GROUP BY d, id > 3) x",
            &["4"],
        ),
        ("SELECT count(DISTINCT d) FROM {t}", &["3"]),
        (
            "SELECT id > 3, count(DISTINCT d), sum(DISTINCT id) FROM {t} GROUP BY id > 3 ORDER BY 1",
            &["false|1|6", "true|2|15"],
        ),
        ("SELECT count(*) FROM (SELECT DISTINCT d FROM {t}) x", &["4"]),
        (
            "SELECT count(*) FROM (SELECT d FROM {t} UNION SELECT d FROM {t}) x",
            &["4"],
        ),
        (
            "SELECT count(*) FROM (SELECT d FROM {t} WHERE id = 1 INTERSECT SELECT d FROM {t} WHERE id = 2) x",
            &["1"],
        ),
        (
            "SELECT count(*) FROM (SELECT d FROM {t} EXCEPT SELECT d FROM {t} WHERE id = 2) x",
            &["3"],
        ),
        (
            "SELECT count(*) FROM (SELECT d, count(*) FROM {t} GROUP BY ROLLUP (d)) x",
            &["5"],
        ),
    ])
    .await;
}

/// Rows with `-0.0` and `0.0` are ordered by the next key, and are peers.
#[tokio::test]
async fn order_and_windows() {
    check(&[
        (
            "SELECT id FROM {t} WHERE d IS NOT NULL ORDER BY d, id",
            &["5", "1", "2", "3", "4"],
        ),
        (
            "SELECT id FROM {t} WHERE d IS NOT NULL ORDER BY d DESC, id DESC",
            &["4", "3", "2", "1", "5"],
        ),
        (
            "SELECT id FROM {t} WHERE d IS NOT NULL ORDER BY d, id DESC LIMIT 3",
            &["5", "3", "2"],
        ),
        (
            "SELECT id, rank() OVER (ORDER BY d), dense_rank() OVER (ORDER BY d), \
             count(*) OVER (PARTITION BY d), sum(id) OVER (ORDER BY d) \
             FROM {t} WHERE d IS NOT NULL ORDER BY id",
            &[
                "1|2|2|3|11",
                "2|2|2|3|11",
                "3|2|2|3|11",
                "4|5|3|1|15",
                "5|1|1|1|5",
            ],
        ),
        (
            "SELECT array_agg(id ORDER BY d, id DESC) FROM {t} WHERE d IS NOT NULL",
            &["[5, 3, 2, 1, 4]"],
        ),
    ])
    .await;
}

/// A query returns the value that is stored; only comparisons change.
#[tokio::test]
async fn values_keep_their_sign() {
    check(&[
        (
            "SELECT d FROM {t} WHERE id < 3 ORDER BY id",
            &["-0.0", "0.0"],
        ),
        (
            "SELECT d FROM {t} WHERE id < 4 ORDER BY d, id",
            &["-0.0", "0.0", "-0.0"],
        ),
    ])
    .await;
}

/// The rows that go to disk are found by the same keys.
#[tokio::test]
async fn under_a_memory_limit() {
    const ROWS: i64 = 200_000;
    let conn =
        Connection::open_in_memory_with(OpenOptions::default().with_memory_limit(8 << 20)).unwrap();
    // Every key twice, as `k` and in the second half as `-k`: only for zero
    // are these one value.
    let batches = (0..ROWS)
        .step_by(8_192)
        .map(|from| {
            let ids = from..(from + 8_192).min(ROWS);
            let d = ids.clone().map(|i| {
                let k = (i % (ROWS / 2)) as f64;
                if i < ROWS / 2 {
                    k
                } else {
                    -k
                }
            });
            let d: ArrayRef = Arc::new(Float64Array::from_iter_values(d));
            let id: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
            RecordBatch::try_from_iter([("id", id), ("d", d)]).unwrap()
        })
        .collect();
    conn.register_batches("big", batches).await.unwrap();
    let distinct = (ROWS - 1).to_string();
    let joined = (ROWS + 2).to_string();
    for (sql, expected) in [
        (
            "SELECT count(*) FROM (SELECT d, count(*), min(id) FROM big GROUP BY d) x",
            &distinct,
        ),
        ("SELECT count(DISTINCT d) FROM big", &distinct),
        (
            "SELECT count(*) FROM (SELECT DISTINCT d FROM big) x",
            &distinct,
        ),
        (
            "SELECT count(*) FROM big a JOIN big b ON a.d = b.d",
            &joined,
        ),
        (
            "SELECT count(*) FROM (SELECT d, row_number() OVER (PARTITION BY d ORDER BY id) AS n FROM big) x WHERE n = 1",
            &distinct,
        ),
    ] {
        assert_eq!(rows(&conn, sql).await, Ok(vec![expected.clone()]), "{sql}");
    }
}
