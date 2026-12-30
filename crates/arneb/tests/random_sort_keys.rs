//! A key with `random()` keeps one value per row: the sort, the merge of its
//! spilled runs, and the window function above it all see the same one (#684).

use std::sync::Arc;

use arneb::{Connection, OpenOptions, RecordBatch};
use arrow::array::{AsArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema};

const ROWS: i64 = 60_000;
/// The rows from here on, a tenth of the table, are wide.
const WIDE: i64 = ROWS - ROWS / 10;
const BATCH: i64 = 2_000;
const MIB: usize = 1 << 20;

/// `t(id, s)`: the wide rows at the end fill many more runs than the others,
/// so a merge by other keys than the runs are sorted by favours them.
fn table() -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    (0..ROWS / BATCH)
        .map(|b| {
            let ids = b * BATCH..(b + 1) * BATCH;
            let s = ids
                .clone()
                .map(|id| "x".repeat(if id < WIDE { 8 } else { 5_000 }));
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(ids.clone())),
                    Arc::new(StringArray::from_iter_values(s)),
                ],
            )
            .unwrap()
        })
        .collect()
}

async fn connect(limit: Option<usize>) -> Connection {
    let options = match limit {
        Some(bytes) => OpenOptions::default().with_memory_limit(bytes),
        None => OpenOptions::default(),
    };
    let conn = Connection::open_in_memory_with(options).unwrap();
    conn.register_batches("t", table()).await.unwrap();
    conn
}

/// The first column, a BIGINT, in the order of the result.
async fn ids(conn: &Connection, sql: &str) -> Vec<i64> {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    result
        .batches()
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

const LIMITS: [Option<usize>; 4] = [None, Some(24 * MIB), Some(5 * MIB), Some(3 * MIB)];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_random_order_is_even_when_the_sort_spills() {
    let window = "SELECT id, s FROM (SELECT id, s, row_number() OVER (ORDER BY random()) AS n \
                  FROM t) x WHERE n <= 3000";
    let mut wrong = Vec::new();
    for limit in LIMITS {
        let conn = connect(limit).await;
        for sql in [
            "SELECT id, s FROM t ORDER BY random()",
            "SELECT id, s FROM t ORDER BY random() LIMIT 3000",
            "SELECT id, s FROM t ORDER BY random() LIMIT 3000 OFFSET 100",
            "SELECT id, s FROM t ORDER BY 1 - rand() DESC, id LIMIT 3000",
            window,
        ] {
            // A spilled window needs room for a batch of wide rows.
            let limit_is_small = limit.is_some_and(|bytes| bytes < 24 * MIB);
            if sql == window && limit_is_small {
                continue;
            }
            let first: Vec<i64> = ids(&conn, sql).await.into_iter().take(3_000).collect();
            assert_eq!(first.len(), 3_000, "{sql}");
            // 300 expected, with a standard deviation of 16.
            let wide = first.iter().filter(|id| **id >= WIDE).count();
            if !(200..=400).contains(&wide) {
                wrong.push(format!("{limit:?} {sql}: {wide} of 3000 rows are wide"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Two halves chosen by chance, each in the order of `id`: the second key
/// shows whether every step used the same value of the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_random_first_key_leaves_the_second_key_in_order() {
    let mut wrong = Vec::new();
    for limit in LIMITS {
        let conn = connect(limit).await;
        let sql = "SELECT id, s FROM t ORDER BY floor(random() * 2), id";
        let got = ids(&conn, sql).await;
        let descents = got.windows(2).filter(|w| w[0] > w[1]).count();
        let mut all = got;
        all.sort_unstable();
        assert!(all.iter().copied().eq(0..ROWS), "{limit:?}: rows are lost");
        if descents != 1 {
            wrong.push(format!("{limit:?}: id goes down {descents} times"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `(sql, least, most)`: a single number that the values of the key decide.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_window_groups_its_rows_by_the_keys_it_was_sorted_by() {
    let conn = connect(None).await;
    let mut wrong = Vec::new();
    for (sql, least, most) in [
        (
            "SELECT max(r) FROM (SELECT dense_rank() OVER (ORDER BY floor(random() * 3)) AS r \
             FROM t) x",
            3,
            3,
        ),
        (
            "SELECT count(DISTINCT r) FROM (SELECT rank() OVER (ORDER BY floor(random() * 3) \
             DESC) AS r FROM t) x",
            3,
            3,
        ),
        // Two parts of the same size would count as one.
        (
            "SELECT count(DISTINCT c) FROM (SELECT count(*) OVER (PARTITION BY \
             floor(random() * 3)) AS c FROM t) x",
            2,
            3,
        ),
        (
            "SELECT count(*) FROM (SELECT row_number() OVER (PARTITION BY floor(random() * 3) \
             ORDER BY id) AS n FROM t) x WHERE n = 1",
            3,
            3,
        ),
        // Two windows with keys of their own.
        (
            "SELECT max(a) + max(b) FROM (SELECT dense_rank() OVER (ORDER BY floor(random() * 3)) \
             AS a, dense_rank() OVER (ORDER BY floor(random() * 4)) AS b FROM t) x",
            7,
            7,
        ),
    ] {
        let got = ids(&conn, sql).await;
        if got.len() != 1 || !(least..=most).contains(&got[0]) {
            wrong.push(format!("{sql}\n    {got:?}, want {least} to {most}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The key does not show in the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_result_has_only_the_selected_columns() {
    let conn = connect(None).await;
    for (sql, names) in [
        ("SELECT * FROM t ORDER BY random() LIMIT 5", vec!["id", "s"]),
        ("SELECT id FROM t ORDER BY random()", vec!["id"]),
        (
            "SELECT id, row_number() OVER (ORDER BY random()) AS n FROM t LIMIT 5",
            vec!["id", "n"],
        ),
        (
            "SELECT id, random() AS r FROM t ORDER BY random() LIMIT 5",
            vec!["id", "r"],
        ),
    ] {
        let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let schema = result.batches()[0].schema();
        let got: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(got, names, "{sql}");
    }
}
