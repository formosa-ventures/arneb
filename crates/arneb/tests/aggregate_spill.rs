//! Aggregates that spill under a small memory limit return exactly what
//! they return without a limit (#316, #384): every aggregate kind, NULL
//! keys and values, multi-column keys, and resident groups whose state
//! keeps growing after the spill starts.

use std::sync::Arc;

use arneb::{Connection, OpenOptions, RecordBatch};
use arrow::array::{BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

/// Keys seen before the spill starts; their later rows grow their state.
const RESIDENT: i64 = 2_000;
/// Keys seen once, enough to push the aggregate over the limit.
const FILLER: i64 = 300_000;
const BATCH: usize = 8_192;

struct Rows {
    k: Vec<Option<i64>>,
    s: Vec<Option<String>>,
    n: Vec<Option<i64>>,
    d: Vec<Option<i128>>,
    f: Vec<Option<f64>>,
    b: Vec<Option<bool>>,
}

impl Rows {
    fn new() -> Self {
        Self {
            k: Vec::new(),
            s: Vec::new(),
            n: Vec::new(),
            d: Vec::new(),
            f: Vec::new(),
            b: Vec::new(),
        }
    }

    fn push(&mut self, k: Option<i64>, s: Option<String>, i: i64) {
        self.k.push(k);
        self.s.push(s);
        self.n.push((i % 7 != 0).then_some(i % 1_000 - 500));
        self.d
            .push((i % 5 != 0).then_some(i128::from(i % 10_007) * 3));
        self.f.push((i % 3 != 0).then_some((i % 97) as f64 / 4.0));
        self.b.push((i % 11 != 0).then_some(i % 13 == 0));
    }
}

/// `t(k, s, n, d, f, b)`: resident keys (and a NULL key) first, then
/// filler keys, then rounds of ever longer strings for the resident keys
/// interleaved with more filler.
fn table() -> Vec<RecordBatch> {
    let mut rows = Rows::new();
    let mut i = 0i64;
    let mut next = || {
        i += 1;
        i
    };
    for k in 0..RESIDENT {
        let key = (k % 97 != 0).then_some(k);
        rows.push(key, Some(format!("a{k}")), next());
    }
    for k in 0..FILLER {
        let s = (k % 9 != 0).then(|| format!("f{}", k % 1_000));
        rows.push(Some(RESIDENT + k), s, next());
    }
    for round in 1..=6usize {
        for k in 0..RESIDENT {
            let key = (k % 97 != 0).then_some(k);
            let s = (k % 13 != round as i64).then(|| format!("{k}:{}", "z".repeat(round * 300)));
            rows.push(key, s, next());
        }
        for k in 0..20_000 {
            rows.push(Some(RESIDENT + FILLER + k), Some(format!("g{k}")), next());
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("n", DataType::Int64, true),
        Field::new("d", DataType::Decimal128(12, 2), true),
        Field::new("f", DataType::Float64, true),
        Field::new("b", DataType::Boolean, true),
    ]));
    let len = rows.k.len();
    (0..len)
        .step_by(BATCH)
        .map(|start| {
            let end = len.min(start + BATCH);
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(rows.k[start..end].to_vec())),
                    Arc::new(StringArray::from(rows.s[start..end].to_vec())),
                    Arc::new(Int64Array::from(rows.n[start..end].to_vec())),
                    Arc::new(
                        Decimal128Array::from(rows.d[start..end].to_vec())
                            .with_precision_and_scale(12, 2)
                            .unwrap(),
                    ),
                    Arc::new(Float64Array::from(rows.f[start..end].to_vec())),
                    Arc::new(BooleanArray::from(rows.b[start..end].to_vec())),
                ],
            )
            .unwrap()
        })
        .collect()
}

async fn connect(limit: Option<usize>, batches: &[RecordBatch]) -> Connection {
    let options = match limit {
        Some(bytes) => OpenOptions::default().with_memory_limit(bytes),
        None => OpenOptions::default(),
    };
    let conn = Connection::open_in_memory_with(options).unwrap();
    conn.register_batches("t", batches.to_vec()).await.unwrap();
    conn
}

/// The rows as text, sorted: an aggregate's output order is unspecified
/// and a sort of 300 000 rows would not fit the limit either.
async fn run(conn: &Connection, sql: &str) -> Vec<String> {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut rows: Vec<String> = result
        .batches()
        .iter()
        .flat_map(|b| {
            (0..b.num_rows())
                .map(|i| {
                    b.columns()
                        .iter()
                        .map(|c| arrow::util::display::array_value_to_string(c, i).unwrap())
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort_unstable();
    rows
}

const QUERIES: &[&str] = &[
    // Fixed-size state only (#384).
    "SELECT k, count(*), count(n), sum(n), avg(n), avg(d), sum(d), min(n), max(d), \
     min(f), max(f) FROM t GROUP BY k",
    // String MIN/MAX: the resident state grows after the spill starts (#316).
    "SELECT k, min(s), max(s), count(s), bool_or(b), bool_and(b), stddev(f) \
     FROM t GROUP BY k",
    // Buffered state: ARRAY_AGG and the percentiles.
    "SELECT k, array_agg(s ORDER BY n NULLS FIRST, s NULLS FIRST, d NULLS FIRST, f NULLS FIRST), \
     percentile_disc(0.5) WITHIN GROUP (ORDER BY s), \
     percentile_cont(0.25) WITHIN GROUP (ORDER BY n DESC) \
     FROM t GROUP BY k",
    // Values kept once.
    "SELECT k, array_agg(DISTINCT s ORDER BY s), array_agg(DISTINCT b ORDER BY b DESC), \
     min(b), max(b) FROM t GROUP BY k",
    // One kept row with text, sketches, and joined text.
    "SELECT k, max_by(s, concat(s, '!')), min_by(n, s) IS NULL, arbitrary(k), \
     approx_percentile(n, 0.5), approx_percentile(f, 0.9), count_if(b), \
     listagg(s, ',') WITHIN GROUP (ORDER BY s) FROM t GROUP BY k",
    // The best few values of each group.
    "SELECT k, max(s, 2), min(f, 1), max_by(s, concat(s, '!'), 2), max(DISTINCT d, 2) \
     FROM t GROUP BY k",
    // Two keys, both nullable.
    "SELECT k, b, max(s), count(*), sum(n) FROM t GROUP BY k, b",
];

/// Each query under a 16 MiB limit, where the aggregate spills, against
/// the same query without a limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spilled_aggregates_match_the_unlimited_run() {
    let batches = table();
    let unlimited = connect(None, &batches).await;
    let limited = connect(Some(16 << 20), &batches).await;
    for sql in QUERIES {
        let expected = run(&unlimited, sql).await;
        let got = run(&limited, sql).await;
        assert!(expected.len() > 1, "{sql}: {} rows", expected.len());
        assert!(
            got == expected,
            "{sql}: results differ under the memory limit"
        );
    }
}
