//! `IN`, `NOT IN`, `EXISTS` and `NOT EXISTS` compare the value and the
//! subquery's column as `=` does when the two have different types: the
//! integer 3 is in a list of decimals that holds 3.00, 1 is not in one that
//! holds 1.50, and a number and a text cannot be compared at all.

use std::path::Path;
use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::files::{FilesConnectorFactory, FilesResolver, FILES_CATALOG};
use arneb_connectors::{ConnectorRegistry, StorageRegistry};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use parquet::arrow::ArrowWriter;

use crate::support::State;

const NUMBERS: [&str; 7] = ["i2", "i4", "i8", "r4", "r8", "m92", "m184"];
const TIMES: [&str; 2] = ["dt", "ts"];

/// One column per type. Row `n` holds `whole[n]`; `odd` rows follow, whose
/// value differs per type and equals nothing in the other table.
fn columns(whole: &[Option<i64>], odd: &Odd) -> Vec<(&'static str, ArrayRef)> {
    fn with<T>(whole: &[Option<i64>], value: impl Fn(i64) -> T, odd: T) -> Vec<Option<T>> {
        whole
            .iter()
            .map(|v| v.map(&value))
            .chain([Some(odd)])
            .collect()
    }
    let decimal = |values: Vec<Option<i128>>, precision, scale| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        )
    };
    let day = |n: i64| 18_262 + n as i32;
    let micros = |n: i64| i64::from(day(n)) * 86_400_000_000;
    vec![
        (
            "rid",
            Arc::new(Int64Array::from_iter_values(0..=whole.len() as i64)),
        ),
        (
            "i2",
            Arc::new(Int16Array::from(with(whole, |n| n as i16, odd.i2))),
        ),
        (
            "i4",
            Arc::new(Int32Array::from(with(whole, |n| n as i32, odd.i4))),
        ),
        ("i8", Arc::new(Int64Array::from(with(whole, |n| n, odd.i8)))),
        (
            "r4",
            Arc::new(Float32Array::from(with(whole, |n| n as f32, odd.r4))),
        ),
        (
            "r8",
            Arc::new(Float64Array::from(with(whole, |n| n as f64, odd.r8))),
        ),
        (
            "m92",
            decimal(with(whole, |n| i128::from(n) * 100, odd.m92), 9, 2),
        ),
        (
            "m184",
            decimal(with(whole, |n| i128::from(n) * 10_000, odd.m184), 18, 4),
        ),
        (
            "s",
            Arc::new(StringArray::from(with(
                whole,
                |n| n.to_string(),
                odd.s.to_string(),
            ))),
        ),
        (
            "dt",
            Arc::new(Date32Array::from(with(whole, day, day(odd.dt)))),
        ),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(with(
                whole,
                micros,
                micros(0) + odd.ts,
            ))),
        ),
    ]
}

/// The value of the row that finds no equal, in each type.
struct Odd {
    i2: i16,
    i4: i32,
    i8: i64,
    r4: f32,
    r8: f64,
    m92: i128,
    m184: i128,
    s: &'static str,
    /// Days after 2020-01-01.
    dt: i64,
    /// Microseconds after 2020-01-01 00:00.
    ts: i64,
}

fn write(dir: &Path, table: &str, columns: Vec<(&str, ArrayRef)>) {
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, a)| Field::new(*name, a.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let arrays = columns.into_iter().map(|(_, a)| a).collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let file = std::fs::File::create(dir.join(format!("{table}.parquet"))).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// - `p`: 0 to 39, NULL, and -7: 42 rows
/// - `k`: the multiples of 3 from 0 to 24, and a value that must match no
///   row of `p`: one between two of them (1.5 is neither 1 nor 2, a moment
///   in a day is not that day) or one that a narrower type cannot hold
/// - `kn`: `k` with a NULL
fn dataset() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let p: Vec<Option<i64>> = (0..40).map(Some).chain([None]).collect();
    let below = Odd {
        i2: -7,
        i4: -7,
        i8: -7,
        r4: -7.0,
        r8: -7.0,
        m92: -700,
        m184: -70_000,
        s: "-7",
        dt: -7,
        ts: -7 * 86_400_000_000,
    };
    write(dir.path(), "p", columns(&p, &below));
    let beyond = Odd {
        i2: 30_000,
        i4: 2_000_000_000,
        i8: 3_000_000_000,
        r4: 1.5,
        r8: 3e9 + 0.5,
        m92: 150,
        m184: 30_000_000_005_000,
        s: "1.5",
        dt: 100,
        // A moment on a day that `p` has.
        ts: 86_400_000_001,
    };
    let k: Vec<Option<i64>> = (0..9).map(|n| Some(n * 3)).collect();
    write(dir.path(), "k", columns(&k, &beyond));
    let kn: Vec<Option<i64>> = k.into_iter().chain([None]).collect();
    write(dir.path(), "kn", columns(&kn, &beyond));
    dir
}

fn state() -> State {
    let storage = Arc::new(StorageRegistry::new());
    let cm = CatalogManager::new("memory", "default")
        .with_file_resolver(Arc::new(FilesResolver::new(storage.clone())), None);
    let registry = ConnectorRegistry::new();
    registry.register(FILES_CATALOG, Arc::new(FilesConnectorFactory::new(storage)));
    (Arc::new(cm), Arc::new(registry))
}

/// The one value `sql` returns.
async fn value((cm, cr): &State, sql: &str) -> Result<String, String> {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, cm, cr, None, &pool)
        .await
        .map_err(|e| e.to_string())?;
    let batch = batches.iter().find(|b| b.num_rows() > 0).ok_or("no row")?;
    Ok(array_value_to_string(batch.column(0), 0).unwrap())
}

/// Runs every `(sql, expected value)` and reports all that differ.
async fn check(state: &State, cases: &[(String, i64)]) {
    let mut wrong = Vec::new();
    for (sql, want) in cases {
        let got = value(state, sql).await;
        if got.as_ref() != Ok(&want.to_string()) {
            wrong.push(format!("{sql}\n  want {want}, got {got:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} wrong\n{}",
        wrong.len(),
        cases.len(),
        wrong.join("\n")
    );
}

/// Every pair of types `=` compares.
fn comparable_pairs() -> Vec<(&'static str, &'static str)> {
    let pairs = |types: &'static [&'static str]| {
        types
            .iter()
            .flat_map(move |a| types.iter().map(move |b| (*a, *b)))
    };
    pairs(&NUMBERS)
        .chain(pairs(&TIMES))
        .chain([("s", "s")])
        .collect()
}

#[tokio::test]
async fn a_subquery_finds_the_equal_value_of_another_type() {
    let data = dataset();
    let dir = data.path().display();
    let state = state();
    let (p, k, kn) = (
        format!("'{dir}/p.parquet' p"),
        format!("'{dir}/k.parquet' k"),
        format!("'{dir}/kn.parquet' k"),
    );
    // Of the 42 rows of `p`, 9 have an equal in `k`, and one is NULL, which
    // is neither in nor not in a list, and which has no equal.
    let mut cases = Vec::new();
    for (a, b) in comparable_pairs() {
        for (condition, want) in [
            (format!("p.{a} IN (SELECT k.{b} FROM {k})"), 9),
            (format!("p.{a} NOT IN (SELECT k.{b} FROM {k})"), 32),
            (format!("p.{a} IN (SELECT k.{b} FROM {kn})"), 9),
            // With a NULL in the list nothing is known not to be in it.
            (format!("p.{a} NOT IN (SELECT k.{b} FROM {kn})"), 0),
            (
                format!("EXISTS (SELECT 1 FROM {kn} WHERE k.{b} = p.{a})"),
                9,
            ),
            (
                format!("NOT EXISTS (SELECT 1 FROM {kn} WHERE p.{a} = k.{b})"),
                33,
            ),
            (format!("p.rid = 1 OR p.{a} IN (SELECT k.{b} FROM {k})"), 10),
            (
                format!("NOT (p.rid = 1 OR p.{a} IN (SELECT k.{b} FROM {k}))"),
                31,
            ),
        ] {
            cases.push((format!("SELECT count(*) FROM {p} WHERE {condition}"), want));
        }
    }
    check(&state, &cases).await;
}

/// The subquery's column is often computed: a count is a BIGINT, an average
/// a DOUBLE, and a literal has a type of its own.
#[tokio::test]
async fn a_computed_subquery_column_finds_its_equal_too() {
    let data = dataset();
    let dir = data.path().display();
    let state = state();
    let p = format!("'{dir}/p.parquet' p");
    let k = format!("'{dir}/k.parquet' k");
    let count = |condition: String| format!("SELECT count(*) FROM {p} WHERE {condition}");
    let mut cases = vec![
        // Ten groups of one row each.
        (
            count(format!("i4 IN (SELECT count(*) FROM {k} GROUP BY i2)")),
            1,
        ),
        (count(format!("i4 IN (SELECT count(*) FROM {k})")), 1),
        // 0, 3, 6, .. 24 average 12.
        (
            count(format!("i4 IN (SELECT avg(i4) FROM {k} WHERE i4 < 100)")),
            1,
        ),
        (
            count(format!("i4 NOT IN (SELECT sum(i4) FROM {k} WHERE i4 < 10)")),
            40,
        ),
        (
            count(format!("i2 IN (SELECT i2 * 1.0 FROM {k} WHERE i2 < 100)")),
            9,
        ),
        (count(format!("i4 + 1 IN (SELECT m92 + 1 FROM {k})")), 9),
        (count("m92 IN (SELECT 3)".to_string()), 1),
        (count("i4 IN (SELECT 3.0)".to_string()), 1),
        (count("i4 IN (SELECT 3.5)".to_string()), 0),
        (
            count("i8 IN (SELECT 3e0 UNION ALL SELECT 4e0)".to_string()),
            2,
        ),
        // A second condition between the two tables.
        (
            count(format!(
                "EXISTS (SELECT 1 FROM {k} WHERE k.m92 = p.i4 AND k.i8 > p.i2 - 1)"
            )),
            9,
        ),
    ];
    // Without files, and so without a filter pushed into a scan.
    for (condition, want) in [
        ("i IN (SELECT m FROM (VALUES (1.00), (3.00)) k(m))", 2),
        ("i NOT IN (SELECT m FROM (VALUES (1.00), (3.00)) k(m))", 1),
        ("i IN (SELECT d FROM (VALUES (1e0), (2.5e0)) k(d))", 1),
        (
            "EXISTS (SELECT 1 FROM (VALUES (1.00), (3.00)) k(m) WHERE m = i)",
            2,
        ),
        (
            "NOT EXISTS (SELECT 1 FROM (VALUES (1.00), (3.00)) k(m) WHERE m = i)",
            1,
        ),
    ] {
        cases.push((
            format!("SELECT count(*) FROM (VALUES (1), (2), (3)) p(i) WHERE {condition}"),
            want,
        ));
    }
    check(&state, &cases).await;
}

/// Where `=` is refused, a subquery test on the same two columns is too: an
/// answer of "no row matches" would look like a result.
#[tokio::test]
async fn types_that_equality_refuses_are_refused_in_a_subquery() {
    let data = dataset();
    let dir = data.path().display();
    let state = state();
    let p = format!("'{dir}/p.parquet' p");
    let k = format!("'{dir}/k.parquet' k");
    let mut accepted = Vec::new();
    for (a, b) in [
        ("i4", "s"),
        ("s", "i4"),
        ("m92", "s"),
        ("s", "r8"),
        ("dt", "s"),
        ("s", "ts"),
        ("dt", "i4"),
        ("i8", "ts"),
    ] {
        let equality = format!("SELECT count(*) FROM {p} JOIN {k} ON p.{a} = k.{b}");
        assert!(value(&state, &equality).await.is_err(), "{equality}");
        for condition in [
            format!("p.{a} IN (SELECT k.{b} FROM {k})"),
            format!("p.{a} NOT IN (SELECT k.{b} FROM {k})"),
            format!("EXISTS (SELECT 1 FROM {k} WHERE k.{b} = p.{a})"),
            format!("NOT EXISTS (SELECT 1 FROM {k} WHERE k.{b} = p.{a})"),
        ] {
            let sql = format!("SELECT count(*) FROM {p} WHERE {condition}");
            match value(&state, &sql).await {
                Err(e) if e.contains("type mismatch") => {}
                other => accepted.push(format!("{sql}\n  {other:?}")),
            }
        }
    }
    assert!(accepted.is_empty(), "{}", accepted.join("\n"));
}
