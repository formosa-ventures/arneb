//! A subquery test joined to another condition by OR, over a join: every
//! column of the result holds its own values, whatever order each half of the
//! OR joins the tables in. The tables are Parquet files because the planner
//! picks a join order from the row counts they report.

use std::path::Path;
use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::files::{FilesConnectorFactory, FilesResolver, FILES_CATALOG};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::{ConnectorRegistry, StorageRegistry};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use parquet::arrow::ArrowWriter;

use crate::support::State;

const LEFT_ROWS: i64 = 300;
const RIGHT_ROWS: i64 = 250;

/// A row of the left table: `lid` counts up, `lk` joins, `la` has 7 values.
fn left(i: i64) -> [i64; 3] {
    [i, i % 25, i % 7]
}

/// A row of the right table: `oid` never equals an `lid`.
fn right(i: i64) -> [i64; 3] {
    [5000 + i, i % 25, i % 11]
}

/// The left-table ids the subquery returns.
fn in_subquery(lid: i64) -> bool {
    lid % 37 == 0
}

fn write(dir: &Path, table: &str, columns: Vec<(&str, ArrayRef)>) {
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, a)| Field::new(*name, a.data_type().clone(), false))
            .collect::<Vec<_>>(),
    ));
    let arrays = columns.into_iter().map(|(_, a)| a).collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let file = std::fs::File::create(dir.join(format!("{table}.parquet"))).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn column(rows: i64, value: impl Fn(i64) -> i64) -> ArrayRef {
    Arc::new((0..rows).map(value).collect::<Int64Array>())
}

/// - `l(lid, lk, la)` and `o(oid, ok, ov)`: no column name twice
/// - `a(id, k, v)` and `b(id, k, v)`: the same rows under the same names
/// - `w(wid, wk, name)`: the right table with a text column
/// - `q(qid)`: the ids the subquery returns
fn dataset() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (table, names) in [("l", ["lid", "lk", "la"]), ("a", ["id", "k", "v"])] {
        let columns = (0..3).map(|c| (names[c], column(LEFT_ROWS, move |i| left(i)[c])));
        write(dir.path(), table, columns.collect());
    }
    for (table, names) in [("o", ["oid", "ok", "ov"]), ("b", ["id", "k", "v"])] {
        let columns = (0..3).map(|c| (names[c], column(RIGHT_ROWS, move |i| right(i)[c])));
        write(dir.path(), table, columns.collect());
    }
    let name: ArrayRef = Arc::new(
        (0..RIGHT_ROWS)
            .map(|i| Some(format!("w{}", right(i)[2])))
            .collect::<StringArray>(),
    );
    write(
        dir.path(),
        "w",
        vec![
            ("wid", column(RIGHT_ROWS, |i| right(i)[0])),
            ("wk", column(RIGHT_ROWS, |i| right(i)[1])),
            ("name", name),
        ],
    );
    let ids = (0..LEFT_ROWS).filter(|i| in_subquery(*i)).count() as i64;
    write(dir.path(), "q", vec![("qid", column(ids, |i| i * 37))]);
    dir
}

/// Reads and writes files, and tables in memory.
fn state() -> State {
    let storage = Arc::new(StorageRegistry::new());
    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", Arc::new(MemorySchema::new()));
    let cm = CatalogManager::new("memory", "default")
        .with_file_resolver(Arc::new(FilesResolver::new(storage.clone())), None)
        .with_file_writes(true);
    cm.register_catalog("memory", memory.clone());
    let registry = ConnectorRegistry::new();
    registry.register(FILES_CATALOG, Arc::new(FilesConnectorFactory::new(storage)));
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory, "default")),
    );
    (Arc::new(cm), Arc::new(registry))
}

/// The rows of `sql` as text, sorted, or the error.
async fn sorted_rows((cm, cr): &State, sql: &str) -> Result<Vec<String>, String> {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, cm, cr, None, &pool)
        .await
        .map_err(|e| e.to_string())?;
    let mut rows: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| {
                b.columns()
                    .iter()
                    .map(|c| match c.is_null(r) {
                        true => "NULL".to_string(),
                        false => array_value_to_string(c, r).unwrap(),
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    rows.sort_unstable();
    Ok(rows)
}

/// Every pair the join makes that `keep` accepts, written by `row`.
fn joined(
    keep: impl Fn(&[i64; 3], &[i64; 3]) -> bool,
    row: impl Fn(&[i64; 3], &[i64; 3]) -> String,
) -> Vec<String> {
    let mut rows = Vec::new();
    for l in (0..LEFT_ROWS).map(left) {
        for r in (0..RIGHT_ROWS).map(right) {
            if l[1] == r[1] && keep(&l, &r) {
                rows.push(row(&l, &r));
            }
        }
    }
    rows.sort_unstable();
    rows
}

/// What `sql` got wrong, if anything.
async fn difference(state: &State, sql: &str, want: &[String]) -> Option<String> {
    let got = match sorted_rows(state, sql).await {
        Ok(got) if got == want => return None,
        Ok(got) => got,
        Err(e) => return Some(format!("{sql}\n  failed: {e}")),
    };
    let extra = got.iter().find(|row| !want.contains(row));
    let missing = want.iter().find(|row| !got.contains(row));
    Some(format!(
        "{sql}\n  {} rows, want {}; not wanted: {extra:?}; missing: {missing:?}",
        got.len(),
        want.len()
    ))
}

/// Runs each query and reports all that differ from the nested-loop answer.
async fn check(cases: Vec<(String, Vec<String>)>) {
    let state = state();
    let total = cases.len();
    let mut wrong = Vec::new();
    for (sql, want) in &cases {
        assert!(
            !want.is_empty(),
            "a query that returns nothing shows nothing: {sql}"
        );
        wrong.extend(difference(&state, sql, want).await);
    }
    assert!(
        wrong.is_empty(),
        "{} of {total} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// `tables` and their join condition, written in every form of an inner join.
fn from_clauses(l: &str, r: &str, on: &str) -> Vec<(String, String)> {
    vec![
        (format!("{l} JOIN {r} ON {on}"), String::new()),
        (format!("{r} JOIN {l} ON {on}"), String::new()),
        (format!("{l}, {r}"), format!("{on} AND ")),
        (format!("{r}, {l}"), format!("{on} AND ")),
    ]
}

/// A condition as SQL, and as a test of a joined pair.
type Condition = (String, Box<dyn Fn(&[i64; 3], &[i64; 3]) -> bool>);

/// Each way to ask whether `id` is one of the subquery's rows.
fn subquery_tests(dir: &str, id: &str) -> Vec<Condition> {
    let q = format!("'{dir}/q.parquet'");
    vec![
        (
            format!("{id} IN (SELECT qid FROM {q})"),
            Box::new(|l: &[i64; 3], _: &[i64; 3]| in_subquery(l[0])),
        ),
        (
            format!("{id} NOT IN (SELECT qid FROM {q})"),
            Box::new(|l: &[i64; 3], _: &[i64; 3]| !in_subquery(l[0])),
        ),
        (
            format!("EXISTS (SELECT 1 FROM {q} q WHERE q.qid = {id})"),
            Box::new(|l: &[i64; 3], _: &[i64; 3]| in_subquery(l[0])),
        ),
        (
            format!("NOT EXISTS (SELECT 1 FROM {q} q WHERE q.qid = {id})"),
            Box::new(|l: &[i64; 3], _: &[i64; 3]| !in_subquery(l[0])),
        ),
    ]
}

/// Conditions that make one table or the other the smaller one.
fn plain_tests(left_id: &str, left_value: &str, right_id: &str) -> Vec<Condition> {
    vec![
        (
            format!("{left_id} = 3"),
            Box::new(|l: &[i64; 3], _: &[i64; 3]| l[0] == 3),
        ),
        (
            format!("{left_value} = 3"),
            Box::new(|l: &[i64; 3], _: &[i64; 3]| l[2] == 3),
        ),
        (
            format!("{right_id} = 5003"),
            Box::new(|_: &[i64; 3], r: &[i64; 3]| r[0] == 5003),
        ),
    ]
}

/// Every FROM clause × subquery test × plain test, in both orders of the OR.
fn either_or_cases(
    dir: &str,
    tables: (&str, &str),
    on: &str,
    names: (&str, &str, &str),
    select: &str,
    row: impl Fn(&[i64; 3], &[i64; 3]) -> String,
) -> Vec<(String, Vec<String>)> {
    let (left_id, left_value, right_id) = names;
    let mut cases = Vec::new();
    for (from, joined_by) in from_clauses(tables.0, tables.1, on) {
        for (subquery, in_q) in subquery_tests(dir, left_id) {
            for (plain, is_plain) in plain_tests(left_id, left_value, right_id) {
                let want = joined(|l, r| in_q(l, r) || is_plain(l, r), &row);
                for either in [
                    format!("{subquery} OR {plain}"),
                    format!("{plain} OR {subquery}"),
                ] {
                    cases.push((
                        format!("SELECT {select} FROM {from} WHERE {joined_by}({either})"),
                        want.clone(),
                    ));
                }
            }
        }
    }
    cases
}

#[tokio::test]
async fn columns_with_names_of_their_own_keep_their_values() {
    let data = dataset();
    let dir = data.path().display().to_string();
    check(either_or_cases(
        &dir,
        (
            &format!("'{dir}/l.parquet' l"),
            &format!("'{dir}/o.parquet' o"),
        ),
        "l.lk = o.ok",
        ("l.lid", "l.la", "o.oid"),
        "l.lid, o.oid, l.la, o.ov",
        |l, r| format!("{}|{}|{}|{}", l[0], r[0], l[2], r[2]),
    ))
    .await;
}

#[tokio::test]
async fn columns_that_share_their_names_keep_their_values() {
    let data = dataset();
    let dir = data.path().display().to_string();
    check(either_or_cases(
        &dir,
        (
            &format!("'{dir}/a.parquet' a"),
            &format!("'{dir}/b.parquet' b"),
        ),
        "a.k = b.k",
        ("a.id", "a.v", "b.id"),
        "a.id, b.id, a.v, b.v",
        |l, r| format!("{}|{}|{}|{}", l[0], r[0], l[2], r[2]),
    ))
    .await;
}

/// The tables differ in their column types too, so a column in the wrong
/// place is a failure of the query and not only a wrong value.
#[tokio::test]
async fn columns_of_different_types_keep_their_values() {
    let data = dataset();
    let dir = data.path().display().to_string();
    check(either_or_cases(
        &dir,
        (
            &format!("'{dir}/l.parquet' l"),
            &format!("'{dir}/w.parquet' w"),
        ),
        "l.lk = w.wk",
        ("l.lid", "l.la", "w.wid"),
        "w.name, l.lid, w.wid",
        |l, r| format!("w{}|{}|{}", r[2], l[0], r[0]),
    ))
    .await;
}

#[tokio::test]
async fn every_reader_of_the_joined_columns_gets_them_in_their_place() {
    let data = dataset();
    let dir = data.path().display().to_string();
    let from = format!("'{dir}/l.parquet' l JOIN '{dir}/o.parquet' o ON l.lk = o.ok");
    let either = format!("l.lid IN (SELECT qid FROM '{dir}/q.parquet') OR l.lid = 3");
    let keep = |l: &[i64; 3], _: &[i64; 3]| in_subquery(l[0]) || l[0] == 3;
    let kept: Vec<(i64, i64)> = (0..LEFT_ROWS)
        .map(left)
        .flat_map(|l| (0..RIGHT_ROWS).map(right).map(move |r| (l, r)))
        .filter(|(l, r)| l[1] == r[1] && keep(l, r))
        .map(|(l, r)| (l[0], r[0]))
        .collect();
    let sum = |values: Vec<i64>| values.iter().sum::<i64>();
    let mut cases = vec![
        // `*` lists the columns of the FROM clause in its order.
        (
            format!("SELECT * FROM {from} WHERE {either}"),
            joined(keep, |l, r| {
                format!("{}|{}|{}|{}|{}|{}", l[0], l[1], l[2], r[0], r[1], r[2])
            }),
        ),
        (
            format!("SELECT count(*), sum(l.lid), sum(o.oid) FROM {from} WHERE {either}"),
            vec![format!(
                "{}|{}|{}",
                kept.len(),
                sum(kept.iter().map(|(l, _)| *l).collect()),
                sum(kept.iter().map(|(_, r)| *r).collect())
            )],
        ),
        // Three conditions make two unions, one inside the other.
        (
            format!("SELECT l.lid, o.oid FROM {from} WHERE {either} OR o.oid = 5004"),
            joined(
                |l, r| keep(l, r) || r[0] == 5004,
                |l, r| format!("{}|{}", l[0], r[0]),
            ),
        ),
        // The union feeds a join of its own.
        (
            format!(
                "SELECT l.lid, o.oid, a.v FROM {from} JOIN '{dir}/a.parquet' a ON a.id = l.lid \
                 WHERE {either}"
            ),
            joined(keep, |l, r| format!("{}|{}|{}", l[0], r[0], l[2])),
        ),
        (
            format!("SELECT x.oid, x.lid FROM (SELECT * FROM {from} WHERE {either}) x"),
            joined(keep, |l, r| format!("{}|{}", r[0], l[0])),
        ),
    ];
    let mut per_id = std::collections::BTreeMap::<i64, i64>::new();
    for (l, r) in &kept {
        *per_id.entry(*l).or_default() += r;
    }
    let mut groups: Vec<String> = per_id.iter().map(|(l, sum)| format!("{l}|{sum}")).collect();
    groups.sort_unstable();
    cases.push((
        format!("SELECT l.lid, sum(o.oid) FROM {from} WHERE {either} GROUP BY l.lid"),
        groups,
    ));
    check(cases).await;
}

/// A statement that stores the rows of such a query stores every value in
/// its own column.
#[tokio::test]
async fn stored_rows_have_their_values_in_place() {
    let data = dataset();
    let dir = data.path().display().to_string();
    let query = format!(
        "SELECT l.lid, o.oid FROM '{dir}/l.parquet' l JOIN '{dir}/o.parquet' o ON l.lk = o.ok \
         WHERE l.lid IN (SELECT qid FROM '{dir}/q.parquet') OR l.lid = 3"
    );
    let want = joined(
        |l, _| in_subquery(l[0]) || l[0] == 3,
        |l, r| format!("{}|{}", l[0], r[0]),
    );
    let state = state();
    for statement in [
        format!("CREATE TABLE created AS {query}"),
        "CREATE TABLE filled (lid BIGINT, oid BIGINT)".to_string(),
        format!("INSERT INTO filled {query}"),
        format!("COPY ({query}) TO '{dir}/copied.parquet'"),
    ] {
        sorted_rows(&state, &statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    let copied = format!("'{dir}/copied.parquet'");
    let mut wrong = Vec::new();
    for table in ["created", "filled", &copied] {
        wrong.extend(difference(&state, &format!("SELECT lid, oid FROM {table}"), &want).await);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
