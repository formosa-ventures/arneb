//! Two expressions that look alike are still two expressions: a column of
//! one table and the column of that name in another (`x.v`, `y.v`), the same
//! operands under other parentheses (`(a + b) * c`, `a + b * c`), a string
//! in another case (`'a'`, `'A'`). Each keeps its own value in aggregates,
//! window functions, GROUP BY, HAVING and ORDER BY.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::files::{FilesConnectorFactory, FilesResolver, FILES_CATALOG};
use arneb_connectors::memory::{MemoryCatalog, MemorySchema};
use arneb_connectors::{ConnectorRegistry, StorageRegistry};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{Array, ArrayRef, BooleanArray, Int32Array, StringArray};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use parquet::arrow::ArrowWriter;

use crate::support::{memory_state, memory_table, State};

fn ints(values: &[i32]) -> ArrayRef {
    Arc::new(Int32Array::from(values.to_vec()))
}

fn bools(values: &[bool]) -> ArrayRef {
    Arc::new(BooleanArray::from(values.to_vec()))
}

fn texts(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

/// `x` and `y` have the same column names and other values:
///
/// | x.id | x.k | x.v | x.w |     | y.id | y.k | y.v | y.w |
/// |------|-----|-----|-----|     |------|-----|-----|-----|
/// | 1    | 1   | 10  | 3   |     | 1    | 1   | 1   | 4   |
/// | 2    | 1   | 20  | 1   |     | 2    | 2   | 2   | 3   |
/// | 3    | 2   | 30  | 2   |     | 3    | 3   | 4   | 2   |
/// | 4    | 2   | 45  | 4   |     | 4    | 3   | 8   | 1   |
///
/// and `n` is one table to compute with:
///
/// | id | a | b | c | s  | f | g |
/// |----|---|---|---|----|---|---|
/// | 1  | 1 | 2 | 3 | a  | t | f |
/// | 2  | 4 | 5 | 6 | A  | f | t |
/// | 3  | 7 | 1 | 2 | ab | t | t |
/// | 4  | 2 | 2 | 2 | B  | f | f |
fn state() -> State {
    let tables = Arc::new(MemorySchema::new());
    for (name, columns) in [
        (
            "x",
            vec![
                ("id", ints(&[1, 2, 3, 4])),
                ("k", ints(&[1, 1, 2, 2])),
                ("v", ints(&[10, 20, 30, 45])),
                ("w", ints(&[3, 1, 2, 4])),
            ],
        ),
        (
            "y",
            vec![
                ("id", ints(&[1, 2, 3, 4])),
                ("k", ints(&[1, 2, 3, 3])),
                ("v", ints(&[1, 2, 4, 8])),
                ("w", ints(&[4, 3, 2, 1])),
            ],
        ),
        (
            "n",
            vec![
                ("id", ints(&[1, 2, 3, 4])),
                ("a", ints(&[1, 4, 7, 2])),
                ("b", ints(&[2, 5, 1, 2])),
                ("c", ints(&[3, 6, 2, 2])),
                ("s", texts(&["a", "A", "ab", "B"])),
                ("f", bools(&[true, false, true, false])),
                ("g", bools(&[false, true, true, false])),
            ],
        ),
    ] {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, a)| Field::new(*name, a.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let arrays = columns.into_iter().map(|(_, a)| a).collect();
        tables.register_table(name, memory_table(schema, arrays));
    }
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", tables);
    memory_state(vec![("memory", catalog, "default")])
}

/// The rows of `sql` in order, cells joined by `|` and rows by a space.
async fn run((cm, cr): &State, sql: &str) -> Result<String, String> {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, cm, cr, None, &pool)
        .await
        .map_err(|e| e.to_string())?;
    let rows: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|r| {
                b.columns()
                    .iter()
                    .map(|c| match c.is_null(r) {
                        true => "NULL".to_string(),
                        false => array_value_to_string(c, r).unwrap().replace(' ', ""),
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    Ok(rows.join(" "))
}

/// Runs every `(sql, expected rows)` and reports all that differ.
async fn check(cases: &[(&str, &str)]) {
    let state = state();
    let mut wrong = Vec::new();
    for (sql, want) in cases {
        let got = run(&state, sql).await;
        if got.as_deref() != Ok(*want) {
            wrong.push(format!("{sql}\n  want {want}\n  got  {got:?}"));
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

/// Computes each expression in a query of its own and all of them in one
/// query, and reports every expression whose value is not the same.
async fn check_alone_and_together(expressions: &[&str], from: &str) {
    let state = state();
    let mut alone = Vec::new();
    for e in expressions {
        let sql = format!("SELECT {e} {from}");
        let rows = run(&state, &sql).await;
        alone.push(rows.unwrap_or_else(|error| panic!("{sql}\n  {error}")));
    }
    let sql = format!("SELECT {} {from}", expressions.join(", "));
    let together = run(&state, &sql).await;
    let together = together.unwrap_or_else(|error| panic!("{sql}\n  {error}"));
    let rows: Vec<Vec<&str>> = together
        .split(' ')
        .map(|r| r.split('|').collect())
        .collect();
    let wrong: Vec<String> = expressions
        .iter()
        .enumerate()
        .filter_map(|(i, e)| {
            let column: Vec<&str> = rows.iter().map(|r| r[i]).collect();
            let column = column.join(" ");
            (column != alone[i]).then(|| format!("{e}: alone {}, together {column}", alone[i]))
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "{} of {} wrong {from}\n{}",
        wrong.len(),
        expressions.len(),
        wrong.join("\n")
    );
}

#[tokio::test]
async fn aggregates_read_the_column_of_the_table_they_name() {
    check(&[
        (
            "SELECT sum(x.v), sum(y.v) FROM x JOIN y ON x.id = y.id",
            "105|15",
        ),
        (
            "SELECT sum(y.v), sum(x.v) FROM x JOIN y ON x.id = y.id",
            "15|105",
        ),
        (
            "SELECT max(x.v) - max(y.v) FROM x JOIN y ON x.id = y.id",
            "37",
        ),
        (
            "SELECT sum(x.v - y.v), sum(y.v - x.v) FROM x JOIN y ON x.id = y.id",
            "90|-90",
        ),
        (
            "SELECT count(DISTINCT x.k), count(DISTINCT y.k) FROM x JOIN y ON x.id = y.id",
            "2|3",
        ),
        (
            "SELECT sum(CASE WHEN x.v > 5 THEN x.v END), sum(CASE WHEN y.v > 5 THEN y.v END) \
             FROM x JOIN y ON x.id = y.id",
            "105|8",
        ),
        (
            "SELECT array_agg(x.id ORDER BY x.w), array_agg(x.id ORDER BY y.w) \
             FROM x JOIN y ON x.id = y.id",
            "[2,3,1,4]|[4,3,2,1]",
        ),
        (
            "SELECT sum(p.v), sum(q.v) FROM x p JOIN x q ON p.id = q.id + 1",
            "95|60",
        ),
        (
            "SELECT x.k, sum(x.v), sum(y.v) FROM x JOIN y ON x.id = y.id GROUP BY x.k \
             ORDER BY x.k",
            "1|30|3 2|75|12",
        ),
        (
            "SELECT x.k, sum(x.v), sum(y.v) FROM x JOIN y ON x.id = y.id GROUP BY ROLLUP (x.k) \
             ORDER BY sum(y.v)",
            "1|30|3 2|75|12 NULL|105|15",
        ),
        (
            "SELECT x.k, sum(x.v) FROM x JOIN y ON x.id = y.id GROUP BY x.k \
             HAVING sum(y.v) < 5",
            "1|30",
        ),
        (
            "SELECT x.k FROM x JOIN y ON x.id = y.id GROUP BY x.k \
             HAVING sum(x.v) > 50 AND sum(y.v) > 5",
            "2",
        ),
        (
            "SELECT x.k, min(x.w) FROM x JOIN y ON x.id = y.id GROUP BY x.k ORDER BY min(y.w)",
            "2|2 1|1",
        ),
        (
            "SELECT x.k, rank() OVER (ORDER BY min(x.w)), rank() OVER (ORDER BY min(y.w)) \
             FROM x JOIN y ON x.id = y.id GROUP BY x.k ORDER BY x.k",
            "1|1|2 2|2|1",
        ),
        (
            "SELECT (SELECT sum(x.v) - sum(y.v) FROM x JOIN y ON x.id = y.id)",
            "90",
        ),
        (
            "WITH t AS (SELECT sum(x.v) AS p, sum(y.v) AS q FROM x JOIN y ON x.id = y.id) \
             SELECT p, q FROM t",
            "105|15",
        ),
    ])
    .await;
}

#[tokio::test]
async fn aggregates_keep_their_parentheses_and_the_case_of_their_strings() {
    check(&[
        ("SELECT sum((a + b) * c), sum(a + b * c) FROM n", "87|56"),
        ("SELECT sum(a - (b - c)), sum(a - b - c) FROM n", "17|-9"),
        ("SELECT sum(-(a - b)), sum(-a - b) FROM n", "-4|-24"),
        (
            "SELECT sum(CASE WHEN s = 'a' THEN a END), sum(CASE WHEN s = 'A' THEN a END) FROM n",
            "1|4",
        ),
        (
            "SELECT count(CASE WHEN s LIKE 'a%' THEN 1 END), count(CASE WHEN s LIKE 'A%' THEN 1 END) \
             FROM n",
            "2|1",
        ),
        ("SELECT max(s || 'x'), max(s || 'X') FROM n", "ax|abX"),
        (
            "SELECT count(CASE WHEN f AND (g OR a > 3) THEN 1 END), \
                    count(CASE WHEN f AND g OR a > 3 THEN 1 END) FROM n",
            "1|2",
        ),
        (
            "SELECT count(CASE WHEN NOT (f AND g) THEN 1 END), \
                    count(CASE WHEN NOT f AND g THEN 1 END) FROM n",
            "3|1",
        ),
        // A literal of another type makes another type of sum.
        ("SELECT sum(a * 1), sum(a * 1e0) / 4 FROM n", "14|3.5"),
        (
            "SELECT f, sum((a + b) * c) - sum(a + b * c) FROM n GROUP BY f ORDER BY f",
            "false|22 true|9",
        ),
        (
            "SELECT sum(CASE WHEN s = 'a' THEN a END) FROM n \
             HAVING sum(CASE WHEN s = 'A' THEN a END) = 4",
            "1",
        ),
        (
            "SELECT f, sum(a - (b - c)) FROM n GROUP BY f HAVING sum(a - b - c) < 0 ORDER BY f",
            "false|7",
        ),
        (
            "SELECT f, sum((a + b) * c) FROM n GROUP BY f ORDER BY sum(a - (b - c)) - sum(a - b - c)",
            "true|25 false|62",
        ),
    ])
    .await;
}

#[tokio::test]
async fn an_aggregate_has_one_value_alone_and_beside_others() {
    check_alone_and_together(
        &[
            "sum((a + b) * c)",
            "sum(a + b * c)",
            "sum(a + (b * c))",
            "sum(a - (b - c))",
            "sum(a - b - c)",
            "sum((a - b) - c)",
            "sum(a * (b - c))",
            "sum(a * b - c)",
            "sum(a % (b * c))",
            "sum(a % b * c)",
            "sum(-(a + b))",
            "sum(-a + b)",
            "SUM(A - B - C)",
            "max(CASE WHEN s = 'a' THEN a WHEN s = 'A' THEN b END)",
            "max(CASE WHEN s = 'A' THEN a WHEN s = 'a' THEN b END)",
            "min(s || 'a' || 'B')",
            "min(s || 'A' || 'b')",
            "max(CAST(s AS VARCHAR(1)))",
            "max(CAST(s AS VARCHAR(2)))",
            "count(CASE WHEN f AND (g OR a > 3) THEN 1 END)",
            "count(CASE WHEN (f AND g) OR a > 3 THEN 1 END)",
            "count(CASE WHEN NOT (f OR g) THEN 1 END)",
            "count(CASE WHEN NOT f OR g THEN 1 END)",
            "count(CASE WHEN (a > 3) = f THEN 1 END)",
            "count(CASE WHEN a > 3 THEN f END)",
            "count(a)",
            "count(DISTINCT a)",
            "count(*)",
        ],
        "FROM n",
    )
    .await;
    check_alone_and_together(
        &[
            "sum(x.v)",
            "sum(y.v)",
            "sum(x.v + y.w)",
            "sum(y.v + x.w)",
            "sum(x.v + x.w)",
            "avg(x.w)",
            "avg(y.w)",
            "min(x.w + x.id)",
            "min(y.w + y.id)",
            "min(x.w + y.id)",
            "count(CASE WHEN x.k = y.k THEN x.k END)",
            "count(CASE WHEN x.k = x.k THEN x.k END)",
        ],
        "FROM x JOIN y ON x.id = y.id",
    )
    .await;
}

#[tokio::test]
async fn windows_over_keys_that_look_alike_stay_apart() {
    check(&[
        (
            "SELECT x.id, row_number() OVER (ORDER BY x.w), row_number() OVER (ORDER BY y.w) \
             FROM x JOIN y ON x.id = y.id ORDER BY 1",
            "1|3|4 2|1|3 3|2|2 4|4|1",
        ),
        (
            "SELECT x.id, sum(x.v) OVER (PARTITION BY x.k), sum(x.v) OVER (PARTITION BY y.k) \
             FROM x JOIN y ON x.id = y.id ORDER BY 1",
            "1|30|10 2|30|20 3|75|75 4|75|75",
        ),
        (
            "SELECT id, rank() OVER (ORDER BY a - (b - c)), rank() OVER (ORDER BY a - b - c) \
             FROM n ORDER BY 1",
            "1|1|2 2|3|1 3|4|4 4|1|3",
        ),
        (
            "SELECT id, sum(a) OVER (PARTITION BY f OR (g AND a > b)), \
                    sum(a) OVER (PARTITION BY (f OR g) AND a > b) FROM n ORDER BY 1",
            "1|8|7 2|6|7 3|8|7 4|6|7",
        ),
    ])
    .await;
}

/// ORDER BY a qualified name means that table's column. An output column is
/// meant only by a bare name.
#[tokio::test]
async fn order_by_a_qualified_name_means_that_column() {
    // `x.id` counts up where `y.id` counts down.
    let from = "FROM x JOIN y ON x.id = 5 - y.id";
    let cases = [
        ("SELECT y.id {from} ORDER BY x.id", "4 3 2 1"),
        ("SELECT y.id AS q {from} ORDER BY x.id", "4 3 2 1"),
        ("SELECT y.id {from} ORDER BY x.id DESC", "1 2 3 4"),
        ("SELECT y.id {from} ORDER BY x.id LIMIT 2", "4 3"),
        ("SELECT y.id {from} ORDER BY y.id", "1 2 3 4"),
        ("SELECT y.id, x.id {from} ORDER BY x.id", "4|1 3|2 2|3 1|4"),
        ("SELECT x.id, y.id {from} ORDER BY y.id", "4|1 3|2 2|3 1|4"),
        (
            "SELECT * {from} ORDER BY y.id",
            "4|2|45|4|1|1|1|4 3|2|30|2|2|2|2|3 2|1|20|1|3|3|4|2 1|1|10|3|4|3|8|1",
        ),
        (
            "SELECT y.id, x.* {from} ORDER BY x.id",
            "4|1|1|10|3 3|2|1|20|1 2|3|2|30|2 1|4|2|45|4",
        ),
        // The output column named `id` is another table's, or computed.
        ("SELECT y.id AS id {from} ORDER BY x.id", "4 3 2 1"),
        ("SELECT y.id AS id {from} ORDER BY id", "1 2 3 4"),
        ("SELECT x.v AS id {from} ORDER BY y.id", "45 30 20 10"),
        ("SELECT 9 - x.id AS id {from} ORDER BY x.id", "8 7 6 5"),
        ("SELECT 9 - x.id AS id {from} ORDER BY id", "5 6 7 8"),
        ("SELECT 9 - id AS id FROM x ORDER BY x.id", "8 7 6 5"),
        (
            "SELECT b.id FROM x a JOIN x b ON a.id = 5 - b.id ORDER BY a.id",
            "4 3 2 1",
        ),
        (
            "SELECT y.id, count(*) {from} GROUP BY x.id, y.id ORDER BY x.id",
            "4|1 3|1 2|1 1|1",
        ),
        (
            "SELECT y.k, max(x.id) {from} GROUP BY y.k, x.k ORDER BY x.k DESC, y.k",
            "1|4 2|3 3|2",
        ),
        (
            "SELECT y.id, row_number() OVER (ORDER BY y.id) {from} ORDER BY x.id",
            "4|4 3|3 2|2 1|1",
        ),
        (
            "(SELECT y.id {from} ORDER BY x.id LIMIT 1) UNION ALL \
             (SELECT y.id {from} ORDER BY x.id DESC LIMIT 1)",
            "4 1",
        ),
        ("SELECT DISTINCT y.id {from} ORDER BY y.id", "1 2 3 4"),
        // ORDER BY an aggregate means that aggregate.
        (
            "SELECT f, sum(a) FROM n GROUP BY f ORDER BY sum(b)",
            "true|8 false|6",
        ),
        (
            "SELECT f, sum(a) FROM n GROUP BY f ORDER BY sum(b) DESC",
            "false|6 true|8",
        ),
        (
            "SELECT f, sum(a) AS b FROM n GROUP BY f ORDER BY sum(b)",
            "true|8 false|6",
        ),
        (
            "SELECT f AS p, sum(a) AS q FROM n GROUP BY f ORDER BY max(c)",
            "true|8 false|6",
        ),
        (
            "SELECT s AS p, sum(a) AS q FROM n WHERE a > 1 GROUP BY s ORDER BY count(*), s",
            "A|4 B|2 ab|7",
        ),
    ]
    .map(|(sql, want)| (sql.replace("{from}", from), want));
    let cases: Vec<(&str, &str)> = cases
        .iter()
        .map(|(sql, want)| (sql.as_str(), *want))
        .collect();
    check(&cases).await;
}

/// Two output columns of one name that compute different values: the name in
/// ORDER BY does not say which of them, alone or inside an expression.
#[tokio::test]
async fn order_by_a_name_of_two_different_output_columns_is_ambiguous() {
    let state = state();
    let from = "FROM x JOIN y ON x.id = 5 - y.id";
    let mut wrong = Vec::new();
    for sql in [
        "SELECT y.v, x.v {from} ORDER BY v",
        "SELECT y.v, x.v {from} ORDER BY V DESC",
        "SELECT y.v, x.v {from} ORDER BY v + 0",
        "SELECT y.v, x.v {from} ORDER BY -v",
        "SELECT y.v, x.v {from} ORDER BY CASE WHEN v > 2 THEN 1 ELSE 0 END, y.v",
        "SELECT y.v, x.v {from} ORDER BY x.id, v",
        "SELECT y.v, x.v {from} ORDER BY v LIMIT 1",
        "SELECT x.v, x.v, y.v {from} ORDER BY v",
        "SELECT * {from} ORDER BY v",
        "SELECT * {from} ORDER BY v + 0",
        "SELECT DISTINCT y.v, x.v {from} ORDER BY v",
        "SELECT DISTINCT y.v, x.v {from} ORDER BY v + 0",
        "SELECT max(y.v) AS v, x.v {from} GROUP BY x.v ORDER BY v",
        "SELECT max(y.v) AS v, x.v {from} GROUP BY x.v ORDER BY v + 0",
        "SELECT row_number() OVER (ORDER BY y.v) AS v, x.v {from} ORDER BY v",
        // One table, and an alias that is the name of another item.
        "SELECT id AS v, v FROM x ORDER BY v",
        "SELECT id AS v, v FROM x ORDER BY v + 0",
        "SELECT *, 9 - id AS id FROM x ORDER BY id",
        "SELECT v + w AS v, w + v AS v FROM x ORDER BY v",
        "SELECT unnest(ARRAY[2, 1]), unnest(ARRAY[3, 4]) FROM x ORDER BY unnest",
        "SELECT (SELECT max(v) FROM y WHERE y.k = x.k) AS m, \
         (SELECT min(v) FROM y WHERE y.k = x.k) AS m FROM x ORDER BY m",
        // The ORDER BY of one SELECT of a set operation.
        "(SELECT id AS v, v FROM x ORDER BY v LIMIT 1) UNION ALL SELECT 0, 0",
    ] {
        let sql = sql.replace("{from}", from);
        match run(&state, &sql).await {
            Err(e) if e.contains("ambiguous column reference: ") => {}
            got => wrong.push(format!("{sql}\n  {got:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Two output columns of one name that compute the same are one value, and a
/// name that only one output column has is that one, whatever FROM has.
#[tokio::test]
async fn order_by_a_name_that_means_one_value_is_accepted() {
    let from = "FROM x JOIN y ON x.id = 5 - y.id";
    let cases = [
        (
            "SELECT v, v FROM x ORDER BY v DESC",
            "45|45 30|30 20|20 10|10",
        ),
        ("SELECT v, v FROM x ORDER BY -v", "45|45 30|30 20|20 10|10"),
        (
            "SELECT x.v, v FROM x ORDER BY -v",
            "45|45 30|30 20|20 10|10",
        ),
        (
            "SELECT DISTINCT v, v FROM x ORDER BY v",
            "10|10 20|20 30|30 45|45",
        ),
        (
            "SELECT v + 1 AS q, x.v + 1 AS q FROM x ORDER BY 0 - q LIMIT 2",
            "46|46 31|31",
        ),
        (
            "SELECT k, count(*) AS n, count(*) AS n FROM x WHERE id > 1 GROUP BY k ORDER BY n, k",
            "1|1|1 2|2|2",
        ),
        ("SELECT y.v, x.v {from} ORDER BY x.v", "8|10 4|20 2|30 1|45"),
        ("SELECT y.v, x.v {from} ORDER BY 1", "1|45 2|30 4|20 8|10"),
        (
            "SELECT y.v, x.v {from} ORDER BY x.v + 0",
            "8|10 4|20 2|30 1|45",
        ),
        ("SELECT id AS v, v FROM x ORDER BY x.v DESC LIMIT 1", "4|45"),
        // FROM has two columns `v`, the SELECT list one.
        ("SELECT y.v {from} ORDER BY v", "1 2 4 8"),
        ("SELECT y.v {from} ORDER BY -v", "8 4 2 1"),
        (
            "SELECT y.v AS a, x.id AS v {from} ORDER BY v",
            "8|1 4|2 2|3 1|4",
        ),
        // Other names may be given twice.
        (
            "SELECT x.id, y.v, x.v {from} ORDER BY id",
            "1|8|10 2|4|20 3|2|30 4|1|45",
        ),
        (
            "SELECT unnest(ARRAY[2, 1]), unnest(ARRAY[2, 1]) FROM x WHERE id = 1 ORDER BY unnest",
            "1|1 2|2",
        ),
        (
            "SELECT (SELECT max(v) FROM y WHERE y.k = x.k) AS m, \
             (SELECT max(v) FROM y WHERE y.k = x.k) AS m, id FROM x ORDER BY m DESC, id",
            "2|2|3 2|2|4 1|1|1 1|1|2",
        ),
        // The argument of an aggregate names a column of FROM.
        (
            "SELECT k, max(id) AS id, min(id) AS id FROM x GROUP BY k ORDER BY sum(id) DESC",
            "2|4|3 1|2|1",
        ),
    ]
    .map(|(sql, want)| (sql.replace("{from}", from), want));
    let cases: Vec<(&str, &str)> = cases
        .iter()
        .map(|(sql, want)| (sql.as_str(), *want))
        .collect();
    check(&cases).await;
}

/// A column that is neither grouped nor aggregated is refused, also when a
/// grouped column of another table has its name.
#[tokio::test]
async fn a_grouped_column_does_not_stand_for_another_of_its_name() {
    let state = state();
    let mut accepted = Vec::new();
    for sql in [
        "SELECT y.v, count(*) FROM x JOIN y ON x.id = y.id GROUP BY x.v",
        "SELECT y.v AS q, count(*) FROM x JOIN y ON x.id = y.id GROUP BY x.v",
        "SELECT y.v + 0, count(*) FROM x JOIN y ON x.id = y.id GROUP BY x.v",
        "SELECT x.v, y.v FROM x LEFT JOIN y ON x.id = y.id + 1 GROUP BY x.v",
        "SELECT x.v, count(*) FROM x JOIN y ON x.id = y.id GROUP BY x.v HAVING y.v > 0",
        "SELECT x.v, count(*) FROM x JOIN y ON x.id = y.id GROUP BY x.v ORDER BY y.v",
        "SELECT x.v, row_number() OVER (ORDER BY y.v) FROM x JOIN y ON x.id = y.id GROUP BY x.v",
        "SELECT DISTINCT x.v FROM x JOIN y ON x.id = y.id ORDER BY y.v",
    ] {
        match run(&state, sql).await {
            Ok(rows) => accepted.push(format!("{sql}\n  returned {rows}")),
            Err(e) if e.contains("y.v") || e.contains("must appear in select list") => {}
            Err(e) => accepted.push(format!("{sql}\n  failed without naming y.v: {e}")),
        }
    }
    assert!(accepted.is_empty(), "{}", accepted.join("\n"));

    // One column, named with and without its table.
    check(&[
        ("SELECT v FROM x GROUP BY x.v ORDER BY x.v", "10 20 30 45"),
        ("SELECT x.v FROM x GROUP BY v ORDER BY v", "10 20 30 45"),
        (
            "SELECT x.k, sum(v) FROM x GROUP BY k ORDER BY x.k",
            "1|30 2|75",
        ),
        (
            "SELECT k, sum(x.v) FROM x GROUP BY x.k ORDER BY k DESC",
            "2|75 1|30",
        ),
        (
            "SELECT x.k, y.k, count(*) FROM x JOIN y ON x.id = y.id GROUP BY y.k, x.k \
             ORDER BY y.k, x.k",
            "1|1|1 1|2|1 2|3|2",
        ),
        (
            "SELECT id, count(*) FROM x JOIN y USING (id) GROUP BY id ORDER BY id",
            "1|1 2|1 3|1 4|1",
        ),
    ])
    .await;
}

/// A row of a table with the columns `id`, `k` and `v`.
#[derive(Clone, Copy)]
struct Row {
    id: i32,
    k: Option<i32>,
    v: i32,
}

/// Two tables with the same column names. Some keys are NULL, and each
/// table has keys the other has not.
fn keyed_rows() -> (Vec<Row>, Vec<Row>) {
    let left = (0..60).map(|i| Row {
        id: i,
        k: (i % 9 != 0).then_some(i % 8),
        v: i % 5 - 1,
    });
    let right = (0..45).map(|i| Row {
        id: 100 + i,
        k: (i % 10 != 3).then_some(i % 7 + 2),
        v: i % 6,
    });
    (left.collect(), right.collect())
}

fn write_parquet(dir: &Path, table: &str, rows: &[Row]) {
    let columns: [(&str, ArrayRef); 3] = [
        (
            "id",
            Arc::new(rows.iter().map(|r| Some(r.id)).collect::<Int32Array>()),
        ),
        (
            "k",
            Arc::new(rows.iter().map(|r| r.k).collect::<Int32Array>()),
        ),
        (
            "v",
            Arc::new(rows.iter().map(|r| Some(r.v)).collect::<Int32Array>()),
        ),
    ];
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

/// Grouping by the join key of one table is not grouping by the other's:
/// they differ where an outer join found no match. The planner may add up
/// one table before the join, which it decides by the row counts of files.
#[tokio::test]
async fn a_join_grouped_by_either_key_keeps_its_groups() {
    let dir = tempfile::tempdir().unwrap();
    let (left, right) = keyed_rows();
    write_parquet(dir.path(), "l", &left);
    write_parquet(dir.path(), "r", &right);
    let storage = Arc::new(StorageRegistry::new());
    let cm = CatalogManager::new("memory", "default")
        .with_file_resolver(Arc::new(FilesResolver::new(storage.clone())), None);
    let registry = ConnectorRegistry::new();
    registry.register(FILES_CATALOG, Arc::new(FilesConnectorFactory::new(storage)));
    let state: State = (Arc::new(cm), Arc::new(registry));

    type Pair = (Option<Row>, Option<Row>);
    let matched = |l: &Row, r: &Row| l.k.is_some() && l.k == r.k;
    let mut wrong = Vec::new();
    let mut total = 0;
    for kind in ["JOIN", "LEFT JOIN", "RIGHT JOIN"] {
        let mut pairs: Vec<Pair> = Vec::new();
        for l in &left {
            for r in right.iter().filter(|r| matched(l, r)) {
                pairs.push((Some(*l), Some(*r)));
            }
        }
        if kind == "LEFT JOIN" {
            let alone = left.iter().filter(|l| !right.iter().any(|r| matched(l, r)));
            pairs.extend(alone.map(|l| (Some(*l), None)));
        }
        if kind == "RIGHT JOIN" {
            let alone = right.iter().filter(|r| !left.iter().any(|l| matched(l, r)));
            pairs.extend(alone.map(|r| (None, Some(*r))));
        }
        for key in ["x", "y"] {
            for table in ["x", "y"] {
                let side = |pair: &Pair, name: &str| if name == "x" { pair.0 } else { pair.1 };
                // Of each group: the number of rows, and the values of `v`.
                let mut groups = BTreeMap::<Option<i32>, (usize, Vec<i32>)>::new();
                for pair in &pairs {
                    let group = groups.entry(side(pair, key).and_then(|r| r.k)).or_default();
                    group.0 += 1;
                    group.1.extend(side(pair, table).map(|r| r.v));
                }
                let text = |n: Option<i32>| n.map_or("NULL".to_string(), |n| n.to_string());
                let sum = |v: &[i32]| text((!v.is_empty()).then(|| v.iter().sum()));
                let min = |v: &[i32]| text(v.iter().min().copied());
                type Value<'a> = Box<dyn Fn(&(usize, Vec<i32>)) -> String + 'a>;
                let selects: [(String, Value); 5] = [
                    (format!("sum({table}.v)"), Box::new(|g| sum(&g.1))),
                    (
                        format!("count({table}.v)"),
                        Box::new(|g| g.1.len().to_string()),
                    ),
                    (
                        format!("count({table}.v), sum({table}.v)"),
                        Box::new(|g| format!("{}|{}", g.1.len(), sum(&g.1))),
                    ),
                    (
                        format!("min({table}.v), count(*)"),
                        Box::new(|g| format!("{}|{}", min(&g.1), g.0)),
                    ),
                    ("count(*)".to_string(), Box::new(|g| g.0.to_string())),
                ];
                for (aggregates, value) in selects {
                    let sql = format!(
                        "SELECT {key}.k, {aggregates} FROM '{dir}/l.parquet' x \
                         {kind} '{dir}/r.parquet' y ON x.k = y.k GROUP BY {key}.k",
                        dir = dir.path().display()
                    );
                    let mut want: Vec<String> = groups
                        .iter()
                        .map(|(k, group)| format!("{}|{}", text(*k), value(group)))
                        .collect();
                    want.sort_unstable();
                    let got = run(&state, &sql).await.map(|rows| {
                        let mut rows: Vec<String> = rows.split(' ').map(String::from).collect();
                        rows.sort_unstable();
                        rows
                    });
                    total += 1;
                    if got.as_ref() != Ok(&want) {
                        wrong.push(format!("{sql}\n  want {want:?}\n  got  {got:?}"));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {total} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// ORDER BY of a set operation may repeat an expression of its first SELECT.
#[tokio::test]
async fn a_set_operation_sorts_by_what_its_first_select_computes() {
    check(&[
        (
            "SELECT a.id, b.id FROM x a, x b WHERE a.id + b.id = 5 \
             UNION ALL SELECT 9, 0 ORDER BY b.id LIMIT 2",
            "9|0 4|1",
        ),
        (
            "SELECT k, sum(v) AS s FROM x GROUP BY k UNION ALL SELECT 9, 50 ORDER BY sum(v)",
            "1|30 9|50 2|75",
        ),
        (
            "SELECT id, v + w * k, (v + w) * k FROM x \
             UNION ALL SELECT 9, 99, 0 ORDER BY (v + w) * k DESC, 1",
            "4|53|98 3|34|64 2|21|21 1|13|13 9|99|0",
        ),
    ])
    .await;
}

/// The planner's own rewrites keep the columns of two tables apart: a MAX or
/// MIN subquery over a table of the query, which becomes a window, and an
/// aggregate computed below a join.
#[tokio::test]
async fn rewrites_keep_columns_of_one_name_apart() {
    check(&[
        (
            "SELECT x.id, y.id FROM y, x WHERE y.v = (SELECT max(v) FROM y) ORDER BY x.id",
            "1|4 2|4 3|4 4|4",
        ),
        (
            "SELECT x.id, y.v FROM x JOIN y ON x.k = y.k \
             WHERE y.v = (SELECT min(v) FROM y) ORDER BY x.id",
            "1|1 2|1",
        ),
        (
            "SELECT k, count(v), sum(v) FROM (SELECT b.k, a.v FROM y b JOIN x a ON a.k = b.k) q \
             GROUP BY k ORDER BY k",
            "1|2|30 2|2|75",
        ),
        (
            "SELECT grouping(x.k), grouping(y.k), count(*) FROM x JOIN y ON x.id = y.id \
             GROUP BY ROLLUP (x.k, y.k) ORDER BY 1, 2, 3",
            "0|0|1 0|0|1 0|0|2 0|1|2 0|1|2 1|1|4",
        ),
        // `*` is the columns of FROM, not those the planner adds.
        (
            "SELECT * FROM x WHERE v > (SELECT max(y.v) * 8 FROM y WHERE y.id = x.id) ORDER BY id",
            "1|1|10|3 2|1|20|1",
        ),
    ])
    .await;
}

/// HAVING without GROUP BY makes one group of all rows.
#[tokio::test]
async fn having_alone_groups_all_rows() {
    check(&[
        ("SELECT 1 FROM x HAVING 1 = 0", ""),
        ("SELECT 1 FROM x HAVING 1 = 1", "1"),
        ("SELECT 1 FROM x HAVING sum(v) > 100", "1"),
    ])
    .await;
}
