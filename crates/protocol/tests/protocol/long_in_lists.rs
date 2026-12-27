//! `x IN (…)` with many items finds its values whatever the type of `x`,
//! as a short list does.

use std::sync::Arc;

use arneb_connectors::memory::{MemoryCatalog, MemorySchema};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{Field, Schema};
use arrow::util::display::array_value_to_string;

use crate::support::{memory_state, memory_table, State};

/// 2020-01-01 in days since 1970-01-01.
const DAY_0: i32 = 18_262;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// `t`: `i` is 0 to 19 and NULL, and every other column holds the same
/// number in a type of its own.
fn state() -> State {
    let numbers = || (0..20).map(Some).chain([None]);
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("i", Arc::new(numbers().collect::<Int32Array>())),
        (
            "b",
            Arc::new(numbers().map(|n| n.map(i64::from)).collect::<Int64Array>()),
        ),
        (
            "r",
            Arc::new(
                numbers()
                    .map(|n| n.map(|n: i32| n as f32 + 0.5))
                    .collect::<Float32Array>(),
            ),
        ),
        (
            "d",
            Arc::new(
                numbers()
                    .map(|n| n.map(|n| f64::from(n) + 0.5))
                    .collect::<Float64Array>(),
            ),
        ),
        (
            "m",
            Arc::new(
                numbers()
                    .map(|n| n.map(|n| i128::from(n) * 100 + 25))
                    .collect::<Decimal128Array>()
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
        (
            "ts",
            Arc::new(
                numbers()
                    .map(|n| n.map(|n| i64::from(DAY_0 + n) * MICROS_PER_DAY))
                    .collect::<TimestampMicrosecondArray>(),
            ),
        ),
        (
            "dt",
            Arc::new(
                numbers()
                    .map(|n| n.map(|n| DAY_0 + n))
                    .collect::<Date32Array>(),
            ),
        ),
        (
            "s",
            Arc::new(
                numbers()
                    .map(|n| n.map(|n| format!("v{n}")))
                    .collect::<StringArray>(),
            ),
        ),
        (
            "f",
            Arc::new(
                numbers()
                    .map(|n| n.map(|n| n < 5))
                    .collect::<BooleanArray>(),
            ),
        ),
    ];
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let tables = Arc::new(MemorySchema::new());
    tables.register_table(
        "t",
        memory_table(
            schema,
            columns.into_iter().map(|(_, array)| array).collect(),
        ),
    );
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", tables);
    memory_state(vec![("memory", catalog, "default")])
}

/// The one row of `sql`, its cells joined by `|`.
async fn one_row((cm, cr): &State, sql: &str) -> Result<String, String> {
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
                        false => array_value_to_string(c, r).unwrap(),
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
        })
        .collect();
    match rows.as_slice() {
        [row] => Ok(row.clone()),
        other => Err(format!("{} rows", other.len())),
    }
}

/// Runs every `(sql, expected row)` and reports all that differ.
async fn check(cases: Vec<(String, String)>) {
    let state = state();
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        let got = one_row(&state, &sql).await;
        if got.as_ref() != Ok(&expected) {
            wrong.push(format!("{sql}\n  want {expected}\n  got  {got:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The first `n` values of a column, as its literals.
fn items(column: &str, n: i32) -> String {
    (0..n)
        .map(|i| match column {
            "r" | "d" => format!("{i}.5"),
            "m" => format!("{i}.25"),
            "ts" => format!("TIMESTAMP '2020-01-{:02} 00:00:00'", i + 1),
            "dt" => format!("DATE '2020-01-{:02}'", i + 1),
            "s" => format!("'v{i}'"),
            _ => i.to_string(),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The queries that count for how many of the 21 rows `x IN (list)` is
/// true, false and NULL.
fn counts(x: &str, list: &str, expected: [i32; 3]) -> Vec<(String, String)> {
    let [found, not_found, unknown] = expected.map(|n| n.to_string());
    vec![
        (
            format!("SELECT count(*) FROM t WHERE {x} IN ({list})"),
            found,
        ),
        (
            format!("SELECT count(*) FROM t WHERE {x} NOT IN ({list})"),
            not_found,
        ),
        (
            format!("SELECT count(*) FROM t WHERE ({x} IN ({list})) IS NULL"),
            unknown,
        ),
    ]
}

#[tokio::test]
async fn a_list_of_any_length_finds_its_values_in_every_type() {
    let mut cases = Vec::new();
    for column in ["i", "b", "r", "d", "m", "ts", "dt", "s"] {
        // Around the length at which the list is looked up another way.
        for n in [3, 15, 16, 17] {
            let list = items(column, n);
            cases.extend(counts(column, &list, [n, 20 - n, 1]));
            // A NULL in the list leaves every other row open.
            cases.extend(counts(column, &format!("{list}, NULL"), [n, 0, 21 - n]));
        }
    }
    check(cases).await;
}

#[tokio::test]
async fn a_long_list_of_another_type_compares_by_value() {
    let numbers = |n: i32, suffix: &str| {
        (0..n)
            .map(|i| format!("{i}{suffix}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let decimals = format!("{}, 16.5", numbers(16, ".0"));
    let finer_decimals = format!("{}, 16.255", numbers(16, ".250"));
    let cases = [
        counts("i", &decimals, [16, 4, 1]),
        counts("b", &numbers(17, "e0"), [17, 3, 1]),
        // More digits after the point than the column has.
        counts("m", &finer_decimals, [16, 4, 1]),
        counts("CAST(i AS DOUBLE)", &numbers(17, ""), [17, 3, 1]),
        counts("CAST(i AS SMALLINT)", &numbers(17, ""), [17, 3, 1]),
        counts("dt", &items("ts", 17), [17, 3, 1]),
        counts("ts", &items("dt", 17), [17, 3, 1]),
        // Rows 0 to 4 are true.
        counts("f", &["true"; 17].join(", "), [5, 15, 1]),
        counts("f", &["true, false"; 9].join(", "), [20, 0, 1]),
    ];
    check(cases.concat()).await;
}

/// Beside other operators, in the SELECT list, and with a list the planner
/// has to compute.
#[tokio::test]
async fn a_long_list_answers_the_same_wherever_it_stands() {
    let (d, m, r, ts) = (
        items("d", 17),
        items("m", 17),
        items("r", 17),
        items("ts", 17),
    );
    let cases = [
        (
            format!("SELECT count(*) FROM t WHERE i > 9 AND d IN ({d})"),
            "7",
        ),
        (
            format!("SELECT count(*) FROM t WHERE i > 18 OR m IN ({m})"),
            "18",
        ),
        (
            format!("SELECT count(*) FROM t WHERE NOT (i > 18 OR m IN ({m}))"),
            "2",
        ),
        (
            format!("SELECT count(*) FROM (SELECT ts IN ({ts}) AS x FROM t) AS y WHERE x"),
            "17",
        ),
        (
            format!("SELECT count(*) FROM (SELECT ts IN ({ts}) AS x FROM t) AS y WHERE NOT x"),
            "3",
        ),
        (
            format!(
                "SELECT count(*) FROM t WHERE d IN ({}, 16 + 0.5)",
                items("d", 16)
            ),
            "17",
        ),
        (
            format!(
                "SELECT count(*) FROM t \
                 WHERE CASE WHEN r IN ({r}) THEN i > 14 ELSE i > 18 END"
            ),
            "3",
        ),
        (
            format!("SELECT count(*) FROM t AS a JOIN t AS b ON a.m = b.m WHERE a.m IN ({m})"),
            "17",
        ),
        (
            format!("SELECT (SELECT count(*) FROM t WHERE d IN ({d}))"),
            "17",
        ),
    ];
    check(cases.map(|(sql, n)| (sql, n.to_string())).to_vec()).await;
}
