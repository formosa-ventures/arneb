//! An outer join under a condition that no row filled with NULLs passes is an
//! inner join: `f LEFT JOIN r ... WHERE r.v > 2`. As one it can be reordered,
//! and dynamic filters cross it. A condition that such a row may pass
//! (`r.v IS NULL`) keeps the outer join. The tables are Parquet files because
//! the planner picks a join order from the row counts they report.

use std::path::Path;
use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::files::{FilesConnectorFactory, FilesResolver, FILES_CATALOG};
use arneb_connectors::{ConnectorRegistry, StorageRegistry};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use parquet::arrow::ArrowWriter;

use crate::support::State;

const F_ROWS: i64 = 400;
const R_ROWS: i64 = 60;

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

fn column(rows: i64, value: impl Fn(i64) -> Option<i64>) -> ArrayRef {
    Arc::new((0..rows).map(value).collect::<Int64Array>())
}

fn texts(rows: i64, value: impl Fn(i64) -> Option<String>) -> ArrayRef {
    Arc::new((0..rows).map(value).collect::<StringArray>())
}

/// - `f(id, k, v)`: `k` 0 to 79, `v` 0 to 8 and NULL
/// - `r(id, k, v, s, d)`: `k` 40 to 99, so that rows of both tables have no
///   match; every other column has NULLs of its own
/// - `d(id, name)`: 6 rows, whose `id` is `r.d`
fn state(dir: &Path) -> State {
    let unless = |null: bool, v: i64| (!null).then_some(v);
    write(
        dir,
        "f",
        vec![
            ("id", column(F_ROWS, Some)),
            ("k", column(F_ROWS, |i| Some(i % 80))),
            ("v", column(F_ROWS, |i| unless(i % 10 == 9, i % 10))),
        ],
    );
    write(
        dir,
        "r",
        vec![
            ("id", column(R_ROWS, |i| Some(1000 + i))),
            ("k", column(R_ROWS, |i| Some(40 + i))),
            ("v", column(R_ROWS, |i| unless(i % 7 == 6, i % 7))),
            (
                "s",
                texts(R_ROWS, |i| {
                    (i % 5 != 4).then(|| format!("{}x", ["a", "b"][i as usize % 2]))
                }),
            ),
            ("d", column(R_ROWS, |i| unless(i % 9 == 8, i % 9))),
        ],
    );
    write(
        dir,
        "d",
        vec![
            ("id", column(6, Some)),
            ("name", texts(6, |i| Some(format!("d{i}")))),
        ],
    );
    let storage = Arc::new(StorageRegistry::new());
    let cm = CatalogManager::new("memory", "default")
        .with_file_resolver(Arc::new(FilesResolver::new(storage.clone())), None);
    let registry = ConnectorRegistry::new();
    registry.register(FILES_CATALOG, Arc::new(FilesConnectorFactory::new(storage)));
    (Arc::new(cm), Arc::new(registry))
}

struct Tables {
    dir: tempfile::TempDir,
    state: State,
}

impl Tables {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let state = state(dir.path());
        Self { dir, state }
    }

    /// `sql` with `{f}`, `{r}` and `{d}` for the files.
    fn sql(&self, sql: &str) -> String {
        ["f", "r", "d"].iter().fold(sql.to_string(), |sql, t| {
            let file = self.dir.path().join(format!("{t}.parquet"));
            sql.replace(&format!("{{{t}}}"), &format!("'{}'", file.display()))
        })
    }

    /// The rows of `sql`, sorted.
    async fn rows(&self, sql: &str) -> Vec<Vec<String>> {
        let sql = self.sql(sql);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let (cm, cr) = &self.state;
        let (_plan, batches) = arneb_protocol::__private::execute_query(&sql, cm, cr, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let cell = |c: &ArrayRef, r: usize| match c.is_null(r) {
            true => "NULL".to_string(),
            false => array_value_to_string(c, r).unwrap(),
        };
        let mut rows: Vec<Vec<String>> = batches
            .iter()
            .flat_map(|b| {
                (0..b.num_rows()).map(|r| b.columns().iter().map(|c| cell(c, r)).collect())
            })
            .collect();
        rows.sort();
        rows
    }

    /// The plan of `sql`, as EXPLAIN prints it.
    async fn plan(&self, sql: &str) -> String {
        let rows = self.rows_in_order(&format!("EXPLAIN {sql}")).await;
        rows.join("\n")
    }

    async fn rows_in_order(&self, sql: &str) -> Vec<String> {
        let sql = self.sql(sql);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let (cm, cr) = &self.state;
        let (_plan, batches) = arneb_protocol::__private::execute_query(&sql, cm, cr, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        batches
            .iter()
            .flat_map(|b| (0..b.num_rows()).map(|r| array_value_to_string(b.column(0), r).unwrap()))
            .collect()
    }

    /// The rows of `from WHERE condition` are those of `from` for which the
    /// condition, computed as a column, is true. Returns the plan and how
    /// many rows there are.
    async fn check(&self, from: &str, condition: &str) -> (String, usize) {
        let columns = "f.id, f.v, r.id, r.v, r.s, r.d";
        let query = format!("SELECT {columns} FROM {from} WHERE {condition}");
        let mut want = self
            .rows(&format!("SELECT {columns}, ({condition}) FROM {from}"))
            .await;
        want.retain(|row| row.last().unwrap() == "true");
        want.iter_mut().for_each(|row| {
            row.pop();
        });
        let got = self.rows(&query).await;
        assert!(
            got == want,
            "{from} WHERE {condition}: {} rows, want {}",
            got.len(),
            want.len()
        );
        (self.plan(&query).await, want.len())
    }
}

const LEFT: &str = "{f} f LEFT JOIN {r} r ON f.k = r.k";
const RIGHT: &str = "{r} r RIGHT JOIN {f} f ON f.k = r.k";
const FULL: &str = "{f} f FULL JOIN {r} r ON f.k = r.k";

fn has_outer_join(plan: &str) -> bool {
    ["Left", "Right", "Full"]
        .iter()
        .any(|t| plan.contains(&format!("Join: {t}")))
}

/// Conditions that are never true when every column of `r` is NULL.
const REJECT: [&str; 20] = [
    "r.v = 3",
    "r.v <> 3",
    "2 < r.v",
    "r.v IS NOT NULL",
    "r.v + f.v > 4",
    "r.v = f.v",
    "-r.v < -2",
    "NOT (r.v = 3)",
    "NOT (r.v IS NULL)",
    "r.v BETWEEN 1 AND 3",
    "r.v NOT BETWEEN 1 AND 3",
    "r.v IN (1, 2)",
    "r.v NOT IN (1, 2)",
    "r.s LIKE 'a%'",
    "CAST(r.v AS DOUBLE) > 1.5",
    "f.v = 1 AND r.v > 2",
    "r.v = 1 OR r.v = 2",
    "r.v = 1 OR r.s = 'ax'",
    "(r.v = 1 AND f.v = 2) OR r.s = 'bx'",
    "NOT (r.v = 1 OR f.v = 2)",
];

/// Conditions that may be true although every column of `r` is NULL. Each is
/// true for a row of `f` without a match.
const KEEP: [&str; 20] = [
    "r.v IS NULL",
    "NOT (r.v IS NOT NULL)",
    "(r.v = 3) IS NULL",
    "coalesce(r.v, 0) = 0",
    "coalesce(r.v, f.v) = 3",
    "nullif(f.v, r.v) = 1",
    "f.v = 3",
    "r.v = 1 OR f.v = 2",
    "r.v = 1 OR r.s IS NULL",
    "NOT (r.v = 3 AND f.v = 1)",
    "NOT (f.v BETWEEN r.v AND 3)",
    "f.v NOT BETWEEN r.v AND 3",
    "1 IN (r.v, f.v)",
    "CASE WHEN r.v = 1 THEN false ELSE true END",
    "CASE WHEN r.v > 0 THEN r.v ELSE 7 END = 7",
    "concat_ws('-', r.s, 'z') = 'z'",
    "IF(r.v IS NULL, 1, 0) = 1",
    "TRY(CAST(coalesce(r.s, '5') AS INTEGER)) = 5",
    "random() < 2 AND f.v = 1",
    "1 = 1",
];

/// The plan is the one of the inner join written by hand, so that whatever
/// the planner does for inner joins happens here too.
#[tokio::test]
async fn a_condition_that_rejects_nulls_makes_the_join_an_inner_join() {
    let t = Tables::new();
    let mut outer = Vec::new();
    for condition in REJECT {
        for (from, kind) in [(LEFT, "LEFT JOIN"), (RIGHT, "RIGHT JOIN")] {
            let (plan, rows) = t.check(from, condition).await;
            assert!(rows > 0, "{condition} drops every row");
            let by_hand = t.check(&from.replace(kind, "JOIN"), condition).await;
            assert_eq!(rows, by_hand.1);
            if plan != by_hand.0 {
                outer.push(format!(
                    "{from} WHERE {condition}\n{plan}\nby hand:\n{}",
                    by_hand.0
                ));
            }
        }
    }
    assert!(
        outer.is_empty(),
        "{} other plans, the first:\n{}",
        outer.len(),
        outer[0]
    );
}

#[tokio::test]
async fn a_condition_that_a_row_of_nulls_may_pass_keeps_the_outer_join() {
    let t = Tables::new();
    for condition in KEEP {
        for from in [LEFT, RIGHT] {
            let (plan, _) = t.check(from, condition).await;
            assert!(has_outer_join(&plan), "{from} WHERE {condition}:\n{plan}");
        }
        let unmatched = format!("{condition} AND r.id IS NULL");
        assert!(t.check(LEFT, &unmatched).await.1 > 0, "{condition}");
    }
}

/// A FULL JOIN fills the columns of either side with NULLs. A condition may
/// rule out one kind of row or both.
#[tokio::test]
async fn a_full_join_keeps_the_side_whose_rows_may_pass() {
    let t = Tables::new();
    for condition in KEEP {
        t.check(FULL, condition).await;
    }
    for condition in REJECT {
        let (plan, _) = t.check(FULL, condition).await;
        assert!(!plan.contains("Join: Full"), "{condition}:\n{plan}");
    }
    for condition in ["f.v = 1", "f.v IS NOT NULL", "f.v > 2 OR f.v = 1"] {
        let (plan, _) = t.check(FULL, condition).await;
        assert!(!plan.contains("Join: Full"), "{condition}:\n{plan}");
        assert!(has_outer_join(&plan), "{condition}:\n{plan}");
    }
    for condition in ["f.v = r.v", "f.v = 1 AND r.v > 2", "f.v + r.v > 3"] {
        let (plan, rows) = t.check(FULL, condition).await;
        assert!(rows > 0 && !has_outer_join(&plan), "{condition}:\n{plan}");
    }
}

/// The condition of another join, and a condition over the output of a
/// subquery, count as well.
#[tokio::test]
async fn conditions_of_joins_and_over_subqueries_count_too() {
    let t = Tables::new();
    // (query, the same rows without a condition to use, outer joins left)
    let cases = [
        (
            "SELECT f.id, r.id, d.name FROM {f} f LEFT JOIN {r} r ON f.k = r.k, {d} d WHERE r.d = d.id",
            "SELECT f.id, r.id, d.name FROM {f} f JOIN {r} r ON f.k = r.k JOIN {d} d ON r.d = d.id",
            0,
        ),
        (
            "SELECT f.id, r.id, d.name FROM {d} d JOIN ({f} f LEFT JOIN {r} r ON f.k = r.k) ON r.d = d.id",
            "SELECT f.id, r.id, d.name FROM {f} f JOIN {r} r ON f.k = r.k JOIN {d} d ON r.d = d.id",
            0,
        ),
        // Of two outer joins, the condition on the second makes it an inner
        // join, whose own condition does the same to the first.
        (
            "SELECT f.id, r.id, d.name FROM {f} f LEFT JOIN {r} r ON f.k = r.k \
             LEFT JOIN {d} d ON r.d = d.id WHERE d.name <> 'd3'",
            "SELECT f.id, r.id, d.name FROM {f} f JOIN {r} r ON f.k = r.k JOIN {d} d ON r.d = d.id \
             WHERE d.name <> 'd3'",
            0,
        ),
        (
            "SELECT f.id, r.id, d.name FROM {f} f LEFT JOIN {r} r ON f.k = r.k \
             LEFT JOIN {d} d ON r.d = d.id WHERE r.v > 2",
            "SELECT f.id, r.id, d.name FROM {f} f JOIN {r} r ON f.k = r.k LEFT JOIN {d} d ON r.d = d.id \
             WHERE r.v > 2",
            1,
        ),
        (
            "SELECT id, x FROM (SELECT f.id, r.v AS x, coalesce(r.v, 0) AS y \
             FROM {f} f LEFT JOIN {r} r ON f.k = r.k) t WHERE x > 2",
            "SELECT f.id, r.v FROM {f} f JOIN {r} r ON f.k = r.k WHERE r.v > 2",
            0,
        ),
    ];
    for (query, same, outer) in cases {
        let (got, want) = (t.rows(query).await, t.rows(same).await);
        assert!(!want.is_empty(), "{same}");
        assert!(
            got == want,
            "{query}: {} rows, want {}",
            got.len(),
            want.len()
        );
        let plan = t.plan(query).await;
        let left = plan.matches("Join: Left").count() + plan.matches("Join: Right").count();
        assert_eq!(left, outer, "{query}:\n{plan}");
    }
}

/// Conditions that only look as if they reject the NULLs of an outer join.
#[tokio::test]
async fn an_outer_join_whose_nulls_are_read_stays() {
    let t = Tables::new();
    let count = |rows: Vec<Vec<String>>| rows[0][0].parse::<i64>().unwrap();
    for (query, want) in [
        // The second join keeps every row of the first one.
        (
            "SELECT count(*) FROM {f} f LEFT JOIN {r} r ON f.k = r.k LEFT JOIN {d} d ON r.d = d.id",
            400,
        ),
        // A condition of the outer join itself drops no row.
        (
            "SELECT count(*) FROM {f} f LEFT JOIN {r} r ON f.k = r.k AND r.v > 2",
            400,
        ),
        (
            "SELECT count(*) FROM {d} d LEFT JOIN ({f} f LEFT JOIN {r} r ON f.k = r.k AND r.v = 99) \
             ON d.id = f.id",
            6,
        ),
        (
            "SELECT count(*) FROM (SELECT f.id, coalesce(r.v, 0) AS y \
             FROM {f} f LEFT JOIN {r} r ON f.k = r.k AND r.v = 99) t WHERE y = 0",
            400,
        ),
        // 40 of the 80 keys have no row in r.
        (
            "SELECT count(*) FROM {f} f WHERE (SELECT count(*) FROM {r} r WHERE r.k = f.k) = 0",
            200,
        ),
        (
            "SELECT count(*) FROM {f} f WHERE NOT EXISTS (SELECT 1 FROM {r} r WHERE r.k = f.k)",
            200,
        ),
        // An aggregate over the join counts the rows without a match.
        (
            "SELECT count(*) FROM (SELECT f.k, max(r.v) AS m, count(*) AS n \
             FROM {f} f LEFT JOIN {r} r ON f.k = r.k AND r.v = 99 GROUP BY f.k) t WHERE n > 0",
            80,
        ),
    ] {
        assert_eq!(count(t.rows(query).await), want, "{query}");
    }
}

/// Once the join is an inner join, the small tables join first: `d`, filtered
/// to one row, picks the rows of `r`, and only then `f` is read.
#[tokio::test]
async fn the_joins_are_reordered() {
    let t = Tables::new();
    let query = "SELECT f.id, r.id FROM {f} f LEFT JOIN {r} r ON f.k = r.k, {d} d \
                 WHERE r.d = d.id AND d.name = 'd2'";
    let plan = t.plan(query).await;
    let depth = |scan: &str| {
        let line = plan
            .lines()
            .find(|l| l.contains(&format!("/{scan}.parquet")));
        let line = line.unwrap_or_else(|| panic!("no scan of {scan}:\n{plan}"));
        line.len() - line.trim_start().len()
    };
    assert!(
        depth("f") < depth("r") && depth("f") < depth("d"),
        "f joins last:\n{plan}"
    );
    let same = "SELECT f.id, r.id FROM {f} f JOIN {r} r ON f.k = r.k JOIN {d} d ON r.d = d.id \
                WHERE d.name = 'd2'";
    assert_eq!(t.rows(query).await, t.rows(same).await);
}

/// What stands between the condition and the join decides whether the
/// condition says anything about the join's rows. `coalesce(c, false)` drops
/// the same rows as `c` and tells the planner nothing, so it gives the answer
/// to compare with.
#[tokio::test]
async fn what_lies_between_the_condition_and_the_join_counts() {
    let t = Tables::new();
    let join = "{f} f LEFT JOIN {r} r ON f.k = r.k";
    // (query with its condition as `{c}`, condition, outer joins left)
    let cases = [
        // A group is dropped with all its rows, whatever was counted in it.
        ("SELECT r.v, count(*) FROM {join} GROUP BY r.v HAVING {c}", "r.v > 2", 0),
        ("SELECT r.v, count(*) FROM {join} GROUP BY r.v HAVING {c}", "count(*) > 9", 1),
        ("SELECT f.v, max(r.v) FROM {join} GROUP BY f.v HAVING {c}", "max(r.v) > 2", 1),
        ("SELECT count(*), max(r.v) FROM {join} HAVING {c}", "max(r.v) > 2", 1),
        ("SELECT x, n FROM (SELECT r.v AS x, count(*) AS n FROM {join} GROUP BY ROLLUP (r.v)) t WHERE {c}", "x > 2", 1),
        // Rows that are dropped later still count for a LIMIT and a window.
        ("SELECT * FROM (SELECT f.id, r.v AS x FROM {join} ORDER BY f.id, r.id LIMIT 90) t WHERE {c}", "x > 2", 1),
        ("SELECT * FROM (SELECT f.id, r.v AS x, count(*) OVER () AS n FROM {join}) t WHERE {c}", "x > 2", 1),
        ("SELECT * FROM (SELECT f.id, r.v AS x FROM {join} ORDER BY f.id) t WHERE {c}", "x > 2", 0),
        ("SELECT * FROM (SELECT DISTINCT f.v, r.v AS x FROM {join}) t WHERE {c}", "x > 2", 0),
        ("SELECT * FROM (SELECT f.id, r.v AS x FROM {join} UNION ALL SELECT r.id, f.v FROM {join}) t WHERE {c}", "x > 2", 1),
        // Semi and anti joins above keep a row or drop it.
        ("SELECT f.id, r.v FROM {join} WHERE f.v IN (SELECT id FROM {d}) AND {c}", "r.v > 2", 0),
        ("SELECT f.id, r.v FROM {join} WHERE NOT EXISTS (SELECT 1 FROM {d} e WHERE e.id = f.v) AND {c}", "r.v > 2", 0),
        // The other join returns every row of the side it keeps.
        ("SELECT f.id, r.v, d.name FROM {join} LEFT JOIN {d} d ON {c}", "r.d = d.id AND r.v > 2", 2),
        ("SELECT f.id, r.v, d.name FROM {join} RIGHT JOIN {d} d ON {c}", "r.d = d.id AND r.v > 2", 1),
        ("SELECT f.id, r.v, d.name FROM {join} FULL JOIN {d} d ON r.d = d.id AND r.v < 9 WHERE {c}", "r.v > 2", 1),
        ("SELECT f.id, r.v, d.name FROM {join} FULL JOIN {d} d ON r.d = d.id WHERE {c}", "d.id > 2", 1),
        ("SELECT f.id, r.v, d.name FROM {join} FULL JOIN {d} d ON r.d = d.id WHERE {c}", "d.id > 2 OR f.v = 1", 2),
        // A column is judged by where it comes from, not by its name.
        ("SELECT * FROM (SELECT r.v AS y, f.v AS x, r.id, f.id AS i FROM {join}) t WHERE {c}", "x > 2", 1),
        ("SELECT * FROM (SELECT f.id, CASE WHEN r.v IS NULL THEN 5 ELSE r.v END AS x FROM {join}) t WHERE {c}", "x > 2", 1),
    ];
    for (query, condition, outer) in cases {
        let query = query.replace("{join}", join);
        let hidden = query.replace("{c}", &format!("coalesce({condition}, false)"));
        let query = query.replace("{c}", condition);
        let (got, want) = (t.rows(&query).await, t.rows(&hidden).await);
        assert!(!want.is_empty(), "{hidden}");
        assert!(
            got == want,
            "{query}: {} rows, want {}",
            got.len(),
            want.len()
        );
        let plan = t.plan(&query).await;
        let left = ["Left", "Right", "Full"]
            .iter()
            .map(|kind| plan.matches(&format!("Join: {kind}")).count())
            .sum::<usize>();
        assert_eq!(left, outer, "{query}:\n{plan}");
    }
}
