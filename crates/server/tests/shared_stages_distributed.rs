//! Stages of one query that compute the same rows run once in a cluster
//! (openspec/changes/shared-stages): the query gives the rows that a single
//! node gives, and the workers get fewer stages. Queries whose copies are not
//! the same, or must not be shared, keep every stage.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

mod support {
    include!("support/mod.rs");
    pub mod cluster;
}
use support::cluster::Cluster;

/// `t(k, g, v)`: 8,000 rows in four files, `k` unique, 100 groups `g`.
/// `d(g, y)`: one row per group, `y` = 0 or 1.
fn data(dir: &Path) {
    let write = |name: String, columns: Vec<(&str, Vec<i64>)>| {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, _)| Field::new(*name, DataType::Int64, false))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let arrays = columns
            .into_iter()
            .map(|(_, values)| Arc::new(Int64Array::from(values)) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
        let file = std::fs::File::create(dir.join(name)).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    };
    for i in 0..4 {
        let k: Vec<i64> = (i * 2000..i * 2000 + 2000).collect();
        let g = k.iter().map(|k| k % 100).collect();
        let v = k.iter().map(|k| k * 7919 % 1000).collect();
        write(format!("t{i}.parquet"), vec![("k", k), ("g", g), ("v", v)]);
    }
    let g: Vec<i64> = (0..100).collect();
    let y = g.iter().map(|g| g % 2).collect();
    write("d.parquet".into(), vec![("g", g), ("y", y)]);
}

/// `sql` with `t` and `d` replaced by the files.
fn on_files(cluster: &Cluster, sql: &str) -> String {
    let dir = cluster.data();
    let dir = dir.display();
    sql.replace("@t", &format!("read_parquet('{dir}/t*.parquet')"))
        .replace("@d", &format!("read_parquet('{dir}/d.parquet')"))
}

/// The rows of `sql` in the cluster, as sorted text, and how many stages the
/// workers got for it.
async fn run(
    cluster: &Cluster,
    client: &tokio_postgres::Client,
    sql: &str,
) -> Result<(Vec<String>, usize), String> {
    let sql = on_files(cluster, sql);
    let mark = cluster.mark();
    let messages = client.simple_query(&sql).await.map_err(|e| {
        let message = e.as_db_error().map(|e| e.message().to_string());
        message.unwrap_or_else(|| format!("{e}\n{}", cluster.logs()))
    })?;
    let mut rows: Vec<String> = messages
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or(""))
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            _ => None,
        })
        .collect();
    rows.sort();
    Ok((rows, cluster.stages_since(&mark).len()))
}

/// The rows of `sql` on one node, as sorted text.
fn on_one_node(cluster: &Cluster, sql: &str) -> Vec<String> {
    let output = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["sql", "--format", "csv", "-c", &on_files(cluster, sql)])
        .output()
        .unwrap();
    assert!(output.status.success(), "{sql}: {output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let mut rows: Vec<String> = text.lines().skip(1).map(String::from).collect();
    rows.sort();
    rows
}

/// A `WITH` query whose rows cost a scan and an aggregate.
const C: &str = "c AS (SELECT g, count(*) AS n, sum(v) AS s FROM @t GROUP BY g)";

/// Queries that read `C` twice, with the most stages that the workers may get.
/// Without sharing each of them has one to four more.
const SHARED: [(&str, usize, &str); 17] = [
    (
        "both sides of a join",
        4,
        "SELECT a.g, a.n, b.s FROM c a JOIN c b ON a.g = b.g",
    ),
    (
        "a join on something else",
        3,
        "SELECT a.g, b.g FROM c a JOIN c b ON a.n = b.n AND a.g < b.g",
    ),
    (
        "two branches of a union",
        3,
        "SELECT g, n FROM c UNION ALL SELECT g, s FROM c",
    ),
    (
        "an IN subquery",
        4,
        "SELECT g, s FROM c WHERE g IN (SELECT n - 20 FROM c)",
    ),
    (
        "NOT IN",
        7,
        "SELECT g FROM c WHERE s NOT IN (SELECT s FROM c WHERE g < 50)",
    ),
    (
        "EXCEPT",
        3,
        "SELECT g, n FROM c EXCEPT SELECT g + 50, n FROM c",
    ),
    (
        "an outer join",
        3,
        "SELECT a.g, b.g FROM c a LEFT JOIN c b ON a.g = b.g + 90",
    ),
    (
        "an aggregate over each copy",
        5,
        "SELECT * FROM (SELECT max(s) AS m FROM c) x, (SELECT min(s) AS l FROM c) y",
    ),
    (
        "a join with a small table on each side",
        5,
        "SELECT a.g, b.s FROM c a JOIN @d x ON a.g = x.g JOIN c b ON b.g = x.g",
    ),
    (
        "a cross join",
        6,
        "SELECT sum(a.s - b.n) FROM c a CROSS JOIN c b",
    ),
    (
        "a sorted result",
        5,
        "SELECT a.g, a.n, b.s FROM c a JOIN c b ON a.g = b.g ORDER BY b.s, a.g LIMIT 7",
    ),
    // What tells these copies apart has no meaning for their rows: the name
    // of a table, a mark for a filter that is off, the place in the SQL text.
    (
        "the same scan under two names",
        2,
        "SELECT a.v, b.v FROM @t a LEFT JOIN @t b ON a.k = b.k",
    ),
    (
        "the same scan with a mark for a filter",
        2,
        "SELECT a.v, b.v FROM @t a JOIN @t b ON a.k = b.k",
    ),
    (
        "a subquery written twice",
        4,
        "SELECT a.n, b.n FROM (SELECT g, count(*) AS n FROM @t GROUP BY g) a \
         JOIN (SELECT g, count(*) AS n FROM @t GROUP BY g) b ON a.g = b.g",
    ),
    (
        "a join of the same scans in two branches",
        3,
        "SELECT a.g, count(*) FROM @t a JOIN @d b ON a.g = b.g GROUP BY a.g \
         UNION ALL SELECT a.g, count(*) + 1 FROM @t a JOIN @d b ON a.g = b.g GROUP BY a.g",
    ),
    // The rows of a scalar subquery are read before the query is planned.
    (
        "a scalar subquery",
        usize::MAX,
        "SELECT g, s FROM c WHERE s > (SELECT avg(s) FROM c)",
    ),
    // Each copy may wait for the groups of its own join.
    (
        "another filter for each copy",
        usize::MAX,
        "SELECT a.g, a.s FROM c a JOIN @d x ON a.g = x.g WHERE x.y = 1 \
         UNION ALL SELECT b.g, b.n FROM c b JOIN @d x ON b.g = x.g WHERE x.y = 0",
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn equal_stages_run_once() {
    let cluster = Cluster::start(data, &[]);
    let client = cluster.connect().await;
    let mut wrong = Vec::new();
    for (name, most, query) in SHARED {
        let query = format!("WITH {C} {query}");
        let expected = on_one_node(&cluster, &query);
        assert!(!expected.is_empty(), "{name}");
        let (rows, stages) = run(&cluster, &client, &query).await.unwrap();
        if rows != expected {
            wrong.push(format!(
                "{name}: {} rows, not {}",
                rows.len(),
                expected.len()
            ));
        }
        if stages > most {
            wrong.push(format!("{name}: {stages} stages, not {most}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Three readers, and a shared part that itself reads a shared part.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_shared_by_more_than_two_and_in_layers() {
    let cluster = Cluster::start(data, &[]);
    let client = cluster.connect().await;
    let mut stages = BTreeMap::new();
    for (name, query) in [
        ("one", format!("WITH {C} SELECT g, s FROM c")),
        (
            "three",
            format!(
                "WITH {C} SELECT a.g, a.s + b.s + d.s FROM c a \
                 JOIN c b ON a.g = b.g JOIN c d ON b.g = d.g"
            ),
        ),
        (
            "layers",
            format!(
                "WITH {C}, p AS (SELECT a.g % 10 AS h, sum(a.s * b.n) AS s FROM c a \
                 JOIN c b ON a.g = b.g GROUP BY a.g % 10) \
                 SELECT x.h, y.s FROM p x JOIN p y ON x.h = y.h \
                 UNION ALL SELECT g, n FROM c"
            ),
        ),
    ] {
        let (rows, n) = run(&cluster, &client, &query).await.unwrap();
        assert_eq!(rows, on_one_node(&cluster, &query), "{name}");
        stages.insert(name, n);
    }
    // One scan of `t` in each of them: only joins and aggregates are added.
    let one = stages["one"];
    assert!(stages["three"] < 2 * one + 3, "{stages:?}");
    assert!(stages["layers"] < 3 * one + 5, "{stages:?}");
}

/// With dynamic filters between stages: every copy gets the rows its own join
/// asks for, and no scan waits for a filter of a stage that does not run.
#[tokio::test(flavor = "multi_thread")]
async fn dynamic_filters_reach_the_right_stages() {
    let cluster = Cluster::start(data, &[("ARNEB_DISTRIBUTED_DF", "1")]);
    let client = cluster.connect().await;
    let with_join = "j AS (SELECT t.g, sum(t.v) AS s FROM @t t JOIN @d d ON t.g = d.g \
                     WHERE d.y = 1 GROUP BY t.g)";
    let mut wrong = Vec::new();
    let queries = SHARED
        .iter()
        .map(|(name, _, query)| (*name, format!("WITH {C} {query}")))
        .chain([
            (
                "the same filter for each copy",
                format!(
                    "WITH {C} SELECT a.g, a.s FROM c a JOIN @d x ON a.g = x.g WHERE x.y = 1 \
                     UNION ALL SELECT b.g, b.n FROM c b JOIN @d x ON b.g = x.g WHERE x.y = 1"
                ),
            ),
            (
                "a filter made in the shared part",
                format!("WITH {with_join} SELECT a.g, b.s FROM j a JOIN j b ON a.g = b.g"),
            ),
            (
                "filters made in the shared part and outside",
                format!(
                    "WITH {with_join} SELECT a.g, b.s FROM j a JOIN @d x ON a.g = x.g \
                     JOIN j b ON b.g = x.g WHERE x.g < 40"
                ),
            ),
        ]);
    for (name, query) in queries {
        let start = Instant::now();
        let (rows, _) = run(&cluster, &client, &query).await.unwrap();
        let took = start.elapsed();
        if rows != on_one_node(&cluster, &query) {
            wrong.push(format!("{name}: {} rows", rows.len()));
        }
        if took > Duration::from_secs(8) {
            wrong.push(format!("{name}: {took:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Copies that differ, and parts that must run for each reader.
#[tokio::test(flavor = "multi_thread")]
async fn other_stages_all_run() {
    let cluster = Cluster::start(data, &[]);
    let client = cluster.connect().await;

    // The filters go into the copies.
    let query = format!(
        "WITH {C} SELECT a.s, b.s FROM c a JOIN c b ON a.g = b.g + 1 WHERE a.g < 10 AND b.g < 9"
    );
    let (rows, stages) = run(&cluster, &client, &query).await.unwrap();
    assert_eq!(rows, on_one_node(&cluster, &query));
    assert!(stages >= 5, "{stages}");

    // A reader that stops early does not stop the others.
    let query = format!(
        "WITH {C} SELECT count(*) FROM (SELECT * FROM c LIMIT 5) x, (SELECT * FROM c LIMIT 9) y"
    );
    let (rows, _) = run(&cluster, &client, &query).await.unwrap();
    assert_eq!(rows, ["45"]);
    let query = format!("WITH {C} SELECT count(*), sum(x.n) FROM c x, (SELECT * FROM c LIMIT 9) y");
    let (rows, _) = run(&cluster, &client, &query).await.unwrap();
    assert_eq!(rows, ["900,72000"]);

    // Each copy of a volatile function has values of its own, as on one node.
    let volatile = "WITH r AS (SELECT g, max(random()) AS r FROM @t GROUP BY g) \
                    SELECT count(*) FROM r a JOIN r b ON a.g = b.g AND a.r = b.r";
    let (rows, _) = run(&cluster, &client, volatile).await.unwrap();
    assert_eq!(rows, ["0"]);
}

/// A failure in a shared stage is the error of the query, whoever reads it
/// first, and the next query runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_shared_stage_fails_the_query() {
    let cluster = Cluster::start(data, &[]);
    let client = cluster.connect().await;
    let failing = "WITH c AS (SELECT g, sum(1 / (k - 7999)) AS s FROM @t GROUP BY g) \
                   SELECT a.g, b.s FROM c a JOIN c b ON a.g = b.g";
    for _ in 0..5 {
        let error = run(&cluster, &client, failing).await.unwrap_err();
        assert!(error.contains("ivision by zero"), "{error}");
    }
    let next = format!("WITH {C} SELECT a.g, b.s FROM c a JOIN c b ON a.g = b.g");
    let (rows, _) = run(&cluster, &client, &next).await.unwrap();
    assert_eq!(rows, on_one_node(&cluster, &next));
}
