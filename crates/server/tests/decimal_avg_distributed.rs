//! AVG over DECIMAL columns in a cluster. A coordinator and two workers run
//! as separate `arneb` processes over Parquet files split in four parts, so
//! both workers read the inputs. Each result is compared with the average
//! computed here from the same rows: the exact sum divided by the count,
//! rounded half away from zero to the column's scale.
//!
//! The workers must also do the summing: an AVG over a DECIMAL has to be
//! split into a partial and a final aggregate like SUM and COUNT are, so that
//! no input row crosses the exchange. TPC-DS q09 at SF30 sent about 17 M rows
//! to one task for each of its ten averages before that.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Decimal128Array, Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A pgwire port whose Web UI port (`+ 1000`) is free too.
fn free_pg_port() -> u16 {
    loop {
        let port = free_port();
        if port < 60_000 && TcpListener::bind(("127.0.0.1", port + 1000)).is_ok() {
            return port;
        }
    }
}

/// The node processes; killed when dropped so a failed test leaves none.
struct Cluster {
    nodes: Vec<Child>,
    pg_port: u16,
    dir: tempfile::TempDir,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            let _ = node.kill();
            let _ = node.wait();
        }
    }
}

impl Cluster {
    /// A node has exited because its port was taken.
    fn lost_a_port(&mut self) -> bool {
        let exited = self
            .nodes
            .iter_mut()
            .any(|node| matches!(node.try_wait(), Ok(Some(_))));
        exited
            && ["coordinator", "worker-1", "worker-2"]
                .iter()
                .any(|name| self.log(name).contains("Address already in use"))
    }

    fn log(&self, name: &str) -> String {
        std::fs::read_to_string(self.dir.path().join(format!("{name}.log"))).unwrap_or_default()
    }

    fn logs(&self) -> String {
        ["coordinator", "worker-1", "worker-2"]
            .iter()
            .map(|name| {
                let log = self.log(name);
                let tail: Vec<&str> = log.lines().rev().take(20).collect();
                format!(
                    "--- {name}\n{}\n",
                    tail.into_iter().rev().collect::<Vec<_>>().join("\n")
                )
            })
            .collect()
    }
}

const ROWS: i64 = 6000;

struct Row {
    i: i64,
    /// Group key. NULL for some rows; group 7 is only in the last file;
    /// group 8 has no `d` at all.
    g: Option<i64>,
    /// DECIMAL(7,2), unscaled.
    d: Option<i128>,
    /// DECIMAL(20,6), unscaled.
    e: Option<i128>,
    f: f64,
    k: i64,
}

fn rows() -> Vec<Row> {
    (0..ROWS)
        .map(|i| {
            let g = if i >= 5900 {
                Some(7)
            } else if i % 13 == 0 {
                None
            } else if i % 17 == 0 {
                Some(8)
            } else {
                Some(i % 7)
            };
            Row {
                i,
                g,
                d: (i % 11 != 0 && g != Some(8)).then(|| i128::from((i * 37) % 20_001 - 10_000)),
                e: (i % 5 != 0).then(|| i128::from(i) * 1_000_003_007 - 2_500_000_000_000),
                f: i as f64 * 0.25,
                k: i % 100,
            }
        })
        .collect()
}

/// `(s, d)`: two rows per `s`, one in each file, whose average is exactly
/// half of the last digit: 0.015 and -0.015 at scale 2.
const HALVES: [(i64, i128); 4] = [(1, 1), (2, -1), (1, 2), (2, -2)];

fn write_file(path: &Path, schema: &Arc<Schema>, columns: Vec<ArrayRef>) {
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema.clone(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn decimals(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .unwrap(),
    )
}

/// `data/t/part-<n>.parquet` (four files) and `data/h/part-<n>.parquet` (two).
fn write_data(dir: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, false),
        Field::new("g", DataType::Int64, true),
        Field::new("d", DataType::Decimal128(7, 2), true),
        Field::new("e", DataType::Decimal128(20, 6), true),
        Field::new("f", DataType::Float64, false),
        Field::new("k", DataType::Int64, false),
    ]));
    let path = dir.join("data").join("t");
    std::fs::create_dir_all(&path).unwrap();
    let rows = rows();
    for (part, chunk) in rows.chunks(rows.len().div_ceil(4)).enumerate() {
        write_file(
            &path.join(format!("part-{part}.parquet")),
            &schema,
            vec![
                Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.i))),
                Arc::new(Int64Array::from_iter(chunk.iter().map(|r| r.g))),
                decimals(chunk.iter().map(|r| r.d).collect(), 7, 2),
                decimals(chunk.iter().map(|r| r.e).collect(), 20, 6),
                Arc::new(Float64Array::from_iter_values(chunk.iter().map(|r| r.f))),
                Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.k))),
            ],
        );
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Int64, false),
        Field::new("d", DataType::Decimal128(7, 2), false),
    ]));
    let path = dir.join("data").join("h");
    std::fs::create_dir_all(&path).unwrap();
    for (part, chunk) in HALVES.chunks(2).enumerate() {
        write_file(
            &path.join(format!("part-{part}.parquet")),
            &schema,
            vec![
                Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.0))),
                decimals(chunk.iter().map(|r| Some(r.1)).collect(), 7, 2),
            ],
        );
    }
}

/// A DECIMAL as the client prints it.
fn decimal(unscaled: i128, scale: u32) -> String {
    let one = 10i128.pow(scale);
    let sign = if unscaled < 0 { "-" } else { "" };
    let (whole, fraction) = (unscaled.abs() / one, unscaled.abs() % one);
    format!("{sign}{whole}.{fraction:0width$}", width = scale as usize)
}

/// The unscaled AVG of the non-NULL values, rounded half away from zero;
/// `None` when there is none.
fn avg_unscaled(values: impl Iterator<Item = Option<i128>>) -> Option<i128> {
    let (mut sum, mut count) = (0i128, 0i128);
    for value in values.flatten() {
        sum += value;
        count += 1;
    }
    (count > 0).then(|| {
        let (quotient, rest) = (sum.abs() / count, sum.abs() % count);
        (quotient + i128::from(2 * rest >= count)) * sum.signum()
    })
}

fn avg(values: impl Iterator<Item = Option<i128>>, scale: u32) -> String {
    avg_unscaled(values).map_or("NULL".to_string(), |v| decimal(v, scale))
}

fn text(v: Option<i64>) -> String {
    v.map_or("NULL".to_string(), |v| v.to_string())
}

fn spawn(dir: &Path, name: &str, role: &str) -> Child {
    let log = std::fs::File::create(dir.join(format!("{name}.log"))).unwrap();
    Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["--config"])
        .arg(dir.join(format!("{name}.toml")))
        .args(["--role", role, "--no-trino"])
        .env("RUST_LOG", "info")
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .expect("start arneb")
}

/// Active, alive workers the coordinator's Web UI reports.
fn active_workers(web_port: u16) -> usize {
    let Ok(mut stream) = TcpStream::connect(("127.0.0.1", web_port)) else {
        return 0;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let request = "GET /api/v1/cluster/workers HTTP/1.0\r\nHost: localhost\r\n\r\n";
    if stream.write_all(request.as_bytes()).is_err() {
        return 0;
    }
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    let Some((_, body)) = response.split_once("\r\n\r\n") else {
        return 0;
    };
    serde_json::from_str::<Vec<serde_json::Value>>(body)
        .map(|workers| {
            workers
                .iter()
                .filter(|w| w["state"] == "active" && w["alive"] == true)
                .count()
        })
        .unwrap_or(0)
}

/// Starts the cluster, again with new ports when a node lost one (#456).
fn start_cluster() -> Cluster {
    for _ in 0..3 {
        if let Some(cluster) = try_start_cluster() {
            return cluster;
        }
    }
    panic!("no free ports for the cluster after three tries");
}

/// `None` when a node exited because another process bound its port
/// between `free_port` and the node's own bind.
fn try_start_cluster() -> Option<Cluster> {
    let dir = tempfile::tempdir().unwrap();
    write_data(dir.path());
    let pg_port = free_pg_port();
    let coord_rpc = free_port();
    std::fs::write(
        dir.path().join("coordinator.toml"),
        format!(
            "bind_address = \"127.0.0.1\"\nport = {pg_port}\n\n[cluster]\nrole = \"coordinator\"\n\
             rpc_port = {coord_rpc}\n\n[files]\nenabled = true\n"
        ),
    )
    .unwrap();
    for n in 1..=2 {
        std::fs::write(
            dir.path().join(format!("worker-{n}.toml")),
            format!(
                "bind_address = \"127.0.0.1\"\n\n[cluster]\nrole = \"worker\"\nrpc_port = {}\n\
                 coordinator_address = \"127.0.0.1:{coord_rpc}\"\nworker_id = \"worker-{n}\"\n",
                free_port()
            ),
        )
        .unwrap();
    }
    let mut cluster = Cluster {
        nodes: Vec::new(),
        pg_port,
        dir,
    };
    let path = cluster.dir.path().to_path_buf();
    cluster
        .nodes
        .push(spawn(&path, "coordinator", "coordinator"));
    for n in 1..=2 {
        cluster
            .nodes
            .push(spawn(&path, &format!("worker-{n}"), "worker"));
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    while active_workers(pg_port + 1000) < 2 {
        if cluster.lost_a_port() {
            return None;
        }
        assert!(
            Instant::now() < deadline,
            "workers did not register\n{}",
            cluster.logs()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    Some(cluster)
}

/// Every row of `sql`, each value as text.
async fn run(client: &tokio_postgres::Client, cluster: &Cluster, sql: String) -> Vec<Vec<String>> {
    client
        .simple_query(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}\n{}", cluster.logs()))
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("NULL").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// The plan of `sql` as `EXPLAIN` prints it for the cluster.
async fn explain(client: &tokio_postgres::Client, cluster: &Cluster, sql: &str) -> String {
    run(client, cluster, format!("EXPLAIN {sql}"))
        .await
        .into_iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn decimal_averages_are_exact_and_summed_on_the_workers() {
    let cluster = start_cluster();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);
    let data = format!("{}/data", cluster.dir.path().display());
    let t = format!("read_parquet('{data}/t/part-*.parquet')");
    let h = format!("read_parquet('{data}/h/part-*.parquet')");
    let rows = rows();
    let one = |row: Vec<String>| BTreeSet::from([row]);

    let groups: BTreeSet<Option<i64>> = rows.iter().map(|r| r.g).collect();
    let in_group = |g: Option<i64>| rows.iter().filter(move |r| r.g == g);
    let q09 = || rows.iter().filter(|r| (10..=29).contains(&r.k));
    let last = || rows.iter().filter(|r| r.i >= 5900);
    let distinct: BTreeSet<i128> = rows
        .iter()
        .filter(|r| r.k < 5)
        .filter_map(|r| r.d)
        .collect();

    // (statement, rows, whether its plan must sum on the workers)
    let cases: Vec<(String, BTreeSet<Vec<String>>, bool)> = vec![
        (
            format!("SELECT avg(d), avg(e) FROM {t}"),
            one(vec![
                avg(rows.iter().map(|r| r.d), 2),
                avg(rows.iter().map(|r| r.e), 6),
            ]),
            true,
        ),
        // The shape of TPC-DS q09's subqueries, as one statement.
        (
            format!(
                "SELECT count(*), avg(d), avg(e), min(d), max(d), sum(d) FROM {t} \
                 WHERE k BETWEEN 10 AND 29"
            ),
            one(vec![
                q09().count().to_string(),
                avg(q09().map(|r| r.d), 2),
                avg(q09().map(|r| r.e), 6),
                decimal(q09().filter_map(|r| r.d).min().unwrap(), 2),
                decimal(q09().filter_map(|r| r.d).max().unwrap(), 2),
                decimal(q09().filter_map(|r| r.d).sum(), 2),
            ]),
            true,
        ),
        // A NULL group, a group that only one file has (7) and a group
        // whose values are all NULL (8).
        (
            format!("SELECT g, avg(d), avg(e), count(*) FROM {t} GROUP BY g"),
            groups
                .iter()
                .map(|&g| {
                    vec![
                        text(g),
                        avg(in_group(g).map(|r| r.d), 2),
                        avg(in_group(g).map(|r| r.e), 6),
                        in_group(g).count().to_string(),
                    ]
                })
                .collect(),
            true,
        ),
        // No rows at all: every worker reports an empty sum.
        (
            format!("SELECT avg(d), count(*) FROM {t} WHERE k < 0"),
            one(vec!["NULL".into(), "0".into()]),
            true,
        ),
        // Rows in one file only: the other tasks have nothing to add.
        (
            format!("SELECT avg(d), count(d) FROM {t} WHERE i >= 5900"),
            one(vec![
                avg(last().map(|r| r.d), 2),
                last().filter(|r| r.d.is_some()).count().to_string(),
            ]),
            true,
        ),
        // Two rows in two files whose average is half of the last digit.
        (
            format!("SELECT s, avg(d) FROM {h} GROUP BY s"),
            BTreeSet::from([
                vec!["1".to_string(), "0.02".to_string()],
                vec!["2".to_string(), "-0.02".to_string()],
            ]),
            true,
        ),
        (
            format!("SELECT avg(d) FROM {h} WHERE s = 2"),
            one(vec!["-0.02".into()]),
            true,
        ),
        // The average is compared after it is rounded.
        (
            format!("SELECT g FROM {t} GROUP BY g HAVING avg(d) > 0"),
            groups
                .iter()
                .filter(|&&g| avg_unscaled(in_group(g).map(|r| r.d)).is_some_and(|v| v > 0))
                .map(|&g| vec![text(g)])
                .collect(),
            true,
        ),
        // DISTINCT cannot be split; ROLLUP may be. Their values must hold.
        (
            format!("SELECT avg(DISTINCT d) FROM {t} WHERE k < 5"),
            one(vec![avg(distinct.iter().map(|&v| Some(v)), 2)]),
            false,
        ),
        (
            format!("SELECT g, avg(d) FROM {t} GROUP BY ROLLUP (g)"),
            groups
                .iter()
                .map(|&g| vec![text(g), avg(in_group(g).map(|r| r.d), 2)])
                .chain([vec!["NULL".to_string(), avg(rows.iter().map(|r| r.d), 2)]])
                .collect(),
            false,
        ),
    ];
    // Every value first, so that a wrong plan cannot hide a wrong average.
    for (sql, expected, _) in &cases {
        let got: BTreeSet<Vec<String>> = run(&client, &cluster, sql.clone())
            .await
            .into_iter()
            .collect();
        assert_eq!(&got, expected, "{sql}");
    }
    for (sql, _, on_the_workers) in &cases {
        if !on_the_workers {
            continue;
        }
        let plan = explain(&client, &cluster, sql).await;
        assert!(plan.contains("PartialAggregate"), "{sql}\n{plan}");
        assert!(
            !plan
                .lines()
                .any(|line| line.trim_start().starts_with("Aggregate:") && line.contains("avg(")),
            "an AVG over a DECIMAL still runs above the exchange\n{sql}\n{plan}"
        );
    }

    // AVG of integers and doubles stays a DOUBLE.
    let got = run(&client, &cluster, format!("SELECT avg(k), avg(f) FROM {t}")).await;
    let numbers: Vec<f64> = got[0].iter().map(|v| v.parse().unwrap()).collect();
    let n = rows.len() as f64;
    let expected = [
        rows.iter().map(|r| r.k as f64).sum::<f64>() / n,
        rows.iter().map(|r| r.f).sum::<f64>() / n,
    ];
    for (got, expected) in numbers.iter().zip(expected) {
        assert!(
            (got - expected).abs() < 1e-9 * expected.abs().max(1.0),
            "{got} vs {expected}"
        );
    }
}
