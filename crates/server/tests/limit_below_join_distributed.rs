//! A `LIMIT` below a join, an aggregate or a set operation, in a cluster: a
//! coordinator and two workers run as separate `arneb` processes. The plan
//! fragment that holds the `LIMIT` stops reading its input after a few rows,
//! while the workers that produce the input still have most of it to send. That
//! is no failure. `NOT IN` puts two such limits into its plan: it looks for one
//! NULL and for one row of the subquery.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::Int64Array;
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

/// Rows of `big`: many times what a worker can hold back for a slow reader with
/// the settings of [`spawn`].
const BIG: i64 = 400_000;
const SMALL: i64 = 1_000;

/// `big(k, v)`: `k` counts up and is never NULL, `v = k % 10`.
/// `small(k, v)`: every tenth `k` is NULL, the others are `-1 - i` (not in
/// `big`) for odd `i` and `i` for even `i`.
fn write_data(dir: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let small = |i: i64| match (i % 10, i % 2) {
        (0, _) => None,
        (_, 0) => Some(i),
        _ => Some(-1 - i),
    };
    let big: Vec<Option<i64>> = (0..BIG).map(Some).collect();
    let small: Vec<Option<i64>> = (0..SMALL).map(small).collect();
    for (table, rows) in [("big", big), ("small", small)] {
        let path = dir.join("data").join(table);
        std::fs::create_dir_all(&path).unwrap();
        for (part, chunk) in rows.chunks(rows.len().div_ceil(4)).enumerate() {
            let v: Vec<Option<i64>> = chunk.iter().map(|k| k.map(|k| k % 10)).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(chunk.to_vec())),
                    Arc::new(Int64Array::from(v)),
                ],
            )
            .unwrap();
            let file = std::fs::File::create(path.join(format!("part-{part}.parquet"))).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
    }
}

fn spawn(dir: &Path, name: &str, role: &str) -> Child {
    let log = std::fs::File::create(dir.join(format!("{name}.log"))).unwrap();
    Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["--config"])
        .arg(dir.join(format!("{name}.toml")))
        .args(["--role", role, "--no-trino"])
        .env("RUST_LOG", "info")
        // Small batches and little room for them: the producers are still
        // sending when the reader has what it needs.
        .env("ARNEB_SCAN_BATCH_SIZE", "256")
        .env("ARNEB_OUTPUT_BUFFER_CAPACITY", "2")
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

/// The one number that `sql` returns, or its error.
async fn number(client: &tokio_postgres::Client, sql: &str) -> Result<i64, String> {
    let messages = client.simple_query(sql).await.map_err(|e| {
        e.as_db_error()
            .map_or_else(|| e.to_string(), |db| db.message().to_string())
    })?;
    messages
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0)?.parse().ok(),
            _ => None,
        })
        .ok_or_else(|| "no number".to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limit_below_another_operator_may_stop_reading() {
    let cluster = start_cluster();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);
    let data = format!("{}/data", cluster.dir.path().display());
    let t = |name: &str| format!("read_parquet('{data}/{name}/part-*.parquet')");
    let (big, small) = (t("big"), t("small"));

    let odd = SMALL / 2;
    let cases = [
        // NOT IN: the 100 NULLs of `small` are not kept, nor what `big` has.
        (
            format!("SELECT count(*) FROM {small} WHERE k NOT IN (SELECT k FROM {big})"),
            odd,
        ),
        (
            format!(
                "SELECT count(*) FROM {small} WHERE k NOT IN \
                 (SELECT k FROM {big} WHERE k IS NOT NULL AND v < 9)"
            ),
            odd,
        ),
        (
            format!(
                "SELECT count(*) FROM {small} AS s \
                 JOIN (SELECT v FROM {big} LIMIT 5) AS b ON s.k <> b.v - 100000"
            ),
            (SMALL - SMALL / 10) * 5,
        ),
        (
            format!("SELECT count(*) FROM (SELECT k FROM {big} LIMIT 10) AS b"),
            10,
        ),
        (
            format!("SELECT count(k) FROM (SELECT k FROM {big} WHERE v <> 3 LIMIT 700) AS b"),
            700,
        ),
        (
            format!(
                "SELECT count(*) FROM ((SELECT k FROM {big} LIMIT 3) \
                 UNION ALL (SELECT k FROM {big} WHERE v = 4 LIMIT 4)) AS u"
            ),
            7,
        ),
        // The limits of NOT IN reach through the fragments below: a join reads
        // its left side while its rows are read, an aggregate does not.
        (
            format!(
                "SELECT count(*) FROM {small} WHERE k NOT IN \
                 (SELECT x.k FROM {big} AS x JOIN {big} AS y ON x.k = y.k)"
            ),
            odd,
        ),
        (
            format!(
                "SELECT count(*) FROM {small} WHERE k NOT IN \
                 (SELECT x.k FROM {big} AS x JOIN {big} AS y ON x.k = y.k \
                  JOIN {big} AS z ON y.k = z.k WHERE z.v < 9)"
            ),
            odd,
        ),
        (
            format!(
                "SELECT count(*) FROM {small} WHERE k NOT IN \
                 (SELECT x.k FROM {big} AS x JOIN \
                  (SELECT k FROM {big} GROUP BY k) AS y ON x.k = y.k)"
            ),
            odd,
        ),
        (
            format!(
                "SELECT count(*) FROM (SELECT x.k FROM {big} AS x \
                 JOIN {big} AS y ON x.k = y.k LIMIT 6) AS l"
            ),
            6,
        ),
        (
            format!(
                "SELECT count(*) FROM (SELECT k FROM {big} AS x \
                 WHERE k NOT IN (SELECT k FROM {small} WHERE k IS NOT NULL) LIMIT 9) AS l"
            ),
            9,
        ),
        // The join has to read all of `big`, however early the other side stops.
        (
            format!(
                "SELECT count(*) FROM {big} AS b \
                 JOIN (SELECT 1 AS one FROM {small} LIMIT 1) AS s ON b.k >= s.one - 1"
            ),
            BIG,
        ),
        (
            format!(
                "SELECT count(*) FROM {big} WHERE k NOT IN \
                 (SELECT k FROM {small} WHERE k IS NOT NULL)"
            ),
            BIG - (SMALL / 2 - SMALL / 10),
        ),
    ];
    let mut wrong = Vec::new();
    for round in 0..3 {
        for (sql, expected) in &cases {
            let got = number(&client, sql).await;
            if got != Ok(*expected) {
                let sql = sql.replace(&data, "");
                wrong.push(format!(
                    "round {round}: {sql}\n   {got:?}, expected {expected}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
