//! INTERSECT and EXCEPT in a cluster: a coordinator and two workers run as
//! separate `arneb` processes over Parquet files split in several parts, so
//! the inputs are read by both workers. The results match sets computed
//! here from the same data: duplicates removed, NULL equal to NULL, an empty
//! side, several columns, a chain of set operations, and a set operation in
//! a CTE read twice.

use std::collections::BTreeSet;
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

/// `(k, v)` rows of the three inputs. `k` repeats and is sometimes NULL;
/// `v = k % 3`.
fn rows_of(table: &str) -> Vec<(Option<i64>, Option<i64>)> {
    let k: Vec<Option<i64>> = match table {
        "a" => (0..4000i64)
            .map(|i| (i % 97 != 0).then_some(i % 300))
            .collect(),
        "b" => (0..3000i64)
            .map(|i| (i % 89 != 0).then_some((i * 7) % 450))
            .collect(),
        "c" => (0..600i64).map(|i| Some(i % 50)).collect(),
        _ => unreachable!(),
    };
    k.into_iter().map(|k| (k, k.map(|k| k % 3))).collect()
}

/// Each input as four Parquet files under `data/<table>/`.
fn write_data(dir: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    for table in ["a", "b", "c"] {
        let path = dir.join("data").join(table);
        std::fs::create_dir_all(&path).unwrap();
        let rows = rows_of(table);
        for (part, chunk) in rows.chunks(rows.len().div_ceil(4)).enumerate() {
            let k: Vec<Option<i64>> = chunk.iter().map(|r| r.0).collect();
            let v: Vec<Option<i64>> = chunk.iter().map(|r| r.1).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(v))],
            )
            .unwrap();
            let file = std::fs::File::create(path.join(format!("part-{part}.parquet"))).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
    }
}

/// The distinct `k` values of `table`, as the client prints them.
fn keys(table: &str, filter: impl Fn(Option<i64>) -> bool) -> BTreeSet<Vec<String>> {
    rows_of(table)
        .into_iter()
        .filter(|r| filter(r.0))
        .map(|r| vec![text(r.0)])
        .collect()
}

fn pairs(table: &str) -> BTreeSet<Vec<String>> {
    rows_of(table)
        .into_iter()
        .map(|r| vec![text(r.0), text(r.1)])
        .collect()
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

#[tokio::test(flavor = "multi_thread")]
async fn intersect_and_except_match_the_sets_in_a_cluster() {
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
    let (a, b, c) = (t("a"), t("b"), t("c"));
    let all = |_: Option<i64>| true;

    let ka = keys("a", all);
    let kb = keys("b", all);
    let kc = keys("c", all);
    let cases: Vec<(String, BTreeSet<Vec<String>>)> = vec![
        // Duplicates removed; NULL (in both) is kept once.
        (
            format!("SELECT k FROM {a} INTERSECT SELECT k FROM {b}"),
            ka.intersection(&kb).cloned().collect(),
        ),
        // NULL is in both, so it is not left over.
        (
            format!("SELECT k FROM {a} EXCEPT SELECT k FROM {b}"),
            ka.difference(&kb).cloned().collect(),
        ),
        (
            format!("SELECT k FROM {b} EXCEPT SELECT k FROM {a}"),
            kb.difference(&ka).cloned().collect(),
        ),
        // Several columns compare as a row.
        (
            format!("SELECT k, v FROM {a} INTERSECT SELECT k, v FROM {b}"),
            pairs("a").intersection(&pairs("b")).cloned().collect(),
        ),
        // An empty side.
        (
            format!("SELECT k FROM {a} INTERSECT SELECT k FROM {b} WHERE k < 0"),
            BTreeSet::new(),
        ),
        (
            format!("SELECT k FROM {a} EXCEPT SELECT k FROM {b} WHERE k < 0"),
            ka.clone(),
        ),
        (
            format!("SELECT k FROM {a} WHERE k < 0 EXCEPT SELECT k FROM {b}"),
            BTreeSet::new(),
        ),
        // A chain: INTERSECT binds tighter than EXCEPT.
        (
            format!("SELECT k FROM {a} EXCEPT SELECT k FROM {b} INTERSECT SELECT k FROM {c}"),
            ka.difference(&kb.intersection(&kc).cloned().collect())
                .cloned()
                .collect(),
        ),
        (
            format!("SELECT k FROM {a} INTERSECT SELECT k FROM {b} INTERSECT SELECT k FROM {c}"),
            ka.intersection(&kb)
                .cloned()
                .collect::<BTreeSet<_>>()
                .intersection(&kc)
                .cloned()
                .collect(),
        ),
    ];
    for (sql, expected) in cases {
        let got: Vec<Vec<String>> = run(&client, &cluster, sql.clone()).await;
        let got_set: BTreeSet<Vec<String>> = got.iter().cloned().collect();
        assert_eq!(got.len(), got_set.len(), "{sql}: duplicate rows");
        assert_eq!(got_set, expected, "{sql}");
    }

    // A set operation in a CTE read twice, as TPC-DS q14a reads cross_items.
    let both: BTreeSet<Vec<String>> = ka.intersection(&kb).cloned().collect();
    let non_null = both.iter().filter(|r| r[0] != "NULL").count();
    let rows = run(
        &client,
        &cluster,
        format!(
            "WITH x AS (SELECT k FROM {a} INTERSECT SELECT k FROM {b}) \
             SELECT (SELECT count(*) FROM x), count(*) FROM x x1 JOIN x x2 ON x1.k = x2.k"
        ),
    )
    .await;
    assert_eq!(
        rows,
        vec![vec![both.len().to_string(), non_null.to_string()]],
        "CTE read twice"
    );

    // Sorted and counted in the set operation's task (#454): the order and
    // the counts are those of the whole result.
    let sorted: Vec<Vec<String>> = {
        let mut keys: Vec<i64> = both.iter().filter_map(|r| r[0].parse().ok()).collect();
        keys.sort_unstable_by(|x, y| y.cmp(x));
        keys.into_iter().map(|k| vec![k.to_string()]).collect()
    };
    assert_eq!(
        run(
            &client,
            &cluster,
            format!(
                "SELECT k FROM {a} WHERE k IS NOT NULL INTERSECT SELECT k FROM {b} ORDER BY k DESC"
            ),
        )
        .await,
        sorted,
        "INTERSECT .. ORDER BY"
    );
    assert_eq!(
        run(
            &client,
            &cluster,
            format!(
                "SELECT k FROM (SELECT k FROM {a} INTERSECT SELECT k FROM {b}) s \
                 WHERE k IS NOT NULL ORDER BY k DESC LIMIT 5"
            ),
        )
        .await,
        sorted[..5].to_vec(),
        "INTERSECT .. ORDER BY .. LIMIT"
    );
    let a_not_b: BTreeSet<Vec<String>> = ka.difference(&kb).cloned().collect();
    let all_three: BTreeSet<Vec<String>> = both.intersection(&kc).cloned().collect();
    assert_eq!(
        run(
            &client,
            &cluster,
            format!(
                "SELECT count(*) FROM (SELECT k FROM {a} INTERSECT SELECT k FROM {b} \
                 INTERSECT SELECT k FROM {c}) s"
            ),
        )
        .await,
        vec![vec![all_three.len().to_string()]],
        "count(*) over a chain of INTERSECT"
    );
    assert_eq!(
        run(
            &client,
            &cluster,
            format!(
                "SELECT count(*), count(k) FROM (SELECT k FROM {a} EXCEPT SELECT k FROM {b}) s"
            ),
        )
        .await,
        vec![vec![
            a_not_b.len().to_string(),
            a_not_b
                .iter()
                .filter(|r| r[0] != "NULL")
                .count()
                .to_string()
        ]],
        "count(*) over EXCEPT"
    );

    // A set operation under a join or IN, with grouped inputs and an input
    // without a scan: the rows of `a` whose `k` is in the set.
    let a_rows_in = |set: &BTreeSet<Vec<String>>| {
        rows_of("a")
            .into_iter()
            .filter(|r| r.0.is_some() && set.contains(&vec![text(r.0)]))
            .count()
            .to_string()
    };
    let kb_and_kc: BTreeSet<Vec<String>> = kb.intersection(&kc).cloned().collect();
    let kb_not_kc: BTreeSet<Vec<String>> = kb.difference(&kc).cloned().collect();
    let literals: BTreeSet<Vec<String>> = ["7", "100", "1000"]
        .iter()
        .map(|k| vec![k.to_string()])
        .collect();
    let kb_and_literals: BTreeSet<Vec<String>> = kb.intersection(&literals).cloned().collect();
    let grouped_intersect =
        format!("SELECT k FROM {b} GROUP BY k INTERSECT SELECT k FROM {c} GROUP BY k");
    for (sql, expected) in [
        (
            format!("SELECT count(*) FROM {a} t JOIN ({grouped_intersect}) s ON t.k = s.k"),
            a_rows_in(&kb_and_kc),
        ),
        (
            format!("SELECT count(*) FROM {a} t WHERE t.k IN ({grouped_intersect})"),
            a_rows_in(&kb_and_kc),
        ),
        (
            format!(
                "SELECT count(*) FROM {a} t WHERE t.k IN (SELECT k FROM {b} GROUP BY k \
                 EXCEPT SELECT k FROM {c} GROUP BY k)"
            ),
            a_rows_in(&kb_not_kc),
        ),
        (
            format!(
                "SELECT count(*) FROM {a} t JOIN (SELECT k FROM {b} INTERSECT \
                 (SELECT CAST(7 AS BIGINT) UNION ALL SELECT CAST(100 AS BIGINT) \
                 UNION ALL SELECT CAST(1000 AS BIGINT))) s ON t.k = s.k"
            ),
            a_rows_in(&kb_and_literals),
        ),
    ] {
        assert_eq!(
            run(&client, &cluster, sql.clone()).await,
            vec![vec![expected]],
            "{sql}"
        );
    }
}
