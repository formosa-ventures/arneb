//! `UNNEST` in `FROM` in a cluster. A coordinator and two workers run as
//! separate `arneb` processes over Parquet files split in four parts. The
//! elements are made on the workers and then filtered, grouped and joined
//! there, and each result is compared with the rows computed here.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, Int64Array, Int64Builder, ListArray, ListBuilder, MapBuilder, StringArray,
    StringBuilder, StructArray,
};
use arrow::datatypes::{DataType, Field, Fields};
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
    /// The port of a node was taken. It need not have exited: a coordinator
    /// keeps running without its Web UI, which reports the workers.
    fn lost_a_port(&self) -> bool {
        ["coordinator", "worker-1", "worker-2"]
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

const ROWS: i64 = 4000;

/// The array `a` of row `i`: NULL, empty, or up to three numbers.
fn array(i: i64) -> Option<Vec<i64>> {
    (i % 7 != 0).then(|| (0..i % 4).map(|k| (i * 3 + k) % 50).collect())
}

/// The map `m` of row `i`: `{'k0': i, 'k1': i + 1, ...}`.
fn map(i: i64) -> Vec<(String, i64)> {
    (0..i % 3).map(|k| (format!("k{k}"), i + k)).collect()
}

/// The structs `s` of row `i`, as `(name, qty)`.
fn structs(i: i64) -> Vec<(String, i64)> {
    (0..i % 2 + 1).map(|k| (format!("n{}", i % 5), k)).collect()
}

/// `data/t/part-<n>.parquet`, four files of `(id, a, m, s)`.
fn write_data(dir: &Path) {
    let path = dir.join("data").join("t");
    std::fs::create_dir_all(&path).unwrap();
    let ids: Vec<i64> = (0..ROWS).collect();
    for (part, chunk) in ids.chunks(ids.len().div_ceil(4)).enumerate() {
        let mut a = ListBuilder::new(Int64Builder::new());
        let mut m = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        for &i in chunk {
            a.append_option(array(i).map(|a| a.into_iter().map(Some)));
            for (key, value) in map(i) {
                m.keys().append_value(key);
                m.values().append_value(value);
            }
            m.append(true).unwrap();
        }
        let all: Vec<(String, i64)> = chunk.iter().flat_map(|&i| structs(i)).collect();
        let fields = Fields::from(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("qty", DataType::Int64, true),
        ]);
        let values = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(all.iter().map(|s| &s.0))),
                Arc::new(Int64Array::from_iter_values(all.iter().map(|s| s.1))),
            ],
            None,
        );
        let s = ListArray::new(
            Arc::new(Field::new("item", DataType::Struct(fields), true)),
            arrow::buffer::OffsetBuffer::from_lengths(chunk.iter().map(|&i| structs(i).len())),
            Arc::new(values),
            None,
        );
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(chunk.to_vec())) as ArrayRef),
            ("a", Arc::new(a.finish())),
            ("m", Arc::new(m.finish())),
            ("s", Arc::new(s)),
        ])
        .unwrap();
        let file = std::fs::File::create(path.join(format!("part-{part}.parquet"))).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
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

/// The rows of a group key with a count and a sum.
fn grouped<K: Ord + ToString>(pairs: impl Iterator<Item = (K, i64)>) -> Vec<Vec<String>> {
    let mut groups: BTreeMap<K, (i64, i64)> = BTreeMap::new();
    for (key, value) in pairs {
        let group = groups.entry(key).or_default();
        group.0 += 1;
        group.1 += value;
    }
    groups
        .iter()
        .map(|(key, (n, sum))| vec![key.to_string(), n.to_string(), sum.to_string()])
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn unnest_in_from_matches_the_elements_in_a_cluster() {
    let cluster = start_cluster();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);
    let t = format!(
        "read_parquet('{}/data/t/part-*.parquet')",
        cluster.dir.path().display()
    );

    let elements = || {
        (0..ROWS).flat_map(|i| {
            array(i)
                .unwrap_or_default()
                .into_iter()
                .map(move |x| (i, x))
        })
    };
    let kept = || {
        (0..ROWS).flat_map(|i| {
            let a = array(i).unwrap_or_default();
            let padded: Vec<Option<i64>> = if a.is_empty() {
                vec![None]
            } else {
                a.into_iter().map(Some).collect()
            };
            padded.into_iter().map(move |x| (i, x))
        })
    };
    let text = |v: Option<i64>| v.map_or("NULL".to_string(), |v| v.to_string());

    let cases: Vec<(String, Vec<Vec<String>>)> = vec![
        (
            format!("SELECT id, x FROM {t} t, UNNEST(a) AS u(x) WHERE id < 500"),
            elements()
                .filter(|(i, _)| *i < 500)
                .map(|(i, x)| vec![i.to_string(), x.to_string()])
                .collect(),
        ),
        (
            format!("SELECT x, count(*), sum(id) FROM {t} t CROSS JOIN UNNEST(a) AS u(x) GROUP BY x"),
            grouped(elements().map(|(i, x)| (x, i))),
        ),
        (
            format!("SELECT count(*), count(x), sum(n) FROM {t} t LEFT JOIN UNNEST(a) WITH ORDINALITY AS u(x, n) ON TRUE"),
            vec![vec![
                kept().count().to_string(),
                elements().count().to_string(),
                (0..ROWS)
                    .map(|i| array(i).map_or(0, |a| a.len() as i64))
                    .map(|n| n * (n + 1) / 2)
                    .sum::<i64>()
                    .to_string(),
            ]],
        ),
        (
            format!("SELECT id, x FROM {t} t LEFT JOIN UNNEST(a) AS u(x) ON TRUE WHERE id >= 3900 ORDER BY id"),
            kept()
                .filter(|(i, _)| *i >= 3900)
                .map(|(i, x)| vec![i.to_string(), text(x)])
                .collect(),
        ),
        (
            format!("SELECT key, count(*), sum(value) FROM {t} t, UNNEST(m) GROUP BY key"),
            grouped((0..ROWS).flat_map(map)),
        ),
        (
            format!("SELECT name, count(*), sum(qty) FROM {t} t, UNNEST(s) GROUP BY name"),
            grouped((0..ROWS).flat_map(structs)),
        ),
        // The elements are a join key, above and below another table.
        (
            format!("SELECT o.id, count(*), sum(t.id) FROM {t} t, UNNEST(t.a) AS u(x) JOIN {t} o ON o.id = u.x GROUP BY o.id"),
            grouped(elements().map(|(i, x)| (x, i))),
        ),
        (
            format!("SELECT x, count(*), sum(t.id) FROM {t} t JOIN {t} o ON o.id = t.id + 1 CROSS JOIN UNNEST(o.a) AS u(x) GROUP BY x"),
            grouped(elements().filter(|(i, _)| *i > 0).map(|(i, x)| (x, i - 1))),
        ),
        // Of one row, without a column of the other table.
        (
            format!("SELECT x, id FROM {t} t JOIN UNNEST(ARRAY[5, 3999, 4000]) AS u(x) ON id = x"),
            vec![
                vec!["5".into(), "5".into()],
                vec!["3999".into(), "3999".into()],
            ],
        ),
        (
            "SELECT * FROM UNNEST(ARRAY[1, 2], ARRAY['a']) AS u(x, y)".to_string(),
            vec![
                vec!["1".into(), "a".into()],
                vec!["2".into(), "NULL".into()],
            ],
        ),
    ];
    for (sql, mut expected) in cases {
        let mut got = run(&client, &cluster, sql.clone()).await;
        got.sort();
        expected.sort();
        assert_eq!(got, expected, "{sql}");
    }
}
