//! Files read directly in a cluster: a coordinator with `[files] enabled`
//! and two workers run `read_parquet` over a glob as
//! separate `arneb` processes. The workers read the files the coordinator
//! listed, and the result matches the data. The Delta and Hudi tables every node
//! has configured are read as the coordinator planned them.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, Int64Array, ListArray};
use arrow::buffer::OffsetBuffer;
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

/// Four Parquet files of `(k BIGINT, g BIGINT)`: file `i` holds
/// `k = i*1000 .. i*1000+999`, `g = k % 5`.
fn write_data(dir: &Path) {
    let data = dir.join("data");
    std::fs::create_dir(&data).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Int64, false),
    ]));
    for i in 0..4i64 {
        let k: Vec<i64> = (i * 1000..i * 1000 + 1000).collect();
        let g: Vec<i64> = k.iter().map(|k| k % 5).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(g))],
        )
        .unwrap();
        let csv: String = (i * 1000..i * 1000 + 1000)
            .map(|k| format!("{k}|{}\n", k % 5))
            .collect();
        std::fs::write(data.join(format!("part-{i}.txt")), csv).unwrap();
        let json: String = (i * 1000..i * 1000 + 1000)
            .map(|k| format!("{{\"g\": {}, \"k\": {k}}}\n", k % 5))
            .collect();
        std::fs::write(data.join(format!("part-{i}.ndjson")), json).unwrap();
        let file = std::fs::File::create(data.join(format!("part-{i}.parquet"))).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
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

/// The `[[tables]]` entries of every node: Delta tables that Spark wrote,
/// and one that is not there, and the same of Hudi.
fn lake_tables() -> String {
    let crates = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
    [
        (
            "deletion_vectors",
            "delta",
            "delta/tests/data/spark/deletion_vectors",
        ),
        ("partitioned", "delta", "delta/tests/data/spark/partitioned"),
        ("missing", "delta", "delta/tests/data/spark/missing"),
        ("hudi", "hudi", "hudi/tests/data/v9/partitioned"),
        ("hudi_old", "hudi", "hudi/tests/data/v6/maintained"),
        ("hudi_mor", "hudi", "hudi/tests/data/v9/merge_on_read"),
    ]
    .iter()
    .map(|(name, format, path)| {
        format!(
            "\n[[tables]]\nname = \"{name}\"\npath = \"{crates}/{path}\"\nformat = \"{format}\"\n"
        )
    })
    .collect()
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
             rpc_port = {coord_rpc}\n\n[files]\nenabled = true\n{}",
            lake_tables()
        ),
    )
    .unwrap();
    for n in 1..=2 {
        std::fs::write(
            dir.path().join(format!("worker-{n}.toml")),
            format!(
                "bind_address = \"127.0.0.1\"\n\n[cluster]\nrole = \"worker\"\nrpc_port = {}\n\
                 coordinator_address = \"127.0.0.1:{coord_rpc}\"\nworker_id = \"worker-{n}\"\n{}",
                free_port(),
                lake_tables()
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
async fn workers_read_the_files_the_coordinator_planned() {
    let cluster = start_cluster();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);

    let data = format!("{}/data", cluster.dir.path().display());
    let rows = run(
        &client,
        &cluster,
        format!(
            "SELECT g, count(*), sum(k) FROM read_parquet('{data}/part-*.parquet') WHERE k >= 500 \
         GROUP BY g ORDER BY g"
        ),
    )
    .await;
    // The same data as CSV without a header: the workers parse it with the
    // options the coordinator planned.
    let csv_rows = run(
        &client,
        &cluster,
        format!(
            "SELECT column_2, count(*), sum(column_1) \
         FROM read_csv('{data}/part-*.txt', header => false, delim => '|') \
         WHERE column_1 >= 500 GROUP BY column_2 ORDER BY column_2"
        ),
    )
    .await;

    // And as newline-delimited JSON, read by key.
    let json_rows = run(
        &client,
        &cluster,
        format!(
            "SELECT g, count(*), sum(k) FROM read_json('{data}/part-*.ndjson') WHERE k >= 500 \
         GROUP BY g ORDER BY g"
        ),
    )
    .await;

    // Read by name on the workers: the same rows.
    let union_rows = run(
        &client,
        &cluster,
        format!(
            "SELECT g, count(*), sum(k) FROM read_parquet('{data}/part-*.parquet', \
             union_by_name => true) WHERE k >= 500 GROUP BY g ORDER BY g"
        ),
    )
    .await;

    // k = 500..3999, grouped by k % 5.
    let expected: Vec<Vec<String>> = (0..5i64)
        .map(|g| {
            let ks: Vec<i64> = (500..4000).filter(|k| k % 5 == g).collect();
            vec![
                g.to_string(),
                ks.len().to_string(),
                ks.iter().sum::<i64>().to_string(),
            ]
        })
        .collect();
    assert_eq!(rows, expected, "{}", cluster.logs());
    assert_eq!(csv_rows, expected, "{}", cluster.logs());
    assert_eq!(json_rows, expected, "{}", cluster.logs());
    assert_eq!(union_rows, expected, "{}", cluster.logs());

    // The query ran across the workers, not on the coordinator alone.
    let distributed = cluster
        .log("coordinator")
        .lines()
        .any(|line| line.contains("starting distributed execution"));
    assert!(distributed, "{}", cluster.logs());
}

#[tokio::test(flavor = "multi_thread")]
async fn workers_read_delta_tables() {
    let cluster = start_cluster();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);

    let rows = run(
        &client,
        &cluster,
        "SELECT id % 10, count(*), sum(id) FROM file.default.deletion_vectors \
         WHERE id >= 5 GROUP BY id % 10 ORDER BY 1"
            .to_string(),
    )
    .await;
    let expected: Vec<Vec<String>> = (0..10i64)
        .filter(|last| *last != 3)
        .map(|last| {
            let ids = (5..1000).filter(|id| id % 10 == last && !(500..600).contains(id));
            let ids: Vec<i64> = ids.collect();
            let sum: i64 = ids.iter().sum();
            vec![last.to_string(), ids.len().to_string(), sum.to_string()]
        })
        .collect();
    assert_eq!(rows, expected, "{}", cluster.logs());
    assert!(
        cluster
            .log("coordinator")
            .contains("starting distributed execution"),
        "{}",
        cluster.logs()
    );

    // By its path: the workers have it from the plan.
    let sql = |path: &str| {
        let data = concat!(env!("CARGO_MANIFEST_DIR"), "/../delta/tests/data/spark");
        let data = data.replace('\\', "/");
        format!("SELECT count(*), sum(id) FROM read_delta('{data}/{path}') t WHERE t.id < 500")
    };
    let rows = run(&client, &cluster, sql("deletion_vectors")).await;
    let ids: Vec<i64> = (0..500).filter(|id| id % 10 != 3).collect();
    let sum: i64 = ids.iter().sum();
    assert_eq!(rows, [[ids.len().to_string(), sum.to_string()]]);
    let error = client.simple_query(&sql("missing")).await.unwrap_err();
    let error = error.as_db_error().unwrap().message().to_string();
    assert!(
        error.contains("read_delta('") && error.contains("missing')"),
        "{error}"
    );

    // A filter on a partition column, which no data file has.
    let rows = run(
        &client,
        &cluster,
        "SELECT p.id, d.v FROM file.default.partitioned p \
         JOIN file.default.deletion_vectors d ON d.id = p.id WHERE p.day < DATE '2025-01-01' \
         ORDER BY p.id"
            .to_string(),
    )
    .await;
    assert_eq!(rows, [["1", "v1"]], "{}", cluster.logs());

    // A table that cannot be read says so.
    let error = client
        .simple_query("SELECT * FROM file.default.missing")
        .await
        .unwrap_err();
    let message = error.as_db_error().unwrap().message().to_string();
    assert!(message.contains("cannot read table missing"), "{message}");
}

/// A plan travels to the workers as JSON. Its parser stopped at 128 levels,
/// which 59 operators in a chain reached; about 285 aborted the coordinator.
#[tokio::test(flavor = "multi_thread")]
async fn long_operator_chains_run_on_the_workers() {
    let cluster = start_cluster();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);

    let data = format!("{}/data/part-*.parquet", cluster.dir.path().display());
    let chain = |op: &str, terms: usize, term: &dyn Fn(usize) -> String| {
        (0..terms).map(term).collect::<Vec<_>>().join(op)
    };
    let ne = |terms: usize| chain(" AND ", terms, &|i| format!("k <> {i}"));
    let eq = |terms: usize| chain(" OR ", terms, &|i| format!("k = {i}"));
    let plus = |terms: usize| chain(" + ", terms, &|_| "g".to_string());
    for (what, expected) in [
        (
            format!("count(*) FROM read_parquet('{data}') WHERE {}", ne(60)),
            3940,
        ),
        (
            format!("count(*) FROM read_parquet('{data}') WHERE {}", ne(3000)),
            1000,
        ),
        (
            format!("count(*) FROM read_parquet('{data}') WHERE {}", eq(60)),
            60,
        ),
        (
            format!("count(*) FROM read_parquet('{data}') WHERE {}", eq(3000)),
            3000,
        ),
        // g = 0, 1, 2, 3, 4 for 800 rows each.
        (
            format!("sum({}) FROM read_parquet('{data}')", plus(60)),
            60 * 8000,
        ),
        (
            format!("sum({}) FROM read_parquet('{data}')", plus(285)),
            285 * 8000,
        ),
    ] {
        let rows = run(&client, &cluster, format!("SELECT {what}")).await;
        assert_eq!(rows, vec![vec![expected.to_string()]], "SELECT {what:.80}");
    }
    let distributed = cluster
        .log("coordinator")
        .lines()
        .filter(|line| line.contains("starting distributed execution"))
        .count();
    assert_eq!(distributed, 6, "{}", cluster.logs());
}

/// Two Parquet files whose Arrow schema says more than the type of a column:
/// the elements of a list have other names than here, or cannot be NULL, and
/// a field has an ID.
fn write_annotated(dir: &Path) {
    let list = |field: Field, values: Vec<Option<i64>>, lengths: [usize; 3]| {
        let values = Arc::new(Int64Array::from(values));
        ListArray::new(
            Arc::new(field),
            OffsetBuffer::from_lengths(lengths),
            values,
            Some(vec![true, false, true].into()),
        )
    };
    for (i, element) in ["element", "array"].into_iter().enumerate() {
        let k = i as i64 * 3;
        let some = list(
            Field::new(element, DataType::Int64, true),
            vec![Some(k), None],
            [2, 0, 0],
        );
        let full = list(
            Field::new(element, DataType::Int64, false),
            vec![Some(k), Some(7)],
            [1, 0, 1],
        );
        let deep = ListArray::new(
            Arc::new(Field::new(element, some.data_type().clone(), true)),
            OffsetBuffer::from_lengths([1, 2, 0]),
            Arc::new(some.clone()),
            None,
        );
        let id = |n: usize| HashMap::from([("PARQUET:field_id".to_string(), n.to_string())]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_metadata(id(i + 1)),
            Field::new("some", some.data_type().clone(), true),
            Field::new("full", full.data_type().clone(), true),
            Field::new("deep", deep.data_type().clone(), true).with_metadata(id(i + 5)),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![k, k + 1, k + 2])),
                Arc::new(some),
                Arc::new(full),
                Arc::new(deep),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.join(format!("annotated-{i}.parquet"))).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
}

/// The nodes agree on the type of a column, not on every detail that a file
/// adds to it.
#[tokio::test(flavor = "multi_thread")]
async fn columns_of_a_file_travel_between_the_nodes() {
    let cluster = start_cluster();
    write_annotated(cluster.dir.path());
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);

    let both = format!("'{}/annotated-*.parquet'", cluster.dir.path().display());
    let one = format!("'{}/annotated-0.parquet'", cluster.dir.path().display());
    let first = ["0", "{0,NULL}", "{0}", "[[0,null]]"];
    let mut failed = Vec::new();
    for (sql, expected) in [
        (
            format!("SELECT * FROM {both} WHERE k < 5 ORDER BY k"),
            vec![
                first.to_vec(),
                vec!["1", "NULL", "NULL", "[null,[]]"],
                vec!["2", "{}", "{7}", "[]"],
                vec!["3", "{3,NULL}", "{3}", "[[3,null]]"],
                vec!["4", "NULL", "NULL", "[null,[]]"],
            ],
        ),
        (
            format!("SELECT * FROM {one} WHERE k = 0"),
            vec![first.to_vec()],
        ),
        (
            format!("SELECT * FROM {both} ORDER BY k LIMIT 1"),
            vec![first.to_vec()],
        ),
        // As both sides of a join, which read one stage together.
        (
            format!("SELECT a.k, b.some FROM {both} a FULL JOIN {both} b ON a.k = b.k + 5 ORDER BY b.k, a.k"),
            vec![
                vec!["5", "{0,NULL}"],
                vec!["NULL", "NULL"],
                vec!["NULL", "{}"],
                vec!["NULL", "{3,NULL}"],
                vec!["NULL", "NULL"],
                vec!["NULL", "{}"],
                vec!["0", "NULL"],
                vec!["1", "NULL"],
                vec!["2", "NULL"],
                vec!["3", "NULL"],
                vec!["4", "NULL"],
            ],
        ),
        // Broadcast.
        (
            format!("SELECT a.* FROM {both} a JOIN (SELECT DISTINCT k AS j FROM {one}) b ON a.k = b.j WHERE a.k = 0"),
            vec![first.to_vec()],
        ),
        // A column that only one of the files annotates in this way.
        (
            format!("SELECT k FROM {both} WHERE k > 3 ORDER BY k DESC"),
            vec![vec!["5"], vec!["4"]],
        ),
    ] {
        match client.simple_query(&sql).await {
            Ok(messages) => {
                let rows: Vec<Vec<&str>> = messages
                    .iter()
                    .filter_map(|m| match m {
                        tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                            (0..row.len())
                                .map(|i| row.get(i).unwrap_or("NULL"))
                                .collect(),
                        ),
                        _ => None,
                    })
                    .collect();
                if rows != expected {
                    failed.push(format!("{sql}\n   {rows:?}"));
                }
            }
            Err(e) => failed.push(format!("{sql}\n   {e:?}")),
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn workers_read_hudi_tables() {
    let cluster = start_cluster();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=arneb", cluster.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect: {e}\n{}", cluster.logs()));
    tokio::spawn(connection);

    let sql = "SELECT h.region, count(*), sum(h.id), max(o.v) FROM file.default.hudi h \
               LEFT JOIN file.default.hudi_old o ON o.id = h.id \
               WHERE h.day >= DATE '2024-01-01' GROUP BY h.region ORDER BY 1";
    let rows = run(&client, &cluster, sql.to_string()).await;
    assert_eq!(
        rows,
        [["x", "2", "8", "v1"], ["y z", "1", "4", "v4"]],
        "{}",
        cluster.logs()
    );
    assert!(
        cluster
            .log("coordinator")
            .contains("starting distributed execution"),
        "{}",
        cluster.logs()
    );

    let error = client
        .simple_query("SELECT * FROM file.default.hudi_mor")
        .await
        .unwrap_err();
    let error = error.as_db_error().unwrap().message().to_string();
    assert!(error.contains("MERGE_ON_READ"), "{error}");
}
