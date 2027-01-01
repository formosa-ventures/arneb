//! A coordinator and two workers as separate `arneb` processes over Parquet
//! files that both workers read.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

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

const NODES: [&str; 3] = ["coordinator", "worker-1", "worker-2"];

/// The node processes; killed when dropped so a failed test leaves none.
pub struct Cluster {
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
    /// Starts the nodes with the environment variables `env`, again with new
    /// ports when one lost its port. `data` writes the files into the
    /// directory it is given.
    pub fn start(data: impl Fn(&Path), env: &[(&str, &str)]) -> Cluster {
        for _ in 0..3 {
            if let Some(cluster) = Self::try_start(&data, env) {
                return cluster;
            }
        }
        panic!("no free ports for the cluster after three tries");
    }

    fn try_start(data: &impl Fn(&Path), env: &[(&str, &str)]) -> Option<Cluster> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        std::fs::create_dir(path.join("data")).unwrap();
        data(&path.join("data"));
        let (pg_port, coord_rpc) = (free_pg_port(), free_port());
        std::fs::write(
            path.join("coordinator.toml"),
            format!(
                "bind_address = \"127.0.0.1\"\nport = {pg_port}\n\n[cluster]\n\
                 role = \"coordinator\"\nrpc_port = {coord_rpc}\n\n[files]\nenabled = true\n"
            ),
        )
        .unwrap();
        for worker in &NODES[1..] {
            std::fs::write(
                path.join(format!("{worker}.toml")),
                format!(
                    "bind_address = \"127.0.0.1\"\n\n[cluster]\nrole = \"worker\"\n\
                     rpc_port = {}\ncoordinator_address = \"127.0.0.1:{coord_rpc}\"\n\
                     worker_id = \"{worker}\"\n",
                    free_port()
                ),
            )
            .unwrap();
        }
        let spawn = |name: &str| {
            let log = std::fs::File::create(path.join(format!("{name}.log"))).unwrap();
            let role = name.split('-').next().unwrap();
            Command::new(env!("CARGO_BIN_EXE_arneb"))
                .arg("--config")
                .arg(path.join(format!("{name}.toml")))
                .args(["--role", role, "--no-trino"])
                .env("RUST_LOG", "info")
                .envs(env.iter().copied())
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .expect("start arneb")
        };
        let cluster = Cluster {
            nodes: NODES.iter().map(|name| spawn(name)).collect(),
            pg_port,
            dir,
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        while cluster.active_workers() < 2 {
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

    /// The directory with the files of `start`.
    pub fn data(&self) -> std::path::PathBuf {
        self.dir.path().join("data")
    }

    pub async fn connect(&self) -> tokio_postgres::Client {
        let params = format!("host=127.0.0.1 port={} user=t dbname=memory", self.pg_port);
        let (client, connection) = tokio_postgres::connect(&params, tokio_postgres::NoTls)
            .await
            .unwrap_or_else(|e| panic!("{e}\n{}", self.logs()));
        tokio::spawn(connection);
        client
    }

    /// Where the logs of the workers end now, for [`stages_since`].
    ///
    /// [`stages_since`]: Self::stages_since
    pub fn mark(&self) -> Vec<usize> {
        NODES[1..].iter().map(|name| self.log(name).len()).collect()
    }

    /// What the workers logged since `mark`.
    #[allow(dead_code)] // not every test binary reads the logs
    pub fn worker_logs_since(&self, mark: &[usize]) -> String {
        let workers = NODES[1..].iter().zip(mark);
        let logs = workers.map(|(worker, from)| super::strip_ansi(&self.log(worker)[*from..]));
        logs.collect()
    }

    #[allow(dead_code)]
    /// The numbers of the stages that the workers were given since `mark`.
    pub fn stages_since(&self, mark: &[usize]) -> BTreeSet<u32> {
        let mut stages = BTreeSet::new();
        for (worker, from) in NODES[1..].iter().zip(mark) {
            let log = self.log(worker);
            for line in log[*from..].lines() {
                if line.contains("received task submission") {
                    let line = super::strip_ansi(line);
                    let stage = line.split("stage_id=").nth(1).unwrap();
                    let digits = stage.split(|c: char| !c.is_ascii_digit()).next();
                    stages.insert(digits.unwrap().parse().unwrap());
                }
            }
        }
        stages
    }

    /// Active, alive workers the coordinator's Web UI reports.
    fn active_workers(&self) -> usize {
        let Ok(mut stream) = TcpStream::connect(("127.0.0.1", self.pg_port + 1000)) else {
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
        serde_json::from_str::<Vec<serde_json::Value>>(body).map_or(0, |workers| {
            let active = |w: &&serde_json::Value| w["state"] == "active" && w["alive"] == true;
            workers.iter().filter(active).count()
        })
    }

    /// The port of a node was taken. It need not have exited: without its Web
    /// UI, which [`Self::active_workers`] asks, a coordinator keeps running.
    fn lost_a_port(&self) -> bool {
        NODES
            .iter()
            .any(|name| self.log(name).contains("Address already in use"))
    }

    fn log(&self, name: &str) -> String {
        std::fs::read_to_string(self.dir.path().join(format!("{name}.log"))).unwrap_or_default()
    }

    /// The last lines of every node's log.
    pub fn logs(&self) -> String {
        NODES
            .iter()
            .map(|name| {
                let log = self.log(name);
                let lines: Vec<&str> = log.lines().collect();
                let tail = &lines[lines.len().saturating_sub(20)..];
                format!("--- {name}\n{}\n", tail.join("\n"))
            })
            .collect()
    }
}
