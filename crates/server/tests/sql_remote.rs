//! `arneb sql --server` and `arneb login` end to end, against a real
//! `arneb serve` with password auth and `/api/v2`: the same output as local
//! mode, results across many pages, Ctrl-C cancelling the statement on the
//! server, token and Basic auth, TLS with a test CA, and `arneb login`
//! storing a token.

use std::io::Write;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

const ARNEB: &str = env!("CARGO_BIN_EXE_arneb");

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn path(p: &Path) -> &str {
    p.to_str().unwrap()
}

/// A free port `p` with `p + 1000` (the Web port) free too, and a free
/// cluster RPC port.
fn free_ports() -> (u16, u16) {
    // macOS hands out ports in order, so 1,500 in a row can be too high.
    for _ in 0..5_000 {
        let pg = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = pg.local_addr().unwrap().port();
        if port > 64_000 {
            continue;
        }
        let Ok(web) = TcpListener::bind(("127.0.0.1", port + 1000)) else {
            continue;
        };
        let rpc = TcpListener::bind("127.0.0.1:0").unwrap();
        let rpc_port = rpc.local_addr().unwrap().port();
        drop((pg, web, rpc));
        return (port, rpc_port);
    }
    panic!("no free port pair");
}

/// The tables the server serves, written by `arneb sql` itself: `t` (a
/// few typed rows) and `big` (10,000 rows of a number and 100 bytes).
fn write_tables(dir: &Path) {
    for (file, sql) in [
        (
            "t.parquet",
            "SELECT * FROM (VALUES \
             (1, 'x', 2.5, DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05.123', ARRAY[1, 2]), \
             (2, NULL, 3.5, DATE '2024-02-03', TIMESTAMP '2024-01-02 03:04:05', ARRAY[3])) \
             AS t(id, s, f, d, ts, arr)",
        ),
        (
            "big.parquet",
            "WITH d(x) AS (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) \
             SELECT a.x*1000 + b.x*100 + c.x*10 + e.x AS n, lpad('', 100, 'x') AS pad \
             FROM d a, d b, d c, d e",
        ),
    ] {
        let out = Command::new(ARNEB)
            .args(["sql", "--format", "parquet", "-o"])
            .arg(dir.join(file))
            .args(["-c", sql])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", text(&out.stderr));
    }
}

fn password_hash(password: &str) -> String {
    let mut child = Command::new(ARNEB)
        .args(["hash-password", "--iterations", "16"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "{password}").unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    text(&out.stdout).trim().to_string()
}

/// A standalone `arneb serve` with password auth (alice / secret), small
/// result pages, and the two tables in `file.default`.
struct Server {
    child: Child,
    web_port: u16,
    dir: tempfile::TempDir,
}

impl Server {
    fn start() -> Self {
        Self::start_with(&[])
    }

    /// [`Server::start`], with `env` set for the server.
    ///
    /// `free_ports` releases its ports before the server binds them, so
    /// a test running alongside can take one in between. A server that
    /// exits on "Address already in use" is started again on new ports.
    fn start_with(env: &[(&str, &str)]) -> Self {
        for _ in 0..5 {
            if let Some(server) = Self::try_start(env) {
                return server;
            }
        }
        panic!("no free ports after 5 attempts");
    }

    /// `None` when the server lost one of its ports to another process
    /// (dropping it stops the server).
    fn try_start(env: &[(&str, &str)]) -> Option<Self> {
        let dir = tempfile::tempdir().unwrap();
        write_tables(dir.path());
        let (port, rpc_port) = free_ports();
        let config = format!(
            r#"bind_address = "127.0.0.1"
port = {port}

[cluster]
rpc_port = {rpc_port}

[auth]
type = "password"

[[auth.users]]
name = "alice"
password_hash = "{hash}"

[[tables]]
name = "t"
path = "{t}"
format = "parquet"

[[tables]]
name = "big"
path = "{big}"
format = "parquet"
"#,
            hash = password_hash("secret"),
            t = path(&dir.path().join("t.parquet")),
            big = path(&dir.path().join("big.parquet")),
        );
        let config_path = dir.path().join("arneb.toml");
        std::fs::write(&config_path, config).unwrap();
        let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
        let child = Command::new(ARNEB)
            .args(["serve", "--no-trino", "--config"])
            .arg(&config_path)
            // About 18 rows of `big` per page, so a result spans hundreds.
            .env("ARNEB_AGENT_DEFAULT_PAGE_BYTES", "2048")
            // `arneb=info` for the "web UI listening" line `wait_ready` waits for.
            .env("RUST_LOG", "warn,arneb=info")
            .envs(env.iter().copied())
            // Tracing goes to stdout, a fatal error to stderr: both to the log.
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let mut server = Server {
            child,
            web_port: port + 1000,
            dir,
        };
        server.wait_ready().then_some(server)
    }

    /// `false` when the server lost a port: pgwire or Flight (the server
    /// exits) or the Web port (it keeps running without the Web UI, and
    /// whatever else holds that port may answer the health check, so its
    /// own "web UI listening" line has to come first).
    fn wait_ready(&mut self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait().unwrap() {
                let log = self.log();
                if log.contains("Address already in use") {
                    return false;
                }
                panic!("the server exited ({status}): {log}");
            }
            let log = self.log();
            if log.contains("web UI listener failed") {
                return false;
            }
            if !log.contains("web UI listening") {
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
            if let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", self.web_port)) {
                use std::io::Read;
                let _ = stream.write_all(b"GET /api/v2/health HTTP/1.0\r\n\r\n");
                let mut reply = String::new();
                let _ = stream.read_to_string(&mut reply);
                if reply.contains("200 OK") {
                    return true;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("the server did not start: {}", self.log());
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("server.log")).unwrap_or_default()
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.web_port)
    }

    /// `GET /api/v2/<path>` as alice, with Basic.
    fn get(&self, path: &str) -> Value {
        let url = format!("{}/api/v2/{path}", self.url());
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            reqwest::Client::new()
                .get(url)
                .basic_auth("alice", Some("secret"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap()
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// `arneb <args>` with its own home (so no real profile or history is
/// read or written), none of the credential variables, and `env` set.
fn arneb(home: &Path, args: &[&str], env: &[(&str, &str)], stdin: Option<&str>) -> Output {
    let mut child = command(home, args, env).spawn().unwrap();
    {
        let mut input = child.stdin.take().unwrap();
        input
            .write_all(stdin.unwrap_or_default().as_bytes())
            .unwrap();
    }
    child.wait_with_output().unwrap()
}

fn command(home: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut command = Command::new(ARNEB);
    command
        .args(args)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env_remove("ARNEB_TOKEN")
        .env_remove("ARNEB_PASSWORD")
        .env_remove("ARNEB_PROFILE")
        .envs(env.iter().copied())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

const ALICE: &[(&str, &str)] = &[("ARNEB_PASSWORD", "secret")];

#[test]
fn remote_results_read_as_local_ones() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let url = server.url();
    let table = path(&server.dir.path().join("t.parquet")).to_string();
    for format in ["table", "csv", "tsv", "json", "ndjson", "markdown"] {
        // CSV has no arrays.
        let sql = if format.ends_with("sv") {
            "SELECT id, s, f, d, ts FROM t ORDER BY id"
        } else {
            "SELECT * FROM t ORDER BY id"
        };
        let local = arneb(
            home.path(),
            &["sql", &table, "--format", format, "-c", sql],
            &[],
            None,
        );
        assert!(local.status.success(), "{}", text(&local.stderr));
        let remote = arneb(
            home.path(),
            &[
                "sql",
                "--server",
                &url,
                "--user",
                "alice",
                "--catalog",
                "file",
                "--schema",
                "default",
                "--format",
                format,
                "-c",
                sql,
            ],
            ALICE,
            None,
        );
        assert!(
            remote.status.success(),
            "{format}: {}",
            text(&remote.stderr)
        );
        assert_eq!(text(&remote.stdout), text(&local.stdout), "{format}");
    }

    // A script from a file and from stdin, with USE and meta commands.
    let script = home.path().join("script.sql");
    std::fs::write(
        &script,
        "USE file.default;\nSELECT count(*) AS c FROM big;\n",
    )
    .unwrap();
    let out = arneb(
        home.path(),
        &[
            "sql",
            "--server",
            &url,
            "--user",
            "alice",
            "--format",
            "csv",
            "-f",
            path(&script),
        ],
        ALICE,
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "c\n10000\n");
    let out = arneb(
        home.path(),
        &[
            "sql", "--server", &url, "--user", "alice", "--format", "csv",
        ],
        ALICE,
        Some("USE file.default;\n.tables\n\\d t\nSELECT max(n) AS m FROM big;\n.schema t\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(
        stdout.starts_with("name\nbig\nt\ncolumn,type,nullable\nid,bigint,"),
        "{stdout}"
    );
    assert!(stdout.contains("\nm\n9999\n"), "{stdout}");
    assert!(
        stdout.contains("CREATE TABLE file.default.t (\n  id bigint"),
        "{stdout}"
    );

    // An error reads as in local mode, and stops the run with status 1.
    let local = arneb(
        home.path(),
        &["sql", &table, "-c", "SELECT * FROM nope"],
        &[],
        None,
    );
    let remote = arneb(
        home.path(),
        &[
            "sql",
            "--server",
            &url,
            "--user",
            "alice",
            "-c",
            "SELECT * FROM nope",
            "-c",
            "SELECT 1",
        ],
        ALICE,
        None,
    );
    assert_eq!(remote.status.code(), Some(1));
    assert_eq!(local.status.code(), Some(1));
    assert_eq!(text(&remote.stderr), text(&local.stderr));
    assert_eq!(text(&remote.stderr), "Error: table not found: nope\n");
    assert!(remote.stdout.is_empty());

    // Local-only arguments are refused in remote mode, and remote-only ones
    // without a server.
    let out = arneb(home.path(), &["sql", "--server", &url, &table], ALICE, None);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out.stderr));
    let out = arneb(
        home.path(),
        &["sql", "--catalog", "file", "-c", "SELECT 1"],
        &[],
        None,
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(text(&out.stderr).contains("--catalog is for remote mode"));
}

#[test]
fn a_result_is_read_across_many_pages() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let url = server.url();
    let out = arneb(
        home.path(),
        &[
            "sql",
            "--server",
            &url,
            "--user",
            "alice",
            "--catalog",
            "file",
            "--schema",
            "default",
            "--max-rows",
            "10000",
            "--format",
            "csv",
            "-c",
            "SELECT n, pad FROM big ORDER BY n",
        ],
        ALICE,
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(out.stderr.is_empty(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 10_001);
    assert_eq!(lines[0], "n,pad");
    let pad = "x".repeat(100);
    for (i, line) in lines[1..].iter().enumerate() {
        assert_eq!(*line, format!("{i},{pad}"));
    }

    // Past the server's default max_rows, a script fails rather than write
    // a short result.
    let out = arneb(
        home.path(),
        &[
            "sql",
            "--server",
            &url,
            "--user",
            "alice",
            "--format",
            "csv",
            "-c",
            "SELECT n FROM file.default.big",
        ],
        ALICE,
        None,
    );
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stderr));
    assert!(out.stdout.is_empty(), "{}", text(&out.stdout));
    let stderr = text(&out.stderr);
    assert!(
        stderr.starts_with("Error: result truncated: the result has more than 1000 rows")
            && stderr.contains("its rows were not written"),
        "{stderr}"
    );
    // So does a script from stdin, and a Parquet file is not written.
    let parquet = home.path().join("out.parquet");
    let out = arneb(
        home.path(),
        &[
            "sql",
            "--server",
            &url,
            "--user",
            "alice",
            "--format",
            "parquet",
            "-o",
            path(&parquet),
        ],
        ALICE,
        Some("SELECT n FROM file.default.big;\n"),
    );
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stderr));
    assert!(!parquet.exists());
}

#[test]
fn polls_keep_to_a_small_max_wait() {
    // Below the client's usual one-second poll: the server refuses longer
    // waits, and the client must keep to its limit.
    let server = Server::start_with(&[("ARNEB_AGENT_MAX_WAIT_MS", "50")]);
    let home = tempfile::tempdir().unwrap();
    // Long enough to be still running after the submit.
    let sql = "SELECT count(*) AS c FROM file.default.big a JOIN file.default.big b \
               ON a.pad = b.pad WHERE a.n < 300";
    let out = arneb(
        home.path(),
        &[
            "sql",
            "--server",
            &server.url(),
            "--user",
            "alice",
            "--format",
            "csv",
            "-c",
            sql,
        ],
        ALICE,
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "c\n3000000\n");
}

#[test]
fn decimals_doubles_binary_and_zoned_timestamps_read_as_local_ones() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    // The doubles have 17 significant digits; parsed without care, some
    // come back one digit off.
    let sql = "SELECT CAST(12345.67 AS DECIMAL(12,2)) AS dec, \
               CAST(-0.5 AS DECIMAL(38,10)) AS wide, \
               212.91890726713459e0 AS d1, 479.60756426982596e0 AS d2, \
               0.1e0 + 0.2e0 AS d3, 985.6906946328695e0 / 3 AS d4, \
               CAST('abc' AS VARBINARY) AS bin, \
               CAST(TIMESTAMP '2024-01-02 03:04:05.123' AS TIMESTAMP WITH TIME ZONE) AS tz";
    for format in ["table", "csv", "json"] {
        let local = arneb(
            home.path(),
            &["sql", "--format", format, "-c", sql],
            &[],
            None,
        );
        assert!(local.status.success(), "{}", text(&local.stderr));
        let remote = arneb(
            home.path(),
            &[
                "sql",
                "--server",
                &server.url(),
                "--user",
                "alice",
                "--format",
                format,
                "-c",
                sql,
            ],
            ALICE,
            None,
        );
        assert!(
            remote.status.success(),
            "{format}: {}",
            text(&remote.stderr)
        );
        assert_eq!(text(&remote.stdout), text(&local.stdout), "{format}");
    }
}

#[cfg(unix)]
#[test]
fn ctrl_c_cancels_the_statement_on_the_server() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let url = server.url();
    // About 10^8 joined rows: long enough to interrupt.
    let sql = "SELECT count(*) FROM file.default.big a JOIN file.default.big b ON a.pad = b.pad";
    let child = command(
        home.path(),
        &["sql", "--server", &url, "--user", "alice", "-c", sql],
        ALICE,
    )
    .spawn()
    .unwrap();
    let running = |server: &Server| -> Option<String> {
        server.get("queries?state=running")["queries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|q| q["sql"] == sql)
            .map(|q| q["query_id"].as_str().unwrap().to_string())
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let id = loop {
        if let Some(id) = running(&server) {
            break id;
        }
        assert!(Instant::now() < deadline, "the statement never ran");
        std::thread::sleep(Duration::from_millis(50));
    };
    // The client is polling the statement by now.
    std::thread::sleep(Duration::from_millis(300));
    let kill = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(kill.success());
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stderr));
    assert_eq!(text(&out.stderr), "Error: statement cancelled\n");

    let state = server.get(&format!("queries/{id}"))["state"].clone();
    assert_eq!(state, "Cancelled", "{}", server.log());
}

/// `arneb login` as alice, with the password on stdin; returns its output.
fn login(home: &Path, args: &[&str]) -> Output {
    let mut all = vec!["login", "--user", "alice", "--password-stdin"];
    all.extend_from_slice(args);
    arneb(home, &all, &[], Some("secret\n"))
}

fn profile_token(home: &Path, profile: &str) -> String {
    let file = home.join(".config/arneb/config.toml");
    let config: toml::Table = toml::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    config["profiles"][profile]["token"]
        .as_str()
        .unwrap()
        .to_string()
}

#[test]
fn login_stores_a_token_that_sql_signs_in_with() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let url = server.url();
    let out = login(home.path(), &["--server", &url, "--profile", "dev"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let file = home.path().join(".config/arneb/config.toml");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let token = profile_token(home.path(), "dev");
    assert!(token.starts_with("arneb_"), "an API token");
    // The token is never printed.
    assert!(!text(&out.stdout).contains(&token) && !text(&out.stderr).contains(&token));

    // By profile, or by the server's URL; no password needed.
    for args in [
        vec!["sql", "--profile", "dev"],
        vec!["sql", "--server", url.as_str()],
    ] {
        let mut args = args.clone();
        args.extend([
            "--format",
            "csv",
            "-c",
            "SELECT count(*) AS c FROM file.default.t",
        ]);
        let out = arneb(home.path(), &args, &[], None);
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert_eq!(text(&out.stdout), "c\n2\n");
    }
    let out = arneb(
        home.path(),
        &["sql", "--format", "csv", "-c", "SELECT 1 AS one"],
        &[("ARNEB_PROFILE", "dev")],
        None,
    );
    assert_eq!(text(&out.stdout), "one\n1\n", "{}", text(&out.stderr));

    // Logging in again replaces the token and revokes the old one.
    let out = login(home.path(), &["--profile", "dev"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let renewed = profile_token(home.path(), "dev");
    assert_ne!(renewed, token);
    let tokens = server.get("tokens")["tokens"].as_array().unwrap().len();
    assert_eq!(tokens, 1, "the old token is revoked");
    assert!(
        text(&out.stderr).contains("Revoked the previous token"),
        "{}",
        text(&out.stderr)
    );

    // So does a login to another server (here the same one under another
    // name): the old token is revoked on its own server, with itself.
    let other = format!("http://localhost:{}", server.web_port);
    let out = login(home.path(), &["--profile", "dev", "--server", &other]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let third = profile_token(home.path(), "dev");
    let tokens = server.get("tokens")["tokens"].as_array().unwrap().len();
    assert_eq!(tokens, 1, "the token for the first server is revoked");

    // When the old server cannot be reached, the user is told the old
    // token is still valid, by its id, never by the token itself.
    let id = third.split('_').nth(1).unwrap().to_string();
    let config = std::fs::read_to_string(&file)
        .unwrap()
        .replace(&other, "http://127.0.0.1:1");
    std::fs::write(&file, config).unwrap();
    let out = login(home.path(), &["--profile", "dev", "--server", &url]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains(&format!("could not revoke the previous token {id}"))
            && stderr.contains("still valid"),
        "{stderr}"
    );
    assert!(!stderr.contains(&third), "{stderr}");
    assert_eq!(server.get("tokens")["tokens"].as_array().unwrap().len(), 2);

    // A wrong password stores nothing.
    let out = arneb(
        home.path(),
        &[
            "login",
            "--server",
            &url,
            "--user",
            "alice",
            "--password-stdin",
            "--profile",
            "x",
        ],
        &[],
        Some("wrong\n"),
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(
        text(&out.stderr).contains("refused the user or password"),
        "{}",
        text(&out.stderr)
    );
    assert!(!std::fs::read_to_string(&file)
        .unwrap()
        .contains("[profiles.x]"));
}

#[test]
fn tokens_and_basic_auth_are_checked() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let url = server.url();
    assert!(login(home.path(), &["--server", &url]).status.success());
    let token = profile_token(home.path(), "default");
    let token_file = home.path().join("token");
    std::fs::write(&token_file, format!("{token}\n")).unwrap();
    // The profile is set aside: only the credential under test is sent.
    std::fs::rename(
        home.path().join(".config/arneb/config.toml"),
        home.path().join("saved.toml"),
    )
    .unwrap();

    let run = |args: &[&str], env: &[(&str, &str)]| {
        let mut all = vec!["sql", "--server", url.as_str(), "--format", "csv"];
        all.extend_from_slice(args);
        all.extend(["-c", "SELECT 1 AS one"]);
        arneb(home.path(), &all, env, None)
    };
    let ok = |out: Output| {
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert_eq!(text(&out.stdout), "one\n1\n");
    };
    let refused = |out: Output| {
        assert_eq!(out.status.code(), Some(2), "{}", text(&out.stderr));
        assert!(
            text(&out.stderr).contains("refused the credentials"),
            "{}",
            text(&out.stderr)
        );
        assert!(out.stdout.is_empty());
    };
    ok(run(&[], &[("ARNEB_TOKEN", &token)]));
    ok(run(&["--token-file", path(&token_file)], &[]));
    ok(run(&["--user", "alice"], ALICE));
    refused(run(
        &[],
        &[("ARNEB_TOKEN", "arneb_0123456789abcdef_bm90IGEgdG9rZW4")],
    ));
    refused(run(&["--user", "alice"], &[("ARNEB_PASSWORD", "wrong")]));
    refused(run(&[], &[]));
    // A refused token is not echoed back.
    let out = run(
        &[],
        &[("ARNEB_TOKEN", "arneb_0123456789abcdef_c2VjcmV0c2VjcmV0")],
    );
    assert!(!text(&out.stderr).contains("c2VjcmV0c2VjcmV0"));

    // The first credential found is the one sent: --token-file, --user,
    // ARNEB_TOKEN, the profile's token, then its user. Each pair below
    // passes only when the first is used, and fails only when it is.
    let bad = "arneb_0123456789abcdef_bm90IGEgdG9rZW4";
    let bad_file = home.path().join("bad-token");
    std::fs::write(&bad_file, bad).unwrap();
    let wrong_password = [("ARNEB_PASSWORD", "wrong")];
    ok(run(
        &["--token-file", path(&token_file), "--user", "alice"],
        &wrong_password,
    ));
    refused(run(
        &["--token-file", path(&bad_file), "--user", "alice"],
        ALICE,
    ));
    ok(run(&["--user", "alice"], &[("ARNEB_TOKEN", bad), ALICE[0]]));
    refused(run(
        &["--user", "alice"],
        &[("ARNEB_TOKEN", &token), wrong_password[0]],
    ));
    let profile = |token: &str| {
        std::fs::create_dir_all(home.path().join(".config/arneb")).unwrap();
        std::fs::write(
            home.path().join(".config/arneb/config.toml"),
            format!("[profiles.p]\nserver = \"{url}\"\nuser = \"alice\"\ntoken = \"{token}\"\n"),
        )
        .unwrap();
    };
    profile(bad);
    ok(run(&[], &[("ARNEB_TOKEN", &token)]));
    refused(run(&[], &[]));
    profile(&token);
    refused(run(&[], &[("ARNEB_TOKEN", bad)]));
    // The profile's token before its user.
    ok(run(&[], &wrong_password));
    std::fs::write(
        home.path().join(".config/arneb/config.toml"),
        format!("[profiles.p]\nserver = \"{url}\"\nuser = \"alice\"\n"),
    )
    .unwrap();
    ok(run(&[], ALICE));
    refused(run(&[], &wrong_password));

    // A profile's settings stay with its server: the same server under
    // another name is another server, so the profile's token is not sent,
    // and its default catalog and schema and its max_rows are not used.
    let other = format!("http://localhost:{}", server.web_port);
    std::fs::write(
        home.path().join(".config/arneb/config.toml"),
        format!(
            "[profiles.p]\nserver = \"{url}\"\ntoken = \"{token}\"\ncatalog = \"nope\"\n\
             schema = \"nope\"\nmax_rows = 1\n"
        ),
    )
    .unwrap();
    let sql_as = |extra: &[&str], sql: &str, env: &[(&str, &str)]| {
        let mut args = vec!["sql", "--profile", "p", "--format", "csv"];
        args.extend_from_slice(extra);
        args.extend(["-c", sql]);
        arneb(home.path(), &args, env, None)
    };
    let two_rows = "SELECT n FROM file.default.big ORDER BY n LIMIT 2";
    // On the profile's own server, all of it applies.
    let out = sql_as(&[], "SELECT count(*) AS c FROM t", &[]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stderr));
    let out = sql_as(&[], two_rows, &[]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stderr));
    assert!(text(&out.stderr).contains("result truncated"));
    // On another, none of it does.
    refused(sql_as(&["--server", &other], two_rows, &[]));
    let out = sql_as(&["--server", &other, "--user", "alice"], two_rows, ALICE);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "n\n0\n1\n");
    let out = sql_as(
        &["--server", &other, "--user", "alice"],
        "SELECT count(*) AS c FROM t",
        ALICE,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "c\n2\n");

    // A server URL with a password in it is refused, and not echoed.
    let with_password = format!("http://alice:hunter2@127.0.0.1:{}", server.web_port);
    let out = arneb(
        home.path(),
        &["sql", "--server", &with_password, "-c", "SELECT 1"],
        &[],
        None,
    );
    assert_eq!(out.status.code(), Some(2), "{}", text(&out.stderr));
    assert!(
        !text(&out.stderr).contains("hunter2"),
        "{}",
        text(&out.stderr)
    );
}

/// A TLS-terminating proxy in front of the Web port, with a certificate
/// for `localhost` from a fresh CA, loaded the way the server loads its
/// own `[tls]`. Returns its port and the CA's PEM file.
fn tls_proxy(runtime: &tokio::runtime::Runtime, web_port: u16, dir: &Path) -> (u16, PathBuf) {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "arneb test CA");
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::new(ca_params, ca_key);
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let mut leaf_params =
        rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap();
    leaf_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let leaf = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
    let (cert, key, ca_path) = (
        dir.join("server.crt"),
        dir.join("server.key"),
        dir.join("ca.pem"),
    );
    std::fs::write(&cert, leaf.pem()).unwrap();
    std::fs::write(&key, leaf_key.serialize_pem()).unwrap();
    std::fs::write(&ca_path, ca.pem()).unwrap();
    let acceptor = arneb_protocol::ServerTls::load(&cert, &key)
        .unwrap()
        .trino_acceptor();

    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    runtime.spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(socket).await else {
                    return;
                };
                let Ok(mut web) = tokio::net::TcpStream::connect(("127.0.0.1", web_port)).await
                else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut tls, &mut web).await;
            });
        }
    });
    (port, ca_path)
}

#[test]
fn tls_with_a_test_ca_and_a_stored_token() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, ca) = tls_proxy(&runtime, server.web_port, home.path());
    let url = format!("https://localhost:{port}");
    let select = [
        "--format",
        "csv",
        "-c",
        "SELECT count(*) AS c FROM file.default.big",
    ];

    // The test CA is not trusted unless named.
    let mut args = vec!["sql", "--server", url.as_str(), "--user", "alice"];
    args.extend(select);
    let out = arneb(home.path(), &args, ALICE, None);
    assert_eq!(out.status.code(), Some(2));
    assert!(
        text(&out.stderr).contains("cannot reach"),
        "{}",
        text(&out.stderr)
    );

    args.extend(["--ca-cert", path(&ca)]);
    let out = arneb(home.path(), &args, ALICE, None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "c\n10000\n");

    // `arneb login` over TLS keeps the CA in the profile with the token.
    let out = login(home.path(), &["--server", &url, "--ca-cert", path(&ca)]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let mut args = vec!["sql", "--profile", "default"];
    args.extend(select);
    let out = arneb(home.path(), &args, &[], None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "c\n10000\n");
}

#[test]
fn login_read_only_gets_a_token_that_cannot_write() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let url = server.url();
    let args = ["--server", &url, "--profile", "ro", "--read-only"];
    for _ in 0..2 {
        // The second login revokes the first token, with itself.
        let out = login(home.path(), &args);
        assert!(out.status.success(), "{}", text(&out.stderr));
        let tokens = server.get("tokens")["tokens"].clone();
        assert_eq!(tokens.as_array().unwrap().len(), 1, "{tokens}");
        assert_eq!(tokens[0]["read_only"], true, "{tokens}");
    }
    let run = |sql: &str| {
        let args = ["sql", "--profile", "ro", "--format", "csv", "-c", sql];
        arneb(home.path(), &args, &[], None)
    };
    let out = run("SELECT count(*) AS c FROM file.default.t");
    assert_eq!(text(&out.stdout), "c\n2\n", "{}", text(&out.stderr));
    let out = run("CREATE TABLE file.default.nope AS SELECT 1 AS x");
    assert_eq!(out.status.code(), Some(1));
    assert!(
        text(&out.stderr).contains("read-only"),
        "{}",
        text(&out.stderr)
    );
}

/// A server before read-only tokens ignores the field and issues a token
/// with all of the user's rights: it is revoked and never saved.
#[test]
fn login_read_only_refuses_a_server_that_ignores_it() {
    use std::io::{BufRead, BufReader, Read};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let token = format!("arneb_0123456789abcdef_{}", "a".repeat(43));
    let issued = format!(r#"{{"token":"{token}","id":"0123456789abcdef"}}"#);
    let (seen, requests) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                    length = n.trim().parse().unwrap();
                }
                if line.trim().is_empty() {
                    break;
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            let reply = if first.starts_with("POST") {
                format!(
                    "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{issued}",
                    issued.len()
                )
            } else {
                "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_string()
            };
            stream.write_all(reply.as_bytes()).unwrap();
            let _ = seen.send(first);
        }
    });
    let home = tempfile::tempdir().unwrap();
    let out = login(home.path(), &["--server", &url, "--read-only"]);
    assert!(!out.status.success());
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("does not support read-only tokens") && stderr.contains("was revoked"),
        "{stderr}"
    );
    assert!(!stderr.contains(&token), "{stderr}");
    assert!(!home.path().join(".config/arneb/config.toml").exists());
    let wait = Duration::from_secs(5);
    assert!(requests.recv_timeout(wait).unwrap().starts_with("POST"));
    let revoke = requests.recv_timeout(wait).unwrap();
    assert!(
        revoke.starts_with("DELETE /api/v2/tokens/0123456789abcdef "),
        "{revoke}"
    );
}
