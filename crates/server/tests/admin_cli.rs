//! `arneb admin` end to end, against a real `arneb serve` with password
//! auth: every command family, the dry run before each write, `--yes`,
//! `--dry-run`, refusing to apply from a stdin that is not a terminal,
//! confirming on a terminal, `--output json`, a user without the manage
//! privilege, worker cordons on a coordinator with a worker, and a TLS
//! profile written by `arneb login`.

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

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A free port `p` with `p + 1000` (the Web port) free too.
fn free_pg_port() -> u16 {
    // macOS hands out ports in order, so 1,500 in a row can be too high.
    for _ in 0..5_000 {
        let pg = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = pg.local_addr().unwrap().port();
        if port > 64_000 {
            continue;
        }
        if TcpListener::bind(("127.0.0.1", port + 1000)).is_ok() {
            return port;
        }
    }
    panic!("no free port pair");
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

/// A server with password auth: alice (an admin) and bob (not one), both
/// with password `secret`. With `worker`, a coordinator and one worker
/// `worker-1`; otherwise a standalone server.
struct Server {
    children: Vec<Child>,
    web_port: u16,
    dir: tempfile::TempDir,
}

impl Server {
    fn start() -> Self {
        Self::start_with(false)
    }

    /// `free_port` releases its port before the server binds it, so a test
    /// running alongside can take it in between. A server that exits on
    /// "Address already in use" is started again on new ports.
    fn start_with(worker: bool) -> Self {
        for _ in 0..5 {
            if let Some(server) = Self::try_start(worker) {
                return server;
            }
        }
        panic!("no free ports after 5 attempts");
    }

    /// `None` when the server lost one of its ports to another process
    /// (dropping it stops the server).
    fn try_start(worker: bool) -> Option<Self> {
        let dir = tempfile::tempdir().unwrap();
        let port = free_pg_port();
        let rpc_port = free_port();
        let hash = password_hash("secret");
        let role = if worker {
            "role = \"coordinator\"\n"
        } else {
            ""
        };
        let config = format!(
            r#"bind_address = "127.0.0.1"
port = {port}

[cluster]
{role}rpc_port = {rpc_port}

[auth]
type = "password"

[[auth.users]]
name = "alice"
password_hash = "{hash}"

[[auth.users]]
name = "bob"
password_hash = "{hash}"

[access_control]
admin_users = ["alice"]
"#
        );
        let config_path = dir.path().join("arneb.toml");
        std::fs::write(&config_path, config).unwrap();
        let mut children = vec![spawn(dir.path(), "server", &config_path, worker)];
        if worker {
            let worker_config = dir.path().join("worker.toml");
            std::fs::write(
                &worker_config,
                format!(
                    "bind_address = \"127.0.0.1\"\n\n[cluster]\nrole = \"worker\"\n\
                     rpc_port = {}\ncoordinator_address = \"127.0.0.1:{rpc_port}\"\n\
                     worker_id = \"worker-1\"\n",
                    free_port()
                ),
            )
            .unwrap();
            let log = std::fs::File::create(dir.path().join("worker.log")).unwrap();
            children.push(
                Command::new(ARNEB)
                    .args(["worker", "--config"])
                    .arg(&worker_config)
                    .env("RUST_LOG", "warn")
                    .stdout(Stdio::null())
                    .stderr(log)
                    .spawn()
                    .unwrap(),
            );
        }
        let mut server = Server {
            children,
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
            if let Some(status) = self.children[0].try_wait().unwrap() {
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

fn spawn(dir: &Path, name: &str, config: &Path, coordinator: bool) -> Child {
    let log = std::fs::File::create(dir.join(format!("{name}.log"))).unwrap();
    let mut command = Command::new(ARNEB);
    command
        .args(["serve", "--no-trino", "--config"])
        .arg(config);
    if coordinator {
        command.args(["--role", "coordinator"]);
    }
    command
        // `arneb=info` for the "web UI listening" line `wait_ready` waits for.
        .env("RUST_LOG", "warn,arneb=info")
        // Tracing goes to stdout, a fatal error to stderr: both to the log.
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap()
}

impl Drop for Server {
    fn drop(&mut self) {
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// `arneb <args>` with its own home (so no real profile is read), none of
/// the credential variables, `env` set, and `stdin` piped in (so stdin is
/// never a terminal).
fn arneb(home: &Path, args: &[&str], env: &[(&str, &str)], stdin: Option<&str>) -> Output {
    let mut child = command(home, env).args(args).spawn().unwrap();
    {
        let mut input = child.stdin.take().unwrap();
        input
            .write_all(stdin.unwrap_or_default().as_bytes())
            .unwrap();
    }
    child.wait_with_output().unwrap()
}

fn command(home: &Path, env: &[(&str, &str)]) -> Command {
    let mut command = Command::new(ARNEB);
    command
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

const SECRET: &[(&str, &str)] = &[("ARNEB_PASSWORD", "secret")];

/// Runs `arneb admin` against a server as one user.
struct Admin<'a> {
    home: &'a Path,
    url: String,
    user: &'a str,
}

impl Admin<'_> {
    fn run_with(&self, args: &[&str], stdin: Option<&str>) -> Output {
        let mut all = vec!["admin", "--server", &self.url, "--user", self.user];
        all.extend_from_slice(args);
        arneb(self.home, &all, SECRET, stdin)
    }

    fn run(&self, args: &[&str]) -> Output {
        self.run_with(args, None)
    }

    /// Runs `args` and expects success.
    fn ok(&self, args: &[&str]) -> Output {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "{args:?}: {}{}",
            text(&out.stderr),
            text(&out.stdout)
        );
        out
    }

    /// Runs `args` with `--output json` and parses stdout.
    fn json(&self, args: &[&str]) -> Value {
        let mut all = args.to_vec();
        all.extend(["--output", "json"]);
        let out = self.ok(&all);
        serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("{args:?}: {e}: {}", text(&out.stdout)))
    }

    /// Runs `args` and expects failure with `code` and `needle` on stderr.
    fn fails(&self, args: &[&str], code: i32, needle: &str) -> Output {
        let out = self.run(args);
        assert_eq!(
            out.status.code(),
            Some(code),
            "{args:?}: {}",
            text(&out.stderr)
        );
        assert!(
            text(&out.stderr).contains(needle),
            "{args:?}: wanted {needle:?} in {}",
            text(&out.stderr)
        );
        out
    }
}

fn admin<'a>(server: &Server, home: &'a Path, user: &'a str) -> Admin<'a> {
    Admin {
        home,
        url: server.url(),
        user,
    }
}

#[test]
fn reads_and_writes_across_the_command_families() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let alice = admin(&server, home.path(), "alice");

    let me = alice.json(&["whoami"]);
    assert_eq!(me["user"], "alice");
    assert_eq!(me["via"], "basic");

    // Admission: get, set with --yes, reset.
    let out = alice.ok(&["admission", "get"]);
    assert!(text(&out.stdout).contains("max_running_queries"));
    let out = alice.ok(&["admission", "set", "--max-running", "3", "--yes"]);
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("Dry run: sets max_running_queries"),
        "{stderr}"
    );
    assert!(text(&out.stdout).contains("max_running_queries"));
    assert_eq!(server.get("admission")["max_running_queries"], 3);
    // The same values again: a no-op, not applied.
    let out = alice.ok(&["admission", "set", "--max-running", "3", "--yes"]);
    assert!(text(&out.stderr).contains("Nothing to change."));
    let reset = alice.json(&["admission", "reset", "--yes"]);
    assert_eq!(reset["dry_run"], false);
    assert_eq!(reset["action"], "admission.reset");
    assert_eq!(server.get("admission")["source"], "config");

    // Settings.
    let set = alice.json(&["settings", "set", "--slow-query-threshold-ms", "250", "-y"]);
    assert_eq!(set["action"], "settings.update");
    assert_eq!(
        alice.json(&["settings", "get"])["slow_query_threshold_ms"],
        250
    );

    // Access rules: set from a file, read back as a rules file, clear.
    let rules = home.path().join("rules.json");
    std::fs::write(
        &rules,
        r#"{"catalogs": [{"allow": "all"}], "queries": [{"allow": ["execute"]}]}"#,
    )
    .unwrap();
    alice.ok(&["rules", "set", "--file", path(&rules), "--yes"]);
    let out = alice.ok(&["rules", "get"]);
    let got: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(got["catalogs"][0]["allow"], "all");
    let raw = alice.json(&["rules", "get"]);
    assert_eq!(raw["from_config"], false);
    alice.ok(&["rules", "clear", "--yes"]);
    assert_eq!(alice.json(&["rules", "get"])["rules"], Value::Null);
    std::fs::write(&rules, "{not json").unwrap();
    alice.fails(
        &["rules", "set", "--file", path(&rules), "--yes"],
        2,
        "is not JSON",
    );

    // Users: create (password on stdin), change the password, delete.
    let out = alice.run_with(
        &["users", "create", "carol", "--password-stdin", "--yes"],
        Some("carol-pass-1\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(!text(&out.stdout).contains("carol-pass-1"));
    assert!(!text(&out.stderr).contains("carol-pass-1"));
    let users = alice.json(&["users", "ls"]);
    let names: Vec<_> = users["users"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(names, ["alice", "bob", "carol"]);
    let carol = Admin {
        home: home.path(),
        url: server.url(),
        user: "carol",
    };
    let out = arneb(
        home.path(),
        &["admin", "--server", &carol.url, "--user", "carol", "whoami"],
        &[("ARNEB_PASSWORD", "carol-pass-1")],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let out = alice.run_with(
        &[
            "users",
            "set-password",
            "carol",
            "--password-stdin",
            "--yes",
        ],
        Some("carol-pass-2\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    alice.ok(&["users", "rm", "carol", "--yes"]);
    assert_eq!(
        alice.json(&["users", "ls"])["users"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    // Queries: bob runs one; alice lists it and kills it (it has ended,
    // so the kill is a no-op).
    let bob_sql = arneb(
        home.path(),
        &[
            "sql",
            "--server",
            &server.url(),
            "--user",
            "bob",
            "-c",
            "SELECT 1",
        ],
        SECRET,
        None,
    );
    assert!(bob_sql.status.success(), "{}", text(&bob_sql.stderr));
    let queries = alice.json(&["queries", "ls"]);
    let query = queries["queries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["user"] == "bob")
        .unwrap_or_else(|| panic!("bob's query: {queries}"))
        .clone();
    let id = query["query_id"].as_str().unwrap();
    assert!(text(&alice.ok(&["queries", "ls"]).stdout).contains(id));
    assert_eq!(alice.json(&["queries", "get", id])["user"], "bob");
    let out = alice.ok(&["queries", "kill", id]);
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("Dry run:") && stderr.contains("Nothing to change."),
        "{stderr}"
    );
    alice.fails(
        &[
            "queries",
            "kill",
            "00000000-0000-0000-0000-000000000000",
            "--yes",
        ],
        1,
        "not_found",
    );

    // Workers: none on a standalone server.
    let workers = alice.json(&["workers", "ls"]);
    assert_eq!(workers["workers"], serde_json::json!([]));
    alice.fails(&["workers", "cordon", "nope", "--yes"], 1, "not_found");

    // Catalogs: add one, read it back as a spec, change it, drop it.
    assert_eq!(
        alice.json(&["catalogs", "ls"])["catalogs"],
        serde_json::json!([])
    );
    let spec = home.path().join("catalog.json");
    std::fs::write(
        &spec,
        r#"{"name": "lake", "type": "hive", "metastore_uri": "127.0.0.1:1"}"#,
    )
    .unwrap();
    let out = alice.ok(&["catalogs", "create", "--file", path(&spec), "--yes"]);
    assert!(text(&out.stderr).contains("Dry run: adds hive catalog"));
    assert!(text(&alice.ok(&["catalogs", "ls"]).stdout).contains("lake"));
    let out = alice.ok(&["catalogs", "get", "lake"]);
    let mut got: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(got["metastore_uri"], "127.0.0.1:1");
    got["default_schema"] = Value::from("other");
    std::fs::write(&spec, got.to_string()).unwrap();
    let updated = alice.json(&["catalogs", "update", "lake", "--file", path(&spec), "--yes"]);
    assert_eq!(updated["action"], "catalog.update");
    assert_eq!(
        alice.json(&["catalogs", "get", "lake"])["spec"]["default_schema"],
        "other"
    );
    alice.ok(&["catalogs", "drop", "lake", "--yes"]);
    alice.fails(&["catalogs", "get", "lake"], 1, "not_found");
    alice.fails(&["catalogs", "drop", "lake", "--yes"], 1, "not_found");

    // Re-seed: previewed only.
    let out = alice.ok(&["reseed", "--dry-run"]);
    assert!(text(&out.stderr).contains("Dry run:"));

    // The audit log has the changes, newest first.
    let audit = alice.json(&["audit", "--limit", "100"]);
    let actions: Vec<_> = audit["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["action"].as_str().unwrap().to_string())
        .collect();
    for action in [
        "admission.set",
        "admission.reset",
        "settings.update",
        "access_rules.set",
        "access_rules.clear",
        "user.create",
        "user.set_password",
        "user.delete",
        "catalog.create",
        "catalog.update",
        "catalog.drop",
    ] {
        assert!(actions.iter().any(|a| a == action), "{action}: {actions:?}");
    }
    let filtered = alice.json(&["audit", "--action", "user.create"]);
    assert_eq!(filtered["entries"].as_array().unwrap().len(), 1);
    assert!(text(&alice.ok(&["audit"]).stdout).contains("user.delete"));
}

#[test]
fn tokens_are_never_printed_unless_asked_for() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let alice = admin(&server, home.path(), "alice");

    // Your own token: no server dry run, so the summary is the client's.
    let saved = home.path().join("ci.token");
    let out = alice.ok(&[
        "tokens",
        "create",
        "--name",
        "ci",
        "--save-to",
        path(&saved),
        "--yes",
    ]);
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("Dry run: issues an API token for alice"),
        "{stderr}"
    );
    let token = std::fs::read_to_string(&saved).unwrap().trim().to_string();
    assert!(token.starts_with("arneb_"), "{token}");
    assert!(!text(&out.stdout).contains(&token) && !stderr.contains(&token));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&saved).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    // An existing file is refused before anything is issued.
    alice.fails(
        &["tokens", "create", "--save-to", path(&saved), "--yes"],
        2,
        "exists",
    );
    // So is a path that cannot be created, and nothing is left behind
    // when the token is not issued: the same path works on a retry.
    alice.fails(
        &["tokens", "create", "--save-to", "", "--yes"],
        2,
        "--save-to",
    );
    #[cfg(unix)]
    {
        let dangling = home.path().join("dangling.token");
        std::os::unix::fs::symlink(home.path().join("nowhere"), &dangling).unwrap();
        alice.fails(
            &["tokens", "create", "--save-to", path(&dangling), "--yes"],
            2,
            "exists",
        );
        assert!(!home.path().join("nowhere").exists());
        use std::os::unix::fs::PermissionsExt;
        let locked = home.path().join("locked");
        std::fs::create_dir(&locked).unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o500)).unwrap();
        // root writes anywhere; only check where the mode holds.
        if std::fs::write(locked.join("probe"), "").is_err() {
            alice.fails(
                &[
                    "tokens",
                    "create",
                    "--save-to",
                    path(&locked.join("t")),
                    "--yes",
                ],
                2,
                "cannot create",
            );
        }
    }
    let retry = home.path().join("retry.token");
    // Not confirmed (stdin is not a terminal), and refused by the server
    // (bob has no manage privilege): no file stays behind.
    alice.fails(
        &["tokens", "create", "--save-to", path(&retry)],
        2,
        "not applied",
    );
    assert!(!retry.exists());
    admin(&server, home.path(), "bob").fails(
        &[
            "tokens",
            "create",
            "--for-user",
            "alice",
            "--save-to",
            path(&retry),
            "--yes",
        ],
        1,
        "",
    );
    assert!(!retry.exists());
    // None of these issued a token.
    assert_eq!(
        alice.json(&["tokens", "ls"])["tokens"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // The token signs in.
    let out = arneb(
        home.path(),
        &[
            "admin",
            "--server",
            &server.url(),
            "whoami",
            "--output",
            "json",
        ],
        &[("ARNEB_TOKEN", &token)],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));

    // Listing shows ids and metadata only.
    let id = token.split('_').nth(1).unwrap();
    let out = alice.ok(&["tokens", "ls"]);
    assert!(text(&out.stdout).contains(id) && text(&out.stdout).contains("ci"));
    assert!(!text(&out.stdout).contains(&token));
    let listing = alice.json(&["tokens", "ls"]);
    assert_eq!(listing["tokens"][0]["id"], id);
    assert!(listing["tokens"][0].get("token").is_none());

    // --show-token prints it once, on stdout, with a warning; JSON hides it
    // unless shown.
    let out = alice.ok(&["tokens", "create", "--show-token", "--yes"]);
    let shown = text(&out.stdout).trim().to_string();
    assert!(
        shown.starts_with("arneb_") && !shown.contains('\n'),
        "{shown}"
    );
    assert!(text(&out.stderr).contains("only time the token is shown"));
    let saved2 = home.path().join("json.token");
    let envelope = alice.json(&["tokens", "create", "--save-to", path(&saved2), "--yes"]);
    assert_eq!(envelope["action"], "token.issue");
    let kept = std::fs::read_to_string(&saved2).unwrap();
    assert!(!envelope.to_string().contains(kept.trim()));

    // Revoke your own: the summary names it; then it no longer signs in.
    let out = alice.ok(&["tokens", "revoke", id, "--yes"]);
    assert!(text(&out.stderr).contains(&format!("revokes your token {id} (\"ci\")")));
    let out = arneb(
        home.path(),
        &["admin", "--server", &server.url(), "whoami"],
        &[("ARNEB_TOKEN", &token)],
        None,
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(text(&out.stderr).contains("refused the credentials"));
    assert!(!text(&out.stderr).contains(&token));
    alice.fails(
        &["tokens", "revoke", id, "--yes"],
        1,
        "not one of your live tokens",
    );
    // A whole token where its id belongs is refused without echoing it.
    for args in [
        vec!["tokens", "revoke", token.as_str(), "--yes"],
        vec![
            "tokens",
            "revoke",
            token.as_str(),
            "--for-user",
            "bob",
            "--yes",
        ],
    ] {
        let out = alice.fails(&args, 2, "16 lowercase hex");
        assert!(!text(&out.stderr).contains(&token));
        assert!(!text(&out.stdout).contains(&token));
    }

    // Another user's tokens go through the manage routes, with their dry run.
    let out = alice.ok(&[
        "tokens",
        "create",
        "--for-user",
        "bob",
        "--name",
        "bob-ci",
        "--show-token",
        "--yes",
    ]);
    let bob_token = text(&out.stdout).trim().to_string();
    assert!(bob_token.starts_with("arneb_"));
    assert!(text(&out.stderr).contains("Dry run:"));
    let listing = alice.json(&["tokens", "ls", "--for-user", "bob"]);
    assert_eq!(listing["user"], "bob");
    let bob_id = listing["tokens"][0]["id"].as_str().unwrap().to_string();
    assert!(bob_token.contains(&bob_id));
    let revoked = alice.json(&["tokens", "revoke", &bob_id, "--for-user", "bob", "--yes"]);
    assert_eq!(revoked["action"], "token.revoke");
    assert_eq!(
        alice.json(&["tokens", "ls", "--for-user", "bob"])["tokens"],
        serde_json::json!([])
    );

    // The audit log names tokens by id only.
    let audit = alice.ok(&["audit", "--output", "json"]);
    for secret in [&token, &bob_token] {
        assert!(!text(&audit.stdout).contains(secret.as_str()));
    }
}

#[test]
fn writes_are_previewed_and_confirmed_first() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let alice = admin(&server, home.path(), "alice");
    let set = ["admission", "set", "--max-queued", "7"];
    let before = server.get("admission")["max_queued_queries"].clone();

    // --dry-run previews and changes nothing; with JSON, the envelope.
    let mut args = set.to_vec();
    args.push("--dry-run");
    let out = alice.ok(&args);
    assert!(text(&out.stderr).contains("Dry run: sets max_queued_queries"));
    assert!(out.stdout.is_empty());
    let preview = alice.json(&args);
    assert_eq!(preview["dry_run"], true);
    assert!(preview.get("result").is_none());
    assert_eq!(server.get("admission")["max_queued_queries"], before);

    // Without --yes, a stdin that is not a terminal cannot confirm: refused
    // at once (no hang), after the preview, and nothing changes.
    let started = Instant::now();
    let out = alice.fails(&set, 2, "stdin is not a terminal");
    assert!(started.elapsed() < Duration::from_secs(30));
    assert!(text(&out.stderr).contains("Dry run:"));
    assert_eq!(server.get("admission")["max_queued_queries"], before);
    alice.fails(
        &[
            "admission",
            "set",
            "--max-queued",
            "7",
            "--yes",
            "--dry-run",
        ],
        2,
        "pass one",
    );

    // On a terminal, "n" declines and "y" applies.
    if let Some(out) = on_terminal(home.path(), &server.url(), &set, "n\n") {
        assert_eq!(out.0, Some(1), "{}", out.1);
        assert!(out.1.contains("Apply this change? [y/N]"), "{}", out.1);
        assert!(out.1.contains("not confirmed"), "{}", out.1);
        assert_eq!(server.get("admission")["max_queued_queries"], before);
        let out = on_terminal(home.path(), &server.url(), &set, "y\n").unwrap();
        assert_eq!(out.0, Some(0), "{}", out.1);
        assert!(
            out.1.contains("Dry run: sets max_queued_queries"),
            "{}",
            out.1
        );
        assert_eq!(server.get("admission")["max_queued_queries"], 7);
    }

    // --yes applies without asking, and still prints the preview.
    let out = alice.ok(&["admission", "set", "--max-queued", "9", "--yes"]);
    assert!(text(&out.stderr).contains("Dry run: sets max_queued_queries"));
    assert!(!text(&out.stderr).contains("Apply this change?"));
    assert_eq!(server.get("admission")["max_queued_queries"], 9);
}

/// `arneb admin --server url --user alice <args>` on a pseudo-terminal
/// (through `script`), answering `answer`: the exit code and everything
/// written. `None` where `script` is not available.
fn on_terminal(
    home: &Path,
    url: &str,
    args: &[&str],
    answer: &str,
) -> Option<(Option<i32>, String)> {
    let mut all = vec![ARNEB, "admin", "--server", url, "--user", "alice"];
    all.extend_from_slice(args);
    let mut command = if cfg!(target_os = "macos") {
        let mut c = Command::new("script");
        c.args(["-q", "/dev/null"]).args(&all);
        c
    } else if cfg!(target_os = "linux") {
        let quoted: Vec<String> = all.iter().map(|a| format!("'{a}'")).collect();
        let mut c = Command::new("script");
        c.args(["-qec", &quoted.join(" "), "/dev/null"]);
        c
    } else {
        return None;
    };
    command
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env_remove("ARNEB_TOKEN")
        .env_remove("ARNEB_PROFILE")
        .env("ARNEB_PASSWORD", "secret")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let Ok(mut child) = command.spawn() else {
        return None;
    };
    let mut stdin = child.stdin.take().unwrap();
    // Answer once the prompt has had time to appear, and keep stdin open
    // until the command exits, so the terminal does not see an early EOF.
    std::thread::sleep(Duration::from_millis(1500));
    stdin.write_all(answer.as_bytes()).unwrap();
    stdin.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "the confirmation hung");
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    Some((
        out.status.code(),
        format!("{}{}", text(&out.stdout), text(&out.stderr)),
    ))
}

#[test]
fn a_user_without_manage_is_refused_by_the_dry_run() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let bob = admin(&server, home.path(), "bob");

    // Reads that need only observe work.
    assert_eq!(bob.json(&["whoami"])["user"], "bob");
    bob.json(&["admission", "get"]);
    let audit = bob.json(&["audit"]);
    assert_eq!(audit["scope"], "own");

    // Every manage call is refused at its dry run, before any prompt.
    for args in [
        &["admission", "set", "--max-running", "1", "--yes"][..],
        &["admission", "reset"],
        &["users", "ls"],
        &["users", "rm", "alice", "--yes"],
        &["rules", "get"],
        &["rules", "clear"],
        &["catalogs", "ls"],
        &["settings", "set", "--slow-query-threshold-ms", "1", "--yes"],
        &["tokens", "ls", "--for-user", "alice"],
        &["reseed"],
    ] {
        let out = bob.fails(args, 1, "forbidden");
        assert!(!text(&out.stderr).contains("Apply this change?"));
        assert!(out.stdout.is_empty());
    }
    assert_eq!(server.get("admission")["source"], "config");

    // A wrong password is a sign-in failure, rendered as `arneb sql` does.
    let out = arneb(
        home.path(),
        &[
            "admin",
            "--server",
            &server.url(),
            "--user",
            "bob",
            "whoami",
        ],
        &[("ARNEB_PASSWORD", "wrong")],
        None,
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(text(&out.stderr).contains("refused the credentials"));
    // No server named and no default profile.
    let out = arneb(home.path(), &["admin", "whoami"], &[], None);
    assert_eq!(out.status.code(), Some(2));
    assert!(text(&out.stderr).contains("--server URL or --profile NAME"));
}

#[test]
fn workers_are_cordoned_drained_and_uncordoned() {
    let server = Server::start_with(true);
    let home = tempfile::tempdir().unwrap();
    let alice = admin(&server, home.path(), "alice");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let workers = alice.json(&["workers", "ls"]);
        if workers["workers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["worker_id"] == "worker-1" && w["alive"] == true)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "worker-1 did not register: {workers}\n{}",
            server.log()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let out = alice.ok(&["workers", "ls"]);
    assert!(text(&out.stdout).contains("worker-1"));

    let cordon = alice.json(&["workers", "cordon", "worker-1", "--yes"]);
    assert_eq!(cordon["action"], "worker.cordon");
    assert_eq!(cordon["result"]["scheduling"], "cordoned");
    // The last schedulable worker: the preview warns.
    assert!(cordon["warning"]
        .as_str()
        .unwrap_or_default()
        .contains("no schedulable worker"));
    let out = alice.ok(&["workers", "cordon", "worker-1", "--yes"]);
    assert!(text(&out.stderr).contains("Nothing to change."));
    let drain = alice.json(&["workers", "drain", "worker-1", "--yes"]);
    assert_eq!(drain["action"], "worker.drain");
    assert_eq!(
        alice.json(&["workers", "get", "worker-1"])["cordoned_by"],
        "alice"
    );
    let out = alice.ok(&["workers", "uncordon", "worker-1", "--yes"]);
    assert!(text(&out.stderr).contains("Dry run:"));
    assert_eq!(
        alice.json(&["workers", "get", "worker-1"])["scheduling"],
        "schedulable"
    );
}

/// A TLS-terminating proxy in front of the Web port, with a certificate
/// for `localhost` from a fresh CA. Returns its port and the CA's PEM file.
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
fn a_tls_profile_from_login_signs_admin_in() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, ca) = tls_proxy(&runtime, server.web_port, home.path());
    let url = format!("https://localhost:{port}");

    // The test CA is not trusted unless named.
    let out = arneb(
        home.path(),
        &["admin", "--server", &url, "--user", "alice", "whoami"],
        SECRET,
        None,
    );
    assert_ne!(out.status.code(), Some(0));
    assert!(
        text(&out.stderr).contains("cannot reach"),
        "{}",
        text(&out.stderr)
    );
    let out = arneb(
        home.path(),
        &[
            "admin",
            "--server",
            &url,
            "--user",
            "alice",
            "--ca-cert",
            path(&ca),
            "whoami",
        ],
        SECRET,
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));

    // `arneb login` keeps the server, CA and token in the default profile,
    // which `arneb admin` uses when no server is named.
    let out = arneb(
        home.path(),
        &[
            "login",
            "--server",
            &url,
            "--user",
            "alice",
            "--password-stdin",
            "--ca-cert",
            path(&ca),
        ],
        &[],
        Some("secret\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    for args in [
        &["admin", "whoami", "--output", "json"][..],
        &[
            "admin",
            "--profile",
            "default",
            "whoami",
            "--output",
            "json",
        ],
    ] {
        let out = arneb(home.path(), args, &[], None);
        assert!(out.status.success(), "{}", text(&out.stderr));
        let me: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(me["user"], "alice");
        assert_eq!(me["via"], "token");
    }
    let out = arneb(
        home.path(),
        &["admin", "admission", "set", "--max-running", "5", "--yes"],
        &[],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(server.get("admission")["max_running_queries"], 5);
    // The profile's token is never printed.
    let config = std::fs::read_to_string(home.path().join(".config/arneb/config.toml")).unwrap();
    let config: toml::Table = toml::from_str(&config).unwrap();
    let token = config["profiles"]["default"]["token"].as_str().unwrap();
    let out = arneb(home.path(), &["admin", "tokens", "ls"], &[], None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(!text(&out.stdout).contains(token) && !text(&out.stderr).contains(token));
}

#[test]
fn dot_segments_and_a_closed_stdout_are_handled() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let alice = admin(&server, home.path(), "alice");

    // `.` and `..` would be dropped from the URL (`workers get ..` would
    // read /api/v2/workers): refused, as is an empty name.
    for args in [
        &["workers", "get", ".."][..],
        &["workers", "cordon", ".", "--yes"],
        &["queries", "get", ""],
        &["users", "rm", "..", "--yes"],
        &["catalogs", "get", "."],
        &["tokens", "ls", "--for-user", ".."],
    ] {
        alice.fails(args, 2, "is not a name or id");
    }

    // A closed stdout (`| head` that exited) is not a panic.
    let closed = |args: &[&str]| {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let mut all = vec!["admin", "--server", &alice.url, "--user", "alice"];
        all.extend_from_slice(args);
        let out = command(home.path(), SECRET)
            .args(&all)
            .stdout(Stdio::from(writer))
            .spawn()
            .unwrap()
            .wait_with_output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{args:?}: {}",
            text(&out.stderr)
        );
    };
    closed(&[
        "settings",
        "set",
        "--slow-query-threshold-ms",
        "1234",
        "--yes",
    ]);
    closed(&["tokens", "create", "--show-token", "--yes"]);
    closed(&["audit"]);
}

#[test]
fn read_only_tokens_are_created_and_listed() {
    let server = Server::start();
    let home = tempfile::tempdir().unwrap();
    let alice = admin(&server, home.path(), "alice");
    let saved = home.path().join("ro.token");
    let create = ["tokens", "create", "--read-only", "--save-to", path(&saved)];
    let out = alice.ok(&[&create[..], &["--yes"]].concat());
    let stderr = text(&out.stderr);
    assert!(
        stderr.contains("issues a read-only API token for alice"),
        "{stderr}"
    );
    assert_eq!(
        alice.json(&["tokens", "ls"])["tokens"][0]["read_only"],
        true
    );

    let token = std::fs::read_to_string(&saved).unwrap();
    let out = arneb(
        home.path(),
        &[
            "admin",
            "--server",
            &server.url(),
            "tokens",
            "create",
            "--show-token",
            "--yes",
        ],
        &[("ARNEB_TOKEN", token.trim())],
        None,
    );
    assert_eq!(out.status.code(), Some(1), "{}", text(&out.stderr));
    assert!(text(&out.stderr).contains("read-only token"));
}
