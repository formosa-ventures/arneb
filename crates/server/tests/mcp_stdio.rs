//! `arneb mcp` end to end: JSON-RPC over the process's stdin and stdout,
//! in local mode (an embedded engine over files) and proxy mode (relayed
//! to an HTTP `/mcp`).

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use serde_json::{json, Value};

/// A running `arneb mcp`, spoken to one message at a time.
struct Mcp {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    next_id: u64,
}

impl Mcp {
    fn start(args: &[&str], env: &[(&str, &str)]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_arneb"))
            .arg("mcp")
            .args(args)
            .envs(env.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start arneb mcp");
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut mcp = Mcp {
            child,
            input,
            output,
            next_id: 1,
        };
        let init = mcp.request(
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "0"}
            }),
        );
        assert_eq!(init["result"]["serverInfo"]["name"], "arneb", "{init}");
        mcp.notify("notifications/initialized");
        mcp
    }

    fn send(&mut self, message: &Value) {
        writeln!(self.input, "{message}").unwrap();
        self.input.flush().unwrap();
    }

    fn notify(&mut self, method: &str) {
        self.send(&json!({"jsonrpc": "2.0", "method": method}));
    }

    /// Sends a request and returns its reply (skipping anything else).
    fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        loop {
            let mut line = String::new();
            let read = self.output.read_line(&mut line).unwrap();
            assert!(
                read > 0,
                "arneb mcp closed stdout before replying to {method}"
            );
            let message: Value = serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("stdout is not JSON-RPC ({e}): {line}"));
            if message["id"] == json!(id) {
                return message;
            }
        }
    }

    /// A tool's `structuredContent`, and whether it is an error.
    fn call(&mut self, tool: &str, arguments: Value) -> (Value, bool) {
        let reply = self.request("tools/call", json!({"name": tool, "arguments": arguments}));
        let result = &reply["result"];
        assert!(result.is_object(), "{reply}");
        (
            result["structuredContent"].clone(),
            result["isError"].as_bool().unwrap_or(false),
        )
    }

    fn run(&mut self, sql: &str) -> Value {
        let (status, is_error) = self.call(
            "submit_query",
            json!({"sql": sql, "wait_ms": 10000, "format": "csv"}),
        );
        assert!(!is_error, "{status}");
        status
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn orders(dir: &Path) {
    std::fs::write(
        dir.join("orders.csv"),
        "id,customer,amount\n1,ann,10.5\n2,bob,20\n3,ann,4.5\n",
    )
    .unwrap();
    std::fs::write(dir.join("notes.txt"), "not data").unwrap();
}

#[test]
fn local_mode_serves_the_server_tools_over_the_given_files() {
    let dir = tempfile::tempdir().unwrap();
    orders(dir.path());
    let mut mcp = Mcp::start(&["--read-only", dir.path().to_str().unwrap()], &[]);

    let tools = mcp.request("tools/list", json!({}));
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    // The same tool set as a server's /mcp (see the contract test there).
    assert_eq!(names.len(), 45, "{names:?}");
    for name in [
        "submit_query",
        "fetch_results",
        "describe_table",
        "profile_table",
    ] {
        assert!(names.contains(&name), "{name} missing from {names:?}");
    }

    let status = mcp.run(
        "SELECT customer, sum(amount) AS total FROM orders GROUP BY customer ORDER BY customer",
    );
    assert_eq!(status["state"], "finished", "{status}");
    assert_eq!(
        status["first_page"]["text"], "customer,total\nann,15.0\nbob,20.0\n",
        "{status}"
    );

    // Its query is tagged with the MCP client's name.
    let tags =
        mcp.run("SELECT tags FROM system.runtime.queries WHERE query LIKE 'SELECT customer, sum%'");
    assert_eq!(tags["first_page"]["text"], "tags\nagent=test\n", "{tags}");

    let (profile, is_error) = mcp.call(
        "profile_table",
        json!({"catalog": "memory", "schema": "default", "table": "orders"}),
    );
    assert!(!is_error, "{profile}");
    assert_eq!(profile["rows"], 3, "{profile}");

    // Read-only: a statement that writes fails, naming why.
    let status = mcp.run("CREATE TABLE t AS SELECT 1 AS x");
    assert_eq!(status["state"], "failed", "{status}");
    assert!(
        status["error"]["message"]
            .as_str()
            .unwrap()
            .contains("read-only"),
        "{status}"
    );
}

#[test]
fn queries_read_files_only_under_the_given_paths() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    orders(&data);
    std::fs::write(data.join("extra.csv"), "x\n1\n").unwrap();
    let outside = dir.path().join("secret.csv");
    std::fs::write(&outside, "s\nhidden\n").unwrap();
    let d = data.display();
    let o = outside.display();

    let mut mcp = Mcp::start(&[data.to_str().unwrap()], &[]);
    let status = mcp.run(&format!("SELECT x FROM '{d}/extra.csv'"));
    assert_eq!(status["first_page"]["text"], "x\n1\n", "{status}");
    for sql in [
        format!("SELECT * FROM '{o}'"),
        format!("SELECT * FROM read_csv('{d}/../secret.csv')"),
    ] {
        let status = mcp.run(&sql);
        assert_eq!(status["state"], "failed", "{sql}: {status}");
        let message = status["error"]["message"].as_str().unwrap();
        assert!(message.contains("only under"), "{sql}: {message}");
    }
    drop(mcp);

    let mut mcp = Mcp::start(&["--allow-any-path", data.to_str().unwrap()], &[]);
    let status = mcp.run(&format!("SELECT * FROM '{o}'"));
    assert_eq!(status["first_page"]["text"], "s\nhidden\n", "{status}");
}

#[test]
fn allow_write_lets_statements_create_tables() {
    let mut mcp = Mcp::start(&["--allow-write"], &[]);
    assert_eq!(
        mcp.run("CREATE TABLE t AS SELECT 1 AS x")["state"],
        "finished"
    );
    let status = mcp.run("SELECT x FROM t");
    assert_eq!(status["first_page"]["text"], "x\n1\n", "{status}");
}

/// Runs `arneb sql --db`; returns its output, or its error.
fn sql(db: &Path, statement: &str) -> Result<String, String> {
    let out = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["sql", "--format", "csv", "--db"])
        .arg(db)
        .args(["-c", statement])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    if out.status.success() {
        Ok(String::from_utf8(out.stdout).unwrap())
    } else {
        Err(String::from_utf8(out.stderr).unwrap())
    }
}

#[test]
fn a_database_is_shared_for_reading() {
    let dir = tempfile::tempdir().unwrap();
    orders(dir.path());
    let db = dir.path().join("sales.arneb");
    sql(&db, "CREATE TABLE t AS SELECT 7 AS x").unwrap();
    sql(&db, "CREATE VIEW doubled AS SELECT x * 2 AS y FROM t").unwrap();

    let files = dir.path().join("orders.csv");
    let args = ["--db", db.to_str().unwrap(), files.to_str().unwrap()];
    let mut mcp = Mcp::start(&args, &[]);
    let mut other = Mcp::start(&args, &[]);
    for mcp in [&mut mcp, &mut other] {
        let status = mcp.run("SELECT y, count(*) AS n FROM doubled, orders GROUP BY y");
        assert_eq!(status["first_page"]["text"], "y,n\n14,3\n", "{status}");
    }
    let (table, is_error) = mcp.call(
        "describe_table",
        json!({"catalog": "memory", "schema": "default", "table": "t"}),
    );
    assert!(!is_error, "{table}");

    let status = mcp.run("INSERT INTO t VALUES (8)");
    assert_eq!(status["state"], "failed", "{status}");
    let message = status["error"]["message"].as_str().unwrap();
    assert!(message.contains("read-only"), "{message}");
    let error = sql(&db, "INSERT INTO t VALUES (8)").unwrap_err();
    assert!(error.contains("is locked"), "{error}");

    drop(mcp);
    drop(other);
    sql(&db, "INSERT INTO t VALUES (8)").unwrap();
}

#[test]
fn allow_write_keeps_changes_in_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("new.arneb");
    let mut mcp = Mcp::start(&["--allow-write", "--db", db.to_str().unwrap()], &[]);
    for statement in [
        "CREATE TABLE t AS SELECT 1 AS x",
        "INSERT INTO t VALUES (2)",
    ] {
        let status = mcp.run(statement);
        assert_eq!(status["state"], "finished", "{status}");
    }
    // Killed, not closed: the changes were on disk when they finished.
    drop(mcp);
    assert_eq!(sql(&db, "SELECT sum(x) AS s FROM t").unwrap(), "s\n3\n");
}

#[test]
fn a_database_to_read_must_exist() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("none.arneb");
    let out = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["mcp", "--db", db.to_str().unwrap()])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty(), "stdout is for MCP messages only");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("no database at"), "{stderr}");
    assert!(!db.exists(), "a read-only open must not create it");
}

#[test]
fn bad_arguments_fail_before_serving() {
    let out = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["mcp", "/no/such/file.parquet"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty(), "stdout is for MCP messages only");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("cannot open /no/such/file.parquet"),
        "{stderr}"
    );

    let out = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["mcp", "--url", "http://127.0.0.1:1/mcp"])
        .env_remove("ARNEB_TOKEN")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("ARNEB_TOKEN"));

    let out = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["mcp", "--url", "http://x/mcp", "data.csv"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "a path conflicts with --url");
}

/// A stand-in `/mcp`: answers `initialize` and one tool call when the
/// token is right, 202 to notifications, 401 otherwise.
async fn fake_server(
    headers: axum::http::HeaderMap,
    body: String,
) -> (axum::http::StatusCode, String) {
    use axum::http::StatusCode;
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if auth != "Bearer secret-token" {
        return (StatusCode::UNAUTHORIZED, "bad token".into());
    }
    let message: Value = serde_json::from_str(&body).unwrap();
    let Some(id) = message.get("id").cloned() else {
        return (StatusCode::ACCEPTED, String::new());
    };
    let result = match message["method"].as_str().unwrap() {
        "initialize" => json!({
            "protocolVersion": "2025-06-18",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "arneb", "version": "remote"}
        }),
        // Pretty-printed, as a server may send it: the relay puts it on
        // one line. Echoes the client name the relay forwards.
        _ => json!({"structuredContent": {
            "remote": true,
            "agent": headers.get("x-arneb-agent").and_then(|v| v.to_str().ok()),
        }, "content": []}),
    };
    let reply = json!({"jsonrpc": "2.0", "id": id, "result": result});
    (
        StatusCode::OK,
        serde_json::to_string_pretty(&reply).unwrap(),
    )
}

#[test]
fn proxy_mode_relays_to_a_server_with_the_token() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    runtime.spawn(async move {
        let app = axum::Router::new().route("/mcp", axum::routing::post(fake_server));
        axum::serve(listener, app).await.unwrap();
    });

    let token = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(token.path(), "secret-token\n").unwrap();
    let mut mcp = Mcp::start(
        &[
            "--url",
            &url,
            "--token-file",
            token.path().to_str().unwrap(),
        ],
        &[],
    );
    let (content, is_error) = mcp.call("whoami", json!({}));
    assert!(!is_error);
    assert_eq!(content, json!({"remote": true, "agent": "test"}));

    // A refused token comes back as a JSON-RPC error on the request.
    let mut child = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["mcp", "--url", &url])
        .env("ARNEB_TOKEN", "wrong")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let mut input = child.stdin.take().unwrap();
        writeln!(
            input,
            r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{}}}}"#
        )
        .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    let reply: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(reply["id"], 1);
    let message = reply["error"]["message"].as_str().unwrap();
    assert!(message.contains("refused the token"), "{message}");
}

#[test]
fn local_mode_serves_resources_and_prompts() {
    let dir = tempfile::tempdir().unwrap();
    orders(dir.path());
    let mut mcp = Mcp::start(&[dir.path().to_str().unwrap()], &[]);

    let list = mcp.request("resources/list", json!({}));
    let uris: Vec<&str> = list["result"]["resources"]
        .as_array()
        .unwrap_or_else(|| panic!("{list}"))
        .iter()
        .map(|r| r["uri"].as_str().unwrap())
        .collect();
    assert_eq!(
        uris,
        [
            "arneb://memory",
            "arneb://memory/default",
            "arneb://memory/default/orders"
        ]
    );

    let read = mcp.request(
        "resources/read",
        json!({"uri": "arneb://memory/default/orders"}),
    );
    let text = read["result"]["contents"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("{read}"));
    let table: Value = serde_json::from_str(text).unwrap();
    let columns: Vec<(&str, &str)> = table["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["name"].as_str().unwrap(), c["type"].as_str().unwrap()))
        .collect();
    assert_eq!(
        columns,
        [
            ("id", "bigint"),
            ("customer", "varchar"),
            ("amount", "double")
        ]
    );
    assert!(table["statistics"].is_object(), "{table}");

    let missing = mcp.request(
        "resources/read",
        json!({"uri": "arneb://memory/default/order"}),
    );
    assert_eq!(missing["error"]["code"], -32002, "{missing}");

    let prompts = mcp.request("prompts/list", json!({}));
    assert_eq!(prompts["result"]["prompts"].as_array().unwrap().len(), 2);
    let prompt = mcp.request(
        "prompts/get",
        json!({"name": "explain_slow_query", "arguments": {"sql": "SELECT * FROM orders"}}),
    );
    let text = prompt["result"]["messages"][0]["content"]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("{prompt}"));
    assert!(text.contains("SELECT * FROM orders") && text.contains("EXPLAIN ANALYZE"));
}
