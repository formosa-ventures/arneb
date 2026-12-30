//! `arneb mcp`: MCP over stdio, for agents that start their tools as
//! processes (Claude Code, Claude Desktop, Cursor).
//!
//! Two modes:
//! - **Local** (the default): an embedded engine over the data files and
//!   directories given as arguments, served by the same tool handler as a
//!   server's `/mcp`, so the tool names and schemas match. `--db` opens a
//!   database on disk for its tables. Statements that write are refused
//!   unless `--allow-write`.
//! - **Proxy** (`--url`): relays each JSON-RPC message to a server's `/mcp`
//!   with the bearer token from `ARNEB_TOKEN` or `--token-file`, so the
//!   agent sees that server's tools, as its user.
//!
//! stdout carries only MCP messages; errors go to stderr.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rmcp::ServiceExt as _;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

use crate::web::auth::{AuthVia, Identity};
use crate::web::mcp::{ArnebMcp, McpSettings};
use crate::web::WebState;

/// `arneb mcp` options.
#[derive(clap::Args, Clone, Debug)]
pub(crate) struct McpArgs {
    /// Data files to open as tables, each named after its file (Parquet,
    /// CSV with a header, or NDJSON), or directories whose data files are
    /// all opened. Local mode only.
    #[arg(conflicts_with = "url")]
    paths: Vec<String>,

    /// Open the database in this directory (as `arneb sql --db` makes), so
    /// that tools see its tables and views. It must exist, unless
    /// --allow-write, which creates it when nothing is there and keeps what
    /// statements change. Without --allow-write, others may read the
    /// database at the same time, but not write it. Local mode only.
    #[arg(long, value_name = "DIR", conflicts_with = "url")]
    db: Option<PathBuf>,

    /// Let tools run statements that write (CREATE TABLE, INSERT, DELETE,
    /// DROP TABLE) on the tables in memory or in --db, and COPY ... TO files
    /// under the given paths. Local mode only.
    #[arg(long, conflicts_with_all = ["read_only", "url"])]
    allow_write: bool,

    /// Refuse statements that write. This is the default; the flag only
    /// says so.
    #[arg(long)]
    read_only: bool,

    /// Cap the memory statements use (e.g. 4GB, 512MiB, or bytes). Local
    /// mode only.
    #[arg(long, value_name = "SIZE", value_parser = crate::sql::parse_size,
          conflicts_with = "url")]
    memory_limit: Option<usize>,

    /// Let queries read (and with --allow-write, write) any file the
    /// process can. By default they may use files only under the given paths,
    /// or the current directory when none is given. Local mode only.
    #[arg(long, conflicts_with = "url")]
    allow_any_path: bool,

    /// Give up on a request to --url after this many seconds.
    #[arg(long, value_name = "SECONDS", default_value_t = 300, requires = "url")]
    timeout: u64,

    /// Relay to this server's MCP endpoint instead of running an engine
    /// (proxy mode), e.g. `https://db.internal:6432/mcp`. The token comes
    /// from `ARNEB_TOKEN` or --token-file.
    #[arg(long, value_name = "URL")]
    url: Option<String>,

    /// Read the bearer token for --url from this file instead of
    /// `ARNEB_TOKEN`.
    #[arg(long, value_name = "PATH", requires = "url")]
    token_file: Option<PathBuf>,

    /// Trust the CA certificates in this PEM file for --url's TLS
    /// certificate, besides the system's.
    #[arg(long, value_name = "PATH", requires = "url")]
    ca_cert: Option<PathBuf>,
}

/// Runs `arneb mcp` until the client closes stdin; returns the exit status.
pub(crate) fn run(args: McpArgs) -> i32 {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .thread_name("arneb-mcp")
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("arneb mcp: cannot start a runtime: {e}");
            return 1;
        }
    };
    let result = runtime.block_on(async {
        match args.url.clone() {
            Some(url) => proxy(&url, token(&args)?, args.timeout, args.ca_cert.as_deref()).await,
            None => local(&args).await,
        }
    });
    // Statements still running (an agent that left mid-query) are not
    // waited for.
    runtime.shutdown_background();
    match result {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("arneb mcp: {e}");
            1
        }
    }
}

/// The bearer token for proxy mode.
fn token(args: &McpArgs) -> Result<String, String> {
    crate::http_client::token(args.token_file.as_deref())?
        .ok_or_else(|| "--url needs a token: set ARNEB_TOKEN or pass --token-file".to_string())
}

/// The data files `path` names: itself, or a directory's data files in
/// name order (not its subdirectories; none is fine, as the directory is
/// still where queries may read files).
fn data_files(path: &str) -> Result<Vec<String>, String> {
    if path.contains("://") || !Path::new(path).is_dir() {
        return Ok(vec![path.to_string()]);
    }
    let mut files: Vec<PathBuf> = std::fs::read_dir(path)
        .map_err(|e| format!("cannot open {path}: {e}"))?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|p| p.is_file() && crate::sql::is_data_file(p))
        .collect();
    files.sort();
    Ok(files
        .into_iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect())
}

/// An embedded engine over the given paths, served over stdio.
async fn local(args: &McpArgs) -> Result<(), String> {
    let mut options = arneb::OpenOptions::default().with_read_only(!args.allow_write);
    if let Some(bytes) = args.memory_limit {
        options = options.with_memory_limit(bytes);
    }
    if !args.allow_any_path {
        options = options.with_file_roots(if args.paths.is_empty() {
            vec![".".to_string()]
        } else {
            args.paths.clone()
        });
    }
    let conn = match &args.db {
        Some(dir) => arneb::Connection::open_with(dir, options),
        None => arneb::Connection::open_in_memory_with(options),
    }
    .map_err(|e| e.to_string())?;
    for path in &args.paths {
        for file in data_files(path)? {
            crate::sql::register_file(&conn, &file).await?;
        }
    }
    let agent = arneb_protocol::agent::AgentQueryService::from_engine(
        conn.engine(),
        arneb_protocol::agent::AgentLimits::default(),
    );
    agent.spawn_reaper();
    let user = std::env::var("USER")
        .ok()
        .filter(|u| !u.trim().is_empty())
        .unwrap_or_else(|| "local".to_string());
    let settings = McpSettings {
        allowed_hosts: None,
        allowed_origins: None,
        default_page_bytes: crate::config::McpConfig::default().default_page_bytes,
    };
    let state = local_state(
        agent,
        conn.engine().query_tracker(),
        Arc::clone(conn.engine().memory_pool()),
        &settings,
    )?;
    let handler = ArnebMcp::new(
        state,
        &settings,
        Some(Identity {
            user,
            via: AuthVia::Unauthenticated,
            oauth_expires_ms: None,
            read_only_token: None,
        }),
    );
    let service = handler
        .serve(rmcp::transport::stdio())
        .await
        .map_err(|e| format!("cannot start the MCP session: {e}"))?;
    service
        .waiting()
        .await
        .map_err(|e| format!("the MCP session failed: {e}"))?;
    Ok(())
}

/// The state the tool handler reads, for one process with no server
/// around it: no workers, no admission control, no state store (so the
/// configuration tools say there is nothing to change), no access rules.
fn local_state(
    agent: arneb_protocol::agent::AgentQueryService,
    conn_tracker: &Arc<arneb_scheduler::QueryTracker>,
    memory_pool: Arc<dyn arneb_common::memory_pool::MemoryPool>,
    settings: &McpSettings,
) -> Result<WebState, String> {
    let audit = arneb_state::AuditLog::open(
        None,
        arneb_state::AuditSettings {
            max_entries: 1000,
            retention_days: 0,
        },
    )
    .map_err(|e| format!("cannot open the audit log: {e}"))?;
    Ok(WebState {
        query_tracker: Arc::clone(conn_tracker),
        node_registry: arneb_scheduler::NodeRegistry::new(30),
        start_time: std::time::Instant::now(),
        role: "local".into(),
        admission: None,
        admission_changes: Default::default(),
        cordon_changes: Default::default(),
        max_running_queries: 0,
        max_queued_queries: 0,
        memory_pool,
        memory_limit_bytes: None,
        credentials: None,
        state: None,
        audit: Arc::new(audit),
        rules: Default::default(),
        config_changes: Default::default(),
        config_path: None,
        catalogs: None,
        authorizer: crate::web::privilege::Authorizer::new(Default::default(), Vec::new(), false),
        metrics_auth: false,
        basic: None,
        sessions: crate::web::SessionStore::new(),
        agent: Some(agent),
        mcp: Some(settings.clone()),
        oauth: None,
    })
}

/// Relays each JSON-RPC message from stdin to `url` and writes the
/// server's replies to stdout, one per line. `/mcp` is stateless, so each
/// message is its own POST; requests are sent as they arrive and their
/// replies written as they come back.
async fn proxy(
    url: &str,
    token: String,
    timeout_secs: u64,
    ca_cert: Option<&Path>,
) -> Result<(), String> {
    relay_lines(
        tokio::io::stdin(),
        tokio::io::stdout(),
        url,
        token,
        timeout_secs,
        ca_cert,
    )
    .await
}

/// [`proxy`] over any line-oriented input and output (stdin and stdout in
/// `arneb mcp`; in-memory pipes in tests).
pub(crate) async fn relay_lines<R, W>(
    input: R,
    output: W,
    url: &str,
    token: String,
    timeout_secs: u64,
    ca_cert: Option<&Path>,
) -> Result<(), String>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let client = crate::http_client::client(std::time::Duration::from_secs(timeout_secs), ca_cert)?;
    let out = Arc::new(tokio::sync::Mutex::new(output));
    // The client's name from its `initialize`, sent with every later
    // message so the stateless `/mcp` can tag its queries `agent=<name>`.
    let agent: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
    let mut lines = BufReader::new(input).lines();
    let mut tasks = tokio::task::JoinSet::new();
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|e| format!("cannot read stdin: {e}"))?
    {
        if line.trim().is_empty() {
            continue;
        }
        if let Some(name) = client_name(&line) {
            *agent.lock().unwrap_or_else(|e| e.into_inner()) = Some(name);
        }
        let name = agent.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let (client, url, token, out) =
            (client.clone(), url.to_string(), token.clone(), out.clone());
        tasks.spawn(async move {
            let replies = match relay(&client, &url, &token, name.as_deref(), &line).await {
                Ok(replies) => replies,
                Err(message) => error_replies(&line, &message),
            };
            let mut out = out.lock().await;
            for reply in replies {
                // A closed stdout means the client is gone; stdin ends next.
                let _ = out.write_all(reply.as_bytes()).await;
                let _ = out.write_all(b"\n").await;
            }
            let _ = out.flush().await;
        });
    }
    while tasks.join_next().await.is_some() {}
    Ok(())
}

/// `clientInfo.name` of an `initialize` request, as a header value.
fn client_name(message: &str) -> Option<String> {
    let message: serde_json::Value = serde_json::from_str(message).ok()?;
    if message.get("method")?.as_str()? != "initialize" {
        return None;
    }
    let name = message
        .pointer("/params/clientInfo/name")?
        .as_str()?
        .replace(|c: char| !c.is_ascii_graphic() && c != ' ', "_");
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_string())
}

/// POSTs one message; returns the JSON-RPC messages the server answered
/// with (none for a notification). `agent` is the client's name, sent as
/// `X-Arneb-Agent`.
async fn relay(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    agent: Option<&str>,
    message: &str,
) -> Result<Vec<String>, String> {
    let mut request = client.post(url).bearer_auth(token);
    if let Some(agent) = agent {
        request = request.header(crate::web::mcp::AGENT_HEADER, agent);
    }
    let response = request
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header(
            reqwest::header::ACCEPT,
            "application/json, text/event-stream",
        )
        .body(message.to_string())
        .send()
        .await
        .map_err(|e| format!("cannot reach {url}: {e}"))?;
    let status = response.status();
    let event_stream = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/event-stream"));
    let body = response
        .text()
        .await
        .map_err(|e| format!("cannot read the reply from {url}: {e}"))?;
    if !status.is_success() {
        let detail = body.trim();
        return Err(match status.as_u16() {
            401 | 403 => format!("{url} refused the token ({status}): {detail}"),
            _ => format!("{url} answered {status}: {detail}"),
        });
    }
    if event_stream {
        return Ok(sse_messages(&body).iter().map(|m| one_line(m)).collect());
    }
    let body = body.trim();
    Ok(if body.is_empty() {
        Vec::new()
    } else {
        vec![one_line(body)]
    })
}

/// The messages in a server-sent event stream: one per event, its `data:`
/// lines joined with newlines (events end at a blank line).
fn sse_messages(body: &str) -> Vec<String> {
    let mut messages = Vec::new();
    let mut data: Vec<&str> = Vec::new();
    for line in body.lines().chain(std::iter::once("")) {
        if line.is_empty() {
            if !data.is_empty() {
                let message = data.join("\n");
                if !message.trim().is_empty() {
                    messages.push(message);
                }
                data.clear();
            }
        } else if let Some(d) = line.strip_prefix("data:") {
            data.push(d.strip_prefix(' ').unwrap_or(d));
        }
    }
    messages
}

/// One message per line on stdout: re-serialize to drop newlines.
fn one_line(message: &str) -> String {
    serde_json::from_str::<serde_json::Value>(message)
        .map(|v| v.to_string())
        .unwrap_or_else(|_| message.replace(['\r', '\n'], " "))
}

/// The JSON-RPC error replies to `request` when relaying it failed: one
/// for a request, none for a notification, and for a batch one array with
/// a reply per request in it (none when it holds only notifications).
fn error_replies(request: &str, message: &str) -> Vec<String> {
    let reply = |item: &serde_json::Value| {
        item.get("id").map(|id| {
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32603, "message": message},
            })
        })
    };
    match serde_json::from_str::<serde_json::Value>(request) {
        Ok(serde_json::Value::Array(items)) => {
            let replies: Vec<_> = items.iter().filter_map(reply).collect();
            if replies.is_empty() {
                Vec::new()
            } else {
                vec![serde_json::Value::Array(replies).to_string()]
            }
        }
        Ok(item) => reply(&item).map(|r| r.to_string()).into_iter().collect(),
        Err(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_client_name_comes_from_initialize() {
        let init = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"clientInfo":{"name":"claude-code","version":"2"}}}"#;
        assert_eq!(client_name(init).as_deref(), Some("claude-code"));
        let odd = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"clientInfo":{"name":"a\nb 測"}}}"#;
        assert_eq!(client_name(odd).as_deref(), Some("a_b _"));
        let call = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"clientInfo":{"name":"x"}}}"#;
        assert_eq!(client_name(call), None);
        assert_eq!(client_name("not json"), None);
    }

    #[test]
    fn a_failed_request_gets_an_error_reply_and_a_notification_none() {
        let replies = error_replies(r#"{"jsonrpc":"2.0","id":7,"method":"tools/list"}"#, "down");
        assert_eq!(replies.len(), 1);
        let reply: serde_json::Value = serde_json::from_str(&replies[0]).unwrap();
        assert_eq!(reply["id"], 7);
        assert_eq!(reply["error"]["message"], "down");
        assert!(error_replies(
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            "x"
        )
        .is_empty());
    }

    #[test]
    fn a_failed_batch_gets_one_array_of_error_replies() {
        let replies = error_replies(
            r#"[{"jsonrpc":"2.0","id":1,"method":"a"},
                {"jsonrpc":"2.0","method":"notifications/x"},
                {"jsonrpc":"2.0","id":"b","method":"c"}]"#,
            "down",
        );
        assert_eq!(replies.len(), 1);
        let reply: serde_json::Value = serde_json::from_str(&replies[0]).unwrap();
        let ids: Vec<_> = reply
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].clone())
            .collect();
        assert_eq!(ids, [serde_json::json!(1), serde_json::json!("b")]);
        assert!(error_replies(r#"[{"jsonrpc":"2.0","method":"n"}]"#, "x").is_empty());
    }

    #[test]
    fn an_event_s_data_lines_make_one_message() {
        let body = "event: message\ndata: {\"a\":\ndata: 1}\n\ndata: {\"b\":2}\n\n: comment\n";
        let messages = sse_messages(body);
        assert_eq!(messages, ["{\"a\":\n1}", "{\"b\":2}"]);
        assert_eq!(one_line(&messages[0]), r#"{"a":1}"#);
    }

    #[test]
    fn a_directory_opens_its_data_files_in_name_order() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["b.csv", "a.parquet", "notes.txt"] {
            std::fs::write(dir.path().join(name), "").unwrap();
        }
        std::fs::create_dir(dir.path().join("sub.csv")).unwrap();
        let files = data_files(&dir.path().display().to_string()).unwrap();
        let names: Vec<_> = files
            .iter()
            .map(|f| {
                Path::new(f)
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(names, ["a.parquet", "b.csv"]);
        let empty = tempfile::tempdir().unwrap();
        assert!(data_files(&empty.path().display().to_string())
            .unwrap()
            .is_empty());
    }
}
