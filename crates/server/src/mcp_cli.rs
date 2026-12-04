//! `arneb mcp`: MCP over stdio, for agents that start their tools as
//! processes (Claude Code, Claude Desktop, Cursor).
//!
//! Two modes:
//! - **Local** (the default): an embedded engine over the data files and
//!   directories given as arguments, served by the same tool handler as a
//!   server's `/mcp`, so the tool names and schemas match. Statements that
//!   write are refused unless `--allow-write`.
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

    /// Let tools run statements that write (CREATE TABLE, INSERT, DELETE,
    /// DROP TABLE) on the in-memory tables. Local mode only.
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

    /// Relay to this server's MCP endpoint instead of running an engine
    /// (proxy mode), e.g. `https://db.internal:6432/mcp`. The token comes
    /// from `ARNEB_TOKEN` or --token-file.
    #[arg(long, value_name = "URL")]
    url: Option<String>,

    /// Read the bearer token for --url from this file instead of
    /// `ARNEB_TOKEN`.
    #[arg(long, value_name = "PATH", requires = "url")]
    token_file: Option<PathBuf>,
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
            Some(url) => proxy(&url, token(&args)?).await,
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
    let token = match &args.token_file {
        Some(path) => std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read --token-file {}: {e}", path.display()))?,
        None => std::env::var("ARNEB_TOKEN")
            .map_err(|_| "--url needs a token: set ARNEB_TOKEN or pass --token-file".to_string())?,
    };
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err("the token for --url is empty".to_string());
    }
    Ok(token)
}

/// The data files `path` names: itself, or a directory's data files in
/// name order (not its subdirectories).
fn data_files(path: &str) -> Result<Vec<String>, String> {
    if path.contains("://") || !Path::new(path).is_dir() {
        return Ok(vec![path.to_string()]);
    }
    let mut files: Vec<PathBuf> = std::fs::read_dir(path)
        .map_err(|e| format!("cannot open {path}: {e}"))?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|p| p.is_file() && crate::sql::is_data_file(p))
        .collect();
    if files.is_empty() {
        return Err(format!(
            "{path} has no .parquet, .csv, .json, .ndjson or .jsonl files"
        ));
    }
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
    let conn = arneb::Connection::open_in_memory_with(options).map_err(|e| e.to_string())?;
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
async fn proxy(url: &str, token: String) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .build()
        .map_err(|e| format!("cannot start an HTTP client: {e}"))?;
    let out = Arc::new(tokio::sync::Mutex::new(tokio::io::stdout()));
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut tasks = tokio::task::JoinSet::new();
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|e| format!("cannot read stdin: {e}"))?
    {
        if line.trim().is_empty() {
            continue;
        }
        let (client, url, token, out) =
            (client.clone(), url.to_string(), token.clone(), out.clone());
        tasks.spawn(async move {
            let replies = match relay(&client, &url, &token, &line).await {
                Ok(replies) => replies,
                Err(message) => error_reply(&line, &message).into_iter().collect(),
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

/// POSTs one message; returns the JSON-RPC messages the server answered
/// with (none for a notification).
async fn relay(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    message: &str,
) -> Result<Vec<String>, String> {
    let response = client
        .post(url)
        .bearer_auth(token)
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
        // Server-sent events: each `data:` line is one message.
        return Ok(body
            .lines()
            .filter_map(|l| l.strip_prefix("data:"))
            .map(|d| d.trim().to_string())
            .filter(|d| !d.is_empty())
            .collect());
    }
    let body = body.trim();
    Ok(if body.is_empty() {
        Vec::new()
    } else {
        // One message per line on stdout: re-serialize to drop newlines.
        vec![serde_json::from_str::<serde_json::Value>(body)
            .map(|v| v.to_string())
            .unwrap_or_else(|_| body.replace('\n', " "))]
    })
}

/// The JSON-RPC error reply to `request` when relaying it failed; `None`
/// for a notification, which gets no reply.
fn error_reply(request: &str, message: &str) -> Option<String> {
    let id = serde_json::from_str::<serde_json::Value>(request)
        .ok()?
        .get("id")
        .cloned()?;
    Some(
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32603, "message": message},
        })
        .to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_request_gets_an_error_reply_and_a_notification_none() {
        let reply = error_reply(r#"{"jsonrpc":"2.0","id":7,"method":"tools/list"}"#, "down")
            .expect("a reply");
        let reply: serde_json::Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["id"], 7);
        assert_eq!(reply["error"]["message"], "down");
        assert!(error_reply(
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            "x"
        )
        .is_none());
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
        assert!(data_files(&empty.path().display().to_string()).is_err());
    }
}
