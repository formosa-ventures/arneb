// Use jemalloc as the global allocator. glibc malloc's dynamic mmap
// threshold ratchets up after the first few large frees, so freed
// Arrow buffers under the high-water mark stay resident in the arena
// — cgroup memory.peak then reflects allocator history rather than
// the engine's true working set. jemalloc's dirty_decay/muzzy_decay
// returns pages to the OS via madvise. The decay interval is set at
// startup via `mallctl` in `configure_jemalloc_decay()` (knob
// `ARNEB_DIRTY_DECAY_MS`, default 500) — NOT via `MALLOC_CONF`, which
// tikv-jemalloc ignores (it reads the `_rjem_`-prefixed name). See the
// build-time vs runtime convention in docs/guide/configuration.md.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Apply jemalloc page-decay at startup. Runtime-tunable via
/// `ARNEB_DIRTY_DECAY_MS` (default 500 ms — the measured sweet spot:
/// low enough to keep RSS under the worker admission-gate threshold,
/// high enough to avoid per-allocation page re-faults). Applied through
/// `mallctl` and the effective value is logged, so a misapply is visible
/// rather than a silent no-op (the failure mode of the `MALLOC_CONF`
/// env var). See docs/guide/configuration.md.
///
/// MUST be called BEFORE the tokio runtime is built: the `arena.4096`
/// (`MALLCTL_ARENAS_ALL`) decay write triggers a synchronous purge across
/// all arenas, which intermittently SIGSEGVs if other threads are
/// allocating concurrently. Called as the first thing in `main()` it runs
/// single-threaded, so the purge has no concurrent allocator. Logging uses
/// `eprintln!` because the tracing subscriber is not initialised yet; the
/// line still lands in container logs (stderr).
#[cfg(not(target_env = "msvc"))]
fn configure_jemalloc_decay() {
    use tikv_jemalloc_ctl::raw;
    let decay_ms: isize = std::env::var("ARNEB_DIRTY_DECAY_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let background_thread_enabled = std::env::var("ARNEB_JEMALLOC_BG_THREAD")
        .ok()
        .map(|s| matches!(s.trim(), "1" | "true"))
        .unwrap_or(false);
    // `background_thread` is optionally enabled via
    // `ARNEB_JEMALLOC_BG_THREAD` — set once here while single-threaded,
    // before the tokio runtime starts, which is safe. The race the
    // original comment warned about is a runtime toggle during concurrent
    // thread startup.
    //
    // SAFETY: each mallctl key is paired with the value type jemalloc
    // expects — the `*decay_ms` keys are `ssize_t` (== `isize` on the LP64
    // targets we build for), and `background_thread` is a bool encoded as
    // `u8` by jemalloc's mallctl ABI. Arena index 4096 is
    // `MALLCTL_ARENAS_ALL`, so the decay write retroactively covers every
    // existing arena; `arenas.*` writes set the default for arenas created
    // later (e.g. new tokio worker threads).
    unsafe {
        let _ = raw::write(b"arena.4096.dirty_decay_ms\0", decay_ms);
        let _ = raw::write(b"arena.4096.muzzy_decay_ms\0", decay_ms);
        let _ = raw::write(b"arenas.dirty_decay_ms\0", decay_ms);
        let _ = raw::write(b"arenas.muzzy_decay_ms\0", decay_ms);
        let effective: isize = raw::read(b"arenas.dirty_decay_ms\0").unwrap_or(-1);
        eprintln!("jemalloc decay configured requested={decay_ms} effective={effective}");

        if background_thread_enabled {
            if let Err(e) = raw::write(b"background_thread\0", true as u8) {
                tracing::warn!(
                    error = ?e,
                    "failed to enable jemalloc background_thread via mallctl"
                );
            }
        }
        match raw::read::<u8>(b"background_thread\0") {
            Ok(effective) => tracing::info!(
                "jemalloc background_thread: enabled={} (effective={})",
                background_thread_enabled,
                effective != 0
            ),
            Err(e) => tracing::warn!(
                error = ?e,
                "failed to read jemalloc background_thread effective value"
            ),
        }
    }
}

#[cfg(target_env = "msvc")]
fn configure_jemalloc_decay() {}

mod admin;
mod catalogs;
mod config;
pub mod coordinator;
mod drain;
pub mod dynamic_filter;
mod fragment_pruning;
mod http_client;
mod liveness;
mod mcp_cli;
pub mod memory_probe;
pub mod memory_profile;
mod oauth;
mod plan_json;
mod shared_stages;
mod sql;
pub mod task_manager;
mod web;

use std::sync::Arc;

use anyhow::{bail, Context, Result};
use arneb_catalog::CatalogManager;
use arneb_connectors::file::{FileCatalog, FileConnectorFactory, FileFormat, FileSchema};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::{ConnectorRegistry, StorageRegistry};
use arneb_execution::init_sort_mode;
use arneb_execution::memory_pool::MemoryPool;
use arneb_protocol::{
    PgwireTls, ProtocolConfig, ProtocolServer, ServerTls, TrinoConfig, TrinoServer,
};
use clap::Parser;

use crate::config::{parse_data_type, AppConfig, ServerRole};

/// Arneb — distributed SQL query engine
#[derive(Parser)]
#[command(
    name = "arneb",
    version,
    about,
    args_conflicts_with_subcommands = true,
    after_help = LEGACY_FORM_NOTE
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    /// Starting the server without a subcommand (deprecated).
    #[command(
        flatten,
        next_help_heading = "Server options without a subcommand (deprecated)"
    )]
    legacy: LegacyServeArgs,
}

/// Shown under `arneb --help`.
const LEGACY_FORM_NOTE: &str = "\
Deprecated: `arneb [--role standalone|coordinator|worker] [OPTIONS]` without a \
subcommand still starts the server. Use `arneb serve [--role coordinator]` or \
`arneb worker` instead; the options are the same.";

/// The bare `arneb [--role ...]` form, kept so existing deployments start.
#[derive(clap::Args)]
struct LegacyServeArgs {
    /// Server role: standalone (default), coordinator, or worker
    #[arg(long, default_value = "standalone")]
    role: String,

    #[command(flatten)]
    server: ServerArgs,
}

/// Options shared by `arneb serve`, `arneb worker` and the bare form.
#[derive(clap::Args, Clone, Default)]
struct ServerArgs {
    /// Path to TOML config file
    #[arg(long)]
    config: Option<std::path::PathBuf>,

    /// Override bind address
    #[arg(long)]
    bind: Option<String>,

    /// Override listen port
    #[arg(long)]
    port: Option<u16>,

    /// Trino client protocol HTTP port (overrides `[trino] port` and
    /// `ARNEB_TRINO_PORT`; default 8080).
    #[arg(long)]
    trino_port: Option<u16>,

    /// Disable the Trino client protocol listener.
    #[arg(long)]
    no_trino: bool,

    /// Emit per-operator wall-time tracing on the `arneb::profile`
    /// target. Equivalent to setting `arneb::profile=info` in
    /// `RUST_LOG`. The events show op name, partition, elapsed ms,
    /// row count, bytes, and batch count when an operator's output
    /// stream terminates — useful for narrowing down per-stage
    /// costs after `EXPLAIN ANALYZE` highlights a suspect operator.
    #[arg(long)]
    profile: bool,

    /// Let `[[auth.users]]` overwrite users created through the state store
    /// whose name collides with a config user (revoking their tokens).
    /// Config-seeded users follow the config on every start without it.
    /// Also re-seeds the rest of the state from the config file, like
    /// `POST /api/v2/state/reseed`: the stored access rules become the
    /// `[access_control] rules_file` (none when unset), the stored catalogs
    /// become `[[catalogs]]` (runtime-created ones are removed), the
    /// runtime settings are cleared so the config values apply, and user
    /// tombstones are cleared. Only meaningful with `[auth] type = "password"`.
    #[arg(long)]
    reseed_state: bool,
}

/// The roles `arneb serve` starts; workers have their own subcommand.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum ServeRole {
    /// One process that plans and executes every query.
    Standalone,
    /// Accepts clients and plans queries; workers execute them.
    Coordinator,
}

/// Any server role, for `arneb config check`.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum CheckRole {
    Standalone,
    Coordinator,
    Worker,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Start a standalone server (the default) or a coordinator.
    Serve {
        /// standalone: one process; coordinator: plans queries for workers.
        #[arg(long, value_enum, default_value_t = ServeRole::Standalone)]
        role: ServeRole,

        #[command(flatten)]
        server: ServerArgs,
    },
    /// Start a worker that executes tasks for a coordinator.
    Worker {
        #[command(flatten)]
        server: ServerArgs,
    },
    /// Run SQL on the embedded engine, with no server: a REPL, or the
    /// statements from -c, -f or stdin. Data files given as arguments are
    /// opened as tables. With --server or --profile, run them on a server
    /// instead, through its HTTP API.
    Sql(sql::SqlArgs),
    /// Sign in to a server with a user and password, and save an API token
    /// for `arneb sql` in a profile (~/.config/arneb/config.toml).
    Login(sql::login::LoginArgs),
    /// Serve MCP over stdio, for agents that start their tools as
    /// processes: an embedded engine over the data files given (read-only
    /// unless --allow-write), or a relay to a server's /mcp with --url.
    Mcp(mcp_cli::McpArgs),
    /// Operate a running server through its HTTP API: queries, workers,
    /// admission, access rules, users, tokens, catalogs, settings and the
    /// audit log. Each change is previewed (a dry run) and applied once
    /// confirmed, or with --yes.
    Admin(admin::AdminArgs),
    /// Configuration commands.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Read a password from stdin and print a SCRAM-SHA-256 verifier for
    /// the `password_hash` field of an `[[auth.users]]` entry.
    HashPassword {
        /// PBKDF2 iteration count. The default (4096) matches PostgreSQL;
        /// production deployments should use a much higher count.
        #[arg(long, default_value_t = arneb_protocol::auth::DEFAULT_SCRAM_ITERATIONS,
              value_parser = clap::value_parser!(u32).range(1..))]
        iterations: u32,
    },
    /// Print a shell completion script to stdout.
    Completions {
        /// The shell to complete for.
        shell: clap_complete::Shell,
    },
}

#[derive(clap::Subcommand)]
enum ConfigCommand {
    /// Load and validate a configuration, with the same checks a start
    /// runs before it binds a port, without starting anything. Prints a
    /// summary on success; exits non-zero naming the problem otherwise.
    Check {
        /// Path to TOML config file (env overrides apply as at startup).
        #[arg(long)]
        config: Option<std::path::PathBuf>,

        /// The role to check the configuration for.
        #[arg(long, value_enum, default_value_t = CheckRole::Standalone)]
        role: CheckRole,
    },
}

/// What the parsed command line asks for.
enum Invocation {
    /// Start a server in `role` (`standalone`, `coordinator` or `worker`).
    Serve {
        role: String,
        server: ServerArgs,
        legacy: bool,
    },
    HashPassword(u32),
    Sql(sql::SqlArgs),
    Login(sql::login::LoginArgs),
    Mcp(mcp_cli::McpArgs),
    Admin(admin::AdminArgs),
    ConfigCheck {
        config: Option<std::path::PathBuf>,
        role: ServerRole,
    },
    Completions(clap_complete::Shell),
}

impl Cli {
    fn invocation(self) -> Invocation {
        match self.command {
            None => Invocation::Serve {
                role: self.legacy.role,
                server: self.legacy.server,
                legacy: true,
            },
            Some(Command::Serve { role, server }) => Invocation::Serve {
                role: match role {
                    ServeRole::Standalone => "standalone",
                    ServeRole::Coordinator => "coordinator",
                }
                .to_string(),
                server,
                legacy: false,
            },
            Some(Command::Worker { server }) => Invocation::Serve {
                role: "worker".to_string(),
                server,
                legacy: false,
            },
            Some(Command::Config {
                command: ConfigCommand::Check { config, role },
            }) => Invocation::ConfigCheck {
                config,
                role: match role {
                    CheckRole::Standalone => ServerRole::Standalone,
                    CheckRole::Coordinator => ServerRole::Coordinator,
                    CheckRole::Worker => ServerRole::Worker,
                },
            },
            Some(Command::HashPassword { iterations }) => Invocation::HashPassword(iterations),
            Some(Command::Sql(args)) => Invocation::Sql(args),
            Some(Command::Login(args)) => Invocation::Login(args),
            Some(Command::Mcp(args)) => Invocation::Mcp(args),
            Some(Command::Admin(args)) => Invocation::Admin(args),
            Some(Command::Completions { shell }) => Invocation::Completions(shell),
        }
    }
}

/// What the startup checks in [`preflight`] resolved, used by `run`.
struct Preflight<'a> {
    config_auth: arneb_protocol::AuthMethod,
    verifiers: Vec<(String, arneb_protocol::ScramVerifier)>,
    cluster_security: arneb_rpc::ClusterSecurity,
    heartbeat: config::HeartbeatSettings,
    drain_timeout_secs: u64,
    query_retry: Option<coordinator::QueryRetry>,
    include_coordinator: bool,
    server_tls: Option<ServerTls>,
    flight_sql_port: Option<u16>,
    web_host: String,
    web_reason: &'static str,
    file_tables: Vec<FileTable<'a>>,
}

/// The configuration checks that can refuse a start, run before anything
/// is bound or written. Shared by the server start and `arneb config
/// check`, so the two cannot disagree. Reads certificate and key files but
/// changes nothing.
fn preflight(config: &AppConfig, role: ServerRole) -> Result<Preflight<'_>> {
    config
        .server
        .validate()
        .context("configuration validation failed")?;
    // Validate [auth] on every role (workers never open the state store).
    let (config_auth, verifiers) = config
        .auth
        .to_auth_method()
        .context("invalid [auth] configuration")?;
    // Cluster RPC security, read here so the startup checks below know
    // whether catalog secrets may be served; installed further down.
    let cluster_security = config
        .cluster
        .security(|k| std::env::var(k).ok())
        .context("invalid [cluster] security configuration")?;
    let heartbeat = config
        .cluster
        .heartbeat(|k| std::env::var(k).ok())
        .context("invalid [cluster] heartbeat configuration")?;
    let drain_timeout_secs = config
        .cluster
        .drain_timeout_secs(|k| std::env::var(k).ok())
        .context("invalid [cluster] drain_timeout_secs")?;
    config::check_cluster_transport(
        cluster_security.secret.is_some(),
        cluster_security.tls.is_some(),
        &config.server.bind_address,
    )?;
    // Parsed once here, before the state write, and used further down.
    let query_retry = match role {
        ServerRole::Coordinator => config
            .cluster
            .query_retry(|k| std::env::var(k).ok())
            .context("invalid [cluster] retry_policy")?,
        _ => None,
    };
    let include_coordinator = match role {
        ServerRole::Coordinator => config
            .cluster
            .include_coordinator(|k| std::env::var(k).ok())
            .context("invalid [cluster] include_coordinator")?,
        _ => false,
    };
    // All client protocols share the certificate. Workers skip loading it.
    let server_tls = match (&config.tls.settings, role) {
        (Some(t), ServerRole::Coordinator | ServerRole::Standalone) => Some(
            ServerTls::load(&t.cert_path, &t.key_path).context("invalid [tls] configuration")?,
        ),
        _ => None,
    };
    let serves_clients = matches!(role, ServerRole::Coordinator | ServerRole::Standalone);
    // Fail closed: Trino clients only send passwords over HTTPS, so password
    // auth on a plain-HTTP listener would be unusable or a bypass.
    let trino_enabled = config.trino.enabled && serves_clients;
    config::check_trino_transport(
        trino_enabled,
        matches!(config_auth, arneb_protocol::AuthMethod::ScramSha256(_)),
        server_tls.is_some(),
    )?;

    let flight_sql_port = config.flight_sql_port(
        serves_clients,
        matches!(config_auth, arneb_protocol::AuthMethod::ScramSha256(_)),
        server_tls.is_some(),
    )?;
    let (web_host, web_reason) = config::resolve_web_bind(
        config.auth.auth_type,
        &config.server.bind_address,
        config.web.bind_address.as_deref(),
    )?;
    let file_tables = parse_file_tables(&config.tables)?;
    Ok(Preflight {
        config_auth,
        verifiers,
        cluster_security,
        heartbeat,
        drain_timeout_secs,
        query_retry,
        include_coordinator,
        server_tls,
        flight_sql_port,
        web_host,
        web_reason,
        file_tables,
    })
}

/// `arneb config check`: load the configuration as a start would (file,
/// then env overrides), run the [`preflight`] checks plus the ones a start
/// runs later against the config file (access rules, `[oauth]`, catalog
/// exposure), and print a summary. Opens no state store and binds nothing,
/// so under password auth the users, catalogs and rules stored in the state
/// store are not checked.
fn config_check(path: Option<&std::path::Path>, role: ServerRole) -> Result<()> {
    let config = AppConfig::load(path).context("failed to load configuration")?;
    let checked = preflight(&config, role)?;
    let serves_clients = matches!(role, ServerRole::Coordinator | ServerRole::Standalone);
    let rules = config
        .access_control
        .load_rules_text()
        .context("invalid [access_control] configuration")?;
    if serves_clients && config.oauth.enabled() {
        oauth::OAuthSettings::try_from(&config.oauth).context("invalid [oauth] configuration")?;
    }
    check_catalog_exposure(
        &role,
        checked.cluster_security.secret.is_some(),
        &config.storage,
        &config.catalogs,
        false,
        config.cluster.rpc_port,
    )?;

    let role_name = match role {
        ServerRole::Standalone => "standalone",
        ServerRole::Coordinator => "coordinator",
        ServerRole::Worker => "worker",
    };
    println!(
        "configuration OK for a {role_name} ({})",
        match path {
            Some(p) => p.display().to_string(),
            None if std::path::Path::new("./arneb.toml").exists() => "./arneb.toml".to_string(),
            None => "no config file; defaults and ARNEB_* variables".to_string(),
        }
    );
    if serves_clients {
        println!(
            "  pgwire:     {}:{}{}",
            config.server.bind_address,
            config.server.port,
            if checked.server_tls.is_some() {
                " (TLS)"
            } else {
                ""
            }
        );
        println!(
            "  trino:      {}",
            if config.trino.enabled {
                format!("{}:{}", config.server.bind_address, config.trino.port)
            } else {
                "off".to_string()
            }
        );
        println!(
            "  flight sql: {}",
            checked
                .flight_sql_port
                .map(|port: u16| format!("{}:{port}", config.server.bind_address))
                .unwrap_or_else(|| "off".into())
        );
        println!(
            "  web:        {}:{} ({})",
            checked.web_host,
            config.server.port + 1000,
            checked.web_reason
        );
        println!("  auth:       {}", auth_summary(&checked.config_auth));
        println!(
            "  access:     {}",
            match &rules {
                Some(_) => "rules file loaded",
                None => "no rules file (every user reads every table)",
            }
        );
        println!("  catalogs:   {}", config.catalogs.len());
        println!("  tables:     {}", checked.file_tables.len());
    }
    println!("  cluster rpc port: {}", config.cluster.rpc_port);
    Ok(())
}

fn auth_summary(method: &arneb_protocol::AuthMethod) -> &'static str {
    match method {
        arneb_protocol::AuthMethod::ScramSha256(_) => "password",
        _ => "none",
    }
}

/// `arneb hash-password`: read one line from stdin, print its verifier.
fn hash_password(iterations: u32) -> Result<()> {
    use std::io::{BufRead, IsTerminal, Write};
    if std::io::stdin().is_terminal() {
        eprint!("Password (input is echoed): ");
        std::io::stderr().flush()?;
    }
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    let password = line.trim_end_matches(['\r', '\n']);
    if password.is_empty() {
        bail!("password must not be empty");
    }
    println!(
        "{}",
        arneb_protocol::ScramVerifier::generate_with_iterations(password, iterations)?
    );
    Ok(())
}

fn main() -> Result<()> {
    // Commands that start nothing run before the allocator is tuned and a
    // runtime is built, so their output is only what they print.
    let (role, server, legacy) = match Cli::parse().invocation() {
        Invocation::Serve {
            role,
            server,
            legacy,
        } => (role, server, legacy),
        Invocation::HashPassword(iterations) => return hash_password(iterations),
        Invocation::Sql(args) => {
            if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
                tracing_subscriber::fmt()
                    .with_env_filter(filter)
                    .with_writer(std::io::stderr)
                    .init();
            }
            init_sort_mode();
            std::process::exit(sql::run(args));
        }
        Invocation::Login(args) => std::process::exit(sql::login::run(args)),
        Invocation::Mcp(args) => std::process::exit(mcp_cli::run(args)),
        Invocation::Admin(args) => std::process::exit(admin::run(args)),
        Invocation::ConfigCheck { config, role } => return config_check(config.as_deref(), role),
        Invocation::Completions(shell) => {
            clap_complete::generate(
                shell,
                &mut <Cli as clap::CommandFactory>::command(),
                "arneb",
                &mut std::io::stdout(),
            );
            return Ok(());
        }
    };

    // Set jemalloc page-decay while still single-threaded — BEFORE building
    // the tokio runtime. A runtime decay-set purges all arenas and races
    // with concurrent allocation on the worker threads, which SIGSEGVs
    // intermittently. See configure_jemalloc_decay's doc comment.
    configure_jemalloc_decay();

    // Flight is served on its own small runtime (#244), so query operators
    // that hold every execution thread cannot delay heartbeats, probes or
    // cancels. Built before the execution runtime so neither starts work
    // while the other is half built.
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(CONTROL_RUNTIME_THREADS)
        .thread_name("arneb-control")
        .enable_all()
        .build()?;
    let result = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(control.handle().clone(), role, server, legacy));
    control.shutdown_background();
    result
}

/// Threads of the control runtime that serves Flight. Requests there are
/// small and their heavy work runs on the execution runtime, so two keep
/// one free while the other moves a large `do_get` frame.
const CONTROL_RUNTIME_THREADS: usize = 2;

/// Serve Flight on the `control` runtime, with the work behind requests
/// on the calling (execution) runtime. Dropping the returned future stops
/// the server, as it did when Flight ran inline.
async fn serve_flight_on_control(
    control: &tokio::runtime::Handle,
    addr: String,
    mut state: arneb_rpc::FlightState,
) -> Result<(), String> {
    struct AbortOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    state.set_execution_runtime(tokio::runtime::Handle::current());
    let task = control.spawn(async move {
        arneb_rpc::start_flight_server(&addr, state)
            .await
            .map_err(|e| e.to_string())
    });
    let _stop = AbortOnDrop(task.abort_handle());
    match task.await {
        Ok(result) => result,
        Err(e) => Err(format!("flight server task ended: {e}")),
    }
}

/// Tick of [`spawn_execution_stall_probe`].
const STALL_PROBE_TICK: std::time::Duration = std::time::Duration::from_secs(1);
/// How late a tick may wake before the probe warns.
const STALL_PROBE_WARN_AFTER: std::time::Duration = std::time::Duration::from_secs(5);

/// Warn (target `arneb::runtime`) when a task on the execution runtime
/// wakes [`STALL_PROBE_WARN_AFTER`] or more after its timer was due: every
/// execution thread was held that long (an operator that did not yield,
/// blocking IO, or the process being stopped). Any free thread runs the
/// probe, so it sees a stall of the whole runtime, not one thread's.
/// Before #512 a stall like that could fail an exchange through its
/// connection's keep-alive; it no longer can, but such a stall still
/// delays every query on the node.
fn spawn_execution_stall_probe() {
    tokio::spawn(async {
        loop {
            let started = std::time::Instant::now();
            tokio::time::sleep(STALL_PROBE_TICK).await;
            let late = started.elapsed().saturating_sub(STALL_PROBE_TICK);
            if late >= STALL_PROBE_WARN_AFTER {
                tracing::warn!(
                    target: "arneb::runtime",
                    late_ms = late.as_millis() as u64,
                    "execution runtime stalled: a 1 s timer fired late"
                );
            }
        }
    });
}

async fn run(
    control: tokio::runtime::Handle,
    role: String,
    args: ServerArgs,
    legacy: bool,
) -> Result<()> {
    // 2. Load config (file + env overrides)
    let mut config =
        AppConfig::load(args.config.as_deref()).context("failed to load configuration")?;
    let reseed_state = args.reseed_state;
    let args_config_path = args.config.clone();

    // 3. Apply CLI overrides
    if let Some(bind) = args.bind {
        config.server.bind_address = bind;
    }
    if let Some(port) = args.port {
        config.server.port = port;
    }
    config.cluster.role = role;
    if let Some(port) = args.trino_port {
        config.trino.port = port;
    }
    if args.no_trino {
        config.trino.enabled = false;
    }
    let role = ServerRole::parse(&config.cluster.role).context("invalid server role")?;

    // 4. Initialize tracing. `--profile` appends an `arneb::profile=info`
    // directive after the base filter (defaults to `RUST_LOG`, else
    // global `info`) so the flag works regardless of how the user
    // configured the rest of the filter; `rmcp=warn` is appended the same
    // way (see `log_filter_directives`).
    let rust_log = std::env::var(tracing_subscriber::EnvFilter::DEFAULT_ENV).ok();
    let env_filter = tracing_subscriber::EnvFilter::new(log_filter_directives(
        rust_log.as_deref(),
        args.profile,
    ));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();
    init_sort_mode();
    spawn_execution_stall_probe();
    if legacy {
        tracing::warn!(
            target: "arneb::config",
            "starting the server without a subcommand is deprecated: use `arneb serve \
             [--role coordinator]` or `arneb worker` (same options)"
        );
    }
    // Config checks that can refuse the start run before the state store
    // below is written, so a refused start leaves the state untouched.
    // `arneb config check` runs the same checks.
    let Preflight {
        config_auth,
        verifiers,
        cluster_security,
        heartbeat,
        drain_timeout_secs,
        query_retry,
        include_coordinator,
        server_tls,
        flight_sql_port,
        web_host,
        web_reason,
        file_tables,
    } = preflight(&config, role)?;
    if matches!(config_auth, arneb_protocol::AuthMethod::ScramSha256(_)) {
        // Fail startup, not the first unknown-user login, if the RNG is broken.
        arneb_protocol::init_decoy_secret().context("cannot create the decoy secret for [auth]")?;
    }
    let has_cluster_secret = cluster_security.secret.is_some();
    let serves_clients = matches!(role, ServerRole::Coordinator | ServerRole::Standalone);
    let trino_enabled = config.trino.enabled && serves_clients;
    // Password auth on a coordinator/standalone: users live in the state
    // store; config-seeded users follow the config file on every start
    // (a changed hash or a removed user revokes tokens). The same store
    // serves pgwire, Trino and the Web API.
    let (state_store, prepared) =
        if matches!(role, ServerRole::Coordinator | ServerRole::Standalone)
            && matches!(config_auth, arneb_protocol::AuthMethod::ScramSha256(_))
        {
            let store = arneb_state::StateStore::open(config.state.path.as_deref())
                .context("cannot open the state store ([state] path / ARNEB_STATE_PATH)")?;
            let (report, prepared) = prepare_state_store(
                &store,
                &config,
                &verifiers,
                &role,
                has_cluster_secret,
                reseed_state,
            )?;
            tracing::info!(
                target: "arneb::config",
                state_path = %store
                    .path()
                    .map_or_else(|| "in-memory".to_owned(), |p| p.display().to_string()),
                persistent = store.is_persistent(),
                users = arneb_protocol::CredentialSource::user_count(&store),
                first_start = report.first_start,
                added = ?report.added,
                updated = ?report.updated,
                removed = ?report.removed,
                adopted = ?report.adopted,
                conflicts = ?report.conflicts,
                revoked_tokens = report.revoked_tokens,
                reseed = reseed_state,
                "state store effective settings ([state] path / ARNEB_STATE_PATH / --reseed-state)"
            );
            if !store.is_persistent() {
                tracing::warn!(
                    target: "arneb::config",
                    "no [state] path: API tokens, worker cordons, admission limits and the audit \
                     log are lost on restart"
                );
            }
            (Some(Arc::new(store)), Some(prepared))
        } else {
            if reseed_state {
                tracing::info!(
                    target: "arneb::config",
                    "--reseed-state ignored: it only applies with [auth] type = \"password\" \
                     on a coordinator or standalone server"
                );
            }
            // No state store: the config's catalogs are what is served.
            check_catalog_exposure(
                &role,
                has_cluster_secret,
                &config.storage,
                &config.catalogs,
                false,
                config.cluster.rpc_port,
            )?;
            (None, None)
        };
    // 5. Create catalog manager + connector registry. The default catalog
    // and schema come from the catalogs this node will serve (the state
    // store's under password auth), so they never name a catalog that is
    // not defined (see `default_catalog_and_schema`).
    let served_specs = match role {
        // Workers ignore [[catalogs]] and resolve with the coordinator's
        // pushed defaults (Ruling R12).
        ServerRole::Worker => Vec::new(),
        _ => match &prepared {
            Some(p) => p.served.clone(),
            None => config.catalogs.clone(),
        },
    };
    let (default_catalog, default_schema) =
        default_catalog_and_schema(&config.catalogs, &served_specs, !config.tables.is_empty());
    tracing::info!(
        target: "arneb::config",
        default_catalog = %default_catalog,
        default_schema = %default_schema,
        "default catalog and schema (the first [[catalogs]] entry if served, else the \
         first served catalog by name, else file or memory)"
    );
    // Read (and log on `arneb::config`) these switches now, next
    // to the other effective values, rather than at the first connection.
    let _ = arneb_rpc::flight_io_threads();
    let _ = arneb_connectors::storage::storage_io_threads();
    let _ = arneb_connectors::storage::storage_max_reads();
    let _ = arneb_planner::default_max_recursion_depth();
    // 5.1. Files read directly in SQL. Every node registers the connector
    // that reads them, so workers can scan what the coordinator planned;
    // only a coordinator or standalone node with `[files] enabled` lets
    // queries name files.
    let files_storage = Arc::new(StorageRegistry::with_config(
        config.storage.to_cloud_config(),
    ));
    let delta_tables = Arc::new(arneb_delta::DeltaTables::new(files_storage.clone()));
    let files_enabled = config.files.enabled && !matches!(role, ServerRole::Worker);
    let mut catalog_manager = CatalogManager::new(default_catalog, default_schema);
    if files_enabled {
        catalog_manager = catalog_manager
            .with_file_resolver(
                Arc::new(arneb_delta::DeltaFilesResolver::new(
                    Arc::new(arneb_connectors::files::FilesResolver::new(Arc::clone(
                        &files_storage,
                    ))),
                    delta_tables.clone(),
                )),
                config.files.users.clone(),
            )
            .with_file_writes(config.files.writes);
    }
    tracing::info!(
        target: "arneb::config",
        files_enabled,
        files_writes = files_enabled && config.files.writes,
        files_users = ?config.files.users,
        "reading files directly in SQL ([files] enabled / ARNEB_FILES_ENABLED; \
         coordinator and standalone only)"
    );

    // Register memory catalog (empty)
    let mem_schema = Arc::new(MemorySchema::new());
    let mem_catalog = Arc::new(MemoryCatalog::new());
    mem_catalog.register_schema("default", mem_schema);
    let mem_factory = MemoryConnectorFactory::new(mem_catalog.clone(), "default");
    catalog_manager.register_catalog("memory", mem_catalog);

    let connector_registry = ConnectorRegistry::new();
    connector_registry.register("memory", Arc::new(mem_factory));
    connector_registry.register(
        arneb_connectors::files::FILES_CATALOG,
        Arc::new(arneb_connectors::files::FilesConnectorFactory::new(
            files_storage,
        )),
    );
    connector_registry.register(
        arneb_delta::DELTA_CATALOG,
        Arc::new(arneb_delta::DeltaConnectorFactory::new(delta_tables)),
    );

    // 6. Register file tables from config
    let global_cloud_config = config.storage.to_cloud_config();
    let file_storage_registry = Arc::new(StorageRegistry::with_config(global_cloud_config.clone()));
    let table_count = config.tables.len();
    if !config.tables.is_empty() {
        let file_factory = Arc::new(FileConnectorFactory::new(file_storage_registry.clone()));

        for (table, format, schema) in file_tables {
            let registered = match format {
                TableFormat::File(format) => {
                    file_factory
                        .register_table(&table.name, &table.path, format, schema)
                        .await
                }
                TableFormat::Delta | TableFormat::Hudi => {
                    register_format_table(&file_factory, &file_storage_registry, table, format)
                }
            };
            if let Err(e) = registered {
                tracing::warn!(
                    table = %table.name,
                    path = %table.path,
                    error = %e,
                    "failed to register table, skipping"
                );
            }
        }

        let file_schema = Arc::new(FileSchema::new(file_factory.clone()));
        let file_catalog = Arc::new(FileCatalog::new("default", file_schema));
        catalog_manager.register_catalog("file", file_catalog);
        connector_registry.register("file", file_factory);
    }

    // 7. Create protocol server
    let listen_addr = format!("{}:{}", config.server.bind_address, config.server.port);
    let protocol_config = ProtocolConfig {
        bind_address: listen_addr.clone(),
    };

    let catalog_manager = Arc::new(catalog_manager);
    let connector_registry = Arc::new(connector_registry);

    // 6.5. External catalogs (Hive, with Iceberg tables in the same
    // metastore redirected to the Iceberg reader, and PostgreSQL), kept live
    // so they can change at runtime. The coordinator and standalone build
    // them once the state store is open (runtime-config Rulings R2, R4).
    // Workers ignore their own [[catalogs]]: they start empty at generation
    // 0 and take the coordinator's set over Flight (D8). An unreachable
    // catalog is skipped with a WARN; the server keeps serving.
    // Ruling R12: a worker builds the coordinator's effective specs (its
    // global [storage] already merged in), so it merges over no storage of
    // its own.
    let catalog_storage = match role {
        ServerRole::Worker => config::StorageConfig::default(),
        _ => config.storage.clone(),
    };
    let live_catalogs = catalogs::LiveCatalogs::new(
        catalog_manager.clone(),
        connector_registry.clone(),
        catalog_storage,
    );
    if matches!(role, ServerRole::Worker) {
        start_worker_catalogs(&live_catalogs, &config.catalogs);
    } else {
        // Ruling R6: a fresh epoch per start, so workers replace their set
        // after a coordinator restart even when its generation went back.
        live_catalogs.set_epoch(coordinator_epoch());
    }

    // 8. Set up Flight RPC server + heartbeat handling
    match role {
        ServerRole::Coordinator => tracing::info!(
            target: "arneb::config",
            heartbeat_timeout_secs = heartbeat.timeout_secs,
            "worker heartbeat timeout effective value ([cluster] heartbeat_timeout_secs / ARNEB_HEARTBEAT_TIMEOUT_SECS)"
        ),
        ServerRole::Worker => {
            tracing::info!(
                target: "arneb::config",
                heartbeat_interval_secs = heartbeat.interval_secs,
                "heartbeat interval effective value ([cluster] heartbeat_interval_secs / ARNEB_HEARTBEAT_INTERVAL_SECS)"
            );
            tracing::info!(
                target: "arneb::config",
                drain_timeout_secs,
                "drain timeout effective value ([cluster] drain_timeout_secs / ARNEB_DRAIN_TIMEOUT_SECS)"
            );
        }
        ServerRole::Standalone => {}
    }
    let node_registry = arneb_scheduler::NodeRegistry::new(heartbeat.timeout_secs);
    let rpc_addr = format!("{}:{}", config.server.bind_address, config.cluster.rpc_port);

    // Cluster RPC security ([cluster] secret / [cluster.tls] / ARNEB_CLUSTER_*):
    // installed once, before any Flight connection, for every outbound call
    // and for this node's Flight server.
    tracing::info!(
        target: "arneb::config",
        cluster_auth = if cluster_security.secret.is_some() { "secret" } else { "off" },
        cluster_tls = if cluster_security.tls.is_some() { "on" } else { "off" },
        "cluster RPC security effective mode ([cluster] secret / [cluster.tls] / ARNEB_CLUSTER_*)"
    );
    if cluster_security.secret.is_some()
        && cluster_security.tls.is_none()
        && !config::is_loopback_host(&config.server.bind_address)
    {
        tracing::warn!(
            target: "arneb::config",
            bind_address = %config.server.bind_address,
            "[cluster] secret is set without [cluster.tls]: the secret and all exchange data \
             cross the network unencrypted"
        );
    }
    arneb_rpc::install_cluster_security(cluster_security);
    if matches!(role, ServerRole::Coordinator) {
        // #245: a silent worker is probed before its queries fail.
        liveness::start(node_registry.clone());
    }
    let query_tracker = Arc::new(arneb_scheduler::QueryTracker::with_history_limit(
        config.observability.query_history_size,
    ));
    // A1.3 (2026-05-27): per-query dynamic-filter service registry,
    // shared between QueryCoordinator (registers on execute) and the
    // FlightState `df_report_callback` (routes worker reports in).
    let df_registry = arneb_scheduler::DynamicFilterServiceRegistry::new();
    // #279: workers report task failures here so the coordinator fails the
    // query at once instead of when a consumer next reads the failed task.
    let task_failures = coordinator::TaskFailures::default();

    // Where and as whom a worker heartbeats; built here so the task
    // manager's catalog puller shares the worker id and coordinator.
    let heartbeat_target = match role {
        ServerRole::Worker => HeartbeatTarget::from_config(&config, &rpc_addr),
        _ => None,
    };
    // runtime-config D8: the heartbeat loop, the task manager and the
    // push handler pull the coordinator's catalogs through one
    // single-flight puller. None off workers (standalone has no workers).
    let catalog_puller = heartbeat_target.as_ref().map(|target| {
        catalogs::CatalogPuller::from_coordinator(
            target.coordinator_address.clone(),
            live_catalogs.clone(),
        )
    });
    let mut flight_state = match role {
        ServerRole::Coordinator | ServerRole::Standalone => {
            // Coordinator receives heartbeats from workers. The reply names
            // the live catalog generation; a worker holding another one pulls
            // the set with `get_catalogs` (runtime-config D8).
            let registry = node_registry.clone();
            let live = live_catalogs.clone();
            // Standalone serves no `get_catalogs`, so it names no generation.
            let serves_catalogs = matches!(role, ServerRole::Coordinator);
            let mut state = arneb_rpc::FlightState::with_heartbeat_callback(std::sync::Arc::new(
                move |msg: arneb_rpc::HeartbeatMessage| {
                    if msg.state == arneb_rpc::WorkerState::Stopped {
                        registry.deregister(&msg.worker_id);
                        return Ok(arneb_rpc::HeartbeatReply::default());
                    }
                    registry.admit(
                        msg.worker_id,
                        msg.flight_address,
                        msg.max_splits,
                        &msg.version,
                        msg.state == arneb_rpc::WorkerState::Draining,
                    )?;
                    Ok(if serves_catalogs {
                        arneb_rpc::HeartbeatReply {
                            catalog_generation: Some(live.generation()),
                            catalog_epoch: Some(live.epoch()),
                        }
                    } else {
                        arneb_rpc::HeartbeatReply::default()
                    })
                },
            ));
            // Only a coordinator has workers to serve its catalogs to; the
            // set carries raw secrets, so standalone does not expose it.
            if matches!(role, ServerRole::Coordinator) {
                let live = live_catalogs.clone();
                state.set_catalog_source(Arc::new(move || live.snapshot()));
                let failures = task_failures.clone();
                state.set_task_failure_callback(Arc::new(move |report| failures.report(report)));
            }
            // A1.3: route worker DF reports into the per-query
            // `DynamicFilterService`. The callback is sync (`Fn`),
            // so spawn the async `report_partition` call. Errors are
            // logged + dropped — a stale report after the query
            // already finished is benign (caller bug at producer side).
            let df_registry_for_cb = df_registry.clone();
            state.set_df_report_callback(std::sync::Arc::new(
                move |req: arneb_rpc::ReportDynamicFilterRequest| {
                    tracing::debug!(
                        target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                        "coord flight received_report query_id={} task_id={} partition_idx={} df_id={} domain={}",
                        req.query_id,
                        req.task_id,
                        req.partition_idx,
                        req.df_id,
                        req.domain.summary()
                    );
                    let registry = df_registry_for_cb.clone();
                    tokio::spawn(async move {
                        if let Err(e) = registry
                            .report_partition(
                                req.query_id,
                                req.df_id,
                                req.partition_idx,
                                req.domain,
                            )
                            .await
                        {
                            tracing::warn!(
                                query_id = %req.query_id,
                                df_id = %req.df_id,
                                error = %e,
                                "dropped dynamic filter report"
                            );
                        }
                    });
                },
            ));
            state
        }
        ServerRole::Worker => {
            // Workers don't receive heartbeats, just serve data.
            // A1.3: the `df_notify_callback` is set later after the
            // TaskManager is built (TaskManager owns the per-task
            // collector map).
            let mut state = arneb_rpc::FlightState::new();
            // runtime-config D8: apply a catalog set the coordinator pushes.
            let live = live_catalogs.clone();
            let puller = catalog_puller.clone();
            state.set_catalog_sync_callback(Arc::new(move |set: arneb_rpc::CatalogSet| {
                let (live, puller) = (live.clone(), puller.clone());
                Box::pin(async move { apply_pushed_catalogs(&live, puller.as_ref(), set).await })
            }));
            state
        }
    };

    // 8.4. Resolve the spillable-operator memory budget. Order of
    // precedence inside `MemoryConfig::resolve_budget`:
    //   1. explicit `[memory] spill_budget_bytes = N`
    //   2. cgroup v2 / v1 limit × `cgroup_ratio`
    //   3. unbounded (no enforcement)
    // Wired into ProtocolServer (handles standalone + coordinator
    // root-plan execution) and TaskManager (worker tasks).
    let (budget, budget_source) = config.memory.resolve_budget();
    // D4 (exec-memory-accounting): a bounded pool's OOM error names the top
    // consumers — the fastest way to see the SF30 memory hog. No effect on
    // the success path. (Unbounded never OOMs, so it is left unwrapped.)
    let global_pool = arneb_engine::node_memory_pool(budget);
    // admission-control D1: `query_max_memory_per_node` is enforced per
    // query. The node pool stays shared; each query gets its own
    // `QueryMemoryPool` over it — per statement on the coordinator /
    // standalone (`ProtocolServer`, `TrinoServer`) and per query id on a
    // worker (`TaskManager`). A query over its limit fails with
    // `ResourceExhausted` without starving the other queries on the node.
    let query_cap_resolved = config.memory.resolve_query_cap();
    let query_memory_limit = query_cap_resolved.map(|b| b as usize);
    let memory_pool: Arc<dyn MemoryPool> = if memory_profile::mem_profile_enabled() {
        let pool = Arc::new(memory_profile::MemoryProfilePool::new(global_pool));
        pool.start_resident_sampler(std::time::Duration::from_millis(50));
        pool
    } else {
        global_pool
    };
    match (budget, query_cap_resolved) {
        (Some(bytes), Some(qcap)) => tracing::info!(
            spill_budget_bytes = bytes,
            spill_budget_source = budget_source,
            query_max_memory_per_node = qcap,
            "memory pool installed (per-query limit on top of the node spill budget)"
        ),
        (Some(bytes), None) => tracing::info!(
            spill_budget_bytes = bytes,
            spill_budget_source = budget_source,
            "memory pool installed (global spill budget only; no per-query cap)"
        ),
        (None, Some(qcap)) => tracing::info!(
            query_max_memory_per_node = qcap,
            "memory pool installed (per-query limit only; no node spill budget)"
        ),
        (None, None) => tracing::info!(
            spill_budget_source = budget_source,
            "memory pool unbounded — spillable operators will not enforce a budget"
        ),
    }

    // 8.5. Set up distributed execution components
    // Coordinator: create QueryCoordinator and wire into protocol server
    // Worker: create TaskManager and register task callback
    let distributed_executor: Option<Arc<dyn arneb_protocol::DistributedExecutor>> = match role {
        ServerRole::Coordinator => {
            let retry = query_retry;
            tracing::info!(
                target: "arneb::config",
                retry_policy = if retry.is_some() { "query" } else { "none" },
                query_retry_attempts = retry.map(|r| r.max_retries),
                "query retry effective value ([cluster] retry_policy / ARNEB_RETRY_POLICY, query_retry_attempts / ARNEB_QUERY_RETRY_ATTEMPTS)"
            );
            tracing::info!(
                target: "arneb::config",
                include_coordinator,
                "root-stage placement effective value ([cluster] include_coordinator / ARNEB_INCLUDE_COORDINATOR)"
            );
            let coord =
                coordinator::QueryCoordinator::new(node_registry.clone(), df_registry.clone())
                    .with_retry(retry)
                    .with_task_failures(task_failures.clone())
                    .with_include_coordinator(include_coordinator);
            Some(Arc::new(coord))
        }
        _ => None,
    };

    let mut worker_tasks: Option<task_manager::TaskManager> = None;
    if matches!(role, ServerRole::Worker) {
        // Phase A (2026-05-23): the count-based `[memory]
        // task_concurrency` field is deprecated. The semaphore it
        // configured held a permit across the entire task body, which
        // deadlocked downstream stream back-pressure. Field is still
        // deserialised (so existing configs don't break), but it has no
        // effect — warn loudly when set to a non-default value so
        // operators notice the schema change.
        if config.memory.task_concurrency != config::default_task_concurrency() {
            tracing::warn!(
                configured_task_concurrency = config.memory.task_concurrency,
                "[memory] task_concurrency is DEPRECATED (Phase A, 2026-05-23) \
                 and has no effect — the per-worker admission semaphore was \
                 removed. Worker concurrency is now bounded by tokio worker \
                 threads + MemoryPool + the optional RSS probe. Remove this \
                 field from your config to silence this warning.",
            );
        }
        // Phase 3b.6b: optional RSS probe + admission threshold.
        let memory_probe = config
            .memory
            .task_admission_threshold_bytes
            .map(|threshold| {
                let probe = Arc::new(memory_probe::MemoryProbe::new(threshold));
                memory_probe::spawn_probe_task(
                    Arc::clone(&probe),
                    std::time::Duration::from_millis(100),
                );
                tracing::info!(
                    rss_admission_threshold_bytes = threshold,
                    "RSS-based admission probe installed (polls jemalloc stats.resident every 100ms)"
                );
                probe
            });
        tracing::info!(
            rss_probe_enabled = memory_probe.is_some(),
            "task admission gate installed (RSS probe only; concurrency semaphore removed in Phase A)"
        );
        // A1.5 (2026-05-27): coord address for the worker's
        // `FlightDynamicFilterPublisher`. We mirror the heartbeat
        // address normalisation (add `http://` when the config omits
        // it) so the publisher and heartbeats use the same wire form.
        let coord_address_for_publisher = config
            .cluster
            .coordinator_address
            .as_ref()
            .map(|addr| coordinator::flight_address(addr));
        let tm = task_manager::TaskManager::with_admission_gate(
            flight_state.clone(),
            catalog_manager.clone(),
            connector_registry.clone(),
            Arc::clone(&memory_pool),
            memory_probe,
            coord_address_for_publisher,
        )
        .with_query_memory_limit(query_memory_limit);
        let tm = match (&catalog_puller, &heartbeat_target) {
            (Some(puller), Some(target)) => {
                tm.with_catalog_puller(puller.clone(), target.message.worker_id.clone())
            }
            _ => tm,
        };
        let tm_for_task = tm.clone();
        flight_state.set_task_callback(Arc::new(move |descriptor| {
            tm_for_task.handle_task(descriptor);
        }));
        let tm_for_status = tm.clone();
        flight_state.set_task_status_callback(Arc::new(move |task_id| {
            tm_for_status.task_status_as_response(task_id)
        }));
        // admission-control D4: the coordinator's cancel guard stops a
        // query's tasks here when the query ends early anywhere.
        let tm_for_cancel = tm.clone();
        flight_state.set_cancel_query_callback(Arc::new(move |query_id| {
            tm_for_cancel.cancel_query(query_id)
        }));
        // worker-graceful-drain: a finished query is released at once
        // instead of waiting for the per-task cleanup polls.
        let tm_for_release = tm.clone();
        flight_state.set_release_query_callback(Arc::new(move |query_id| {
            tm_for_release.release_query(query_id)
        }));
        worker_tasks = Some(tm.clone());
        // A1.3 (2026-05-27): route coord-pushed Domains into the
        // per-task `DynamicFilterCollector` (populated at handle_task
        // time). Sync callback wraps an async spawn — the notify
        // path is fire-and-forget; the collector update happens off
        // the Flight handler thread. A `false` route_notify return
        // means no matching task (cleaned up, never started, or
        // stale push); log + drop.
        let tm_for_notify = tm.clone();
        flight_state.set_df_notify_callback(Arc::new(
            move |req: arneb_rpc::NotifyDynamicFilterRequest| {
                tracing::debug!(
                    target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                    "worker flight received_notify query_id={} task_id={} df_id={} domain={}",
                    req.query_id,
                    req.task_id,
                    req.df_id,
                    req.domain.summary()
                );
                let tm = tm_for_notify.clone();
                tokio::spawn(async move {
                    let routed = tm
                        .route_notify(req.query_id, req.task_id, req.df_id, req.domain)
                        .await;
                    if !routed {
                        tracing::debug!(
                            query_id = %req.query_id,
                            task_id = %req.task_id,
                            df_id = %req.df_id,
                            "dropped dynamic filter notify (no live task)"
                        );
                    }
                });
            },
        ));
    }

    // manage-api D8: stored cordons apply before the Flight server below
    // accepts heartbeats, so a cordoned worker never gets a query on rejoin.
    if let Some(store) = &state_store {
        let count = web::restore_worker_cordons(store, &node_registry);
        tracing::info!(target: "arneb::config", count, "restored worker cordons");
    }
    // runtime-config D1, R4: under password auth the coordinator or
    // standalone server seeds the state store from [[catalogs]] once and
    // serves the stored definitions from then on; without a state store it
    // serves the config's.
    if matches!(role, ServerRole::Coordinator | ServerRole::Standalone) {
        load_catalogs(
            state_store.as_deref(),
            &live_catalogs,
            &config.catalogs,
            // `prepare_state_store` already applied --reseed-state.
            false,
        )
        .await?;
    }
    // Before the Flight server starts: without a [cluster] secret,
    // get_catalogs and sync_catalogs are open to any peer.
    if matches!(role, ServerRole::Coordinator) && !has_cluster_secret {
        // The startup check already refused served secrets; from now on the
        // catalog API and the re-seed refuse a spec that would add one.
        live_catalogs.set_unauthenticated_flight(true);
    }
    let auth_method = match &state_store {
        Some(store) => arneb_protocol::AuthMethod::ScramSha256(store.clone()),
        None => config_auth,
    };
    // runtime-config D1: under password auth the rules file seeds the state
    // store once and the stored copy wins; the handle is shared by every
    // protocol and the Web API, so a runtime change applies everywhere.
    let (access_rules, rules_source, rules_seed) =
        if matches!(role, ServerRole::Coordinator | ServerRole::Standalone) {
            // `prepare_state_store` already applied --reseed-state.
            let resolved = config::resolve_access_rules(
                &config.access_control,
                state_store.as_deref(),
                false,
                prepared.map(|p| p.rules_file),
            )
            .context("invalid [access_control] configuration")?;
            (resolved.handle, resolved.source, resolved.seed)
        } else {
            (arneb_catalog::RulesHandle::default(), "config", None)
        };
    if let Some(rules) = access_rules.current() {
        let [catalogs, schemas, tables, queries, system_information] = rules
            .section_sizes()
            .map(|n| n.map_or_else(|| "absent (allow all)".to_owned(), |n| n.to_string()));
        let rules_file = config
            .access_control
            .rules_file
            .as_ref()
            .map_or_else(|| "unset".to_owned(), |p| p.display().to_string());
        tracing::info!(
            target: "arneb::config",
            rules_file = %rules_file,
            source = rules_source,
            seed = ?rules_seed,
            catalogs = %catalogs,
            schemas = %schemas,
            tables = %tables,
            queries = %queries,
            system_information = %system_information,
            "access control rules loaded"
        );
        if matches!(auth_method, arneb_protocol::AuthMethod::None) {
            tracing::warn!(
                target: "arneb::config",
                "access control rules are set but [auth] type = \"none\": user names are \
                 not verified, so any client can claim any user"
            );
        }
    }
    if !matches!(role, ServerRole::Worker) {
        let users = match &auth_method {
            arneb_protocol::AuthMethod::ScramSha256(creds) => creds.user_count(),
            arneb_protocol::AuthMethod::None => 0,
        };
        tracing::info!(
            target: "arneb::config",
            auth = auth_method.name(),
            users,
            "pgwire authentication effective mode"
        );
    }

    if !matches!(role, ServerRole::Worker) {
        match &config.tls.settings {
            Some(t) => tracing::info!(
                target: "arneb::config",
                tls_pgwire = t.pgwire.name(),
                tls_cert_path = %t.cert_path.display(),
                "client TLS effective mode ([tls] / ARNEB_TLS_*)"
            ),
            None => tracing::info!(
                target: "arneb::config",
                tls = "off",
                "client TLS effective mode ([tls] / ARNEB_TLS_*)"
            ),
        }
    }
    let pgwire_tls = server_tls
        .as_ref()
        .zip(config.tls.settings.as_ref())
        .map(|(tls, t)| PgwireTls {
            acceptor: tls.pgwire_acceptor(),
            mode: t.pgwire,
        });

    let password_users = match &auth_method {
        arneb_protocol::AuthMethod::ScramSha256(creds) => Some(Arc::clone(creds)),
        arneb_protocol::AuthMethod::None => None,
    };
    // Web, Trino and Flight SQL share a PBKDF2 limiter and success cache.
    // Each listener has its own wait queue.
    let basic_auth = password_users
        .clone()
        .filter(|_| serves_clients)
        .map(arneb_protocol::BasicAuthenticator::new)
        .transpose()
        .context("HTTP Basic authentication")?;
    // The audit log (manage-api D6): `<state file name>.audit.jsonl` next to
    // the state file, in memory without one, and an empty in-memory log under `none`
    // (nothing is audited there).
    let audit_path = state_store
        .as_ref()
        .and_then(|s| s.path())
        .map(arneb_state::AuditLog::sibling_of);
    let audit_log = Arc::new(
        arneb_state::AuditLog::open(audit_path.as_deref(), config.audit.settings()).context(
            "cannot open the audit log (<state file name>.audit.jsonl next to [state] path)",
        )?,
    );
    // Kept for the shutdown flush; the web state takes `audit_log`.
    let audit_for_shutdown = Arc::clone(&audit_log);
    if matches!(role, ServerRole::Coordinator | ServerRole::Standalone) {
        // Retries an unwritable log in the background, so a completion whose
        // write failed reaches the file once the disk recovers.
        web::spawn_audit_retry(Arc::clone(&audit_log), web::AUDIT_RETRY_INTERVAL);
        tracing::info!(
            target: "arneb::config",
            path = %audit_path
                .as_ref()
                .map_or_else(|| "in-memory".to_owned(), |p| p.display().to_string()),
            max_entries = config.audit.max_entries,
            retention_days = config.audit.retention_days,
            loaded = audit_log.len(),
            "audit effective settings ([audit] / ARNEB_AUDIT_*)"
        );
        if let Some(legacy) = state_store
            .as_ref()
            .and_then(|s| s.path())
            .and_then(arneb_state::AuditLog::legacy_sibling_of)
        {
            tracing::warn!(
                target: "arneb::audit",
                legacy = %legacy.display(),
                path = %audit_path.as_ref().map_or_else(String::new, |p| p.display().to_string()),
                "an audit log under the earlier name exists and is not read: its entries do \
                 not appear in GET /api/v2/audit; keep or archive it (it is not migrated)"
            );
        }
        if state_store.as_ref().is_some_and(|s| !s.is_persistent()) {
            tracing::warn!(
                target: "arneb::config",
                "the audit log is kept in memory (no [state] path): its entries are lost on \
                 restart"
            );
        }
    }
    let state_for_web = state_store.clone();
    let credentials_for_web: Option<Arc<dyn arneb_protocol::CredentialSource>> =
        state_store.clone().map(|s| s as _);

    // Privilege layers (manage-api D1). Admin users are only meaningful
    // under password auth; say so rather than silently ignoring them.
    if !matches!(role, ServerRole::Worker) {
        let admins = &config.access_control.admin_users;
        tracing::info!(
            target: "arneb::config",
            admin_users = %if admins.is_empty() { "none".to_owned() } else { admins.join(",") },
            auth = if password_users.is_some() { "password" } else { "none" },
            "manage privileges effective settings ([access_control] admin_users / ARNEB_ADMIN_USERS)"
        );
        match &credentials_for_web {
            None if !admins.is_empty() => tracing::warn!(
                target: "arneb::config",
                "[access_control] admin_users is set but [auth] type = \"none\": manage \
                 actions need an authenticated user, so it has no effect"
            ),
            Some(creds) => {
                let unknown: Vec<&str> = admins
                    .iter()
                    .filter(|u| creds.scram_verifiers(u).is_empty())
                    .map(String::as_str)
                    .collect();
                if !unknown.is_empty() {
                    tracing::warn!(
                        target: "arneb::config",
                        "[access_control] admin_users names users that are not in the state \
                         store: {}",
                        unknown.join(", ")
                    );
                }
            }
            None => {}
        }
    }
    let authorizer = web::privilege::Authorizer::new(
        access_rules.clone(),
        config.access_control.admin_users.clone(),
        password_users.is_some(),
    );

    // admission-control D5/D8: one controller for the process, shared by
    // pgwire, the Trino listener, the agent API and the Web UI. Workers have
    // none; their admission stays the RSS probe, and this cap bounds what
    // reaches them. manage-api D9: the controller is built whenever SQL is
    // served, also for `max_running_queries = 0` (unlimited), so the limits
    // can change at runtime; a value stored in the state store wins over
    // the config seed.
    let serves_sql = matches!(role, ServerRole::Coordinator | ServerRole::Standalone);
    // `[oauth]` resolved once; workers ignore it.
    let oauth_settings = if serves_sql && config.oauth.enabled() {
        Some(
            oauth::OAuthSettings::try_from(&config.oauth)
                .context("invalid [oauth] configuration")?,
        )
    } else {
        None
    };
    let admission_config = &config.admission;
    let resolved_admission = config::resolve_admission_limits(
        admission_config,
        state_store.as_ref().and_then(|s| s.admission_limits()),
    );
    let admission = serves_sql.then(|| {
        arneb_scheduler::AdmissionController::new(
            resolved_admission.limits.max_running_queries,
            resolved_admission.limits.max_queued_queries,
        )
    });
    if let Some(controller) = &admission {
        controller.spawn_snapshot_logger(std::time::Duration::from_secs(10));
    }
    if serves_sql {
        for (knob, from_config, from_state) in &resolved_admission.diverging {
            tracing::warn!(
                target: "arneb::config",
                "[admission] {knob} / ARNEB_{} = {from_config} is overridden by the runtime \
                 value {from_state} in the state store (DELETE /api/v2/admission returns to \
                 the config, as does a re-seed: POST /api/v2/state/reseed?dry_run=true \
                 previews it)",
                knob.to_ascii_uppercase()
            );
        }
        tracing::info!(
            target: "arneb::config",
            max_running_queries = resolved_admission.limits.max_running_queries,
            max_queued_queries = resolved_admission.limits.max_queued_queries,
            admission_source = resolved_admission.source,
            statement_timeout = %arneb_common::duration::format_pg_time_limit(
                admission_config.statement_timeout
            ),
            query_max_memory_per_node = %query_memory_limit
                .map_or_else(|| "off".to_owned(), |b| b.to_string()),
            "admission effective settings ([admission] / ARNEB_MAX_RUNNING_QUERIES / \
             ARNEB_MAX_QUEUED_QUERIES / ARNEB_STATEMENT_TIMEOUT / ARNEB_QUERY_MAX_MEMORY_BYTES)"
        );
        let agent_limits = config.agent_api.limits();
        if let Some(configured) = config.agent_api.user_share_raised_from {
            tracing::warn!(
                target: "arneb::config",
                configured,
                effective = agent_limits.max_user_retained_bytes,
                "[agent_api] max_user_retained_bytes (ARNEB_AGENT_MAX_USER_RETAINED_BYTES) \
                 is below max_retained_bytes; raised to it so a user can retain one full \
                 statement"
            );
        }
        tracing::info!(
            target: "arneb::config",
            default_max_rows = agent_limits.default_max_rows,
            max_rows = agent_limits.max_rows,
            default_page_bytes = agent_limits.default_page_bytes,
            max_page_bytes = agent_limits.max_page_bytes,
            max_cell_bytes = agent_limits.max_cell_bytes,
            max_retained_bytes = agent_limits.max_retained_bytes,
            max_user_retained_bytes = agent_limits.max_user_retained_bytes,
            max_total_retained_bytes = agent_limits.max_total_retained_bytes,
            max_wait_ms = config.agent_api.max_wait_ms,
            idle_timeout_secs = config.agent_api.idle_timeout_secs,
            max_scan_bytes = %agent_limits
                .max_scan_bytes
                .map_or_else(|| "off".to_owned(), |b| b.to_string()),
            read_only = agent_limits.read_only,
            audit_statements = agent_limits.audit_statements.as_str(),
            "agent_api effective settings ([agent_api] / ARNEB_AGENT_*)"

        );
        tracing::info!(
            target: "arneb::config",
            enabled = config.mcp.enabled,
            allowed_hosts = %{
                let hosts = web::mcp::resolve_allowed_hosts(
                    &web::mcp::McpSettings::from(&config.mcp),
                    password_users.is_some(),
                );
                if hosts.is_empty() { "any".to_owned() } else { hosts.join(",") }
            },
            allowed_origins = %{
                let origins = web::mcp::resolve_allowed_origins(
                    &web::mcp::McpSettings::from(&config.mcp),
                );
                if origins.is_empty() { "none".to_owned() } else { origins.join(",") }
            },
            default_page_bytes = config.mcp.default_page_bytes,
            oauth = if config.oauth.enabled() { "enabled" } else { "disabled" },
            "mcp effective settings ([mcp] / ARNEB_MCP_*)"
        );
        if let Some(o) = &oauth_settings {
            tracing::info!(
                target: "arneb::config",
                oauth = "enabled",
                issuer = %o.issuer,
                resource = %o.resource,
                audience = %o.audience,
                user_claim = %o.user_claim,
                jwks = %o.jwks_uri.as_deref().unwrap_or("discovered"),
                required_scopes = %o.required_scopes.join(" "),
                leeway_secs = o.leeway.as_secs(),
                jwks_cache_secs = o.jwks_cache.as_secs(),
                jwks_min_refresh_secs = o.jwks_min_refresh.as_secs(),
                jwks_max_stale_secs = o.jwks_max_stale.as_secs(),
                require_access_token_typ = o.require_access_token_typ,
                allow_missing_email_verified = o.allow_missing_email_verified,
                "oauth effective settings ([oauth] / ARNEB_OAUTH_*)"
            );
            if o.allow_missing_email_verified {
                tracing::warn!(
                    target: "arneb::config",
                    "[oauth] allow_missing_email_verified is on: an email-address user name from \
                     a token without email_verified is trusted, so the identity provider must \
                     never issue an address its owner has not proven"
                );
            }
            if o.user_claim != "sub" {
                tracing::warn!(
                    target: "arneb::config",
                    user_claim = %o.user_claim,
                    "[oauth] user_claim is not `sub`: the claim must not be editable by users \
                     at the identity provider, or a user could take over another Arneb user"
                );
            }
        }
        // runtime-config D1/D9: a threshold stored at runtime wins.
        let slow_query = config::resolve_slow_query_threshold(
            config.observability.slow_query_threshold_ms,
            state_store
                .as_ref()
                .and_then(|s| s.slow_query_threshold_ms()),
        );
        if let Some((from_config, from_state)) = slow_query.diverging {
            tracing::warn!(
                target: "arneb::config",
                "[observability] slow_query_threshold_ms / ARNEB_SLOW_QUERY_THRESHOLD_MS = \
                 {from_config} is overridden by the runtime value {from_state} in the state \
                 store. Preview a re-seed with POST /api/v2/state/reseed?dry_run=true"
            );
        }
        arneb_common::metrics::set_slow_query_threshold(config::slow_query_threshold_from_ms(
            slow_query.ms,
        ));
        tracing::info!(
            target: "arneb::config",
            slow_query_threshold_ms = slow_query.ms,
            slow_query_source = slow_query.source,
            query_history_size = config.observability.query_history_size,
            "observability effective settings ([observability] / \
             ARNEB_SLOW_QUERY_THRESHOLD_MS (0 = slow-query log off) / ARNEB_QUERY_HISTORY_SIZE)"
        );
    } else {
        tracing::info!(
            target: "arneb::config",
            query_max_memory_per_node = %query_memory_limit
                .map_or_else(|| "off".to_owned(), |b| b.to_string()),
            "worker per-query memory limit (ARNEB_QUERY_MAX_MEMORY_BYTES)"
        );
    }

    // One engine for every entry point: pgwire, the Trino listener and the
    // agent API plan and execute against the same catalogs, connectors,
    // memory pool, admission control, tracker and access rules.
    let engine = arneb_engine::Engine::builder(catalog_manager.clone(), connector_registry.clone())
        .memory_pool(Arc::clone(&memory_pool))
        .query_memory_limit(query_memory_limit)
        .admission(admission.clone())
        .statement_timeout(config.admission.statement_timeout)
        .query_tracker(query_tracker.clone())
        .access_rules(access_rules.clone())
        .distributed_executor(distributed_executor.clone())
        .build();

    let server = ProtocolServer::from_engine(protocol_config, &engine)
        .with_auth(auth_method)
        .with_tls(pgwire_tls);

    // Trino client REST protocol: coordinator/standalone only, same engine
    // state (catalogs, connectors, memory pool, distributed executor) as
    // pgwire. Queries are registered with the tracker so they show in the
    // Web UI.
    let trino_addr = format!("{}:{}", config.server.bind_address, config.trino.port);
    tracing::info!(
        target: "arneb::config",
        trino_enabled,
        trino_address = %trino_addr,
        tls_trino = if server_tls.is_some() { "https" } else { "http" },
        trino_auth = if password_users.is_some() { "password (basic)" } else { "none" },
        "Trino client protocol effective settings ([trino] / ARNEB_TRINO_ENABLED / ARNEB_TRINO_PORT / --trino-port / --no-trino)"
    );
    let trino_server = if trino_enabled {
        let trino = TrinoServer::from_engine(
            TrinoConfig {
                bind_address: trino_addr.clone(),
                ..TrinoConfig::default()
            },
            &engine,
        )
        .with_tls(server_tls.as_ref().map(ServerTls::trino_acceptor))
        .with_authenticator(basic_auth.as_ref().map(|a| a.sibling()));
        Some(trino)
    } else {
        None
    };

    let flight_limits = config.flight_sql.limits()?;
    tracing::info!(target: "arneb::config", flight_sql_enabled = flight_sql_port.is_some(),
        port = ?flight_sql_port, tls = server_tls.is_some(), password_auth = basic_auth.is_some(),
        max_queries = flight_limits.max_queries, max_queries_per_user = flight_limits.per_user,
        max_row_bytes = flight_limits.row_bytes,
        "Flight SQL effective settings ([flight_sql] / ARNEB_FLIGHT_SQL_*)");

    let flight_sql = if let Some(port) = flight_sql_port {
        let listener = tokio::net::TcpListener::bind((config.server.bind_address.as_str(), port))
            .await
            .with_context(|| format!("binding Flight SQL port {port}"))?;
        let service = arneb_protocol::flight_sql::FlightSqlServer::from_engine(
            &engine,
            basic_auth
                .as_ref()
                .map(arneb_protocol::BasicAuthenticator::sibling),
        )
        .with_limits(flight_limits);
        let (stop, stopping) = tokio::sync::oneshot::channel();
        tracing::info!(address = %listener.local_addr()?, "Flight SQL listening");

        let task = tokio::spawn(async move {
            service
                .serve(listener, server_tls.as_ref(), async {
                    let _ = stopping.await;
                })
                .await
        });

        Some((stop, task))
    } else {
        None
    };

    // Agent query API (`/api/v2` statements): whenever SQL is served,
    // independent of the Trino listener. Same engine state as the other
    // protocols; statements show in the tracker with source "api".
    let agent_service = if serves_clients {
        let limits = config.agent_api.limits();
        let service = arneb_protocol::agent::AgentQueryService::from_engine(&engine, limits);
        service.spawn_reaper();
        Some(service)
    } else {
        None
    };

    // 9. Startup banner
    match role {
        ServerRole::Worker => {
            tracing::info!(
                rpc_address = %rpc_addr,
                role = %config.cluster.role,
                "arneb worker starting"
            );
        }
        _ => {
            tracing::info!(
                pgwire_address = %listen_addr,
                rpc_address = %rpc_addr,
                role = %config.cluster.role,
                tables = table_count,
                "arneb listening"
            );
        }
    }

    // 10. Set up Web UI (coordinator + standalone only)
    // OAuth for `/mcp`: coordinator/standalone only (workers ignore
    // `[oauth]`); keys are fetched in the background so startup never
    // waits on the IdP.
    let oauth_validator = oauth_settings.map(|settings| {
        let validator = Arc::new(oauth::OAuthValidator::new(settings));
        let warm = validator.clone();
        tokio::spawn(async move { warm.warm().await });
        validator
    });
    let web_state = web::WebState {
        query_tracker: query_tracker.clone(),
        node_registry: node_registry.clone(),
        start_time: std::time::Instant::now(),
        role: config.cluster.role.clone(),
        admission: admission.clone(),
        admission_changes: Default::default(),
        cordon_changes: Default::default(),
        max_running_queries: config.admission.max_running_queries,
        max_queued_queries: config.admission.max_queued_queries,
        memory_pool: memory_pool.clone(),
        memory_limit_bytes: budget.map(|b| b as u64),
        // Same source as `credentials_for_web` (the state store) whenever
        // that is set: password auth makes the state store the auth method.
        // The root handle (the Trino listener has its `sibling`), so no
        // handle sits unused with a wait queue of its own.
        basic: credentials_for_web.as_ref().and(basic_auth),
        credentials: credentials_for_web,
        state: state_for_web,
        audit: audit_log,
        rules: access_rules.clone(),
        config_changes: Default::default(),
        // Re-seed reloads the same file the process started with (Ruling R3).
        config_path: args_config_path,
        // Workers serve no Web API; the catalog routes run on the node
        // that owns the catalog definitions (runtime-config D7).
        catalogs: (!matches!(role, ServerRole::Worker)).then(|| live_catalogs.clone()),
        authorizer,
        metrics_auth: config.web.metrics_auth,
        sessions: web::SessionStore::new(),
        oauth: oauth_validator,
        mcp: (serves_clients && agent_service.is_some() && config.mcp.enabled)
            .then(|| web::mcp::McpSettings::from(&config.mcp)),
        agent: agent_service,
    };
    let web_router = web::build_router(web_state);
    let web_port = config.server.port + 1000; // default: pgwire port + 1000 (e.g., 5432 → 6432)
    let web_addr = format!("{web_host}:{web_port}");
    if serves_clients {
        tracing::info!(
            target: "arneb::config",
            web_bind_address = %web_addr,
            reason = web_reason,
            // Credentials exist only under password auth, so only then can
            // `/metrics` require them.
            metrics_auth = config.web.metrics_auth && password_users.is_some(),
            "Web UI effective bind ([web] bind_address / ARNEB_WEB_BIND_ADDRESS) and \
             /metrics auth ([web] metrics_auth / ARNEB_WEB_METRICS_AUTH)"
        );
        if password_users.is_some() && !config::is_loopback_host(&web_host) {
            tracing::warn!(
                target: "arneb::config",
                web_bind_address = %web_addr,
                "the Web UI and API require sign-in under [auth] type = \"password\", but \
                 serves plain HTTP (credentials and query text are unencrypted) and is \
                 reachable beyond loopback"
            );
        }
    }

    // 11. Run services based on role
    let (worker_state, worker_state_rx) =
        tokio::sync::watch::channel(arneb_rpc::WorkerState::Active);
    let flight_state_clone = flight_state.clone();
    let rpc_addr_clone = rpc_addr.clone();

    // Web UI HTTP server (coordinator + standalone only), in its own task so
    // the shutdown can stop it gracefully ([`stop_web_then_flush_audit`]).
    // Like the Trino listener, a bind failure is logged but not fatal.
    let web_server = serves_clients.then(|| {
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let web_addr = web_addr.clone();
        let task = tokio::spawn(async move {
            let served = async {
                let listener = tokio::net::TcpListener::bind(&web_addr).await?;
                tracing::info!(web_address = %web_addr, "web UI listening");
                serve_until_stopped(listener, web_router, stopping).await
            };
            if let Err(e) = served.await {
                tracing::error!(
                    error = %e,
                    address = %web_addr,
                    "web UI listener failed; continuing without it"
                );
            }
        });
        (stop, task)
    });

    let (flight_stop, mut flight_task) = flight_sql.unzip();
    let fatal = tokio::select! {
        result = async {
            match &mut flight_task {
                Some(task) => task.await,
                None => futures::future::pending().await,
            }
        } => {
            flight_task = None;

            Some(anyhow::anyhow!("Flight SQL listener stopped unexpectedly: {result:?}"))
        }
        // pgwire server (coordinator + standalone only)
        result = server.start(), if matches!(role, ServerRole::Coordinator | ServerRole::Standalone) => {
            result.err().map(|e| {
                tracing::error!(error = %e, "pgwire server error");
                anyhow::anyhow!("server error: {e}")
            })
        }
        // Flight RPC server (all roles)
        result = serve_flight_on_control(&control, rpc_addr_clone, flight_state_clone) => {
            result.err().map(|e| {
                tracing::error!(error = %e, "flight server error");
                anyhow::anyhow!("flight server error: {e}")
            })
        }
        // Trino client protocol. A bind failure (e.g. a local Trino already
        // on 8080) is logged but not fatal: pgwire keeps serving.
        _ = non_fatal_listener(
            async {
                match &trino_server {
                    Some(trino) => trino.start().await,
                    None => futures::future::pending().await,
                }
            },
            |e| {
                tracing::error!(
                    error = %e,
                    address = %trino_addr,
                    "Trino client protocol listener failed; continuing without it \
                     (set [trino] port / ARNEB_TRINO_PORT / --trino-port, or --no-trino)"
                )
            },
        ) => None,

        // Worker heartbeat loop
        _ = worker_heartbeat_loop(
            heartbeat_target.as_ref(),
            catalog_puller.as_ref(),
            role,
            worker_state_rx,
            heartbeat.interval_secs,
        ) => None,
        // SIGTERM / Ctrl-C; a worker drains first (worker-graceful-drain).
        _ = run_until_shutdown(
            heartbeat_target.as_ref().zip(worker_tasks.as_ref()),
            &worker_state,
            heartbeat.interval_secs,
            heartbeat.timeout_secs,
            drain_timeout_secs,
        ) => None,
    };
    // On a signal and on a fatal server error alike: the Web API finishes
    // its requests (bounded), then audited actions still running get a
    // bounded wait and completions whose write failed one last try.
    if let (Some(stop), Some(task)) = (flight_stop, flight_task) {
        let _ = stop.send(());

        match task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "Flight SQL shutdown failed"),
            Err(error) => tracing::warn!(%error, "Flight SQL listener task failed"),
        }
    }
    stop_web_then_flush_audit(web_server, audit_for_shutdown).await;
    match fatal {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// How long the shutdown waits for the Web API to finish the requests it
/// has accepted (an audited action among them) before it stops waiting.
const WEB_SHUTDOWN_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Stops the Web API gracefully: no new connections, idle keep-alive
/// connections closed, requests in progress finished, for at most
/// [`WEB_SHUTDOWN_WAIT`]. Past that it stops waiting (logged at WARN) and
/// aborts the server task, which closes nothing: axum serves each
/// connection in its own task, so a connection still in a request keeps
/// running until the process exits. Any audited action on it is refused
/// unwritten once the flush starts, and one it had already handed to the
/// blocking pool still runs to completion. Then flushes the audit log
/// ([`web::flush_audit`], itself bounded and logging at ERROR what it
/// could not finish). Holds no lock.
async fn stop_web_then_flush_audit(
    web_server: Option<(
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<()>,
    )>,
    audit: Arc<arneb_state::AuditLog>,
) {
    stop_web(web_server, WEB_SHUTDOWN_WAIT).await;
    web::flush_audit(audit).await;
}

/// Serves `router` on `listener` until `stopping` turns true, then stops
/// accepting, closes idle connections and returns once the requests in
/// progress have finished.
async fn serve_until_stopped(
    listener: tokio::net::TcpListener,
    router: axum::Router,
    mut stopping: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            // A dropped sender also stops the server.
            let _ = stopping.wait_for(|stop| *stop).await;
        })
        .await
}

/// Signals the web server to stop and waits for it at most `wait`.
async fn stop_web(
    web_server: Option<(
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<()>,
    )>,
    wait: std::time::Duration,
) {
    if let Some((stop, mut task)) = web_server {
        stop.send_replace(true);
        if tokio::time::timeout(wait, &mut task).await.is_err() {
            tracing::warn!(
                wait_ms = wait.as_millis() as u64,
                "the web UI did not finish its requests in time; no longer waiting \
                 (connections still in a request run until the process exits)"
            );
            task.abort();
        }
    }
}

/// Run an auxiliary listener (Web UI, Trino) whose failure must not stop
/// the server: an error is passed to `on_error` (which logs it) and the
/// future then never completes, so the `select!` in `main` keeps serving.
async fn non_fatal_listener<F>(listener: F, on_error: impl FnOnce(std::io::Error))
where
    F: std::future::Future<Output = std::io::Result<()>>,
{
    if let Err(e) = listener.await {
        on_error(e);
    }
    futures::future::pending::<()>().await
}

/// Where and as whom a worker heartbeats.
#[derive(Clone)]
struct HeartbeatTarget {
    coordinator_address: String,
    message: arneb_rpc::HeartbeatMessage,
    /// When the coordinator last answered a heartbeat (start-up until the
    /// first answer). Shared by clones. A Tokio instant, so paused-time
    /// tests can move it.
    last_answer: std::sync::Arc<std::sync::Mutex<tokio::time::Instant>>,
    /// The coordinator epochs heartbeat answers have named, and the last
    /// one. Shared by clones.
    coordinator_epochs: std::sync::Arc<std::sync::Mutex<AnsweredEpochs>>,
}

/// The coordinator epochs a worker's heartbeats were answered with (#181).
///
/// Epochs are not compared by size: they come from the coordinator's wall
/// clock, which can be behind the previous coordinator's after a restart.
/// A query is abandoned when its epoch was answered before and is not the
/// last one answered: that coordinator has been replaced. An epoch never
/// answered (a new coordinator's task that arrived before its first
/// heartbeat answer) is not.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct AnsweredEpochs {
    seen: std::collections::HashSet<u64>,
    last: Option<u64>,
}

impl AnsweredEpochs {
    /// Record an answer naming `epoch` (0: a coordinator that names none).
    fn record(&mut self, epoch: u64) {
        if epoch != 0 {
            self.seen.insert(epoch);
            self.last = Some(epoch);
        }
    }

    /// Whether a query planned under `epoch` belongs to a coordinator that
    /// has since been replaced.
    fn is_abandoned(&self, epoch: u64) -> bool {
        self.last.is_some_and(|last| last != epoch) && self.seen.contains(&epoch)
    }
}

impl HeartbeatTarget {
    /// The worker's heartbeat target, or `None` (logged) without
    /// `[cluster] coordinator_address`.
    fn from_config(config: &AppConfig, my_rpc_addr: &str) -> Option<Self> {
        let Some(addr) = &config.cluster.coordinator_address else {
            tracing::error!("worker mode requires --coordinator-address");
            return None;
        };
        let worker_id = config
            .cluster
            .worker_id
            .clone()
            .unwrap_or_else(|| format!("worker-{}", uuid::Uuid::new_v4()));
        // Workers advertise a routable hostname:port to the coordinator
        // for inbound task RPCs. `bind_address` of "0.0.0.0" means listen
        // on all interfaces — useless to send back as a destination. Use
        // `advertised_address` if set (docker compose / k8s case), else
        // fall back to `bind_address:rpc_port` for same-host setups.
        let advertised = config
            .cluster
            .advertised_address
            .clone()
            .unwrap_or_else(|| my_rpc_addr.to_string());
        Some(Self::new(
            format!("http://{addr}"),
            arneb_rpc::HeartbeatMessage::new(worker_id, format!("http://{advertised}"), 256),
        ))
    }

    fn new(coordinator_address: String, message: arneb_rpc::HeartbeatMessage) -> Self {
        Self {
            coordinator_address,
            message,
            last_answer: std::sync::Arc::new(std::sync::Mutex::new(tokio::time::Instant::now())),
            coordinator_epochs: std::sync::Arc::default(),
        }
    }

    /// A snapshot of the epochs heartbeat answers have named; `last` is the
    /// epoch of the coordinator answering now.
    fn answered_epochs(&self) -> AnsweredEpochs {
        self.coordinator_epochs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Record a heartbeat answer naming `epoch`.
    fn record_coordinator_epoch(&self, epoch: u64) {
        self.coordinator_epochs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .record(epoch);
    }

    /// How long ago the coordinator last answered a heartbeat.
    fn coordinator_silent_for(&self) -> std::time::Duration {
        self.last_answer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .elapsed()
    }

    /// Send one heartbeat reporting `state`, logging a failure. Returns
    /// the coordinator's reply, or `None` on a failure.
    async fn send(&self, state: arneb_rpc::WorkerState) -> Option<arneb_rpc::HeartbeatReply> {
        let mut message = self.message.clone();
        message.state = state;
        let worker_id = &message.worker_id;
        match arneb_rpc::send_heartbeat_with(
            &self.coordinator_address,
            &message,
            arneb_rpc::cluster_security(),
        )
        .await
        {
            Ok(reply) => {
                tracing::debug!(worker_id = %worker_id, ?state, "heartbeat sent");
                *self
                    .last_answer
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    tokio::time::Instant::now();
                if let Some(epoch) = reply.catalog_epoch {
                    self.record_coordinator_epoch(epoch);
                }
                return Some(reply);
            }
            Err(
                e @ (arneb_rpc::HeartbeatError::Unauthenticated(_)
                | arneb_rpc::HeartbeatError::Incompatible(..)),
            ) => {
                // Keep retrying: fixing the secret, or replacing the
                // coordinator with this worker's release, recovers without
                // restarting workers.
                tracing::error!(
                    target: "arneb::cluster",
                    worker_id = %worker_id,
                    error = %e,
                    "heartbeat rejected"
                );
            }
            Err(e) => {
                tracing::warn!(
                    worker_id = %worker_id,
                    error = %e,
                    "heartbeat failed"
                );
            }
        }
        None
    }
}

/// Send a heartbeat every `interval_secs`, and at once whenever `state`
/// changes (a drain starting). A reply naming another catalog generation
/// than the applied one starts a pull in the background, so a slow pull
/// never delays a heartbeat. Pending forever off workers; returns at once
/// on a worker with no heartbeat target, which stops the server.
async fn worker_heartbeat_loop(
    target: Option<&HeartbeatTarget>,
    catalogs: Option<&catalogs::CatalogPuller>,
    role: ServerRole,
    state: tokio::sync::watch::Receiver<arneb_rpc::WorkerState>,
    interval_secs: u64,
) {
    if !matches!(role, ServerRole::Worker) {
        futures::future::pending::<()>().await;
    }
    let Some(target) = target else {
        return;
    };
    let target = target.clone();
    let catalogs = catalogs.cloned();
    let server_runtime = tokio::runtime::Handle::current();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (done, finished) = tokio::sync::oneshot::channel::<()>();
    let thread = std::thread::Builder::new()
        .name("worker-heartbeat".into())
        .spawn(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime.block_on(async {
                    tokio::select! {
                        _ = worker_heartbeat_loop_on_runtime(target, catalogs, server_runtime, state, interval_secs) => {}
                        _ = stopped => {}
                    }
                }),
                Err(e) => tracing::error!(error = %e, "failed to start heartbeat runtime"),
            }
            let _ = done.send(());
        });
    if let Err(e) = thread {
        tracing::error!(error = %e, "failed to start heartbeat thread");
        return;
    }
    let _ = finished.await;
    drop(stop);
}

async fn worker_heartbeat_loop_on_runtime(
    target: HeartbeatTarget,
    catalogs: Option<catalogs::CatalogPuller>,
    server_runtime: tokio::runtime::Handle,
    mut state: tokio::sync::watch::Receiver<arneb_rpc::WorkerState>,
    interval_secs: u64,
) {
    tracing::info!(
        worker_id = %target.message.worker_id,
        coordinator = %target.coordinator_address,
        "starting heartbeat loop"
    );
    let interval = std::time::Duration::from_secs(interval_secs);
    let mut in_flight: Option<(tokio::task::JoinHandle<()>, tokio::time::Instant)> = None;
    loop {
        let current = *state.borrow_and_update();
        let sent_at = tokio::time::Instant::now();
        if let Some((previous, previous_sent_at)) = in_flight.take() {
            // A state change sends at once, so only a beat older than the
            // interval counts as stalled (e.g. a replaced coordinator pod
            // whose old IP drops packets).
            let waited = sent_at - previous_sent_at;
            if !previous.is_finished() && waited >= interval {
                tracing::warn!(
                    worker_id = %target.message.worker_id,
                    coordinator = %target.coordinator_address,
                    waited_ms = waited.as_millis() as u64,
                    "heartbeat got no answer before the next one was due; dropping it"
                );
            }
            previous.abort();
        }
        let target = target.clone();
        let catalogs = catalogs.clone();
        let server_runtime = server_runtime.clone();
        let handle = tokio::spawn(async move {
            if let (Some(reply), Some(puller)) = (target.send(current).await, catalogs) {
                server_runtime
                    .spawn(async move { puller.after_heartbeat_sent(&reply, sent_at).await });
            }
        });
        in_flight = Some((handle, sent_at));
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            changed = state.changed() => {
                if changed.is_err() {
                    futures::future::pending::<()>().await;
                }
            }
        }
    }
}

/// Wait for SIGTERM or Ctrl-C. On a worker, then drain: report `draining`,
/// wait until the coordinator has released every query here (or the drain
/// timeout passes, or the coordinator has not answered a heartbeat for
/// `heartbeat_timeout_secs`), and report `stopped`. Finished outputs of a
/// coordinator that has since restarted are released on the way (see
/// [`drain_wait`]). A second signal ends the drain.
async fn run_until_shutdown(
    worker: Option<(&HeartbeatTarget, &task_manager::TaskManager)>,
    state: &tokio::sync::watch::Sender<arneb_rpc::WorkerState>,
    interval_secs: u64,
    heartbeat_timeout_secs: u64,
    drain_timeout_secs: u64,
) {
    drain::shutdown_signal().await;
    let Some((target, tasks)) = worker else {
        tracing::info!("shutting down");
        return;
    };
    let worker_id = &target.message.worker_id;
    tracing::info!(
        target: "arneb::cluster",
        worker_id = %worker_id,
        active_queries = tasks.active_queries(),
        drain_timeout_secs,
        "worker draining"
    );
    state.send_replace(arneb_rpc::WorkerState::Draining);
    let started = std::time::Instant::now();
    let wait = drain_wait(
        target,
        tasks,
        std::time::Duration::from_secs(interval_secs),
        std::time::Duration::from_secs(heartbeat_timeout_secs),
        std::time::Duration::from_secs(drain_timeout_secs),
    );
    tokio::select! {
        outcome = wait => match outcome {
            drain::DrainOutcome::Idle => tracing::info!(
                target: "arneb::cluster",
                worker_id = %worker_id,
                drained_secs = started.elapsed().as_secs(),
                "worker drained"
            ),
            drain::DrainOutcome::TimedOut(left) => tracing::warn!(
                target: "arneb::cluster",
                worker_id = %worker_id,
                active_queries = left,
                drain_timeout_secs,
                "drain timed out"
            ),
            drain::DrainOutcome::CoordinatorGone(left) => tracing::warn!(
                target: "arneb::cluster",
                worker_id = %worker_id,
                active_queries = left,
                silent_secs = target.coordinator_silent_for().as_secs(),
                heartbeat_timeout_secs,
                "coordinator not answering; ending the drain"
            ),
        },
        _ = drain::shutdown_signal() => {
            tracing::warn!(
                target: "arneb::cluster",
                worker_id = %worker_id,
                active_queries = tasks.active_queries(),
                "second shutdown signal, exiting without finishing the drain"
            );
        }
    }
    // A `draining` heartbeat still in flight may land after this; the
    // coordinator ignores those once the worker has deregistered. Bounded:
    // an unreachable coordinator must not hold up the exit; it then drops
    // this worker at its heartbeat timeout.
    if tokio::time::timeout(
        std::time::Duration::from_secs(5),
        target.send(arneb_rpc::WorkerState::Stopped),
    )
    .await
    .is_err()
    {
        tracing::warn!(worker_id = %worker_id, "stopped heartbeat timed out");
    }
}

/// How often a draining worker checks what is left.
const DRAIN_POLL: std::time::Duration = std::time::Duration::from_millis(500);

/// The wait of a worker drain: until no query is left on `tasks`, the
/// coordinator has not answered a heartbeat for `heartbeat_timeout`, or
/// `drain_timeout` passes (after `settle`, see [`drain::wait_until_idle`]).
///
/// Each poll first releases the queries a restarted coordinator abandoned
/// (#181): ones planned under an epoch that answered heartbeats before but
/// is not the one answering now (see [`AnsweredEpochs`]), with every task
/// finished. A coordinator that restarts
/// within the heartbeat timeout answers again, so the silence check alone
/// would leave those outputs waiting for the full drain timeout.
async fn drain_wait(
    target: &HeartbeatTarget,
    tasks: &task_manager::TaskManager,
    settle: std::time::Duration,
    heartbeat_timeout: std::time::Duration,
    drain_timeout: std::time::Duration,
) -> drain::DrainOutcome {
    drain::wait_until_idle(
        || {
            let answered = target.answered_epochs();
            if answered.last.is_some() {
                tasks.release_abandoned(|epoch| answered.is_abandoned(epoch));
            }
            tasks.active_queries()
        },
        // A coordinator silent that long has dropped this worker too, so it
        // will not release the queries still here.
        || target.coordinator_silent_for() >= heartbeat_timeout,
        settle,
        drain_timeout,
        DRAIN_POLL,
    )
    .await
}

/// A worker's catalogs at startup (runtime-config D8): none. Its own
/// `[[catalogs]]` are ignored, with one INFO naming them; the set comes from
/// the coordinator. Returns the ignored names.
fn start_worker_catalogs(
    live: &catalogs::LiveCatalogs,
    specs: &[config::CatalogConfig],
) -> Vec<String> {
    let ignored: Vec<String> = specs.iter().map(|c| c.name.clone()).collect();
    if !ignored.is_empty() {
        tracing::info!(
            target: "arneb::config",
            catalogs = ?ignored,
            "[[catalogs]] is ignored on a worker: catalogs come from the coordinator"
        );
    }
    debug_assert_eq!(live.generation(), 0, "a worker starts at generation 0");
    ignored
}

/// The coordinator epoch (Ruling R6): the start time in Unix milliseconds
/// in the high bits and 16 random bits (the system RNG the Web sessions
/// use) below, so a later start has a larger epoch and a worker can refuse
/// sets from an older one. Never 0.
fn coordinator_epoch() -> u64 {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    epoch_from(millis, {
        let mut bytes = [0u8; 2];
        aws_lc_rs::rand::fill(&mut bytes).expect("system random number generator failed");
        u16::from_le_bytes(bytes)
    })
}

/// `(millis << 16) | random`, never 0.
fn epoch_from(millis: u64, random: u16) -> u64 {
    ((millis << 16) | u64::from(random)).max(1)
}

/// Cluster RPC carries the catalog definitions (runtime-config D8): a
/// coordinator serves them, raw secrets included, with `get_catalogs`, and
/// a worker replaces its set on `sync_catalogs`. Without a `[cluster]
/// secret` both are open to any peer that reaches the RPC port, so a
/// coordinator refuses to start while any catalog it would serve (`served`,
/// built or not, with `global_storage` merged into hive specs) carries a
/// secret, and otherwise WARNs; a worker WARNs. Runs before anything is
/// written to the state store. `stored`: the specs come from the state
/// store (already seeded), so removing a secret from the config alone does
/// not help, and the message says so.
fn check_catalog_exposure(
    role: &ServerRole,
    has_cluster_secret: bool,
    global_storage: &config::StorageConfig,
    served: &[config::CatalogConfig],
    stored: bool,
    rpc_port: u16,
) -> Result<()> {
    if has_cluster_secret {
        return Ok(());
    }
    match role {
        ServerRole::Coordinator => {
            let exposed = catalogs::effective_secrets(global_storage, served);
            if !exposed.is_empty() {
                let remedy = if stored {
                    "or, since these catalogs are stored in the state store, remove the \
                     secrets through PUT /api/v2/catalog-configs on a server with a secret, or \
                     remove them from [[catalogs]] and restart once with --reseed-state (the \
                     users, catalogs, rules and settings become the config's)"
                } else {
                    "or remove these secrets from the catalogs"
                };
                bail!(
                    "refusing to start: the coordinator serves its catalog definitions to \
                     workers over cluster RPC (port {rpc_port}), and without a [cluster] \
                     secret any peer that reaches it can read them, secrets included ({}). \
                     Set [cluster] secret (or ARNEB_CLUSTER_SECRET, at least 32 characters) \
                     on every node, {remedy}",
                    exposed.join(", ")
                );
            }
            tracing::warn!(
                target: "arneb::config",
                rpc_port,
                "no [cluster] secret: cluster RPC is unauthenticated, so any peer that reaches \
                 the RPC port can read the catalog definitions (get_catalogs) and replace or \
                 wipe a worker's catalogs (sync_catalogs). Catalogs that carry a secret are \
                 refused until [cluster] secret (ARNEB_CLUSTER_SECRET) is set on every node"
            );
        }
        ServerRole::Worker => tracing::warn!(
            target: "arneb::config",
            rpc_port,
            "no [cluster] secret: cluster RPC is unauthenticated, so any peer that reaches \
             the RPC port can replace or wipe this worker's catalogs (sync_catalogs). Set \
             [cluster] secret (ARNEB_CLUSTER_SECRET) on every node"
        ),
        // Standalone serves no catalogs over RPC.
        ServerRole::Standalone => {}
    }
    Ok(())
}

/// Startup with a state store (runtime-config D1, D2). Every fatal check
/// runs first, against the state that would be served, so a refused start
/// writes nothing: the rules file must load; rules changed at runtime must
/// not meet a rules file edited since its seed (Ruling R14), and must still
/// parse when they stay in force; and a
/// coordinator without a `[cluster] secret` must not serve a catalog
/// secret ([`check_catalog_exposure`]). Then `reseed` replaces the users,
/// rules, settings and catalogs with the config's in one write
/// ([`arneb_state::StateStore::reseed`]); otherwise the config users are
/// applied (catalogs and rules are seeded or compared later, by
/// `load_catalogs` and `resolve_access_rules`). Returns what user seeding
/// did.
fn prepare_state_store(
    store: &arneb_state::StateStore,
    config: &config::AppConfig,
    verifiers: &[(String, arneb_protocol::ScramVerifier)],
    role: &ServerRole,
    has_cluster_secret: bool,
    reseed: bool,
) -> Result<(arneb_state::SeedReport, PreparedState)> {
    let rules = config
        .access_control
        .load_rules_text()
        .context("invalid [access_control] configuration")?;
    let rules_text = rules.as_ref().map(|(text, _)| text.as_str());
    match store.preview_seed_rules(rules_text, reseed) {
        arneb_state::RulesSeed::FileChanged => {
            return Err(config::rules_file_changed(&config.access_control));
        }
        // The stored (runtime) rules stay in force: they must still parse.
        arneb_state::RulesSeed::Diverged => {
            if let Some(stored) = store.access_rules() {
                arneb_catalog::AccessRules::from_json(&stored.json)
                    .map_err(|e| anyhow::anyhow!("the access rules in the state store: {e}"))?;
            }
        }
        _ => {}
    }
    let stored = store.seeded().catalogs && !reseed;
    let served = served_catalog_specs(Some(store), &config.catalogs, reseed);
    check_catalog_exposure(
        role,
        has_cluster_secret,
        &config.storage,
        &served,
        stored,
        config.cluster.rpc_port,
    )?;
    if !reseed {
        let report = store
            .seed_users(verifiers, false)
            .context("cannot seed the state store from [auth] users")?;
        return Ok((
            report,
            PreparedState {
                served,
                rules_file: rules,
            },
        ));
    }
    let config_specs = config
        .catalogs
        .iter()
        .map(|c| Ok((c.name.clone(), serde_json::to_value(c)?)))
        .collect::<Result<Vec<_>, serde_json::Error>>()
        .context("cannot serialize [[catalogs]]")?;
    let outcome = store
        .reseed(verifiers, rules_text, &config_specs)
        .context("cannot re-seed the state store from the config file")?;
    tracing::info!(
        target: "arneb::config",
        catalog_generation = outcome.catalog_generation,
        "--reseed-state: users, catalogs, access rules and settings replaced with the \
         config file's in one write"
    );
    Ok((
        outcome.users,
        PreparedState {
            served,
            rules_file: rules,
        },
    ))
}

/// What [`prepare_state_store`] read, so startup reads it only once.
struct PreparedState {
    /// The catalog specs this node will serve ([`served_catalog_specs`]).
    served: Vec<config::CatalogConfig>,
    /// The `[access_control] rules_file` text and its parsed rules.
    rules_file: Option<(String, arneb_catalog::AccessRules)>,
}

impl std::fmt::Debug for PreparedState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let served: Vec<&str> = self.served.iter().map(|s| s.name.as_str()).collect();
        f.debug_struct("PreparedState")
            .field("served", &served)
            .field("rules_file", &self.rules_file.is_some())
            .finish()
    }
}

/// The `format` of a `[[tables]]` entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableFormat {
    /// One file.
    File(FileFormat),
    /// A Delta Lake table's directory.
    Delta,
    /// An Apache Hudi table's directory.
    Hudi,
}

/// A `[[tables]]` entry, its format and, for CSV, its columns.
type FileTable<'a> = (
    &'a config::TableConfig,
    TableFormat,
    Option<Vec<arneb_common::types::ColumnInfo>>,
);

/// Registers a Delta or Hudi table by its path alone. Every query reads its
/// log anew, so one that is not there yet, or that cannot be read now, is
/// registered too, and a query on it says why.
fn register_format_table(
    factory: &FileConnectorFactory,
    storage: &Arc<StorageRegistry>,
    table: &config::TableConfig,
    format: TableFormat,
) -> Result<(), arneb_common::error::ConnectorError> {
    let storage = storage.clone();
    let format_table: Arc<dyn arneb_connectors::file::FormatTable> = match format {
        TableFormat::Hudi => Arc::new(arneb_hudi::HudiTable::new(storage, &table.path)?),
        _ => Arc::new(arneb_delta::DeltaTable::new(storage, &table.path)?),
    };
    factory.register_format_table(&table.name, format_table);
    Ok(())
}

/// Each `[[tables]]` entry with its format and, for CSV, its schema. An
/// unsupported format, a CSV table without a schema, a Delta or Hudi
/// table with one or a bad column type refuses the start; checked before the state store is written.
fn parse_file_tables(tables: &[config::TableConfig]) -> Result<Vec<FileTable<'_>>> {
    tables
        .iter()
        .map(|table| {
            let format = match table.format.as_str() {
                "csv" => TableFormat::File(FileFormat::Csv),
                "parquet" => TableFormat::File(FileFormat::Parquet),
                "delta" => TableFormat::Delta,
                "hudi" => TableFormat::Hudi,
                other => bail!(
                    "unsupported table format '{}' for table '{}'",
                    other,
                    table.name
                ),
            };
            let schema = match format {
                TableFormat::File(FileFormat::Csv) => {
                    let col_schemas = table.schema.as_ref().with_context(|| {
                        format!("CSV table '{}' requires an explicit schema", table.name)
                    })?;
                    let columns: Result<Vec<_>> = col_schemas
                        .iter()
                        .map(|cs| {
                            let dt = parse_data_type(&cs.r#type).with_context(|| {
                                format!(
                                    "invalid type '{}' for column '{}' in table '{}'",
                                    cs.r#type, cs.name, table.name
                                )
                            })?;
                            Ok(arneb_common::types::ColumnInfo {
                                name: cs.name.clone(),
                                data_type: dt,
                                nullable: true,
                            })
                        })
                        .collect();
                    Some(columns?)
                }
                TableFormat::File(FileFormat::Parquet) => None,
                TableFormat::Delta | TableFormat::Hudi => {
                    if table.schema.is_some() {
                        bail!(
                            "{format:?} table '{}' takes no schema: its log has one",
                            table.name
                        );
                    }
                    None
                }
            };
            Ok((table, format, schema))
        })
        .collect()
}

/// The external catalog specs this coordinator or standalone server will
/// serve: with a state store, the config's on a seeding start (first start
/// or `reseed`) and the stored ones otherwise (an undecodable record is
/// skipped, as `load_stored_catalogs` does); without one, the config's.
fn served_catalog_specs(
    store: Option<&arneb_state::StateStore>,
    config: &[config::CatalogConfig],
    reseed: bool,
) -> Vec<config::CatalogConfig> {
    match store {
        Some(store) if store.seeded().catalogs && !reseed => store
            .catalogs()
            .1
            .into_iter()
            .filter_map(|r| serde_json::from_value(r.spec).ok())
            .collect(),
        _ => config.to_vec(),
    }
}

/// The default catalog and schema (unqualified table names resolve in
/// them, and workers receive them with the catalog set): the first
/// `[[catalogs]]` entry when it is among the `served` specs (as before
/// runtime config), else the first served catalog by name, else `file`
/// when `[[tables]]` are configured, else `memory`. The schema is the
/// chosen catalog's `default_schema` (`public` for postgresql, `default`
/// otherwise; `default` for `file` and `memory`).
fn default_catalog_and_schema(
    config: &[config::CatalogConfig],
    served: &[config::CatalogConfig],
    has_tables: bool,
) -> (String, String) {
    let chosen = config
        .first()
        .and_then(|first| served.iter().find(|s| s.name == first.name))
        .or_else(|| served.iter().min_by(|a, b| a.name.cmp(&b.name)));
    match chosen {
        Some(spec) => (
            spec.name.clone(),
            spec.effective_default_schema().to_owned(),
        ),
        None if has_tables => ("file".to_owned(), "default".to_owned()),
        None => ("memory".to_owned(), "default".to_owned()),
    }
}

/// The `sync_catalogs` handler: applies a set the coordinator pushed. A
/// stale set (same epoch, not newer) is acknowledged unchanged. An applied
/// set is Ok even when some catalogs failed to build; their names are
/// returned (Ruling R7).
///
/// A push from another epoch than the one this worker follows is checked
/// against the coordinator's address with one pull (`puller`): a restarted
/// coordinator can push before this worker has heard from it, and the pull
/// then reaches it, applies its set and follows its epoch, so the push is
/// Ok once the worker holds that epoch at the pushed generation or later.
/// An old coordinator's delayed push stays refused: the pull reaches the
/// live one.
async fn apply_pushed_catalogs(
    live: &catalogs::LiveCatalogs,
    puller: Option<&catalogs::CatalogPuller>,
    set: arneb_rpc::CatalogSet,
) -> Result<Vec<String>, String> {
    let (epoch, generation) = (set.epoch, set.generation);
    let report = live.apply_remote(set).await;
    if report.stale_epoch {
        let caught_up = || {
            let (e, g) = live.version();
            e == epoch && g >= generation
        };
        if let Some(puller) = puller {
            // A fresh pull when the one joined left before the restart.
            if let Err(e) = puller.pull_until(caught_up).await {
                tracing::warn!(target: "arneb::cluster", error = %e, "catalog pull failed");
            }
            if caught_up() {
                tracing::info!(
                    target: "arneb::cluster",
                    epoch,
                    generation,
                    "catalog push from a newly reached coordinator applied through a pull"
                );
                return Ok(live.failed_builds());
            }
        }
        // Not synced: the sender is not the coordinator at this worker's
        // coordinator address (an old one's delayed push).
        return Err(catalogs::stale_epoch_error(epoch, live.current_epoch()));
    }
    if !report.applied {
        tracing::debug!(
            target: "arneb::cluster",
            generation,
            applied_generation = live.generation(),
            "ignored a catalog push that is not newer"
        );
        return Ok(Vec::new());
    }
    tracing::info!(
        target: "arneb::cluster",
        generation,
        catalogs = live.specs().len(),
        failed = report.failed.len(),
        "catalogs pushed by the coordinator applied"
    );
    Ok(report.failed.into_iter().map(|(name, _)| name).collect())
}

/// Loads the external catalogs: from the state store when one is open
/// (coordinator or standalone under password auth; Ruling R4), else from
/// the config's `[[catalogs]]` at generation 1. Workers never open a store.
async fn load_catalogs(
    store: Option<&arneb_state::StateStore>,
    live: &catalogs::LiveCatalogs,
    specs: &[config::CatalogConfig],
    reseed: bool,
) -> Result<()> {
    match store {
        Some(store) => load_stored_catalogs(store, live, specs, reseed).await,
        None => {
            load_config_catalogs(live, specs).await;
            Ok(())
        }
    }
}

/// Builds the config's `[[catalogs]]` as the live set at generation 1, so a
/// coordinator without a state store never advertises generation 0 (which
/// a fresh worker already holds; runtime-config Ruling R1).
async fn load_config_catalogs(live: &catalogs::LiveCatalogs, specs: &[config::CatalogConfig]) {
    let report = live
        .apply_set(CONFIG_CATALOG_GENERATION, specs.to_vec())
        .await;
    tracing::info!(
        target: "arneb::config",
        source = "config",
        catalogs = live.specs().len(),
        failed = report.failed.len(),
        generation = live.generation(),
        "external catalogs loaded"
    );
}

/// The generation of a catalog set built from the config file.
const CONFIG_CATALOG_GENERATION: u64 = 1;

/// Seeds the state store from `[[catalogs]]` (first start or `reseed`),
/// logs one WARN per config catalog that diverges from the stored set, and
/// builds the stored set as the live one.
async fn load_stored_catalogs(
    store: &arneb_state::StateStore,
    live: &catalogs::LiveCatalogs,
    specs: &[config::CatalogConfig],
    reseed: bool,
) -> Result<()> {
    let config_specs = specs
        .iter()
        .map(|c| Ok((c.name.clone(), serde_json::to_value(c)?)))
        .collect::<Result<Vec<_>, serde_json::Error>>()
        .context("cannot serialize [[catalogs]]")?;
    let report = store
        .seed_catalogs(&config_specs, reseed)
        .context("cannot seed the state store from [[catalogs]]")?;
    for (names, how) in [
        (&report.added, "is in the config but not in the state store"),
        (&report.changed, "differs from its copy in the state store"),
        (
            &report.removed,
            "was removed from the config but is still in the state store",
        ),
    ] {
        for name in names {
            tracing::warn!(
                target: "arneb::config",
                catalog = %name,
                "[[catalogs]] '{name}' {how}; the state store wins. Preview a re-seed with \
                 POST /api/v2/state/reseed?dry_run=true"
            );
        }
    }
    let (generation, records) = store.catalogs();
    let stored = records
        .into_iter()
        .filter_map(
            |r| match serde_json::from_value::<config::CatalogConfig>(r.spec) {
                Ok(spec) => Some(spec),
                Err(e) => {
                    // The serde error names a field, never the spec's values.
                    tracing::warn!(
                        target: "arneb::config",
                        catalog = %r.name,
                        error = %e,
                        "stored catalog definition is invalid, skipping"
                    );
                    None
                }
            },
        )
        .collect();
    let applied = live.apply_set(generation, stored).await;
    tracing::info!(
        target: "arneb::config",
        source = "state",
        seeded = report.seeded,
        catalogs = live.specs().len(),
        failed = applied.failed.len(),
        generation = live.generation(),
        "external catalogs loaded"
    );
    Ok(())
}

/// The tracing filter: `rust_log` (when set and valid, else `info`), then
/// `arneb::profile=info` under `--profile`, then `rmcp=warn` unless
/// `rust_log` has a directive whose target is exactly `rmcp` (such as
/// `rmcp=debug`), or none of its directives could enable rmcp above warn
/// (`off`, `error`, `warn`, `foo=debug`), where the cap would only act as a
/// floor. rmcp logs every tool result at debug, new API tokens included, so
/// a global `debug` must not reach it, and it logs three info lines per
/// stateless MCP request. A directive on the `rmcp` target itself is the
/// operator opting in; one on a module (`rmcp::transport=warn`) keeps the
/// cap, and tracing still applies it to that module because the most
/// specific directive wins. A field filter (`foo[{rmcp=2}]=trace`) is a
/// directive on its target (`foo`).
fn log_filter_directives(rust_log: Option<&str>, profile: bool) -> String {
    let base = rust_log
        .map(str::trim)
        .filter(|s| !s.is_empty() && tracing_subscriber::EnvFilter::try_new(s).is_ok())
        .unwrap_or("info");
    let mut directives = base.to_owned();
    if profile {
        directives.push_str(",arneb::profile=info");
    }
    let (opts_in, may_exceed_warn) = rmcp_directives(base);
    if !opts_in && may_exceed_warn {
        directives.push_str(",rmcp=warn");
    }
    directives
}

/// For the `RUST_LOG` directives in `filter`: whether one targets exactly
/// `rmcp`, and whether any could enable an rmcp event above warn (a
/// default level, a span-only directive, or a target rmcp's start with,
/// at info or more). Anything it cannot read counts as "could": the cap is
/// then kept.
fn rmcp_directives(filter: &str) -> (bool, bool) {
    use tracing_subscriber::filter::LevelFilter;
    let (mut opts_in, mut may_exceed_warn) = (false, false);
    // Split as EnvFilter splits: on every comma (one inside a field filter
    // makes the whole filter invalid, and the caller falls back to `info`).
    for piece in filter.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        // The level follows the last `=`; with none, the piece is a default
        // level, or a target enabled at every level. A level that does not
        // parse (a `=` inside a field filter) counts as "could". An empty
        // one is TRACE to EnvFilter (`LevelFilter`'s own parser reads ERROR).
        let (spec, level) = match piece.rfind('=') {
            Some(i) => (
                &piece[..i],
                match piece[i + 1..].trim() {
                    "" => Some(LevelFilter::TRACE),
                    l => l.parse::<LevelFilter>().ok(),
                },
            ),
            None => match piece.parse::<LevelFilter>() {
                Ok(level) => ("", Some(level)),
                Err(_) => (piece, Some(LevelFilter::TRACE)),
            },
        };
        let target = spec.split('[').next().unwrap_or_default().trim();
        if target == "rmcp" {
            opts_in = true;
        }
        let reaches_rmcp =
            target.is_empty() || "rmcp".starts_with(target) || target.starts_with("rmcp::");
        if reaches_rmcp && level.is_none_or(|l| l > LevelFilter::WARN) {
            may_exceed_warn = true;
        }
    }
    (opts_in, may_exceed_warn)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn invocation(args: &[&str]) -> Result<Invocation, clap::Error> {
        Cli::try_parse_from(std::iter::once("arneb").chain(args.iter().copied()))
            .map(Cli::invocation)
    }

    fn serve_role(args: &[&str]) -> (String, ServerArgs, bool) {
        match invocation(args).unwrap() {
            Invocation::Serve {
                role,
                server,
                legacy,
            } => (role, server, legacy),
            _ => panic!("{args:?} does not start a server"),
        }
    }

    #[test]
    fn the_cli_definition_is_consistent() {
        <Cli as clap::CommandFactory>::command().debug_assert();
    }

    /// Existing deployments keep starting: no subcommand is the server, with
    /// the same options and `--role`, flagged as the deprecated form.
    #[test]
    fn the_bare_form_still_starts_the_server() {
        let (role, server, legacy) = serve_role(&[]);
        assert_eq!((role.as_str(), legacy), ("standalone", true));
        assert!(server.config.is_none());

        let (role, server, legacy) =
            serve_role(&["--config", "w.toml", "--role", "worker", "--port", "6000"]);
        assert_eq!((role.as_str(), legacy), ("worker", true));
        assert_eq!(
            server.config.as_deref(),
            Some(std::path::Path::new("w.toml"))
        );
        assert_eq!(server.port, Some(6000));
    }

    #[test]
    fn serve_and_worker_take_the_server_options() {
        let (role, server, legacy) = serve_role(&["serve", "--no-trino", "--profile"]);
        assert_eq!((role.as_str(), legacy), ("standalone", false));
        assert!(server.no_trino && server.profile);

        let (role, _, _) = serve_role(&["serve", "--role", "coordinator"]);
        assert_eq!(role, "coordinator");

        let (role, server, legacy) = serve_role(&["worker", "--config", "w.toml"]);
        assert_eq!((role.as_str(), legacy), ("worker", false));
        assert_eq!(
            server.config.as_deref(),
            Some(std::path::Path::new("w.toml"))
        );
    }

    /// `arneb serve --role worker` is refused (workers have their own
    /// subcommand), and the bare form's options do not mix with a
    /// subcommand.
    #[test]
    fn roles_and_forms_do_not_mix() {
        assert!(invocation(&["serve", "--role", "worker"]).is_err());
        assert!(invocation(&["worker", "--role", "coordinator"]).is_err());
        assert!(invocation(&["--port", "5", "serve"]).is_err());
    }

    #[test]
    fn the_other_commands_parse() {
        assert!(matches!(
            invocation(&["config", "check", "--role", "worker"]).unwrap(),
            Invocation::ConfigCheck {
                config: None,
                role: ServerRole::Worker
            }
        ));
        assert!(matches!(
            invocation(&["hash-password", "--iterations", "600000"]).unwrap(),
            Invocation::HashPassword(600000)
        ));
        assert!(matches!(
            invocation(&["completions", "bash"]).unwrap(),
            Invocation::Completions(clap_complete::Shell::Bash)
        ));
    }

    /// `arneb config check` runs the start's checks: a bad value fails it,
    /// and a good file passes.
    #[test]
    fn config_check_reports_what_a_start_would_refuse() {
        let dir = tempfile::tempdir().unwrap();
        let good = dir.path().join("good.toml");
        std::fs::write(&good, "port = 15999\n").unwrap();
        config_check(Some(&good), ServerRole::Standalone).unwrap();

        let bad = dir.path().join("bad.toml");
        std::fs::write(
            &bad,
            "[[tables]]\nname = \"t\"\npath = \"/x.csv\"\nformat = \"xlsx\"\n",
        )
        .unwrap();
        let err = config_check(Some(&bad), ServerRole::Standalone).unwrap_err();
        assert!(format!("{err:#}").contains("xlsx"), "{err:#}");

        let missing_rules = dir.path().join("rules.toml");
        std::fs::write(
            &missing_rules,
            "[access_control]\nrules_file = \"/nonexistent/rules.json\"\n",
        )
        .unwrap();
        let err = config_check(Some(&missing_rules), ServerRole::Standalone).unwrap_err();
        assert!(format!("{err:#}").contains("access"), "{err:#}");
    }

    /// The `[[tables]]` refusals are pure and run before the state store is
    /// written, so a first start refused by one does not mark it seeded.
    #[test]
    fn file_tables_are_checked_before_anything_is_written() {
        let tables = |toml_text: &str| -> Vec<config::TableConfig> {
            #[derive(serde::Deserialize)]
            struct T {
                tables: Vec<config::TableConfig>,
            }
            toml::from_str::<T>(toml_text).unwrap().tables
        };
        let ok = tables(
            "[[tables]]\nname = \"a\"\npath = \"/a.parquet\"\nformat = \"parquet\"\n\
             [[tables]]\nname = \"b\"\npath = \"/b.csv\"\nformat = \"csv\"\n\
             schema = [{name = \"x\", type = \"int64\"}]\n\
             [[tables]]\nname = \"d\"\npath = \"/d\"\nformat = \"delta\"\n\
             [[tables]]\nname = \"h\"\npath = \"/h\"\nformat = \"hudi\"",
        );
        let parsed = parse_file_tables(&ok).unwrap();
        assert_eq!(parsed.len(), 4);
        assert_eq!(parsed[2].1, TableFormat::Delta);
        assert_eq!(parsed[3].1, TableFormat::Hudi);
        assert!(parsed[0].2.is_none() && parsed[1].2.as_ref().unwrap().len() == 1);
        for (bad, says) in [
            (
                "[[tables]]\nname = \"a\"\npath = \"/a\"\nformat = \"orc\"",
                "unsupported table format 'orc'",
            ),
            (
                "[[tables]]\nname = \"b\"\npath = \"/b\"\nformat = \"csv\"",
                "requires an explicit schema",
            ),
            (
                "[[tables]]\nname = \"d\"\npath = \"/d\"\nformat = \"delta\"\n\
                 schema = [{name = \"x\", type = \"int64\"}]",
                "Delta table 'd' takes no schema",
            ),
            (
                "[[tables]]\nname = \"h\"\npath = \"/h\"\nformat = \"hudi\"\n\
                 schema = [{name = \"x\", type = \"int64\"}]",
                "Hudi table 'h' takes no schema",
            ),
            (
                "[[tables]]\nname = \"b\"\npath = \"/b\"\nformat = \"csv\"\n\
                 schema = [{name = \"x\", type = \"nope\"}]",
                "invalid type 'nope'",
            ),
        ] {
            let e = format!("{:#}", parse_file_tables(&tables(bad)).unwrap_err());
            assert!(e.contains(says), "{e}");
        }
    }

    fn empty_live() -> Arc<catalogs::LiveCatalogs> {
        catalogs::LiveCatalogs::new(
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
            config::StorageConfig::default(),
        )
    }

    /// Ruling R1: a coordinator's catalog generation is never 0, which a
    /// fresh worker holds, so every worker pulls on its first heartbeat.
    #[tokio::test]
    async fn coordinator_catalog_generation_is_never_zero() {
        let live = empty_live();
        load_config_catalogs(&live, &[]).await;
        assert_eq!(live.generation(), 1, "config-built set, no state store");

        let store = arneb_state::StateStore::open(None).unwrap();
        let live = empty_live();
        load_stored_catalogs(&store, &live, &[], false)
            .await
            .unwrap();
        assert!(store.seeded().catalogs);
        assert_eq!(live.generation(), 1, "seeded state with zero catalogs");
        // A later start keeps the stored generation.
        let live = empty_live();
        load_stored_catalogs(&store, &live, &[], false)
            .await
            .unwrap();
        assert_eq!(live.generation(), store.catalogs().0);
        assert!(live.generation() >= 1);
    }

    /// Ruling R4: with a state store open (coordinator or standalone under
    /// password auth) the catalogs come from the store, so a runtime-created
    /// catalog wins over the config; without one, from the config at
    /// generation 1.
    #[tokio::test]
    async fn catalogs_load_from_the_state_store_when_one_is_open() {
        let config_spec: config::CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "from_cfg", "type": "mysql"
        }))
        .unwrap();
        let store = arneb_state::StateStore::open(None).unwrap();
        // First start seeds the (unbuildable) config catalog into the store.
        let live = empty_live();
        load_catalogs(
            Some(&store),
            &live,
            std::slice::from_ref(&config_spec),
            false,
        )
        .await
        .unwrap();
        assert!(store.seeded().catalogs);
        assert_eq!(store.catalogs().1.len(), 1);
        // A runtime change replaces it; the next start serves the store's
        // set (empty) and its generation, not the config's.
        let g = store.remove_catalog("from_cfg").unwrap();
        let live = empty_live();
        load_catalogs(
            Some(&store),
            &live,
            std::slice::from_ref(&config_spec),
            false,
        )
        .await
        .unwrap();
        assert_eq!(live.generation(), g);
        assert!(
            store.catalogs().1.is_empty(),
            "the store wins; nothing re-seeded"
        );
        // No store: the config path at generation 1.
        let live = empty_live();
        load_catalogs(None, &live, &[], false).await.unwrap();
        assert_eq!(live.generation(), 1);
    }

    /// runtime-config D2: `--reseed-state` re-seeds every object at
    /// startup: a runtime catalog is replaced by the config's, runtime
    /// rules by the rules file, and the stored settings are cleared.
    #[tokio::test]
    async fn cli_reseed_state_covers_catalogs_and_rules() {
        let config_spec: config::CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "from_cfg", "type": "mysql"
        }))
        .unwrap();
        let store = arneb_state::StateStore::open(None).unwrap();
        let live = empty_live();
        load_catalogs(
            Some(&store),
            &live,
            std::slice::from_ref(&config_spec),
            false,
        )
        .await
        .unwrap();
        // Runtime changes: a new catalog, the config one dropped, rules set,
        // settings stored.
        store.remove_catalog("from_cfg").unwrap();
        store
            .put_catalog(arneb_state::CatalogRecord {
                name: "runtime".into(),
                spec: serde_json::json!({"name": "runtime", "type": "mysql"}),
                from_config: false,
            })
            .unwrap();
        let runtime_rules = r#"{"catalogs":[{"allow":"all"}]}"#;
        store
            .set_access_rules(Some(arneb_state::StoredRules {
                json: runtime_rules.into(),
                from_config: false,
            }))
            .unwrap();
        store.set_slow_query_threshold_ms(5).unwrap();

        // A start without --reseed-state keeps them all.
        let config: config::AppConfig =
            toml::from_str("[[catalogs]]\nname = \"from_cfg\"\ntype = \"mysql\"\n").unwrap();
        let standalone = ServerRole::Standalone;
        prepare_state_store(&store, &config, &[], &standalone, false, false).unwrap();
        let live = empty_live();
        load_catalogs(
            Some(&store),
            &live,
            std::slice::from_ref(&config_spec),
            false,
        )
        .await
        .unwrap();
        let no_rules = config::AccessControlConfig::default();
        config::resolve_access_rules(&no_rules, Some(&store), false, None).unwrap();
        let names = |s: &arneb_state::StateStore| -> Vec<(String, bool)> {
            s.catalogs()
                .1
                .into_iter()
                .map(|c| (c.name, c.from_config))
                .collect()
        };
        assert_eq!(names(&store), vec![("runtime".to_owned(), false)]);
        assert!(store.access_rules().is_some());
        assert_eq!(store.slow_query_threshold_ms(), Some(5));

        // --reseed-state restores the config for all of them, in one write;
        // the loaders then run without re-seeding, as in `run`.
        let before = store.catalogs().0;
        prepare_state_store(&store, &config, &[], &standalone, false, true).unwrap();
        assert_eq!(store.catalogs().0, before + 1, "one catalog write");
        let live = empty_live();
        load_catalogs(
            Some(&store),
            &live,
            std::slice::from_ref(&config_spec),
            false,
        )
        .await
        .unwrap();
        let resolved = config::resolve_access_rules(&no_rules, Some(&store), false, None).unwrap();
        assert_eq!(names(&store), vec![("from_cfg".to_owned(), true)]);
        assert_eq!(live.generation(), store.catalogs().0);
        assert_eq!(store.access_rules(), None, "no rules file: no rules");
        assert!(resolved.handle.current().is_none());
        assert_eq!(store.slow_query_threshold_ms(), None);
    }

    /// Everything a startup could write, to compare before and after.
    fn observed(store: &arneb_state::StateStore) -> String {
        format!(
            "{:?} {:?} {:?} {:?} {:?}",
            store.list_users(),
            store.catalogs(),
            store.access_rules(),
            store.slow_query_threshold_ms(),
            store.seeded()
        )
    }

    /// I1: the cluster-secret refusal runs before anything is stored, so
    /// removing the secret from the config and restarting starts; a secret
    /// already stored names the ways out.
    #[tokio::test]
    async fn exposure_refusal_writes_nothing_so_removing_the_secret_works() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state.json");
        let with_secret: config::AppConfig = toml::from_str(
            "[[catalogs]]\nname = \"pg\"\ntype = \"postgresql\"\n\
             connection_url = \"postgresql://u@127.0.0.1:1/db\"\npassword = \"pw-Zx9\"\n",
        )
        .unwrap();
        let coordinator = ServerRole::Coordinator;
        let alice = vec![(
            "alice".to_owned(),
            arneb_protocol::ScramVerifier::from_password("pw", b"0123456789abcdef", 4096),
        )];
        let store = arneb_state::StateStore::open(Some(&path)).unwrap();
        let e = prepare_state_store(&store, &with_secret, &alice, &coordinator, false, false)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("catalog 'pg': password") && !e.contains("pw-Zx9"),
            "{e}"
        );
        assert!(!path.exists(), "nothing was written");
        assert!(store.list_users().is_empty());
        drop(store);

        // The operator removes the password and restarts.
        let without: config::AppConfig = toml::from_str(
            "[[catalogs]]\nname = \"pg\"\ntype = \"postgresql\"\n\
             connection_url = \"postgresql://u@127.0.0.1:1/db\"\n",
        )
        .unwrap();
        let store = arneb_state::StateStore::open(Some(&path)).unwrap();
        prepare_state_store(&store, &without, &alice, &coordinator, false, false).unwrap();
        let live = empty_live();
        load_catalogs(Some(&store), &live, &without.catalogs, false)
            .await
            .unwrap();
        assert!(store.catalogs().1[0].spec["password"].is_null());
        assert_eq!(store.list_users().len(), 1);

        // A secret that is already stored: the message names the way out
        // through the state store.
        let config_specs = vec![(
            "pg".to_owned(),
            serde_json::to_value(&with_secret.catalogs[0]).unwrap(),
        )];
        store.seed_catalogs(&config_specs, true).unwrap();
        let e = prepare_state_store(&store, &without, &alice, &coordinator, false, false)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("--reseed-state") && e.contains("state store"),
            "{e}"
        );
        // With a cluster secret both start.
        prepare_state_store(&store, &with_secret, &alice, &coordinator, true, false).unwrap();
    }

    /// I2: `--reseed-state` with a typo in the rules file refuses before any
    /// write, so users, tokens, catalogs, rules and settings are untouched.
    #[tokio::test]
    async fn reseed_with_a_bad_rules_file_leaves_the_state_untouched() {
        let tmp = tempfile::tempdir().unwrap();
        let rules = tmp.path().join("rules.json");
        std::fs::write(&rules, "{not json").unwrap();
        let config: config::AppConfig = toml::from_str(&format!(
            "[access_control]\nrules_file = {:?}\n[[catalogs]]\nname = \"lake\"\n\
             type = \"hive\"\nmetastore_uri = \"h:9083\"\n",
            rules.display().to_string()
        ))
        .unwrap();
        let store = arneb_state::StateStore::open(Some(&tmp.path().join("state.json"))).unwrap();
        let v =
            |pw: &str| arneb_protocol::ScramVerifier::from_password(pw, b"0123456789abcdef", 4096);
        store
            .seed_users(&[("alice".to_owned(), v("a"))], false)
            .unwrap();
        store.seed_catalogs(&[], false).unwrap();
        store.seed_rules(None, false).unwrap();
        store
            .set_access_rules(Some(arneb_state::StoredRules {
                json: r#"{"catalogs":[{"allow":"all"}]}"#.into(),
                from_config: false,
            }))
            .unwrap();
        store.set_slow_query_threshold_ms(5).unwrap();
        let before = observed(&store);
        let role = ServerRole::Coordinator;
        let users = vec![("bob".to_owned(), v("b"))];
        assert!(prepare_state_store(&store, &config, &users, &role, true, true).is_err());
        assert_eq!(observed(&store), before);

        // Stored runtime rules that no longer parse refuse before any write.
        let good = r#"{"catalogs":[{"allow":"all"}]}"#;
        std::fs::write(&rules, good).unwrap();
        let runtime_bad = arneb_state::StateStore::open(None).unwrap();
        runtime_bad.seed_rules(Some(good), false).unwrap();
        runtime_bad
            .set_access_rules(Some(arneb_state::StoredRules {
                json: r#"{"bogus_section":[]}"#.into(),
                from_config: false,
            }))
            .unwrap();
        let untouched = observed(&runtime_bad);
        let e = prepare_state_store(&runtime_bad, &config, &users, &role, true, false)
            .unwrap_err()
            .to_string();
        assert!(e.contains("state store"), "{e}");
        assert_eq!(observed(&runtime_bad), untouched);

        // A rules file edited since its seed while the rules were changed at
        // runtime refuses a plain start before any write, too.
        std::fs::write(&rules, r#"{"catalogs":[{"allow":"none"}]}"#).unwrap();
        let e = prepare_state_store(&store, &config, &users, &role, true, false)
            .unwrap_err()
            .to_string();
        assert!(e.contains("--reseed-state") && e.contains("users"), "{e}");
        assert_eq!(observed(&store), before);

        // Fixed: the re-seed replaces everything.
        prepare_state_store(&store, &config, &users, &role, true, true).unwrap();
        assert_eq!(store.list_users()[0].name, "bob");
        assert_eq!(store.catalogs().1[0].name, "lake");
        assert!(!store.rules_changed_at_runtime());
        assert_eq!(store.slow_query_threshold_ms(), None);
    }

    /// A coordinator without a `[cluster] secret` refuses to serve a catalog
    /// secret, built or not, including global `[storage]` keys merged into
    /// hive specs; a secret or another role changes nothing.
    #[test]
    fn coordinator_without_cluster_secret_refuses_served_secrets() {
        let with_password: config::CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "pg", "type": "postgresql",
            "connection_url": "postgresql://u@127.0.0.1:1/db", "password": "pw-Zx9"
        }))
        .unwrap();
        let none = config::StorageConfig::default();
        let served = std::slice::from_ref(&with_password);
        let e = check_catalog_exposure(&ServerRole::Coordinator, false, &none, served, false, 9090)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("[cluster] secret") && e.contains("catalog 'pg': password"),
            "{e}"
        );
        assert!(!e.contains("pw-Zx9"), "the error names fields, not values");
        for (role, secret) in [
            (ServerRole::Coordinator, true),
            (ServerRole::Worker, false),
            (ServerRole::Standalone, false),
        ] {
            check_catalog_exposure(&role, secret, &none, served, false, 9090).unwrap();
        }
        let hive: config::CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "lake", "type": "hive", "metastore_uri": "h:9083"
        }))
        .unwrap();
        let keys: config::StorageConfig = serde_json::from_value(serde_json::json!({
            "s3": {"secret_access_key": "k"}
        }))
        .unwrap();
        let e = check_catalog_exposure(
            &ServerRole::Coordinator,
            false,
            &keys,
            std::slice::from_ref(&hive),
            false,
            9090,
        )
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("catalog 'lake': storage.s3.secret_access_key"),
            "{e}"
        );
        check_catalog_exposure(&ServerRole::Coordinator, false, &none, &[hive], false, 9090)
            .unwrap();
        // Round 5: a URL that fails validation but holds no password does
        // not stop the start (the failed build is a WARN); one that may
        // hold a password still does.
        let pg = |url: &str| -> config::CatalogConfig {
            serde_json::from_value(serde_json::json!({
                "name": "pg", "type": "postgresql", "connection_url": url
            }))
            .unwrap()
        };
        for url in [
            "postgresql://db/x?sslmod=require",
            "POSTGRESQL://db/x",
            "postgresql://db/x?sslmode=require&&",
            "postgresql://db:5432/x?user=a@b",
        ] {
            check_catalog_exposure(
                &ServerRole::Coordinator,
                false,
                &none,
                &[pg(url)],
                false,
                9090,
            )
            .unwrap_or_else(|e| panic!("{url}: {e}"));
        }
        for url in [
            "postgresql://db/x?sslmod=require&password=Qz7",
            // Round 6: refused URLs whose password the earlier rule missed.
            "postgresql://db/x?sslmode&password=hunter2",
            "postgresql://app:1234/56@db/x",
            "postgresql://db/x?PASSWORD=hunter2",
        ] {
            let e = check_catalog_exposure(
                &ServerRole::Coordinator,
                false,
                &none,
                &[pg(url)],
                false,
                9090,
            )
            .unwrap_err()
            .to_string();
            assert!(
                e.contains("catalog 'pg': connection_url password"),
                "{url}: {e}"
            );
            assert!(!e.contains("hunter2") && !e.contains("1234/56"), "{e}");
        }
    }

    /// The default catalog follows the served catalogs: the first config
    /// entry while it is served, else the first served name, else file or
    /// memory; the schema is the chosen catalog's.
    #[test]
    fn default_catalog_comes_from_the_served_catalogs() {
        let spec = |name: &str, kind: &str| -> config::CatalogConfig {
            serde_json::from_value(serde_json::json!({
                "name": name, "type": kind,
                "metastore_uri": "h:9083", "connection_url": "postgresql://u@h/db"
            }))
            .unwrap()
        };
        let pair = |c: &str, s: &str| (c.to_owned(), s.to_owned());
        let config = vec![spec("lake", "hive"), spec("pg", "postgresql")];
        assert_eq!(
            default_catalog_and_schema(&config, &config, false),
            pair("lake", "default")
        );
        // The config's first catalog was dropped at runtime: the first
        // served catalog by name, with its schema.
        let served = vec![spec("zeta", "hive"), spec("pg", "postgresql")];
        assert_eq!(
            default_catalog_and_schema(&config, &served, true),
            pair("pg", "public")
        );
        // Created at runtime with no config catalogs at all.
        assert_eq!(
            default_catalog_and_schema(&[], &served, false),
            pair("pg", "public")
        );
        assert_eq!(
            default_catalog_and_schema(&config, &[], true),
            pair("file", "default")
        );
        assert_eq!(
            default_catalog_and_schema(&[], &[], false),
            pair("memory", "default")
        );

        // The served specs: the state store's once seeded, the config's on
        // a seeding start or without a store.
        let store = arneb_state::StateStore::open(None).unwrap();
        let names = |specs: Vec<config::CatalogConfig>| -> Vec<String> {
            specs.into_iter().map(|s| s.name).collect()
        };
        assert_eq!(
            names(served_catalog_specs(Some(&store), &config, false)),
            ["lake", "pg"]
        );
        store
            .seed_catalogs(
                &[(
                    "zeta".into(),
                    serde_json::to_value(spec("zeta", "hive")).unwrap(),
                )],
                false,
            )
            .unwrap();
        assert_eq!(
            names(served_catalog_specs(Some(&store), &config, false)),
            ["zeta"]
        );
        assert_eq!(
            names(served_catalog_specs(Some(&store), &config, true)),
            ["lake", "pg"]
        );
        assert_eq!(
            names(served_catalog_specs(None, &config, false)),
            ["lake", "pg"]
        );
    }

    /// runtime-config D8: workers ignore their own `[[catalogs]]`; they
    /// start empty at generation 0 and take the coordinator's set.
    #[tokio::test]
    async fn worker_ignores_config_catalogs() {
        let spec: config::CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "lake", "type": "hive", "metastore_uri": "127.0.0.1:1"
        }))
        .unwrap();
        let live = empty_live();
        let ignored = start_worker_catalogs(&live, std::slice::from_ref(&spec));
        assert_eq!(ignored, vec!["lake".to_string()]);
        assert!(live.specs().is_empty());
        assert_eq!(live.generation(), 0);
        assert!(start_worker_catalogs(&live, &[]).is_empty());
    }

    /// runtime-config D8, Review Focus 4: a worker whose applied generation
    /// (0) differs from the coordinator's (3) pulls once and records 3; a
    /// second heartbeat naming 3 does not pull.
    #[tokio::test]
    async fn heartbeat_generation_mismatch_pulls() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let fetches = Arc::new(AtomicUsize::new(0));
        let f = fetches.clone();
        let mut state = arneb_rpc::FlightState::with_heartbeat_callback(Arc::new(|_| {
            Ok(arneb_rpc::HeartbeatReply {
                catalog_generation: Some(3),
                catalog_epoch: None,
            })
        }));
        state.set_catalog_source(Arc::new(move || {
            f.fetch_add(1, Ordering::SeqCst);
            arneb_rpc::CatalogSet {
                epoch: 0,
                generation: 3,
                catalogs: vec![],
                ..Default::default()
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state));

        let target = HeartbeatTarget::new(
            addr.clone(),
            arneb_rpc::HeartbeatMessage::new("w1".into(), "http://localhost:1".into(), 8),
        );
        let live = empty_live();
        let puller = catalogs::CatalogPuller::from_coordinator(addr, live.clone());
        for _ in 0..2 {
            let reply = target
                .send(arneb_rpc::WorkerState::Active)
                .await
                .expect("heartbeat reply");
            puller.after_heartbeat(&reply).await;
        }
        assert!(target.coordinator_silent_for() < std::time::Duration::from_secs(5));
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        assert_eq!(live.generation(), 3);
    }

    /// A worker with one query on it: task `query.1.0` tracked with the
    /// coordinator epoch `epoch`, its body finished at once (only its
    /// output is left) or still running.
    async fn drain_fixture(
        epoch: u64,
        finished: bool,
    ) -> (
        task_manager::TaskManager,
        arneb_common::QueryId,
        tokio::task::JoinHandle<()>,
    ) {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let tasks = task_manager::TaskManager::new(
            arneb_rpc::FlightState::new(),
            Arc::new(arneb_catalog::CatalogManager::new("memory", "default")),
            Arc::new(arneb_connectors::ConnectorRegistry::new()),
            Arc::new(UnboundedMemoryPool::new()),
        );
        let query = arneb_common::QueryId::new();
        let body = if finished {
            tokio::spawn(async {})
        } else {
            tokio::spawn(tokio::time::sleep(std::time::Duration::from_secs(3600)))
        };
        assert!(tasks.track_with_epoch(
            query,
            &format!("{query}.1.0"),
            body.abort_handle(),
            Some(epoch)
        ));
        if finished {
            tokio::task::yield_now().await;
            assert!(body.is_finished());
        }
        (tasks, query, body)
    }

    /// A heartbeat target whose coordinator answers every second (as the
    /// heartbeat loop records it), with `epoch`, or with the second epoch
    /// of `restart` once its delay has passed (a restarted coordinator).
    fn answering_coordinator(
        epoch: u64,
        restart: Option<(std::time::Duration, u64)>,
    ) -> HeartbeatTarget {
        let target = HeartbeatTarget::new(
            "http://127.0.0.1:1".into(),
            arneb_rpc::HeartbeatMessage::new("w1".into(), "http://localhost:1".into(), 8),
        );
        target.record_coordinator_epoch(epoch);
        let beats = target.clone();
        tokio::spawn(async move {
            let start = tokio::time::Instant::now();
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                *beats.last_answer.lock().unwrap() = tokio::time::Instant::now();
                if let Some((after, new_epoch)) = restart {
                    if start.elapsed() >= after {
                        beats.record_coordinator_epoch(new_epoch);
                    }
                }
            }
        });
        target
    }

    const SETTLE: std::time::Duration = std::time::Duration::from_secs(2);
    const HEARTBEAT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
    const DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

    /// #181: a draining worker whose coordinator is gone (no heartbeat
    /// answered) stops waiting for `release_query` of its finished output
    /// at the heartbeat timeout, well before the drain timeout.
    #[tokio::test(start_paused = true)]
    async fn drain_ends_at_the_heartbeat_timeout_when_the_coordinator_is_gone() {
        let (tasks, _query, _body) = drain_fixture(7, true).await;
        let target = HeartbeatTarget::new(
            "http://127.0.0.1:1".into(),
            arneb_rpc::HeartbeatMessage::new("w1".into(), "http://localhost:1".into(), 8),
        );
        target.record_coordinator_epoch(7);
        let start = tokio::time::Instant::now();
        let outcome = drain_wait(&target, &tasks, SETTLE, HEARTBEAT_TIMEOUT, DRAIN_TIMEOUT).await;
        assert_eq!(outcome, drain::DrainOutcome::CoordinatorGone(1));
        assert_eq!(start.elapsed(), HEARTBEAT_TIMEOUT);
    }

    /// #181: a coordinator that restarts within the heartbeat timeout
    /// answers again under a new epoch. The finished output of the old
    /// coordinator's query is released at the next poll, so the drain ends
    /// then, not at the drain timeout.
    #[tokio::test(start_paused = true)]
    async fn drain_releases_finished_outputs_of_a_restarted_coordinator() {
        let (tasks, _query, _body) = drain_fixture(7, true).await;
        let target = answering_coordinator(7, Some((std::time::Duration::from_secs(4), 9)));
        let start = tokio::time::Instant::now();
        let outcome = drain_wait(&target, &tasks, SETTLE, HEARTBEAT_TIMEOUT, DRAIN_TIMEOUT).await;
        assert_eq!(outcome, drain::DrainOutcome::Idle);
        let waited = start.elapsed();
        assert!(
            waited >= std::time::Duration::from_secs(4)
                && waited <= std::time::Duration::from_secs(5),
            "{waited:?}"
        );
        assert_eq!(tasks.active_queries(), 0);
    }

    /// #181: a task of the old coordinator's query that is still running
    /// keeps the drain waiting; once it finishes, its output is released.
    #[tokio::test(start_paused = true)]
    async fn drain_keeps_waiting_for_a_running_task_of_a_restarted_coordinator() {
        let (tasks, _query, body) = drain_fixture(7, false).await;
        let target = answering_coordinator(7, Some((std::time::Duration::from_secs(1), 9)));
        let stopper = body.abort_handle();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            stopper.abort();
        });
        let start = tokio::time::Instant::now();
        let outcome = drain_wait(&target, &tasks, SETTLE, HEARTBEAT_TIMEOUT, DRAIN_TIMEOUT).await;
        assert_eq!(outcome, drain::DrainOutcome::Idle);
        let waited = start.elapsed();
        assert!(
            waited >= std::time::Duration::from_secs(30)
                && waited <= std::time::Duration::from_secs(31),
            "{waited:?}"
        );
    }

    /// #181: a coordinator that answers under the same epoch still owns
    /// the query, so the drain waits for its `release_query` (here at
    /// 30 s), and without one, for the drain timeout.
    #[tokio::test(start_paused = true)]
    async fn drain_waits_for_release_while_the_same_coordinator_answers() {
        let (tasks, query, _body) = drain_fixture(7, true).await;
        let target = answering_coordinator(7, None);
        let releaser = tasks.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            releaser.release_query(query);
        });
        let start = tokio::time::Instant::now();
        let outcome = drain_wait(&target, &tasks, SETTLE, HEARTBEAT_TIMEOUT, DRAIN_TIMEOUT).await;
        assert_eq!(outcome, drain::DrainOutcome::Idle);
        let waited = start.elapsed();
        assert!(
            waited >= std::time::Duration::from_secs(30)
                && waited <= std::time::Duration::from_secs(31),
            "{waited:?}"
        );

        let (tasks, _query, _body) = drain_fixture(7, true).await;
        let target = answering_coordinator(7, None);
        let start = tokio::time::Instant::now();
        let outcome = drain_wait(&target, &tasks, SETTLE, HEARTBEAT_TIMEOUT, DRAIN_TIMEOUT).await;
        assert_eq!(outcome, drain::DrainOutcome::TimedOut(1));
        assert_eq!(start.elapsed(), DRAIN_TIMEOUT);
    }

    /// #181: an epoch is abandoned only once it answered and a different
    /// one answered after it, whatever their order by size.
    #[test]
    fn answered_epochs_mark_only_replaced_coordinators() {
        let mut epochs = AnsweredEpochs::default();
        assert!(!epochs.is_abandoned(9), "nothing answered yet");
        epochs.record(0);
        assert_eq!(epochs.last, None, "an answer without an epoch");
        epochs.record(9);
        assert!(!epochs.is_abandoned(9), "the coordinator answering now");
        assert!(
            !epochs.is_abandoned(5),
            "never answered: a new coordinator's task"
        );
        assert!(
            !epochs.is_abandoned(12),
            "never answered: a new coordinator's task"
        );
        // Restarted with a clock behind the old one.
        epochs.record(5);
        assert!(epochs.is_abandoned(9), "replaced");
        assert!(!epochs.is_abandoned(5));
        // Restarted again, now ahead.
        epochs.record(12);
        assert!(epochs.is_abandoned(9) && epochs.is_abandoned(5));
        assert!(!epochs.is_abandoned(12));
    }

    /// #181: epochs come from the wall clock, so a coordinator restarted on
    /// a clock that is behind answers with a smaller epoch than the old
    /// one. Its queries are not abandoned: a draining worker keeps their
    /// finished outputs for its `release_query` (here at 30 s) instead of
    /// releasing them as if planned by an older coordinator.
    #[tokio::test(start_paused = true)]
    async fn drain_keeps_outputs_of_a_coordinator_restarted_with_a_smaller_epoch() {
        let (tasks, query, _body) = drain_fixture(5, true).await;
        let target = answering_coordinator(9, Some((std::time::Duration::from_secs(1), 5)));
        let releaser = tasks.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            releaser.release_query(query);
        });
        let start = tokio::time::Instant::now();
        let outcome = drain_wait(&target, &tasks, SETTLE, HEARTBEAT_TIMEOUT, DRAIN_TIMEOUT).await;
        assert_eq!(outcome, drain::DrainOutcome::Idle);
        let waited = start.elapsed();
        assert!(
            waited >= std::time::Duration::from_secs(30)
                && waited <= std::time::Duration::from_secs(31),
            "released before the new coordinator did: {waited:?}"
        );
    }

    /// Only an answered heartbeat resets how long the coordinator has been
    /// silent, which ends a drain once it reaches the heartbeat timeout.
    #[tokio::test]
    async fn only_an_answered_heartbeat_resets_the_coordinator_silence() {
        // Nothing listens on this port.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let target = HeartbeatTarget::new(
            addr,
            arneb_rpc::HeartbeatMessage::new("w1".into(), "http://localhost:1".into(), 8),
        );
        let before = target.coordinator_silent_for();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(target
            .send(arneb_rpc::WorkerState::Draining)
            .await
            .is_none());
        assert!(target.coordinator_silent_for() > before);
        assert!(target.coordinator_silent_for() >= std::time::Duration::from_millis(50));

        let other = target.clone();
        *other.last_answer.lock().unwrap() =
            tokio::time::Instant::now() - std::time::Duration::from_secs(60);
        assert!(
            target.coordinator_silent_for() >= std::time::Duration::from_secs(60),
            "clones share it"
        );
    }

    /// A coordinator Flight server serving `set` (its heartbeat reply
    /// follows it), counting `get_catalogs` calls. Returns its address.
    async fn fake_coordinator(
        set: Arc<std::sync::Mutex<arneb_rpc::CatalogSet>>,
        fetches: Arc<std::sync::atomic::AtomicUsize>,
    ) -> String {
        let s = set.clone();
        let mut state = arneb_rpc::FlightState::with_heartbeat_callback(Arc::new(move |_| {
            let s = s.lock().unwrap();
            Ok(arneb_rpc::HeartbeatReply {
                catalog_generation: Some(s.generation),
                catalog_epoch: Some(s.epoch),
            })
        }));
        state.set_catalog_source(Arc::new(move || {
            fetches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            set.lock().unwrap().clone()
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state));
        addr
    }

    fn memory_built() -> catalogs::BuiltCatalog {
        let catalog = Arc::new(MemoryCatalog::new());
        catalogs::BuiltCatalog {
            provider: catalog.clone(),
            connector: Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        }
    }

    /// Ruling R6: a coordinator restarted with a lower generation (new
    /// epoch, e.g. an in-memory state) is followed within one heartbeat;
    /// so is a no-store coordinator restarted with a changed config (new
    /// epoch, generation 1 again).
    #[tokio::test]
    async fn coordinator_restart_with_a_new_epoch_converges() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let lake: config::CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "lake", "type": "hive", "metastore_uri": "127.0.0.1:1"
        }))
        .unwrap();
        let set = Arc::new(std::sync::Mutex::new(arneb_rpc::CatalogSet {
            epoch: 100,
            generation: 5,
            catalogs: vec![serde_json::to_value(&lake).unwrap()],
            ..Default::default()
        }));
        let fetches = Arc::new(AtomicUsize::new(0));
        let addr = fake_coordinator(set.clone(), fetches.clone()).await;
        let target = HeartbeatTarget::new(
            addr.clone(),
            arneb_rpc::HeartbeatMessage::new("w1".into(), "http://localhost:1".into(), 8),
        );
        let live = empty_live();
        // The worker already holds (100, 5) with `lake` installed.
        live.install(lake.clone(), memory_built());
        let held = set.lock().unwrap().clone();
        live.apply_remote(held).await;
        assert_eq!((live.epoch(), live.generation()), (100, 5));
        let puller = catalogs::CatalogPuller::from_coordinator(addr, live.clone());
        let beat = || async {
            let reply = target.send(arneb_rpc::WorkerState::Active).await.unwrap();
            puller.after_heartbeat(&reply).await
        };
        assert!(!beat().await, "in sync: no pull");
        assert_eq!(target.answered_epochs().last, Some(100));

        // Restart with an in-memory state: new epoch, lower generation.
        *set.lock().unwrap() = arneb_rpc::CatalogSet {
            epoch: 200,
            generation: 2,
            catalogs: vec![],
            ..Default::default()
        };
        assert!(beat().await);
        assert_eq!(
            target.answered_epochs().last,
            Some(200),
            "the drain sees the restart"
        );
        assert_eq!((live.epoch(), live.generation()), (200, 2));
        assert!(live.specs().is_empty(), "the whole set was replaced");
        assert!(!beat().await, "converged");

        // A no-store coordinator: generation 1 at every start, new epoch,
        // changed config (`lake` back).
        *set.lock().unwrap() = arneb_rpc::CatalogSet {
            epoch: 300,
            generation: 1,
            catalogs: vec![serde_json::to_value(&lake).unwrap()],
            ..Default::default()
        };
        live.heartbeat_epoch(250);
        live.apply_remote(arneb_rpc::CatalogSet {
            epoch: 250,
            generation: 1,
            catalogs: vec![],
            ..Default::default()
        })
        .await;
        assert_eq!((live.epoch(), live.generation()), (250, 1));
        assert!(beat().await, "same generation, new epoch: pulls");
        assert_eq!((live.epoch(), live.generation()), (300, 1));
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
    }

    /// Rulings R6, R7: a push from the same epoch that is not newer is
    /// acknowledged and changes nothing; an applied push whose catalogs
    /// fail to build is Ok and lists them by name.
    #[tokio::test]
    async fn same_epoch_stale_push_is_ignored_and_failures_are_listed() {
        let live = empty_live();
        let push = |generation, catalogs| arneb_rpc::CatalogSet {
            epoch: 7,
            generation,
            catalogs,
            ..Default::default()
        };
        assert!(apply_pushed_catalogs(&live, None, push(5, vec![]))
            .await
            .unwrap()
            .is_empty());
        let bad = serde_json::json!({"name": "bad", "type": "mysql", "password": "s3cret"});
        let failed = apply_pushed_catalogs(&live, None, push(3, vec![bad.clone()]))
            .await
            .unwrap();
        assert!(failed.is_empty(), "stale: not applied, nothing built");
        assert_eq!(live.generation(), 5);
        let failed = apply_pushed_catalogs(&live, None, push(6, vec![bad]))
            .await
            .unwrap();
        assert_eq!(failed, vec!["bad".to_string()]);
        assert_eq!(live.generation(), 6);
    }

    /// Round 4: a push from another epoch than the one the last heartbeat
    /// named is refused with an error, so the coordinator that sent it
    /// never counts this worker as synced.
    #[tokio::test]
    async fn a_push_from_another_epoch_than_the_heartbeat_is_an_error() {
        let live = empty_live();
        live.heartbeat_epoch(400);
        let push = arneb_rpc::CatalogSet {
            epoch: 500,
            generation: 9,
            ..Default::default()
        };
        let e = apply_pushed_catalogs(&live, None, push).await.unwrap_err();
        assert!(e.contains("epoch 500") && e.contains("epoch 400"), "{e}");
        assert_eq!(live.generation(), 0);
    }

    /// Round 5: a coordinator restarted at the same address (new epoch)
    /// that pushes before this worker processed its heartbeat is accepted:
    /// one pull reaches it and follows its epoch. A push from an old
    /// coordinator stays refused, since the pull reaches the live one.
    #[tokio::test]
    async fn a_push_from_a_restarted_coordinator_is_checked_with_a_pull() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let live = empty_live();
        live.heartbeat_epoch(400);
        let lake = serde_json::json!({"name": "lake", "type": "mysql"});
        // What the coordinator's address serves: the restarted one.
        let served = arneb_rpc::CatalogSet {
            epoch: 500,
            generation: 2,
            catalogs: vec![lake.clone()],
            ..Default::default()
        };
        let fetches = Arc::new(AtomicUsize::new(0));
        let (n, target, set) = (fetches.clone(), live.clone(), served.clone());
        let puller = catalogs::CatalogPuller::new(live.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            let (live, set) = (target.clone(), set.clone());
            Box::pin(async move {
                live.observe_epoch(set.epoch, tokio::time::Instant::now());
                live.apply_remote(set).await;
                Ok(())
            })
        });
        let push = arneb_rpc::CatalogSet {
            epoch: 500,
            generation: 2,
            catalogs: vec![lake],
            ..Default::default()
        };
        let failed = apply_pushed_catalogs(&live, Some(&puller), push)
            .await
            .unwrap();
        assert_eq!(failed, vec!["lake".to_string()], "mysql does not build");
        assert_eq!(live.version(), (500, 2));
        assert_eq!(live.current_epoch(), 500);
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        // The old coordinator's delayed push: the pull reaches the live one.
        let zombie = arneb_rpc::CatalogSet {
            epoch: 400,
            generation: 9,
            ..Default::default()
        };
        let e = apply_pushed_catalogs(&live, Some(&puller), zombie)
            .await
            .unwrap_err();
        assert!(e.contains("epoch 400") && e.contains("epoch 500"), "{e}");
        assert_eq!(live.version(), (500, 2));
    }

    /// Sends one HTTP/1.1 request on `stream` and reads the status line.
    async fn request(stream: &mut tokio::net::TcpStream, path: &str) -> String {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};
        let req = format!("GET {path} HTTP/1.1\r\nhost: x\r\n\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut line = String::new();
        tokio::io::BufReader::new(stream)
            .read_line(&mut line)
            .await
            .unwrap();
        line
    }

    /// A web server spawned like `run` does, on an ephemeral port.
    async fn spawn_test_web(
        router: axum::Router,
    ) -> (
        std::net::SocketAddr,
        (
            tokio::sync::watch::Sender<bool>,
            tokio::task::JoinHandle<()>,
        ),
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            serve_until_stopped(listener, router, stopping)
                .await
                .unwrap();
        });
        (addr, (stop, task))
    }

    /// The shutdown lets a request in progress (an audited action, say)
    /// finish before the audit flush, instead of dropping the listener
    /// with the connection still serving.
    #[tokio::test]
    async fn the_web_shutdown_finishes_requests_in_progress() {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let entered = std::sync::Mutex::new(Some(entered_tx));
        let entered = std::sync::Arc::new(entered);
        let router = axum::Router::new().route(
            "/slow",
            axum::routing::get(move || {
                let entered = std::sync::Arc::clone(&entered);
                async move {
                    if let Some(tx) = entered.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    "done"
                }
            }),
        );
        let (addr, web) = spawn_test_web(router).await;
        let client = tokio::spawn(async move {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            request(&mut stream, "/slow").await
        });
        entered_rx.await.unwrap();
        let started = std::time::Instant::now();
        stop_web(Some(web), std::time::Duration::from_secs(5)).await;
        assert!(started.elapsed() >= std::time::Duration::from_millis(100));
        let status = client.await.unwrap();
        assert!(status.starts_with("HTTP/1.1 200"), "{status}");
        assert!(tokio::net::TcpStream::connect(addr).await.is_err());
    }

    /// A request that never finishes does not hold up the exit.
    #[tokio::test]
    async fn the_web_shutdown_wait_is_bounded() {
        let router = axum::Router::new().route(
            "/hang",
            axum::routing::get(futures::future::pending::<&str>),
        );
        let (addr, web) = spawn_test_web(router).await;
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        {
            use tokio::io::AsyncWriteExt as _;
            stream
                .write_all(b"GET /hang HTTP/1.1\r\nhost: x\r\n\r\n")
                .await
                .unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            stop_web(Some(web), std::time::Duration::from_millis(100)),
        )
        .await
        .expect("the web shutdown waited past its bound");
    }

    /// Which `tracing` target an [`enabled`] probe checks.
    #[derive(Clone, Copy)]
    enum Probe {
        /// `rmcp::service`, which logs tool results at debug.
        Service,
        /// `rmcp::transport`.
        Transport,
        /// A non-rmcp target.
        Other,
    }

    /// Whether `directives` enable `level` events of the `probe` target.
    fn enabled(directives: &str, probe: Probe, level: tracing::Level) -> bool {
        use tracing::Level;
        use tracing_subscriber::layer::SubscriberExt as _;
        let subscriber =
            tracing_subscriber::registry().with(tracing_subscriber::EnvFilter::new(directives));
        // `enabled!` needs constant targets and levels, hence the matches.
        tracing::subscriber::with_default(subscriber, || match (probe, level) {
            (Probe::Service, Level::DEBUG) => {
                tracing::enabled!(target: "rmcp::service", Level::DEBUG)
            }
            (Probe::Service, Level::INFO) => {
                tracing::enabled!(target: "rmcp::service", Level::INFO)
            }
            (Probe::Service, _) => tracing::enabled!(target: "rmcp::service", Level::WARN),
            (Probe::Transport, Level::DEBUG) => {
                tracing::enabled!(target: "rmcp::transport", Level::DEBUG)
            }
            (Probe::Transport, Level::INFO) => {
                tracing::enabled!(target: "rmcp::transport", Level::INFO)
            }
            (Probe::Transport, _) => tracing::enabled!(target: "rmcp::transport", Level::WARN),
            (Probe::Other, _) => tracing::enabled!(target: "arneb::other", Level::DEBUG),
        })
    }

    #[test]
    fn rmcp_is_capped_at_warn_unless_rust_log_targets_rmcp() {
        use tracing::Level;
        // Unset, invalid or empty RUST_LOG: global info, rmcp capped.
        for unset in [None, Some(""), Some("bogus=[[[")] {
            assert_eq!(log_filter_directives(unset, false), "info,rmcp=warn");
        }
        // A global debug level does not reach rmcp's result logging.
        let d = log_filter_directives(Some("debug"), false);
        assert_eq!(d, "debug,rmcp=warn");
        assert!(enabled(&d, Probe::Other, Level::DEBUG));
        assert!(!enabled(&d, Probe::Service, Level::DEBUG));
        // Nor its per-request info lines; its warnings (rejected Origin or
        // Host) still log.
        assert!(!enabled(&d, Probe::Service, Level::INFO));
        assert!(enabled(&d, Probe::Service, Level::WARN));
        // A directive on the `rmcp` target itself is the operator opting in.
        for opted in ["debug,rmcp=debug", "rmcp[x]=debug", "rmcp"] {
            assert_eq!(log_filter_directives(Some(opted), false), opted);
        }
        assert!(enabled("debug,rmcp=debug", Probe::Service, Level::DEBUG));
        // #217 review: a directive on an rmcp module keeps the cap for the
        // rest of rmcp, and still applies to its module.
        let d = log_filter_directives(Some("debug,rmcp::transport=warn"), false);
        assert_eq!(d, "debug,rmcp::transport=warn,rmcp=warn");
        assert!(!enabled(&d, Probe::Service, Level::DEBUG));
        assert!(!enabled(&d, Probe::Service, Level::INFO));
        assert!(enabled(&d, Probe::Transport, Level::WARN));
        assert!(!enabled(&d, Probe::Transport, Level::INFO));
        let d = log_filter_directives(Some("info,rmcp::service=debug"), false);
        assert!(d.ends_with(",rmcp=warn"), "{d}");
        // The module's own directive is the more specific one.
        assert!(enabled(&d, Probe::Service, Level::DEBUG));
        assert!(!enabled(&d, Probe::Transport, Level::INFO));
        // A target that only starts with the letters is not rmcp.
        assert_eq!(
            log_filter_directives(Some("info,rmcpx=debug"), false),
            "info,rmcpx=debug,rmcp=warn"
        );
        // `--profile` composes with both.
        assert_eq!(
            log_filter_directives(Some("info"), true),
            "info,arneb::profile=info,rmcp=warn"
        );
        assert_eq!(
            log_filter_directives(Some("warn"), true),
            "warn,arneb::profile=info"
        );
    }

    /// #217 review: a comma inside a field filter does not split the
    /// directive (so `rmcp=2` there is no opt-in), and the cap is never a
    /// floor: under `off` or `error` rmcp warnings stay off.
    #[test]
    fn rmcp_cap_reads_field_filters_and_is_never_a_floor() {
        use tracing::Level;
        // EnvFilter splits on every comma, so a comma inside a field
        // filter makes RUST_LOG invalid: the fallback keeps the cap.
        let d = log_filter_directives(Some("debug,foo[{a=1,rmcp=2}]=trace"), false);
        assert_eq!(d, "info,rmcp=warn");
        // A field filter it accepts is one directive on its target.
        let d = log_filter_directives(Some("debug,foo[{rmcp=2}]=trace"), false);
        assert_eq!(d, "debug,foo[{rmcp=2}]=trace,rmcp=warn");
        assert!(!enabled(&d, Probe::Service, Level::DEBUG));
        for quiet in ["off", "error", "warn", "error,foo=debug"] {
            let d = log_filter_directives(Some(quiet), false);
            assert_eq!(d, quiet, "the cap would only raise rmcp");
            for level in [Level::DEBUG, Level::INFO] {
                assert!(!enabled(&d, Probe::Service, level), "{quiet}");
            }
        }
        // With no default level, events of targets no directive names are
        // off, so `rmcpx=debug` alone needs no cap either.
        assert_eq!(
            log_filter_directives(Some("rmcpx=debug"), false),
            "rmcpx=debug"
        );
        for level in [Level::DEBUG, Level::INFO, Level::WARN] {
            assert!(!enabled("rmcpx=debug", Probe::Service, level));
        }
        assert!(!enabled("off", Probe::Service, Level::WARN));
        assert!(!enabled("error", Probe::Service, Level::WARN));
        // Anything that could reach rmcp above warn keeps the cap: a
        // default, a prefix of its name, a span-only directive, a bare
        // target, or an rmcp module.
        for loud in [
            "info",
            "DEBUG",
            "3",
            "off,r=debug",
            "off,rm=info",
            "r=",
            "off,rm=",
            "off,[{a=1}]=trace",
            "off,rmc",
            "error,rmcp::service=debug",
        ] {
            let d = log_filter_directives(Some(loud), false);
            assert!(d.ends_with(",rmcp=warn"), "{loud}: {d}");
        }
        assert!(!enabled(
            &log_filter_directives(Some("off,r=debug"), false),
            Probe::Service,
            Level::DEBUG
        ));
    }

    #[tokio::test]
    async fn failed_auxiliary_listener_keeps_the_server_up() {
        let mut logged = None;
        let finished = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            non_fatal_listener(
                async { Err(std::io::Error::from(std::io::ErrorKind::AddrInUse)) },
                |e| logged = Some(e.kind()),
            ),
        )
        .await;
        assert!(finished.is_err(), "a failed listener must not end select!");
        assert_eq!(logged, Some(std::io::ErrorKind::AddrInUse));
    }

    // ---- heartbeat delivery under load (TPC-DS SF30: a busy worker went 19–25 s
    // without a heartbeat while both query threads ran operators, and the
    // coordinator failed the query as "worker lost") ----

    /// A coordinator in its own process: a Flight server on its own runtime and
    /// thread, recording when each heartbeat arrives. With `black_hole_first`,
    /// the worker reaches it through a TCP front that accepts the first
    /// connection and never answers on it (a request the coordinator never
    /// replies to), and forwards every later connection.
    fn coordinator_on_its_own_thread(
        black_hole_first: bool,
    ) -> (String, Arc<std::sync::Mutex<Vec<std::time::Instant>>>) {
        let beats = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = beats.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let state = arneb_rpc::FlightState::with_heartbeat_callback(Arc::new(move |_| {
                    seen.lock().unwrap().push(std::time::Instant::now());
                    Ok(arneb_rpc::HeartbeatReply::default())
                }));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let server = listener.local_addr().unwrap();
                tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state));
                if !black_hole_first {
                    tx.send(format!("http://{server}")).unwrap();
                    return futures::future::pending::<()>().await;
                }
                let front = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(format!("http://{}", front.local_addr().unwrap()))
                    .unwrap();
                let mut held = Vec::new();
                loop {
                    let (mut inbound, _) = front.accept().await.unwrap();
                    if held.is_empty() {
                        held.push(inbound);
                        continue;
                    }
                    tokio::spawn(async move {
                        let mut outbound = tokio::net::TcpStream::connect(server).await.unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    });
                }
            });
        });
        (rx.recv().unwrap(), beats)
    }

    /// Run the worker's heartbeat loop (1 s interval) for `window` on a
    /// two-thread runtime. With `busy`, one beat is sent first while the
    /// runtime is idle (so connection setup is not what is measured), then
    /// both worker threads are held by tasks that never yield for `busy`, the
    /// way query operators held them.
    fn run_heartbeat_loop_for(
        addr: String,
        window: std::time::Duration,
        busy: Option<std::time::Duration>,
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let target = HeartbeatTarget::new(
                addr,
                arneb_rpc::HeartbeatMessage::new("w1".into(), "http://localhost:1".into(), 8),
            );
            if let Some(busy) = busy {
                target
                    .send(arneb_rpc::WorkerState::Active)
                    .await
                    .expect("warm-up beat");
                let held = Arc::new(std::sync::Barrier::new(3));
                for _ in 0..2 {
                    let held = held.clone();
                    tokio::spawn(async move {
                        held.wait();
                        std::thread::sleep(busy);
                    });
                }
                held.wait();
            }
            let (_tx, rx) = tokio::sync::watch::channel(arneb_rpc::WorkerState::Active);
            let _ = tokio::time::timeout(
                window,
                worker_heartbeat_loop(Some(&target), None, ServerRole::Worker, rx, 1),
            )
            .await;
        });
        // Dropping `rt` here waits for the blocking tasks to end.
    }

    /// Both query threads held for 8 s: the coordinator still hears from the
    /// worker about once a second during the first 6 s (the coordinator's
    /// default timeout is 10 s, so a gap that long fails the query).
    #[test]
    fn heartbeats_reach_the_coordinator_while_every_query_thread_is_busy() {
        let (addr, beats) = coordinator_on_its_own_thread(false);
        let start = std::time::Instant::now();
        let window = std::time::Duration::from_secs(6);
        run_heartbeat_loop_for(addr, window, Some(std::time::Duration::from_secs(8)));
        let in_window: Vec<f64> = beats
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.duration_since(start) <= window)
            .map(|t| t.duration_since(start).as_secs_f64())
            .collect();
        // warm-up beat + one per second of the 6 s window, allowing slack.
        assert!(
            in_window.len() >= 5,
            "heartbeats seen in the first 6 s while the query threads were busy (s since start): {in_window:?}"
        );
    }

    /// The coordinator never answers the first heartbeat: the worker keeps
    /// sending, so the beats after it still arrive.
    #[test]
    fn a_heartbeat_the_coordinator_never_answers_does_not_stop_the_next_ones() {
        let (addr, beats) = coordinator_on_its_own_thread(true);
        let start = std::time::Instant::now();
        let window = std::time::Duration::from_secs(8);
        run_heartbeat_loop_for(addr, window, None);
        let after_hang: Vec<f64> = beats
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.duration_since(start) <= window)
            .map(|t| t.duration_since(start).as_secs_f64())
            .collect();
        // The first beat is the one that is never answered (and never
        // reaches the handler, so it is not counted).
        assert!(
            after_hang.len() >= 3,
            "heartbeats seen in the first 8 s after the coordinator never answered one (s since start): {after_hang:?}"
        );
    }
}
