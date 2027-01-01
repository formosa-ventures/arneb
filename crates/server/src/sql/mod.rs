//! `arneb sql`: SQL on the embedded engine, with no server and no config,
//! or on a server through `/api/v2` (`--server` / `--profile`; see
//! [`remote`]).
//!
//! Runs a REPL when stdin is a terminal, and otherwise the statements
//! from `-c`, `-f` or stdin. Data files named on the command line become
//! tables. Exits non-zero when a statement or command fails, so scripts
//! can rely on it. Local and remote sessions share the REPL, the meta
//! commands and the output formats.

pub(crate) mod format;
pub(crate) mod login;
pub(crate) mod profile;
pub(crate) mod remote;
mod split;

use std::io::{IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use rustyline::error::ReadlineError;
use rustyline::validate::{ValidationContext, ValidationResult, Validator};
use rustyline::{Completer, Helper, Highlighter, Hinter};

pub(crate) use format::OutputFormat;
use split::{split, Item};

/// `arneb sql` options.
#[derive(clap::Args, Clone, Debug)]
pub(crate) struct SqlArgs {
    /// Data files to open as tables, each named after its file
    /// (`data/trips.parquet` is `trips`): Parquet, CSV with a header, or
    /// NDJSON (`.json`, `.ndjson`, `.jsonl`; loaded into memory). Local
    /// mode only.
    #[arg(conflicts_with_all = ["server", "profile"])]
    files: Vec<String>,

    /// Open the database in this directory, creating it when nothing is
    /// there: the tables CREATE TABLE, CTAS, INSERT, DELETE and DROP TABLE
    /// change are kept there (Parquet files plus a manifest) and are there
    /// the next time, as are the Parquet and CSV files opened as tables
    /// (by their path; DROP TABLE forgets them). One `arneb sql` may write a database at a time.
    /// Local mode only; without it, tables live in memory.
    #[arg(long, value_name = "DIR", conflicts_with_all = ["server", "profile"])]
    db: Option<PathBuf>,

    /// Run these statements and exit (may be given more than once).
    #[arg(short = 'c', long = "command", value_name = "SQL")]
    commands: Vec<String>,

    /// Run the statements in this file and exit (may be given more than
    /// once; runs before any -c).
    #[arg(short = 'f', long = "file", value_name = "PATH")]
    scripts: Vec<PathBuf>,

    /// How results are written.
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,

    /// Write results to this file instead of stdout (required for
    /// --format parquet).
    #[arg(short = 'o', long, value_name = "PATH")]
    output: Option<PathBuf>,

    /// Print each statement's run time.
    #[arg(long)]
    timing: bool,

    /// Cap the memory statements use (e.g. 4GB, 512MiB, or bytes); joins,
    /// aggregations and sorts spill to disk to stay under it. Unlimited
    /// by default.
    #[arg(long, value_name = "SIZE", value_parser = parse_size,
          conflicts_with_all = ["server", "profile"])]
    memory_limit: Option<usize>,

    /// Run statements on this server instead (remote mode): the URL of its
    /// Web port, e.g. https://db.example.com:6432. Credentials come from
    /// --token-file, --user, ARNEB_TOKEN, or the profile for this server.
    #[arg(long, value_name = "URL", help_heading = "Remote mode")]
    server: Option<String>,

    /// Use this profile from ~/.config/arneb/config.toml (remote mode;
    /// also ARNEB_PROFILE). `arneb login` writes one.
    #[arg(long, value_name = "NAME", help_heading = "Remote mode")]
    profile: Option<String>,

    /// Sign in as this user with HTTP Basic; the password comes from
    /// ARNEB_PASSWORD, or is asked for.
    #[arg(long, value_name = "USER", help_heading = "Remote mode")]
    user: Option<String>,

    /// Read the API token from this file instead of ARNEB_TOKEN or the
    /// profile.
    #[arg(long, value_name = "PATH", help_heading = "Remote mode")]
    token_file: Option<PathBuf>,

    /// Trust the CA certificates in this PEM file for the server's TLS
    /// certificate, besides the system's.
    #[arg(long, value_name = "PATH", help_heading = "Remote mode")]
    ca_cert: Option<PathBuf>,

    /// Default catalog for unqualified table names.
    #[arg(long, value_name = "NAME", help_heading = "Remote mode")]
    catalog: Option<String>,

    /// Default schema for unqualified table names.
    #[arg(long, value_name = "NAME", help_heading = "Remote mode")]
    schema: Option<String>,

    /// Rows a statement keeps for the client (the server's default when
    /// unset; the server refuses more than its max_rows).
    #[arg(long, value_name = "N", help_heading = "Remote mode",
          value_parser = clap::value_parser!(u64).range(1..))]
    max_rows: Option<u64>,
}

/// Exit status after a failed statement or command.
const EXIT_ERROR: i32 = 1;
/// Exit status for a command line that cannot run.
const EXIT_USAGE: i32 = 2;

const HELP: &str = "\
SQL statements end with ';' and may span lines. Meta commands:
  .tables, \\dt          list tables
  \\d [TABLE]            list tables, or describe TABLE's columns
  .schema [TABLE]       CREATE TABLE statements for every table, or TABLE
  .mode [FORMAT]        show or set the output format:
                        table, csv, tsv, json, ndjson, markdown, parquet
  \\o [FILE], .output    write results to FILE; without one, to stdout
  \\timing [on|off]      show or toggle statement run times (also .timer)
  .help, \\?             this help
  .quit, \\q             exit (or Ctrl-D)
  USE CATALOG.SCHEMA    (remote mode) the default for unqualified names
Ctrl-C cancels a running statement.";

/// Runs `arneb sql` and returns the process exit status.
pub(crate) fn run(args: SqlArgs) -> i32 {
    if args.format == OutputFormat::Parquet && args.output.is_none() {
        eprintln!("Error: --format parquet writes a file: name it with -o PATH");
        return EXIT_USAGE;
    }
    // Two files with one name would replace each other's table.
    let mut seen: Vec<(String, &str)> = Vec::new();
    for file in &args.files {
        let name = table_name(file);
        if let Some((_, other)) = seen.iter().find(|(n, _)| *n == name) {
            eprintln!(
                "Error: both {other} and {file} would be table {name}: open one of them, \
                 or query the other with read_parquet / read_csv / read_json"
            );
            return EXIT_USAGE;
        }
        seen.push((name, file));
    }
    let mut session = match Session::open(&args) {
        Ok(session) => session,
        Err(e) => {
            eprintln!("Error: {e}");
            return EXIT_USAGE;
        }
    };
    for file in &args.files {
        if let Err(e) = session.open_file(file) {
            eprintln!("Error: {e}");
            return EXIT_ERROR;
        }
    }

    if !args.commands.is_empty() || !args.scripts.is_empty() {
        for script in &args.scripts {
            let text = match std::fs::read_to_string(script) {
                Ok(text) => text,
                Err(e) => {
                    eprintln!("Error: cannot read {}: {e}", script.display());
                    return EXIT_ERROR;
                }
            };
            match session.run_script(&text) {
                Ok(Flow::Continue) => {}
                Ok(Flow::Quit) => return 0,
                Err(code) => return code,
            }
        }
        for command in &args.commands {
            match session.run_script(command) {
                Ok(Flow::Continue) => {}
                Ok(Flow::Quit) => return 0,
                Err(code) => return code,
            }
        }
        return 0;
    }

    if !std::io::stdin().is_terminal() {
        let mut text = String::new();
        if let Err(e) = std::io::stdin().read_to_string(&mut text) {
            eprintln!("Error: cannot read stdin: {e}");
            return EXIT_ERROR;
        }
        return session.run_script(&text).err().unwrap_or(0);
    }

    session.repl();
    0
}

/// The server `args` name (`--server`, `--profile` or `ARNEB_PROFILE`),
/// with its credentials and defaults; `None` for local mode.
///
/// Credentials, first found: `--token-file`, `--user` (Basic), `ARNEB_TOKEN`,
/// then the profile's token or user. A profile's token, user, CA and
/// defaults (catalog, schema, max rows) only apply to that profile's
/// server: with `--server` naming another, they are left out.
fn connect(args: &SqlArgs) -> Result<Option<remote::Remote>, String> {
    // `ARNEB_PROFILE` does not turn a local command line (data files, a
    // memory limit) into a remote one.
    let local_only = !args.files.is_empty() || args.memory_limit.is_some();
    let profile_name = args.profile.clone().or_else(|| {
        std::env::var("ARNEB_PROFILE")
            .ok()
            .filter(|p| !p.trim().is_empty() && !local_only)
    });
    if args.server.is_none() && profile_name.is_none() {
        for (set, flag) in [
            (args.user.is_some(), "--user"),
            (args.token_file.is_some(), "--token-file"),
            (args.ca_cert.is_some(), "--ca-cert"),
            (args.catalog.is_some(), "--catalog"),
            (args.schema.is_some(), "--schema"),
            (args.max_rows.is_some(), "--max-rows"),
        ] {
            if set {
                return Err(format!(
                    "{flag} is for remote mode: name the server with --server or --profile"
                ));
            }
        }
        return Ok(None);
    }
    let target = resolve_target(
        args.server.as_deref(),
        profile_name,
        args.user.as_deref(),
        args.token_file.as_deref(),
        args.ca_cert.as_deref(),
    )?;
    let profile = target.profile;
    remote::Remote::new(
        &target.server,
        target.auth,
        target.ca_cert.as_deref(),
        args.catalog.clone().or(profile.catalog),
        args.schema.clone().or(profile.schema),
        args.max_rows.map(|n| n as usize).or(profile.max_rows),
    )
    .map(Some)
}

/// A server to reach, with the credential and CA to reach it with.
pub(crate) struct Target {
    /// The Web port's base URL, normalized.
    pub(crate) server: String,
    pub(crate) auth: remote::Auth,
    pub(crate) ca_cert: Option<PathBuf>,
    /// The profile's settings when it belongs to `server`; empty otherwise.
    pub(crate) profile: profile::Profile,
}

/// The server named by `server` or the profile `profile_name` (at least
/// one is set), with its credential (asking for a password when it is
/// Basic) and CA. Shared by `arneb sql --server` and `arneb admin`.
///
/// Credentials, first found: `token_file`, `user` (Basic), `ARNEB_TOKEN`,
/// then the profile's token or user. A profile's token, user, CA and
/// defaults only apply to that profile's server: with `server` naming
/// another, they are left out.
pub(crate) fn resolve_target(
    server: Option<&str>,
    profile_name: Option<String>,
    user: Option<&str>,
    token_file: Option<&Path>,
    ca_cert: Option<&Path>,
) -> Result<Target, String> {
    let path = profile::path();
    let file = match &path {
        Ok(path) => profile::ProfileFile::load(path)?,
        Err(e) if profile_name.is_some() => return Err(e.clone()),
        Err(_) => profile::ProfileFile::default(),
    };
    let profile = match &profile_name {
        Some(name) => file.get(name).cloned().ok_or_else(|| {
            format!(
                "no profile {name} in {}: create it with arneb login --profile {name} \
                 --server URL",
                path.as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default()
            )
        })?,
        None => server
            .and_then(|server| file.for_server(server))
            .cloned()
            .unwrap_or_default(),
    };
    let server = match (server, &profile.server) {
        (Some(server), _) => profile::check_server(server)?,
        (None, Some(server)) => profile::check_server(server)?,
        (None, None) => {
            return Err(format!(
                "profile {} names no server: add server = \"https://...\" to it, or pass \
                 --server",
                profile_name.unwrap_or_default()
            ))
        }
    };
    // The profile's settings belong to its server.
    let same_server = profile
        .server
        .as_deref()
        .is_some_and(|s| profile::normalize_server(s) == server);
    let profile = if same_server {
        profile
    } else {
        profile::Profile::default()
    };
    let credential = credential(token_file, user, &profile)?;
    // Before any password prompt, so the user is told first.
    if !matches!(credential, Credential::None) {
        login::warn_if_plain_http(&server);
    }
    let auth = match credential {
        Credential::Token(token) => remote::Auth::Token(token),
        Credential::User(user) => remote::Auth::Basic {
            password: login::password(&user, &server)?,
            user,
        },
        Credential::None => remote::Auth::None,
    };
    Ok(Target {
        ca_cert: ca_cert.map(Path::to_path_buf).or(profile.ca_cert.clone()),
        server,
        auth,
        profile,
    })
}

/// The credential [`resolve_target`] signs in with, before any password is asked
/// for.
#[derive(Debug, PartialEq, Eq)]
enum Credential {
    Token(String),
    /// Basic, with a password still to get.
    User(String),
    None,
}

/// The first credential found: `--token-file`, `--user`, `ARNEB_TOKEN`, then
/// `profile`'s token, then its user. `profile` is empty unless it belongs to
/// the server being reached.
fn credential(
    token_file: Option<&Path>,
    user: Option<&str>,
    profile: &profile::Profile,
) -> Result<Credential, String> {
    if let Some(path) = token_file {
        if let Some(token) = crate::http_client::token(Some(path))? {
            return Ok(Credential::Token(token));
        }
    }
    if let Some(user) = user {
        return Ok(Credential::User(user.to_string()));
    }
    if let Some(token) = crate::http_client::token(None)? {
        return Ok(Credential::Token(token));
    }
    if let Some(token) = &profile.token {
        return Ok(Credential::Token(token.clone()));
    }
    if let Some(user) = &profile.user {
        return Ok(Credential::User(user.clone()));
    }
    Ok(Credential::None)
}

/// Where text results go.
enum Output {
    Stdout,
    /// A file named by `-o` or `\o`, opened when the first text result is
    /// written (Parquet results replace the file instead).
    File {
        path: PathBuf,
        writer: Option<std::io::BufWriter<std::fs::File>>,
    },
}

/// What a meta command asks of the loop running it.
enum Flow {
    Continue,
    Quit,
}

/// Where statements run.
enum Backend {
    /// The embedded engine, in this process.
    Local(arneb::Connection),
    /// A server, through `/api/v2`.
    Remote(remote::Remote),
}

struct Session {
    backend: Backend,
    /// Always `Some` until the session is dropped.
    runtime: Option<tokio::runtime::Runtime>,
    format: OutputFormat,
    output: Output,
    timing: bool,
    /// Whether statements come from the REPL. A result the server cut is
    /// then a warning; in a script (`-c`, `-f`, stdin) it is an error.
    interactive: bool,
    /// Set when a write to stdout found the reader gone (`| head`): the
    /// run then stops quietly, as other command-line tools do.
    stdout_closed: bool,
}

/// Passes writes through to stdout, noting a broken pipe in `closed`.
struct StdoutWriter<'a> {
    out: std::io::StdoutLock<'static>,
    closed: &'a mut bool,
}

impl StdoutWriter<'_> {
    fn note<T>(&mut self, result: std::io::Result<T>) -> std::io::Result<T> {
        if matches!(&result, Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe) {
            *self.closed = true;
        }
        result
    }
}

impl Write for StdoutWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let result = self.out.write(buf);
        self.note(result)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let result = self.out.flush();
        self.note(result)
    }
}

impl Session {
    fn open(args: &SqlArgs) -> Result<Self, String> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name("arneb-sql")
            .enable_all()
            .build()
            .map_err(|e| format!("cannot start a runtime: {e}"))?;
        let backend = match connect(args)? {
            Some(remote) => {
                runtime.block_on(remote.whoami())?;
                Backend::Remote(remote)
            }
            // The connection's statements run as tasks on this runtime.
            None => Backend::Local({
                let _guard = runtime.enter();
                let mut options = arneb::OpenOptions::default();
                if let Some(bytes) = args.memory_limit {
                    options = options.with_memory_limit(bytes);
                }
                match &args.db {
                    Some(dir) => arneb::Connection::open_with(dir, options),
                    None => arneb::Connection::open_in_memory_with(options),
                }
                .map_err(|e| e.to_string())?
            }),
        };
        Ok(Self {
            backend,
            runtime: Some(runtime),
            format: args.format,
            output: match &args.output {
                Some(path) => Output::File {
                    path: path.clone(),
                    writer: None,
                },
                None => Output::Stdout,
            },
            timing: args.timing,
            interactive: false,
            stdout_closed: false,
        })
    }

    fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
        self.runtime
            .as_ref()
            .expect("the runtime lives as long as the session")
            .block_on(future)
    }

    /// Registers the data file `path` as a table named after the file.
    fn open_file(&mut self, path: &str) -> Result<(), String> {
        let Backend::Local(conn) = &self.backend else {
            return Err(format!("cannot open {path} in remote mode"));
        };
        let conn = conn.clone();
        self.block_on(register_file(&conn, path))
    }

    /// Runs every statement and command in `text`, stopping at the first
    /// failure with the exit status to return, or at `.quit` (returned so
    /// the caller stops too).
    fn run_script(&mut self, text: &str) -> Result<Flow, i32> {
        let mut parts = split(text);
        if let Some(rest) = parts.rest.take() {
            // The last statement may leave out its `;`.
            parts.items.push(Item::Sql(rest));
        }
        let mut flow = Flow::Continue;
        for item in parts.items {
            match self.run_item(&item) {
                Ok(Flow::Continue) => {}
                Ok(Flow::Quit) => {
                    flow = Flow::Quit;
                    break;
                }
                // Whoever read the output has stopped reading: stop too.
                Err(_) if self.stdout_closed => return Ok(Flow::Quit),
                Err(e) => {
                    eprintln!("Error: {e}");
                    return Err(EXIT_ERROR);
                }
            }
        }
        self.flush().map_err(|e| {
            eprintln!("Error: {e}");
            EXIT_ERROR
        })?;
        Ok(flow)
    }

    fn run_item(&mut self, item: &Item) -> Result<Flow, String> {
        match item {
            Item::Sql(sql) => self.run_sql(sql).map(|()| Flow::Continue),
            Item::Meta(command) => self.run_meta(command),
        }
    }

    fn run_sql(&mut self, sql: &str) -> Result<(), String> {
        match &self.backend {
            Backend::Local(_) => self.run_local(sql),
            Backend::Remote(_) => self.run_remote(sql),
        }
    }

    fn run_local(&mut self, sql: &str) -> Result<(), String> {
        let Backend::Local(conn) = &self.backend else {
            unreachable!("called for a local session")
        };
        let conn = conn.clone();
        let started = Instant::now();
        // Started now; dropping the stream (an error below, Ctrl-C) stops it.
        let mut stream = {
            let _guard = self.runtime.as_ref().map(|r| r.enter());
            conn.sql_stream(sql)
        };
        let mut writer = self.result_writer();
        let mut first_batch_ms = None;
        let mut rows = 0usize;
        loop {
            let next = self.block_on(async {
                tokio::select! {
                    next = stream.next() => next.map_err(|e| e.to_string()),
                    _ = tokio::signal::ctrl_c() => Err("statement cancelled".to_string()),
                }
            })?;
            let Some(batch) = next else { break };
            first_batch_ms.get_or_insert_with(|| started.elapsed().as_millis() as u64);
            rows += batch.num_rows();
            self.write_batch(&mut writer, &batch)?;
        }
        let elapsed = started.elapsed();
        let schema = stream.schema().expect("an ended stream knows its columns");
        self.finish_result(writer, &schema)?;
        if self.timing {
            eprintln!("Time: {:.3} ms", elapsed.as_secs_f64() * 1000.0);
        }
        tracing::info!(
            target: "arneb::profile",
            op = "SqlCli",
            rows,
            first_batch_ms = first_batch_ms.unwrap_or(0),
            elapsed_ms = started.elapsed().as_millis() as u64,
            engine_pool_peak_bytes = conn.engine().memory_pool().reserved_peak(),
            "statement output complete"
        );
        Ok(())
    }

    /// Runs `sql` on the server: submit, poll, fetch every page, and on
    /// Ctrl-C cancel it there. `USE` sets the session's default schema,
    /// since each statement over `/api/v2` runs in its own session.
    fn run_remote(&mut self, sql: &str) -> Result<(), String> {
        let runtime = self
            .runtime
            .as_ref()
            .expect("the runtime lives as long as the session");
        let Backend::Remote(remote) = &mut self.backend else {
            unreachable!("called for a remote session")
        };
        if let Some(target) = remote::use_target(sql) {
            return runtime.block_on(remote.use_schema(&target));
        }
        let started = Instant::now();
        let running = Mutex::new(None);
        let remote = &*remote;
        let result = runtime.block_on(async {
            tokio::select! {
                result = remote.query(sql, &running) => result,
                _ = tokio::signal::ctrl_c() => {
                    let id = running.lock().expect("not poisoned").take();
                    if let Some(id) = id {
                        if !remote.cancel(&id).await {
                            eprintln!(
                                "Warning: the server did not confirm the cancel; statement \
                                 {id} may still be running"
                            );
                        }
                    }
                    Err("statement cancelled".to_string())
                }
            }
        })?;
        let elapsed = started.elapsed();
        if let Some(truncated) = &result.truncated {
            // Rows a script writes must be all of them: a short CSV or
            // Parquet file must not look like a success.
            if !self.interactive {
                return Err(format!("{truncated}; its rows were not written"));
            }
            eprintln!("Warning: {truncated}");
        }
        for warning in &result.warnings {
            eprintln!("Warning: {warning}");
        }
        let mut writer = self.result_writer();
        if let Some(batch) = &result.batch {
            if batch.num_rows() > 0 {
                self.write_batch(&mut writer, batch)?;
            }
        }
        self.finish_result(writer, &result.schema)?;
        if self.timing {
            eprintln!("Time: {:.3} ms", elapsed.as_secs_f64() * 1000.0);
        }
        Ok(())
    }

    /// A writer for one result in the current format.
    fn result_writer(&self) -> format::ResultWriter {
        let parquet_path = match (&self.format, &self.output) {
            (OutputFormat::Parquet, Output::File { path, .. }) => Some(path.clone()),
            _ => None,
        };
        format::ResultWriter::new(self.format, parquet_path.as_deref())
    }

    /// Writes one batch of a result where results go.
    fn write_batch(
        &mut self,
        writer: &mut format::ResultWriter,
        batch: &RecordBatch,
    ) -> Result<(), String> {
        self.check_parquet_output(writer)?;
        if writer.writes_file() {
            writer.write(batch, &mut std::io::sink())
        } else {
            self.with_output(|out| writer.write(batch, out))
        }
    }

    /// Ends a result. A statement with no result columns (`CREATE TABLE`,
    /// `DROP TABLE`) has nothing to show.
    fn finish_result(
        &mut self,
        writer: format::ResultWriter,
        schema: &SchemaRef,
    ) -> Result<(), String> {
        if schema.fields().is_empty() {
            return Ok(());
        }
        self.check_parquet_output(&writer)?;
        if writer.writes_file() {
            writer.finish(schema, &mut std::io::sink())
        } else {
            self.with_output(|out| writer.finish(schema, out))
        }
    }

    /// Parquet output needs a file to write.
    fn check_parquet_output(&self, writer: &format::ResultWriter) -> Result<(), String> {
        if writer.writes_file() && matches!(self.output, Output::Stdout) {
            return Err(
                "parquet output writes a file: name it with \\o FILE, or pick a text \
                 format with .mode"
                    .to_string(),
            );
        }
        Ok(())
    }

    fn emit_text(
        &mut self,
        format: OutputFormat,
        schema: &SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<(), String> {
        self.with_output(|out| format::write_text(format, schema, batches, out))
    }

    /// Writes plain text (help, the format name, `.schema`) where results go.
    fn emit_plain(&mut self, text: &str) -> Result<(), String> {
        self.with_output(|out| out.write_all(text.as_bytes()).map_err(|e| e.to_string()))
    }

    /// Runs `write` against the current output: stdout, or the `\o` file,
    /// opened on first use.
    fn with_output(
        &mut self,
        write: impl FnOnce(&mut dyn Write) -> Result<(), String>,
    ) -> Result<(), String> {
        match &mut self.output {
            Output::Stdout => {
                let mut out = StdoutWriter {
                    out: std::io::stdout().lock(),
                    closed: &mut self.stdout_closed,
                };
                write(&mut out)?;
                out.flush().map_err(|e| e.to_string())
            }
            Output::File { path, writer } => {
                if writer.is_none() {
                    let file = std::fs::File::create(&*path)
                        .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
                    *writer = Some(std::io::BufWriter::new(file));
                }
                let out = writer.as_mut().expect("opened above");
                write(out)
            }
        }
    }

    /// Writes a meta command's rows: in the current format, or as a table
    /// when that format is Parquet.
    fn emit_rows(&mut self, columns: &[&str], rows: Vec<Vec<String>>) -> Result<(), String> {
        let (schema, batch) = format::text_result(columns, rows);
        let format = match self.format {
            OutputFormat::Parquet => OutputFormat::Table,
            other => other,
        };
        if self.format == OutputFormat::Parquet {
            // Never into the Parquet output: to stdout, noting a closed pipe
            // as `with_output` does.
            let mut out = StdoutWriter {
                out: std::io::stdout().lock(),
                closed: &mut self.stdout_closed,
            };
            format::write_text(format, &schema, &[batch], &mut out)?;
            return out.flush().map_err(|e| e.to_string());
        }
        self.emit_text(format, &schema, &[batch])
    }

    fn flush(&mut self) -> Result<(), String> {
        if let Output::File {
            path,
            writer: Some(writer),
        } = &mut self.output
        {
            writer
                .flush()
                .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        }
        Ok(())
    }

    fn run_meta(&mut self, line: &str) -> Result<Flow, String> {
        let mut words = line.split_whitespace();
        let command = words.next().unwrap_or_default();
        let argument = words.next();
        if words.next().is_some() {
            return Err(format!("{command}: too many arguments"));
        }
        match command {
            ".quit" | ".exit" | "\\q" => return Ok(Flow::Quit),
            ".help" | "\\?" | "\\h" => self.emit_plain(&format!("{HELP}\n"))?,
            ".tables" | "\\dt" => self.list_tables()?,
            "\\d" => match argument {
                None => self.list_tables()?,
                Some(table) => self.describe(table)?,
            },
            ".schema" => self.show_schema(argument)?,
            ".mode" => match argument {
                None => {
                    let name = format!("{}\n", self.format.name());
                    self.emit_plain(&name)?;
                }
                Some(name) => {
                    self.format = OutputFormat::parse(name).ok_or_else(|| {
                        format!(
                            "unknown format {name}: use table, csv, tsv, json, ndjson, \
                             markdown or parquet"
                        )
                    })?;
                }
            },
            "\\o" | ".output" => {
                self.flush()?;
                self.output = match argument {
                    None => Output::Stdout,
                    Some(path) => Output::File {
                        path: PathBuf::from(path),
                        writer: None,
                    },
                };
            }
            "\\timing" | ".timer" => {
                self.timing = match argument {
                    None => !self.timing,
                    Some("on") => true,
                    Some("off") => false,
                    Some(other) => {
                        return Err(format!("{command}: expected on or off, not {other}"))
                    }
                };
                eprintln!("Timing is {}.", if self.timing { "on" } else { "off" });
            }
            _ => return Err(format!("unknown command {command}: try .help")),
        }
        Ok(Flow::Continue)
    }

    fn tables(&self) -> Result<Vec<String>, String> {
        match &self.backend {
            Backend::Local(conn) => Ok(self.block_on(conn.tables())),
            Backend::Remote(remote) => self.block_on(remote.tables()),
        }
    }

    fn list_tables(&mut self) -> Result<(), String> {
        let tables = self.tables()?;
        self.emit_rows(&["name"], tables.into_iter().map(|t| vec![t]).collect())
    }

    /// `table`'s full name as `.schema` writes it, and its columns.
    fn columns(&self, table: &str) -> Result<(String, Vec<remote::DescribedColumn>), String> {
        match &self.backend {
            Backend::Local(conn) => {
                let schema = self
                    .block_on(conn.table_schema(table))
                    .map_err(|e| e.to_string())?;
                let columns = schema
                    .fields()
                    .iter()
                    .map(|f| remote::DescribedColumn {
                        name: f.name().clone(),
                        type_name: format::sql_type(f.data_type()),
                        nullable: f.is_nullable(),
                    })
                    .collect();
                Ok((format::quote_ident(table), columns))
            }
            Backend::Remote(remote) => self.block_on(remote.describe(table)),
        }
    }

    fn describe(&mut self, table: &str) -> Result<(), String> {
        let (_, columns) = self.columns(table)?;
        let rows = columns
            .into_iter()
            .map(|c| {
                let nullable = if c.nullable { "YES" } else { "NO" };
                vec![c.name, c.type_name, nullable.to_string()]
            })
            .collect();
        self.emit_rows(&["column", "type", "nullable"], rows)
    }

    fn show_schema(&mut self, table: Option<&str>) -> Result<(), String> {
        let tables = match table {
            Some(table) => vec![table.to_string()],
            None => self.tables()?,
        };
        let mut text = String::new();
        for table in tables {
            let (name, columns) = self.columns(&table)?;
            let columns: Vec<String> = columns
                .iter()
                .map(|c| {
                    let not_null = if c.nullable { "" } else { " NOT NULL" };
                    format!(
                        "  {} {}{not_null}",
                        format::quote_ident(&c.name),
                        c.type_name
                    )
                })
                .collect();
            text.push_str(&format!(
                "CREATE TABLE {name} (\n{}\n);\n",
                columns.join(",\n")
            ));
        }
        self.emit_plain(&text)
    }

    /// The interactive loop: reads statements until `.quit` or Ctrl-D.
    fn repl(&mut self) {
        self.interactive = true;
        match &self.backend {
            Backend::Local(conn) => {
                let tables = self.block_on(conn.tables());
                let storage = match conn.database_path() {
                    Some(dir) => format!("database {}", dir.display()),
                    None => "in memory".to_string(),
                };
                println!(
                    "arneb {} (embedded, {storage}). Enter .help for help.",
                    env!("CARGO_PKG_VERSION")
                );
                if !tables.is_empty() {
                    println!("Tables: {}", tables.join(", "));
                }
            }
            Backend::Remote(remote) => {
                let who = self
                    .block_on(remote.whoami())
                    .map(|(user, via)| format!(" as {user} ({via})"))
                    .unwrap_or_default();
                println!(
                    "arneb {} (remote: {}{who}). Enter .help for help.",
                    env!("CARGO_PKG_VERSION"),
                    remote.server()
                );
                if let (Some(catalog), Some(schema)) = (&remote.catalog, &remote.schema) {
                    println!("Using {catalog}.{schema}.");
                }
            }
        }

        let mut editor = match rustyline::Editor::<InputHelper, _>::new() {
            Ok(editor) => editor,
            Err(e) => {
                eprintln!("Error: cannot start the line editor: {e}");
                return;
            }
        };
        editor.set_helper(Some(InputHelper));
        let history = history_path();
        if let Some(path) = &history {
            // A missing history file is the first run.
            let _ = editor.load_history(path);
        }

        loop {
            match editor.readline("arneb> ") {
                Ok(input) => {
                    if input.trim().is_empty() {
                        continue;
                    }
                    let _ = editor.add_history_entry(input.trim_end());
                    let mut parts = split(&input);
                    if let Some(rest) = parts.rest.take() {
                        // Only an unclosed string or comment gets here: the
                        // validator waits for a `;` otherwise.
                        parts.items.push(Item::Sql(rest));
                    }
                    let mut quit = false;
                    for item in parts.items {
                        match self.run_item(&item) {
                            Ok(Flow::Continue) => {}
                            Ok(Flow::Quit) => {
                                quit = true;
                                break;
                            }
                            Err(e) => {
                                eprintln!("Error: {e}");
                                break;
                            }
                        }
                    }
                    if let Err(e) = self.flush() {
                        eprintln!("Error: {e}");
                    }
                    if quit {
                        break;
                    }
                }
                // Ctrl-C at the prompt drops the line being typed.
                Err(ReadlineError::Interrupted) => continue,
                Err(ReadlineError::Eof) => break,
                Err(e) => {
                    eprintln!("Error: {e}");
                    break;
                }
            }
        }
        if let Some(path) = &history {
            let _ = editor.save_history(path);
        }
    }
}

impl Drop for Session {
    /// Doesn't wait for a cancelled statement whose operator has not
    /// reached an await point yet: the process is about to exit.
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Lets the editor keep reading lines until a statement ends with `;`.
#[derive(Completer, Helper, Highlighter, Hinter)]
struct InputHelper;

impl Validator for InputHelper {
    fn validate(&self, ctx: &mut ValidationContext) -> rustyline::Result<ValidationResult> {
        let parts = split(ctx.input());
        Ok(match parts.rest {
            Some(_) => ValidationResult::Incomplete,
            None => ValidationResult::Valid(None),
        })
    }
}

/// `~/.arneb_history`, when there is a home directory.
fn history_path() -> Option<PathBuf> {
    profile::home_dir().map(|home| home.join(".arneb_history"))
}

/// Registers the data file `path` (Parquet, CSV with a header, or NDJSON,
/// by extension) on `conn` as a table named after the file.
pub(crate) async fn register_file(conn: &arneb::Connection, path: &str) -> Result<(), String> {
    if !path.contains("://") {
        std::fs::metadata(path).map_err(|e| format!("cannot open {path}: {e}"))?;
    }
    let name = table_name(path);
    if let Some(kept) = conn.kept_for_another_file(&name, path) {
        return Err(format!(
            "cannot open {path}: the database keeps {kept} registered as table {name}. Run DROP \
             TABLE {name} on the database first (the file stays), or query {path} with \
             read_parquet / read_csv / read_json"
        ));
    }
    let extension = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let result = match extension.as_str() {
        "parquet" | "parq" => conn.register_parquet(&name, path).await,
        "csv" => conn.register_csv(&name, path).await,
        "json" | "ndjson" | "jsonl" => {
            let sql = format!("SELECT * FROM read_json('{}')", path.replace('\'', "''"));
            match conn.sql(&sql).await {
                Ok(result) => {
                    let schema = result.schema();
                    conn.register_batches_with_schema(&name, schema, result.into_batches())
                        .await
                }
                Err(e) => Err(e),
            }
        }
        _ => {
            return Err(format!(
                "cannot open {path}: use a .parquet, .csv, .json, .ndjson or .jsonl file \
                 (or query it with read_parquet / read_csv / read_json)"
            ))
        }
    };
    result.map_err(|e| format!("cannot open {path}: {e}"))
}

/// Whether `path` has an extension [`register_file`] opens.
pub(crate) fn is_data_file(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .is_some_and(|e| {
            matches!(
                e.as_str(),
                "parquet" | "parq" | "csv" | "json" | "ndjson" | "jsonl"
            )
        })
}

/// The table name for a data file: its file name without extensions, with
/// anything but letters, digits and `_` turned into `_`.
fn table_name(path: &str) -> String {
    let file = path.rsplit(['/', '\\']).next().unwrap_or(path);
    let stem = file.split('.').next().unwrap_or(file);
    let mut name: String = stem
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
        name.insert(0, '_');
    }
    name
}

/// Parses a size for `--memory-limit`: bytes, or a number with a unit.
/// KB, MB, GB and TB are powers of 1000; KiB, MiB, GiB and TiB of 1024.
pub(crate) fn parse_size(text: &str) -> Result<usize, String> {
    let text = text.trim();
    let split = text
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let number: f64 = number
        .parse()
        .map_err(|_| format!("{text} is not a size: use bytes or e.g. 4GB, 512MiB"))?;
    let scale: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1.0,
        "kb" => 1e3,
        "mb" => 1e6,
        "gb" => 1e9,
        "tb" => 1e12,
        "kib" => 1024.0,
        "mib" => 1024.0 * 1024.0,
        "gib" => 1024.0 * 1024.0 * 1024.0,
        "tib" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        other => {
            return Err(format!(
                "unknown size unit {other}: use B, KB, MB, GB, TB, KiB, MiB, GiB or TiB"
            ))
        }
    };
    let bytes = number * scale;
    if bytes < 1.0 || bytes > usize::MAX as f64 {
        return Err(format!("{text} is out of range"));
    }
    Ok(bytes as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_parse_with_decimal_and_binary_units() {
        assert_eq!(parse_size("1024"), Ok(1024));
        assert_eq!(parse_size("4GB"), Ok(4_000_000_000));
        assert_eq!(parse_size("512MiB"), Ok(512 * 1024 * 1024));
        assert_eq!(parse_size("1.5 kib"), Ok(1536));
        assert!(parse_size("0").is_err());
        assert!(parse_size("4 parsecs").is_err());
        assert!(parse_size("GB").is_err());
    }

    #[test]
    fn tables_are_named_after_their_files() {
        assert_eq!(table_name("data/trips.parquet"), "trips");
        assert_eq!(table_name("s3://bucket/x/Sales-2024.csv"), "sales_2024");
        assert_eq!(table_name("2024.events.ndjson"), "_2024");
        assert_eq!(table_name("C:\\data\\orders.json"), "orders");
    }
}
