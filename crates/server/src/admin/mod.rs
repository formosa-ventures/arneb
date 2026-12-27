//! `arneb admin`: a thin client over the manage routes of `/api/v2` (see
//! `docs/guide/http-api.md`), signed in as `arneb sql --server` is.
//!
//! Every write is first sent as a dry run (`?dry_run=true`); its summary is
//! printed, and the change is applied only once confirmed, or with `--yes`.
//! A stdin that is not a terminal cannot confirm, so a write without
//! `--yes` is refused there instead of waiting. The caller's own tokens
//! (`POST` and `DELETE /api/v2/tokens`) have no server-side dry run: for
//! them the summary is built here, from the request (and the caller's
//! token list), and the outcome is reported in the same envelope.
//!
//! `--output json` writes the server's JSON as it is, for scripts. Tokens
//! are never printed, except a newly issued one, once, with
//! `--show-token`.

mod render;

use std::io::{BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

use reqwest::Method;
use serde_json::{json, Value};

use crate::sql::profile::DEFAULT_PROFILE;
use crate::sql::remote::Remote;

/// Exit status after the server refused or failed a call, or the change
/// was not confirmed.
const EXIT_ERROR: i32 = 1;
/// Exit status for a command line that cannot run (bad options, no server,
/// a file that cannot be read, a write that cannot be confirmed).
const EXIT_USAGE: i32 = 2;

/// `arneb admin` options.
#[derive(clap::Args, Clone, Debug)]
pub(crate) struct AdminArgs {
    #[command(subcommand)]
    command: AdminCommand,

    /// The URL of the server's Web port, e.g. https://db.example.com:6432.
    /// Credentials come from --token-file, --user, ARNEB_TOKEN, or the
    /// profile for this server.
    #[arg(
        long,
        global = true,
        id = "admin_server",
        value_name = "URL",
        help_heading = "Connection"
    )]
    server: Option<String>,

    /// Use this profile from ~/.config/arneb/config.toml (also
    /// ARNEB_PROFILE). Without --server or a profile, the `default`
    /// profile `arneb login` writes is used.
    #[arg(
        long,
        global = true,
        id = "admin_profile",
        value_name = "NAME",
        help_heading = "Connection"
    )]
    profile: Option<String>,

    /// Sign in as this user with HTTP Basic; the password comes from
    /// ARNEB_PASSWORD, or is asked for.
    #[arg(
        long,
        global = true,
        id = "admin_user",
        value_name = "USER",
        help_heading = "Connection"
    )]
    user: Option<String>,

    /// Read the API token from this file instead of ARNEB_TOKEN or the
    /// profile.
    #[arg(
        long,
        global = true,
        id = "admin_token_file",
        value_name = "PATH",
        help_heading = "Connection"
    )]
    token_file: Option<PathBuf>,

    /// Trust the CA certificates in this PEM file for the server's TLS
    /// certificate, besides the system's.
    #[arg(
        long,
        global = true,
        id = "admin_ca_cert",
        value_name = "PATH",
        help_heading = "Connection"
    )]
    ca_cert: Option<PathBuf>,

    /// How results are written: human-readable tables, or the server's
    /// JSON as it is.
    #[arg(long, global = true, id = "admin_output", value_enum, default_value_t = Output::Table)]
    output: Output,

    /// Apply a change without asking first (its summary is still printed).
    #[arg(short = 'y', long, global = true, id = "admin_yes")]
    yes: bool,

    /// Only preview a change: print the server's summary of what it would
    /// do, and change nothing.
    #[arg(long, global = true, id = "admin_dry_run")]
    dry_run: bool,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum Output {
    Table,
    Json,
}

#[derive(clap::Subcommand, Clone, Debug)]
enum AdminCommand {
    /// Who the server says you are, and how you signed in.
    Whoami,
    /// List, show and cancel queries.
    Queries {
        #[command(subcommand)]
        command: QueriesCommand,
    },
    /// List workers, and cordon, drain or uncordon them.
    Workers {
        #[command(subcommand)]
        command: WorkersCommand,
    },
    /// Show or change the admission limits.
    Admission {
        #[command(subcommand)]
        command: AdmissionCommand,
    },
    /// Show, replace or clear the access rules.
    Rules {
        #[command(subcommand)]
        command: RulesCommand,
    },
    /// List, create and delete users, and change their passwords.
    Users {
        #[command(subcommand)]
        command: UsersCommand,
    },
    /// List, issue and revoke API tokens: yours, or with --user another
    /// user's.
    Tokens {
        #[command(subcommand)]
        command: TokensCommand,
    },
    /// List, show, add, change and drop catalog definitions.
    Catalogs {
        #[command(subcommand)]
        command: CatalogsCommand,
    },
    /// Show or change the runtime settings.
    Settings {
        #[command(subcommand)]
        command: SettingsCommand,
    },
    /// Re-seed the state (catalogs, rules, settings, config users) from the
    /// config file the server was started with.
    Reseed,
    /// Read the audit log, newest first.
    Audit {
        /// Most entries to return (the server's default is 50, at most 500).
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
        /// Continue from a previous page's next cursor.
        #[arg(long, value_name = "SEQ")]
        cursor: Option<u64>,
        /// Only this user's entries.
        #[arg(long = "for-user", value_name = "USER")]
        for_user: Option<String>,
        /// Only this action's entries, e.g. token.revoke.
        #[arg(long, value_name = "ACTION")]
        action: Option<String>,
    },
}

#[derive(clap::Subcommand, Clone, Debug)]
enum QueriesCommand {
    /// The queries you may view.
    #[command(visible_alias = "list")]
    Ls {
        /// Only queries in this state (queued, running, finished, failed,
        /// cancelled).
        #[arg(long, value_name = "STATE")]
        state: Option<String>,
    },
    /// One query.
    Get { id: String },
    /// Cancel a query, from any protocol.
    #[command(visible_alias = "cancel")]
    Kill { id: String },
}

#[derive(clap::Subcommand, Clone, Debug)]
enum WorkersCommand {
    /// Every registered or cordoned worker.
    #[command(visible_alias = "list")]
    Ls {
        /// Most workers to list (the server's default is 100, at most 1000).
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
    },
    /// One worker.
    Get { id: String },
    /// Stop scheduling new queries on a worker; running ones keep running.
    Cordon { id: String },
    /// Cordon a worker and let its running queries finish.
    Drain { id: String },
    /// Schedule queries on a worker again.
    Uncordon { id: String },
}

#[derive(clap::Subcommand, Clone, Debug)]
enum AdmissionCommand {
    /// The limits and the running and queued counts.
    Get,
    /// Change one or both limits (0 running means unlimited).
    #[command(group(clap::ArgGroup::new("limits").required(true).multiple(true)))]
    Set {
        /// Most queries that run at once.
        #[arg(long, value_name = "N", group = "limits")]
        max_running: Option<u64>,
        /// Most queries that wait in the queue.
        #[arg(long, value_name = "N", group = "limits")]
        max_queued: Option<u64>,
    },
    /// Clear the limits set at runtime and go back to the config's.
    Reset,
}

#[derive(clap::Subcommand, Clone, Debug)]
enum RulesCommand {
    /// The rules in force, as a rules file (JSON) `rules set` takes back.
    Get,
    /// Replace the rules with a rules file (JSON).
    Set {
        /// The rules file; `-` reads stdin.
        #[arg(long, value_name = "PATH")]
        file: PathBuf,
    },
    /// Remove every rule, which allows everything.
    Clear,
}

#[derive(clap::Subcommand, Clone, Debug)]
enum UsersCommand {
    /// The users, with their live token counts.
    #[command(visible_alias = "list")]
    Ls {
        /// Most users to list (the server's default is 100, at most 1000).
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
    },
    /// Create a user. The password is asked for twice, or read from stdin.
    Create {
        name: String,
        /// Read the password from the first line of stdin.
        #[arg(long)]
        password_stdin: bool,
    },
    /// Change a user's password; this revokes all of their tokens.
    SetPassword {
        name: String,
        /// Read the password from the first line of stdin.
        #[arg(long)]
        password_stdin: bool,
    },
    /// Delete a user and their tokens.
    #[command(visible_alias = "delete")]
    Rm { name: String },
}

#[derive(clap::Subcommand, Clone, Debug)]
enum TokensCommand {
    /// Token ids and metadata (never the tokens): yours, or --for-user's.
    #[command(visible_alias = "list")]
    Ls {
        /// Another user's tokens (needs the manage privilege).
        #[arg(long = "for-user", value_name = "USER")]
        for_user: Option<String>,
        /// Most tokens to list for --for-user (the server's default is 100).
        #[arg(long, value_name = "N", requires = "for_user")]
        limit: Option<u32>,
    },
    /// Issue a token: yours, or --for-user's. It is shown only once, so
    /// pass --show-token to print it, or --save-to to write it to a file.
    #[command(visible_alias = "issue")]
    #[command(group(clap::ArgGroup::new("keep").required(true)))]
    Create {
        /// Issue the token for this user (needs the manage privilege).
        #[arg(long = "for-user", value_name = "USER")]
        for_user: Option<String>,
        /// The token's name, as listings show it.
        #[arg(long, value_name = "NAME")]
        name: Option<String>,
        /// Days until the token expires (1 to 3650); without it, it lives
        /// until revoked.
        #[arg(long, value_name = "DAYS",
              value_parser = clap::value_parser!(u32).range(1..=3650))]
        expires_in_days: Option<u32>,
        /// The token may read what its user may, and change nothing.
        #[arg(long)]
        read_only: bool,
        /// Print the new token on stdout, once.
        #[arg(long, group = "keep")]
        show_token: bool,
        /// Write the new token to this new file (mode 0600) instead of
        /// printing it.
        #[arg(long, value_name = "PATH", group = "keep")]
        save_to: Option<PathBuf>,
    },
    /// Revoke a token by its 16-hex id: yours, or --for-user's.
    #[command(visible_alias = "rm")]
    Revoke {
        id: String,
        /// Revoke one of this user's tokens (needs the manage privilege).
        #[arg(long = "for-user", value_name = "USER")]
        for_user: Option<String>,
    },
}

#[derive(clap::Subcommand, Clone, Debug)]
enum CatalogsCommand {
    /// The external catalog definitions, secrets redacted.
    #[command(visible_alias = "list")]
    Ls {
        /// Most catalogs to list (the server's default is 100, at most 1000).
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
    },
    /// One catalog's definition (JSON, as `catalogs update` takes it back).
    Get { name: String },
    /// Add a hive or postgresql catalog from a JSON spec with its name.
    Create {
        /// The spec; `-` reads stdin.
        #[arg(long, value_name = "PATH")]
        file: PathBuf,
    },
    /// Replace a catalog's definition with a JSON spec; a secret left as
    /// "<redacted>" keeps the stored one.
    Update {
        name: String,
        /// The spec; `-` reads stdin.
        #[arg(long, value_name = "PATH")]
        file: PathBuf,
    },
    /// Drop a catalog.
    #[command(visible_alias = "rm")]
    Drop { name: String },
}

#[derive(clap::Subcommand, Clone, Debug)]
enum SettingsCommand {
    /// The runtime settings.
    Get,
    /// Change the runtime settings.
    Set {
        /// Log queries slower than this; 0 turns the slow-query log off.
        #[arg(long, value_name = "MS")]
        slow_query_threshold_ms: u64,
    },
}

/// Why a command failed, and with which exit status.
enum Failure {
    /// The server refused or failed the call, or the change was declined.
    Error(String),
    /// The command line cannot run.
    Usage(String),
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Failure::Error(message)
    }
}

/// Runs `arneb admin` and returns the process exit status.
pub(crate) fn run(args: AdminArgs) -> i32 {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("Error: cannot start a runtime: {e}");
            return EXIT_USAGE;
        }
    };
    let result = connect(&args).and_then(|remote| {
        let admin = Admin {
            remote,
            runtime: &runtime,
            output: args.output,
            yes: args.yes,
            dry_run: args.dry_run,
            previewed_warning: Default::default(),
        };
        admin.run(&args.command)
    });
    match result {
        Ok(()) => 0,
        Err(Failure::Error(message)) => {
            eprintln!("Error: {}", render::escape_controls(&message));
            EXIT_ERROR
        }
        Err(Failure::Usage(message)) => {
            eprintln!("Error: {}", render::escape_controls(&message));
            EXIT_USAGE
        }
    }
}

/// The server `args` name, signed in as `arneb sql --server` signs in.
fn connect(args: &AdminArgs) -> Result<Remote, Failure> {
    if args.yes && args.dry_run {
        return Err(Failure::Usage(
            "--yes applies a change and --dry-run only previews it: pass one".to_string(),
        ));
    }
    let named = args.profile.clone().or_else(|| {
        std::env::var("ARNEB_PROFILE")
            .ok()
            .filter(|p| !p.trim().is_empty())
    });
    // There is no local mode: with no server named, the profile
    // `arneb login` writes by default.
    let profile_name = match (&args.server, named) {
        (_, Some(name)) => Some(name),
        (Some(_), None) => None,
        (None, None) => {
            let has_default = crate::sql::profile::path()
                .and_then(|p| crate::sql::profile::ProfileFile::load(&p))
                .map(|f| f.get(DEFAULT_PROFILE).is_some())
                .unwrap_or(false);
            if !has_default {
                return Err(Failure::Usage(
                    "name the server with --server URL or --profile NAME (arneb login \
                     writes a profile)"
                        .to_string(),
                ));
            }
            Some(DEFAULT_PROFILE.to_string())
        }
    };
    let target = crate::sql::resolve_target(
        args.server.as_deref(),
        profile_name,
        args.user.as_deref(),
        args.token_file.as_deref(),
        args.ca_cert.as_deref(),
    )
    .map_err(Failure::Usage)?;
    Remote::new(
        &target.server,
        target.auth,
        target.ca_cert.as_deref(),
        None,
        None,
        None,
    )
    .map_err(Failure::Usage)
}

/// A change to make through a manage route that takes `?dry_run=`.
struct Change {
    method: Method,
    path: Vec<String>,
    body: Option<Value>,
}

impl Change {
    fn new(method: Method, path: &[&str], body: Option<Value>) -> Self {
        Self {
            method,
            path: path.iter().map(|s| s.to_string()).collect(),
            body,
        }
    }
}

struct Admin<'a> {
    remote: Remote,
    runtime: &'a tokio::runtime::Runtime,
    output: Output,
    yes: bool,
    dry_run: bool,
    /// The warning the last dry run printed, so the same warning on the
    /// applied change is not printed twice.
    previewed_warning: std::cell::RefCell<Option<String>>,
}

impl Admin<'_> {
    fn call(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Value, Failure> {
        for segment in path {
            check_segment(segment)?;
        }
        Ok(self
            .runtime
            .block_on(self.remote.api(method, path, query, body))?)
    }

    fn get(&self, path: &[&str], query: &[(&str, String)]) -> Result<Value, Failure> {
        self.call(Method::GET, path, query, None)
    }

    fn run(&self, command: &AdminCommand) -> Result<(), Failure> {
        let limit = |limit: &Option<u32>| -> Vec<(&str, String)> {
            limit
                .map(|n| vec![("limit", n.to_string())])
                .unwrap_or_default()
        };
        match command {
            AdminCommand::Whoami => {
                let me = self.get(&["whoami"], &[])?;
                self.show(&me, render::fields)
            }
            AdminCommand::Queries { command } => match command {
                QueriesCommand::Ls { state } => {
                    let query: Vec<_> = state.iter().map(|s| ("state", s.clone())).collect();
                    let queries = self.get(&["queries"], &query)?;
                    self.show(&queries, render::queries)
                }
                QueriesCommand::Get { id } => {
                    let query = self.get(&["queries", id], &[])?;
                    self.show(&query, render::fields)
                }
                QueriesCommand::Kill { id } => {
                    self.change(Change::new(Method::DELETE, &["queries", id], None))
                }
            },
            AdminCommand::Workers { command } => match command {
                WorkersCommand::Ls { limit: n } => {
                    let workers = self.get(&["workers"], &limit(n))?;
                    self.show(&workers, render::workers)
                }
                WorkersCommand::Get { id } => {
                    let worker = self.get(&["workers", id], &[])?;
                    self.show(&worker, render::fields)
                }
                WorkersCommand::Cordon { id } => {
                    self.change(Change::new(Method::POST, &["workers", id, "cordon"], None))
                }
                WorkersCommand::Drain { id } => {
                    self.change(Change::new(Method::POST, &["workers", id, "drain"], None))
                }
                WorkersCommand::Uncordon { id } => self.change(Change::new(
                    Method::POST,
                    &["workers", id, "uncordon"],
                    None,
                )),
            },
            AdminCommand::Admission { command } => match command {
                AdmissionCommand::Get => {
                    let admission = self.get(&["admission"], &[])?;
                    self.show(&admission, render::fields)
                }
                AdmissionCommand::Set {
                    max_running,
                    max_queued,
                } => {
                    let mut body = json!({});
                    if let Some(n) = max_running {
                        body["max_running_queries"] = json!(n);
                    }
                    if let Some(n) = max_queued {
                        body["max_queued_queries"] = json!(n);
                    }
                    self.change(Change::new(Method::PUT, &["admission"], Some(body)))
                }
                AdmissionCommand::Reset => {
                    self.change(Change::new(Method::DELETE, &["admission"], None))
                }
            },
            AdminCommand::Rules { command } => match command {
                RulesCommand::Get => {
                    let rules = self.get(&["access-rules"], &[])?;
                    if self.output == Output::Json {
                        return print_json(&rules);
                    }
                    match rules.get("rules") {
                        Some(Value::Null) | None => {
                            eprintln!("No access rules: everything is allowed.")
                        }
                        Some(body) => {
                            if rules.get("from_config") == Some(&Value::Bool(true)) {
                                eprintln!("(the rules seeded from the config's rules_file)");
                            }
                            print_json(body)?;
                        }
                    }
                    Ok(())
                }
                RulesCommand::Set { file } => {
                    let body = read_json(file)?;
                    self.change(Change::new(Method::PUT, &["access-rules"], Some(body)))
                }
                RulesCommand::Clear => {
                    self.change(Change::new(Method::DELETE, &["access-rules"], None))
                }
            },
            AdminCommand::Users { command } => match command {
                UsersCommand::Ls { limit: n } => {
                    let users = self.get(&["users"], &limit(n))?;
                    self.show(&users, render::users)
                }
                UsersCommand::Create {
                    name,
                    password_stdin,
                } => {
                    let password = new_password(name, *password_stdin)?;
                    let body = json!({ "name": name, "password": password });
                    self.change(Change::new(Method::POST, &["users"], Some(body)))
                }
                UsersCommand::SetPassword {
                    name,
                    password_stdin,
                } => {
                    let password = new_password(name, *password_stdin)?;
                    let body = json!({ "password": password });
                    self.change(Change::new(Method::PATCH, &["users", name], Some(body)))
                }
                UsersCommand::Rm { name } => {
                    self.change(Change::new(Method::DELETE, &["users", name], None))
                }
            },
            AdminCommand::Tokens { command } => self.tokens(command),
            AdminCommand::Catalogs { command } => match command {
                CatalogsCommand::Ls { limit: n } => {
                    let catalogs = self.get(&["catalog-configs"], &limit(n))?;
                    self.show(&catalogs, render::catalogs)
                }
                CatalogsCommand::Get { name } => {
                    let catalog = self.get(&["catalog-configs", name], &[])?;
                    if self.output == Output::Json {
                        return print_json(&catalog);
                    }
                    eprintln!(
                        "Catalog {name}: generation {}{}{}",
                        catalog.get("generation").unwrap_or(&Value::Null),
                        if catalog.get("default") == Some(&Value::Bool(true)) {
                            ", the default"
                        } else {
                            ""
                        },
                        if catalog.get("from_config") == Some(&Value::Bool(true)) {
                            ", from the config"
                        } else {
                            ""
                        },
                    );
                    print_json(catalog.get("spec").unwrap_or(&catalog))
                }
                CatalogsCommand::Create { file } => {
                    let body = read_json(file)?;
                    self.change(Change::new(Method::POST, &["catalog-configs"], Some(body)))
                }
                CatalogsCommand::Update { name, file } => {
                    let body = read_json(file)?;
                    self.change(Change::new(
                        Method::PUT,
                        &["catalog-configs", name],
                        Some(body),
                    ))
                }
                CatalogsCommand::Drop { name } => self.change(Change::new(
                    Method::DELETE,
                    &["catalog-configs", name],
                    None,
                )),
            },
            AdminCommand::Settings { command } => match command {
                SettingsCommand::Get => {
                    let settings = self.get(&["settings"], &[])?;
                    self.show(&settings, render::fields)
                }
                SettingsCommand::Set {
                    slow_query_threshold_ms,
                } => {
                    let body = json!({ "slow_query_threshold_ms": slow_query_threshold_ms });
                    self.change(Change::new(Method::PATCH, &["settings"], Some(body)))
                }
            },
            AdminCommand::Reseed => {
                self.change(Change::new(Method::POST, &["state", "reseed"], None))
            }
            AdminCommand::Audit {
                limit: n,
                cursor,
                for_user,
                action,
            } => {
                let mut query = limit(n);
                if let Some(cursor) = cursor {
                    query.push(("cursor", cursor.to_string()));
                }
                if let Some(user) = for_user {
                    query.push(("user", user.clone()));
                }
                if let Some(action) = action {
                    query.push(("action", action.clone()));
                }
                let audit = self.get(&["audit"], &query)?;
                self.show(&audit, render::audit)
            }
        }
    }

    fn tokens(&self, command: &TokensCommand) -> Result<(), Failure> {
        match command {
            TokensCommand::Ls { for_user, limit } => {
                let listing = match for_user {
                    Some(user) => {
                        let query: Vec<_> =
                            limit.iter().map(|n| ("limit", n.to_string())).collect();
                        self.get(&["users", user, "tokens"], &query)?
                    }
                    None => self.get(&["tokens"], &[])?,
                };
                self.show(&listing, render::tokens)
            }
            TokensCommand::Create {
                for_user,
                name,
                expires_in_days,
                read_only,
                show_token,
                save_to,
            } => {
                // Created before the token is issued, so a path that cannot
                // be written fails first; removed again unless the token
                // lands in it.
                let mut save_to = save_to.as_deref().map(SecretFile::create).transpose()?;
                let mut body = json!({});
                if let Some(name) = name {
                    body["name"] = json!(name);
                }
                if let Some(days) = expires_in_days {
                    body["expires_in_days"] = json!(days);
                }
                if *read_only {
                    body["read_only"] = json!(true);
                }
                let envelope = match for_user {
                    Some(user) => self.apply(Change::new(
                        Method::POST,
                        &["users", user, "tokens"],
                        Some(body),
                    ))?,
                    None => self.issue_own_token(&body, name.as_deref(), *expires_in_days)?,
                };
                let Some(mut envelope) = envelope else {
                    return Ok(());
                };
                // A server before 0.3.7 ignores `read_only` and grants full
                // rights: never hand that token out as a read-only one.
                if *read_only && envelope["result"]["read_only"] != json!(true) {
                    return Err(Failure::Error(format!(
                        "the server does not support read-only tokens and issued one with all \
                         of its user's rights; revoke it with {}",
                        revoke_command(&text(&envelope["result"], "id"), for_user.as_deref())
                    )));
                }
                self.keep_token(
                    &mut envelope,
                    *show_token,
                    save_to.as_mut(),
                    for_user.as_deref(),
                )
            }
            TokensCommand::Revoke { id, for_user } => {
                // Checked before it goes anywhere: a whole token pasted
                // here must not be echoed in an error.
                if !arneb_protocol::auth::is_token_id(id) {
                    return Err(Failure::Usage(
                        "a token id is 16 lowercase hex characters, the part after arneb_ \
                         (arneb admin tokens ls lists them); the argument given is not one, \
                         and is not shown in case it is a token"
                            .to_string(),
                    ));
                }
                self.revoke_token(id, for_user.as_deref())
            }
        }
    }

    fn revoke_token(&self, id: &str, for_user: Option<&str>) -> Result<(), Failure> {
        match for_user {
            Some(user) => self.change(Change::new(
                Method::DELETE,
                &["users", user, "tokens", id],
                None,
            )),
            None => self.revoke_own_token(id),
        }
    }

    /// Writes a read's reply: as it is (`--output json`), or as `table`
    /// renders it.
    fn show(&self, value: &Value, table: fn(&Value) -> render::Rendered) -> Result<(), Failure> {
        if self.output == Output::Json {
            return print_json(value);
        }
        let rendered = table(value).escaped();
        print_table(&rendered.columns, rendered.rows)?;
        for note in rendered.notes {
            eprintln!("{note}");
        }
        Ok(())
    }

    /// Previews `change`, asks, applies it, and reports the outcome.
    fn change(&self, change: Change) -> Result<(), Failure> {
        let Some(envelope) = self.apply(change)? else {
            return Ok(());
        };
        self.report(&envelope)
    }

    /// Writes an applied change's envelope: as it is, or its summary.
    fn report(&self, envelope: &Value) -> Result<(), Failure> {
        if self.output == Output::Json {
            return print_json(envelope);
        }
        write_stdout(&format!(
            "{}\n",
            render::escape_controls(&text(envelope, "summary"))
        ))?;
        self.warn_unless_previewed(envelope);
        Ok(())
    }

    /// Prints `envelope`'s warning, unless the dry run already printed it.
    fn warn_unless_previewed(&self, envelope: &Value) {
        if let Some(warning) = envelope.get("warning").and_then(Value::as_str) {
            if self.previewed_warning.borrow().as_deref() != Some(warning) {
                eprintln!("Warning: {}", render::escape_controls(warning));
            }
        }
    }

    /// Sends `change` as a dry run and prints its summary; then, unless
    /// this is only a dry run or the change is a no-op, asks for
    /// confirmation and applies it. Returns the applied envelope, or `None`
    /// when nothing was applied (and the outcome was already reported).
    fn apply(&self, change: Change) -> Result<Option<Value>, Failure> {
        let path: Vec<&str> = change.path.iter().map(String::as_str).collect();
        let send = |dry_run: bool| {
            self.call(
                change.method.clone(),
                &path,
                &[("dry_run", dry_run.to_string())],
                change.body.as_ref(),
            )
        };
        let preview = send(true)?;
        self.preview(&preview)?;
        if self.dry_run {
            return Ok(None);
        }
        if preview.get("changed") == Some(&Value::Bool(false)) {
            eprintln!("Nothing to change.");
            if self.output == Output::Json {
                print_json(&preview)?;
            }
            return Ok(None);
        }
        self.confirm()?;
        Ok(Some(send(false)?))
    }

    /// Prints a dry run's summary and warning on stderr; with --dry-run and
    /// --output json, its envelope on stdout.
    fn preview(&self, envelope: &Value) -> Result<(), Failure> {
        eprintln!(
            "Dry run: {}",
            render::escape_controls(&text(envelope, "summary"))
        );
        let warning = envelope.get("warning").and_then(Value::as_str);
        if let Some(warning) = warning {
            eprintln!("Warning: {}", render::escape_controls(warning));
        }
        *self.previewed_warning.borrow_mut() = warning.map(str::to_string);
        if self.dry_run && self.output == Output::Json {
            print_json(envelope)?;
        }
        Ok(())
    }

    /// Asks whether to apply the change previewed; `--yes` answers yes. A
    /// stdin that is not a terminal cannot answer, so the change is
    /// refused rather than waited on.
    fn confirm(&self) -> Result<(), Failure> {
        if self.yes {
            return Ok(());
        }
        if !std::io::stdin().is_terminal() {
            return Err(Failure::Usage(
                "not applied: stdin is not a terminal, so the change cannot be confirmed; \
                 pass --yes to apply it, or --dry-run to only preview it"
                    .to_string(),
            ));
        }
        eprint!("Apply this change? [y/N] ");
        let _ = std::io::stderr().flush();
        let mut answer = String::new();
        std::io::stdin()
            .lock()
            .read_line(&mut answer)
            .map_err(|e| Failure::Error(format!("cannot read the answer: {e}")))?;
        if matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
            Ok(())
        } else {
            Err(Failure::Error(
                "not applied: the change was not confirmed".to_string(),
            ))
        }
    }

    /// `POST /api/v2/tokens`, which has no dry run: the summary is built
    /// from the request, and the reply is wrapped in a manage envelope.
    fn issue_own_token(
        &self,
        body: &Value,
        name: Option<&str>,
        days: Option<u32>,
    ) -> Result<Option<Value>, Failure> {
        let me = self.get(&["whoami"], &[])?;
        let user = text(&me, "user");
        let summary = format!(
            "issues {} for {user}{}, {} (no server-side dry run for your own \
             tokens: this summary is the client's)",
            if body["read_only"] == json!(true) {
                "a read-only API token"
            } else {
                "an API token"
            },
            name.map(|n| format!(" named {n:?}")).unwrap_or_default(),
            match days {
                Some(days) => format!("expiring in {days} days"),
                None => "never expiring (until revoked)".to_string(),
            },
        );
        let preview = own_envelope(true, "token.issue", &user, &summary, Value::Null);
        self.preview(&preview)?;
        if self.dry_run {
            return Ok(None);
        }
        self.confirm()?;
        let issued = self.call(Method::POST, &["tokens"], &[], Some(body))?;
        let summary = format!("issued token {} for {user}", text(&issued, "id"));
        let mut envelope = own_envelope(false, "token.issue", &user, &summary, issued);
        if let Some(hint) = envelope["result"].get("hint").and_then(Value::as_str) {
            envelope["warning"] = json!(hint);
        }
        Ok(Some(envelope))
    }

    /// `DELETE /api/v2/tokens/{id}`, which has no dry run: the summary
    /// names the token from the caller's token list.
    fn revoke_own_token(&self, id: &str) -> Result<(), Failure> {
        let listing = self.get(&["tokens"], &[])?;
        let token = listing
            .get("tokens")
            .and_then(Value::as_array)
            .and_then(|tokens| tokens.iter().find(|t| t.get("id") == Some(&json!(id))))
            .cloned()
            .ok_or_else(|| {
                Failure::Error(format!(
                    "{id} is not one of your live tokens (arneb admin tokens ls lists them)"
                ))
            })?;
        let summary = format!(
            "revokes your token {id}{}, created {}; every protocol refuses it at once (no \
             server-side dry run for your own tokens: this summary is the client's)",
            token
                .get("name")
                .and_then(Value::as_str)
                .map(|n| format!(" ({n:?})"))
                .unwrap_or_default(),
            render::time(token.get("created_ms")),
        );
        let preview = own_envelope(true, "token.revoke", id, &summary, Value::Null);
        self.preview(&preview)?;
        if self.dry_run {
            return Ok(());
        }
        self.confirm()?;
        self.call(Method::DELETE, &["tokens", id], &[], None)?;
        let envelope = own_envelope(
            false,
            "token.revoke",
            id,
            &format!("revoked your token {id}"),
            Value::Null,
        );
        self.report(&envelope)
    }

    /// Reports an issued token's envelope, and shows the token once
    /// (`--show-token`) or writes it to `save_to`. It is never in the
    /// JSON output otherwise.
    fn keep_token(
        &self,
        envelope: &mut Value,
        show: bool,
        save_to: Option<&mut SecretFile>,
        for_user: Option<&str>,
    ) -> Result<(), Failure> {
        let token = envelope["result"]
            .get("token")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| Failure::Error("the server returned no token".to_string()))?;
        let id = text(&envelope["result"], "id");
        if let Some(file) = save_to {
            file.write(&token).map_err(|e| {
                Failure::Error(format!(
                    "{e}; the token was issued but not saved: revoke it with {}",
                    revoke_command(&id, for_user)
                ))
            })?;
            let path = file.path.display().to_string();
            envelope["result"]["token"] = json!(format!("<saved to {path}>"));
            self.report(envelope)?;
            eprintln!("The token is in {path} (mode 0600).");
            return Ok(());
        }
        debug_assert!(show);
        eprintln!(
            "Warning: this is the only time the token is shown; it signs in as its user on \
             every protocol until it expires or is revoked. Keep it secret."
        );
        if self.output == Output::Json {
            return print_json(envelope);
        }
        self.warn_unless_previewed(envelope);
        eprintln!("{}", render::escape_controls(&text(envelope, "summary")));
        write_stdout(&format!("{token}\n"))
    }
}

/// A manage envelope for the calls that have none (the caller's own
/// tokens), so `--output json` reads the same for every write.
fn own_envelope(dry_run: bool, action: &str, target: &str, summary: &str, result: Value) -> Value {
    let mut envelope = json!({
        "dry_run": dry_run,
        "action": action,
        "target": target,
        "summary": summary,
        "changed": true,
        "warning": null,
    });
    if !dry_run {
        envelope["result"] = result;
    }
    envelope
}

/// `value[key]` as text: a string as it is, anything else as JSON.
fn text(value: &Value, key: &str) -> String {
    match value.get(key) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn print_json(value: &Value) -> Result<(), Failure> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| Failure::Error(format!("cannot write JSON: {e}")))?;
    write_stdout(&format!("{text}\n"))
}

fn print_table(columns: &[&str], rows: Vec<Vec<String>>) -> Result<(), Failure> {
    use crate::sql::format;
    let (schema, batch) = format::text_result(columns, rows);
    let mut out = Vec::new();
    format::write_text(format::OutputFormat::Table, &schema, &[batch], &mut out)
        .map_err(Failure::Error)?;
    write_stdout(&String::from_utf8_lossy(&out))
}

/// Writes to stdout; a closed pipe (`| head`) is not an error.
fn write_stdout(text: &str) -> Result<(), Failure> {
    let mut out = std::io::stdout().lock();
    match out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        Err(e) => Err(Failure::Error(format!("cannot write the output: {e}"))),
    }
}

/// The JSON in `path` (`-` is stdin).
fn read_json(path: &Path) -> Result<Value, Failure> {
    let text = if path == Path::new("-") {
        let mut text = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut text)
            .map_err(|e| Failure::Usage(format!("cannot read stdin: {e}")))?;
        text
    } else {
        std::fs::read_to_string(path)
            .map_err(|e| Failure::Usage(format!("cannot read {}: {e}", path.display())))?
    };
    serde_json::from_str(&text)
        .map_err(|e| Failure::Usage(format!("{} is not JSON: {e}", path.display())))
}

/// A new password for `user`: the first line of stdin, or asked for twice
/// on the terminal without echo. Never printed.
fn new_password(user: &str, from_stdin: bool) -> Result<String, Failure> {
    let password = if from_stdin {
        let mut line = String::new();
        std::io::stdin()
            .lock()
            .read_line(&mut line)
            .map_err(|e| Failure::Usage(format!("cannot read the password from stdin: {e}")))?;
        line.trim_end_matches(['\r', '\n']).to_string()
    } else {
        let ask = |prompt: String| {
            rpassword::prompt_password(prompt).map_err(|e| {
                Failure::Usage(format!(
                    "cannot ask for {user}'s new password ({e}): pass --password-stdin"
                ))
            })
        };
        let first = ask(format!("New password for {user}: "))?;
        let again = ask(format!("Repeat the password for {user}: "))?;
        if first != again {
            return Err(Failure::Usage("the passwords do not match".to_string()));
        }
        first
    };
    if password.is_empty() {
        return Err(Failure::Usage("the password is empty".to_string()));
    }
    Ok(password)
}

/// A path segment of a manage route: a name or id from the command line.
/// The URL parser drops `.` and `..` segments (`workers get ..` would read
/// `/api/v2/workers`), and an empty one names nothing.
fn check_segment(segment: &str) -> Result<(), Failure> {
    if matches!(segment, "" | "." | "..") {
        return Err(Failure::Usage(format!(
            "{segment:?} is not a name or id (empty, `.` and `..` are refused)"
        )));
    }
    Ok(())
}

/// The command that revokes the token `id`: yours, or `for_user`'s.
fn revoke_command(id: &str, for_user: Option<&str>) -> String {
    match for_user {
        Some(user) => format!("arneb admin tokens revoke {id} --for-user {user}"),
        None => format!("arneb admin tokens revoke {id}"),
    }
}

/// The new file `--save-to` names, created (mode 0600) before the token
/// is issued. Removed when dropped, unless the token was written to it.
struct SecretFile {
    path: PathBuf,
    file: std::fs::File,
    kept: bool,
}

impl SecretFile {
    fn create(path: &Path) -> Result<Self, Failure> {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path).map_err(|e| {
            Failure::Usage(if e.kind() == std::io::ErrorKind::AlreadyExists {
                format!("--save-to {} exists; name a new file", path.display())
            } else {
                format!("--save-to {}: cannot create it: {e}", path.display())
            })
        })?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
            kept: false,
        })
    }

    /// Writes `secret` and keeps the file.
    fn write(&mut self, secret: &str) -> Result<(), String> {
        self.file
            .write_all(format!("{secret}\n").as_bytes())
            .and_then(|()| self.file.sync_all())
            .map_err(|e| format!("cannot write {}: {e}", self.path.display()))?;
        self.kept = true;
        Ok(())
    }
}

impl Drop for SecretFile {
    fn drop(&mut self) {
        if !self.kept {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(clap::Parser)]
    struct Cli {
        #[command(flatten)]
        admin: AdminArgs,
    }

    fn parse(args: &[&str]) -> Result<AdminArgs, clap::Error> {
        let mut all = vec!["admin"];
        all.extend_from_slice(args);
        Cli::try_parse_from(all).map(|c| c.admin)
    }

    #[test]
    fn options_go_before_or_after_the_subcommand() {
        let args = parse(&["--server", "http://h", "queries", "kill", "q1", "--yes"]).unwrap();
        assert!(args.yes);
        assert_eq!(args.server.as_deref(), Some("http://h"));
        let args = parse(&["workers", "ls", "--output", "json", "--profile", "p"]).unwrap();
        assert_eq!(args.output, Output::Json);
        assert_eq!(args.profile.as_deref(), Some("p"));
    }

    #[test]
    fn a_new_token_must_be_shown_or_saved() {
        assert!(parse(&["tokens", "create"]).is_err());
        assert!(parse(&["tokens", "create", "--show-token"]).is_ok());
        assert!(parse(&["tokens", "create", "--save-to", "t"]).is_ok());
        assert!(parse(&["tokens", "create", "--show-token", "--save-to", "t"]).is_err());
        assert!(parse(&["admission", "set"]).is_err());
        assert!(parse(&["admission", "set", "--max-queued", "3"]).is_ok());
    }

    #[test]
    fn dot_segments_and_empty_names_are_refused() {
        for bad in ["", ".", ".."] {
            assert!(
                matches!(check_segment(bad), Err(Failure::Usage(_))),
                "{bad:?}"
            );
        }
        for good in ["worker-1", "...", ".x", "a.b"] {
            assert!(check_segment(good).is_ok(), "{good:?}");
        }
    }

    #[test]
    fn the_revoke_hint_names_the_tokens_user() {
        assert_eq!(
            revoke_command("0123456789abcdef", None),
            "arneb admin tokens revoke 0123456789abcdef"
        );
        assert_eq!(
            revoke_command("0123456789abcdef", Some("bob")),
            "arneb admin tokens revoke 0123456789abcdef --for-user bob"
        );
    }

    #[test]
    fn a_secret_file_is_removed_unless_written() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t");
        drop(SecretFile::create(&path).ok().unwrap());
        assert!(!path.exists(), "an unused file is removed");
        let mut file = SecretFile::create(&path).ok().unwrap();
        assert!(
            matches!(SecretFile::create(&path), Err(Failure::Usage(m)) if m.contains("exists"))
        );
        file.write("s3cret").unwrap();
        drop(file);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "s3cret\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
            let dangling = dir.path().join("dangling");
            std::os::unix::fs::symlink(dir.path().join("nowhere"), &dangling).unwrap();
            assert!(SecretFile::create(&dangling).is_err());
            assert!(!dir.path().join("nowhere").exists());
        }
        assert!(SecretFile::create(Path::new("")).is_err());
    }

    #[test]
    fn the_client_envelope_has_a_result_only_when_applied() {
        let preview = own_envelope(true, "token.revoke", "abc", "revokes", Value::Null);
        assert!(preview.get("result").is_none());
        assert_eq!(preview["dry_run"], true);
        let applied = own_envelope(false, "token.issue", "alice", "issued", json!({"id": "x"}));
        assert_eq!(applied["result"]["id"], "x");
    }
}
