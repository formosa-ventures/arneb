use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use arneb_common::types::DataType;
use arneb_common::ServerConfig;
use arneb_connectors::{CloudStorageConfig, S3StorageConfig};
use arneb_postgresql::SslMode;
use arneb_protocol::{AuthMethod, PgwireTlsMode, ScramVerifier, UserCredentials};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
pub struct AppConfig {
    #[serde(flatten)]
    pub server: ServerConfig,

    #[serde(default)]
    pub tables: Vec<TableConfig>,

    #[serde(default)]
    pub cluster: ClusterConfig,

    /// Global storage backend configuration.
    #[serde(default)]
    pub storage: StorageConfig,

    /// External catalog configurations (e.g., Hive Metastore).
    #[serde(default)]
    pub catalogs: Vec<CatalogConfig>,

    /// Memory budget configuration for spillable operators.
    #[serde(default)]
    pub memory: MemoryConfig,

    /// Client authentication for the PostgreSQL wire protocol.
    #[serde(default)]
    pub auth: AuthConfig,

    /// Trino client REST protocol listener (coordinator/standalone only).
    #[serde(default)]
    pub trino: TrinoProtocolConfig,

    /// Optional Arrow Flight SQL client listener, separate from cluster RPC.
    #[serde(default)]
    pub flight_sql: FlightSqlConfig,

    /// TLS for client listeners (pgwire, Trino and Flight SQL), with effective
    /// settings in [`TlsConfig::settings`] after [`AppConfig::load`].
    #[serde(default)]
    pub tls: TlsConfig,

    /// Web UI listener (coordinator/standalone only).
    #[serde(default)]
    pub web: WebConfig,

    /// Admission control (coordinator/standalone only); effective values
    /// after [`AppConfig::load`].
    #[serde(default)]
    pub admission: AdmissionConfig,

    /// Agent query API limits (coordinator/standalone only); effective
    /// values after [`AppConfig::load`].
    #[serde(default)]
    pub agent_api: AgentApiConfig,

    /// MCP endpoint (`/mcp` on the Web port; coordinator/standalone only);
    /// effective values after [`AppConfig::load`].
    #[serde(default)]
    pub mcp: McpConfig,

    /// Reading files directly in SQL (`read_parquet`, `FROM 'path'`);
    /// effective values after [`AppConfig::load`].
    #[serde(default)]
    pub files: FilesConfig,

    /// OAuth resource-server settings for `/mcp` (startup-only); effective
    /// values after [`AppConfig::load`].
    #[serde(default)]
    pub oauth: OAuthConfig,

    /// Query metrics and the slow-query log (coordinator/standalone only);
    /// effective values after [`AppConfig::load`].
    #[serde(default)]
    pub observability: ObservabilityConfig,

    /// Access rules (coordinator/standalone only); effective values after
    /// [`AppConfig::load`].
    #[serde(default)]
    pub access_control: AccessControlConfig,

    /// Coordinator state store (users, API tokens); effective values after
    /// [`AppConfig::load`].
    #[serde(default)]
    pub state: StateConfig,

    /// Retention of the audit log (`<state file name>.audit.jsonl` next to the
    /// state file);
    /// effective values after [`AppConfig::load`].
    #[serde(default)]
    pub audit: AuditConfig,
}

/// `[audit]` section: retention of the audit log, kept as
/// `<state file name>.audit.jsonl` in the directory of `[state] path` (in memory
/// without one).
///
/// ```toml
/// [audit]
/// max_entries    = 10000   # ARNEB_AUDIT_MAX_ENTRIES; 1..=1000000
/// retention_days = 90      # ARNEB_AUDIT_RETENTION_DAYS; 0 = no age limit
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuditConfig {
    /// Most entries kept; older ones are dropped at compaction.
    pub max_entries: usize,
    /// Days an entry is kept; `0` means no age limit.
    pub retention_days: u32,
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            max_entries: 10_000,
            retention_days: 90,
        }
    }
}

impl AuditConfig {
    /// The accepted `max_entries` range.
    pub const MAX_ENTRIES: std::ops::RangeInclusive<usize> = 1..=1_000_000;

    /// Apply `ARNEB_AUDIT_MAX_ENTRIES` and `ARNEB_AUDIT_RETENTION_DAYS`
    /// (env > file > defaults).
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(v) = env("ARNEB_AUDIT_MAX_ENTRIES") {
            self.max_entries = v.trim().parse().map_err(|_| {
                anyhow::anyhow!(
                    "invalid ARNEB_AUDIT_MAX_ENTRIES value '{v}' (expected a positive integer)"
                )
            })?;
        }
        if let Some(v) = env("ARNEB_AUDIT_RETENTION_DAYS") {
            self.retention_days = v.trim().parse().map_err(|_| {
                anyhow::anyhow!(
                    "invalid ARNEB_AUDIT_RETENTION_DAYS value '{v}' \
                     (expected a non-negative integer, 0 = no age limit)"
                )
            })?;
        }
        Ok(())
    }

    /// `max_entries` must be in [`Self::MAX_ENTRIES`].
    pub fn validate(&self) -> Result<()> {
        anyhow::ensure!(
            Self::MAX_ENTRIES.contains(&self.max_entries),
            "[audit] max_entries / ARNEB_AUDIT_MAX_ENTRIES = {} must be between {} and {}",
            self.max_entries,
            Self::MAX_ENTRIES.start(),
            Self::MAX_ENTRIES.end()
        );
        Ok(())
    }

    /// The settings for [`arneb_state::AuditLog::open`].
    pub fn settings(&self) -> arneb_state::AuditSettings {
        arneb_state::AuditSettings {
            max_entries: self.max_entries,
            retention_days: self.retention_days,
        }
    }
}

/// `[state]` section: where the coordinator keeps its mutable state (users,
/// API tokens).
///
/// ```toml
/// [state]
/// path = "/var/lib/arneb/state.json"   # ARNEB_STATE_PATH
/// ```
///
/// Unset: the state lives in memory only and API tokens are lost on restart.
/// Config-seeded users follow `[[auth.users]]` on every start: a changed
/// `password_hash` or a removed user revokes that user's tokens.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StateConfig {
    /// Where the state file lives; `None` keeps the state in memory.
    pub path: Option<PathBuf>,
}

impl StateConfig {
    /// Apply `ARNEB_STATE_PATH` (env > file); an empty value is an error.
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(v) = env("ARNEB_STATE_PATH") {
            let v = v.trim();
            anyhow::ensure!(!v.is_empty(), "ARNEB_STATE_PATH is set but empty");
            self.path = Some(v.into());
        }
        Ok(())
    }
}

/// `[access_control]` section (file-based-access-control).
///
/// ```toml
/// [access_control]
/// rules_file = "/etc/arneb/rules.json"   # ARNEB_ACCESS_CONTROL_RULES_FILE
/// admin_users = ["root"]                 # ARNEB_ADMIN_USERS (comma list)
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AccessControlConfig {
    /// A rules file in Trino's file-based access control format. Unset:
    /// every user may read every table.
    pub rules_file: Option<std::path::PathBuf>,
    /// Users who hold the manage privilege (password auth only).
    pub admin_users: Vec<String>,
}

impl AccessControlConfig {
    /// Apply `ARNEB_ACCESS_CONTROL_RULES_FILE` (env > file); an empty value
    /// is an error. `ARNEB_ADMIN_USERS` is a comma list, trimmed with blanks
    /// dropped; a value with no names left counts as unset.
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(v) = env("ARNEB_ACCESS_CONTROL_RULES_FILE") {
            let v = v.trim();
            anyhow::ensure!(
                !v.is_empty(),
                "ARNEB_ACCESS_CONTROL_RULES_FILE is set but empty"
            );
            self.rules_file = Some(v.into());
        }
        // An empty value counts as unset; a list is trimmed, blanks dropped.
        if let Some(v) = env("ARNEB_ADMIN_USERS") {
            let users: Vec<String> = v
                .split(',')
                .map(str::trim)
                .filter(|u| !u.is_empty())
                .map(str::to_owned)
                .collect();
            if !users.is_empty() {
                self.admin_users = users;
            }
        }
        Ok(())
    }

    /// Read and parse the rules file, if one is set: its text and the
    /// parsed rules.
    pub fn load_rules_text(&self) -> Result<Option<(String, arneb_catalog::AccessRules)>> {
        let Some(path) = &self.rules_file else {
            return Ok(None);
        };
        let text = std::fs::read_to_string(path).map_err(|e| {
            anyhow::anyhow!("cannot read access rules file {}: {e}", path.display())
        })?;
        let rules = arneb_catalog::AccessRules::from_json(&text)
            .map_err(|e| anyhow::anyhow!("access rules file {}: {e}", path.display()))?;
        Ok(Some((text, rules)))
    }
}

/// The startup access rules ([`resolve_access_rules`]).
pub struct ResolvedRules {
    /// The live rules every protocol and the Web API share.
    pub handle: arneb_catalog::RulesHandle,
    /// `"config"` (the rules file, no state store) or `"state"` (the copy in
    /// the state store, which wins under password auth).
    pub source: &'static str,
    /// What seeding did; `None` without a state store.
    pub seed: Option<arneb_state::RulesSeed>,
}

/// The startup refusal for a rules file edited since it was seeded while
/// the stored rules were changed at runtime (Ruling R14).
pub fn rules_file_changed(config: &AccessControlConfig) -> anyhow::Error {
    let rules_file = config
        .rules_file
        .as_ref()
        .map_or_else(|| "(unset)".to_owned(), |p| p.display().to_string());
    anyhow::anyhow!(
        "[access_control] rules_file {rules_file} changed since it was seeded, but the access \
         rules in the state store were changed at runtime since then: refusing to pick one. \
         Restart with --reseed-state to replace the stored state with the config file (the \
         users, catalogs, rules and settings become the config's; re-seeded users' tokens \
         are revoked), or restore the rules file to its last seeded version to keep the \
         runtime rules (copying GET /api/v2/access-rules into the file then makes them the \
         file's)"
    )
}

/// Pick the startup access rules (runtime-config D1). Without a state store
/// (`[auth] type = "none"`) they are the rules file's, as before. With one,
/// the rules file seeds the state on its first start (or with `reseed`).
/// On a later start, rules that came from the file follow it: a changed
/// rules file is stored again (INFO). Rules changed at runtime are kept
/// over a rules file unchanged since it was last seeded (WARN); a rules
/// file edited since then refuses the start, naming `--reseed-state`. A
/// rules file that cannot be read or parsed is fatal. `loaded` is the rules
/// file as the caller already read it (`Some`), so it is read only once;
/// `None` reads it here.
pub fn resolve_access_rules(
    config: &AccessControlConfig,
    store: Option<&arneb_state::StateStore>,
    reseed: bool,
    loaded: Option<Option<(String, arneb_catalog::AccessRules)>>,
) -> Result<ResolvedRules> {
    let file = match loaded {
        Some(file) => file,
        None => config.load_rules_text()?,
    };
    let Some(store) = store else {
        return Ok(ResolvedRules {
            handle: arneb_catalog::RulesHandle::new(file.map(|(_, rules)| Arc::new(rules))),
            source: "config",
            seed: None,
        });
    };
    let text = file.as_ref().map(|(text, _)| text.as_str());
    let seed = store
        .seed_rules(text, reseed)
        .map_err(|e| anyhow::anyhow!("cannot seed the access rules: {e}"))?;
    let rules_file = || {
        config
            .rules_file
            .as_ref()
            .map_or_else(|| "(unset)".to_owned(), |p| p.display().to_string())
    };
    match seed {
        arneb_state::RulesSeed::FollowedFile => tracing::info!(
            target: "arneb::config",
            rules_file = %rules_file(),
            "[access_control] rules_file changed since it was seeded and the stored rules \
             were never changed at runtime; the state store now holds the file's rules"
        ),
        arneb_state::RulesSeed::Diverged => {
            let what = config.rules_file.as_ref().map_or_else(
                || "rules_file is not set, but the state store holds access rules".to_owned(),
                |p| {
                    format!(
                        "rules_file {} differs from the access rules in the state store",
                        p.display()
                    )
                },
            );
            tracing::warn!(
                target: "arneb::config",
                "[access_control] {what} (they were changed at runtime); the state store's \
                 rules are used. Preview a re-seed with POST /api/v2/state/reseed?dry_run=true"
            );
        }
        arneb_state::RulesSeed::FileChanged => return Err(rules_file_changed(config)),
        arneb_state::RulesSeed::Seeded | arneb_state::RulesSeed::Unchanged => {}
    }
    let rules = match store.access_rules() {
        Some(stored) => Some(Arc::new(
            arneb_catalog::AccessRules::from_json(&stored.json)
                .map_err(|e| anyhow::anyhow!("the access rules in the state store: {e}"))?,
        )),
        None => None,
    };
    Ok(ResolvedRules {
        handle: arneb_catalog::RulesHandle::new(rules),
        source: "state",
        seed: Some(seed),
    })
}

/// `[web]` section.
///
/// ```toml
/// [web]
/// bind_address = "0.0.0.0"   # ARNEB_WEB_BIND_ADDRESS
/// metrics_auth = false       # ARNEB_WEB_METRICS_AUTH
/// ```
///
/// Under `[auth] type = "password"` the Web UI and `/api/v1` require sign-in,
/// but the Web port serves plain HTTP and shows query text, so it binds to
/// `127.0.0.1` unless this is set.
/// The port stays at the pgwire port + 1000.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebConfig {
    #[serde(default)]
    pub bind_address: Option<String>,
    /// Require credentials for `/metrics` under password auth. Default:
    /// `false` (unauthenticated, so scrapers work unchanged).
    #[serde(default)]
    pub metrics_auth: bool,
}

impl WebConfig {
    /// Apply `ARNEB_WEB_BIND_ADDRESS` and `ARNEB_WEB_METRICS_AUTH` (env > file).
    pub fn apply_env_overrides(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(v) = env("ARNEB_WEB_BIND_ADDRESS") {
            self.bind_address = Some(v);
        }
        if let Some(v) = env("ARNEB_WEB_METRICS_AUTH") {
            self.metrics_auth = parse_env_bool("ARNEB_WEB_METRICS_AUTH", &v)?;
        }
        Ok(())
    }
}

/// Why the Web UI binds where it does (logged on `arneb::config`).
pub const WEB_BIND_DEFAULT: &str = "default";
pub const WEB_BIND_LOOPBACK: &str = "loopback (auth=password)";
pub const WEB_BIND_EXPLICIT: &str = "explicit";

/// Resolve the Web UI bind host: an explicit `[web] bind_address` wins;
/// otherwise `127.0.0.1` under password auth and the server's
/// `bind_address` without it. Returns `(host, reason)`.
pub fn resolve_web_bind(
    auth: AuthType,
    server_bind: &str,
    web_bind: Option<&str>,
) -> Result<(String, &'static str)> {
    let (host, reason) = match (web_bind.map(str::trim), auth) {
        (Some(explicit), _) => (explicit.to_owned(), WEB_BIND_EXPLICIT),
        (None, AuthType::Password) => ("127.0.0.1".to_owned(), WEB_BIND_LOOPBACK),
        (None, AuthType::None) => (server_bind.to_owned(), WEB_BIND_DEFAULT),
    };
    if host != "localhost" && host.parse::<std::net::IpAddr>().is_err() {
        bail!("invalid [web] bind_address '{host}' (expected an IP address)");
    }
    Ok((host, reason))
}

/// Whether a bind host only listens on loopback.
pub fn is_loopback_host(host: &str) -> bool {
    host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// `[tls]` section: one certificate for both client-facing listeners.
///
/// ```toml
/// [tls]
/// cert_path = "/etc/arneb/server.crt"   # PEM chain, leaf first  (ARNEB_TLS_CERT_PATH)
/// key_path  = "/etc/arneb/server.key"   # PEM private key        (ARNEB_TLS_KEY_PATH)
/// pgwire    = "required"                # "required" (default) | "optional" (ARNEB_TLS_PGWIRE)
/// ```
///
/// Setting both `ARNEB_TLS_*_PATH` variables enables TLS without the section.
/// After [`AppConfig::load`], [`TlsConfig::settings`] holds the effective
/// settings (env applied, validated); `None` means TLS is off.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "TlsSection")]
pub struct TlsConfig {
    /// Effective settings, set by [`TlsConfig::apply_env`]; `None` = off.
    pub settings: Option<TlsSettings>,
    /// Whether the file has a `[tls]` section. A section turns TLS on, so
    /// one without paths is an error, while no section and no path env
    /// leaves TLS off. Only deserializing a section sets it.
    present: bool,
    /// The file's values, kept raw so env overrides apply before
    /// validation (env > file): a valid `ARNEB_TLS_PGWIRE` still wins over a
    /// bad file value.
    file: TlsSection,
}

/// The `[tls]` keys as written in the file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct TlsSection {
    cert_path: Option<PathBuf>,
    key_path: Option<PathBuf>,
    pgwire: Option<String>,
}

impl From<TlsSection> for TlsConfig {
    fn from(file: TlsSection) -> Self {
        Self {
            settings: None,
            present: true,
            file,
        }
    }
}

/// Validated `[tls]` settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsSettings {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub pgwire: PgwireTlsMode,
}

impl TlsConfig {
    /// Apply `ARNEB_TLS_*` overrides (looked up through `env`) over the file
    /// section (env > file > defaults), validate, and store the result in
    /// [`TlsConfig::settings`].
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        let mut c = self.file.clone();
        if let Some(v) = env("ARNEB_TLS_CERT_PATH") {
            c.cert_path = Some(PathBuf::from(v));
        }
        if let Some(v) = env("ARNEB_TLS_KEY_PATH") {
            c.key_path = Some(PathBuf::from(v));
        }
        if let Some(v) = env("ARNEB_TLS_PGWIRE") {
            c.pgwire = Some(v);
        }
        let pgwire = match c.pgwire.as_deref() {
            None => PgwireTlsMode::default(),
            Some(m) => m
                .parse()
                .map_err(|e| anyhow::anyhow!("[tls] pgwire: {e}"))?,
        };
        self.settings = match (c.cert_path, c.key_path) {
            (Some(cert_path), Some(key_path)) => Some(TlsSettings {
                cert_path,
                key_path,
                pgwire,
            }),
            (None, None) if !self.present && c.pgwire.is_none() => None,
            (Some(_), None) => {
                bail!("[tls] key_path is required when cert_path is set (or ARNEB_TLS_KEY_PATH)")
            }
            (None, Some(_)) => {
                bail!("[tls] cert_path is required when key_path is set (or ARNEB_TLS_CERT_PATH)")
            }
            (None, None) => bail!(
                "[tls] cert_path and key_path are required (or ARNEB_TLS_CERT_PATH / ARNEB_TLS_KEY_PATH)"
            ),
        };
        Ok(())
    }
}

/// `[admission]` section: how many queries run at once, how many may wait,
/// and the server-wide statement timeout. After [`AppConfig::load`] the
/// fields hold the effective values (env applied, validated).
///
/// ```toml
/// [admission]
/// max_running_queries = 8     # ARNEB_MAX_RUNNING_QUERIES; 0 = unlimited
/// max_queued_queries  = 256   # ARNEB_MAX_QUEUED_QUERIES
/// statement_timeout   = "0"   # ARNEB_STATEMENT_TIMEOUT; e.g. "30s", "5min", 30000 (ms)
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AdmissionConfig {
    /// `0` = unlimited (admission-control decisions log #1: default 8).
    pub max_running_queries: usize,
    /// Decisions log #2: default 256.
    pub max_queued_queries: usize,
    /// Server default for sessions that set no timeout; `None` = off.
    /// Resolved by [`AdmissionConfig::apply_env`] from
    /// `ARNEB_STATEMENT_TIMEOUT` or, failing that, the file value.
    #[serde(skip)]
    pub statement_timeout: Option<std::time::Duration>,
    /// The file's `statement_timeout`, unparsed: it is validated only once
    /// the env override is known, so a valid `ARNEB_STATEMENT_TIMEOUT`
    /// still wins over a bad file value (env > file).
    #[serde(
        rename = "statement_timeout",
        deserialize_with = "deserialize_time_limit_text"
    )]
    statement_timeout_file: Option<String>,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            max_running_queries: 8,
            max_queued_queries: 256,
            statement_timeout: None,
            statement_timeout_file: None,
        }
    }
}

/// A time limit written as milliseconds (`30000`) or a string (`"30s"`),
/// kept as text; [`AdmissionConfig::apply_env`] parses it.
fn deserialize_time_limit_text<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Value {
        Millis(u64),
        Text(String),
    }
    let text = match Value::deserialize(d)? {
        Value::Millis(ms) => ms.to_string(),
        Value::Text(t) => t,
    };
    Ok(Some(text))
}

impl AdmissionConfig {
    /// Apply `ARNEB_MAX_RUNNING_QUERIES`, `ARNEB_MAX_QUEUED_QUERIES` and
    /// `ARNEB_STATEMENT_TIMEOUT` (looked up through `env`) over the file
    /// values (env > file > defaults), then validate the effective
    /// statement timeout, naming its source in the error.
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        for (var, field) in [
            ("ARNEB_MAX_RUNNING_QUERIES", &mut self.max_running_queries),
            ("ARNEB_MAX_QUEUED_QUERIES", &mut self.max_queued_queries),
        ] {
            if let Some(v) = env(var) {
                *field = v.trim().parse().map_err(|_| {
                    anyhow::anyhow!("invalid {var} value '{v}' (expected a non-negative integer)")
                })?;
            }
        }
        let source = match env("ARNEB_STATEMENT_TIMEOUT") {
            Some(v) => Some(("ARNEB_STATEMENT_TIMEOUT", v)),
            None => self
                .statement_timeout_file
                .clone()
                .map(|v| ("[admission] statement_timeout", v)),
        };
        if let Some((name, v)) = source {
            self.statement_timeout = arneb_common::duration::parse_time_limit(&v)
                .map_err(|e| anyhow::anyhow!("invalid {name} value: {e}"))?;
        }
        Ok(())
    }
}

/// The admission limits a coordinator starts with (manage-api D9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAdmission {
    /// The limits to apply.
    pub limits: arneb_state::AdmissionLimits,
    /// `"config"` (the `[admission]` seed) or `"state"` (a runtime value
    /// stored in the state store).
    pub source: &'static str,
    /// Each knob whose config value a stored value overrides:
    /// `(knob, config value, stored value)`.
    pub diverging: Vec<(&'static str, usize, usize)>,
}

/// Pick the startup admission limits: a value stored at runtime wins over
/// the config seed, and each knob it changes is reported as diverging.
pub fn resolve_admission_limits(
    config: &AdmissionConfig,
    stored: Option<arneb_state::AdmissionLimits>,
) -> ResolvedAdmission {
    let Some(stored) = stored else {
        return ResolvedAdmission {
            limits: arneb_state::AdmissionLimits {
                max_running_queries: config.max_running_queries,
                max_queued_queries: config.max_queued_queries,
            },
            source: "config",
            diverging: Vec::new(),
        };
    };
    let diverging = [
        (
            "max_running_queries",
            config.max_running_queries,
            stored.max_running_queries,
        ),
        (
            "max_queued_queries",
            config.max_queued_queries,
            stored.max_queued_queries,
        ),
    ]
    .into_iter()
    .filter(|(_, from_config, from_state)| from_config != from_state)
    .collect();
    ResolvedAdmission {
        limits: stored,
        source: "state",
        diverging,
    }
}

/// `[agent_api]` section: limits of the agent query API. After
/// [`AppConfig::load`] the fields hold the effective values (env applied,
/// validated).
///
/// ```toml
/// [agent_api]
/// default_max_rows   = 1000      # ARNEB_AGENT_DEFAULT_MAX_ROWS
/// max_rows           = 10000     # ARNEB_AGENT_MAX_ROWS
/// default_page_bytes = 262144    # ARNEB_AGENT_DEFAULT_PAGE_BYTES
/// max_page_bytes     = 4194304   # ARNEB_AGENT_MAX_PAGE_BYTES
/// max_cell_bytes     = 8192      # ARNEB_AGENT_MAX_CELL_BYTES
/// max_retained_bytes = 67108864  # ARNEB_AGENT_MAX_RETAINED_BYTES
/// max_user_retained_bytes = 268435456  # ARNEB_AGENT_MAX_USER_RETAINED_BYTES
/// max_total_retained_bytes = 1073741824  # ARNEB_AGENT_MAX_TOTAL_RETAINED_BYTES
/// max_wait_ms        = 10000     # ARNEB_AGENT_MAX_WAIT_MS
/// idle_timeout_secs  = 600       # ARNEB_AGENT_IDLE_TIMEOUT_SECS
/// max_scan_bytes     = 0         # ARNEB_AGENT_MAX_SCAN_BYTES; 0 = no budget
/// read_only          = false     # ARNEB_AGENT_READ_ONLY
/// audit_statements   = "off"     # ARNEB_AGENT_AUDIT_STATEMENTS; "writes", "all"
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgentApiConfig {
    /// Rows a statement retains when the request names no `max_rows`, and
    /// the default listing `limit`.
    pub default_max_rows: usize,
    /// Ceiling for a statement's `max_rows` and a listing's `limit`.
    pub max_rows: usize,
    /// Response bytes per result page when the request names no limit.
    pub default_page_bytes: usize,
    /// Ceiling for a requested page size.
    pub max_page_bytes: usize,
    /// Longest cell, in bytes of a string's UTF-8 text (other values: of
    /// their JSON); longer cells are cut.
    pub max_cell_bytes: usize,
    /// Arrow memory one finished statement may retain; must not exceed
    /// `max_user_retained_bytes`.
    pub max_retained_bytes: usize,
    /// Arrow memory one user's statements may retain together; must not
    /// exceed `max_total_retained_bytes`. Raised to `max_retained_bytes`
    /// when below it (a user could otherwise never retain one full
    /// statement), with a warning at startup.
    pub max_user_retained_bytes: usize,
    /// Arrow memory all finished statements together may retain.
    pub max_total_retained_bytes: usize,
    /// Longest any request waits before answering "still running".
    pub max_wait_ms: u64,
    /// Idle time before a statement is reaped; at least `max_wait_ms`.
    pub idle_timeout_secs: u64,
    /// Scan-byte budget of every agent statement, from the planned scans'
    /// table statistics, checked before it runs; also the ceiling for a
    /// request's `max_scan_bytes`. `0`: no budget.
    pub max_scan_bytes: u64,
    /// Run every agent statement (`/api/v2/statements`, `/mcp`) read-only.
    pub read_only: bool,
    /// Which agent statements are recorded in the audit log: `off`, `writes`
    /// or `all`.
    #[serde(deserialize_with = "audit_statements")]
    pub audit_statements: arneb_protocol::agent::AuditStatements,
    /// The configured `max_user_retained_bytes` when it was below
    /// `max_retained_bytes` and raised to it; logged as a warning once
    /// tracing is up.
    #[serde(skip)]
    pub user_share_raised_from: Option<usize>,
}

impl Default for AgentApiConfig {
    fn default() -> Self {
        let d = arneb_protocol::agent::AgentLimits::default();
        Self {
            default_max_rows: d.default_max_rows,
            max_rows: d.max_rows,
            default_page_bytes: d.default_page_bytes,
            max_page_bytes: d.max_page_bytes,
            max_cell_bytes: d.max_cell_bytes,
            max_retained_bytes: d.max_retained_bytes,
            max_user_retained_bytes: d.max_user_retained_bytes,
            max_total_retained_bytes: d.max_total_retained_bytes,
            max_wait_ms: d.max_wait.as_millis() as u64,
            idle_timeout_secs: d.idle_timeout.as_secs(),
            max_scan_bytes: d.max_scan_bytes.unwrap_or(0),
            read_only: d.read_only,
            audit_statements: d.audit_statements,
            user_share_raised_from: None,
        }
    }
}

fn audit_statements<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<arneb_protocol::agent::AuditStatements, D::Error> {
    String::deserialize(d)?
        .parse()
        .map_err(serde::de::Error::custom)
}

impl AgentApiConfig {
    /// The limits as the agent service consumes them.
    pub fn limits(&self) -> arneb_protocol::agent::AgentLimits {
        arneb_protocol::agent::AgentLimits {
            default_max_rows: self.default_max_rows,
            max_rows: self.max_rows,
            default_page_bytes: self.default_page_bytes,
            max_page_bytes: self.max_page_bytes,
            max_cell_bytes: self.max_cell_bytes,
            max_retained_bytes: self.max_retained_bytes,
            max_user_retained_bytes: self.max_user_retained_bytes,
            max_total_retained_bytes: self.max_total_retained_bytes,
            max_wait: std::time::Duration::from_millis(self.max_wait_ms),
            idle_timeout: std::time::Duration::from_secs(self.idle_timeout_secs),
            max_scan_bytes: (self.max_scan_bytes > 0).then_some(self.max_scan_bytes),
            read_only: self.read_only,
            audit_statements: self.audit_statements,
        }
    }

    /// Apply the `ARNEB_AGENT_*` variables (looked up through `env`) over
    /// the file values (env > file > defaults), then validate the result.
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        fn set<T: std::str::FromStr>(
            env: &impl Fn(&str) -> Option<String>,
            var: &str,
            field: &mut T,
        ) -> Result<()> {
            if let Some(v) = env(var) {
                *field = v.trim().parse().map_err(|_| {
                    anyhow::anyhow!("invalid {var} value '{v}' (expected a non-negative integer)")
                })?;
            }
            Ok(())
        }
        set(
            &env,
            "ARNEB_AGENT_DEFAULT_MAX_ROWS",
            &mut self.default_max_rows,
        )?;
        set(&env, "ARNEB_AGENT_MAX_ROWS", &mut self.max_rows)?;
        set(
            &env,
            "ARNEB_AGENT_DEFAULT_PAGE_BYTES",
            &mut self.default_page_bytes,
        )?;
        set(&env, "ARNEB_AGENT_MAX_PAGE_BYTES", &mut self.max_page_bytes)?;
        set(&env, "ARNEB_AGENT_MAX_CELL_BYTES", &mut self.max_cell_bytes)?;
        set(
            &env,
            "ARNEB_AGENT_MAX_RETAINED_BYTES",
            &mut self.max_retained_bytes,
        )?;
        set(
            &env,
            "ARNEB_AGENT_MAX_USER_RETAINED_BYTES",
            &mut self.max_user_retained_bytes,
        )?;
        set(
            &env,
            "ARNEB_AGENT_MAX_TOTAL_RETAINED_BYTES",
            &mut self.max_total_retained_bytes,
        )?;
        set(&env, "ARNEB_AGENT_MAX_WAIT_MS", &mut self.max_wait_ms)?;
        set(
            &env,
            "ARNEB_AGENT_IDLE_TIMEOUT_SECS",
            &mut self.idle_timeout_secs,
        )?;
        set(&env, "ARNEB_AGENT_MAX_SCAN_BYTES", &mut self.max_scan_bytes)?;
        if let Some(v) = env("ARNEB_AGENT_READ_ONLY") {
            self.read_only = parse_env_bool("ARNEB_AGENT_READ_ONLY", &v)?;
        }
        if let Some(v) = env("ARNEB_AGENT_AUDIT_STATEMENTS") {
            self.audit_statements = v
                .trim()
                .parse()
                .map_err(|e| anyhow::anyhow!("invalid ARNEB_AGENT_AUDIT_STATEMENTS: {e}"))?;
        }

        // Only the per-statement cap was raised (say to 512 MiB, with a
        // larger total): follow it rather than refuse to start.
        if self.max_user_retained_bytes < self.max_retained_bytes {
            self.user_share_raised_from = Some(self.max_user_retained_bytes);
            self.max_user_retained_bytes = self.max_retained_bytes;
        }
        self.limits()
            .validate()
            .map_err(|e| anyhow::anyhow!("invalid [agent_api] settings: {e}"))
    }
}

/// `[files]` section: whether SQL may read files directly with
/// `read_parquet('data/*.parquet')` or `FROM 'data/*.parquet'`, through the
/// same storage settings as `[[tables]]` (local paths, S3, GCS, Azure).
///
/// Off by default: a user who may read files can read any file the server
/// process can, including the files behind tables that access rules hide
/// from them. `users` limits who may; without it, every user may when no
/// access rules are configured and nobody may when they are.
///
/// ```toml
/// [files]
/// enabled = false          # ARNEB_FILES_ENABLED
/// writes  = false          # ARNEB_FILES_WRITES
/// users   = ["etl", "ana"] # ARNEB_FILES_USERS (comma-separated)
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FilesConfig {
    /// Let queries read files directly (coordinator and standalone).
    pub enabled: bool,
    /// Let the same users write files with `COPY ... TO` (needs
    /// `enabled`).
    pub writes: bool,
    /// The users who may read files. `None`: every user when no access
    /// rules are configured, nobody when they are.
    pub users: Option<Vec<String>>,
}

impl FilesConfig {
    /// Apply `ARNEB_FILES_ENABLED`, `ARNEB_FILES_WRITES` and
    /// `ARNEB_FILES_USERS` (looked up through `env`) over the file values
    /// (env > file > default).
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(v) = env("ARNEB_FILES_ENABLED") {
            self.enabled = parse_env_bool("ARNEB_FILES_ENABLED", &v)?;
        }
        if let Some(v) = env("ARNEB_FILES_WRITES") {
            self.writes = parse_env_bool("ARNEB_FILES_WRITES", &v)?;
        }
        if let Some(v) = env("ARNEB_FILES_USERS").filter(|v| !v.trim().is_empty()) {
            let users = non_blank(v.split(','));
            if users.is_empty() {
                bail!("ARNEB_FILES_USERS '{v}' lists no users; unset it for the default");
            }
            self.users = Some(users);
        }
        Ok(())
    }

    /// `writes = true` needs `users`: writing files is never open to
    /// every user by default.
    pub fn validate(&self) -> Result<()> {
        anyhow::ensure!(
            !self.writes || self.users.is_some(),
            "[files] writes = true (ARNEB_FILES_WRITES) needs [files] users \
             (ARNEB_FILES_USERS): list the users who may write files"
        );
        Ok(())
    }
}

/// `[mcp]` section: the MCP endpoint served at `/mcp` on the Web port.
/// After [`AppConfig::load`] the fields hold the effective values (env
/// applied, validated).
///
/// ```toml
/// [mcp]
/// enabled            = true      # ARNEB_MCP_ENABLED
/// allowed_hosts      = ["db.internal", "db.internal:6432"]  # ARNEB_MCP_ALLOWED_HOSTS (comma-separated; "*" = any)
/// allowed_origins    = ["https://app.example:443"]  # ARNEB_MCP_ALLOWED_ORIGINS (comma-separated; omit = refuse any Origin)
/// default_page_bytes = 32768     # ARNEB_MCP_DEFAULT_PAGE_BYTES
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct McpConfig {
    /// Serve `/mcp` (coordinator and standalone).
    pub enabled: bool,
    /// Accepted `Host` header values (`host` or `host:port`); `"*"`
    /// accepts any, also when mixed with other hosts. An empty list is
    /// rejected. `None` = any host under password auth, loopback under
    /// `[auth] type = "none"`.
    pub allowed_hosts: Option<Vec<String>>,
    /// Accepted browser `Origin` values (`scheme://host[:port]`, `:*` for
    /// any port, or `null`). A request without `Origin` always passes.
    /// `None` = refuse every request that carries an `Origin`; an empty
    /// list is rejected.
    pub allowed_origins: Option<Vec<String>>,
    /// Page size of tool results when the caller gives no `max_bytes`.
    pub default_page_bytes: usize,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            allowed_hosts: None,
            allowed_origins: None,
            default_page_bytes: 32 * 1024,
        }
    }
}

impl McpConfig {
    /// Apply the `ARNEB_MCP_*` variables (looked up through `env`) over the
    /// file values (env > file > defaults).
    /// File lists lose their blank entries the way the comma-separated env
    /// values do; a list left empty is refused by [`Self::validate`].
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        for entries in [&mut self.allowed_hosts, &mut self.allowed_origins]
            .into_iter()
            .flatten()
        {
            *entries = non_blank(entries.iter().map(String::as_str));
        }
        if let Some(v) = env("ARNEB_MCP_ENABLED") {
            self.enabled = parse_env_bool("ARNEB_MCP_ENABLED", &v)?;
        }
        // An empty value counts as unset (file or default applies).
        if let Some(v) = env("ARNEB_MCP_ALLOWED_HOSTS").filter(|v| !v.trim().is_empty()) {
            let hosts = non_blank(v.split(','));
            if hosts.is_empty() {
                bail!(
                    "ARNEB_MCP_ALLOWED_HOSTS '{v}' lists no hosts; unset it for the default \
                     or use * for any host"
                );
            }
            self.allowed_hosts = Some(hosts);
        }
        if let Some(v) = env("ARNEB_MCP_ALLOWED_ORIGINS").filter(|v| !v.trim().is_empty()) {
            let origins = non_blank(v.split(','));
            if origins.is_empty() {
                bail!(
                    "ARNEB_MCP_ALLOWED_ORIGINS '{v}' lists no origins; unset it to refuse \
                     every request that carries an Origin"
                );
            }
            self.allowed_origins = Some(origins);
        }
        if let Some(v) = env("ARNEB_MCP_DEFAULT_PAGE_BYTES") {
            self.default_page_bytes = v.trim().parse().map_err(|_| {
                anyhow::anyhow!(
                    "invalid ARNEB_MCP_DEFAULT_PAGE_BYTES value '{v}' \
                     (expected a non-negative integer)"
                )
            })?;
        }
        Ok(())
    }

    /// `default_page_bytes` must be in `1..=max_page_bytes` (the agent API's
    /// ceiling).
    pub fn validate(&self, max_page_bytes: usize) -> std::result::Result<(), String> {
        if let Some(hosts) = &self.allowed_hosts {
            if hosts.iter().all(|h| h.trim().is_empty()) {
                return Err(
                    "[mcp] allowed_hosts is empty; omit it for the default or use \
                            [\"*\"] for any host"
                        .into(),
                );
            }
        }
        if let Some(origins) = &self.allowed_origins {
            if origins.iter().all(|o| o.trim().is_empty()) {
                return Err(
                    "[mcp] allowed_origins is empty; omit it to refuse every request that \
                     carries an Origin"
                        .into(),
                );
            }
            if let Some(bad) = origins.iter().find(|o| {
                let o = o.trim();
                !o.is_empty() && !o.contains("://") && !o.eq_ignore_ascii_case("null")
            }) {
                return Err(format!(
                    "[mcp] allowed_origins entry '{bad}' has no scheme; write it as \
                     scheme://host[:port] (for example https://{bad}) or null"
                ));
            }
        }
        if self.default_page_bytes == 0 {
            return Err("default_page_bytes must be greater than 0".into());
        }
        if self.default_page_bytes > max_page_bytes {
            return Err(format!(
                "default_page_bytes ({}) must not exceed [agent_api] max_page_bytes ({max_page_bytes})",
                self.default_page_bytes
            ));
        }
        Ok(())
    }
}

/// `[oauth]` section: accept OAuth access tokens from an external OIDC IdP
/// on `/mcp` (resource-server role). Startup-only; setting `issuer` turns it
/// on. After [`AppConfig::load`] the fields hold the effective values (env
/// applied, validated).
///
/// ```toml
/// [oauth]
/// issuer                 = "https://idp.example/realms/arneb"  # ARNEB_OAUTH_ISSUER
/// resource               = "https://db.example/mcp"            # ARNEB_OAUTH_RESOURCE (must end in /mcp)
/// audience               = "https://db.example/mcp"            # ARNEB_OAUTH_AUDIENCE (default: resource)
/// user_claim             = "sub"                               # ARNEB_OAUTH_USER_CLAIM
/// jwks_uri               = "https://idp.example/certs"         # ARNEB_OAUTH_JWKS_URI (default: from discovery)
/// required_scopes        = ["arneb"]                           # ARNEB_OAUTH_REQUIRED_SCOPES (comma-separated)
/// leeway_secs            = 60                                  # ARNEB_OAUTH_LEEWAY_SECS (0..=300)
/// jwks_cache_secs        = 3600                                # ARNEB_OAUTH_JWKS_CACHE_SECS (>= 60)
/// jwks_min_refresh_secs  = 30                                  # ARNEB_OAUTH_JWKS_MIN_REFRESH_SECS
/// jwks_max_stale_secs    = 86400                               # ARNEB_OAUTH_JWKS_MAX_STALE_SECS (>= jwks_cache_secs)
/// require_access_token_typ = false                             # ARNEB_OAUTH_REQUIRE_ACCESS_TOKEN_TYP
/// allow_missing_email_verified = false                         # ARNEB_OAUTH_ALLOW_MISSING_EMAIL_VERIFIED
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OAuthConfig {
    /// Issuer URL of the IdP; `Some` enables OAuth on `/mcp`.
    pub issuer: Option<String>,
    /// Public URL of the MCP endpoint (the protected resource); must end in
    /// `/mcp`. Required with `issuer`.
    pub resource: Option<String>,
    /// Required `aud` value; defaults to `resource`. Any value other than
    /// the resource URL may be a client id and needs `required_scopes`.
    pub audience: Option<String>,
    /// Claim mapped to the Arneb user name. `sub` is the only claim OIDC
    /// guarantees stable and unique; others (`preferred_username`, `email`)
    /// can be mutable at some IdPs.
    pub user_claim: String,
    /// JWKS URL; `None` = taken from the issuer's discovery document.
    pub jwks_uri: Option<String>,
    /// Scopes a token must carry.
    pub required_scopes: Vec<String>,
    /// Clock-skew allowance for `exp` / `nbf`, in seconds (max 300).
    pub leeway_secs: u64,
    /// How long fetched signing keys are cached, in seconds (min 60).
    pub jwks_cache_secs: u64,
    /// Minimum gap between JWKS refetches (unknown `kid`), in seconds.
    pub jwks_min_refresh_secs: u64,
    /// How long after a successful fetch the keys keep deciding while
    /// refetches fail, in seconds (at least `jwks_cache_secs`).
    pub jwks_max_stale_secs: u64,
    /// Accept only tokens whose header `typ` is `at+jwt` (RFC 9068).
    pub require_access_token_typ: bool,
    /// Accept a user name that is an email address from a token without
    /// `email_verified` (an IdP such as Entra ID that never sends it), and
    /// then ignore an unverified `email` that differs. Not for
    /// `user_claim = "email"`; `email_verified: false` is always refused.
    /// Nothing then checks the address, so turn it on only when the
    /// `user_claim` is admin-assigned (Entra `upn`, an IdP-assigned `sub`):
    /// a user-chosen claim (a self-service `preferred_username`) could name
    /// someone else's address.
    pub allow_missing_email_verified: bool,
}

impl Default for OAuthConfig {
    fn default() -> Self {
        Self {
            issuer: None,
            resource: None,
            audience: None,
            user_claim: "sub".into(),
            jwks_uri: None,
            required_scopes: Vec::new(),
            leeway_secs: 60,
            jwks_cache_secs: 3600,
            jwks_min_refresh_secs: 30,
            jwks_max_stale_secs: 86400,
            require_access_token_typ: false,
            allow_missing_email_verified: false,
        }
    }
}

/// `https`, or `http` for a loopback host (local testing); no query or
/// fragment when `plain` is false.
pub(crate) fn check_oauth_url(
    what: &str,
    value: &str,
    plain: bool,
) -> std::result::Result<(), String> {
    let url =
        url::Url::parse(value).map_err(|e| format!("{what} '{value}' is not a valid URL: {e}"))?;
    match url.scheme() {
        "https" => {}
        "http" if is_loopback_url(&url) => {}
        _ => {
            return Err(format!(
                "{what} '{value}' must use https (http is allowed only for localhost or a \
                 loopback address)"
            ))
        }
    }
    if url.host().is_none() {
        return Err(format!("{what} '{value}' has no host"));
    }
    if !plain && (url.query().is_some() || url.fragment().is_some()) {
        return Err(format!(
            "{what} '{value}' must not have a query or fragment"
        ));
    }
    Ok(())
}

/// The URL's host is `localhost` or a loopback address.
pub(crate) fn is_loopback_url(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

impl OAuthConfig {
    /// OAuth is on when an issuer is configured.
    pub fn enabled(&self) -> bool {
        self.issuer.is_some()
    }

    /// The `aud` a token must carry: `audience`, else `resource`.
    pub fn effective_audience(&self) -> Option<&str> {
        self.audience.as_deref().or(self.resource.as_deref())
    }

    /// Apply the `ARNEB_OAUTH_*` variables (looked up through `env`) over
    /// the file values (env > file > defaults). An empty value counts as
    /// unset.
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        let get = |name: &str| env(name).filter(|v| !v.trim().is_empty());
        let text = |name: &str, slot: &mut Option<String>| {
            if let Some(v) = get(name) {
                *slot = Some(v.trim().to_owned());
            }
        };
        text("ARNEB_OAUTH_ISSUER", &mut self.issuer);
        text("ARNEB_OAUTH_RESOURCE", &mut self.resource);
        text("ARNEB_OAUTH_AUDIENCE", &mut self.audience);
        text("ARNEB_OAUTH_JWKS_URI", &mut self.jwks_uri);
        if let Some(v) = get("ARNEB_OAUTH_USER_CLAIM") {
            self.user_claim = v.trim().to_owned();
        }
        if let Some(v) = get("ARNEB_OAUTH_REQUIRED_SCOPES") {
            self.required_scopes = non_blank(v.split(','));
        }
        for (name, slot) in [
            ("ARNEB_OAUTH_LEEWAY_SECS", &mut self.leeway_secs),
            ("ARNEB_OAUTH_JWKS_CACHE_SECS", &mut self.jwks_cache_secs),
            (
                "ARNEB_OAUTH_JWKS_MIN_REFRESH_SECS",
                &mut self.jwks_min_refresh_secs,
            ),
            (
                "ARNEB_OAUTH_JWKS_MAX_STALE_SECS",
                &mut self.jwks_max_stale_secs,
            ),
        ] {
            if let Some(v) = get(name) {
                *slot = v.trim().parse().map_err(|_| {
                    anyhow::anyhow!("invalid {name} value '{v}' (expected a non-negative integer)")
                })?;
            }
        }
        if let Some(v) = get("ARNEB_OAUTH_REQUIRE_ACCESS_TOKEN_TYP") {
            self.require_access_token_typ =
                parse_env_bool("ARNEB_OAUTH_REQUIRE_ACCESS_TOKEN_TYP", &v)?;
        }
        if let Some(v) = get("ARNEB_OAUTH_ALLOW_MISSING_EMAIL_VERIFIED") {
            self.allow_missing_email_verified =
                parse_env_bool("ARNEB_OAUTH_ALLOW_MISSING_EMAIL_VERIFIED", &v)?;
        }
        Ok(())
    }

    /// Check the settings. Nothing is checked while `issuer` is unset
    /// (OAuth off).
    pub fn validate(&self) -> std::result::Result<(), String> {
        let Some(issuer) = &self.issuer else {
            return Ok(());
        };
        check_oauth_url("[oauth] issuer", issuer, true)?;
        let Some(resource) = &self.resource else {
            return Err("[oauth] resource is required with issuer (the public URL of /mcp)".into());
        };
        check_oauth_url("[oauth] resource", resource, false)?;
        if !resource.ends_with("/mcp") {
            return Err(format!("[oauth] resource '{resource}' must end in /mcp"));
        }
        if let Some(uri) = &self.jwks_uri {
            check_oauth_url("[oauth] jwks_uri", uri, true)?;
        }
        if self.user_claim.trim().is_empty() {
            return Err("[oauth] user_claim must not be empty".into());
        }
        // RFC 6749 section 3.3: scope-token = 1*( %x21 / %x23-5B / %x5D-7E ).
        if let Some(bad) = self.required_scopes.iter().find(|s| {
            s.is_empty()
                || !s
                    .bytes()
                    .all(|b| matches!(b, 0x21 | 0x23..=0x5B | 0x5D..=0x7E))
        }) {
            return Err(format!(
                "[oauth] required_scopes entry '{bad}' is not a valid scope token (RFC 6749: \
                 printable ASCII without space, '\"' or '\\')"
            ));
        }
        if self.leeway_secs > 300 {
            return Err(format!(
                "[oauth] leeway_secs ({}) must be at most 300",
                self.leeway_secs
            ));
        }
        if self.jwks_cache_secs < 60 {
            return Err(format!(
                "[oauth] jwks_cache_secs ({}) must be at least 60",
                self.jwks_cache_secs
            ));
        }
        if self.jwks_min_refresh_secs == 0 || self.jwks_min_refresh_secs > self.jwks_cache_secs {
            return Err(format!(
                "[oauth] jwks_min_refresh_secs ({}) must be in 1..=jwks_cache_secs ({})",
                self.jwks_min_refresh_secs, self.jwks_cache_secs
            ));
        }
        if self.jwks_max_stale_secs < self.jwks_cache_secs {
            return Err(format!(
                "[oauth] jwks_max_stale_secs ({}) must be at least jwks_cache_secs ({})",
                self.jwks_max_stale_secs, self.jwks_cache_secs
            ));
        }
        // An OIDC ID token for a client carries `aud` = that client id and
        // no scope, so unless the audience is the resource URL only a
        // required scope tells an access token from an ID token whose shape
        // gives nothing away. Any other value can be a client id: a plain
        // name, a colon-bearing one (`arneb:mcp`, `localhost:8080`), or a
        // URL (an MCP client-metadata-document id, a Keycloak URL client).
        if let Some(audience) = self.audience.as_deref() {
            if !audience_is_resource(audience, resource) && self.required_scopes.is_empty() {
                return Err(format!(
                    "[oauth] audience '{audience}' is not the resource URL, so it may be a client \
                     id, and OIDC ID tokens issued to that client carry it as their aud: set \
                     required_scopes to a scope only access tokens for Arneb carry"
                ));
            }
        }
        Ok(())
    }

    /// Cross-checks against the rest of the config: OAuth needs password
    /// auth (users to map to) and an enabled `/mcp`.
    pub fn check_deployment(
        &self,
        auth: AuthType,
        mcp_enabled: bool,
    ) -> std::result::Result<(), String> {
        if !self.enabled() {
            return Ok(());
        }
        if auth != AuthType::Password {
            return Err("[oauth] requires [auth] type = \"password\"".into());
        }
        if !mcp_enabled {
            return Err("[oauth] requires [mcp] enabled = true".into());
        }
        Ok(())
    }
}

/// An `[oauth] audience` that is the resource URL itself: a hierarchical URL
/// with a host, equal to `resource` up to URL normalization (scheme and host
/// case, default port) and a trailing slash. No client id is that URL.
fn audience_is_resource(audience: &str, resource: &str) -> bool {
    let (Ok(a), Ok(r)) = (url::Url::parse(audience), url::Url::parse(resource)) else {
        return false;
    };
    if a.cannot_be_a_base() || a.host().is_none() {
        return false;
    }
    a.as_str().trim_end_matches('/') == r.as_str().trim_end_matches('/')
}

/// A boolean env value: `true`/`1`/`yes`/`on` or `false`/`0`/`no`/`off`,
/// trimmed and in any case. Anything else is an error naming `name`.
fn parse_env_bool(name: &str, value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => Ok(true),
        "0" | "false" | "off" | "no" => Ok(false),
        other => bail!("invalid {name} value '{other}' (expected true/false)"),
    }
}

/// The trimmed, non-blank entries of `entries`.
fn non_blank<'a>(entries: impl Iterator<Item = &'a str>) -> Vec<String> {
    entries
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .map(str::to_owned)
        .collect()
}

/// `[observability]` section.
///
/// ```toml
/// [observability]
/// slow_query_threshold_ms = 10000   # ARNEB_SLOW_QUERY_THRESHOLD_MS; 0 = slow-query log off
/// query_history_size      = 100     # ARNEB_QUERY_HISTORY_SIZE; finished queries kept, > 0
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObservabilityConfig {
    /// Statements running at least this long are logged on the
    /// `arneb::slow_query` target; `0` turns the log off.
    pub slow_query_threshold_ms: u64,
    /// Finished queries the query tracker keeps for the Web UI and
    /// `system.runtime.queries`; must be positive.
    pub query_history_size: usize,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            slow_query_threshold_ms: arneb_common::metrics::DEFAULT_SLOW_QUERY_THRESHOLD_MS,
            query_history_size: arneb_scheduler::DEFAULT_QUERY_HISTORY_SIZE,
        }
    }
}

impl ObservabilityConfig {
    /// Apply `ARNEB_SLOW_QUERY_THRESHOLD_MS` and `ARNEB_QUERY_HISTORY_SIZE`
    /// (looked up through `env`) over the file values, then validate.
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(v) = env("ARNEB_SLOW_QUERY_THRESHOLD_MS") {
            self.slow_query_threshold_ms = v.trim().parse().map_err(|_| {
                anyhow::anyhow!(
                    "invalid ARNEB_SLOW_QUERY_THRESHOLD_MS value '{v}' (expected milliseconds, 0 = off)"
                )
            })?;
        }
        if let Some(v) = env("ARNEB_QUERY_HISTORY_SIZE") {
            self.query_history_size = v.trim().parse().map_err(|_| {
                anyhow::anyhow!(
                    "invalid ARNEB_QUERY_HISTORY_SIZE value '{v}' (expected a positive integer)"
                )
            })?;
        }
        // 0 would evict every statement the moment it finished.
        anyhow::ensure!(
            self.query_history_size > 0,
            "[observability] query_history_size / ARNEB_QUERY_HISTORY_SIZE must be positive"
        );
        Ok(())
    }
}

/// A slow-query threshold in ms as a duration; `None` (log off) for `0`.
pub fn slow_query_threshold_from_ms(ms: u64) -> Option<std::time::Duration> {
    (ms > 0).then(|| std::time::Duration::from_millis(ms))
}

/// The slow-query threshold a coordinator starts with (runtime-config D1,
/// D9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSlowQuery {
    /// The threshold in ms to apply (`0` = log off).
    pub ms: u64,
    /// `"config"` (`[observability]`) or `"state"` (a runtime value stored
    /// in the state store).
    pub source: &'static str,
    /// `(config value, stored value)` when a stored value overrides a
    /// different config value.
    pub diverging: Option<(u64, u64)>,
}

/// Pick the startup slow-query threshold: a value stored at runtime wins
/// over the config, and a different config value is reported as diverging.
pub fn resolve_slow_query_threshold(config_ms: u64, stored: Option<u64>) -> ResolvedSlowQuery {
    match stored {
        None => ResolvedSlowQuery {
            ms: config_ms,
            source: "config",
            diverging: None,
        },
        Some(ms) => ResolvedSlowQuery {
            ms,
            source: "state",
            diverging: (ms != config_ms).then_some((config_ms, ms)),
        },
    }
}

/// `[auth]` section: client authentication for the server.
///
/// One credential store for every client-facing listener. Password auth is
/// enforced on pgwire (SCRAM) and on the Trino listener (HTTP Basic against
/// the same verifiers).
///
/// ```toml
/// [auth]
/// type = "password"            # "none" (default) | "password"
///
/// [[auth.users]]
/// name = "alice"
/// password_hash = "SCRAM-SHA-256$4096:<salt>$<StoredKey>:<ServerKey>"
/// ```
///
/// `password` mode runs a SCRAM-SHA-256 exchange; only PostgreSQL-format
/// SCRAM verifiers are stored (generate one with `arneb hash-password`).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Authentication mode.
    #[serde(rename = "type", default)]
    pub auth_type: AuthType,
    /// Users allowed to connect when `type = "password"`.
    #[serde(default)]
    pub users: Vec<AuthUserConfig>,
}

/// Authentication mode for pgwire connections.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthType {
    /// No authentication: every connection is accepted (default).
    #[default]
    None,
    /// SCRAM-SHA-256 password authentication.
    Password,
}

/// One `[[auth.users]]` entry.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthUserConfig {
    /// Login name (matched against the startup `user` parameter).
    pub name: String,
    /// PostgreSQL-format SCRAM-SHA-256 verifier.
    pub password_hash: String,
}

impl std::fmt::Debug for AuthUserConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthUserConfig")
            .field("name", &self.name)
            .field("password_hash", &"<redacted>")
            .finish()
    }
}

impl AuthConfig {
    /// Parse the configured `password_hash` strings, in file order. These
    /// seed the state store, so they are parsed, never regenerated: the seed
    /// comparison must be deterministic. An empty or duplicate name is an
    /// error.
    pub fn user_verifiers(&self) -> Result<Vec<(String, ScramVerifier)>> {
        let mut seen = std::collections::HashSet::new();
        self.users
            .iter()
            .map(|u| {
                anyhow::ensure!(!u.name.is_empty(), "[auth] user name must not be empty");
                anyhow::ensure!(
                    seen.insert(u.name.as_str()),
                    "[auth] duplicate user '{}'",
                    u.name
                );
                let verifier: ScramVerifier = u
                    .password_hash
                    .parse()
                    .map_err(|e| anyhow::anyhow!("[auth] user '{}': {e}", u.name))?;
                Ok((u.name.clone(), verifier))
            })
            .collect()
    }

    /// Validate the section and build the protocol-layer [`AuthMethod`],
    /// plus the parsed users (empty under `none`) that seed the state store.
    /// Every `password_hash` is parsed and validated once, through
    /// [`AuthConfig::user_verifiers`].
    pub fn to_auth_method(&self) -> Result<(AuthMethod, Vec<(String, ScramVerifier)>)> {
        match self.auth_type {
            AuthType::None => {
                if !self.users.is_empty() {
                    tracing::warn!(
                        users = self.users.len(),
                        "[auth] users are configured but type = \"none\"; they are ignored"
                    );
                }
                Ok((AuthMethod::None, Vec::new()))
            }
            AuthType::Password => {
                let users = self.user_verifiers()?;
                let creds = UserCredentials::new(users.iter().cloned())
                    .map_err(|e| anyhow::anyhow!("[auth] {e}"))?;
                Ok((AuthMethod::ScramSha256(Arc::new(creds)), users))
            }
        }
    }
}

/// Fail closed: `[cluster.tls]` without a `[cluster]` secret encrypts the
/// Flight port but authenticates no peer (the server asks for no client
/// certificate), so on a non-loopback bind any host that reaches it could
/// submit tasks and read exchange data.
pub fn check_cluster_transport(secret: bool, tls: bool, bind_address: &str) -> Result<()> {
    if tls && !secret && !is_loopback_host(bind_address) {
        bail!(
            "[cluster.tls] is set without a [cluster] secret on non-loopback bind_address \
             '{bind_address}': TLS encrypts cluster RPC but does not authenticate peers. Set \
             [cluster] secret (or ARNEB_CLUSTER_SECRET) on every node"
        );
    }
    Ok(())
}

/// Fail closed: password auth on an enabled Trino listener needs `[tls]`.
/// Trino clients only send passwords over HTTPS, so a plain-HTTP listener
/// under password auth would be either unusable or a bypass. Stricter than
/// the `TrinoServer::serve` guard, which still allows a loopback-only
/// listener (tests, local tunnels).
pub fn check_trino_transport(trino_enabled: bool, password_auth: bool, tls: bool) -> Result<()> {
    if trino_enabled && password_auth && !tls {
        bail!(
            "[auth] type = \"password\" requires TLS on the Trino listener: configure [tls] \
             (or ARNEB_TLS_CERT_PATH / ARNEB_TLS_KEY_PATH), or disable the listener with \
             --no-trino / ARNEB_TRINO_ENABLED=false"
        );
    }
    Ok(())
}

/// Opt-in Flight SQL listener for standalone nodes and coordinators.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FlightSqlConfig {
    /// Enable the client listener.
    pub enabled: bool,
    /// An explicit, dedicated port is required when enabled.
    pub port: Option<u16>,
    /// Outstanding queries across all users.
    pub max_queries: Option<usize>,
    /// Outstanding queries per user, or per connection without authentication.
    pub max_queries_per_user: Option<usize>,
    /// Encoded size of the largest result row, in bytes.
    pub max_row_bytes: Option<usize>,
}

impl FlightSqlConfig {
    /// The listener's limits, with defaults for what is not set.
    pub fn limits(&self) -> Result<arneb_protocol::flight_sql::Limits> {
        let mut limits = arneb_protocol::flight_sql::Limits::default();
        limits.max_queries = self.max_queries.unwrap_or(limits.max_queries);
        limits.per_user = self.max_queries_per_user.unwrap_or(limits.per_user);
        limits.row_bytes = self.max_row_bytes.unwrap_or(limits.row_bytes);

        if limits.max_queries == 0 || limits.per_user == 0 {
            bail!("[flight_sql] max_queries and max_queries_per_user must be at least 1");
        }

        // gRPC clients count message bytes in a signed 32-bit integer.
        let range = limits.frame_bytes..=i32::MAX as usize;
        if !range.contains(&limits.row_bytes) {
            bail!(
                "[flight_sql] max_row_bytes must be between {} and {}",
                range.start(),
                range.end()
            );
        }

        Ok(limits)
    }

    fn apply_env(&mut self, get: impl Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(value) = get("ARNEB_FLIGHT_SQL_ENABLED") {
            self.enabled = parse_env_bool("ARNEB_FLIGHT_SQL_ENABLED", &value)?;
        }

        if let Some(value) = get("ARNEB_FLIGHT_SQL_PORT") {
            if arneb_common::config::is_service_link(&value) {
                tracing::warn!("ignoring Kubernetes service link in ARNEB_FLIGHT_SQL_PORT");
            } else {
                self.port = Some(
                    value
                        .trim()
                        .parse()
                        .context("invalid ARNEB_FLIGHT_SQL_PORT")?,
                );
            }
        }

        for (key, field) in [
            ("ARNEB_FLIGHT_SQL_MAX_QUERIES", &mut self.max_queries),
            (
                "ARNEB_FLIGHT_SQL_MAX_QUERIES_PER_USER",
                &mut self.max_queries_per_user,
            ),
            ("ARNEB_FLIGHT_SQL_MAX_ROW_BYTES", &mut self.max_row_bytes),
        ] {
            if let Some(value) = get(key) {
                *field = Some(
                    value
                        .trim()
                        .parse()
                        .with_context(|| format!("invalid {key}"))?,
                );
            }
        }

        Ok(())
    }
}

impl AppConfig {
    /// Resolve the client port after CLI overrides and before any listener binds.
    pub fn flight_sql_port(
        &self,
        serves_clients: bool,
        password: bool,
        tls: bool,
    ) -> Result<Option<u16>> {
        if !serves_clients || !self.flight_sql.enabled {
            return Ok(None);
        }

        let port = self
            .flight_sql
            .port
            .filter(|p: &u16| *p != 0)
            .context("[flight_sql] requires port > 0 (or ARNEB_FLIGHT_SQL_PORT)")?;

        if password && !tls {
            bail!("Flight SQL password authentication requires [tls]");
        }

        if port == self.server.port
            || Some(port) == self.server.port.checked_add(1000)
            || port == self.cluster.rpc_port
            || (self.trino.enabled && port == self.trino.port)
        {
            bail!("flight_sql.port {port} conflicts with another listener");
        }

        self.flight_sql.limits()?;

        Ok(Some(port))
    }
}

/// Trino client REST protocol (`POST /v1/statement`) listener.
///
/// ```toml
/// [trino]
/// enabled = true   # ARNEB_TRINO_ENABLED, CLI --no-trino
/// port = 8080      # ARNEB_TRINO_PORT,    CLI --trino-port
/// ```
///
/// Served on `bind_address:port` by coordinators and standalone nodes;
/// workers never serve it.
#[derive(Debug, Clone, Deserialize)]
pub struct TrinoProtocolConfig {
    /// Whether to serve the Trino client protocol. Default: `true`.
    #[serde(default = "default_trino_enabled")]
    pub enabled: bool,
    /// HTTP port. Default: `8080` (Trino's default, so clients connect
    /// without extra configuration).
    #[serde(default = "default_trino_port")]
    pub port: u16,
}

fn default_trino_enabled() -> bool {
    true
}

fn default_trino_port() -> u16 {
    8080
}

impl Default for TrinoProtocolConfig {
    fn default() -> Self {
        Self {
            enabled: default_trino_enabled(),
            port: default_trino_port(),
        }
    }
}

impl TrinoProtocolConfig {
    /// Applies `ARNEB_TRINO_ENABLED` / `ARNEB_TRINO_PORT` (env > file).
    pub fn apply_env_overrides(&mut self) -> Result<()> {
        if let Ok(val) = std::env::var("ARNEB_TRINO_ENABLED") {
            self.enabled = parse_env_bool("ARNEB_TRINO_ENABLED", &val)?;
        }
        if let Ok(val) = std::env::var("ARNEB_TRINO_PORT") {
            if arneb_common::config::is_service_link(&val) {
                tracing::warn!(
                    value = %val,
                    "ignoring ARNEB_TRINO_PORT: it is a Kubernetes service link for a \
                     Service named \"arneb-trino\", not a port"
                );
                return self.check_port();
            }
            self.port = val
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid ARNEB_TRINO_PORT value '{val}'"))?;
        }
        self.check_port()
    }

    fn check_port(&self) -> Result<()> {
        if self.enabled && self.port == 0 {
            bail!("trino.port must be > 0");
        }
        Ok(())
    }
}

/// Memory budget for spillable operators (currently SemiJoinExec build
/// side; HashJoinExec coming in Phase 3).
///
/// Default behavior is *unbounded* (matches single-node and standalone
/// runs). In container deployments, set `spill_budget_bytes` to a
/// fraction of the container's cgroup limit so the build phase will
/// spill batches to disk instead of being OOM-killed by the kernel.
///
/// When `spill_budget_bytes` is `None` and cgroup auto-detection is
/// enabled (default) the server tries to read the cgroup limit and
/// applies `cgroup_ratio` to derive a budget. Set `cgroup_ratio = 0.0`
/// to disable auto-detect entirely.
#[derive(Debug, Clone, Deserialize)]
pub struct MemoryConfig {
    /// Hard byte budget for spillable operators. When set, overrides
    /// cgroup auto-detection. `None` means "use cgroup auto-detect, or
    /// unbounded if unavailable".
    #[serde(default)]
    pub spill_budget_bytes: Option<u64>,

    /// Fraction of the cgroup memory limit reserved for spillable
    /// operators when `spill_budget_bytes` is unset. Defaults to 0.5;
    /// the other 50% goes to Arrow scratch, hash tables outside the
    /// pool, RPC buffers, etc.
    #[serde(default = "default_cgroup_ratio")]
    pub cgroup_ratio: f64,

    /// Trino-style per-query memory limit on each node
    /// (`query.max-memory-per-node`). Every query gets its own
    /// `QueryMemoryPool` of this many bytes over the node pool — per
    /// statement on the coordinator / standalone, per query id on a worker —
    /// so one query fails with `ResourceExhausted` (pgwire `53200`, Trino
    /// `EXCEEDED_LOCAL_MEMORY_LIMIT`) instead of taking the node's memory
    /// from the others. It is per node, not cluster-wide: a query on 2
    /// workers can use up to 2× this. Recommended 0.5–0.8 × the node spill
    /// budget. `None` (default): a query is limited only by the node pool.
    #[serde(default)]
    pub query_max_memory_per_node: Option<u64>,

    /// DEPRECATED (Phase A, 2026-05-23): the per-worker admission
    /// semaphore that this field configured was removed because it
    /// held a permit across the entire task body, deadlocking
    /// downstream stream back-pressure. The field is still
    /// deserialised so existing config files don't fail to load, but
    /// it has no runtime effect. `main.rs` emits a `tracing::warn!`
    /// when this is set to a non-default value.
    ///
    /// History (kept for context): formerly Trino's `task.max-worker-
    /// threads` equivalent (default `2 × cpu_cores`). For arneb on a
    /// 6 GiB Docker quota with 5-way joins like TPC-H Q09, 10+
    /// concurrent fragments each holding scan + outputbuffer +
    /// in-flight join state used to overflow the cgroup before any
    /// single task's spill path fired. Phase 3b.6a (2026-05-21) made
    /// it tunable; Phase A (2026-05-23) removed the semaphore entirely
    /// because it conflicted with per-batch streaming back-pressure.
    #[serde(default = "default_task_concurrency")]
    pub task_concurrency: usize,

    /// Worker RSS threshold (bytes) above which `task_manager`
    /// refuses new task admission until jemalloc's `stats.resident`
    /// drops back below. `None` disables (count-based admission only).
    ///
    /// Phase 3b.6b (2026-05-21): catches the untracked Arrow
    /// allocations (FilterExec / Project / Repartition channels /
    /// FlightDecoder) that the per-operator `MemoryPool` doesn't
    /// account for. Set this conservatively below the container's
    /// memory limit (e.g. 70-80% of `cgroup memory.max`) so the
    /// kernel OOM-killer never wins the race against arneb's
    /// admission gate.
    #[serde(default)]
    pub task_admission_threshold_bytes: Option<u64>,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            spill_budget_bytes: None,
            cgroup_ratio: default_cgroup_ratio(),
            query_max_memory_per_node: None,
            task_concurrency: default_task_concurrency(),
            task_admission_threshold_bytes: None,
        }
    }
}

fn default_cgroup_ratio() -> f64 {
    0.5
}

pub(crate) fn default_task_concurrency() -> usize {
    // DEPRECATED (Phase A, 2026-05-23): kept only so main.rs can
    // detect "user explicitly set a non-default value" and warn.
    // The value itself has no runtime effect now that the admission
    // semaphore is gone.
    16
}

impl MemoryConfig {
    /// Resolve the effective budget in bytes. Order:
    ///   1. `ARNEB_SPILL_BUDGET_BYTES` env var if set (runtime override)
    ///   2. `spill_budget_bytes` config field if set
    ///   3. cgroup-derived `limit × cgroup_ratio` if `cgroup_ratio > 0`
    ///   4. None (unbounded)
    ///
    /// Returns `(Some(bytes), source)` for logging, where `source` is
    /// "env", "config", "cgroup_v2", "cgroup_v1", or "unbounded".
    ///
    /// The env override exists because the bench config is COPYed into
    /// the docker image at build time, so changing the config field
    /// requires an image rebuild. `ARNEB_SPILL_BUDGET_BYTES` lets a
    /// deployment or A/B experiment retune the budget without rebuilding
    /// — per the runtime-tunable convention in docs/guide/configuration.md.
    pub fn resolve_budget(&self) -> (Option<usize>, &'static str) {
        if let Some(b) = std::env::var("ARNEB_SPILL_BUDGET_BYTES")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
        {
            return (Some(b as usize), "env");
        }
        if let Some(b) = self.spill_budget_bytes {
            return (Some(b as usize), "config");
        }
        if self.cgroup_ratio <= 0.0 {
            return (None, "unbounded");
        }
        // cgroup v2 first, then v1.
        for (path, source) in [
            ("/sys/fs/cgroup/memory.max", "cgroup_v2"),
            ("/sys/fs/cgroup/memory/memory.limit_in_bytes", "cgroup_v1"),
        ] {
            if let Ok(s) = std::fs::read_to_string(path) {
                let s = s.trim();
                // cgroup v2 writes "max" for unbounded.
                if s == "max" {
                    continue;
                }
                if let Ok(limit) = s.parse::<u64>() {
                    // Treat absurdly large values (e.g. host-mode
                    // unconstrained cgroup v1 returns ~2^63) as
                    // unbounded — applying 50% would still be huge,
                    // but the threshold here keeps the log honest.
                    if limit > (1u64 << 60) {
                        continue;
                    }
                    let budget = ((limit as f64) * self.cgroup_ratio) as usize;
                    return (Some(budget), source);
                }
            }
        }
        (None, "unbounded")
    }

    /// Resolve the per-query memory limit. `ARNEB_QUERY_MAX_MEMORY_BYTES`
    /// env var overrides the `query_max_memory_per_node` config field —
    /// same runtime-tunable rationale as `resolve_budget` (config is baked
    /// into the docker image at build time).
    pub fn resolve_query_cap(&self) -> Option<u64> {
        if let Some(b) = std::env::var("ARNEB_QUERY_MAX_MEMORY_BYTES")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
        {
            return Some(b);
        }
        self.query_max_memory_per_node
    }
}

/// External catalog configuration. `Serialize` writes the raw secrets
/// (for the state file and the cluster RPC); responses and logs use
/// `catalogs::redacted_spec`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[allow(dead_code)]
pub struct CatalogConfig {
    /// Catalog name (used in SQL: `SELECT * FROM <name>.schema.table`).
    pub name: String,
    /// Catalog type: `"hive"` (Iceberg tables in the metastore are read
    /// through it), `"iceberg"` (an Iceberg REST catalog), `"postgresql"`,
    /// `"mysql"`, `"clickhouse"`, `"sqlserver"`, `"oracle"`, `"kafka"`,
    /// `"mongodb"`, `"elasticsearch"` or `"opensearch"`.
    #[serde(rename = "type")]
    pub catalog_type: String,
    /// HMS Thrift address as host:port, without a URI scheme.
    pub metastore_uri: Option<String>,
    /// Hive metadata provider, `hms` (default) or `glue`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metastore: Option<String>,
    /// AWS region for Glue.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Glue catalog ID (defaults to the caller's account).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog_id: Option<String>,
    /// Glue API endpoint override, independent of S3.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Default schema name within this catalog (used when it is the
    /// default catalog). Unset: `default`, `public` for `postgresql`, `dbo`
    /// for `sqlserver`, or `user` for `oracle`; see [`effective_default_schema`](Self::effective_default_schema).
    #[serde(default)]
    pub default_schema: Option<String>,
    /// Per-catalog storage configuration (overrides global [storage]).
    pub storage: Option<StorageConfig>,

    // ---- iceberg ----
    /// Base URL of the Iceberg REST catalog, without `/v1`. `user` and
    /// `password` are its OAuth2 client ID and secret; a `password` alone
    /// is a bearer token.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// Warehouse to ask the REST catalog for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warehouse: Option<String>,
    /// OAuth2 token endpoint (default `<uri>/v1/oauth/tokens`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth2_server_uri: Option<String>,
    /// OAuth2 scope (default `catalog`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oauth2_scope: Option<String>,
    /// Allow writes to this catalog's Iceberg tables (default false;
    /// iceberg and hive only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writes_enabled: Option<bool>,

    // ---- postgresql, mysql, clickhouse, sqlserver, oracle, kafka, mongodb and elasticsearch ----
    /// `postgresql://host:port/database`, `mysql://host:port[/database]`,
    /// `sqlserver://host:port/database`, `oracle://host:port/service`, for ClickHouse and Elasticsearch
    /// `http[s]://host:port`, for Kafka
    /// `kafka://host:port[,host:port...]` or, for MongoDB,
    /// `mongodb://host:port[,host:port...][/?options]` or
    /// `mongodb+srv://name[/?options]`. Redacted in `Debug`: it may
    /// carry a password (only a `postgresql` URL may).
    pub connection_url: Option<RedactedString>,
    /// Remote user; overrides one in `connection_url`.
    pub user: Option<String>,
    /// Remote password, or for Elasticsearch without a `user` an API key;
    /// `ARNEB_CATALOG_<NAME>_PASSWORD` overrides it.
    pub password: Option<RedactedString>,
    /// Connection pool size per node (default 8).
    pub max_connections: Option<usize>,
    /// Minimum estimated rows per primary-key range split (default 500000),
    /// or per slice of an Elasticsearch index (default 100000).
    pub split_min_rows: Option<u64>,
    /// Maximum splits per table (default 16).
    pub max_splits: Option<usize>,
    /// Execute eligible aggregates in the remote database (default true;
    /// postgresql, mysql, clickhouse and elasticsearch).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aggregation_pushdown_enabled: Option<bool>,
    /// Execute eligible ordered limits in the remote database (default
    /// true; postgresql, mysql, clickhouse and elasticsearch).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topn_pushdown_enabled: Option<bool>,
    /// Run eligible joins between the catalog's tables in the remote
    /// database (postgresql, default true; mysql, default false).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub join_pushdown_enabled: Option<bool>,
    /// Scale for unconstrained `numeric` and `NUMBER` columns (default 10;
    /// postgresql and oracle only).
    pub unconstrained_numeric_scale: Option<i8>,
    /// Seconds allowed to open one connection (default 10).
    pub connect_timeout_secs: Option<u64>,
    /// Seconds to wait for a free pooled connection (default 60).
    pub pool_wait_timeout_secs: Option<u64>,
    /// A dynamic-filter `IN` list longer than this is pushed as a range
    /// (default 1000).
    pub domain_compaction_threshold: Option<usize>,
    /// TLS to the database: `disable`, `prefer` (default), `require`,
    /// `verify-ca` (postgresql only) or `verify-full` (postgresql, mysql
    /// and sqlserver; a clickhouse `https://` URL is always verified). An
    /// oracle catalog has `disable` (its default) and `verify-full`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssl_mode: Option<String>,
    /// PEM file with the CA certificates a verifying `ssl_mode` (or an
    /// Elasticsearch `https://` URL) trusts
    /// instead of the system's (for sqlserver and oracle, besides them). Every node
    /// reads its own copy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssl_root_cert: Option<PathBuf>,
    /// Read under `SNAPSHOT` isolation when the database allows it (default
    /// true; sqlserver only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_isolation_enabled: Option<bool>,
    /// How `user` authenticates to Kafka: `PLAIN`, `SCRAM-SHA-256` or
    /// `SCRAM-SHA-512` (kafka only; required with a user).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sasl_mechanism: Option<String>,
    /// Base URLs of the schema registry that describes the Kafka messages,
    /// separated by commas (kafka only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_registry_url: Option<RedactedString>,
    /// User for the schema registry (kafka only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_registry_user: Option<String>,
    /// Password for the schema registry (kafka only);
    /// `ARNEB_CATALOG_<NAME>_SCHEMA_REGISTRY_PASSWORD` overrides it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_registry_password: Option<RedactedString>,
    /// PEM file with the CA certificates trusted for the schema registry
    /// instead of the system's (kafka only). Every node reads its own copy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_registry_ssl_root_cert: Option<PathBuf>,
    /// Documents read to find out the columns of a collection (default 1000;
    /// mongodb only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_sample_size: Option<usize>,
}

impl CatalogConfig {
    /// The configured default schema, or the type's conventional one.
    pub fn effective_default_schema(&self) -> &str {
        match (&self.default_schema, self.catalog_type.as_str()) {
            (Some(s), _) => s,
            (None, "postgresql") => "public",
            (None, "sqlserver") => "dbo",
            // A user's own tables are in the schema of its name.
            (None, "oracle") => self.user.as_deref().unwrap_or("default"),
            (None, _) => "default",
        }
    }

    /// Whether the catalog's tables may be written.
    pub fn writes_enabled(&self) -> bool {
        self.writes_enabled.unwrap_or(false)
    }

    /// Refuses `writes_enabled = true` on a catalog type that has no
    /// writes, `snapshot_isolation_enabled` on one other than
    /// `sqlserver`, the settings for Kafka on one other than `kafka` and
    /// `schema_sample_size` on one other than `mongodb`, rather than ignoring
    /// them.
    pub fn check_type_settings(&self) -> Result<()> {
        anyhow::ensure!(
            !self.writes_enabled()
                || self.catalog_type == "iceberg"
                || (self.catalog_type == "hive" && self.metastore.as_deref().unwrap_or("hms") == "hms"),
            "catalog '{}': writes_enabled requires an Iceberg REST catalog or a Hive catalog backed by HMS",
            self.name
        );
        anyhow::ensure!(
            self.snapshot_isolation_enabled.is_none() || self.catalog_type == "sqlserver",
            "catalog '{}': snapshot_isolation_enabled is not supported for {} catalogs",
            self.name,
            self.catalog_type
        );
        for (set, field) in [
            (self.sasl_mechanism.is_some(), "sasl_mechanism"),
            (self.schema_registry_url.is_some(), "schema_registry_url"),
            (self.schema_registry_user.is_some(), "schema_registry_user"),
            (
                self.schema_registry_password.is_some(),
                "schema_registry_password",
            ),
            (
                self.schema_registry_ssl_root_cert.is_some(),
                "schema_registry_ssl_root_cert",
            ),
        ] {
            anyhow::ensure!(
                !set || self.catalog_type == "kafka",
                "catalog '{}': {field} is not supported for {} catalogs",
                self.name,
                self.catalog_type
            );
        }
        anyhow::ensure!(
            self.schema_sample_size.is_none() || self.catalog_type == "mongodb",
            "catalog '{}': schema_sample_size is not supported for {} catalogs",
            self.name,
            self.catalog_type
        );
        Ok(())
    }

    /// The environment variable that overrides this catalog's password:
    /// `ARNEB_CATALOG_<NAME>_PASSWORD`, with the name upper-cased and every
    /// non-alphanumeric character replaced by `_`.
    pub fn password_env_var(&self) -> String {
        self.env_var("PASSWORD")
    }

    /// The same for the schema registry's password:
    /// `ARNEB_CATALOG_<NAME>_SCHEMA_REGISTRY_PASSWORD`.
    pub fn registry_password_env_var(&self) -> String {
        self.env_var("SCHEMA_REGISTRY_PASSWORD")
    }

    fn env_var(&self, setting: &str) -> String {
        let name: String = self
            .name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() {
                    c.to_ascii_uppercase()
                } else {
                    '_'
                }
            })
            .collect();
        format!("ARNEB_CATALOG_{name}_{setting}")
    }

    /// Apply `ARNEB_*` overrides (currently the password).
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) {
        if let Some(password) = env(&self.password_env_var()) {
            self.password = Some(RedactedString(password));
        }
        // Only where it means something, so that a variable of another
        // catalog's name is no error.
        if self.schema_registry_url.is_some() {
            if let Some(password) = env(&self.registry_password_env_var()) {
                self.schema_registry_password = Some(RedactedString(password));
            }
        }
    }

    /// The PostgreSQL connector settings, or an error naming the missing
    /// field.
    pub fn postgres_config(&self) -> Result<arneb_postgresql::PostgresConfig> {
        let url = self.connection_url.as_ref().ok_or_else(|| {
            anyhow::anyhow!("postgresql catalog '{}' requires connection_url", self.name)
        })?;
        let mut c = arneb_postgresql::PostgresConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        if let Some(v) = self.max_connections {
            anyhow::ensure!(
                v > 0,
                "catalog '{}': max_connections must be > 0",
                self.name
            );
            c.max_connections = v;
        }
        if let Some(v) = self.split_min_rows {
            anyhow::ensure!(v > 0, "catalog '{}': split_min_rows must be > 0", self.name);
            c.split_min_rows = v;
        }
        if let Some(v) = self.max_splits {
            anyhow::ensure!(v > 0, "catalog '{}': max_splits must be > 0", self.name);
            c.max_splits = v;
        }
        if let Some(enabled) = self.aggregation_pushdown_enabled {
            c.aggregation_pushdown_enabled = enabled;
        }
        if let Some(enabled) = self.topn_pushdown_enabled {
            c.topn_pushdown_enabled = enabled;
        }
        if let Some(enabled) = self.join_pushdown_enabled {
            c.join_pushdown_enabled = enabled;
        }
        if let Some(v) = self.unconstrained_numeric_scale {
            anyhow::ensure!(
                (0..=38).contains(&v),
                "catalog '{}': unconstrained_numeric_scale must be within 0..=38",
                self.name
            );
            c.unconstrained_numeric_scale = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            anyhow::ensure!(
                v > 0,
                "catalog '{}': connect_timeout_secs must be > 0",
                self.name
            );
            c.connect_timeout_secs = v;
        }
        if let Some(v) = self.pool_wait_timeout_secs {
            anyhow::ensure!(
                v > 0,
                "catalog '{}': pool_wait_timeout_secs must be > 0",
                self.name
            );
            c.pool_wait_timeout_secs = v;
        }
        if let Some(v) = self.domain_compaction_threshold {
            anyhow::ensure!(
                v > 0,
                "catalog '{}': domain_compaction_threshold must be > 0",
                self.name
            );
            c.domain_compaction_threshold = v;
        }
        c.ssl_mode = self.parsed_ssl_mode()?;
        c.ssl_root_cert = self.ssl_root_cert.clone();
        c.validate_tls()
            .map_err(|e| anyhow::anyhow!("catalog '{}': {e}", self.name))?;
        Ok(c)
    }

    /// `ssl_mode`, or an error naming the catalog.
    fn parsed_ssl_mode(&self) -> Result<Option<SslMode>> {
        self.ssl_mode
            .as_deref()
            .map(str::parse)
            .transpose()
            .map_err(|e| anyhow::anyhow!("catalog '{}': {e}", self.name))
    }
}

impl CatalogConfig {
    /// The Iceberg REST catalog settings, or an error naming the missing or
    /// invalid field.
    pub fn iceberg_config(&self) -> Result<arneb_iceberg::RestCatalogConfig> {
        let uri = self
            .uri
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("iceberg catalog '{}' requires uri", self.name))?;
        let mut c = arneb_iceberg::RestCatalogConfig::new(uri);
        c.warehouse = self.warehouse.clone();
        c.client_id = self.user.clone();
        c.secret = self.password.as_ref().map(|p| p.0.clone());
        c.oauth2_server_uri = self.oauth2_server_uri.clone();
        c.oauth2_scope = self.oauth2_scope.clone();
        c.validate()
            .map_err(|e| anyhow::anyhow!("catalog '{}': {e}", self.name))?;
        Ok(c)
    }

    /// The MySQL connector settings, or an error naming the missing or
    /// unsupported field.
    pub fn mysql_config(&self) -> Result<arneb_mysql::MysqlConfig> {
        let url = self.connection_url.as_ref().ok_or_else(|| {
            anyhow::anyhow!("mysql catalog '{}' requires connection_url", self.name)
        })?;
        anyhow::ensure!(
            self.unconstrained_numeric_scale.is_none(),
            "catalog '{}': unconstrained_numeric_scale is not supported for mysql catalogs",
            self.name
        );
        let mut c = arneb_mysql::MysqlConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        if let Some(enabled) = self.aggregation_pushdown_enabled {
            c.aggregation_pushdown_enabled = enabled;
        }
        if let Some(enabled) = self.topn_pushdown_enabled {
            c.topn_pushdown_enabled = enabled;
        }
        if let Some(enabled) = self.join_pushdown_enabled {
            c.join_pushdown_enabled = enabled;
        }
        let positive = |v: u64, field: &str| -> Result<()> {
            anyhow::ensure!(v > 0, "catalog '{}': {field} must be > 0", self.name);
            Ok(())
        };
        if let Some(v) = self.max_connections {
            positive(v as u64, "max_connections")?;
            c.max_connections = v;
        }
        if let Some(v) = self.split_min_rows {
            positive(v, "split_min_rows")?;
            c.split_min_rows = v;
        }
        if let Some(v) = self.max_splits {
            positive(v as u64, "max_splits")?;
            c.max_splits = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            positive(v, "connect_timeout_secs")?;
            c.connect_timeout_secs = v;
        }
        if let Some(v) = self.pool_wait_timeout_secs {
            positive(v, "pool_wait_timeout_secs")?;
            c.pool_wait_timeout_secs = v;
        }
        if let Some(v) = self.domain_compaction_threshold {
            positive(v as u64, "domain_compaction_threshold")?;
            c.domain_compaction_threshold = v;
        }
        c.ssl_mode = self.parsed_ssl_mode()?.unwrap_or_default();
        c.ssl_root_cert = self.ssl_root_cert.clone();
        c.validate_tls()
            .map_err(|e| anyhow::anyhow!("catalog '{}': {e}", self.name))?;
        Ok(c)
    }
}

impl CatalogConfig {
    /// The ClickHouse connector settings, or an error naming the missing or
    /// unsupported field.
    pub fn clickhouse_config(&self) -> Result<arneb_clickhouse::ClickhouseConfig> {
        let url = self.connection_url.as_ref().ok_or_else(|| {
            anyhow::anyhow!("clickhouse catalog '{}' requires connection_url", self.name)
        })?;
        for (set, field) in [
            (self.split_min_rows.is_some(), "split_min_rows"),
            (self.max_splits.is_some(), "max_splits"),
            (
                self.join_pushdown_enabled.is_some(),
                "join_pushdown_enabled",
            ),
            (
                self.unconstrained_numeric_scale.is_some(),
                "unconstrained_numeric_scale",
            ),
            (self.ssl_mode.is_some(), "ssl_mode"),
            (self.ssl_root_cert.is_some(), "ssl_root_cert"),
        ] {
            anyhow::ensure!(
                !set,
                "catalog '{}': {field} is not supported for clickhouse catalogs",
                self.name
            );
        }
        let positive = |v: u64, field: &str| -> Result<()> {
            anyhow::ensure!(v > 0, "catalog '{}': {field} must be > 0", self.name);
            Ok(())
        };
        let mut c = arneb_clickhouse::ClickhouseConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        if let Some(v) = self.max_connections {
            positive(v as u64, "max_connections")?;
            c.max_connections = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            positive(v, "connect_timeout_secs")?;
            c.connect_timeout_secs = v;
        }
        if let Some(v) = self.pool_wait_timeout_secs {
            positive(v, "pool_wait_timeout_secs")?;
            c.pool_wait_timeout_secs = v;
        }
        if let Some(v) = self.domain_compaction_threshold {
            positive(v as u64, "domain_compaction_threshold")?;
            c.domain_compaction_threshold = v;
        }
        if let Some(enabled) = self.aggregation_pushdown_enabled {
            c.aggregation_pushdown_enabled = enabled;
        }
        if let Some(enabled) = self.topn_pushdown_enabled {
            c.topn_pushdown_enabled = enabled;
        }
        Ok(c)
    }

    /// The Elasticsearch (or OpenSearch) connector settings, or an error
    /// naming the missing or unsupported field.
    pub fn elasticsearch_config(&self) -> Result<arneb_elasticsearch::ElasticsearchConfig> {
        let (name, kind) = (&self.name, &self.catalog_type);
        let url = self
            .connection_url
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("{kind} catalog '{name}' requires connection_url"))?;
        for (set, field) in [
            (
                self.join_pushdown_enabled.is_some(),
                "join_pushdown_enabled",
            ),
            (
                self.unconstrained_numeric_scale.is_some(),
                "unconstrained_numeric_scale",
            ),
            (self.ssl_mode.is_some(), "ssl_mode"),
        ] {
            anyhow::ensure!(
                !set,
                "catalog '{name}': {field} is not supported for {kind} catalogs"
            );
        }
        let positive = |v: u64, field: &str| -> Result<()> {
            anyhow::ensure!(v > 0, "catalog '{name}': {field} must be > 0");
            Ok(())
        };
        let mut c = arneb_elasticsearch::ElasticsearchConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        c.ssl_root_cert = self.ssl_root_cert.clone();
        if let Some(v) = self.max_connections {
            positive(v as u64, "max_connections")?;
            c.max_connections = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            positive(v, "connect_timeout_secs")?;
            c.connect_timeout_secs = v;
        }
        if let Some(v) = self.pool_wait_timeout_secs {
            positive(v, "pool_wait_timeout_secs")?;
            c.pool_wait_timeout_secs = v;
        }
        if let Some(v) = self.split_min_rows {
            positive(v, "split_min_rows")?;
            c.split_min_rows = v;
        }
        if let Some(v) = self.max_splits {
            positive(v as u64, "max_splits")?;
            c.max_splits = v;
        }
        if let Some(v) = self.domain_compaction_threshold {
            positive(v as u64, "domain_compaction_threshold")?;
            c.domain_compaction_threshold = v;
        }
        if let Some(enabled) = self.aggregation_pushdown_enabled {
            c.aggregation_pushdown_enabled = enabled;
        }
        if let Some(enabled) = self.topn_pushdown_enabled {
            c.topn_pushdown_enabled = enabled;
        }
        Ok(c)
    }
}

impl CatalogConfig {
    /// The MongoDB connector settings, or an error naming the missing or
    /// unsupported field.
    pub fn mongodb_config(&self) -> Result<arneb_mongodb::MongodbConfig> {
        let name = &self.name;
        let url = self
            .connection_url
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("mongodb catalog '{name}' requires connection_url"))?;
        for (set, field) in [
            (
                self.aggregation_pushdown_enabled.is_some(),
                "aggregation_pushdown_enabled",
            ),
            (
                self.topn_pushdown_enabled.is_some(),
                "topn_pushdown_enabled",
            ),
            (
                self.join_pushdown_enabled.is_some(),
                "join_pushdown_enabled",
            ),
            (
                self.unconstrained_numeric_scale.is_some(),
                "unconstrained_numeric_scale",
            ),
            (
                self.pool_wait_timeout_secs.is_some(),
                "pool_wait_timeout_secs",
            ),
        ] {
            anyhow::ensure!(
                !set,
                "catalog '{name}': {field} is not supported for mongodb catalogs"
            );
        }
        anyhow::ensure!(
            self.ssl_mode.is_none(),
            "catalog '{name}': ssl_mode is not supported for mongodb catalogs; put tls=true in \
             connection_url"
        );
        let positive = |v: Option<usize>, field: &str, default: usize| -> Result<usize> {
            anyhow::ensure!(v != Some(0), "catalog '{name}': {field} must be > 0");
            Ok(v.unwrap_or(default))
        };
        let mut c = arneb_mongodb::MongodbConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        c.ssl_root_cert = self.ssl_root_cert.clone();
        c.max_connections = positive(self.max_connections, "max_connections", c.max_connections)?;
        c.max_splits = positive(self.max_splits, "max_splits", c.max_splits)?;
        c.domain_compaction_threshold = positive(
            self.domain_compaction_threshold,
            "domain_compaction_threshold",
            c.domain_compaction_threshold,
        )?;
        c.schema_sample_size = positive(
            self.schema_sample_size,
            "schema_sample_size",
            c.schema_sample_size,
        )?;
        if let Some(v) = self.split_min_rows {
            anyhow::ensure!(v > 0, "catalog '{name}': split_min_rows must be > 0");
            c.split_min_rows = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            anyhow::ensure!(v > 0, "catalog '{name}': connect_timeout_secs must be > 0");
            c.connect_timeout_secs = v;
        }
        Ok(c)
    }

    /// The Kafka connector settings, or an error naming the missing or
    /// unsupported field.
    pub fn kafka_config(&self) -> Result<arneb_kafka::KafkaConfig> {
        let url = self.connection_url.as_ref().ok_or_else(|| {
            anyhow::anyhow!("kafka catalog '{}' requires connection_url", self.name)
        })?;
        for (set, field) in [
            (
                self.aggregation_pushdown_enabled.is_some(),
                "aggregation_pushdown_enabled",
            ),
            (
                self.topn_pushdown_enabled.is_some(),
                "topn_pushdown_enabled",
            ),
            (
                self.join_pushdown_enabled.is_some(),
                "join_pushdown_enabled",
            ),
            (
                self.unconstrained_numeric_scale.is_some(),
                "unconstrained_numeric_scale",
            ),
            (
                self.domain_compaction_threshold.is_some(),
                "domain_compaction_threshold",
            ),
        ] {
            anyhow::ensure!(
                !set,
                "catalog '{}': {field} is not supported for kafka catalogs",
                self.name
            );
        }
        let positive = |v: u64, field: &str| -> Result<()> {
            anyhow::ensure!(v > 0, "catalog '{}': {field} must be > 0", self.name);
            Ok(())
        };
        let invalid = |e: String| anyhow::anyhow!("catalog '{}': {e}", self.name);
        let mut c = arneb_kafka::KafkaConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        c.sasl_mechanism = self
            .sasl_mechanism
            .as_deref()
            .map(str::parse)
            .transpose()
            .map_err(invalid)?;
        if let Some(mode) = self.parsed_ssl_mode()? {
            c.ssl_mode = mode;
        }
        c.ssl_root_cert = self.ssl_root_cert.clone();
        c.validate_security().map_err(invalid)?;
        c.schema_registry_url = self.schema_registry_url.as_ref().map(|u| u.0.clone());
        c.schema_registry_user = self.schema_registry_user.clone();
        c.schema_registry_password = self.schema_registry_password.as_ref().map(|p| p.0.clone());
        c.schema_registry_ssl_root_cert = self.schema_registry_ssl_root_cert.clone();
        c.validate_registry().map_err(invalid)?;
        if let Some(v) = self.max_connections {
            positive(v as u64, "max_connections")?;
            c.max_connections = v;
        }
        if let Some(v) = self.split_min_rows {
            positive(v, "split_min_rows")?;
            c.split_min_rows = v;
        }
        if let Some(v) = self.max_splits {
            positive(v as u64, "max_splits")?;
            c.max_splits = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            positive(v, "connect_timeout_secs")?;
            c.connect_timeout_secs = v;
        }
        if let Some(v) = self.pool_wait_timeout_secs {
            positive(v, "pool_wait_timeout_secs")?;
            c.pool_wait_timeout_secs = v;
        }
        Ok(c)
    }
}

impl CatalogConfig {
    /// The SQL Server connector settings, or an error naming the missing or
    /// unsupported field.
    pub fn sqlserver_config(&self) -> Result<arneb_sqlserver::SqlServerConfig> {
        let url = self.connection_url.as_ref().ok_or_else(|| {
            anyhow::anyhow!("sqlserver catalog '{}' requires connection_url", self.name)
        })?;
        for (set, field) in [
            (
                self.aggregation_pushdown_enabled.is_some(),
                "aggregation_pushdown_enabled",
            ),
            (
                self.topn_pushdown_enabled.is_some(),
                "topn_pushdown_enabled",
            ),
            (
                self.join_pushdown_enabled.is_some(),
                "join_pushdown_enabled",
            ),
            (
                self.unconstrained_numeric_scale.is_some(),
                "unconstrained_numeric_scale",
            ),
        ] {
            anyhow::ensure!(
                !set,
                "catalog '{}': {field} is not supported for sqlserver catalogs",
                self.name
            );
        }
        let positive = |v: u64, field: &str| -> Result<()> {
            anyhow::ensure!(v > 0, "catalog '{}': {field} must be > 0", self.name);
            Ok(())
        };
        let mut c = arneb_sqlserver::SqlServerConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        if let Some(v) = self.max_connections {
            positive(v as u64, "max_connections")?;
            c.max_connections = v;
        }
        if let Some(v) = self.split_min_rows {
            positive(v, "split_min_rows")?;
            c.split_min_rows = v;
        }
        if let Some(v) = self.max_splits {
            positive(v as u64, "max_splits")?;
            c.max_splits = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            positive(v, "connect_timeout_secs")?;
            c.connect_timeout_secs = v;
        }
        if let Some(v) = self.pool_wait_timeout_secs {
            positive(v, "pool_wait_timeout_secs")?;
            c.pool_wait_timeout_secs = v;
        }
        if let Some(v) = self.domain_compaction_threshold {
            positive(v as u64, "domain_compaction_threshold")?;
            c.domain_compaction_threshold = v;
        }
        if let Some(enabled) = self.snapshot_isolation_enabled {
            c.snapshot_isolation_enabled = enabled;
        }
        c.ssl_mode = self.parsed_ssl_mode()?.unwrap_or_default();
        c.ssl_root_cert = self.ssl_root_cert.clone();
        c.validate_tls()
            .map_err(|e| anyhow::anyhow!("catalog '{}': {e}", self.name))?;
        Ok(c)
    }
}

impl CatalogConfig {
    /// The Oracle connector settings, or an error naming the missing or
    /// unsupported field.
    pub fn oracle_config(&self) -> Result<arneb_oracle::OracleConfig> {
        let url = self.connection_url.as_ref().ok_or_else(|| {
            anyhow::anyhow!("oracle catalog '{}' requires connection_url", self.name)
        })?;
        for (set, field) in [
            (
                self.aggregation_pushdown_enabled.is_some(),
                "aggregation_pushdown_enabled",
            ),
            (
                self.topn_pushdown_enabled.is_some(),
                "topn_pushdown_enabled",
            ),
            (
                self.join_pushdown_enabled.is_some(),
                "join_pushdown_enabled",
            ),
        ] {
            anyhow::ensure!(
                !set,
                "catalog '{}': {field} is not supported for oracle catalogs",
                self.name
            );
        }
        let positive = |v: u64, field: &str| -> Result<()> {
            anyhow::ensure!(v > 0, "catalog '{}': {field} must be > 0", self.name);
            Ok(())
        };
        let mut c = arneb_oracle::OracleConfig::new(url.0.clone());
        c.user = self.user.clone();
        c.password = self.password.as_ref().map(|p| p.0.clone());
        if let Some(v) = self.max_connections {
            positive(v as u64, "max_connections")?;
            c.max_connections = v;
        }
        if let Some(v) = self.split_min_rows {
            positive(v, "split_min_rows")?;
            c.split_min_rows = v;
        }
        if let Some(v) = self.max_splits {
            positive(v as u64, "max_splits")?;
            c.max_splits = v;
        }
        if let Some(v) = self.connect_timeout_secs {
            positive(v, "connect_timeout_secs")?;
            c.connect_timeout_secs = v;
        }
        if let Some(v) = self.pool_wait_timeout_secs {
            positive(v, "pool_wait_timeout_secs")?;
            c.pool_wait_timeout_secs = v;
        }
        if let Some(v) = self.domain_compaction_threshold {
            positive(v as u64, "domain_compaction_threshold")?;
            c.domain_compaction_threshold = v;
        }
        if let Some(v) = self.unconstrained_numeric_scale {
            anyhow::ensure!(
                (0..=38).contains(&v),
                "catalog '{}': unconstrained_numeric_scale must be between 0 and 38",
                self.name
            );
            c.unconstrained_numeric_scale = v;
        }
        if let Some(mode) = self.parsed_ssl_mode()? {
            c.ssl_mode = mode;
        }
        c.ssl_root_cert = self.ssl_root_cert.clone();
        c.validate_tls()
            .map_err(|e| anyhow::anyhow!("catalog '{}': {e}", self.name))?;
        Ok(c)
    }
}

/// Refuse two catalogs with a password whose names normalise to the same
/// `ARNEB_CATALOG_<NAME>_PASSWORD` (`pg-prod` and `pg_prod`): one variable
/// would silently set both passwords.
fn check_password_env_vars(catalogs: &[CatalogConfig]) -> Result<()> {
    let mut seen: std::collections::HashMap<String, &str> = std::collections::HashMap::new();
    for c in catalogs.iter().filter(|c| {
        matches!(
            c.catalog_type.as_str(),
            "postgresql"
                | "mysql"
                | "clickhouse"
                | "sqlserver"
                | "oracle"
                | "kafka"
                | "mongodb"
                | "elasticsearch"
                | "opensearch"
                | "iceberg"
        )
    }) {
        let registry = c
            .schema_registry_url
            .is_some()
            .then(|| c.registry_password_env_var());
        for var in std::iter::once(c.password_env_var()).chain(registry) {
            if let Some(other) = seen.insert(var.clone(), &c.name) {
                anyhow::bail!(
                    "catalogs '{other}' and '{}' would share {var}; rename one",
                    c.name
                );
            }
        }
    }
    Ok(())
}

/// Global storage backend configuration.
#[derive(Debug, Default, Clone, Deserialize, Serialize)]
#[allow(dead_code)]
pub struct StorageConfig {
    /// AWS S3 configuration.
    pub s3: Option<S3Config>,
    /// Google Cloud Storage configuration.
    pub gcs: Option<GcsConfig>,
    /// Azure Blob Storage configuration.
    pub azure: Option<AzureConfig>,
}

/// AWS S3 storage configuration.
///
/// Credential resolution: config > env var (`AWS_ACCESS_KEY_ID`) > IAM role.
#[derive(Clone, Deserialize, Serialize)]
#[allow(dead_code)]
pub struct S3Config {
    /// AWS region (e.g., "us-east-1").
    pub region: Option<String>,
    /// Custom endpoint URL (for MinIO, LocalStack, etc.).
    pub endpoint: Option<String>,
    /// Allow HTTP (non-TLS) connections. Default: false.
    #[serde(default)]
    pub allow_http: bool,
    /// AWS access key ID. Overrides `AWS_ACCESS_KEY_ID` env var.
    pub access_key_id: Option<String>,
    /// AWS secret access key. Overrides `AWS_SECRET_ACCESS_KEY` env var.
    pub secret_access_key: Option<String>,
}

/// Google Cloud Storage configuration.
#[derive(Clone, Deserialize, Serialize)]
#[allow(dead_code)]
pub struct GcsConfig {
    /// Path to service account JSON key file.
    pub service_account_path: Option<String>,
}

/// Azure Blob Storage configuration.
#[derive(Clone, Deserialize, Serialize)]
#[allow(dead_code)]
pub struct AzureConfig {
    /// Azure storage account name.
    pub storage_account: Option<String>,
    /// Azure storage access key.
    pub access_key: Option<String>,
}

/// Shows whether the secret key is set, never its value.
impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("allow_http", &self.allow_http)
            .field("access_key_id", &self.access_key_id)
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Shows whether the key path is set, never its value.
impl std::fmt::Debug for GcsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcsConfig")
            .field(
                "service_account_path",
                &self.service_account_path.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Shows whether the access key is set, never its value.
impl std::fmt::Debug for AzureConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureConfig")
            .field("storage_account", &self.storage_account)
            .field(
                "access_key",
                &self.access_key.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

impl StorageConfig {
    /// Merge per-catalog storage config over global config.
    ///
    /// Per-catalog fields take precedence when present;
    /// global fields are used as fallback.
    pub fn merge(global: &StorageConfig, catalog: Option<&StorageConfig>) -> StorageConfig {
        let catalog = match catalog {
            Some(c) => c,
            None => return global.clone(),
        };

        StorageConfig {
            s3: match (&catalog.s3, &global.s3) {
                (Some(cat), _) => Some(cat.clone()),
                (None, global_s3) => global_s3.clone(),
            },
            gcs: match (&catalog.gcs, &global.gcs) {
                (Some(cat), _) => Some(cat.clone()),
                (None, global_gcs) => global_gcs.clone(),
            },
            azure: match (&catalog.azure, &global.azure) {
                (Some(cat), _) => Some(cat.clone()),
                (None, global_azure) => global_azure.clone(),
            },
        }
    }

    /// Convert to the connector-layer `CloudStorageConfig`.
    pub fn to_cloud_config(&self) -> CloudStorageConfig {
        CloudStorageConfig {
            s3: self.s3.as_ref().map(|s3| S3StorageConfig {
                region: s3.region.clone(),
                endpoint: s3.endpoint.clone(),
                allow_http: s3.allow_http,
                access_key_id: s3.access_key_id.clone(),
                secret_access_key: s3.secret_access_key.clone(),
            }),
        }
    }
}

/// Cluster configuration for distributed mode.
#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct ClusterConfig {
    /// Server role: "standalone" (default), "coordinator", or "worker".
    #[serde(default = "default_role")]
    pub role: String,

    /// Address of the coordinator (for workers to connect to).
    #[serde(default)]
    pub coordinator_address: Option<String>,

    /// Port for inter-node RPC communication (Flight + gRPC).
    #[serde(default = "default_rpc_port")]
    pub rpc_port: u16,

    /// Unique worker ID (auto-generated if not set).
    #[serde(default)]
    pub worker_id: Option<String>,

    /// Address this node advertises to peers for incoming RPC (e.g.
    /// `arneb-worker-1:9090` in docker). Workers send this in their
    /// heartbeat so the coordinator knows how to route task RPCs back.
    /// Defaults to `bind_address:rpc_port`, which only works when peers
    /// share the same loopback (e.g. all on one host or k8s pod).
    #[serde(default)]
    pub advertised_address: Option<String>,

    /// Shared secret every node sends as `authorization: Bearer` on cluster
    /// RPC (`ARNEB_CLUSTER_SECRET`, preferred). At least 32 characters.
    #[serde(default)]
    pub secret: Option<RedactedString>,

    /// TLS between nodes (`[cluster.tls]`).
    #[serde(default)]
    pub tls: Option<ClusterTlsConfig>,

    /// Seconds between a worker's heartbeats (`ARNEB_HEARTBEAT_INTERVAL_SECS`).
    #[serde(default)]
    pub heartbeat_interval_secs: Option<u64>,

    /// Seconds without a heartbeat after which the coordinator treats a
    /// worker as lost and fails its queries (`ARNEB_HEARTBEAT_TIMEOUT_SECS`).
    #[serde(default)]
    pub heartbeat_timeout_secs: Option<u64>,

    /// Longest a worker waits on SIGTERM for its queries to finish before
    /// exiting (`ARNEB_DRAIN_TIMEOUT_SECS`).
    #[serde(default)]
    pub drain_timeout_secs: Option<u64>,

    /// `none` (default) or `query`: re-run a read-only query that failed
    /// because one of its workers was lost (`ARNEB_RETRY_POLICY`).
    #[serde(default)]
    pub retry_policy: Option<String>,

    /// Most re-runs of one query under `retry_policy = "query"`
    /// (`ARNEB_QUERY_RETRY_ATTEMPTS`).
    #[serde(default)]
    pub query_retry_attempts: Option<u32>,

    /// Let the coordinator run a query's root-stage work (its final joins,
    /// aggregations, sorts and windows) instead of handing it to a worker
    /// (`ARNEB_INCLUDE_COORDINATOR`). Default `false`, like Trino's
    /// `node-scheduler.include-coordinator` on a multi-node cluster.
    #[serde(default)]
    pub include_coordinator: Option<bool>,
}

/// Default `[cluster] drain_timeout_secs`.
pub const DEFAULT_DRAIN_TIMEOUT_SECS: u64 = 120;

/// Default `[cluster] query_retry_attempts`.
pub const DEFAULT_QUERY_RETRY_ATTEMPTS: u32 = 4;

/// Default `[cluster] heartbeat_interval_secs`.
pub const DEFAULT_HEARTBEAT_INTERVAL_SECS: u64 = 2;
/// Default `[cluster] heartbeat_timeout_secs`.
pub const DEFAULT_HEARTBEAT_TIMEOUT_SECS: u64 = 10;

/// Effective heartbeat settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeartbeatSettings {
    /// Seconds between a worker's heartbeats.
    pub interval_secs: u64,
    /// Seconds of silence after which a worker is lost.
    pub timeout_secs: u64,
}

/// A string that never appears in `Debug` output. `Serialize` writes the
/// raw value (state file, cluster RPC); redact before returning it.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct RedactedString(pub String);

impl std::fmt::Debug for RedactedString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

/// `[cluster.tls]`: this node's certificate and key, plus the CA that
/// signed every node's certificate (all PEM).
///
/// ```toml
/// [cluster.tls]
/// cert_path = "/etc/arneb/node.crt"   # ARNEB_CLUSTER_TLS_CERT_PATH
/// key_path  = "/etc/arneb/node.key"   # ARNEB_CLUSTER_TLS_KEY_PATH
/// ca_path   = "/etc/arneb/ca.crt"     # ARNEB_CLUSTER_TLS_CA_PATH
/// ```
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterTlsConfig {
    #[serde(default)]
    pub cert_path: Option<PathBuf>,
    #[serde(default)]
    pub key_path: Option<PathBuf>,
    #[serde(default)]
    pub ca_path: Option<PathBuf>,
}

/// What an [`at_least_one`] setting counts, for its error messages.
#[derive(Clone, Copy)]
enum Unit {
    Seconds,
    Count,
}

/// A setting of at least 1: `var` from `env`, else `file`, else `default`.
fn at_least_one<T>(
    env: &impl Fn(&str) -> Option<String>,
    var: &str,
    file: Option<T>,
    default: T,
    what: &str,
    unit: Unit,
) -> Result<T>
where
    T: std::str::FromStr + PartialOrd + From<u8>,
{
    let (expected, suffix) = match unit {
        Unit::Seconds => ("whole seconds", " s"),
        Unit::Count => ("a count", ""),
    };
    let value = match env(var) {
        Some(v) => v
            .trim()
            .parse::<T>()
            .map_err(|_| anyhow::anyhow!("invalid {var} value '{v}' (expected {expected})"))?,
        None => file.unwrap_or(default),
    };
    anyhow::ensure!(
        value >= T::from(1),
        "{var} / {what} must be at least 1{suffix}"
    );
    Ok(value)
}

/// A whole-seconds setting of at least 1 (see [`at_least_one`]).
fn positive_secs(
    env: &impl Fn(&str) -> Option<String>,
    var: &str,
    file: Option<u64>,
    default: u64,
    what: &str,
) -> Result<u64> {
    at_least_one(env, var, file, default, what, Unit::Seconds)
}

impl ClusterConfig {
    /// Apply `ARNEB_CLUSTER_COORDINATOR_ADDRESS`, `ARNEB_CLUSTER_WORKER_ID`
    /// and `ARNEB_CLUSTER_ADVERTISED_ADDRESS` (env > file), so one config
    /// file can serve every worker. An empty value is an error.
    pub fn apply_env(&mut self, env: impl Fn(&str) -> Option<String>) -> Result<()> {
        for (var, field) in [
            (
                "ARNEB_CLUSTER_COORDINATOR_ADDRESS",
                &mut self.coordinator_address,
            ),
            ("ARNEB_CLUSTER_WORKER_ID", &mut self.worker_id),
            (
                "ARNEB_CLUSTER_ADVERTISED_ADDRESS",
                &mut self.advertised_address,
            ),
        ] {
            if let Some(v) = env(var) {
                let v = v.trim();
                anyhow::ensure!(!v.is_empty(), "{var} is set but empty");
                *field = Some(v.to_owned());
            }
        }
        Ok(())
    }

    /// `[cluster] heartbeat_*_secs` with `ARNEB_HEARTBEAT_*_SECS` overrides
    /// (env > file > defaults), validated: both at least 1, timeout greater
    /// than interval.
    pub fn heartbeat(&self, env: impl Fn(&str) -> Option<String>) -> Result<HeartbeatSettings> {
        let read = |var, file, default| {
            positive_secs(&env, var, file, default, "[cluster] heartbeat setting")
        };
        let interval_secs = read(
            "ARNEB_HEARTBEAT_INTERVAL_SECS",
            self.heartbeat_interval_secs,
            DEFAULT_HEARTBEAT_INTERVAL_SECS,
        )?;
        let timeout_secs = read(
            "ARNEB_HEARTBEAT_TIMEOUT_SECS",
            self.heartbeat_timeout_secs,
            DEFAULT_HEARTBEAT_TIMEOUT_SECS,
        )?;
        anyhow::ensure!(
            timeout_secs > interval_secs,
            "heartbeat_timeout_secs ({timeout_secs}) must be greater than \
             heartbeat_interval_secs ({interval_secs})"
        );
        Ok(HeartbeatSettings {
            interval_secs,
            timeout_secs,
        })
    }

    /// `[cluster] drain_timeout_secs` with the `ARNEB_DRAIN_TIMEOUT_SECS`
    /// override (env > file > default), at least 1.
    pub fn drain_timeout_secs(&self, env: impl Fn(&str) -> Option<String>) -> Result<u64> {
        positive_secs(
            &env,
            "ARNEB_DRAIN_TIMEOUT_SECS",
            self.drain_timeout_secs,
            DEFAULT_DRAIN_TIMEOUT_SECS,
            "[cluster] drain_timeout_secs",
        )
    }

    /// `[cluster] retry_policy` / `query_retry_attempts` with the
    /// `ARNEB_RETRY_POLICY` / `ARNEB_QUERY_RETRY_ATTEMPTS` overrides (env >
    /// file > defaults). `None` when retry is off.
    pub fn query_retry(
        &self,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<crate::coordinator::QueryRetry>> {
        let policy = env("ARNEB_RETRY_POLICY")
            .or_else(|| self.retry_policy.clone())
            .unwrap_or_else(|| "none".to_string());
        match policy.trim().to_ascii_lowercase().as_str() {
            "none" => return Ok(None),
            "query" => {}
            "task" => bail!(
                "retry_policy 'task' is not supported (it needs exchange spooling); \
                 use 'query' or 'none'"
            ),
            other => bail!(
                "invalid ARNEB_RETRY_POLICY / [cluster] retry_policy '{other}' \
                 (expected 'none' or 'query')"
            ),
        }
        let attempts = at_least_one(
            &env,
            "ARNEB_QUERY_RETRY_ATTEMPTS",
            self.query_retry_attempts,
            DEFAULT_QUERY_RETRY_ATTEMPTS,
            "[cluster] query_retry_attempts",
            Unit::Count,
        )?;
        Ok(Some(crate::coordinator::QueryRetry::new(attempts)))
    }

    /// `[cluster] include_coordinator` with the `ARNEB_INCLUDE_COORDINATOR`
    /// override (env > file > default `false`).
    pub fn include_coordinator(&self, env: impl Fn(&str) -> Option<String>) -> Result<bool> {
        match env("ARNEB_INCLUDE_COORDINATOR") {
            Some(v) => parse_env_bool("ARNEB_INCLUDE_COORDINATOR", &v),
            None => Ok(self.include_coordinator.unwrap_or(false)),
        }
    }

    /// Build the cluster RPC security from `[cluster] secret` /
    /// `[cluster.tls]` with `ARNEB_CLUSTER_*` overrides (looked up through
    /// `env`). Reads the PEM files.
    pub fn security(
        &self,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<arneb_rpc::ClusterSecurity> {
        let secret = env("ARNEB_CLUSTER_SECRET")
            .or_else(|| self.secret.as_ref().map(|s| s.0.clone()))
            .map(arneb_rpc::ClusterSecret::new)
            .transpose()
            .map_err(|e| anyhow::anyhow!(e))?;

        let mut tls = self.tls.clone();
        for (var, field) in [
            ("ARNEB_CLUSTER_TLS_CERT_PATH", 0),
            ("ARNEB_CLUSTER_TLS_KEY_PATH", 1),
            ("ARNEB_CLUSTER_TLS_CA_PATH", 2),
        ] {
            if let Some(v) = env(var) {
                let t = tls.get_or_insert_with(ClusterTlsConfig::default);
                let slot = match field {
                    0 => &mut t.cert_path,
                    1 => &mut t.key_path,
                    _ => &mut t.ca_path,
                };
                *slot = Some(PathBuf::from(v));
            }
        }
        let tls = match tls {
            None => None,
            Some(ClusterTlsConfig {
                cert_path: Some(cert),
                key_path: Some(key),
                ca_path: Some(ca),
            }) => {
                let read = |name: &str, p: &Path| -> Result<Vec<u8>> {
                    std::fs::read(p).map_err(|e| {
                        anyhow::anyhow!("[cluster.tls] cannot read {name} {}: {e}", p.display())
                    })
                };
                Some(arneb_rpc::ClusterTls {
                    cert_pem: read("cert_path", &cert)?,
                    key_pem: read("key_path", &key)?,
                    ca_pem: read("ca_path", &ca)?,
                })
            }
            Some(_) => bail!(
                "[cluster.tls] needs cert_path, key_path and ca_path (or \
                 ARNEB_CLUSTER_TLS_CERT_PATH / _KEY_PATH / _CA_PATH)"
            ),
        };
        Ok(arneb_rpc::ClusterSecurity { secret, tls })
    }
}

fn default_role() -> String {
    "standalone".to_string()
}

fn default_rpc_port() -> u16 {
    9090
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            role: default_role(),
            coordinator_address: None,
            rpc_port: default_rpc_port(),
            worker_id: None,
            advertised_address: None,
            secret: None,
            tls: None,
            heartbeat_interval_secs: None,
            heartbeat_timeout_secs: None,
            drain_timeout_secs: None,
            retry_policy: None,
            query_retry_attempts: None,
            include_coordinator: None,
        }
    }
}

/// Parsed server role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerRole {
    /// Single-node mode: acts as both coordinator and worker.
    Standalone,
    /// Coordinator: accepts client connections, plans queries, schedules tasks.
    Coordinator,
    /// Worker: executes tasks assigned by the coordinator.
    Worker,
}

impl ServerRole {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "standalone" => Ok(Self::Standalone),
            "coordinator" => Ok(Self::Coordinator),
            "worker" => Ok(Self::Worker),
            other => bail!(
                "unknown server role: '{other}' (expected: standalone, coordinator, or worker)"
            ),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct TableConfig {
    pub name: String,
    pub path: String,
    pub format: String,
    pub schema: Option<Vec<ColumnSchema>>,
}

#[derive(Debug, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    #[serde(rename = "type")]
    pub r#type: String,
}

impl AppConfig {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let config: AppConfig = match path {
            Some(p) => {
                let content = std::fs::read_to_string(p)
                    .map_err(|e| anyhow::anyhow!("failed to read {}: {e}", p.display()))?;
                toml::from_str(&content)
                    .map_err(|e| anyhow::anyhow!("failed to parse {}: {e}", p.display()))?
            }
            None => {
                let default_path = Path::new("./arneb.toml");
                if default_path.exists() {
                    let content = std::fs::read_to_string(default_path)?;
                    toml::from_str(&content)
                        .map_err(|e| anyhow::anyhow!("failed to parse arneb.toml: {e}"))?
                } else {
                    AppConfig {
                        server: ServerConfig::default(),
                        tables: Vec::new(),
                        cluster: ClusterConfig::default(),
                        storage: StorageConfig::default(),
                        catalogs: Vec::new(),
                        memory: MemoryConfig::default(),
                        auth: AuthConfig::default(),
                        trino: TrinoProtocolConfig::default(),
                        flight_sql: FlightSqlConfig::default(),
                        tls: TlsConfig::default(),
                        web: WebConfig::default(),
                        admission: AdmissionConfig::default(),
                        agent_api: AgentApiConfig::default(),
                        mcp: McpConfig::default(),
                        files: FilesConfig::default(),
                        oauth: OAuthConfig::default(),
                        observability: ObservabilityConfig::default(),
                        access_control: AccessControlConfig::default(),
                        state: StateConfig::default(),
                        audit: AuditConfig::default(),
                    }
                }
            }
        };

        let mut server = config.server;
        server.apply_env_overrides()?;
        server.validate()?;
        let mut trino = config.trino;
        trino.apply_env_overrides()?;

        let mut flight_sql = config.flight_sql;
        flight_sql.apply_env(|k: &str| std::env::var(k).ok())?;
        let mut tls = config.tls;
        tls.apply_env(|k| std::env::var(k).ok())?;
        let mut web = config.web;
        web.apply_env_overrides(|k| std::env::var(k).ok())?;
        let mut admission = config.admission;
        admission.apply_env(|k| std::env::var(k).ok())?;
        let mut agent_api = config.agent_api;
        agent_api.apply_env(|k| std::env::var(k).ok())?;
        let mut mcp = config.mcp;
        mcp.apply_env(|k| std::env::var(k).ok())?;
        mcp.validate(agent_api.max_page_bytes)
            .map_err(|e| anyhow::anyhow!("invalid [mcp] settings: {e}"))?;
        let mut files = config.files;
        files.apply_env(|k| std::env::var(k).ok())?;
        files.validate()?;
        let mut oauth = config.oauth;
        oauth.apply_env(|k| std::env::var(k).ok())?;
        oauth
            .validate()
            .map_err(|e| anyhow::anyhow!("invalid [oauth] settings: {e}"))?;
        oauth
            .check_deployment(config.auth.auth_type, mcp.enabled)
            .map_err(|e| anyhow::anyhow!("invalid [oauth] settings: {e}"))?;
        let mut observability = config.observability;
        observability.apply_env(|k| std::env::var(k).ok())?;
        let mut cluster = config.cluster;
        cluster.apply_env(|k| std::env::var(k).ok())?;
        let mut access_control = config.access_control;
        access_control.apply_env(|k| std::env::var(k).ok())?;
        let mut state = config.state;
        state.apply_env(|k| std::env::var(k).ok())?;
        let mut audit = config.audit;
        audit.apply_env(|k| std::env::var(k).ok())?;
        audit.validate()?;
        let mut catalogs = config.catalogs;
        check_password_env_vars(&catalogs)?;
        for catalog in &mut catalogs {
            catalog.apply_env(|k| std::env::var(k).ok());
        }

        Ok(AppConfig {
            server,
            tables: config.tables,
            cluster,
            storage: config.storage,
            catalogs,
            memory: config.memory,
            auth: config.auth,
            trino,
            flight_sql,
            tls,
            web,
            admission,
            agent_api,
            mcp,
            files,
            oauth,
            observability,
            access_control,
            state,
            audit,
        })
    }
}

/// Resolve the adaptive hash-partition policy (`dist-adaptive-partition`):
/// `(target_rows_per_partition, max_partitions)`. Runtime-tunable per the
/// build-time-vs-runtime convention (`docs/guide/configuration.md`):
/// `ARNEB_HASH_PARTITION_TARGET_ROWS` overrides the rows-per-partition target
/// and `ARNEB_MAX_HASH_PARTITIONS` overrides the fan-out cap. Both fall back to
/// the planner defaults. The effective values are logged by the coordinator at
/// fragmentation time.
pub fn resolve_hash_partition_policy() -> (u64, usize) {
    let target_rows = std::env::var("ARNEB_HASH_PARTITION_TARGET_ROWS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(arneb_planner::DEFAULT_HASH_PARTITION_TARGET_ROWS);
    let max_partitions = std::env::var("ARNEB_MAX_HASH_PARTITIONS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n >= 2)
        .unwrap_or(arneb_planner::DEFAULT_MAX_HASH_PARTITIONS);
    (target_rows, max_partitions)
}

pub fn parse_data_type(type_name: &str) -> Result<DataType> {
    match type_name {
        "boolean" => Ok(DataType::Boolean),
        "int8" => Ok(DataType::Int8),
        "int16" => Ok(DataType::Int16),
        "int32" => Ok(DataType::Int32),
        "int64" => Ok(DataType::Int64),
        "float32" => Ok(DataType::Float32),
        "float64" => Ok(DataType::Float64),
        "utf8" => Ok(DataType::Utf8),
        "date32" => Ok(DataType::Date32),
        "timestamp" => Ok(DataType::Timestamp {
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: None,
        }),
        other => bail!("unsupported data type: '{other}'"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_are_off_unless_turned_on() {
        let parsed = |toml: &str| -> FilesConfig {
            #[derive(Deserialize)]
            struct Wrapper {
                #[serde(default)]
                files: FilesConfig,
            }
            toml::from_str::<Wrapper>(toml).unwrap().files
        };
        assert!(!parsed("").enabled);
        assert!(parsed("[files]\nenabled = true").enabled);
        assert!(!parsed("[files]\nenabled = true").writes);
        assert!(parsed("[files]\nenabled = true\nwrites = true").writes);
        let mut files = FilesConfig::default();
        files
            .apply_env(|k| (k == "ARNEB_FILES_WRITES").then(|| "on".to_string()))
            .unwrap();
        assert!(files.writes);

        let mut files = FilesConfig::default();
        files
            .apply_env(|k| (k == "ARNEB_FILES_ENABLED").then(|| "true".to_string()))
            .unwrap();
        assert!(files.enabled);
        assert!(FilesConfig::default()
            .apply_env(|_| Some("maybe".to_string()))
            .is_err());

        assert_eq!(parsed("").users, None);
        assert_eq!(
            parsed("[files]\nusers = [\"etl\"]").users,
            Some(vec!["etl".to_string()])
        );
        let mut files = FilesConfig::default();
        files
            .apply_env(|k| (k == "ARNEB_FILES_USERS").then(|| "etl, ana ,".to_string()))
            .unwrap();
        assert_eq!(
            files.users,
            Some(vec!["etl".to_string(), "ana".to_string()])
        );
        assert!(FilesConfig::default()
            .apply_env(|k| (k == "ARNEB_FILES_USERS").then(|| " , ".to_string()))
            .is_err());

        assert!(FilesConfig::default().validate().is_ok());
        let err = parsed("[files]\nenabled = true\nwrites = true")
            .validate()
            .unwrap_err()
            .to_string();
        assert!(err.contains("[files] users"), "{err}");
        assert!(
            parsed("[files]\nenabled = true\nwrites = true\nusers = [\"etl\"]")
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn env_bools_share_one_spelling() {
        for t in ["1", "true", "ON", " yes "] {
            assert!(parse_env_bool("ARNEB_X", t).unwrap(), "{t}");
        }
        for f in ["0", "False", "off", "NO"] {
            assert!(!parse_env_bool("ARNEB_X", f).unwrap(), "{f}");
        }
        let err = parse_env_bool("ARNEB_X", "maybe").unwrap_err().to_string();
        assert!(err.contains("ARNEB_X") && err.contains("maybe"), "{err}");
    }

    #[test]
    fn test_app_config_with_tables() {
        let toml_str = r#"
bind_address = "0.0.0.0"
port = 5433

[[tables]]
name = "lineitem"
path = "/data/lineitem.parquet"
format = "parquet"

[[tables]]
name = "orders"
path = "/data/orders.csv"
format = "csv"
schema = [
    { name = "id", type = "int32" },
    { name = "total", type = "float64" },
]
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.server.bind_address, "0.0.0.0");
        assert_eq!(config.server.port, 5433);
        assert_eq!(config.tables.len(), 2);

        assert_eq!(config.tables[0].name, "lineitem");
        assert_eq!(config.tables[0].format, "parquet");
        assert!(config.tables[0].schema.is_none());

        assert_eq!(config.tables[1].name, "orders");
        assert_eq!(config.tables[1].format, "csv");
        let schema = config.tables[1].schema.as_ref().unwrap();
        assert_eq!(schema.len(), 2);
        assert_eq!(schema[0].name, "id");
        assert_eq!(schema[0].r#type, "int32");
    }

    #[test]
    fn flight_sql_is_opt_in_and_requires_a_dedicated_client_port() {
        let mut cfg: AppConfig = toml::from_str("port = 5432").unwrap();

        assert_eq!(cfg.flight_sql_port(true, false, false).unwrap(), None);

        cfg.flight_sql.enabled = true;
        assert!(cfg.flight_sql_port(true, false, false).is_err());

        for port in [0, 5432, 6432, cfg.cluster.rpc_port, cfg.trino.port] {
            cfg.flight_sql.port = Some(port);
            assert!(cfg.flight_sql_port(true, false, false).is_err(), "{port}");
        }

        cfg.trino.enabled = false;
        assert_eq!(
            cfg.flight_sql_port(true, false, false).unwrap(),
            Some(cfg.trino.port)
        );

        assert!(cfg.flight_sql_port(true, true, false).is_err());
        assert_eq!(
            cfg.flight_sql_port(true, true, true).unwrap(),
            Some(cfg.trino.port)
        );

        assert_eq!(cfg.flight_sql_port(false, true, false).unwrap(), None);
    }

    #[test]
    fn flight_sql_limits_have_defaults_and_bounds() {
        let mut cfg: AppConfig = toml::from_str(
            "port = 5432\n[flight_sql]\nenabled = true\nport = 32010\nmax_queries = 40",
        )
        .unwrap();
        let limits = cfg.flight_sql.limits().unwrap();
        assert_eq!(
            (limits.max_queries, limits.per_user, limits.row_bytes),
            (40, 16, 16 << 20)
        );

        cfg.flight_sql
            .apply_env(env_from(&[
                ("ARNEB_FLIGHT_SQL_MAX_QUERIES", "50"),
                ("ARNEB_FLIGHT_SQL_MAX_QUERIES_PER_USER", "5"),
                ("ARNEB_FLIGHT_SQL_MAX_ROW_BYTES", "33554432"),
            ]))
            .unwrap();
        let limits = cfg.flight_sql.limits().unwrap();
        assert_eq!(
            (limits.max_queries, limits.per_user, limits.row_bytes),
            (50, 5, 32 << 20)
        );

        for (key, bad) in [
            ("ARNEB_FLIGHT_SQL_MAX_QUERIES", "0"),
            ("ARNEB_FLIGHT_SQL_MAX_QUERIES_PER_USER", "0"),
            ("ARNEB_FLIGHT_SQL_MAX_ROW_BYTES", "1024"),
            ("ARNEB_FLIGHT_SQL_MAX_ROW_BYTES", "2147483648"),
        ] {
            let mut flight = cfg.flight_sql.clone();
            flight.apply_env(env_from(&[(key, bad)])).unwrap();
            assert!(flight.limits().is_err(), "{key}={bad}");
            assert!(flight.apply_env(env_from(&[(key, "many")])).is_err());
        }
    }

    #[test]
    fn flight_sql_env_overrides_and_service_links() {
        let mut cfg: AppConfig =
            toml::from_str("port = 5432\n[flight_sql]\nenabled = true\nport = 32010").unwrap();
        assert_eq!(
            cfg.flight_sql_port(true, false, false).unwrap(),
            Some(32010)
        );

        cfg.flight_sql
            .apply_env(env_from(&[
                ("ARNEB_FLIGHT_SQL_ENABLED", "false"),
                ("ARNEB_FLIGHT_SQL_PORT", "32011"),
            ]))
            .unwrap();
        assert!(!cfg.flight_sql.enabled);
        assert_eq!(cfg.flight_sql.port, Some(32011));

        cfg.flight_sql
            .apply_env(env_from(&[(
                "ARNEB_FLIGHT_SQL_PORT",
                "tcp://10.0.0.1:32010",
            )]))
            .unwrap();
        assert_eq!(cfg.flight_sql.port, Some(32011));

        for key in ["ARNEB_FLIGHT_SQL_ENABLED", "ARNEB_FLIGHT_SQL_PORT"] {
            assert!(cfg.flight_sql.apply_env(env_from(&[(key, "bad")])).is_err());
        }
    }

    #[test]
    fn test_trino_config_defaults_and_overrides() {
        let config: AppConfig = toml::from_str("port = 5432").unwrap();
        assert!(config.trino.enabled);
        assert_eq!(config.trino.port, 8080);

        let config: AppConfig = toml::from_str(
            r#"
port = 5432

[trino]
enabled = false
port = 18080
"#,
        )
        .unwrap();
        assert!(!config.trino.enabled);
        assert_eq!(config.trino.port, 18080);
    }

    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: std::collections::HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    /// The presence marker: only a `[tls]` section sets it, even an empty one.
    #[test]
    fn test_tls_section_presence() {
        let none: AppConfig = toml::from_str("port = 5432").unwrap();
        assert_eq!(none.tls, TlsConfig::default());
        assert!(!none.tls.present);
        let empty: AppConfig = toml::from_str("[tls]\n").unwrap();
        assert!(empty.tls.present);
        assert_eq!(empty.tls.settings, None);
    }

    /// Effective TLS for a config file body and env, through the same steps
    /// as [`AppConfig::load`].
    fn effective_tls(
        toml_text: &str,
        env: &[(&str, &str)],
    ) -> std::result::Result<Option<TlsSettings>, String> {
        let config: AppConfig = toml::from_str(toml_text).map_err(|e| e.to_string())?;
        let mut tls = config.tls;
        tls.apply_env(env_from(env)).map_err(|e| e.to_string())?;
        Ok(tls.settings)
    }

    /// Every way TLS can be configured, with its outcome. `[tls]` present
    /// with no paths is an error; no section and no path env is off.
    #[test]
    fn test_tls_case_table() {
        const BOTH: &str = "[tls] cert_path and key_path are required \
                            (or ARNEB_TLS_CERT_PATH / ARNEB_TLS_KEY_PATH)";
        const NO_KEY: &str =
            "[tls] key_path is required when cert_path is set (or ARNEB_TLS_KEY_PATH)";
        const NO_CERT: &str =
            "[tls] cert_path is required when key_path is set (or ARNEB_TLS_CERT_PATH)";
        const BAD_MODE: &str = "[tls] pgwire: ";
        let on = |c: &str, k: &str, m: PgwireTlsMode| {
            Ok(Some(TlsSettings {
                cert_path: PathBuf::from(c),
                key_path: PathBuf::from(k),
                pgwire: m,
            }))
        };
        let err = |m: &str| Err::<Option<TlsSettings>, String>(m.to_string());
        type Outcome = std::result::Result<Option<TlsSettings>, String>;
        /// (name, file, env, outcome)
        type Case<'a> = (&'a str, &'a str, Vec<(&'a str, &'a str)>, Outcome);
        let full = "[tls]\ncert_path = \"/c\"\nkey_path = \"/k\"\n";
        let cert_env = ("ARNEB_TLS_CERT_PATH", "/ec");
        let key_env = ("ARNEB_TLS_KEY_PATH", "/ek");
        use PgwireTlsMode::{Optional, Required};
        #[rustfmt::skip]
        let cases: Vec<Case> = vec![
            ("nothing", "", vec![], Ok(None)),
            ("other sections only", "port = 5432\n[web]\n", vec![], Ok(None)),
            ("env: both paths", "", vec![cert_env, key_env], on("/ec", "/ek", Required)),
            ("env: both paths + pgwire", "", vec![cert_env, key_env, ("ARNEB_TLS_PGWIRE", "optional")], on("/ec", "/ek", Optional)),
            ("env: cert only", "", vec![cert_env], err(NO_KEY)),
            ("env: key only", "", vec![key_env], err(NO_CERT)),
            ("env: pgwire only", "", vec![("ARNEB_TLS_PGWIRE", "optional")], err(BOTH)),
            ("env: bad pgwire only", "", vec![("ARNEB_TLS_PGWIRE", "prefer")], err(BAD_MODE)),
            ("file: empty [tls]", "[tls]\n", vec![], err(BOTH)),
            ("file: [tls] pgwire only", "[tls]\npgwire = \"optional\"\n", vec![], err(BOTH)),
            ("file: cert only", "[tls]\ncert_path = \"/c\"\n", vec![], err(NO_KEY)),
            ("file: key only", "[tls]\nkey_path = \"/k\"\n", vec![], err(NO_CERT)),
            ("file: both paths", full, vec![], on("/c", "/k", Required)),
            ("file: both paths + optional", "[tls]\ncert_path = \"/c\"\nkey_path = \"/k\"\npgwire = \"optional\"\n", vec![], on("/c", "/k", Optional)),
            ("file: bad pgwire", "[tls]\ncert_path = \"/c\"\nkey_path = \"/k\"\npgwire = \"prefer\"\n", vec![], err(BAD_MODE)),
            ("file: empty [tls] + bad pgwire", "[tls]\npgwire = \"prefer\"\n", vec![], err(BAD_MODE)),
            ("both: empty [tls] + env paths", "[tls]\n", vec![cert_env, key_env], on("/ec", "/ek", Required)),
            ("both: file cert + env key", "[tls]\ncert_path = \"/c\"\n", vec![key_env], on("/c", "/ek", Required)),
            ("both: env overrides file", full, vec![cert_env, ("ARNEB_TLS_PGWIRE", "optional")], on("/ec", "/k", Optional)),
            ("both: env pgwire wins over bad file", "[tls]\ncert_path = \"/c\"\nkey_path = \"/k\"\npgwire = \"prefer\"\n", vec![("ARNEB_TLS_PGWIRE", "required")], on("/c", "/k", Required)),
            ("both: bad env pgwire over good file", full, vec![("ARNEB_TLS_PGWIRE", "prefer")], err(BAD_MODE)),
            ("file: unknown key", "[tls]\ncert = \"/c\"\n", vec![], err("unknown field `cert`")),
        ];
        for (name, file, env, want) in cases {
            let got = effective_tls(file, &env);
            match (&got, &want) {
                (Err(g), Err(w)) => assert!(
                    g.contains(w.as_str()),
                    "{name}: got error {g:?}, want {w:?}"
                ),
                _ => assert_eq!(got, want, "{name}"),
            }
        }
    }

    #[test]
    fn test_trino_password_auth_fails_closed_without_tls() {
        let err = check_trino_transport(true, true, false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("[tls]") && err.contains("--no-trino"), "{err}");
        check_trino_transport(true, true, true).unwrap();
        check_trino_transport(false, true, false).unwrap();
        check_trino_transport(true, false, false).unwrap();
    }

    #[test]
    fn test_cluster_tls_without_secret_fails_closed_off_loopback() {
        let err = check_cluster_transport(false, true, "0.0.0.0")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("[cluster] secret") && err.contains("0.0.0.0"),
            "{err}"
        );
        check_cluster_transport(true, true, "0.0.0.0").unwrap();
        check_cluster_transport(false, true, "127.0.0.1").unwrap();
        check_cluster_transport(false, true, "localhost").unwrap();
        check_cluster_transport(false, false, "0.0.0.0").unwrap();
    }

    #[test]
    fn test_resolve_web_bind() {
        assert_eq!(
            resolve_web_bind(AuthType::None, "0.0.0.0", None).unwrap(),
            ("0.0.0.0".to_owned(), WEB_BIND_DEFAULT)
        );
        assert_eq!(
            resolve_web_bind(AuthType::Password, "0.0.0.0", None).unwrap(),
            ("127.0.0.1".to_owned(), WEB_BIND_LOOPBACK)
        );
        for auth in [AuthType::None, AuthType::Password] {
            assert_eq!(
                resolve_web_bind(auth, "127.0.0.1", Some("0.0.0.0")).unwrap(),
                ("0.0.0.0".to_owned(), WEB_BIND_EXPLICIT)
            );
        }
        assert!(resolve_web_bind(AuthType::Password, "0.0.0.0", Some("not an ip")).is_err());
        assert!(is_loopback_host("127.0.0.1") && is_loopback_host("::1"));
        assert!(!is_loopback_host("0.0.0.0"));
    }

    #[test]
    fn test_web_bind_env_overrides_file() {
        let config: AppConfig = toml::from_str("[web]\nbind_address = \"10.0.0.5\"\n").unwrap();
        let mut web = config.web;
        assert_eq!(web.bind_address.as_deref(), Some("10.0.0.5"));
        web.apply_env_overrides(env_from(&[("ARNEB_WEB_BIND_ADDRESS", "0.0.0.0")]))
            .unwrap();
        assert_eq!(web.bind_address.as_deref(), Some("0.0.0.0"));
        assert!(toml::from_str::<AppConfig>("[web]\nport = 1\n").is_err());
    }

    #[test]
    fn test_cluster_secret_from_env_and_validation() {
        let config: AppConfig = toml::from_str("[cluster]\nrole = \"worker\"\n").unwrap();
        let sec = config
            .cluster
            .security(env_from(&[("ARNEB_CLUSTER_SECRET", &"k".repeat(40))]))
            .unwrap();
        assert!(sec.secret.is_some() && sec.tls.is_none());

        let short: AppConfig = toml::from_str("[cluster]\nsecret = \"tooshort\"\n").unwrap();
        let err = short
            .cluster
            .security(env_from(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("32"), "{err}");
        assert!(!format!("{:?}", short.cluster).contains("tooshort"));

        let none: AppConfig = toml::from_str("port = 5432").unwrap();
        let sec = none.cluster.security(env_from(&[])).unwrap();
        assert!(sec.secret.is_none() && sec.tls.is_none());
    }

    #[test]
    fn test_cluster_tls_requires_all_paths() {
        let config: AppConfig =
            toml::from_str("[cluster.tls]\ncert_path = \"/nope.crt\"\n").unwrap();
        let err = config
            .cluster
            .security(env_from(&[]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("key_path") && err.contains("ca_path"), "{err}");
        assert!(toml::from_str::<AppConfig>("[cluster.tls]\ncert = \"/x\"\n").is_err());
    }

    /// `[admission]` with env overrides applied the way `load` does.
    fn admission(toml_text: &str, env: &[(&str, &str)]) -> Result<AdmissionConfig> {
        let mut c = toml::from_str::<AppConfig>(toml_text)?.admission;
        c.apply_env(env_from(env))?;
        Ok(c)
    }

    /// `[agent_api]` with env overrides applied the way `load` does.
    fn agent_api(toml_text: &str, env: &[(&str, &str)]) -> Result<AgentApiConfig> {
        let mut c = toml::from_str::<AppConfig>(toml_text)?.agent_api;
        c.apply_env(env_from(env))?;
        Ok(c)
    }

    #[test]
    fn agent_api_defaults_match_documented_values() {
        let c = agent_api("port = 5432", &[]).unwrap();
        assert_eq!(
            toml::from_str::<AppConfig>("port = 5432")
                .unwrap()
                .agent_api
                .limits(),
            arneb_protocol::agent::AgentLimits::default()
        );
        assert_eq!(c.limits().max_rows, 10_000);
        assert_eq!(c.limits().max_wait, std::time::Duration::from_secs(10));
    }

    #[test]
    fn agent_api_guardrails_from_file_and_env() {
        let c = agent_api("port = 5432", &[]).unwrap();
        assert_eq!((c.max_scan_bytes, c.read_only), (0, false));
        assert_eq!(c.limits().max_scan_bytes, None);
        let file = "[agent_api]\nmax_scan_bytes = 1000000\nread_only = true\n";
        let c = agent_api(file, &[]).unwrap();
        assert_eq!(c.limits().max_scan_bytes, Some(1_000_000));
        assert!(c.limits().read_only);
        let c = agent_api(
            file,
            &[
                ("ARNEB_AGENT_MAX_SCAN_BYTES", "0"),
                ("ARNEB_AGENT_READ_ONLY", "false"),
            ],
        )
        .unwrap();
        assert_eq!(c.limits().max_scan_bytes, None);
        assert!(!c.limits().read_only);
        use arneb_protocol::agent::AuditStatements as Audit;
        assert_eq!(c.limits().audit_statements, Audit::Off);
        let audited = "[agent_api]\naudit_statements = \"writes\"\n";
        let c = agent_api(audited, &[]).unwrap();
        assert_eq!(c.limits().audit_statements, Audit::Writes);
        let var = "ARNEB_AGENT_AUDIT_STATEMENTS";
        let c = agent_api(audited, &[(var, "all")]).unwrap();
        assert_eq!(c.limits().audit_statements, Audit::All);
        let err = agent_api(audited, &[(var, "some")]).unwrap_err();
        assert!(err.to_string().contains(var), "{err}");
        let bad = toml::from_str::<AppConfig>("[agent_api]\naudit_statements = \"x\"\n");
        assert!(bad.unwrap_err().to_string().contains("off, writes, all"));
        let err = agent_api(file, &[("ARNEB_AGENT_READ_ONLY", "maybe")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_AGENT_READ_ONLY"), "{err}");
        let err = agent_api(file, &[("ARNEB_AGENT_MAX_SCAN_BYTES", "-1")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_AGENT_MAX_SCAN_BYTES"), "{err}");
    }

    #[test]
    fn agent_api_env_overrides_file() {
        let file = "[agent_api]\nmax_rows = 500\ndefault_max_rows = 100\n";
        assert_eq!(agent_api(file, &[]).unwrap().max_rows, 500);
        let c = agent_api(file, &[("ARNEB_AGENT_MAX_ROWS", "700")]).unwrap();
        assert_eq!(c.max_rows, 700);
    }

    #[test]
    fn agent_api_rejects_default_above_max() {
        let err = agent_api(
            "[agent_api]\ndefault_max_rows = 2000\nmax_rows = 1000\n",
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("default_max_rows"), "{err}");
    }

    #[test]
    fn agent_api_retained_byte_limits_from_file_and_env() {
        let c = agent_api("port = 5432", &[]).unwrap();
        assert_eq!(
            (
                c.max_retained_bytes,
                c.max_user_retained_bytes,
                c.max_total_retained_bytes
            ),
            (64 << 20, 256 << 20, 1 << 30)
        );
        let file = "[agent_api]\nmax_retained_bytes = 1000\n\
                    max_user_retained_bytes = 2000\nmax_total_retained_bytes = 5000\n";
        let c = agent_api(
            file,
            &[
                ("ARNEB_AGENT_MAX_USER_RETAINED_BYTES", "3000"),
                ("ARNEB_AGENT_MAX_TOTAL_RETAINED_BYTES", "9000"),
            ],
        )
        .unwrap();
        assert_eq!(
            (
                c.max_retained_bytes,
                c.max_user_retained_bytes,
                c.max_total_retained_bytes
            ),
            (1000, 3000, 9000)
        );
        // A per-statement cap above the share raises the share to it.
        let c = agent_api(file, &[("ARNEB_AGENT_MAX_RETAINED_BYTES", "2500")]).unwrap();
        assert_eq!(
            (c.max_user_retained_bytes, c.user_share_raised_from),
            (2500, Some(2000))
        );
        let c = agent_api(
            "port = 5432",
            &[
                ("ARNEB_AGENT_MAX_RETAINED_BYTES", "536870912"),
                ("ARNEB_AGENT_MAX_TOTAL_RETAINED_BYTES", "2147483648"),
            ],
        )
        .unwrap();
        assert_eq!(c.max_user_retained_bytes, 536870912);
        // ... but never past the total, and the error names the setting the
        // operator raised, not the share raised to follow it.
        let err = agent_api(file, &[("ARNEB_AGENT_MAX_RETAINED_BYTES", "6000")])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(
                "max_retained_bytes (6000) must not exceed max_total_retained_bytes (5000)"
            ),
            "{err}"
        );
        assert!(!err.contains("max_user_retained_bytes"), "{err}");
        let err = agent_api(file, &[("ARNEB_AGENT_MAX_USER_RETAINED_BYTES", "6000")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("max_total_retained_bytes"), "{err}");
        let err = agent_api(
            "[agent_api]\nmax_wait_ms = 10000\nidle_timeout_secs = 5\n",
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("idle_timeout_secs") && err.contains("max_wait_ms"),
            "{err}"
        );
        // Valid before the stricter rule and valid again now.
        agent_api(
            "[agent_api]\nmax_wait_ms = 10000\nidle_timeout_secs = 15\n",
            &[],
        )
        .unwrap();
    }

    #[test]
    fn agent_api_rejects_unparsable_env() {
        let err = agent_api("port = 5432", &[("ARNEB_AGENT_MAX_WAIT_MS", "abc")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_AGENT_MAX_WAIT_MS"), "{err}");
    }

    /// `[mcp]` with env overrides applied the way `load` does.
    fn mcp(toml_text: &str, env: &[(&str, &str)]) -> Result<McpConfig> {
        let config = toml::from_str::<AppConfig>(toml_text)?;
        let mut c = config.mcp;
        c.apply_env(env_from(env))?;
        c.validate(config.agent_api.max_page_bytes)
            .map_err(|e| anyhow::anyhow!(e))?;
        Ok(c)
    }

    fn oauth(toml_text: &str, env: &[(&str, &str)]) -> Result<OAuthConfig> {
        let mut c = toml::from_str::<AppConfig>(toml_text)?.oauth;
        c.apply_env(env_from(env))?;
        c.validate().map_err(|e| anyhow::anyhow!(e))?;
        Ok(c)
    }

    fn oauth_ok() -> OAuthConfig {
        OAuthConfig {
            issuer: Some("https://idp.example/realms/arneb".into()),
            resource: Some("https://db.example/mcp".into()),
            ..OAuthConfig::default()
        }
    }

    #[test]
    fn oauth_defaults_are_off() {
        let c = OAuthConfig::default();
        assert!(!c.enabled());
        assert_eq!(c.user_claim, "sub");
        assert_eq!(
            (
                c.leeway_secs,
                c.jwks_cache_secs,
                c.jwks_min_refresh_secs,
                c.jwks_max_stale_secs
            ),
            (60, 3600, 30, 86400)
        );
        assert!(!c.require_access_token_typ);
        assert!(!c.allow_missing_email_verified);
        assert_eq!(oauth("port = 5432", &[]).unwrap(), c);
    }

    #[test]
    fn oauth_env_overrides_file() {
        let file = "[oauth]\nissuer = \"https://a\"\nresource = \"https://a/mcp\"\n";
        let c = oauth(
            file,
            &[
                ("ARNEB_OAUTH_ISSUER", "https://b"),
                ("ARNEB_OAUTH_REQUIRED_SCOPES", " arneb , ,mcp"),
            ],
        )
        .unwrap();
        assert_eq!(c.issuer.as_deref(), Some("https://b"));
        assert_eq!(c.required_scopes, ["arneb", "mcp"]);
        let err = oauth(file, &[("ARNEB_OAUTH_LEEWAY_SECS", "x")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_OAUTH_LEEWAY_SECS"), "{err}");
        // An empty value counts as unset.
        let c = oauth(file, &[("ARNEB_OAUTH_ISSUER", "")]).unwrap();
        assert_eq!(c.issuer.as_deref(), Some("https://a"));
        let c = oauth(
            file,
            &[
                ("ARNEB_OAUTH_JWKS_MAX_STALE_SECS", "7200"),
                ("ARNEB_OAUTH_REQUIRE_ACCESS_TOKEN_TYP", "true"),
            ],
        )
        .unwrap();
        assert_eq!(c.jwks_max_stale_secs, 7200);
        assert!(c.require_access_token_typ);
        let err = oauth(file, &[("ARNEB_OAUTH_REQUIRE_ACCESS_TOKEN_TYP", "maybe")])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("ARNEB_OAUTH_REQUIRE_ACCESS_TOKEN_TYP"),
            "{err}"
        );
        let c = oauth(file, &[("ARNEB_OAUTH_ALLOW_MISSING_EMAIL_VERIFIED", "on")]).unwrap();
        assert!(c.allow_missing_email_verified);
        let c = oauth(
            "[oauth]\nissuer = \"https://a\"\nresource = \"https://a/mcp\"\n\
             allow_missing_email_verified = true\n",
            &[("ARNEB_OAUTH_ALLOW_MISSING_EMAIL_VERIFIED", "false")],
        )
        .unwrap();
        assert!(!c.allow_missing_email_verified);
    }

    #[test]
    fn oauth_required_scopes_must_be_scope_tokens() {
        for bad in ["a b", "a\"b", "a\\b", "caf\u{e9}", ""] {
            let c = OAuthConfig {
                required_scopes: vec![bad.into()],
                ..oauth_ok()
            };
            let err = c.validate().unwrap_err();
            assert!(err.contains("required_scopes"), "{bad:?}: {err}");
        }
        let c = OAuthConfig {
            required_scopes: vec!["arneb:query".into(), "api://x/.default".into()],
            ..oauth_ok()
        };
        c.validate().unwrap();
    }

    #[test]
    fn oauth_validate() {
        let cases: Vec<(OAuthConfig, Option<&str>)> = vec![
            (oauth_ok(), None),
            (
                OAuthConfig {
                    resource: None,
                    ..oauth_ok()
                },
                Some("resource"),
            ),
            (
                OAuthConfig {
                    resource: Some("https://db.example/other".into()),
                    ..oauth_ok()
                },
                Some("/mcp"),
            ),
            (
                OAuthConfig {
                    issuer: Some("http://idp.example".into()),
                    ..oauth_ok()
                },
                Some("https"),
            ),
            (
                OAuthConfig {
                    issuer: Some("http://127.0.0.1:8180/realms/arneb".into()),
                    resource: Some("http://localhost/mcp".into()),
                    ..oauth_ok()
                },
                None,
            ),
            (
                OAuthConfig {
                    resource: Some("https://db.example/mcp?q=1".into()),
                    ..oauth_ok()
                },
                Some("query"),
            ),
            (
                OAuthConfig {
                    resource: Some("https://db.example/mcp#f".into()),
                    ..oauth_ok()
                },
                Some("fragment"),
            ),
            (
                OAuthConfig {
                    user_claim: String::new(),
                    ..oauth_ok()
                },
                Some("user_claim"),
            ),
            (
                OAuthConfig {
                    leeway_secs: 300,
                    ..oauth_ok()
                },
                None,
            ),
            (
                OAuthConfig {
                    leeway_secs: 301,
                    ..oauth_ok()
                },
                Some("leeway_secs"),
            ),
            (
                OAuthConfig {
                    jwks_cache_secs: 59,
                    jwks_min_refresh_secs: 30,
                    ..oauth_ok()
                },
                Some("jwks_cache_secs"),
            ),
            (
                OAuthConfig {
                    jwks_min_refresh_secs: 0,
                    ..oauth_ok()
                },
                Some("jwks_min_refresh_secs"),
            ),
            (
                OAuthConfig {
                    jwks_min_refresh_secs: 3601,
                    ..oauth_ok()
                },
                Some("jwks_min_refresh_secs"),
            ),
            (
                OAuthConfig {
                    jwks_uri: Some("http://idp.example/certs".into()),
                    ..oauth_ok()
                },
                Some("https"),
            ),
            (
                OAuthConfig {
                    jwks_uri: Some("http://localhost:8180/certs".into()),
                    ..oauth_ok()
                },
                None,
            ),
            (
                OAuthConfig {
                    jwks_max_stale_secs: 3599,
                    ..oauth_ok()
                },
                Some("jwks_max_stale_secs"),
            ),
            (
                OAuthConfig {
                    jwks_max_stale_secs: 3600,
                    ..oauth_ok()
                },
                None,
            ),
            // Client-id mode: ID tokens for the client share the aud, so a
            // required scope must tell them apart.
            (
                OAuthConfig {
                    audience: Some("arneb-client".into()),
                    ..oauth_ok()
                },
                Some("required_scopes"),
            ),
            (
                OAuthConfig {
                    audience: Some("arneb-client".into()),
                    required_scopes: vec!["arneb".into()],
                    ..oauth_ok()
                },
                None,
            ),
            (
                OAuthConfig {
                    audience: Some("https://db.example/mcp".into()),
                    ..oauth_ok()
                },
                None,
            ),
            // A GUID (Entra application id) is a client id too.
            (
                OAuthConfig {
                    audience: Some("6f1c2a3b-0000-4000-8000-123456789abc".into()),
                    ..oauth_ok()
                },
                Some("may be a client id"),
            ),
        ];
        // Only the resource URL itself (up to normalization and a trailing
        // slash) is exempt.
        for audience in [
            "https://db.example/mcp",
            "https://db.example/mcp/",
            "HTTPS://DB.example:443/mcp",
        ] {
            let c = OAuthConfig {
                audience: Some(audience.into()),
                ..oauth_ok()
            };
            assert_eq!(c.validate(), Ok(()), "{audience}");
        }
        // Everything else can be a client id: colon-bearing ids that parse
        // as URLs, URL client ids (an MCP client-metadata document, a
        // Keycloak URL client), another URL on the resource's host, an
        // Entra application id URI, an Auth0 API identifier, a URN.
        for audience in [
            "arneb:mcp",
            "mcp-client:prod",
            "localhost:8080",
            "https://app.example/client.json",
            "https://db.example/other",
            "https://db.example",
            "api://6f1c2a3b-0000-4000-8000-123456789abc",
            "https://api.corp.example",
            "urn:arneb:mcp",
        ] {
            let mut c = OAuthConfig {
                audience: Some(audience.into()),
                ..oauth_ok()
            };
            let err = c.validate().unwrap_err();
            assert!(err.contains("required_scopes"), "{audience}: {err}");
            c.required_scopes = vec!["arneb".into()];
            assert_eq!(c.validate(), Ok(()), "{audience} with a scope");
        }
        for (cfg, expect) in cases {
            match (cfg.validate(), expect) {
                (Ok(()), None) => {}
                (Err(e), Some(needle)) => assert!(e.contains(needle), "{e} lacks {needle}"),
                (got, want) => panic!("{cfg:?}: got {got:?}, wanted {want:?}"),
            }
        }
    }

    #[test]
    fn effective_audience_defaults_to_resource() {
        let mut c = oauth_ok();
        assert_eq!(c.effective_audience(), Some("https://db.example/mcp"));
        c.audience = Some("arneb-client".into());
        assert_eq!(c.effective_audience(), Some("arneb-client"));
        assert_eq!(OAuthConfig::default().effective_audience(), None);
    }

    #[test]
    fn oauth_requires_password_auth_and_mcp() {
        let c = oauth_ok();
        let err = c.check_deployment(AuthType::None, true).unwrap_err();
        assert!(
            err.contains("[oauth] requires [auth] type = \"password\""),
            "{err}"
        );
        let err = c.check_deployment(AuthType::Password, false).unwrap_err();
        assert!(err.contains("[oauth] requires [mcp] enabled"), "{err}");
        assert!(c.check_deployment(AuthType::Password, true).is_ok());
        // OAuth off: no requirements.
        let off = OAuthConfig::default();
        assert!(off.check_deployment(AuthType::None, false).is_ok());
    }

    #[test]
    fn mcp_defaults() {
        let c = mcp("port = 5432", &[]).unwrap();
        assert_eq!(
            c,
            McpConfig {
                enabled: true,
                allowed_hosts: None,
                allowed_origins: None,
                default_page_bytes: 32768
            }
        );
        let c = mcp("[mcp]\nenabled = false\nallowed_hosts = [\"a\"]\n", &[]).unwrap();
        assert!(!c.enabled);
        assert_eq!(c.allowed_hosts, Some(vec!["a".to_owned()]));
    }

    #[test]
    fn mcp_env_overrides_file() {
        let file = "[mcp]\nenabled = true\nallowed_hosts = [\"file.example\"]\ndefault_page_bytes = 1000\n";
        let c = mcp(
            file,
            &[
                ("ARNEB_MCP_ENABLED", "false"),
                ("ARNEB_MCP_ALLOWED_HOSTS", "a.example, b.example:8443"),
                ("ARNEB_MCP_DEFAULT_PAGE_BYTES", "4096"),
            ],
        )
        .unwrap();
        assert!(!c.enabled);
        assert_eq!(
            c.allowed_hosts,
            Some(vec!["a.example".to_owned(), "b.example:8443".to_owned()])
        );
        assert_eq!(c.default_page_bytes, 4096);
        let c = mcp(file, &[("ARNEB_MCP_ALLOWED_HOSTS", "*")]).unwrap();
        assert_eq!(c.allowed_hosts, Some(vec!["*".to_owned()]));
        assert!(mcp(file, &[("ARNEB_MCP_ENABLED", "maybe")]).is_err());
    }

    #[test]
    fn mcp_refuses_empty_host_lists_and_treats_empty_env_as_unset() {
        let err = mcp("[mcp]\nallowed_hosts = []\n", &[])
            .unwrap_err()
            .to_string();
        assert!(err.contains("allowed_hosts is empty"), "{err}");
        let err = mcp("port = 5432", &[("ARNEB_MCP_ALLOWED_HOSTS", " , ")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_MCP_ALLOWED_HOSTS"), "{err}");
        // Empty env = unset: the file value (or default) stays.
        let file = "[mcp]\nallowed_hosts = [\"file.example\"]\n";
        let c = mcp(file, &[("ARNEB_MCP_ALLOWED_HOSTS", "")]).unwrap();
        assert_eq!(c.allowed_hosts, Some(vec!["file.example".to_owned()]));
        let c = mcp("port = 5432", &[("ARNEB_MCP_ALLOWED_HOSTS", "  ")]).unwrap();
        assert_eq!(c.allowed_hosts, None);
    }

    #[test]
    fn mcp_host_lists_drop_blank_entries() {
        let c = mcp("[mcp]\nallowed_hosts = [\"\", \" a.example \"]\n", &[]).unwrap();
        assert_eq!(c.allowed_hosts, Some(vec!["a.example".to_owned()]));
        let err = mcp("[mcp]\nallowed_hosts = [\" \"]\n", &[])
            .unwrap_err()
            .to_string();
        assert!(err.contains("allowed_hosts is empty"), "{err}");
    }

    #[test]
    fn mcp_allowed_origins_file_env_and_validation() {
        assert_eq!(mcp("port = 5432", &[]).unwrap().allowed_origins, None);
        let file = "[mcp]\nallowed_origins = [\"https://app.example:443\", \"null\", \"\"]\n";
        let c = mcp(file, &[]).unwrap();
        assert_eq!(
            c.allowed_origins,
            Some(vec![
                "https://app.example:443".to_owned(),
                "null".to_owned()
            ])
        );
        let c = mcp(
            file,
            &[(
                "ARNEB_MCP_ALLOWED_ORIGINS",
                "https://a.example, http://localhost:*",
            )],
        )
        .unwrap();
        assert_eq!(
            c.allowed_origins,
            Some(vec![
                "https://a.example".to_owned(),
                "http://localhost:*".to_owned()
            ])
        );
        // Empty env = unset.
        let c = mcp(file, &[("ARNEB_MCP_ALLOWED_ORIGINS", " ")]).unwrap();
        assert_eq!(c.allowed_origins.unwrap().len(), 2);
        let err = mcp("port = 5432", &[("ARNEB_MCP_ALLOWED_ORIGINS", " , ")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_MCP_ALLOWED_ORIGINS"), "{err}");
        for bad in ["[]", "[\" \"]"] {
            let err = mcp(&format!("[mcp]\nallowed_origins = {bad}\n"), &[])
                .unwrap_err()
                .to_string();
            assert!(err.contains("allowed_origins is empty"), "{bad}: {err}");
        }
        let err = mcp("[mcp]\nallowed_origins = [\"app.example\"]\n", &[])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("app.example") && err.contains("scheme"),
            "{err}"
        );
        let err = mcp(
            "port = 5432",
            &[("ARNEB_MCP_ALLOWED_ORIGINS", "app.example")],
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("scheme"), "{err}");
    }

    #[test]
    fn mcp_validation_and_unknown_keys() {
        let err = mcp("[mcp]\ndefault_page_bytes = 0\n", &[])
            .unwrap_err()
            .to_string();
        assert!(err.contains("default_page_bytes"), "{err}");
        let err = mcp(
            "[agent_api]\nmax_page_bytes = 100000\ndefault_page_bytes = 1000\n[mcp]\ndefault_page_bytes = 200000\n",
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("max_page_bytes"), "{err}");
        assert!(toml::from_str::<AppConfig>("[mcp]\nbogus = 1\n").is_err());
    }

    #[test]
    fn test_admission_defaults_file_and_env() {
        let none = admission("port = 5432", &[]).unwrap();
        assert_eq!(none, AdmissionConfig::default());
        assert_eq!(
            (none.max_running_queries, none.max_queued_queries),
            (8, 256)
        );
        assert_eq!(none.statement_timeout, None);

        let file = "[admission]\nmax_running_queries = 2\nmax_queued_queries = 5\nstatement_timeout = \"30s\"\n";
        let s = admission(file, &[]).unwrap();
        assert_eq!(s.max_running_queries, 2);
        assert_eq!(s.max_queued_queries, 5);
        assert_eq!(
            s.statement_timeout,
            Some(std::time::Duration::from_secs(30))
        );

        let s = admission(
            file,
            &[
                ("ARNEB_MAX_RUNNING_QUERIES", "0"),
                ("ARNEB_STATEMENT_TIMEOUT", "2min"),
            ],
        )
        .unwrap();
        assert_eq!(s.max_running_queries, 0);
        assert_eq!(s.max_queued_queries, 5);
        assert_eq!(
            s.statement_timeout,
            Some(std::time::Duration::from_secs(120))
        );

        let ms = admission("[admission]\nstatement_timeout = 1500\n", &[]).unwrap();
        assert_eq!(
            ms.statement_timeout,
            Some(std::time::Duration::from_millis(1500))
        );
        // Only the named knob moves; the others keep their defaults.
        assert_eq!(ms.max_running_queries, 8);
    }

    #[test]
    fn stored_admission_wins_and_reports_divergence() {
        let config = admission(
            "[admission]\nmax_running_queries = 8\nmax_queued_queries = 256\n",
            &[],
        )
        .unwrap();
        let stored = arneb_state::AdmissionLimits {
            max_running_queries: 4,
            max_queued_queries: 256,
        };
        let r = resolve_admission_limits(&config, Some(stored));
        assert_eq!(r.limits, stored);
        assert_eq!(r.source, "state");
        assert_eq!(r.diverging, vec![("max_running_queries", 8, 4)]);

        let r = resolve_admission_limits(&config, None);
        assert_eq!(
            r.limits,
            arneb_state::AdmissionLimits {
                max_running_queries: 8,
                max_queued_queries: 256,
            }
        );
        assert_eq!(r.source, "config");
        assert!(r.diverging.is_empty());
    }

    #[test]
    fn test_observability_defaults_file_and_env() {
        let load = |toml_text: &str, env: &[(&str, &str)]| {
            let mut c = toml::from_str::<AppConfig>(toml_text)
                .unwrap()
                .observability;
            let env: Vec<(String, String)> = env
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            c.apply_env(|k| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()))
                .map(|()| c)
        };
        let none = load("port = 5432", &[]).unwrap();
        assert_eq!(
            slow_query_threshold_from_ms(none.slow_query_threshold_ms),
            Some(std::time::Duration::from_secs(10))
        );
        let file = "[observability]\nslow_query_threshold_ms = 2500\n";
        assert_eq!(load(file, &[]).unwrap().slow_query_threshold_ms, 2500);
        let off = load(file, &[("ARNEB_SLOW_QUERY_THRESHOLD_MS", "0")]).unwrap();
        assert_eq!(
            slow_query_threshold_from_ms(off.slow_query_threshold_ms),
            None
        );
        let err = load(file, &[("ARNEB_SLOW_QUERY_THRESHOLD_MS", "soon")]).unwrap_err();
        assert!(
            err.to_string().contains("ARNEB_SLOW_QUERY_THRESHOLD_MS"),
            "{err}"
        );

        assert_eq!(none.query_history_size, 100);
        let history = "[observability]\nquery_history_size = 500\n";
        assert_eq!(load(history, &[]).unwrap().query_history_size, 500);
        let env = load(history, &[("ARNEB_QUERY_HISTORY_SIZE", "7")]).unwrap();
        assert_eq!(env.query_history_size, 7);
        for zero in [
            load("[observability]\nquery_history_size = 0\n", &[]),
            load(history, &[("ARNEB_QUERY_HISTORY_SIZE", "0")]),
        ] {
            assert!(zero.unwrap_err().to_string().contains("must be positive"));
        }
    }

    /// #150 review: a bad file `statement_timeout` is not rejected at parse
    /// time, so a valid `ARNEB_STATEMENT_TIMEOUT` still overrides it.
    #[test]
    fn test_admission_env_overrides_bad_file_timeout() {
        let bad_file = "[admission]\nstatement_timeout = \"soon\"\n";
        assert!(toml::from_str::<AppConfig>(bad_file).is_ok());
        let s = admission(bad_file, &[("ARNEB_STATEMENT_TIMEOUT", "45s")]).unwrap();
        assert_eq!(
            s.statement_timeout,
            Some(std::time::Duration::from_secs(45))
        );
        let off = admission(bad_file, &[("ARNEB_STATEMENT_TIMEOUT", "0")]).unwrap();
        assert_eq!(off.statement_timeout, None);
        assert!(admission(bad_file, &[]).is_err());
    }

    #[test]
    fn test_admission_validation() {
        assert!(admission("port = 5432", &[("ARNEB_MAX_RUNNING_QUERIES", "-1")]).is_err());
        assert!(admission("port = 5432", &[("ARNEB_STATEMENT_TIMEOUT", "soon")]).is_err());
        let err = admission("[admission]\nstatement_timeout = \"soon\"\n", &[])
            .unwrap_err()
            .to_string();
        assert!(err.contains("[admission] statement_timeout"), "{err}");
        let err = admission(
            "[admission]\nstatement_timeout = \"30s\"\n",
            &[("ARNEB_STATEMENT_TIMEOUT", "soon")],
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("ARNEB_STATEMENT_TIMEOUT"), "{err}");
        assert!(toml::from_str::<AppConfig>("[admission]\nmax_running = 1\n").is_err());
    }

    #[test]
    fn test_app_config_no_tables() {
        let toml_str = r#"
bind_address = "127.0.0.1"
port = 5432
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.server.port, 5432);
        assert!(config.tables.is_empty());
    }

    #[test]
    fn test_app_config_with_storage() {
        let toml_str = r#"
bind_address = "0.0.0.0"
port = 5432

[storage.s3]
region = "us-east-1"
endpoint = "http://localhost:9000"
allow_http = true

[storage.gcs]
service_account_path = "/path/to/sa.json"

[[tables]]
name = "remote"
path = "s3://my-bucket/data/events.parquet"
format = "parquet"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let s3 = config.storage.s3.unwrap();
        assert_eq!(s3.region.as_deref(), Some("us-east-1"));
        assert_eq!(s3.endpoint.as_deref(), Some("http://localhost:9000"));
        assert!(s3.allow_http);

        let gcs = config.storage.gcs.unwrap();
        assert_eq!(
            gcs.service_account_path.as_deref(),
            Some("/path/to/sa.json")
        );

        assert!(config.storage.azure.is_none());

        assert_eq!(config.tables[0].path, "s3://my-bucket/data/events.parquet");
    }

    #[test]
    fn test_app_config_with_hive_catalog() {
        let toml_str = r#"
bind_address = "0.0.0.0"
port = 5432

[[catalogs]]
name = "datalake"
type = "hive"
metastore_uri = "hms.internal:9083"
default_schema = "analytics"

[catalogs.storage]
[catalogs.storage.s3]
region = "us-west-2"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.catalogs.len(), 1);
        let cat = &config.catalogs[0];
        assert_eq!(cat.name, "datalake");
        assert_eq!(cat.catalog_type, "hive");
        assert_eq!(cat.metastore_uri.as_deref(), Some("hms.internal:9083"));
        assert_eq!(cat.effective_default_schema(), "analytics");
        let s3 = cat.storage.as_ref().unwrap().s3.as_ref().unwrap();
        assert_eq!(s3.region.as_deref(), Some("us-west-2"));
    }

    #[test]
    fn test_app_config_with_postgresql_catalog() {
        let toml_str = r#"
[[catalogs]]
name = "pg-prod"
type = "postgresql"
connection_url = "postgresql://db.internal:5432/sales"
user = "arneb"
password = "file-secret"
max_splits = 4
domain_compaction_threshold = 250

[[catalogs]]
name = "lake"
type = "hive"
metastore_uri = "127.0.0.1:9083"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let mut pg = config.catalogs[0].clone();
        assert_eq!(pg.catalog_type, "postgresql");
        assert_eq!(pg.password_env_var(), "ARNEB_CATALOG_PG_PROD_PASSWORD");
        assert!(!format!("{pg:?}").contains("file-secret"));

        let expected_pushdown = true;
        let c = pg.postgres_config().unwrap();
        assert_eq!(c.password.as_deref(), Some("file-secret"));
        assert_eq!(c.max_splits, 4);
        assert_eq!(c.aggregation_pushdown_enabled, expected_pushdown);
        assert_eq!(c.topn_pushdown_enabled, expected_pushdown);
        assert_eq!(c.join_pushdown_enabled, expected_pushdown);
        assert_eq!(c.domain_compaction_threshold, 250);
        assert_eq!(c.max_connections, arneb_postgresql::DEFAULT_MAX_CONNECTIONS);
        assert_eq!(c.split_min_rows, arneb_postgresql::DEFAULT_SPLIT_MIN_ROWS);
        assert_eq!(pg.effective_default_schema(), "public");
        assert_eq!(config.catalogs[1].effective_default_schema(), "default");

        pg.apply_env(env_from(&[(
            "ARNEB_CATALOG_PG_PROD_PASSWORD",
            "env-secret",
        )]));
        assert_eq!(
            pg.postgres_config().unwrap().password.as_deref(),
            Some("env-secret")
        );
        // Hive entries ignore the postgresql fields.
        assert!(config.catalogs[1].connection_url.is_none());
    }

    #[test]
    fn test_app_config_with_clickhouse_catalog() {
        let catalog = |extra: &str| -> CatalogConfig {
            toml::from_str(&format!(
                "name = \"ch\"\ntype = \"clickhouse\"\n\
                 connection_url = \"https://db.internal:8443\"\n{extra}"
            ))
            .unwrap()
        };
        let mut c = catalog("user = \"arneb\"\nmax_connections = 3\nconnect_timeout_secs = 4\n");
        c.apply_env(|var| (var == "ARNEB_CATALOG_CH_PASSWORD").then(|| "hunter2".into()));
        let ch = c.clickhouse_config().unwrap();
        assert_eq!(ch.user.as_deref(), Some("arneb"));
        assert_eq!(ch.password.as_deref(), Some("hunter2"));
        assert_eq!((ch.max_connections, ch.connect_timeout_secs), (3, 4));
        assert_eq!(
            ch.pool_wait_timeout_secs,
            arneb_clickhouse::DEFAULT_POOL_WAIT_TIMEOUT_SECS
        );
        assert!(!format!("{c:?} {ch:?}").contains("hunter2"));
        assert!(ch.aggregation_pushdown_enabled && ch.topn_pushdown_enabled);
        let off = |field: &str| {
            let c = catalog(&format!("{field} = false\n"));
            let c = c.clickhouse_config().unwrap();
            (c.aggregation_pushdown_enabled, c.topn_pushdown_enabled)
        };
        assert_eq!(off("aggregation_pushdown_enabled"), (false, true));
        assert_eq!(off("topn_pushdown_enabled"), (true, false));

        for (field, value) in [
            ("split_min_rows", "1"),
            ("max_splits", "1"),
            ("join_pushdown_enabled", "false"),
            ("unconstrained_numeric_scale", "2"),
            ("ssl_mode", "\"require\""),
            ("ssl_root_cert", "\"/ca.pem\""),
            ("max_connections", "0"),
            ("pool_wait_timeout_secs", "0"),
        ] {
            let e = catalog(&format!("{field} = {value}\n"))
                .clickhouse_config()
                .unwrap_err()
                .to_string();
            assert!(e.contains(field), "{e}");
        }
        let no_url: CatalogConfig =
            toml::from_str("name = \"c\"\ntype = \"clickhouse\"\n").unwrap();
        assert!(no_url
            .clickhouse_config()
            .unwrap_err()
            .to_string()
            .contains("connection_url"));
    }

    #[test]
    fn mongodb_catalog_settings_reach_the_connector() {
        let catalog = |extra: &str| -> CatalogConfig {
            toml::from_str(&format!(
                "name = \"app\"\ntype = \"mongodb\"\n\
                 connection_url = \"mongodb://a.internal,b.internal/?tls=true\"\n{extra}"
            ))
            .unwrap()
        };
        let mut c = catalog(
            "user = \"arneb\"\nmax_connections = 3\nsplit_min_rows = 5\nmax_splits = 2\n\
             schema_sample_size = 7\nssl_root_cert = \"/ca.pem\"\n",
        );
        c.apply_env(|var| (var == "ARNEB_CATALOG_APP_PASSWORD").then(|| "hunter2".into()));
        let m = c.mongodb_config().unwrap();
        assert_eq!(m.password.as_deref(), Some("hunter2"));
        assert_eq!(
            (m.max_connections, m.split_min_rows, m.max_splits),
            (3, 5, 2)
        );
        assert_eq!(m.schema_sample_size, 7);
        assert_eq!(m.ssl_root_cert, Some(PathBuf::from("/ca.pem")));
        assert!(!format!("{c:?} {m:?}").contains("hunter2"));
        c.check_type_settings().unwrap();

        for (field, value) in [
            ("aggregation_pushdown_enabled", "true"),
            ("topn_pushdown_enabled", "true"),
            ("join_pushdown_enabled", "false"),
            ("unconstrained_numeric_scale", "2"),
            ("pool_wait_timeout_secs", "2"),
            ("ssl_mode", "\"require\""),
            ("max_connections", "0"),
            ("max_splits", "0"),
            ("split_min_rows", "0"),
            ("schema_sample_size", "0"),
        ] {
            let e = catalog(&format!("{field} = {value}\n"))
                .mongodb_config()
                .unwrap_err()
                .to_string();
            assert!(e.contains(field), "{e}");
        }
        let mysql: CatalogConfig =
            toml::from_str("name = \"m\"\ntype = \"mysql\"\nschema_sample_size = 5\n").unwrap();
        let e = mysql.check_type_settings().unwrap_err().to_string();
        assert!(e.contains("schema_sample_size"), "{e}");
    }

    #[test]
    fn test_app_config_with_kafka_catalog() {
        let catalog = |extra: &str| -> CatalogConfig {
            toml::from_str(&format!(
                "name = \"events\"\ntype = \"kafka\"\n\
                 connection_url = \"kafka://a.internal:9092,b.internal\"\n{extra}"
            ))
            .unwrap()
        };
        let plain = catalog("").kafka_config().unwrap();
        assert_eq!(plain.ssl_mode, SslMode::Disable);
        assert_eq!(plain.max_splits, arneb_kafka::DEFAULT_MAX_SPLITS);

        let mut c = catalog(
            "user = \"arneb\"\nsasl_mechanism = \"SCRAM-SHA-512\"\nssl_mode = \"verify-full\"\n\
             max_splits = 3\nsplit_min_rows = 10\n",
        );
        assert!(c.kafka_config().is_err(), "a user without a password");
        c.apply_env(|var| (var == "ARNEB_CATALOG_EVENTS_PASSWORD").then(|| "hunter2".into()));
        let k = c.kafka_config().unwrap();
        assert_eq!(k.password.as_deref(), Some("hunter2"));
        assert_eq!((k.max_splits, k.split_min_rows), (3, 10));
        assert_eq!(k.ssl_mode, SslMode::VerifyFull);
        assert!(!format!("{c:?} {k:?}").contains("hunter2"));

        for (field, value) in [
            ("aggregation_pushdown_enabled", "true"),
            ("topn_pushdown_enabled", "true"),
            ("join_pushdown_enabled", "false"),
            ("unconstrained_numeric_scale", "2"),
            ("domain_compaction_threshold", "2"),
            ("ssl_mode", "\"prefer\""),
            ("ssl_root_cert", "\"/ca.pem\""),
            ("sasl_mechanism", "\"GSSAPI\""),
            ("schema_registry_url", "\"registry:8081\""),
            ("schema_registry_url", "\"http://u:p@registry:8081\""),
            ("schema_registry_user", "\"u\""),
            ("schema_registry_url", "\"http://a,ftp://b\""),
            ("schema_registry_ssl_root_cert", "\"/ca.pem\""),
            ("max_connections", "0"),
            ("max_splits", "0"),
        ] {
            let e = catalog(&format!("{field} = {value}\n"))
                .kafka_config()
                .unwrap_err()
                .to_string();
            assert!(e.contains(field), "{e}");
        }
        let mysql: CatalogConfig =
            toml::from_str("name = \"m\"\ntype = \"mysql\"\nsasl_mechanism = \"PLAIN\"\n").unwrap();
        let e = mysql.check_type_settings().unwrap_err().to_string();
        assert!(e.contains("sasl_mechanism"), "{e}");
        c.check_type_settings().unwrap();

        let mut c = catalog(
            "schema_registry_url = \"https://r1:8081, https://r2/base\"\n\
             schema_registry_user = \"reader\"\n",
        );
        assert!(c.kafka_config().is_err(), "a user without a password");
        c.apply_env(|var| {
            (var == "ARNEB_CATALOG_EVENTS_SCHEMA_REGISTRY_PASSWORD").then(|| "hunter3".into())
        });
        let k = c.kafka_config().unwrap();
        assert_eq!(k.password, None);
        assert_eq!(k.schema_registry_password.as_deref(), Some("hunter3"));
        assert!(!format!("{c:?} {k:?}").contains("hunter3"));
        c.catalog_type = "mysql".into();
        let e = c.check_type_settings().unwrap_err().to_string();
        assert!(e.contains("schema_registry_url"), "{e}");
    }

    #[test]
    fn elasticsearch_catalog_settings_reach_the_connector() {
        for kind in ["elasticsearch", "opensearch"] {
            let catalog = |extra: &str| -> CatalogConfig {
                toml::from_str(&format!(
                    "name = \"logs\"\ntype = \"{kind}\"\n\
                     connection_url = \"https://es.internal:9200\"\n{extra}"
                ))
                .unwrap()
            };
            let mut c = catalog(
                "max_connections = 3\nsplit_min_rows = 5\nmax_splits = 2\n\
                 aggregation_pushdown_enabled = false\ntopn_pushdown_enabled = false\n\
                 ssl_root_cert = \"/ca.pem\"\n",
            );
            c.apply_env(|var| (var == "ARNEB_CATALOG_LOGS_PASSWORD").then(|| "hunter2".into()));
            let es = c.elasticsearch_config().unwrap();
            assert_eq!(es.password.as_deref(), Some("hunter2"));
            assert_eq!(
                (es.max_connections, es.split_min_rows, es.max_splits),
                (3, 5, 2)
            );
            assert!(!es.aggregation_pushdown_enabled && !es.topn_pushdown_enabled);
            let default = catalog("").elasticsearch_config().unwrap();
            assert!(default.aggregation_pushdown_enabled && default.topn_pushdown_enabled);
            assert_eq!(es.ssl_root_cert, Some(PathBuf::from("/ca.pem")));
            assert!(!format!("{c:?} {es:?}").contains("hunter2"));

            for (field, value) in [
                ("join_pushdown_enabled", "false"),
                ("unconstrained_numeric_scale", "2"),
                ("ssl_mode", "\"require\""),
                ("max_connections", "0"),
                ("max_splits", "0"),
                ("split_min_rows", "0"),
            ] {
                let e = catalog(&format!("{field} = {value}\n"))
                    .elasticsearch_config()
                    .unwrap_err()
                    .to_string();
                assert!(e.contains(field), "{e}");
            }
        }
    }

    #[test]
    fn catalog_ssl_settings_reach_the_connectors() {
        let catalog = |catalog_type: &str, extra: &str| -> CatalogConfig {
            let parsed: CatalogConfig = toml::from_str(&format!(
                "name = \"db\"\ntype = \"{catalog_type}\"\n\
                 connection_url = \"{catalog_type}://h/db\"\n{extra}"
            ))
            .unwrap();
            // As stored, and as sent to workers.
            serde_json::from_value(serde_json::to_value(parsed).unwrap()).unwrap()
        };
        let verified = "ssl_mode = \"verify-full\"\nssl_root_cert = \"/ca.pem\"\n";
        let pg = catalog("postgresql", verified).postgres_config().unwrap();
        assert_eq!(pg.effective_ssl_mode(), SslMode::VerifyFull);
        assert_eq!(pg.ssl_root_cert, Some(PathBuf::from("/ca.pem")));
        let my = catalog("mysql", verified).mysql_config().unwrap();
        assert_eq!(my.ssl_mode, SslMode::VerifyFull);
        assert_eq!(my.ssl_root_cert, Some(PathBuf::from("/ca.pem")));
        let default = catalog("postgresql", "").postgres_config().unwrap();
        assert_eq!(default.effective_ssl_mode(), SslMode::Prefer);
        let default = catalog("mysql", "").mysql_config().unwrap();
        assert_eq!(default.ssl_mode, SslMode::Prefer);

        for bad in [
            "ssl_mode = \"on\"\n",
            "ssl_root_cert = \"/ca.pem\"\n",
            "ssl_mode = \"require\"\nssl_root_cert = \"/ca.pem\"\n",
        ] {
            for e in [
                catalog("postgresql", bad).postgres_config().err(),
                catalog("mysql", bad).mysql_config().err(),
            ] {
                let e = e.expect(bad).to_string();
                assert!(e.contains("catalog 'db'") && e.contains("ssl_"), "{e}");
            }
        }
        let verify_ca = "ssl_mode = \"verify-ca\"\n";
        assert!(catalog("postgresql", verify_ca).postgres_config().is_ok());
        assert!(catalog("mysql", verify_ca).mysql_config().is_err());
    }

    #[test]
    fn test_app_config_with_mysql_catalog() {
        let toml_str = r#"
[[catalogs]]
name = "my-prod"
type = "mysql"
connection_url = "mysql://db.internal:3306/sales"
user = "arneb"
password = "file-secret"
max_splits = 4
domain_compaction_threshold = 250
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let mut my = config.catalogs[0].clone();
        assert_eq!(my.catalog_type, "mysql");
        assert_eq!(my.password_env_var(), "ARNEB_CATALOG_MY_PROD_PASSWORD");
        assert!(!format!("{my:?}").contains("file-secret"));
        let c = my.mysql_config().unwrap();
        assert_eq!(c.password.as_deref(), Some("file-secret"));
        assert_eq!(c.user.as_deref(), Some("arneb"));
        assert_eq!(c.max_splits, 4);
        assert_eq!(c.domain_compaction_threshold, 250);
        assert_eq!(c.max_connections, arneb_mysql::DEFAULT_MAX_CONNECTIONS);
        assert_eq!(c.split_min_rows, arneb_mysql::DEFAULT_SPLIT_MIN_ROWS);
        assert_eq!(c.display_target(), "db.internal:3306/sales");
        assert!(c.aggregation_pushdown_enabled && c.topn_pushdown_enabled);
        assert!(!c.join_pushdown_enabled);
        for (field, check) in [
            (
                "aggregation_pushdown_enabled",
                (|c| c.aggregation_pushdown_enabled) as fn(&arneb_mysql::MysqlConfig) -> bool,
            ),
            ("topn_pushdown_enabled", |c| c.topn_pushdown_enabled),
        ] {
            let catalog: CatalogConfig = toml::from_str(&format!(
                "name = \"m\"\ntype = \"mysql\"\nconnection_url = \"mysql://h/db\"\n{field} = false\n"
            ))
            .unwrap();
            let restored: CatalogConfig =
                serde_json::from_value(serde_json::to_value(catalog).unwrap()).unwrap();
            assert!(!check(&restored.mysql_config().unwrap()), "{field}");
        }
        // Off by default, so the round trip must keep `true`.
        let catalog: CatalogConfig = toml::from_str(
            "name = \"m\"\ntype = \"mysql\"\nconnection_url = \"mysql://h/db\"\njoin_pushdown_enabled = true\n",
        )
        .unwrap();
        let restored: CatalogConfig =
            serde_json::from_value(serde_json::to_value(catalog).unwrap()).unwrap();
        assert!(restored.mysql_config().unwrap().join_pushdown_enabled);

        my.apply_env(env_from(&[(
            "ARNEB_CATALOG_MY_PROD_PASSWORD",
            "env-secret",
        )]));
        assert_eq!(
            my.mysql_config().unwrap().password.as_deref(),
            Some("env-secret")
        );

        // PostgreSQL-only settings and zero sizes are refused.
        for (field, value) in [
            ("unconstrained_numeric_scale", "4"),
            ("max_connections", "0"),
        ] {
            let catalog: CatalogConfig = toml::from_str(&format!(
                "name = \"m\"\ntype = \"mysql\"\nconnection_url = \"mysql://h/db\"\n{field} = {value}\n"
            ))
            .unwrap();
            let e = catalog.mysql_config().unwrap_err().to_string();
            assert!(e.contains(field), "{e}");
        }
        let no_url: CatalogConfig = toml::from_str("name = \"m\"\ntype = \"mysql\"\n").unwrap();
        assert!(no_url
            .mysql_config()
            .unwrap_err()
            .to_string()
            .contains("requires connection_url"));
    }

    #[test]
    fn test_app_config_with_oracle_catalog() {
        let of = |extra: &str| -> CatalogConfig {
            let url = "connection_url = \"oracle://db.internal/sales\"";
            toml::from_str(&format!(
                "name = \"ora\"\ntype = \"oracle\"\n{url}\n{extra}"
            ))
            .unwrap()
        };
        let default = of("");
        assert_eq!(default.effective_default_schema(), "default");
        let c = default.oracle_config().unwrap();
        assert_eq!(c.max_connections, arneb_oracle::DEFAULT_MAX_CONNECTIONS);
        assert_eq!(c.unconstrained_numeric_scale, 10);
        // There is no `prefer`: TLS has a port of its own.
        assert_eq!(c.ssl_mode, SslMode::Disable);

        let mut set = of("user = \"app\"\npassword = \"p\"\nmax_connections = 2\n\
             split_min_rows = 10\nmax_splits = 3\nconnect_timeout_secs = 4\n\
             pool_wait_timeout_secs = 5\ndomain_compaction_threshold = 6\n\
             ssl_mode = \"verify-full\"\nssl_root_cert = \"/ca.pem\"\n\
             unconstrained_numeric_scale = 0\n");
        set.check_type_settings().unwrap();
        assert_eq!(set.effective_default_schema(), "app");
        set.apply_env(|k| (k == "ARNEB_CATALOG_ORA_PASSWORD").then(|| "env-secret".into()));
        let c = set.oracle_config().unwrap();
        assert_eq!(c.user.as_deref(), Some("app"));
        assert_eq!(c.password.as_deref(), Some("env-secret"));
        assert_eq!(
            (c.max_connections, c.split_min_rows, c.max_splits),
            (2, 10, 3)
        );
        assert_eq!((c.connect_timeout_secs, c.pool_wait_timeout_secs), (4, 5));
        assert_eq!(c.domain_compaction_threshold, 6);
        assert_eq!(c.unconstrained_numeric_scale, 0);
        assert_eq!(c.ssl_mode, SslMode::VerifyFull);
        assert_eq!(c.ssl_root_cert, Some("/ca.pem".into()));

        for (field, value) in [
            ("aggregation_pushdown_enabled", "true"),
            ("topn_pushdown_enabled", "true"),
            ("join_pushdown_enabled", "false"),
            ("unconstrained_numeric_scale", "39"),
            ("max_connections", "0"),
            ("ssl_mode", "\"prefer\""),
            ("ssl_root_cert", "\"/ca.pem\""),
        ] {
            let e = of(&format!("{field} = {value}\n")).oracle_config();
            let e = e.unwrap_err().to_string();
            assert!(e.contains(field) && e.contains("'ora'"), "{e}");
        }
        let no_url: CatalogConfig = toml::from_str("name = \"o\"\ntype = \"oracle\"\n").unwrap();
        let e = no_url.oracle_config().unwrap_err().to_string();
        assert!(e.contains("requires connection_url"), "{e}");
    }

    #[test]
    fn test_app_config_with_sqlserver_catalog() {
        let of = |extra: &str| -> CatalogConfig {
            let url = "connection_url = \"sqlserver://db.internal/sales\"";
            toml::from_str(&format!(
                "name = \"ms\"\ntype = \"sqlserver\"\n{url}\n{extra}"
            ))
            .unwrap()
        };
        let default = of("");
        assert_eq!(default.effective_default_schema(), "dbo");
        let c = default.sqlserver_config().unwrap();
        assert_eq!(c.max_connections, arneb_sqlserver::DEFAULT_MAX_CONNECTIONS);
        assert_eq!(c.split_min_rows, arneb_sqlserver::DEFAULT_SPLIT_MIN_ROWS);
        assert_eq!(c.max_splits, arneb_sqlserver::DEFAULT_MAX_SPLITS);
        assert!(c.snapshot_isolation_enabled);
        assert_eq!(c.ssl_mode, SslMode::Prefer);
        let json = serde_json::to_value(&default).unwrap();
        assert!(json.get("snapshot_isolation_enabled").is_none());

        let mut set = of("user = \"app\"\npassword = \"p\"\nmax_connections = 2\n\
             split_min_rows = 10\nmax_splits = 3\nconnect_timeout_secs = 4\n\
             pool_wait_timeout_secs = 5\ndomain_compaction_threshold = 6\n\
             ssl_mode = \"verify-full\"\nssl_root_cert = \"/ca.pem\"\n\
             snapshot_isolation_enabled = false\n");
        set.check_type_settings().unwrap();
        set.apply_env(|k| (k == "ARNEB_CATALOG_MS_PASSWORD").then(|| "env-secret".into()));
        let set: CatalogConfig =
            serde_json::from_value(serde_json::to_value(set).unwrap()).unwrap();
        let c = set.sqlserver_config().unwrap();
        assert_eq!(c.user.as_deref(), Some("app"));
        assert_eq!(c.password.as_deref(), Some("env-secret"));
        assert_eq!(
            (c.max_connections, c.split_min_rows, c.max_splits),
            (2, 10, 3)
        );
        assert_eq!((c.connect_timeout_secs, c.pool_wait_timeout_secs), (4, 5));
        assert_eq!(c.domain_compaction_threshold, 6);
        assert_eq!(c.ssl_mode, SslMode::VerifyFull);
        assert_eq!(c.ssl_root_cert, Some("/ca.pem".into()));
        assert!(!c.snapshot_isolation_enabled);

        for (field, value) in [
            ("aggregation_pushdown_enabled", "true"),
            ("topn_pushdown_enabled", "true"),
            ("join_pushdown_enabled", "false"),
            ("unconstrained_numeric_scale", "4"),
            ("max_connections", "0"),
            ("ssl_mode", "\"verify-ca\""),
            ("ssl_root_cert", "\"/ca.pem\""),
        ] {
            let e = of(&format!("{field} = {value}\n")).sqlserver_config();
            let e = e.unwrap_err().to_string();
            assert!(e.contains(field) && e.contains("'ms'"), "{e}");
        }
        let no_url: CatalogConfig = toml::from_str("name = \"m\"\ntype = \"sqlserver\"\n").unwrap();
        let e = no_url.sqlserver_config().unwrap_err().to_string();
        assert!(e.contains("requires connection_url"), "{e}");
        let other: CatalogConfig =
            toml::from_str("name = \"m\"\ntype = \"mysql\"\nsnapshot_isolation_enabled = false\n")
                .unwrap();
        let e = other.check_type_settings().unwrap_err().to_string();
        assert!(e.contains("snapshot_isolation_enabled"), "{e}");
    }

    #[test]
    fn writes_enabled_is_off_by_default_and_for_iceberg_tables_only() {
        let of = |kind: &str, extra: &str| -> CatalogConfig {
            toml::from_str(&format!("name = \"c\"\ntype = \"{kind}\"\n{extra}")).unwrap()
        };
        let unset = of("iceberg", "");
        assert!(!unset.writes_enabled());
        // Unset stays out of the stored spec, whose fingerprint is then the
        // one an older node computes.
        let json = serde_json::to_value(&unset).unwrap();
        assert!(json.get("writes_enabled").is_none());

        let on = of("iceberg", "writes_enabled = true\n");
        on.check_type_settings().unwrap();
        let restored: CatalogConfig =
            serde_json::from_value(serde_json::to_value(on).unwrap()).unwrap();
        assert!(restored.writes_enabled());

        of("hive", "writes_enabled = true\n")
            .check_type_settings()
            .unwrap();
        for kind in ["postgresql", "mysql"] {
            let e = of(kind, "writes_enabled = true\n")
                .check_type_settings()
                .unwrap_err()
                .to_string();
            assert!(e.contains("'c'") && e.contains("writes_enabled"), "{e}");
            of(kind, "writes_enabled = false\n")
                .check_type_settings()
                .unwrap();
        }
    }

    #[test]
    fn test_postgresql_catalog_preserves_disabled_topn_pushdown() {
        let catalog: CatalogConfig = toml::from_str(
            r#"
name = "pg"
type = "postgresql"
connection_url = "postgresql://db/sales"
topn_pushdown_enabled = false
"#,
        )
        .unwrap();
        let restored: CatalogConfig =
            serde_json::from_value(serde_json::to_value(catalog).unwrap()).unwrap();
        let pg = restored.postgres_config().unwrap();
        assert!(!pg.topn_pushdown_enabled);
        assert!(pg.aggregation_pushdown_enabled);
    }

    #[test]
    fn test_postgresql_catalog_preserves_disabled_join_pushdown() {
        let catalog: CatalogConfig = toml::from_str(
            r#"
name = "pg"
type = "postgresql"
connection_url = "postgresql://db/sales"
join_pushdown_enabled = false
"#,
        )
        .unwrap();
        let restored: CatalogConfig =
            serde_json::from_value(serde_json::to_value(catalog).unwrap()).unwrap();
        let pg = restored.postgres_config().unwrap();
        assert!(!pg.join_pushdown_enabled);
        assert!(pg.topn_pushdown_enabled);
        assert!(pg.aggregation_pushdown_enabled);
    }

    #[test]
    fn test_postgresql_catalog_preserves_disabled_aggregation_pushdown() {
        let toml_str = r#"
[[catalogs]]
name = "pg"
type = "postgresql"
connection_url = "postgresql://db.internal:5432/sales"
aggregation_pushdown_enabled = false
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let expected_pushdown = false;
        let spec = serde_json::to_value(&config.catalogs[0]).unwrap();
        let restored: CatalogConfig = serde_json::from_value(spec).unwrap();
        let pg = restored.postgres_config().unwrap();
        assert_eq!(pg.aggregation_pushdown_enabled, expected_pushdown);
    }

    #[test]
    fn test_postgresql_catalog_validation() {
        let toml_str = r#"
[[catalogs]]
name = "pg"
type = "postgresql"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let err = config.catalogs[0]
            .postgres_config()
            .unwrap_err()
            .to_string();
        assert!(err.contains("connection_url"), "{err}");

        let toml_str = r#"
[[catalogs]]
name = "pg"
type = "postgresql"
connection_url = "postgresql://h/d"
max_splits = 0
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        assert!(config.catalogs[0].postgres_config().is_err());

        let toml_str = r#"
[[catalogs]]
name = "pg"
type = "postgresql"
connection_url = "postgresql://h/d"
domain_compaction_threshold = 0
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let err = config.catalogs[0]
            .postgres_config()
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("'pg'") && err.contains("domain_compaction_threshold"),
            "{err}"
        );
    }

    #[test]
    fn test_postgresql_password_env_var_collision_is_refused() {
        let toml_str = r#"
[[catalogs]]
name = "pg-prod"
type = "postgresql"
connection_url = "postgresql://h/a"

[[catalogs]]
name = "pg_prod"
type = "postgresql"
connection_url = "postgresql://h/b"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let err = check_password_env_vars(&config.catalogs)
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_CATALOG_PG_PROD_PASSWORD"), "{err}");

        let config: AppConfig = toml::from_str(&toml_str.replace("pg_prod", "pg_dev")).unwrap();
        assert!(check_password_env_vars(&config.catalogs).is_ok());

        let toml_str = r#"
[[catalogs]]
name = "events"
type = "kafka"
connection_url = "kafka://h"
schema_registry_url = "http://h"

[[catalogs]]
name = "events_schema_registry"
type = "mysql"
connection_url = "mysql://h"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        let err = check_password_env_vars(&config.catalogs)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("ARNEB_CATALOG_EVENTS_SCHEMA_REGISTRY_PASSWORD"),
            "{err}"
        );
    }

    #[test]
    fn test_app_config_multiple_catalogs() {
        let toml_str = r#"
bind_address = "0.0.0.0"
port = 5432

[[catalogs]]
name = "prod"
type = "hive"
metastore_uri = "hms-prod:9083"

[[catalogs]]
name = "staging"
type = "hive"
metastore_uri = "hms-staging:9083"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.catalogs.len(), 2);
        assert_eq!(config.catalogs[0].name, "prod");
        assert_eq!(config.catalogs[1].name, "staging");
    }

    #[test]
    fn test_app_config_no_catalogs() {
        let toml_str = r#"
bind_address = "0.0.0.0"
port = 5432
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        assert!(config.catalogs.is_empty());
    }

    #[test]
    fn test_parse_data_type_all_supported() {
        assert!(matches!(
            parse_data_type("boolean").unwrap(),
            DataType::Boolean
        ));
        assert!(matches!(parse_data_type("int8").unwrap(), DataType::Int8));
        assert!(matches!(parse_data_type("int16").unwrap(), DataType::Int16));
        assert!(matches!(parse_data_type("int32").unwrap(), DataType::Int32));
        assert!(matches!(parse_data_type("int64").unwrap(), DataType::Int64));
        assert!(matches!(
            parse_data_type("float32").unwrap(),
            DataType::Float32
        ));
        assert!(matches!(
            parse_data_type("float64").unwrap(),
            DataType::Float64
        ));
        assert!(matches!(parse_data_type("utf8").unwrap(), DataType::Utf8));
        assert!(matches!(
            parse_data_type("date32").unwrap(),
            DataType::Date32
        ));
        assert!(matches!(
            parse_data_type("timestamp").unwrap(),
            DataType::Timestamp { .. }
        ));
    }

    #[test]
    fn test_parse_data_type_unknown() {
        assert!(parse_data_type("unknown_type").is_err());
    }

    #[test]
    fn test_app_config_flatten_with_tables() {
        let toml_str = r#"
bind_address = "10.0.0.1"
port = 9999
max_worker_threads = 4
max_memory_mb = 2048

[[tables]]
name = "test"
path = "/tmp/test.parquet"
format = "parquet"
"#;
        let config: AppConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.server.bind_address, "10.0.0.1");
        assert_eq!(config.server.port, 9999);
        assert_eq!(config.server.max_worker_threads, 4);
        assert_eq!(config.server.max_memory_mb, 2048);
        assert_eq!(config.tables.len(), 1);
    }

    #[test]
    fn state_path_from_file_env_and_default() {
        let config: AppConfig = toml::from_str("port = 5432\n").unwrap();
        assert_eq!(config.state.path, None);

        let mut state = toml::from_str::<AppConfig>("[state]\npath = \"/var/arneb/state.json\"\n")
            .unwrap()
            .state;
        assert_eq!(state.path, Some(PathBuf::from("/var/arneb/state.json")));
        state.apply_env(env_from(&[])).unwrap();
        assert_eq!(state.path, Some(PathBuf::from("/var/arneb/state.json")));
        state
            .apply_env(env_from(&[("ARNEB_STATE_PATH", "/data/s.json")]))
            .unwrap();
        assert_eq!(state.path, Some(PathBuf::from("/data/s.json")));
        assert!(state
            .apply_env(env_from(&[("ARNEB_STATE_PATH", " ")]))
            .is_err());
    }

    #[test]
    fn audit_config_defaults_env_and_validation() {
        let audit = |toml_text: &str, env: &[(&str, &str)]| -> Result<AuditConfig> {
            let mut c = toml::from_str::<AppConfig>(toml_text)?.audit;
            c.apply_env(env_from(env))?;
            c.validate()?;
            Ok(c)
        };
        let c = audit("port = 5432", &[]).unwrap();
        assert_eq!((c.max_entries, c.retention_days), (10_000, 90));
        assert_eq!(
            c.settings(),
            arneb_state::AuditSettings {
                max_entries: 10_000,
                retention_days: 90
            }
        );
        let c = audit("[audit]\nmax_entries = 5\nretention_days = 0\n", &[]).unwrap();
        assert_eq!((c.max_entries, c.retention_days), (5, 0));
        let c = audit(
            "[audit]\nmax_entries = 5\n",
            &[
                ("ARNEB_AUDIT_MAX_ENTRIES", "7"),
                ("ARNEB_AUDIT_RETENTION_DAYS", "3"),
            ],
        )
        .unwrap();
        assert_eq!((c.max_entries, c.retention_days), (7, 3));
        let e = audit("[audit]\nmax_entries = 0\n", &[]).unwrap_err();
        assert!(e.to_string().contains("between 1 and 1000000"), "{e}");
        assert!(audit("[audit]\nmax_entries = 1000001\n", &[]).is_err());
        assert!(audit("port = 5432", &[("ARNEB_AUDIT_MAX_ENTRIES", "0")]).is_err());
        assert!(audit("port = 5432", &[("ARNEB_AUDIT_RETENTION_DAYS", "-1")]).is_err());
        assert!(audit("[audit]\nmax_entires = 5\n", &[]).is_err());
    }

    #[test]
    fn metrics_auth_defaults_off_and_env_overrides() {
        let mut web = toml::from_str::<AppConfig>("port = 5432\n").unwrap().web;
        assert!(!web.metrics_auth);
        web.apply_env_overrides(env_from(&[("ARNEB_WEB_METRICS_AUTH", "true")]))
            .unwrap();
        assert!(web.metrics_auth);
        web.apply_env_overrides(env_from(&[("ARNEB_WEB_METRICS_AUTH", "off")]))
            .unwrap();
        assert!(!web.metrics_auth);
        assert!(web
            .apply_env_overrides(env_from(&[("ARNEB_WEB_METRICS_AUTH", "maybe")]))
            .is_err());
        let from_file = toml::from_str::<AppConfig>("[web]\nmetrics_auth = true\n").unwrap();
        assert!(from_file.web.metrics_auth);
    }

    #[test]
    fn user_verifiers_parse_the_configured_hashes() {
        let a = ScramVerifier::generate("a").unwrap().to_string();
        let b = ScramVerifier::generate("b").unwrap().to_string();
        let config: AppConfig = toml::from_str(&format!(
            "[auth]\ntype = \"password\"\n\
             [[auth.users]]\nname = \"alice\"\npassword_hash = \"{a}\"\n\
             [[auth.users]]\nname = \"bob\"\npassword_hash = \"{b}\"\n"
        ))
        .unwrap();
        let v = config.auth.user_verifiers().unwrap();
        assert_eq!(v.len(), 2);
        assert_eq!(v[0].0, "alice");
        // The parsed verifier round-trips to the configured text.
        assert_eq!(v[0].1.to_string(), a);
        assert_eq!(v[1].1.to_string(), b);

        let dup = AuthConfig {
            users: vec![
                AuthUserConfig {
                    name: "x".into(),
                    password_hash: a.clone(),
                },
                AuthUserConfig {
                    name: "x".into(),
                    password_hash: b.clone(),
                },
            ],
            ..AuthConfig::default()
        };
        assert!(dup.user_verifiers().unwrap_err().to_string().contains("x"));
        let empty = AuthConfig {
            users: vec![AuthUserConfig {
                name: String::new(),
                password_hash: a,
            }],
            ..AuthConfig::default()
        };
        assert!(empty.user_verifiers().is_err());
        let bad = AuthConfig {
            users: vec![AuthUserConfig {
                name: "z".into(),
                password_hash: "md5x".into(),
            }],
            ..AuthConfig::default()
        };
        assert!(bad.user_verifiers().unwrap_err().to_string().contains("z"));
    }

    #[test]
    fn test_auth_defaults_to_none() {
        let config: AppConfig = toml::from_str("port = 5432\n").unwrap();
        assert_eq!(config.auth.auth_type, AuthType::None);
        assert!(matches!(
            config.auth.to_auth_method().unwrap().0,
            AuthMethod::None
        ));
    }

    #[test]
    fn test_auth_password_section() {
        let hash = ScramVerifier::generate("pw").unwrap().to_string();
        let toml_str = format!(
            r#"
port = 5432

[auth]
type = "password"

[[auth.users]]
name = "alice"
password_hash = "{hash}"

[[auth.users]]
name = "bob"
password_hash = "{hash}"
"#
        );
        let config: AppConfig = toml::from_str(&toml_str).unwrap();
        assert_eq!(config.auth.auth_type, AuthType::Password);
        assert_eq!(config.auth.users.len(), 2);
        match config.auth.to_auth_method().unwrap().0 {
            AuthMethod::ScramSha256(creds) => assert_eq!(creds.user_count(), 2),
            other => panic!("expected password auth, got {other:?}"),
        }
        // The Debug output must never contain the stored verifier.
        assert!(!format!("{:?}", config.auth).contains(&hash));
    }

    #[test]
    fn to_auth_method_validates_like_user_verifiers() {
        let a = ScramVerifier::generate("a").unwrap().to_string();
        let config: AppConfig = toml::from_str(&format!(
            "[auth]\ntype = \"password\"\n\
             [[auth.users]]\nname = \"\"\npassword_hash = \"{a}\"\n"
        ))
        .unwrap();
        let err = config.auth.to_auth_method().unwrap_err().to_string();
        assert!(err.contains("must not be empty"), "{err}");
        let config: AppConfig = toml::from_str(&format!(
            "[auth]\ntype = \"password\"\n\
             [[auth.users]]\nname = \"alice\"\npassword_hash = \"{a}\"\n"
        ))
        .unwrap();
        let (_, users) = config.auth.to_auth_method().unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].1.to_string(), a);
    }

    #[test]
    fn test_auth_password_requires_users() {
        let config: AppConfig = toml::from_str("[auth]\ntype = \"password\"\n").unwrap();
        let err = config.auth.to_auth_method().unwrap_err().to_string();
        assert!(err.contains("at least one user"), "{err}");
    }

    #[test]
    fn test_auth_rejects_bad_hash_and_unknown_fields() {
        let config: AppConfig = toml::from_str(
            r#"
[auth]
type = "password"
[[auth.users]]
name = "alice"
password_hash = "md5deadbeef"
"#,
        )
        .unwrap();
        let err = config.auth.to_auth_method().unwrap_err().to_string();
        assert!(err.contains("alice"), "{err}");

        // A plaintext `password` key is a misuse and must not parse.
        let res: std::result::Result<AppConfig, _> = toml::from_str(
            r#"
[auth]
type = "password"
[[auth.users]]
name = "alice"
password = "hunter2"
"#,
        );
        assert!(res.is_err());

        let res: std::result::Result<AppConfig, _> = toml::from_str("[auth]\ntype = \"md5\"\n");
        assert!(res.is_err());
    }

    #[test]
    fn heartbeat_settings_defaults_overrides_and_validation() {
        let cluster = ClusterConfig::default();
        let h = cluster.heartbeat(env_from(&[])).unwrap();
        assert_eq!((h.interval_secs, h.timeout_secs), (2, 10));

        let cluster: ClusterConfig =
            toml::from_str("heartbeat_interval_secs = 3\nheartbeat_timeout_secs = 15").unwrap();
        let h = cluster.heartbeat(env_from(&[])).unwrap();
        assert_eq!((h.interval_secs, h.timeout_secs), (3, 15));
        let h = cluster
            .heartbeat(env_from(&[("ARNEB_HEARTBEAT_TIMEOUT_SECS", "20")]))
            .unwrap();
        assert_eq!((h.interval_secs, h.timeout_secs), (3, 20));

        let cluster: ClusterConfig =
            toml::from_str("heartbeat_interval_secs = 2\nheartbeat_timeout_secs = 2").unwrap();
        let err = cluster.heartbeat(env_from(&[])).unwrap_err().to_string();
        assert!(
            err.contains("heartbeat_timeout_secs") && err.contains("heartbeat_interval_secs"),
            "{err}"
        );
        assert!(ClusterConfig::default()
            .heartbeat(env_from(&[("ARNEB_HEARTBEAT_INTERVAL_SECS", "0")]))
            .is_err());
        assert!(ClusterConfig::default()
            .heartbeat(env_from(&[("ARNEB_HEARTBEAT_INTERVAL_SECS", "x")]))
            .is_err());
    }

    #[test]
    fn include_coordinator_defaults_off_with_file_and_env_overrides() {
        let read = |toml_src: &str, env: &[(&str, &str)]| {
            let cluster: ClusterConfig = toml::from_str(toml_src).unwrap();
            cluster.include_coordinator(env_from(env))
        };
        assert!(!read("", &[]).unwrap());
        assert!(read("include_coordinator = true", &[]).unwrap());
        assert!(!read(
            "include_coordinator = true",
            &[("ARNEB_INCLUDE_COORDINATOR", "false")]
        )
        .unwrap());
        assert!(read("", &[("ARNEB_INCLUDE_COORDINATOR", "on")]).unwrap());
        let err = read("", &[("ARNEB_INCLUDE_COORDINATOR", "maybe")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_INCLUDE_COORDINATOR"), "{err}");
    }

    #[test]
    fn query_retry_defaults_overrides_and_validation() {
        let read = |toml_src: &str, env: &[(&str, &str)]| {
            let cluster: ClusterConfig = toml::from_str(toml_src).unwrap();
            cluster
                .query_retry(env_from(env))
                .map(|r| r.map(|r| r.max_retries))
        };
        assert_eq!(read("", &[]).unwrap(), None);
        assert_eq!(read("retry_policy = \"none\"", &[]).unwrap(), None);
        assert_eq!(read("retry_policy = \"QUERY\"", &[]).unwrap(), Some(4));
        assert_eq!(
            read("retry_policy = \"query\"\nquery_retry_attempts = 2", &[]).unwrap(),
            Some(2)
        );
        assert_eq!(
            read(
                "query_retry_attempts = 2",
                &[
                    ("ARNEB_RETRY_POLICY", "query"),
                    ("ARNEB_QUERY_RETRY_ATTEMPTS", "1")
                ]
            )
            .unwrap(),
            Some(1)
        );
        assert_eq!(
            read(
                "retry_policy = \"query\"",
                &[("ARNEB_RETRY_POLICY", "none")]
            )
            .unwrap(),
            None
        );
        let err = read("retry_policy = \"task\"", &[])
            .unwrap_err()
            .to_string();
        assert!(err.contains("not supported"), "{err}");
        assert!(read("retry_policy = \"always\"", &[]).is_err());
        let err = read("retry_policy = \"query\"\nquery_retry_attempts = 0", &[])
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "ARNEB_QUERY_RETRY_ATTEMPTS / [cluster] query_retry_attempts must be at least 1"
        );
        let err = read(
            "",
            &[
                ("ARNEB_RETRY_POLICY", "query"),
                ("ARNEB_QUERY_RETRY_ATTEMPTS", "x"),
            ],
        )
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            "invalid ARNEB_QUERY_RETRY_ATTEMPTS value 'x' (expected a count)"
        );
    }

    #[test]
    fn drain_timeout_defaults_overrides_and_validation() {
        let read = |toml_src: &str, env: &[(&str, &str)]| {
            let cluster: ClusterConfig = toml::from_str(toml_src).unwrap();
            cluster.drain_timeout_secs(env_from(env))
        };
        assert_eq!(read("", &[]).unwrap(), 120);
        assert_eq!(read("drain_timeout_secs = 30", &[]).unwrap(), 30);
        assert_eq!(
            read(
                "drain_timeout_secs = 30",
                &[("ARNEB_DRAIN_TIMEOUT_SECS", "45")]
            )
            .unwrap(),
            45
        );
        let err = read("drain_timeout_secs = 0", &[]).unwrap_err().to_string();
        assert!(err.contains("drain_timeout_secs"), "{err}");
        assert!(read("", &[("ARNEB_DRAIN_TIMEOUT_SECS", "soon")]).is_err());
    }

    #[test]
    fn cluster_addresses_and_worker_id_from_env() {
        let file = r#"
            coordinator_address = "coord:9090"
            worker_id = "a"
        "#;
        let mut cluster: ClusterConfig = toml::from_str(file).unwrap();
        cluster.apply_env(env_from(&[])).unwrap();
        assert_eq!(cluster.worker_id.as_deref(), Some("a"));
        assert_eq!(cluster.advertised_address, None);

        cluster
            .apply_env(env_from(&[
                ("ARNEB_CLUSTER_WORKER_ID", "b"),
                ("ARNEB_CLUSTER_ADVERTISED_ADDRESS", " 10.0.0.7:9090 "),
                ("ARNEB_CLUSTER_COORDINATOR_ADDRESS", "arneb:9090"),
            ]))
            .unwrap();
        assert_eq!(cluster.worker_id.as_deref(), Some("b"));
        assert_eq!(cluster.advertised_address.as_deref(), Some("10.0.0.7:9090"));
        assert_eq!(cluster.coordinator_address.as_deref(), Some("arneb:9090"));

        let err = cluster
            .apply_env(env_from(&[("ARNEB_CLUSTER_WORKER_ID", "")]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("ARNEB_CLUSTER_WORKER_ID"), "{err}");
    }

    #[test]
    fn access_control_rules_file_from_file_or_env() {
        let dir = std::env::temp_dir().join(format!("arneb-rules-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let good = dir.join("good.json");
        std::fs::write(
            &good,
            r#"{"tables": [{"user": "a", "privileges": ["SELECT"]}]}"#,
        )
        .unwrap();
        let bad = dir.join("bad.json");
        std::fs::write(&bad, r#"{"tables": [{"filter": "x", "privileges": []}]}"#).unwrap();

        let mut cfg: AccessControlConfig = toml::from_str("").unwrap();
        cfg.apply_env(env_from(&[])).unwrap();
        assert!(cfg.load_rules_text().unwrap().is_none());

        let mut cfg: AccessControlConfig =
            toml::from_str(&format!("rules_file = {:?}", bad.display().to_string())).unwrap();
        let err = cfg.load_rules_text().unwrap_err().to_string();
        assert!(err.contains("bad.json") && err.contains("filter"), "{err}");
        cfg.apply_env(env_from(&[(
            "ARNEB_ACCESS_CONTROL_RULES_FILE",
            good.to_str().unwrap(),
        )]))
        .unwrap();
        let (_, rules) = cfg.load_rules_text().unwrap().unwrap();
        assert_eq!(rules.section_sizes(), [None, None, Some(1), None, None]);

        cfg.rules_file = Some(dir.join("missing.json"));
        assert!(cfg
            .load_rules_text()
            .unwrap_err()
            .to_string()
            .contains("missing.json"));
        assert!(cfg
            .apply_env(env_from(&[("ARNEB_ACCESS_CONTROL_RULES_FILE", "")]))
            .is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn admin_users_parse_and_env_override() {
        let mut cfg: AccessControlConfig =
            toml::from_str(r#"admin_users = ["root", "ops"]"#).unwrap();
        assert_eq!(cfg.admin_users, ["root", "ops"]);
        cfg.apply_env(env_from(&[("ARNEB_ADMIN_USERS", "")]))
            .unwrap();
        assert_eq!(cfg.admin_users, ["root", "ops"], "empty counts as unset");
        cfg.apply_env(env_from(&[("ARNEB_ADMIN_USERS", " , ,")]))
            .unwrap();
        assert_eq!(
            cfg.admin_users,
            ["root", "ops"],
            "all blanks counts as unset"
        );
        cfg.apply_env(env_from(&[("ARNEB_ADMIN_USERS", " a, ,b ")]))
            .unwrap();
        assert_eq!(cfg.admin_users, ["a", "b"]);
        assert!(toml::from_str::<AccessControlConfig>("admin_user = []").is_err());
    }

    fn rules_config(dir: &Path, text: Option<&str>) -> AccessControlConfig {
        let rules_file = text.map(|t| {
            let p = dir.join("rules.json");
            std::fs::write(&p, t).unwrap();
            p
        });
        AccessControlConfig {
            rules_file,
            admin_users: Vec::new(),
        }
    }

    const RULES_A: &str = r#"{"queries":[{"user":"alice","allow":["execute"]}]}"#;
    const RULES_B: &str = r#"{"queries":[{"user":"bob","allow":["execute"]}]}"#;

    /// Rules from the file follow it: a tightened file applies on the next
    /// start (the revoked user loses access).
    #[test]
    fn file_seeded_rules_follow_the_rules_file() {
        let tmp = tempfile::tempdir().unwrap();
        let state_path = tmp.path().join("state.json");
        let store = arneb_state::StateStore::open(Some(&state_path)).unwrap();
        let config = rules_config(tmp.path(), Some(RULES_A));
        let r = resolve_access_rules(&config, Some(&store), false, None).unwrap();
        assert_eq!(r.source, "state");
        assert_eq!(r.seed, Some(arneb_state::RulesSeed::Seeded));
        assert!(r.handle.current().unwrap().can_execute("alice"));
        drop(store);

        let store = arneb_state::StateStore::open(Some(&state_path)).unwrap();
        let config = rules_config(tmp.path(), Some(RULES_B));
        let r = resolve_access_rules(&config, Some(&store), false, None).unwrap();
        assert_eq!(r.seed, Some(arneb_state::RulesSeed::FollowedFile));
        let live = r.handle.current().unwrap();
        assert!(live.can_execute("bob") && !live.can_execute("alice"));

        // --reseed-state copies the file again.
        let config = rules_config(tmp.path(), Some(RULES_A));
        let r = resolve_access_rules(&config, Some(&store), true, None).unwrap();
        assert_eq!(r.seed, Some(arneb_state::RulesSeed::Seeded));
        assert!(r.handle.current().unwrap().can_execute("alice"));
    }

    /// Rules changed at runtime: kept over an unchanged file (WARN), and a
    /// file edited since the seed refuses the start until a re-seed.
    #[test]
    fn runtime_rules_and_an_edited_rules_file_refuse_the_start() {
        let tmp = tempfile::tempdir().unwrap();
        let store = arneb_state::StateStore::open(None).unwrap();
        let config = rules_config(tmp.path(), Some(RULES_A));
        resolve_access_rules(&config, Some(&store), false, None).unwrap();
        store
            .set_access_rules(Some(arneb_state::StoredRules {
                json: RULES_B.into(),
                from_config: false,
            }))
            .unwrap();

        let r = resolve_access_rules(&config, Some(&store), false, None).unwrap();
        assert_eq!(r.seed, Some(arneb_state::RulesSeed::Diverged));
        assert!(r.handle.current().unwrap().can_execute("bob"));

        const RULES_C: &str = r#"{"queries":[{"user":"carol","allow":["execute"]}]}"#;
        let edited = rules_config(tmp.path(), Some(RULES_C));
        let e = resolve_access_rules(&edited, Some(&store), false, None)
            .err()
            .unwrap()
            .to_string();
        assert!(
            e.contains("--reseed-state")
                && e.contains("users")
                && e.contains("restore the rules file"),
            "{e}"
        );
        assert_eq!(store.access_rules().unwrap().json, RULES_B, "unchanged");
        let r = resolve_access_rules(&edited, Some(&store), true, None).unwrap();
        assert_eq!(r.seed, Some(arneb_state::RulesSeed::Seeded));
        assert!(r.handle.current().unwrap().can_execute("carol"));
    }

    #[test]
    fn a_bad_rules_file_is_fatal() {
        let tmp = tempfile::tempdir().unwrap();
        let store = arneb_state::StateStore::open(None).unwrap();
        let bad = rules_config(tmp.path(), Some("{not json"));
        assert!(resolve_access_rules(&bad, Some(&store), false, None).is_err());
        assert!(!store.seeded().rules, "nothing was seeded");

        let good = rules_config(tmp.path(), Some(RULES_A));
        resolve_access_rules(&good, Some(&store), false, None).unwrap();
        let bad = rules_config(tmp.path(), Some("{not json"));
        assert!(resolve_access_rules(&bad, Some(&store), false, None).is_err());
        assert!(resolve_access_rules(&bad, Some(&store), true, None).is_err());
        assert_eq!(store.access_rules().unwrap().json, RULES_A);
    }

    #[test]
    fn without_a_state_store_the_rules_file_is_used() {
        let tmp = tempfile::tempdir().unwrap();
        let config = rules_config(tmp.path(), Some(RULES_A));
        let r = resolve_access_rules(&config, None, false, None).unwrap();
        assert_eq!((r.source, r.seed), ("config", None));
        assert!(r.handle.current().unwrap().can_execute("alice"));
        let r = resolve_access_rules(&rules_config(tmp.path(), None), None, false, None).unwrap();
        assert!(r.handle.current().is_none());
        let bad = rules_config(tmp.path(), Some("{not json"));
        assert!(resolve_access_rules(&bad, None, false, None).is_err());
    }
}
