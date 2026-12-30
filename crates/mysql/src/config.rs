use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use arneb_rdbms::tls::{check_root_cert, load_roots, SslMode};
use mysql_async::{Opts, OptsBuilder, PoolConstraints, PoolOpts, SslOpts};

/// Default pool size per catalog per node.
pub const DEFAULT_MAX_CONNECTIONS: usize = 8;
/// Default minimum estimated rows per split.
pub const DEFAULT_SPLIT_MIN_ROWS: u64 = 500_000;
/// Default maximum number of splits per table.
pub const DEFAULT_MAX_SPLITS: usize = 16;
/// Default limit, in seconds, on opening one connection.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
/// Default limit, in seconds, on waiting for a free pooled connection.
pub const DEFAULT_POOL_WAIT_TIMEOUT_SECS: u64 = 60;

/// Statements every pooled connection runs when it is opened (and after a
/// reset): `TIMESTAMP` columns are read in UTC, and the server waits up to
/// 10 minutes for Arneb to consume a result before it drops the connection
/// (a scan's consumer can pause while a join builds its other side).
const SESSION_SETUP: [&str; 2] = [
    "SET time_zone = '+00:00'",
    "SET SESSION net_write_timeout = 600",
];

/// Connection and scan settings for one MySQL catalog.
#[derive(Clone)]
pub struct MysqlConfig {
    /// `mysql://[user@]host[:port][/database]`. It must not carry a
    /// password: that goes in [`password`](Self::password).
    pub connection_url: String,
    /// User name; overrides one in the URL.
    pub user: Option<String>,
    /// Password. Never logged.
    pub password: Option<String>,
    /// Pool size per node.
    pub max_connections: usize,
    /// Minimum estimated rows per split.
    pub split_min_rows: u64,
    /// Maximum splits per table.
    pub max_splits: usize,
    /// Seconds allowed to open one connection.
    pub connect_timeout_secs: u64,
    /// Seconds a scan or metadata lookup waits for a free pooled connection
    /// before it fails.
    pub pool_wait_timeout_secs: u64,
    /// A dynamic-filter `IN` list with more values than this is pushed as a
    /// `BETWEEN min AND max` range instead.
    pub domain_compaction_threshold: usize,
    /// Run eligible aggregates in MySQL.
    pub aggregation_pushdown_enabled: bool,
    /// Run eligible `ORDER BY ... LIMIT` queries in MySQL.
    pub topn_pushdown_enabled: bool,
    /// Run eligible joins between this catalog's tables in MySQL. Off by
    /// default: without indexes on the join columns, MySQL's plan can be
    /// slower than Arneb's own join.
    pub join_pushdown_enabled: bool,
    /// How connections are encrypted (not
    /// [`VerifyCa`](SslMode::VerifyCa), which the driver cannot do).
    pub ssl_mode: SslMode,
    /// PEM file with the CA certificates that `verify-full` trusts instead
    /// of the system's.
    pub ssl_root_cert: Option<PathBuf>,
}

/// The TLS parameters the driver reads from a URL; refused in favour of
/// `ssl_mode`, which would override them.
const URL_TLS_PARAMS: [&str; 4] = [
    "require_ssl",
    "verify_ca",
    "verify_identity",
    "built_in_roots",
];

/// The refusal for a password inside the URL.
const PASSWORD_IN_URL: &str = "connection_url must not carry a password; set the \
     catalog's password field (or ARNEB_CATALOG_<NAME>_PASSWORD)";

impl MysqlConfig {
    /// A config with defaults for everything but the URL.
    pub fn new(connection_url: impl Into<String>) -> Self {
        Self {
            connection_url: connection_url.into(),
            user: None,
            password: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            split_min_rows: DEFAULT_SPLIT_MIN_ROWS,
            max_splits: DEFAULT_MAX_SPLITS,
            connect_timeout_secs: DEFAULT_CONNECT_TIMEOUT_SECS,
            pool_wait_timeout_secs: DEFAULT_POOL_WAIT_TIMEOUT_SECS,
            domain_compaction_threshold: arneb_rdbms::DEFAULT_DOMAIN_COMPACTION_THRESHOLD,
            aggregation_pushdown_enabled: true,
            topn_pushdown_enabled: true,
            join_pushdown_enabled: false,
            ssl_mode: SslMode::default(),
            ssl_root_cert: None,
        }
    }

    /// The URL parsed by the driver, or an error that never contains any
    /// part of the URL.
    fn parsed_url(&self) -> Result<Opts, String> {
        if !self.connection_url.starts_with("mysql://") {
            return Err("connection_url must start with mysql://".into());
        }
        let opts = Opts::from_url(&self.connection_url)
            .map_err(|_| "invalid connection_url".to_string())?;
        if opts.pass().is_some() {
            return Err(PASSWORD_IN_URL.into());
        }
        let query = self.connection_url.split_once('?').map_or("", |(_, q)| q);
        if query.split('&').any(|param| {
            let key = param.split_once('=').map_or(param, |(key, _)| key);
            URL_TLS_PARAMS.contains(&key)
        }) {
            return Err(
                "set TLS in the catalog's ssl_mode and ssl_root_cert fields, not in \
                 connection_url"
                    .into(),
            );
        }
        Ok(opts)
    }

    /// Checks the TLS settings (not the file `ssl_root_cert` names, which
    /// each node reads when it connects).
    pub fn validate_tls(&self) -> Result<(), String> {
        if self.ssl_mode == SslMode::VerifyCa {
            // mysql_async recognizes a name mismatch by an error text that
            // rustls no longer uses, so it would refuse every such server.
            return Err("ssl_mode verify-ca is not supported for mysql; use verify-full".into());
        }
        check_root_cert(self.ssl_mode, self.ssl_root_cert.as_deref())
    }

    /// The driver's TLS options for `ssl_mode`; `None` connects unencrypted.
    /// With them, the driver refuses a server that does not offer TLS.
    fn ssl_opts(&self, url: &Opts) -> Result<Option<SslOpts>, String> {
        self.validate_tls()?;
        if self.ssl_mode == SslMode::Disable {
            return Ok(None);
        }
        // The driver passes on the brackets of an IPv6 host, which no
        // certificate name has.
        let host = url.ip_or_hostname();
        let ip = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
        let ssl = SslOpts::default().with_danger_tls_hostname_override(ip.map(String::from));
        if !self.ssl_mode.verifies() {
            // The driver needs some root certificates even so; it does not
            // check against its bundled ones.
            return Ok(Some(ssl.with_danger_accept_invalid_certs(true)));
        }
        let roots = load_roots(self.ssl_root_cert.as_deref())?;
        Ok(Some(ssl.with_disable_built_in_roots(true).with_root_certs(
            roots.into_iter().map(|c| c.to_vec().into()).collect(),
        )))
    }

    /// The driver options, or an error that never contains the password.
    /// `encrypt` is whether to use TLS as `ssl_mode` asks; `false` is for
    /// the unencrypted attempt of `prefer`.
    pub(crate) fn driver_opts(&self, encrypt: bool) -> Result<Opts, String> {
        let url = self.parsed_url()?;
        let pool = PoolOpts::default()
            .with_constraints(
                PoolConstraints::new(0, self.max_connections.max(1))
                    .ok_or_else(|| "invalid max_connections".to_string())?,
            )
            // The session is never changed after `SESSION_SETUP`, so a
            // returned connection needs no COM_RESET_CONNECTION round trip.
            .with_reset_connection(false);
        let ssl = if encrypt { self.ssl_opts(&url)? } else { None };
        let mut builder = OptsBuilder::from_opts(url)
            .pool_opts(pool)
            .setup(SESSION_SETUP.to_vec())
            .prefer_socket(false)
            .ssl_opts(ssl);
        if let Some(user) = &self.user {
            builder = builder.user(Some(user.clone()));
        }
        if let Some(password) = &self.password {
            builder = builder.pass(Some(password.clone()));
        }
        Ok(builder.into())
    }

    /// How long opening one connection may take.
    pub(crate) fn connect_timeout(&self) -> Duration {
        Duration::from_secs(self.connect_timeout_secs)
    }

    /// Checks that `connection_url` parses and carries no password. The
    /// error never contains any part of the URL.
    pub fn validate_url(&self) -> Result<(), String> {
        self.parsed_url().map(|_| ())
    }

    /// `host:port/database` for logs (no credentials).
    pub fn display_target(&self) -> String {
        match self.parsed_url() {
            Ok(o) => format!(
                "{}:{}/{}",
                o.ip_or_hostname(),
                o.tcp_port(),
                o.db_name().unwrap_or_default()
            ),
            Err(_) => "<invalid connection_url>".into(),
        }
    }
}

impl fmt::Debug for MysqlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MysqlConfig")
            .field("target", &self.display_target())
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("max_connections", &self.max_connections)
            .field("split_min_rows", &self.split_min_rows)
            .field("max_splits", &self.max_splits)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("pool_wait_timeout_secs", &self.pool_wait_timeout_secs)
            .field(
                "domain_compaction_threshold",
                &self.domain_compaction_threshold,
            )
            .field(
                "aggregation_pushdown_enabled",
                &self.aggregation_pushdown_enabled,
            )
            .field("topn_pushdown_enabled", &self.topn_pushdown_enabled)
            .field("join_pushdown_enabled", &self.join_pushdown_enabled)
            .field("ssl_mode", &self.ssl_mode.as_str())
            .field("ssl_root_cert", &self.ssl_root_cert)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_the_password() {
        let mut c = MysqlConfig::new("mysql://bob@db.internal:3307/tpch");
        c.password = Some("hunter2".into());
        let dbg = format!("{c:?}");
        assert!(!dbg.contains("hunter2"), "{dbg}");
        assert!(dbg.contains("db.internal:3307/tpch"), "{dbg}");
    }

    #[test]
    fn user_and_password_override_the_url() {
        let mut c = MysqlConfig::new("mysql://bob@h:3307/db");
        assert_eq!(c.driver_opts(true).unwrap().user(), Some("bob"));
        c.user = Some("alice".into());
        c.password = Some("pw".into());
        let o = c.driver_opts(true).unwrap();
        assert_eq!(o.user(), Some("alice"));
        assert_eq!(o.pass(), Some("pw"));
        assert_eq!(o.tcp_port(), 3307);
        assert_eq!(o.db_name(), Some("db"));
        assert_eq!(o.setup(), SESSION_SETUP.map(String::from));
        assert!(!o.pool_opts().reset_connection());
    }

    #[test]
    fn ssl_mode_decides_the_driver_options() {
        let mut c = MysqlConfig::new("mysql://h/db");
        // `prefer`, the default: encrypted without checks, or not at all.
        let opts = c.driver_opts(true).unwrap();
        assert!(opts.ssl_opts().unwrap().accept_invalid_certs());
        assert!(c.driver_opts(false).unwrap().ssl_opts().is_none());
        c.connection_url = "mysql://[::1]:3307/db".into();
        let opts = c.driver_opts(true).unwrap();
        assert_eq!(
            opts.ssl_opts().unwrap().tls_hostname_override(),
            Some("::1")
        );
        c.ssl_mode = SslMode::Disable;
        assert!(c.driver_opts(true).unwrap().ssl_opts().is_none());
        c.ssl_mode = SslMode::Require;
        c.ssl_root_cert = Some("/missing/ca.pem".into());
        assert!(c.driver_opts(true).unwrap_err().contains("ssl_root_cert"));
        c.ssl_mode = SslMode::VerifyCa;
        assert!(c.driver_opts(true).unwrap_err().contains("verify-full"));
        c.ssl_mode = SslMode::VerifyFull;
        assert!(c.driver_opts(true).unwrap_err().contains("ca.pem"));
    }

    #[test]
    fn tls_parameters_in_the_url_name_the_field_to_use() {
        for url in [
            "mysql://h/db?require_ssl=true",
            "mysql://h/db?prefer_socket=false&verify_ca=false",
        ] {
            let e = MysqlConfig::new(url).validate_url().unwrap_err();
            assert!(e.contains("ssl_mode"), "{url}: {e}");
        }
    }

    #[test]
    fn display_target_defaults_the_port() {
        assert_eq!(
            MysqlConfig::new("mysql://h/db").display_target(),
            "h:3306/db"
        );
    }

    #[test]
    fn bad_urls_are_refused_without_echoing_them() {
        for url in [
            "postgresql://h/db",
            "MYSQL://h/db",
            "host=h password=hunter2",
            "mysql://u:hunter2@h/db",
            "mysql://u:hunter2@h:3306/db?prefer_socket=false",
            "mysql://h/db?password=hunter2",
            "mysql://h/db?unknown=hunter2",
            "mysql://[::1/db",
        ] {
            let c = MysqlConfig::new(url);
            let e = c.validate_url().unwrap_err();
            assert!(!e.contains("hunter2"), "{url}: {e}");
            assert_eq!(c.display_target(), "<invalid connection_url>", "{url}");
            assert!(!format!("{c:?}").contains("hunter2"));
        }
        assert!(MysqlConfig::new("mysql://u:p@h/db")
            .validate_url()
            .unwrap_err()
            .contains("password field"));
        for url in [
            "mysql://h/db",
            "mysql://u@h:3307/db",
            "mysql://127.0.0.1:3307",
            "mysql://[::1]:3307/db",
        ] {
            assert!(MysqlConfig::new(url).validate_url().is_ok(), "{url}");
        }
    }
}
