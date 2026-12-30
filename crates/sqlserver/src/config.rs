use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use arneb_rdbms::tls::{check_root_cert, load_roots, SslMode};
use percent_encoding::percent_decode_str;
use tiberius::{AuthMethod, Config, EncryptionLevel};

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

/// The port of a default instance.
const DEFAULT_PORT: u16 = 1433;

/// Connection and scan settings for one SQL Server catalog.
#[derive(Clone)]
pub struct SqlServerConfig {
    /// `sqlserver://[user@]host[:port]/database`. It must not carry a
    /// password: that goes in [`password`](Self::password).
    pub connection_url: String,
    /// SQL login; overrides one in the URL.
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
    /// Read under `SNAPSHOT` isolation when the database allows it.
    pub snapshot_isolation_enabled: bool,
    /// How connections are encrypted (not
    /// [`VerifyCa`](SslMode::VerifyCa), which the driver cannot do).
    pub ssl_mode: SslMode,
    /// PEM file with CA certificates that `verify-full` trusts besides the
    /// system's.
    pub ssl_root_cert: Option<PathBuf>,
}

/// What `connection_url` says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) database: String,
    user: Option<String>,
}

impl SqlServerConfig {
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
            snapshot_isolation_enabled: true,
            ssl_mode: SslMode::default(),
            ssl_root_cert: None,
        }
    }

    /// The parsed URL, or an error that never contains any part of it.
    pub(crate) fn target(&self) -> Result<Target, String> {
        if !self.connection_url.starts_with("sqlserver://") {
            return Err("connection_url must start with sqlserver://".into());
        }
        let invalid = || "invalid connection_url".to_string();
        let url = url::Url::parse(&self.connection_url).map_err(|_| invalid())?;
        if url.password().is_some() {
            return Err(
                "connection_url must not carry a password; set the catalog's \
                        password field (or ARNEB_CATALOG_<NAME>_PASSWORD)"
                    .into(),
            );
        }
        if url.query().is_some() || url.fragment().is_some() || self.connection_url.contains(';') {
            return Err(
                "connection_url takes no parameters (sqlserver://host:port/database)".into(),
            );
        }
        let decode = |s: &str| {
            percent_decode_str(s)
                .decode_utf8()
                .map(|s| s.into_owned())
                .map_err(|_| invalid())
        };
        let host = match url.host() {
            // Certificates and sockets want an IPv6 address without the
            // URL's brackets.
            Some(url::Host::Ipv6(ip)) => ip.to_string(),
            Some(host) => decode(&host.to_string())?,
            None => return Err(invalid()),
        };
        if host.contains('\\') {
            return Err(
                "connection_url must name the port of a named instance, not the instance".into(),
            );
        }
        let database = decode(url.path().trim_start_matches('/'))?;
        if host.is_empty() || database.contains('/') {
            return Err(invalid());
        }
        if database.is_empty() {
            return Err("connection_url must name a database (sqlserver://host/database)".into());
        }
        let user = decode(url.username())?;
        Ok(Target {
            host,
            port: url.port().unwrap_or(DEFAULT_PORT),
            database,
            user: (!user.is_empty()).then_some(user),
        })
    }

    /// Checks the TLS settings (not the file `ssl_root_cert` names, which
    /// each node reads when it connects).
    pub fn validate_tls(&self) -> Result<(), String> {
        if self.ssl_mode == SslMode::VerifyCa {
            return Err(
                "ssl_mode verify-ca is not supported for sqlserver; use verify-full".into(),
            );
        }
        check_root_cert(self.ssl_mode, self.ssl_root_cert.as_deref())
    }

    /// The driver's configuration, or an error that never contains the
    /// password. `encrypt` is whether to use TLS as `ssl_mode` asks; `false`
    /// is for the unencrypted attempt of `prefer`.
    pub(crate) fn driver_config(&self, encrypt: bool) -> Result<Config, String> {
        self.validate_tls()?;
        let target = self.target()?;
        let user = self.user.clone().or(target.user);
        let mut config = Config::new();
        config.host(&target.host);
        config.port(target.port);
        config.database(&target.database);
        config.application_name("arneb");
        config.authentication(AuthMethod::sql_server(
            user.unwrap_or_default(),
            self.password.clone().unwrap_or_default(),
        ));
        // `connect` has its own limit, which also covers the TCP connection.
        config.handshake_timeout(None);
        // A statement may think for as long as it needs to before its first
        // row.
        config.command_timeout(None);
        if !encrypt || self.ssl_mode == SslMode::Disable {
            config.encryption(EncryptionLevel::NotSupported);
            return Ok(config);
        }
        config.encryption(EncryptionLevel::Required);
        if !self.ssl_mode.verifies() {
            config.trust_cert();
        } else if let Some(path) = &self.ssl_root_cert {
            for cert in load_roots(Some(path))? {
                config.trust_cert_ca_bundle(cert.to_vec());
            }
        }
        Ok(config)
    }

    /// How long opening one connection may take.
    pub(crate) fn connect_timeout(&self) -> Duration {
        Duration::from_secs(self.connect_timeout_secs)
    }

    /// Checks that `connection_url` parses, names a database and carries no
    /// password. The error never contains any part of the URL.
    pub fn validate_url(&self) -> Result<(), String> {
        self.target().map(|_| ())
    }

    /// `host:port/database` for logs (no credentials).
    pub fn display_target(&self) -> String {
        match self.target() {
            Ok(t) if t.host.contains(':') => format!("[{}]:{}/{}", t.host, t.port, t.database),
            Ok(t) => format!("{}:{}/{}", t.host, t.port, t.database),
            Err(_) => "<invalid connection_url>".into(),
        }
    }
}

impl fmt::Debug for SqlServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlServerConfig")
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
                "snapshot_isolation_enabled",
                &self.snapshot_isolation_enabled,
            )
            .field("ssl_mode", &self.ssl_mode.as_str())
            .field("ssl_root_cert", &self.ssl_root_cert)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(url: &str) -> Result<Target, String> {
        SqlServerConfig::new(url).target()
    }

    #[test]
    fn urls() {
        let t = target("sqlserver://app@db.internal:1444/sales").unwrap();
        assert_eq!((t.host.as_str(), t.port), ("db.internal", 1444));
        assert_eq!(t.database, "sales");
        assert_eq!(t.user.as_deref(), Some("app"));
        let t = target("sqlserver://h/My%20Shop").unwrap();
        assert_eq!((t.port, t.database.as_str()), (1433, "My Shop"));
        assert_eq!(t.user, None);
        let v6 = SqlServerConfig::new("sqlserver://[::1]:1434/db");
        assert_eq!(v6.target().unwrap().host, "::1");
        assert_eq!(v6.display_target(), "[::1]:1434/db");
    }

    #[test]
    fn bad_urls_are_refused_without_echoing_them() {
        for url in [
            "mysql://h/db",
            "SQLSERVER://h/db",
            "Server=h;Password=hunter2",
            "sqlserver://u:hunter2@h/db",
            "sqlserver://h/db?password=hunter2",
            "sqlserver://h;password=hunter2/db",
            "sqlserver://h/db;password=hunter2",
            "sqlserver://h",
            "sqlserver://h/",
            "sqlserver:///db",
            "sqlserver://h/a/b",
            "sqlserver://h\\inst/db",
            "sqlserver://[::1/db",
        ] {
            let c = SqlServerConfig::new(url);
            let e = c.validate_url().expect_err(url);
            assert!(!e.contains("hunter2"), "{url}: {e}");
            assert_eq!(c.display_target(), "<invalid connection_url>", "{url}");
            assert!(!format!("{c:?}").contains("hunter2"));
        }
        let e = target("sqlserver://u:p@h/db").unwrap_err();
        assert!(e.contains("password field"), "{e}");
        assert!(target("sqlserver://h").unwrap_err().contains("database"));
    }

    #[test]
    fn debug_redacts_the_password() {
        let mut c = SqlServerConfig::new("sqlserver://bob@h/db");
        c.password = Some("hunter2".into());
        assert!(!format!("{c:?}").contains("hunter2"));
        assert!(!format!("{:?}", c.driver_config(true).unwrap()).contains("hunter2"));
    }

    #[test]
    fn tls_settings() {
        let mut c = SqlServerConfig::new("sqlserver://h/db");
        c.ssl_mode = SslMode::VerifyCa;
        assert!(c.validate_tls().unwrap_err().contains("verify-full"));
        c.ssl_mode = SslMode::Require;
        c.ssl_root_cert = Some("/missing/ca.pem".into());
        assert!(c.validate_tls().unwrap_err().contains("ssl_root_cert"));
        c.ssl_mode = SslMode::VerifyFull;
        assert!(c.driver_config(true).unwrap_err().contains("ca.pem"));
    }
}
