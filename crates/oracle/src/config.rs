use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use arneb_rdbms::tls::{check_root_cert, SslMode};
use oracledb::Config;
use percent_encoding::percent_decode_str;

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
/// Default scale of `NUMBER` columns that declare none.
pub const DEFAULT_UNCONSTRAINED_NUMERIC_SCALE: i8 = 10;

/// The listener's usual port, and the usual one of its TLS endpoint.
const DEFAULT_PORT: u16 = 1521;
const DEFAULT_TLS_PORT: u16 = 2484;

/// Connection and scan settings for one Oracle catalog.
#[derive(Clone)]
pub struct OracleConfig {
    /// `oracle://[user@]host[:port]/service`. It must not carry a password:
    /// that goes in [`password`](Self::password).
    pub connection_url: String,
    /// Database user; overrides one in the URL.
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
    /// A `NUMBER` column that declares neither precision nor scale is read
    /// as `DECIMAL(38, this)`.
    pub unconstrained_numeric_scale: i8,
    /// [`Disable`](SslMode::Disable) or [`VerifyFull`](SslMode::VerifyFull),
    /// the two the driver has. A listener takes TLS on a port of its own, so
    /// there is no trying both.
    pub ssl_mode: SslMode,
    /// PEM file with CA certificates that `verify-full` trusts besides the
    /// public ones.
    pub ssl_root_cert: Option<PathBuf>,
}

/// What `connection_url` says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) host: String,
    pub(crate) port: Option<u16>,
    pub(crate) service: String,
    user: Option<String>,
}

impl OracleConfig {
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
            unconstrained_numeric_scale: DEFAULT_UNCONSTRAINED_NUMERIC_SCALE,
            ssl_mode: SslMode::Disable,
            ssl_root_cert: None,
        }
    }

    /// The parsed URL, or an error that never contains any part of it.
    pub(crate) fn target(&self) -> Result<Target, String> {
        if !self.connection_url.starts_with("oracle://") {
            return Err("connection_url must start with oracle://".into());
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
        if url.query().is_some() || url.fragment().is_some() {
            return Err("connection_url takes no parameters (oracle://host:port/service)".into());
        }
        let host = match url.host() {
            // Without the URL's brackets around an IPv6 address.
            Some(url::Host::Ipv6(ip)) => ip.to_string(),
            Some(host) => host.to_string(),
            None => return Err(invalid()),
        };
        // Host and service become part of a connect descriptor, where a
        // parenthesis would start a parameter.
        let plain = |s: &str, more: &str| {
            s.chars()
                .all(|c| c.is_ascii_alphanumeric() || more.contains(c))
        };
        if host.is_empty() || !plain(&host, ".-_:") {
            return Err(invalid());
        }
        let service = url.path().trim_start_matches('/');
        if service.is_empty() {
            return Err("connection_url must name a service (oracle://host/service)".into());
        }
        if !plain(service, "._-$#") {
            return Err(invalid());
        }
        let user = percent_decode_str(url.username())
            .decode_utf8()
            .map_err(|_| invalid())?
            .into_owned();
        Ok(Target {
            host,
            port: url.port(),
            service: service.to_string(),
            user: (!user.is_empty()).then_some(user),
        })
    }

    /// Checks the TLS settings (not the file `ssl_root_cert` names, which
    /// each node reads when it connects).
    pub fn validate_tls(&self) -> Result<(), String> {
        if !matches!(self.ssl_mode, SslMode::Disable | SslMode::VerifyFull) {
            return Err(format!(
                "ssl_mode {} is not supported for oracle; use disable or verify-full",
                self.ssl_mode
            ));
        }
        check_root_cert(self.ssl_mode, self.ssl_root_cert.as_deref())
    }

    /// The driver's configuration, or an error that never contains the
    /// password.
    pub(crate) fn driver_config(&self) -> Result<Config, String> {
        self.validate_tls()?;
        let target = self.target()?;
        let protocol = match self.ssl_mode {
            SslMode::Disable => "tcp",
            _ => "tcps",
        };
        // EXPIRE_TIME turns on TCP keepalive, so that a server that is gone
        // fails a statement instead of leaving it waiting.
        let descriptor = format!(
            "(DESCRIPTION=(EXPIRE_TIME=1)(ADDRESS=(PROTOCOL={protocol})(HOST={})(PORT={}))\
             (CONNECT_DATA=(SERVICE_NAME={})))",
            target.host,
            self.port(&target),
            target.service
        );
        let user = self.user.clone().or(target.user).unwrap_or_default();
        Config::default()
            .set_credentials(&user, self.password.as_deref().unwrap_or_default())
            .set_transport_connect_timeout(Some(self.connect_timeout()))
            .set_connect_string(&descriptor)
            .and_then(|c| c.set_program("arneb"))
            .map_err(|e| e.to_string())
    }

    fn port(&self, target: &Target) -> u16 {
        target.port.unwrap_or(match self.ssl_mode {
            SslMode::Disable => DEFAULT_PORT,
            _ => DEFAULT_TLS_PORT,
        })
    }

    /// How long opening one connection may take.
    pub(crate) fn connect_timeout(&self) -> Duration {
        Duration::from_secs(self.connect_timeout_secs)
    }

    /// Checks that `connection_url` parses, names a service and carries no
    /// password. The error never contains any part of the URL.
    pub fn validate_url(&self) -> Result<(), String> {
        self.target().map(|_| ())
    }

    /// `host:port/service` for logs (no credentials).
    pub fn display_target(&self) -> String {
        match self.target() {
            Ok(t) if t.host.contains(':') => {
                format!("[{}]:{}/{}", t.host, self.port(&t), t.service)
            }
            Ok(t) => format!("{}:{}/{}", t.host, self.port(&t), t.service),
            Err(_) => "<invalid connection_url>".into(),
        }
    }
}

impl fmt::Debug for OracleConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("OracleConfig")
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
                "unconstrained_numeric_scale",
                &self.unconstrained_numeric_scale,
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
        OracleConfig::new(url).target()
    }

    #[test]
    fn urls() {
        let t = target("oracle://app@db.internal:1522/sales.example.com").unwrap();
        assert_eq!((t.host.as_str(), t.port), ("db.internal", Some(1522)));
        assert_eq!(t.service, "sales.example.com");
        assert_eq!(t.user.as_deref(), Some("app"));
        let mut c = OracleConfig::new("oracle://h/FREEPDB1");
        assert_eq!(c.display_target(), "h:1521/FREEPDB1");
        c.ssl_mode = SslMode::VerifyFull;
        assert_eq!(c.display_target(), "h:2484/FREEPDB1");
        let v6 = OracleConfig::new("oracle://[::1]:1522/x");
        assert_eq!(v6.display_target(), "[::1]:1522/x");
        assert!(v6.driver_config().is_ok());
    }

    #[test]
    fn bad_urls_are_refused_without_echoing_them() {
        for url in [
            "mysql://h/db",
            "ORACLE://h/db",
            "app/hunter2@h/db",
            "oracle://u:hunter2@h/db",
            "oracle://h/db?password=hunter2",
            "oracle://h",
            "oracle://h/",
            "oracle:///db",
            "oracle://h/a/b",
            "oracle://h/a)(SECURITY=hunter2",
            "oracle://h)(PORT=1/hunter2",
            "oracle://[::1/db",
        ] {
            let c = OracleConfig::new(url);
            let e = c.validate_url().expect_err(url);
            assert!(!e.contains("hunter2"), "{url}: {e}");
            assert_eq!(c.display_target(), "<invalid connection_url>", "{url}");
            assert!(!format!("{c:?}").contains("hunter2"));
        }
        let e = target("oracle://u:p@h/db").unwrap_err();
        assert!(e.contains("password field"), "{e}");
        assert!(target("oracle://h").unwrap_err().contains("service"));
    }

    #[test]
    fn debug_redacts_the_password() {
        let mut c = OracleConfig::new("oracle://bob@h/db");
        c.password = Some("hunter2".into());
        assert!(!format!("{c:?}").contains("hunter2"));
        assert!(!format!("{:?}", c.driver_config().unwrap()).contains("hunter2"));
    }

    #[test]
    fn tls_settings() {
        let mut c = OracleConfig::new("oracle://h/db");
        let descriptor = |c: &OracleConfig| c.driver_config().unwrap().get_connect_descriptor();
        assert!(!descriptor(&c).contains("=tcps"));
        for mode in [SslMode::Prefer, SslMode::Require, SslMode::VerifyCa] {
            c.ssl_mode = mode;
            let e = c.driver_config().unwrap_err();
            assert!(
                e.contains(mode.as_str()) && e.contains("verify-full"),
                "{e}"
            );
        }
        c.ssl_mode = SslMode::Disable;
        c.ssl_root_cert = Some("/missing/ca.pem".into());
        assert!(c.validate_tls().unwrap_err().contains("ssl_root_cert"));
        c.ssl_mode = SslMode::VerifyFull;
        let descriptor = descriptor(&c);
        assert!(
            descriptor.contains("tcps") && descriptor.contains("2484"),
            "{descriptor}"
        );
    }
}
