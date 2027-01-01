use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use arneb_rdbms::tls::{check_root_cert, SslMode};

/// Default number of concurrent requests per catalog per node.
pub const DEFAULT_MAX_CONNECTIONS: usize = 16;
/// Default minimum number of messages per split.
pub const DEFAULT_SPLIT_MIN_ROWS: u64 = 500_000;
/// Default maximum number of splits per topic.
pub const DEFAULT_MAX_SPLITS: usize = 16;
/// Default limit, in seconds, on opening one connection.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
/// Default limit, in seconds, on waiting for a free connection.
pub const DEFAULT_POOL_WAIT_TIMEOUT_SECS: u64 = 60;

const DEFAULT_PORT: u16 = 9092;
const SCHEME: &str = "kafka://";

/// How a user proves its password to the brokers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanism {
    /// The password itself is sent.
    Plain,
    /// SCRAM with SHA-256: the password is never sent.
    ScramSha256,
    /// SCRAM with SHA-512: the password is never sent.
    ScramSha512,
}

impl SaslMechanism {
    /// The name used in the configuration and by Kafka.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

impl FromStr for SaslMechanism {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        [Self::Plain, Self::ScramSha256, Self::ScramSha512]
            .into_iter()
            .find(|m| m.as_str().eq_ignore_ascii_case(s))
            .ok_or_else(|| "sasl_mechanism must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512".into())
    }
}

/// Connection and scan settings for one Kafka catalog.
#[derive(Clone)]
pub struct KafkaConfig {
    /// `kafka://host[:port][,host[:port]…]`: the bootstrap servers. It must
    /// not carry credentials: those go in [`user`](Self::user) and
    /// [`password`](Self::password).
    pub connection_url: String,
    /// SASL user. Unset: no authentication.
    pub user: Option<String>,
    /// SASL password. Never logged.
    pub password: Option<String>,
    /// How to authenticate; required with a user.
    pub sasl_mechanism: Option<SaslMechanism>,
    /// TLS to the brokers. Kafka cannot negotiate it, so
    /// [`SslMode::Prefer`] is refused; default [`SslMode::Disable`].
    pub ssl_mode: SslMode,
    /// PEM file with the CA certificates a verifying mode trusts.
    pub ssl_root_cert: Option<PathBuf>,
    /// Base URLs of a Confluent-compatible schema registry, separated by
    /// commas and without credentials. Unset: messages are read as text.
    pub schema_registry_url: Option<String>,
    /// User for the registry (HTTP basic authentication).
    pub schema_registry_user: Option<String>,
    /// Password for the registry. Never logged.
    pub schema_registry_password: Option<String>,
    /// PEM file with the CA certificates trusted for the registry instead of
    /// the system's.
    pub schema_registry_ssl_root_cert: Option<PathBuf>,
    /// Concurrent requests per node.
    pub max_connections: usize,
    /// Minimum number of messages per split.
    pub split_min_rows: u64,
    /// Maximum number of splits per topic.
    pub max_splits: usize,
    /// Seconds allowed to open one connection.
    pub connect_timeout_secs: u64,
    /// Seconds a request waits for one of the
    /// [`max_connections`](Self::max_connections) before it fails.
    pub pool_wait_timeout_secs: u64,
}

impl KafkaConfig {
    /// A config with defaults for everything but the URL.
    pub fn new(connection_url: impl Into<String>) -> Self {
        Self {
            connection_url: connection_url.into(),
            user: None,
            password: None,
            sasl_mechanism: None,
            ssl_mode: SslMode::Disable,
            ssl_root_cert: None,
            schema_registry_url: None,
            schema_registry_user: None,
            schema_registry_password: None,
            schema_registry_ssl_root_cert: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            split_min_rows: DEFAULT_SPLIT_MIN_ROWS,
            max_splits: DEFAULT_MAX_SPLITS,
            connect_timeout_secs: DEFAULT_CONNECT_TIMEOUT_SECS,
            pool_wait_timeout_secs: DEFAULT_POOL_WAIT_TIMEOUT_SECS,
        }
    }

    /// The bootstrap servers, or an error that never contains any part of
    /// the URL.
    pub(crate) fn servers(&self) -> Result<Vec<(String, u16)>, String> {
        let url = &self.connection_url;
        let list = url
            .get(..SCHEME.len())
            .filter(|s| s.eq_ignore_ascii_case(SCHEME))
            .map(|s| &url[s.len()..])
            .ok_or("connection_url must start with kafka://")?;
        if list.contains('@') {
            return Err(
                "connection_url must not carry credentials; set the catalog's user and \
                 password fields (or ARNEB_CATALOG_<NAME>_PASSWORD)"
                    .into(),
            );
        }
        if list.contains(['/', '?', '#']) {
            return Err("connection_url must not have a path, query or fragment".into());
        }
        list.split(',')
            .map(|server| parse_server(server.trim()))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                "invalid connection_url: expected kafka://host[:port][,host[:port]...]".into()
            })
    }

    /// Checks that `connection_url` parses and carries no credentials. The
    /// error never contains any part of the URL.
    pub fn validate_url(&self) -> Result<(), String> {
        self.servers().map(|_| ())
    }

    /// The schema registry's servers, or an error that never contains any
    /// part of the URL. None without a registry.
    pub(crate) fn registry_servers(&self) -> Result<Vec<reqwest::Url>, String> {
        let Some(list) = &self.schema_registry_url else {
            return Ok(Vec::new());
        };
        list.split(',')
            .map(|server| {
                let url = reqwest::Url::parse(server.trim())
                    .ok()
                    .filter(|u| matches!(u.scheme(), "http" | "https") && u.has_host())
                    .ok_or("schema_registry_url must be http[s]://host[:port][,...]")?;
                if !url.username().is_empty() || url.password().is_some() || server.contains('@') {
                    return Err("schema_registry_url must not carry credentials; set \
                                schema_registry_user and schema_registry_password"
                        .into());
                }
                if url.query().is_some() || url.fragment().is_some() {
                    return Err("schema_registry_url must not have a query or fragment".into());
                }
                Ok(url)
            })
            .collect()
    }

    /// Checks the schema registry's settings (not the file that
    /// `schema_registry_ssl_root_cert` names). The error never contains any
    /// part of the URL.
    pub fn validate_registry(&self) -> Result<(), String> {
        let servers = self.registry_servers()?;
        if self.schema_registry_user.is_some() != self.schema_registry_password.is_some() {
            return Err(
                "schema_registry_user and schema_registry_password must be set together".into(),
            );
        }
        for (set, field) in [
            (self.schema_registry_user.is_some(), "schema_registry_user"),
            (
                self.schema_registry_ssl_root_cert.is_some(),
                "schema_registry_ssl_root_cert",
            ),
        ] {
            if set && servers.is_empty() {
                return Err(format!("{field} needs schema_registry_url"));
            }
        }
        Ok(())
    }

    /// Whether the registry's password goes over an unencrypted connection.
    pub(crate) fn sends_registry_password_in_clear(&self) -> bool {
        self.schema_registry_password.is_some()
            && self
                .registry_servers()
                .is_ok_and(|servers| servers.iter().any(|s| s.scheme() == "http"))
    }

    /// Checks the TLS and SASL settings (not the file `ssl_root_cert` names,
    /// which each node reads when it connects).
    pub fn validate_security(&self) -> Result<(), String> {
        if self.ssl_mode == SslMode::Prefer {
            return Err(
                "ssl_mode prefer is not supported for kafka: a listener either uses TLS or \
                 does not; use disable, require, verify-ca or verify-full"
                    .into(),
            );
        }
        check_root_cert(self.ssl_mode, self.ssl_root_cert.as_deref())?;
        match (&self.user, &self.password, self.sasl_mechanism) {
            (None, None, None) | (Some(_), Some(_), Some(_)) => Ok(()),
            _ => Err("user, password and sasl_mechanism must be set together".into()),
        }
    }

    /// Whether the password itself goes over an unencrypted connection.
    pub(crate) fn sends_password_in_clear(&self) -> bool {
        self.ssl_mode == SslMode::Disable && self.sasl_mechanism == Some(SaslMechanism::Plain)
    }

    /// `host:port,…` for logs (no credentials).
    pub fn display_target(&self) -> String {
        match self.servers() {
            Ok(servers) => servers
                .iter()
                .map(|(host, port)| display_server(host, *port))
                .collect::<Vec<_>>()
                .join(","),
            Err(_) => "<invalid connection_url>".into(),
        }
    }
}

/// `host:port`, with the brackets of an IPv6 address.
pub(crate) fn display_server(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// `host`, `host:port`, `[v6]` or `[v6]:port`; the host without brackets.
fn parse_server(server: &str) -> Option<(String, u16)> {
    let (host, port) = match server.strip_prefix('[') {
        Some(rest) => {
            let (host, port) = rest.split_once(']')?;
            host.parse::<std::net::Ipv6Addr>().ok()?;
            match port {
                "" => (host, None),
                port => (host, Some(port.strip_prefix(':')?)),
            }
        }
        None => match server.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (server, None),
        },
    };
    if host.is_empty() || host.contains(char::is_whitespace) {
        return None;
    }
    let port = match port {
        Some(port) => port.parse().ok().filter(|p| *p != 0)?,
        None => DEFAULT_PORT,
    };
    Some((host.to_string(), port))
}

impl fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("target", &self.display_target())
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("ssl_mode", &self.ssl_mode.as_str())
            .field("ssl_root_cert", &self.ssl_root_cert)
            .field(
                "schema_registry",
                &self
                    .registry_servers()
                    .map(|s| s.iter().map(ToString::to_string).collect::<Vec<_>>())
                    .unwrap_or_else(|_| vec!["<invalid schema_registry_url>".into()]),
            )
            .field("schema_registry_user", &self.schema_registry_user)
            .field(
                "schema_registry_password",
                &self.schema_registry_password.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "schema_registry_ssl_root_cert",
                &self.schema_registry_ssl_root_cert,
            )
            .field("max_connections", &self.max_connections)
            .field("split_min_rows", &self.split_min_rows)
            .field("max_splits", &self.max_splits)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("pool_wait_timeout_secs", &self.pool_wait_timeout_secs)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn servers_are_parsed() {
        let servers = |url: &str| KafkaConfig::new(url).servers();
        assert_eq!(
            servers("kafka://a, b:9093,[::1]:9094,[fe80::1]").unwrap(),
            [
                ("a".to_string(), 9092),
                ("b".to_string(), 9093),
                ("::1".to_string(), 9094),
                ("fe80::1".to_string(), 9092),
            ]
        );
        assert_eq!(
            KafkaConfig::new("KAFKA://a,[::1]:9094").display_target(),
            "a:9092,[::1]:9094"
        );
        for bad in [
            "a:9092",
            "kafka://",
            "kafka://a,",
            "kafka://a:",
            "kafka://a:0",
            "kafka://a:70000",
            "kafka://::1",
            "kafka://[nope]:1",
            "kafka://a:9092/topic",
            "kafka://a b",
            "http://a",
        ] {
            assert!(servers(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn credentials_are_refused_and_never_shown() {
        let mut c = KafkaConfig::new("kafka://bob:hunter2@h:9092");
        let e = c.validate_url().unwrap_err();
        assert!(e.contains("credentials") && !e.contains("hunter2"), "{e}");
        c.password = Some("hunter2".into());
        let dbg = format!("{c:?}");
        assert!(!dbg.contains("hunter2"), "{dbg}");
    }

    #[test]
    fn security_settings_go_together() {
        let mut c = KafkaConfig::new("kafka://h");
        assert!(c.validate_security().is_ok());
        c.user = Some("u".into());
        assert!(c.validate_security().is_err());
        c.password = Some("p".into());
        let e = c.validate_security().unwrap_err();
        assert!(e.contains("sasl_mechanism"), "{e}");
        c.sasl_mechanism = Some("scram-sha-512".parse().unwrap());
        assert!(c.validate_security().is_ok());
        assert!(!c.sends_password_in_clear());
        c.sasl_mechanism = Some(SaslMechanism::Plain);
        assert!(c.sends_password_in_clear());
        c.ssl_mode = SslMode::Prefer;
        assert!(c.validate_security().unwrap_err().contains("prefer"));
        assert!("GSSAPI".parse::<SaslMechanism>().is_err());
    }
}
