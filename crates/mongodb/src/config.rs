use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use mongodb::options::{ClientOptions, ConnectionString, Tls};

/// Default number of connections per server of the cluster, per node.
pub const DEFAULT_MAX_CONNECTIONS: usize = 8;
/// Default limit, in seconds, on opening one connection.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
/// Default number of documents per scan partition below which a collection
/// is not split further.
pub const DEFAULT_SPLIT_MIN_ROWS: u64 = 100_000;
/// Default limit on the scan partitions of one collection.
pub const DEFAULT_MAX_SPLITS: usize = 16;
/// Default length past which an `IN` list is sent as a range.
pub const DEFAULT_DOMAIN_COMPACTION_THRESHOLD: usize = 1000;
/// Default number of documents read to find out a collection's columns.
pub const DEFAULT_SCHEMA_SAMPLE_SIZE: usize = 1000;

/// The options a `connection_url` may have, in lower case. Not among them:
/// those with a secret, those that turn certificate checks off, those with a
/// catalog field of their own and those that matter only for writes.
const URL_OPTIONS: &[&str] = &[
    "appname",
    "authmechanism",
    "authsource",
    "directconnection",
    "heartbeatfrequencyms",
    "loadbalanced",
    "localthresholdms",
    "maxidletimems",
    "maxstalenessseconds",
    "minpoolsize",
    "readconcernlevel",
    "readpreference",
    "readpreferencetags",
    "replicaset",
    "retryreads",
    "retrywrites",
    "serverselectiontimeoutms",
    "srvmaxhosts",
    "srvservicename",
    "ssl",
    "tls",
    "w",
];

/// Connection and scan settings for one MongoDB catalog.
#[derive(Clone)]
pub struct MongodbConfig {
    /// `mongodb://host:27017[,host:27017...][/?options]` or
    /// `mongodb+srv://name[/?options]`. It must not carry credentials: those
    /// go in [`user`](Self::user) and [`password`](Self::password).
    pub connection_url: String,
    /// User name.
    pub user: Option<String>,
    /// The user's password. Never logged.
    pub password: Option<String>,
    /// PEM file with the CA certificates to trust instead of Mozilla's.
    pub ssl_root_cert: Option<PathBuf>,
    /// Connections per server of the cluster, per node.
    pub max_connections: usize,
    /// Seconds allowed to open one connection, and to find a server that
    /// answers unless the URL has a `serverSelectionTimeoutMS`.
    pub connect_timeout_secs: u64,
    /// Documents per scan partition below which a collection is not split
    /// further.
    pub split_min_rows: u64,
    /// Scan partitions per collection at most.
    pub max_splits: usize,
    /// An `IN` list with more values than this is sent as the range of its
    /// values.
    pub domain_compaction_threshold: usize,
    /// Documents read to find out a collection's columns.
    pub schema_sample_size: usize,
}

impl MongodbConfig {
    /// A config with defaults for everything but the URL.
    pub fn new(connection_url: impl Into<String>) -> Self {
        Self {
            connection_url: connection_url.into(),
            user: None,
            password: None,
            ssl_root_cert: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            connect_timeout_secs: DEFAULT_CONNECT_TIMEOUT_SECS,
            split_min_rows: DEFAULT_SPLIT_MIN_ROWS,
            max_splits: DEFAULT_MAX_SPLITS,
            domain_compaction_threshold: DEFAULT_DOMAIN_COMPACTION_THRESHOLD,
            schema_sample_size: DEFAULT_SCHEMA_SAMPLE_SIZE,
        }
    }

    /// The parsed URL, or an error that never contains a password.
    fn parsed_url(&self) -> Result<ConnectionString, String> {
        let url = &self.connection_url;
        if !["mongodb://", "mongodb+srv://"]
            .iter()
            .any(|scheme| url.starts_with(scheme))
        {
            return Err("connection_url must start with mongodb:// or mongodb+srv://".into());
        }
        if url.contains('@') {
            return Err(
                "connection_url must not carry credentials; set the catalog's user and \
                 password fields (or ARNEB_CATALOG_<NAME>_PASSWORD)"
                    .into(),
            );
        }
        let options = url.split_once('?').map_or("", |(_, options)| options);
        for option in options.split('&').filter(|o| !o.is_empty()) {
            // Not the value: it may be a secret.
            let name = option.split('=').next().unwrap_or_default();
            if !URL_OPTIONS.contains(&name.to_ascii_lowercase().as_str()) {
                return Err(format!(
                    "option '{name}' of connection_url is not supported"
                ));
            }
        }
        // The driver takes an authMechanism only together with a user.
        ConnectionString::parse(with_credentials(url, "user", "password"))
            .map_err(|e| format!("invalid connection_url: {}", e.kind))
    }

    /// Checks the URL by itself. The error never contains a password.
    pub fn validate_url(&self) -> Result<(), String> {
        self.parsed_url().map(|_| ())
    }

    /// Checks the URL and the settings that depend on it. The error never
    /// contains a password.
    pub fn validate(&self) -> Result<(), String> {
        let url = self.parsed_url()?;
        if self.ssl_root_cert.is_some() && !self.uses_tls(&url) {
            return Err("ssl_root_cert needs tls=true in connection_url".into());
        }
        if self.user.is_some() != self.password.is_some() {
            return Err("user and password go together".into());
        }
        Ok(())
    }

    fn uses_tls(&self, url: &ConnectionString) -> bool {
        match &url.tls {
            Some(tls) => matches!(tls, Tls::Enabled(_)),
            None => self.connection_url.starts_with("mongodb+srv://"),
        }
    }

    /// The URL for logs (it holds no credentials).
    pub fn display_target(&self) -> String {
        match self.parsed_url() {
            Ok(_) => self.connection_url.clone(),
            Err(_) => "<invalid connection_url>".into(),
        }
    }

    /// Whether the password would cross the network unencrypted. SCRAM, the
    /// default, never sends it.
    pub(crate) fn sends_password_in_clear(&self) -> bool {
        self.connection_url
            .to_ascii_lowercase()
            .contains("authmechanism=plain")
            && self.password.is_some()
            && self.parsed_url().is_ok_and(|url| !self.uses_tls(&url))
    }

    /// The driver's options. Resolves the name of a `mongodb+srv://` URL.
    pub(crate) async fn client_options(&self) -> Result<ClientOptions, String> {
        self.validate()?;
        let mut options = match (&self.user, &self.password) {
            (Some(user), Some(password)) => {
                // The driver fills in the mechanism's defaults only for
                // credentials in the URL.
                ClientOptions::parse(with_credentials(&self.connection_url, user, password)).await
            }
            _ => ClientOptions::parse(&self.connection_url).await,
        }
        .map_err(|e| {
            let e = e.kind.to_string();
            // Nothing in it should have the password, but it is the driver's.
            match &self.password {
                Some(p) if e.contains(p.as_str()) || e.contains(&percent_encode(p)) => {
                    "invalid user, password or connection_url".to_string()
                }
                _ => e,
            }
        })?;
        let timeout = Duration::from_secs(self.connect_timeout_secs);
        options.connect_timeout = Some(timeout);
        options.server_selection_timeout.get_or_insert(timeout);
        options.max_pool_size = Some(u32::try_from(self.max_connections).unwrap_or(u32::MAX));
        options.app_name.get_or_insert_with(|| "arneb".into());
        if let (Some(ca), Some(Tls::Enabled(tls))) = (&self.ssl_root_cert, &mut options.tls) {
            tls.ca_file_path = Some(ca.clone());
        }
        Ok(options)
    }
}

/// A URL that has a scheme and no credentials, with these.
fn with_credentials(url: &str, user: &str, password: &str) -> String {
    let (scheme, rest) = url.split_once("://").unwrap_or(("mongodb", url));
    let (user, password) = (percent_encode(user), percent_encode(password));
    format!("{scheme}://{user}:{password}@{rest}")
}

fn percent_encode(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b if b.is_ascii_alphanumeric() => char::from(b).to_string(),
            b => format!("%{b:02X}"),
        })
        .collect()
}

impl fmt::Debug for MongodbConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MongodbConfig")
            .field("target", &self.display_target())
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("ssl_root_cert", &self.ssl_root_cert)
            .field("max_connections", &self.max_connections)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("split_min_rows", &self.split_min_rows)
            .field("max_splits", &self.max_splits)
            .field(
                "domain_compaction_threshold",
                &self.domain_compaction_threshold,
            )
            .field("schema_sample_size", &self.schema_sample_size)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_with_secrets_are_refused_without_echoing_them() {
        for url in [
            "mongodb://app:hunter2@h",
            "mongodb+srv://app:hunter2@h",
            "mongodb://h/?tlsCertificateKeyFilePassword=hunter2",
            "mongodb://h/?proxyPassword=hunter2",
            "mongodb://h/?authMechanismProperties=AWS_SESSION_TOKEN:hunter2",
            "postgresql://app:hunter2@h",
        ] {
            let mut c = MongodbConfig::new(url);
            c.password = Some("hunter2".into());
            let e = c.validate().unwrap_err();
            assert!(!e.contains("hunter2"), "{url}: {e}");
            assert!(!format!("{c:?}").contains("hunter2"));
        }
    }

    #[test]
    fn urls() {
        for url in [
            "mongodb://h",
            "mongodb://a:27017,b:27018/?replicaSet=rs0&readPreference=secondaryPreferred",
            "mongodb+srv://cluster.example.net/?authSource=admin",
            "mongodb://h/shop?tls=true",
        ] {
            assert_eq!(MongodbConfig::new(url).validate(), Ok(()), "{url}");
        }
        for (url, wanted) in [
            ("mongodb://", "invalid"),
            ("mongodb://h/?tlsInsecure=true", "tlsInsecure"),
            ("mongodb://h/?maxPoolSize=3", "maxPoolSize"),
            ("mongodb://h/?readPreference=sometimes", "invalid"),
        ] {
            let e = MongodbConfig::new(url).validate().unwrap_err();
            assert!(e.contains(wanted), "{url}: {e}");
        }
    }

    #[test]
    fn settings_that_would_be_ignored_are_refused() {
        let mut c = MongodbConfig::new("mongodb://h");
        c.ssl_root_cert = Some("/ca.pem".into());
        assert!(c.validate().unwrap_err().contains("ssl_root_cert"));
        for url in ["mongodb://h/?tls=true", "mongodb+srv://c.example.net"] {
            c.connection_url = url.into();
            assert_eq!(c.validate(), Ok(()), "{url}");
        }
        c.user = Some("app".into());
        assert!(c.validate().unwrap_err().contains("password"));
    }

    #[tokio::test]
    async fn credentials_and_settings_reach_the_driver() {
        let mut c = MongodbConfig::new("mongodb://h/shop?tls=true");
        c.user = Some("a:b@c".into());
        c.password = Some("p/ä%?".into());
        c.ssl_root_cert = Some("/ca.pem".into());
        c.max_connections = 3;
        let options = c.client_options().await.unwrap();
        let credential = options.credential.unwrap();
        assert_eq!(credential.username.as_deref(), Some("a:b@c"));
        assert_eq!(credential.password.as_deref(), Some("p/ä%?"));
        assert_eq!(credential.source.as_deref(), Some("shop"));
        assert_eq!(options.max_pool_size, Some(3));
        let Some(Tls::Enabled(tls)) = options.tls else {
            panic!("no TLS");
        };
        assert_eq!(tls.ca_file_path, Some("/ca.pem".into()));
    }

    #[test]
    fn a_plain_password_without_tls_is_noticed() {
        let clear = |url: &str| {
            let mut c = MongodbConfig::new(url);
            c.password = Some("pw".into());
            c.sends_password_in_clear()
        };
        assert!(clear("mongodb://h/?authMechanism=PLAIN"));
        assert!(!clear("mongodb://h/?authMechanism=PLAIN&tls=true"));
        assert!(!clear("mongodb://h"));
    }
}
