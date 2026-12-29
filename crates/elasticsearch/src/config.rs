use std::fmt;
use std::path::PathBuf;

use reqwest::Url;

/// Default number of concurrent requests per catalog per node.
pub const DEFAULT_MAX_CONNECTIONS: usize = 8;
/// Default limit, in seconds, on opening one connection.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
/// Default limit, in seconds, on waiting for a free connection.
pub const DEFAULT_POOL_WAIT_TIMEOUT_SECS: u64 = 60;
/// Default number of documents per scan partition below which an index is not
/// split further.
pub const DEFAULT_SPLIT_MIN_ROWS: u64 = 100_000;
/// Default limit on the scan partitions of one table.
pub const DEFAULT_MAX_SPLITS: usize = 16;
/// Default length past which an `IN` list is sent as a range.
pub const DEFAULT_DOMAIN_COMPACTION_THRESHOLD: usize = 1000;

/// Connection and scan settings for one Elasticsearch or OpenSearch catalog.
#[derive(Clone)]
pub struct ElasticsearchConfig {
    /// `http://host:9200` or `https://host:9200`. It must not carry
    /// credentials: those go in [`user`](Self::user) and
    /// [`password`](Self::password).
    pub connection_url: String,
    /// User name for basic authentication.
    pub user: Option<String>,
    /// The user's password, or without a user an encoded API key. Never
    /// logged.
    pub password: Option<String>,
    /// PEM file with the CA certificates to trust instead of the system's.
    pub ssl_root_cert: Option<PathBuf>,
    /// Concurrent requests per node.
    pub max_connections: usize,
    /// Seconds allowed to open one connection.
    pub connect_timeout_secs: u64,
    /// Seconds a request waits for one of the
    /// [`max_connections`](Self::max_connections) before it fails.
    pub pool_wait_timeout_secs: u64,
    /// Documents per scan partition below which a table is not split further.
    pub split_min_rows: u64,
    /// Scan partitions per table at most; never more than it has shards.
    pub max_splits: usize,
    /// An `IN` list with more values than this is sent as the range of its
    /// values, or not at all for text.
    pub domain_compaction_threshold: usize,
    /// Let the cluster compute aggregates it computes exactly as Arneb does.
    pub aggregation_pushdown_enabled: bool,
    /// Let the cluster sort for `ORDER BY ... LIMIT`.
    pub topn_pushdown_enabled: bool,
}

impl ElasticsearchConfig {
    /// A config with defaults for everything but the URL.
    pub fn new(connection_url: impl Into<String>) -> Self {
        Self {
            connection_url: connection_url.into(),
            user: None,
            password: None,
            ssl_root_cert: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            connect_timeout_secs: DEFAULT_CONNECT_TIMEOUT_SECS,
            pool_wait_timeout_secs: DEFAULT_POOL_WAIT_TIMEOUT_SECS,
            split_min_rows: DEFAULT_SPLIT_MIN_ROWS,
            max_splits: DEFAULT_MAX_SPLITS,
            domain_compaction_threshold: DEFAULT_DOMAIN_COMPACTION_THRESHOLD,
            aggregation_pushdown_enabled: true,
            topn_pushdown_enabled: true,
        }
    }

    /// The parsed URL, or an error that never contains any part of it.
    pub(crate) fn parsed_url(&self) -> Result<Url, String> {
        let url =
            Url::parse(&self.connection_url).map_err(|_| "invalid connection_url".to_string())?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err("connection_url must start with http:// or https://".into());
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(
                "connection_url must not carry credentials; set the catalog's user and \
                 password fields (or ARNEB_CATALOG_<NAME>_PASSWORD)"
                    .into(),
            );
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err("connection_url must not have a query or fragment".into());
        }
        Ok(url)
    }

    /// Checks the URL and the settings that depend on it. The error never
    /// contains any part of the URL.
    pub fn validate(&self) -> Result<(), String> {
        let url = self.parsed_url()?;
        if self.ssl_root_cert.is_some() && url.scheme() != "https" {
            return Err("ssl_root_cert needs an https:// connection_url".into());
        }
        if self.user.is_some() && self.password.is_none() {
            return Err("user needs a password".into());
        }
        Ok(())
    }

    /// The URL for logs (it holds no credentials).
    pub fn display_target(&self) -> String {
        match self.parsed_url() {
            Ok(url) => url.to_string(),
            Err(_) => "<invalid connection_url>".into(),
        }
    }

    /// Whether the password would cross the network unencrypted.
    pub(crate) fn sends_password_in_clear(&self) -> bool {
        self.password.is_some()
            && self.parsed_url().is_ok_and(|url| {
                url.scheme() == "http"
                    && !url.host_str().is_some_and(|host| {
                        host == "localhost"
                            || host
                                .trim_matches(['[', ']'])
                                .parse::<std::net::IpAddr>()
                                .is_ok_and(|ip| ip.is_loopback())
                    })
            })
    }
}

impl fmt::Debug for ElasticsearchConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ElasticsearchConfig")
            .field("target", &self.display_target())
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("ssl_root_cert", &self.ssl_root_cert)
            .field("max_connections", &self.max_connections)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("pool_wait_timeout_secs", &self.pool_wait_timeout_secs)
            .field("split_min_rows", &self.split_min_rows)
            .field("max_splits", &self.max_splits)
            .field(
                "domain_compaction_threshold",
                &self.domain_compaction_threshold,
            )
            .field(
                "aggregation_pushdown_enabled",
                &self.aggregation_pushdown_enabled,
            )
            .field("topn_pushdown_enabled", &self.topn_pushdown_enabled)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_the_password() {
        let mut c = ElasticsearchConfig::new("http://es.internal:9200");
        c.password = Some("hunter2".into());
        let dbg = format!("{c:?}");
        assert!(!dbg.contains("hunter2"), "{dbg}");
        assert!(dbg.contains("http://es.internal:9200/"), "{dbg}");
    }

    #[test]
    fn bad_urls_are_refused_without_echoing_them() {
        for url in [
            "es://h:9200",
            "h:9200",
            "http://u:hunter2@h:9200",
            "http://hunter2@h:9200",
            "https://h:9200/?password=hunter2",
            "https://h:9200/#hunter2",
        ] {
            let c = ElasticsearchConfig::new(url);
            let e = c.validate().unwrap_err();
            assert!(!e.contains("hunter2"), "{url}: {e}");
            assert!(!format!("{c:?}").contains("hunter2"));
        }
        for url in ["http://h", "https://h:9200/", "https://proxy/es"] {
            assert!(ElasticsearchConfig::new(url).validate().is_ok(), "{url}");
        }
    }

    #[test]
    fn settings_that_would_be_ignored_are_refused() {
        let mut c = ElasticsearchConfig::new("http://h:9200");
        c.ssl_root_cert = Some("/ca.pem".into());
        assert!(c.validate().unwrap_err().contains("ssl_root_cert"));
        c.connection_url = "https://h:9200".into();
        assert!(c.validate().is_ok());
        c.user = Some("arneb".into());
        assert!(c.validate().unwrap_err().contains("password"));
    }

    #[test]
    fn a_password_over_http_is_noticed_unless_local() {
        let clear = |url: &str| {
            let mut c = ElasticsearchConfig::new(url);
            c.password = Some("pw".into());
            c.sends_password_in_clear()
        };
        assert!(clear("http://es.internal:9200"));
        assert!(!clear("https://es.internal:9200"));
        assert!(!clear("http://127.0.0.1:9200"));
        assert!(!clear("http://localhost:9200"));
    }
}
