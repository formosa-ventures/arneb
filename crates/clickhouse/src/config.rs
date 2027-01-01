use std::fmt;

use reqwest::Url;

/// Default number of concurrent queries per catalog per node.
pub const DEFAULT_MAX_CONNECTIONS: usize = 8;
/// Default limit, in seconds, on opening one connection.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
/// Default limit, in seconds, on waiting for a free connection.
pub const DEFAULT_POOL_WAIT_TIMEOUT_SECS: u64 = 60;

/// Connection and scan settings for one ClickHouse catalog.
#[derive(Clone)]
pub struct ClickhouseConfig {
    /// `http://host[:port]` or `https://host[:port]` of the HTTP interface.
    /// It must not carry credentials: those go in [`user`](Self::user) and
    /// [`password`](Self::password).
    pub connection_url: String,
    /// User name. Unset: the server's `default` user.
    pub user: Option<String>,
    /// Password. Never logged.
    pub password: Option<String>,
    /// Concurrent queries per node.
    pub max_connections: usize,
    /// Seconds allowed to open one connection.
    pub connect_timeout_secs: u64,
    /// Seconds a scan or metadata lookup waits for one of the
    /// [`max_connections`](Self::max_connections) before it fails.
    pub pool_wait_timeout_secs: u64,
    /// A dynamic-filter `IN` list with more values than this is pushed as a
    /// `BETWEEN min AND max` range instead.
    pub domain_compaction_threshold: usize,
    /// Whether aggregates ClickHouse computes exactly as Arneb does run
    /// there (default true).
    pub aggregation_pushdown_enabled: bool,
    /// Whether `ORDER BY ... LIMIT` over one table is sorted in ClickHouse
    /// when it can be (default true).
    pub topn_pushdown_enabled: bool,
}

impl ClickhouseConfig {
    /// A config with defaults for everything but the URL.
    pub fn new(connection_url: impl Into<String>) -> Self {
        Self {
            connection_url: connection_url.into(),
            user: None,
            password: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            connect_timeout_secs: DEFAULT_CONNECT_TIMEOUT_SECS,
            pool_wait_timeout_secs: DEFAULT_POOL_WAIT_TIMEOUT_SECS,
            domain_compaction_threshold: arneb_rdbms::DEFAULT_DOMAIN_COMPACTION_THRESHOLD,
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

    /// Checks that `connection_url` parses and carries no credentials. The
    /// error never contains any part of the URL.
    pub fn validate_url(&self) -> Result<(), String> {
        self.parsed_url().map(|_| ())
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

impl fmt::Debug for ClickhouseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickhouseConfig")
            .field("target", &self.display_target())
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("max_connections", &self.max_connections)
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
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_the_password() {
        let mut c = ClickhouseConfig::new("http://db.internal:8123");
        c.password = Some("hunter2".into());
        let dbg = format!("{c:?}");
        assert!(!dbg.contains("hunter2"), "{dbg}");
        assert!(dbg.contains("http://db.internal:8123/"), "{dbg}");
    }

    #[test]
    fn bad_urls_are_refused_without_echoing_them() {
        for url in [
            "clickhouse://h:9000",
            "h:8123",
            "http://u:hunter2@h:8123",
            "http://hunter2@h:8123",
            "https://h:8443/?password=hunter2",
            "https://h:8443/#hunter2",
            "http://[::1",
        ] {
            let c = ClickhouseConfig::new(url);
            let e = c.validate_url().unwrap_err();
            assert!(!e.contains("hunter2"), "{url}: {e}");
            assert_eq!(c.display_target(), "<invalid connection_url>", "{url}");
            assert!(!format!("{c:?}").contains("hunter2"));
        }
        for url in [
            "http://h",
            "http://h:8123",
            "https://h:8443/",
            "https://proxy.internal/clickhouse",
            "http://[::1]:8123",
        ] {
            assert!(ClickhouseConfig::new(url).validate_url().is_ok(), "{url}");
        }
    }

    #[test]
    fn a_password_over_http_is_noticed_unless_local() {
        let clear = |url: &str, password: Option<&str>| {
            let mut c = ClickhouseConfig::new(url);
            c.password = password.map(String::from);
            c.sends_password_in_clear()
        };
        assert!(clear("http://db.internal:8123", Some("pw")));
        assert!(!clear("http://db.internal:8123", None));
        assert!(!clear("https://db.internal:8443", Some("pw")));
        assert!(!clear("http://127.0.0.1:8123", Some("pw")));
        assert!(!clear("http://[::1]:8123", Some("pw")));
        assert!(!clear("http://localhost:8123", Some("pw")));
    }
}
