//! ClickHouse over its HTTP interface.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Response, Url};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::ClickhouseConfig;

/// Time allowed for one metadata lookup, the answer included.
const METADATA_TIMEOUT: Duration = Duration::from_secs(30);
/// How long an idle connection is kept. Shorter than the server's
/// `keep_alive_timeout` (10 seconds and more), so a request does not meet a
/// connection the server is closing.
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);
/// How much of an error answer is read.
const MAX_ERROR_BYTES: usize = 64 * 1024;
/// ClickHouse's error code for a setting it does not let this user change.
const READONLY_ERROR: &str = "Code: 164.";

/// Settings every query runs with, over the user's own profile.
const SETTINGS: [(&str, &str); 14] = [
    // No writes, but the settings below may be given.
    ("readonly", "2"),
    // Closing the connection stops the query, as for a cancelled one.
    ("cancel_http_readonly_queries_on_client_close", "1"),
    // The server waits up to 10 minutes for Arneb to read on: a scan's
    // consumer can pause while a join builds its other side.
    ("http_send_timeout", "600"),
    // `x NOT IN (...)` of a NULL is NULL.
    ("transform_null_in", "0"),
    // A profile can ask for the first part of a result only, without an
    // error. A partial result must be one.
    ("limit", "0"),
    ("offset", "0"),
    ("result_overflow_mode", "throw"),
    ("read_overflow_mode", "throw"),
    ("read_overflow_mode_leaf", "throw"),
    ("group_by_overflow_mode", "throw"),
    ("sort_overflow_mode", "throw"),
    ("timeout_overflow_mode", "throw"),
    ("skip_unavailable_shards", "0"),
    // Bytes, which are checked to be UTF-8 as they are decoded.
    ("output_format_arrow_string_as_string", "0"),
];

/// A ClickHouse server's HTTP interface, limited to `max_connections`
/// queries at a time.
pub(crate) struct HttpClient {
    http: Client,
    /// The interface's URL with [`SETTINGS`] as its parameters.
    url: Url,
    permits: Arc<Semaphore>,
    wait: Duration,
}

impl fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpClient").finish_non_exhaustive()
    }
}

/// A running query's answer. Dropping it before its end closes the
/// connection, which makes the server stop the query.
pub(crate) struct Answer {
    pub(crate) response: Response,
    _permit: OwnedSemaphorePermit,
}

impl HttpClient {
    pub(crate) fn new(config: &ClickhouseConfig) -> Result<Self, String> {
        let mut url = config.parsed_url()?;
        url.query_pairs_mut().extend_pairs(SETTINGS);
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-clickhouse-user", &config.user),
            ("x-clickhouse-key", &config.password),
        ] {
            let Some(value) = value else { continue };
            let mut value = HeaderValue::from_bytes(value.as_bytes())
                .map_err(|_| "user or password has a character HTTP cannot carry".to_string())?;
            value.set_sensitive(true);
            headers.insert(HeaderName::from_static(name), value);
        }
        let http = Client::builder()
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(config.connect_timeout_secs))
            .pool_idle_timeout(IDLE_TIMEOUT)
            // Notices a server that is gone while a long query runs.
            .tcp_keepalive(Duration::from_secs(60))
            // Closing an HTTP/1 connection is what cancels a query.
            .http1_only()
            // The credentials go only where the configuration says.
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("arneb/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| http_error(e.without_url()))?;
        Ok(Self {
            http,
            url,
            permits: Arc::new(Semaphore::new(config.max_connections.max(1))),
            wait: Duration::from_secs(config.pool_wait_timeout_secs),
        })
    }

    /// Runs `sql`, waiting at most `pool_wait_timeout_secs` for a free
    /// connection.
    pub(crate) async fn query(&self, sql: String) -> Result<Answer, String> {
        self.send(self.url.clone(), sql).await
    }

    async fn send(&self, url: Url, sql: String) -> Result<Answer, String> {
        let permit = tokio::time::timeout(self.wait, self.permits.clone().acquire_owned())
            .await
            .map_err(|_| {
                "no connection within pool_wait_timeout_secs (all max_connections busy)".to_string()
            })?
            .expect("the semaphore is never closed");
        let response = self
            .http
            .post(url)
            .body(sql)
            .send()
            .await
            .map_err(http_error)?;
        if !response.status().is_success() {
            return Err(refusal(response).await);
        }
        Ok(Answer {
            response,
            _permit: permit,
        })
    }

    /// The rows of a metadata query, which selects nothing but strings.
    pub(crate) async fn rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        self.rows_from(self.url.clone(), sql).await
    }

    /// [`rows`](Self::rows) without [`SETTINGS`], which some users may not
    /// give.
    pub(crate) async fn rows_without_settings(
        &self,
        sql: &str,
    ) -> Result<Vec<Vec<Option<String>>>, String> {
        let mut url = self.url.clone();
        url.set_query(None);
        self.rows_from(url, sql).await
    }

    async fn rows_from(&self, url: Url, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        let run = async {
            let answer = self
                .send(url, format!("{sql} FORMAT JSONCompactEachRow"))
                .await?;
            let body = answer.response.bytes().await.map_err(http_error)?;
            body.split(|b| *b == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| {
                    serde_json::from_slice(line).map_err(|_| {
                        server_exception(&body)
                            .unwrap_or_else(|| "unexpected answer to a metadata query".to_string())
                    })
                })
                .collect()
        };
        tokio::time::timeout(METADATA_TIMEOUT, run)
            .await
            .map_err(|_| "no answer to a metadata query within 30 seconds".to_string())?
    }
}

/// An answer that is not a result, as the server explains it.
async fn refusal(mut response: Response) -> String {
    let status = response.status();
    let mut body = Vec::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        body.extend_from_slice(&chunk);
        if body.len() >= MAX_ERROR_BYTES {
            break;
        }
    }
    match server_exception(&body) {
        Some(e) if e.starts_with(READONLY_ERROR) => format!(
            "{e}. Arneb sends settings with each query: the user's profile must allow it \
             (readonly = 0 or 2, not 1)"
        ),
        Some(e) => e,
        None => format!("the server answered {status}"),
    }
}

/// A transport error as text, with its causes and without the URL.
pub(crate) fn http_error(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut msg = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(s) = source {
        let text = s.to_string();
        if !msg.contains(&text) {
            msg.push_str(": ");
            msg.push_str(&text);
        }
        source = s.source();
    }
    msg
}

/// The last ClickHouse exception in `bytes`, `Code: 395. DB::Exception: ...`:
/// an error answer, or what the server appends to a result it cannot finish.
pub(crate) fn server_exception(bytes: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(bytes);
    let start = text.rmatch_indices("Code: ").map(|(i, _)| i).find(|&i| {
        let rest = &text[i + "Code: ".len()..];
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        digits > 0 && rest[digits..].starts_with(". DB::")
    })?;
    // Since ClickHouse 25.11 an exception inside a result is followed by its
    // length, a tag and a marker.
    let message = text[start..].split("\r\n").next()?;
    let message = match message.rfind(" (version ") {
        Some(end) => &message[..end],
        None => message,
    };
    Some(message.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exceptions_are_found_in_answers() {
        let plain = b"Code: 60. DB::Exception: Unknown table expression identifier 'x'. \
                      (UNKNOWN_TABLE) (version 26.8.77.10 (official build))\n";
        assert_eq!(
            server_exception(plain).unwrap(),
            "Code: 60. DB::Exception: Unknown table expression identifier 'x'. (UNKNOWN_TABLE)"
        );
        let mut framed = vec![0xff, 0xff, 0xff, 0xff, 0x00];
        framed.extend_from_slice(
            b"\r\n__exception__\r\nabcd\r\nCode: 395. DB::Exception: Value: while executing. \
              (THROW) (version 26.8.77.10 (official build))\n\r\n94 abcd\r\n__exception__\r\n",
        );
        assert_eq!(
            server_exception(&framed).unwrap(),
            "Code: 395. DB::Exception: Value: while executing. (THROW)"
        );
        assert_eq!(server_exception(b"Code: red. Not an exception"), None);
        assert_eq!(server_exception(b"<html>502</html>"), None);
    }

    #[test]
    fn credentials_travel_in_headers_only() {
        let mut config = ClickhouseConfig::new("http://127.0.0.1:8123");
        config.user = Some("alice".into());
        config.password = Some("hunter2".into());
        let client = HttpClient::new(&config).unwrap();
        assert!(client.url.as_str().contains("readonly=2"));
        assert!(!client.url.as_str().contains("alice"));
        assert!(!format!("{client:?} {:?}", client.http).contains("hunter2"));
        config.password = Some("a\nb".into());
        let e = HttpClient::new(&config).unwrap_err();
        assert!(!e.contains("a\nb"), "{e}");
    }
}
