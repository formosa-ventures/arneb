//! The REST API.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Certificate, Client, Method, Url};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{oneshot, Semaphore};

use crate::config::ElasticsearchConfig;

/// Time allowed for one metadata lookup, the answer included.
const METADATA_TIMEOUT: Duration = Duration::from_secs(30);
/// How long an idle connection is kept.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// How much of an error's text is shown.
const MAX_ERROR_CHARS: usize = 2000;

/// A cluster's REST API, limited to `max_connections` requests at a time.
pub(crate) struct RestClient {
    http: Client,
    url: Url,
    permits: Semaphore,
    wait: Duration,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient").finish_non_exhaustive()
    }
}

/// Why a request failed.
#[derive(Debug)]
pub(crate) struct RequestError {
    /// The HTTP status, if the server answered.
    pub(crate) status: Option<u16>,
    pub(crate) message: String,
}

impl From<RequestError> for String {
    fn from(e: RequestError) -> Self {
        e.message
    }
}

impl From<String> for RequestError {
    fn from(message: String) -> Self {
        Self {
            status: None,
            message,
        }
    }
}

impl RestClient {
    pub(crate) fn new(config: &ElasticsearchConfig) -> Result<Self, String> {
        config.validate()?;
        let mut builder = Client::builder()
            .connect_timeout(Duration::from_secs(config.connect_timeout_secs))
            .pool_idle_timeout(IDLE_TIMEOUT)
            // Notices a server that is gone while a request runs.
            .tcp_keepalive(Duration::from_secs(60))
            // The credentials go only where the configuration says.
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("arneb/", env!("CARGO_PKG_VERSION")));
        if let Some(header) = authorization(config)? {
            builder = builder.default_headers(HeaderMap::from_iter([(AUTHORIZATION, header)]));
        }
        if let Some(path) = &config.ssl_root_cert {
            let fail = |e: String| format!("ssl_root_cert {}: {e}", path.display());
            let pem = std::fs::read(path).map_err(|e| fail(e.to_string()))?;
            let certs = Certificate::from_pem_bundle(&pem).map_err(|e| fail(http_error(e)))?;
            if certs.is_empty() {
                return Err(fail("no PEM certificate in the file".into()));
            }
            builder = builder.tls_certs_only(certs);
        }
        Ok(Self {
            http: builder.build().map_err(http_error)?,
            url: config.parsed_url()?,
            permits: Semaphore::new(config.max_connections.max(1)),
            wait: Duration::from_secs(config.pool_wait_timeout_secs),
        })
    }

    /// The URL of a path given by its segments, which are escaped.
    fn endpoint(&self, path: &[&str], query: &[(&str, &str)]) -> Url {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .expect("an http URL has a path")
            .pop_if_empty()
            .extend(path);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        url
    }

    /// Sends one request and returns the answer's bytes.
    pub(crate) async fn send(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<Vec<u8>, RequestError> {
        let _permit = tokio::time::timeout(self.wait, self.permits.acquire())
            .await
            .map_err(|_| {
                "no connection within pool_wait_timeout_secs (all max_connections busy)".to_string()
            })?
            .expect("the semaphore is never closed");
        let mut request = self.http.request(method, self.endpoint(path, query));
        if let Some(body) = body {
            request = request
                .header(CONTENT_TYPE, "application/json")
                .body(body.to_string());
        }
        let response = request.send().await.map_err(http_error)?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(http_error)?;
        if status.is_success() {
            return Ok(bytes.into());
        }
        Err(RequestError {
            status: Some(status.as_u16()),
            message: serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|body| error_text(body.get("error")?))
                .unwrap_or_else(|| format!("the server answered {status}")),
        })
    }

    /// A metadata lookup.
    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        path: &[&str],
        query: &[(&str, &str)],
    ) -> Result<T, RequestError> {
        let bytes =
            tokio::time::timeout(METADATA_TIMEOUT, self.send(Method::GET, path, query, None))
                .await
                .map_err(|_| "no answer to a metadata request within 30 seconds".to_string())??;
        parse(&bytes).map_err(Into::into)
    }

    /// Sends the search that opens a scroll. Only its answer names the scroll,
    /// so when the caller stops waiting the search still runs to its first
    /// page, and what it opened is freed.
    pub(crate) async fn open_scroll(
        self: &Arc<Self>,
        table: &str,
        query: &'static [(&'static str, &'static str)],
        body: Value,
    ) -> Result<Vec<u8>, RequestError> {
        #[derive(Deserialize)]
        struct Opened {
            #[serde(rename = "_scroll_id")]
            id: String,
        }
        let (client, table) = (self.clone(), table.to_string());
        let (answer, waiting) = oneshot::channel();
        tokio::spawn(async move {
            let path = [table.as_str(), "_search"];
            let bytes = client.send(Method::POST, &path, query, Some(&body)).await;
            if let Err(Ok(unread)) = answer.send(bytes) {
                if let Ok(opened) = parse::<Opened>(&unread) {
                    client.clear_scroll(&opened.id).await;
                }
            }
        });
        waiting
            .await
            .unwrap_or_else(|_| Err("the search was stopped".to_string().into()))
    }

    /// Frees a scroll on the server.
    async fn clear_scroll(&self, id: &str) {
        let body = json!({ "scroll_id": [id] });
        let clear = self.send(Method::DELETE, &["_search", "scroll"], &[], Some(&body));
        // One that is not freed ends with its keep-alive.
        match tokio::time::timeout(METADATA_TIMEOUT, clear).await {
            Ok(Err(e)) if e.status != Some(404) => {
                tracing::debug!(error = %e.message, "failed to free a scroll");
            }
            _ => {}
        }
    }
}

/// An open scroll, freed on the server when dropped.
pub(crate) struct Scroll {
    client: Arc<RestClient>,
    id: String,
}

impl Scroll {
    pub(crate) fn new(client: Arc<RestClient>, id: String) -> Self {
        Self { client, id }
    }

    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// The id to continue with, which a page may change.
    pub(crate) fn set_id(&mut self, id: String) {
        self.id = id;
    }
}

impl Drop for Scroll {
    fn drop(&mut self) {
        // Without a runtime the process is ending.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let client = self.client.clone();
            let id = std::mem::take(&mut self.id);
            runtime.spawn(async move { client.clear_scroll(&id).await });
        }
    }
}

fn authorization(config: &ElasticsearchConfig) -> Result<Option<HeaderValue>, String> {
    let Some(password) = &config.password else {
        return Ok(None);
    };
    let value = match &config.user {
        Some(user) => {
            if user.contains(':') {
                return Err("user must not contain a colon".into());
            }
            format!("Basic {}", base64(format!("{user}:{password}").as_bytes()))
        }
        None => format!("ApiKey {password}"),
    };
    let mut value = HeaderValue::from_str(&value)
        .map_err(|_| "the API key has a character HTTP cannot carry".to_string())?;
    value.set_sensitive(true);
    Ok(Some(value))
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .chain([&0, &0])
            .take(3)
            .fold(0u32, |n, b| n << 8 | u32::from(*b));
        for i in 0..4 {
            out.push(match i <= chunk.len() {
                true => ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char,
                false => '=',
            });
        }
    }
    out
}

/// An answer as `T`.
pub(crate) fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    serde_json::from_slice(bytes).map_err(|e| format!("unexpected answer: {e}"))
}

/// An `error` of the API, `type: reason`, preferring its root cause.
pub(crate) fn error_text(error: &Value) -> Option<String> {
    if let Some(text) = error.as_str() {
        return Some(shorten(text));
    }
    let cause = error
        .pointer("/root_cause/0")
        .filter(|cause| cause.get("reason").is_some_and(Value::is_string))
        .unwrap_or(error);
    let text = |key: &str| cause.get(key).and_then(Value::as_str);
    match (text("type"), text("reason")) {
        (Some(kind), Some(reason)) => Some(shorten(&format!("{kind}: {reason}"))),
        (one, other) => one.or(other).map(shorten),
    }
}

fn shorten(text: &str) -> String {
    match text.char_indices().nth(MAX_ERROR_CHARS) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_string(),
    }
}

/// A transport error as text, with its causes and without the URL.
fn http_error(e: reqwest::Error) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_credentials_are_encoded() {
        for (plain, encoded) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("Aladdin:open sesame", "QWxhZGRpbjpvcGVuIHNlc2FtZQ=="),
            ("ÿÿ>", "w7/Dvz4="),
        ] {
            assert_eq!(base64(plain.as_bytes()), encoded, "{plain}");
        }
    }

    #[test]
    fn a_password_alone_is_an_api_key() {
        let mut config = ElasticsearchConfig::new("http://h:9200");
        assert!(authorization(&config).unwrap().is_none());
        config.password = Some("a2V5".into());
        let header = authorization(&config).unwrap().unwrap();
        assert_eq!(header.to_str().unwrap(), "ApiKey a2V5");
        assert!(!format!("{header:?}").contains("a2V5"));
        config.user = Some("arneb".into());
        let header = authorization(&config).unwrap().unwrap();
        assert!(header.to_str().unwrap().starts_with("Basic "));
        config.user = Some("ar:neb".into());
        assert!(authorization(&config).is_err());
    }

    #[test]
    fn names_are_escaped_in_paths() {
        let client = RestClient::new(&ElasticsearchConfig::new("http://h:9200/es/")).unwrap();
        let url = client.endpoint(&["a/b?c", "_count"], &[("x", "1&2")]);
        assert_eq!(url.as_str(), "http://h:9200/es/a%2Fb%3Fc/_count?x=1%262");
    }

    #[test]
    fn errors_name_their_root_cause() {
        let nested = json!({
            "type": "search_phase_execution_exception", "reason": "all shards failed",
            "root_cause": [{"type": "query_shard_exception", "reason": "failed to create query"}]
        });
        assert_eq!(
            error_text(&nested).unwrap(),
            "query_shard_exception: failed to create query"
        );
        assert_eq!(error_text(&json!("no handler")).unwrap(), "no handler");
        assert_eq!(error_text(&json!({"type": "x"})).unwrap(), "x");
        assert_eq!(error_text(&json!({})), None);
        let long = error_text(&json!("é".repeat(5000))).unwrap();
        assert_eq!(long.chars().count(), MAX_ERROR_CHARS + 3);
    }
}
