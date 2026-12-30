//! Client for the [Iceberg REST catalog API][spec]: the calls Arneb needs
//! (configuration, listing namespaces and tables, loading, creating and
//! dropping a table, committing to one).
//!
//! [spec]: https://iceberg.apache.org/rest-catalog-spec/

use std::fmt;
use std::time::{Duration, Instant};

use reqwest::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Method, StatusCode, Url};
use serde::Deserialize;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use arneb_common::error::ConnectorError;

/// Time allowed to open one connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Time allowed for one request, the answer included.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Extra attempts after a connection failure or an answer that asks for one.
const RETRIES: u32 = 2;
/// Wait before the first extra attempt; doubled for the next.
const RETRY_BACKOFF: Duration = Duration::from_millis(200);
/// Pages one listing may have; a server that never ends is an error.
const MAX_PAGES: usize = 10_000;
/// An access token is replaced this long before it expires.
const TOKEN_MARGIN: Duration = Duration::from_secs(60);
/// The status the specification gives an expired token.
const TOKEN_EXPIRED: u16 = 419;
/// OAuth2 scope asked for when none is configured, as the Java client does.
const DEFAULT_SCOPE: &str = "catalog";

/// How to reach one REST catalog.
#[derive(Clone)]
pub struct RestCatalogConfig {
    /// Base URL of the catalog, without the `/v1` part.
    pub uri: String,
    /// Warehouse to ask the server for, if it serves several.
    pub warehouse: Option<String>,
    /// OAuth2 client ID; needs `secret`.
    pub client_id: Option<String>,
    /// The OAuth2 client secret with `client_id`, otherwise a bearer token
    /// sent as it is. Never logged.
    pub secret: Option<String>,
    /// OAuth2 token endpoint. Unset: `<uri>/v1/oauth/tokens`.
    pub oauth2_server_uri: Option<String>,
    /// OAuth2 scope. Unset: `catalog`.
    pub oauth2_scope: Option<String>,
}

impl fmt::Debug for RestCatalogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestCatalogConfig")
            .field("uri", &self.uri)
            .field("warehouse", &self.warehouse)
            .field("client_id", &self.client_id)
            .field("secret", &self.secret.as_ref().map(|_| "<redacted>"))
            .field("oauth2_server_uri", &self.oauth2_server_uri)
            .field("oauth2_scope", &self.oauth2_scope)
            .finish()
    }
}

impl RestCatalogConfig {
    /// A catalog at `uri` that asks for no credentials.
    pub fn new(uri: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            warehouse: None,
            client_id: None,
            secret: None,
            oauth2_server_uri: None,
            oauth2_scope: None,
        }
    }

    /// Checks the settings without connecting. The message quotes no URL,
    /// since a refused one may hold a password.
    pub fn validate(&self) -> Result<(), String> {
        check_url("uri", &self.uri)?;
        if let Some(uri) = &self.oauth2_server_uri {
            check_url("oauth2_server_uri", uri)?;
        }
        if self.client_id.is_some() && self.secret.is_none() {
            return Err("an OAuth2 client ID needs its client secret".into());
        }
        if self.client_id.is_none()
            && (self.oauth2_server_uri.is_some() || self.oauth2_scope.is_some())
        {
            return Err("OAuth2 settings need a client ID and secret".into());
        }
        Ok(())
    }

    fn token_url(&self) -> String {
        self.oauth2_server_uri
            .clone()
            .unwrap_or_else(|| format!("{}/v1/oauth/tokens", self.uri.trim_end_matches('/')))
    }

    /// The URLs a secret is sent to over plain HTTP to another machine.
    fn cleartext_targets(&self) -> Vec<String> {
        if self.secret.is_none() {
            return Vec::new();
        }
        let mut urls = vec![self.uri.clone()];
        if self.client_id.is_some() {
            urls.push(self.token_url());
        }
        urls.retain(|u| Url::parse(u).is_ok_and(|u| u.scheme() == "http" && !is_loopback(&u)));
        urls.dedup();
        urls
    }
}

fn is_loopback(url: &Url) -> bool {
    match url.host_str() {
        Some("localhost") => true,
        Some(host) => host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    }
}

fn check_url(field: &str, url: &str) -> Result<(), String> {
    let parsed = Url::parse(url).map_err(|e| format!("{field} is not a URL: {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("{field} must start with http:// or https://"));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!(
            "{field} must not contain credentials; use user and password"
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(format!("{field} must not have a query or fragment"));
    }
    Ok(())
}

/// Percent-encodes `s` for one path segment or form value: everything but
/// the unreserved characters of RFC 3986.
fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Whether `name` can be one path segment. `.` and `..` cannot: a URL drops
/// them even when they are percent-encoded. Nor can the character that
/// separates the levels of a nested namespace.
fn addressable(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && !name.contains('\u{1F}')
}

/// Why a request got no usable answer.
#[derive(Debug)]
enum RestError {
    /// The object does not exist (404).
    NotFound(String),
    /// The catalog refuses this caller (403).
    Forbidden(String),
    /// No answer, or one that says nothing about the object.
    Failed(String),
}

impl From<RestError> for ConnectorError {
    fn from(e: RestError) -> Self {
        let (RestError::NotFound(m) | RestError::Forbidden(m) | RestError::Failed(m)) = e;
        ConnectorError::ConnectionFailed(m)
    }
}

/// How the catalog answered a commit.
#[derive(Debug)]
pub(crate) enum CommitAnswer {
    /// Applied.
    Applied,
    /// The request did not reach the catalog, or it was turned away before
    /// being looked at. It can be sent again.
    NotProcessed(String),
    /// Not applied: the table is not as the request requires (409).
    Conflict(String),
    /// Not applied, and sending it again will not help.
    Rejected(String),
    /// It may or may not have been applied, or may still be.
    Unknown(String),
}

/// An OAuth2 access token.
struct AccessToken {
    header: HeaderValue,
    /// `None`: the server named no expiry.
    renew_at: Option<Instant>,
}

/// A connected REST catalog.
pub struct RestClient {
    http: Client,
    config: RestCatalogConfig,
    /// `<uri>/v1` or `<uri>/v1/<prefix>`, as the server's configuration says.
    base: String,
    /// The configured bearer token, when there is no OAuth2 client.
    fixed: Option<HeaderValue>,
    token: Mutex<Option<AccessToken>>,
    /// Time allowed for a commit; tests shorten it.
    pub(crate) commit_timeout: Duration,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
struct ConfigResponse {
    #[serde(default)]
    defaults: std::collections::HashMap<String, Option<String>>,
    #[serde(default)]
    overrides: std::collections::HashMap<String, Option<String>>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct NamespacesPage {
    #[serde(default)]
    namespaces: Vec<Vec<String>>,
    #[serde(rename = "next-page-token")]
    next: Option<String>,
}

#[derive(Deserialize)]
struct TableIdentifier {
    name: String,
}

#[derive(Deserialize)]
struct TablesPage {
    #[serde(default)]
    identifiers: Vec<TableIdentifier>,
    #[serde(rename = "next-page-token")]
    next: Option<String>,
}

/// A table with all its metadata.
#[derive(Deserialize)]
struct FullTableResponse<T> {
    metadata: T,
}

#[derive(Deserialize)]
struct StagedTableResponse<T> {
    /// Only a table that exists has one.
    #[serde(rename = "metadata-location")]
    metadata_location: Option<String>,
    metadata: T,
}

#[derive(Deserialize)]
struct LoadTableResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: Option<String>,
}

fn bearer(token: &str) -> Result<HeaderValue, RestError> {
    let mut value = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
        RestError::Failed("the token has characters a header cannot carry".to_string())
    })?;
    value.set_sensitive(true);
    Ok(value)
}

/// The server's own words for a failure, from the specification's error body.
fn error_text(body: &[u8]) -> String {
    let message = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| Some(v.pointer("/error/message")?.as_str()?.to_string()));
    match message {
        Some(m) if !m.is_empty() => {
            let short: String = m.chars().take(300).collect();
            format!(": {}", short.replace(['\n', '\r'], " "))
        }
        _ => String::new(),
    }
}

impl RestClient {
    /// Reads the server's configuration and lists its namespaces once, so
    /// a wrong address, credential or warehouse shows here.
    pub async fn connect(config: RestCatalogConfig) -> Result<Self, ConnectorError> {
        config
            .validate()
            .map_err(ConnectorError::ConnectionFailed)?;
        for url in config.cleartext_targets() {
            warn!(%url, "the Iceberg REST catalog credential is sent over plain HTTP");
        }
        let http = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            // The credential goes only where the configuration says.
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("arneb/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| ConnectorError::ConnectionFailed(format!("HTTP client: {e}")))?;
        let fixed = match (&config.client_id, &config.secret) {
            (None, Some(token)) => Some(bearer(token)?),
            _ => None,
        };
        let root = format!("{}/v1", config.uri.trim_end_matches('/'));
        let mut client = Self {
            http,
            base: root.clone(),
            fixed,
            token: Mutex::new(None),
            commit_timeout: REQUEST_TIMEOUT,
            config,
        };
        let mut query = Vec::new();
        if let Some(warehouse) = &client.config.warehouse {
            query.push(("warehouse", warehouse.as_str()));
        }
        let answer: ConfigResponse = client.get(&format!("{root}/config"), &query).await?;
        let setting = |key: &str| {
            [&answer.overrides, &answer.defaults]
                .into_iter()
                .find_map(|m| m.get(key).cloned().flatten())
                .filter(|v| !v.is_empty())
        };
        if let Some(prefix) = setting("prefix") {
            let prefix = prefix.trim_matches('/');
            // It goes into the path of every request as it is.
            let safe = |s: &str| {
                !matches!(s, "" | "." | "..")
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-._~%:@+=,$!*".contains(&b))
            };
            if !prefix.split('/').all(safe) {
                return Err(ConnectorError::ConnectionFailed(
                    "the catalog's configuration has an invalid prefix".to_string(),
                ));
            }
            client.base = format!("{root}/{prefix}");
        }
        if setting("uri")
            .is_some_and(|u| u.trim_end_matches('/') != client.config.uri.trim_end_matches('/'))
        {
            // Following it would send the credential to another server.
            warn!("the catalog's configuration names another uri; it is not followed");
        }
        client.list_namespaces().await?;
        Ok(client)
    }

    /// The top-level namespaces.
    async fn list_namespaces(&self) -> Result<Vec<String>, RestError> {
        let url = format!("{}/namespaces", self.base);
        let mut names = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let page: NamespacesPage = self.get(&url, &page_query(&token)).await?;
            for mut levels in page.namespaces {
                match (levels.pop(), levels.is_empty()) {
                    (Some(name), true) if addressable(&name) => names.push(name),
                    (Some(name), _) => debug!("namespace not served: {levels:?} {name:?}"),
                    (None, _) => {}
                }
            }
            match next_page(page.next, &token)? {
                Some(next) => token = Some(next),
                None => return Ok(names),
            }
        }
        Err(RestError::Failed(format!("{url}: too many pages")))
    }

    /// The names of the tables in `namespace`.
    async fn list_tables(&self, namespace: &str) -> Result<Vec<String>, RestError> {
        let url = self.tables_url(namespace);
        let mut names = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let page: TablesPage = self.get(&url, &page_query(&token)).await?;
            names.extend(
                page.identifiers
                    .into_iter()
                    .map(|t| t.name)
                    .filter(|n| addressable(n)),
            );
            match next_page(page.next, &token)? {
                Some(next) => token = Some(next),
                None => return Ok(names),
            }
        }
        Err(RestError::Failed(format!("{url}: too many pages")))
    }

    fn tables_url(&self, namespace: &str) -> String {
        format!("{}/namespaces/{}/tables", self.base, encode(namespace))
    }

    fn table_url(&self, namespace: &str, table: &str) -> String {
        format!("{}/{}", self.tables_url(namespace), encode(table))
    }

    /// Where the table's current metadata file is; `None` when the server
    /// does not say.
    async fn load_table(&self, namespace: &str, table: &str) -> Result<Option<String>, RestError> {
        let url = self.table_url(namespace, table);
        // The metadata itself is read from its file, by every node; ask for
        // no more of it here than needed.
        let answer: LoadTableResponse = self.get(&url, &[("snapshots", "refs")]).await?;
        Ok(answer.metadata_location.filter(|l| !l.is_empty()))
    }

    /// Schemas of the catalog. A refused listing is empty, as in the Hive
    /// catalog: one the caller may not see must not fail the others.
    pub async fn namespaces(&self) -> Result<Vec<String>, ConnectorError> {
        listing(self.list_namespaces().await, "namespaces")
    }

    /// Tables of `namespace`; empty when it does not exist or is refused.
    pub async fn tables(&self, namespace: &str) -> Result<Vec<String>, ConnectorError> {
        if !addressable(namespace) {
            return Ok(Vec::new());
        }
        listing(self.list_tables(namespace).await, namespace)
    }

    /// The metadata file of a table; `Ok(None)` when it does not exist or
    /// the caller may not load it.
    pub async fn metadata_location(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<Option<String>, ConnectorError> {
        if !addressable(namespace) || !addressable(table) {
            return Ok(None);
        }
        match self.load_table(namespace, table).await {
            Ok(Some(location)) => Ok(Some(location)),
            Ok(None) => Err(ConnectorError::ReadError(
                "the catalog did not say where the table's metadata file is".to_string(),
            )),
            Err(RestError::NotFound(_)) => Ok(None),
            Err(RestError::Forbidden(m)) => {
                warn!("the catalog refuses a table: {m}");
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// The table's current metadata with every snapshot, those included that
    /// no branch or tag names any more. `Ok(None)` when it does not exist.
    pub(crate) async fn table_metadata<T: serde::de::DeserializeOwned>(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<Option<T>, ConnectorError> {
        if !addressable(namespace) || !addressable(table) {
            return Ok(None);
        }
        let url = self.table_url(namespace, table);
        let answer: Result<FullTableResponse<T>, _> = self.get(&url, &[("snapshots", "all")]).await;
        match answer {
            Ok(table) => Ok(Some(table.metadata)),
            Err(RestError::NotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Sends a commit to a table once (twice if the token has to be
    /// replaced) and says what is known about it afterwards. The caller
    /// decides whether to send it again: unlike a `GET`, that may add the
    /// rows a second time.
    pub(crate) async fn commit_table(
        &self,
        namespace: &str,
        table: &str,
        commit: &serde_json::Value,
    ) -> CommitAnswer {
        let url = self.table_url(namespace, table);
        let (status, body) = match self.post(&url, commit).await {
            Ok(answer) => answer,
            Err(answer) => return answer,
        };
        said(&url, status, &body)
    }

    /// Drops a table but not its files. It is a [`TableNotFound`] when the
    /// catalog does not list exactly this name.
    ///
    /// [`TableNotFound`]: ConnectorError::TableNotFound
    pub(crate) async fn drop_table(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<(), ConnectorError> {
        let name = format!("{namespace}.{table}");
        // A server may answer to other spellings of a name than the stored
        // one, and access rules are checked on the stored one.
        if !self.has_namespace(namespace).await?
            || !self.tables(namespace).await?.iter().any(|t| t == table)
        {
            return Err(ConnectorError::TableNotFound(name));
        }
        let url = self.table_url(namespace, table);
        let request = format!("{url}?purgeRequested=false");
        let mut attempt = 0;
        loop {
            let answer = match self.send(Method::DELETE, &request, None).await {
                Ok((404, _)) => return Err(ConnectorError::TableNotFound(name)),
                Ok((status, body)) => said(&url, status, &body),
                Err(answer) => answer,
            };
            match answer {
                CommitAnswer::Applied => return Ok(()),
                CommitAnswer::NotProcessed(reason) if attempt == RETRIES => {
                    return Err(ConnectorError::ConnectionFailed(reason))
                }
                CommitAnswer::NotProcessed(_) => {
                    attempt += 1;
                    tokio::time::sleep(RETRY_BACKOFF * attempt).await;
                }
                CommitAnswer::Conflict(reason) | CommitAnswer::Rejected(reason) => {
                    return Err(ConnectorError::WriteError(format!(
                        "cannot drop Iceberg table '{name}': {reason}"
                    )))
                }
                // Not sent again: by then the name may be another table's.
                CommitAnswer::Unknown(reason) => {
                    return match self.load_table(namespace, table).await {
                        Err(RestError::NotFound(_)) => Ok(()),
                        _ => Err(ConnectorError::WriteError(format!(
                            "it is unknown whether Iceberg table '{name}' was dropped; look \
                             whether it is still there. Last answer: {reason}"
                        ))),
                    }
                }
            }
        }
    }

    /// Whether the catalog lists exactly this namespace.
    pub(crate) async fn has_namespace(&self, namespace: &str) -> Result<bool, ConnectorError> {
        Ok(self.namespaces().await?.iter().any(|n| n == namespace))
    }

    /// Asks for the metadata of a new, unpartitioned table with the Iceberg
    /// schema `schema`, without creating it.
    pub(crate) async fn stage_create<T: serde::de::DeserializeOwned>(
        &self,
        namespace: &str,
        table: &str,
        schema: &serde_json::Value,
    ) -> Result<T, ConnectorError> {
        let name = format!("{namespace}.{table}");
        if !addressable(namespace) || !addressable(table) {
            return Err(ConnectorError::UnsupportedOperation(format!(
                "'{name}' cannot be the name of an Iceberg table"
            )));
        }
        let url = self.tables_url(namespace);
        let request = serde_json::json!({
            "name": table,
            "schema": schema,
            "stage-create": true,
            "properties": {"format-version": "2"},
        });
        let mut attempt = 0;
        let (status, body) = loop {
            // Staging leaves nothing behind, so it can be repeated freely.
            let reason = match self.post(&url, &request).await {
                Ok((status @ (429 | 502 | 503 | 504), body)) => {
                    format!("{url}: HTTP {status}{}", error_text(&body))
                }
                Ok(answer) => break answer,
                Err(
                    CommitAnswer::NotProcessed(m)
                    | CommitAnswer::Conflict(m)
                    | CommitAnswer::Rejected(m)
                    | CommitAnswer::Unknown(m),
                ) => m,
                Err(CommitAnswer::Applied) => url.clone(),
            };
            if attempt == RETRIES {
                return Err(ConnectorError::ConnectionFailed(reason));
            }
            attempt += 1;
            tokio::time::sleep(RETRY_BACKOFF * attempt).await;
        };
        let reason = format!("{url}: HTTP {status}{}", error_text(&body));
        match status {
            200..=299 => {}
            409 => return Err(ConnectorError::TableAlreadyExists(name)),
            _ => {
                return Err(ConnectorError::WriteError(format!(
                    "the catalog did not stage the new table '{name}', which Arneb needs to \
                     create it: {reason}"
                )))
            }
        }
        let staged: StagedTableResponse<T> = serde_json::from_slice(&body).map_err(|e| {
            ConnectorError::WriteError(format!("{url}: unexpected answer to stage-create: {e}"))
        })?;
        if let Some(location) = staged.metadata_location {
            return Err(ConnectorError::UnsupportedOperation(format!(
                "the catalog does not support stage-create, which Arneb needs to create a \
                 table: it has created the empty table '{name}' at once ('{location}'). Drop that \
                 table if you do not need it"
            )));
        }
        Ok(staged.metadata)
    }

    /// `POST body` once: status and body of the answer, or why there is
    /// none. A refused OAuth2 token is replaced once.
    async fn post(
        &self,
        url: &str,
        body: &serde_json::Value,
    ) -> Result<(u16, Vec<u8>), CommitAnswer> {
        self.send(Method::POST, url, Some(body)).await
    }

    /// As [`post`](Self::post), with any method.
    async fn send(
        &self,
        method: Method,
        url: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<(u16, Vec<u8>), CommitAnswer> {
        let mut renewed = false;
        loop {
            let auth = match self.authorization().await {
                Ok(auth) => auth,
                Err(e) => {
                    let message = ConnectorError::from(e).to_string();
                    return Err(CommitAnswer::NotProcessed(message));
                }
            };
            let mut request = self.http.request(method.clone(), url);
            request = request.timeout(self.commit_timeout);
            if let Some(body) = body {
                request = request.json(body);
            }
            if let Some(auth) = &auth {
                request = request.header(AUTHORIZATION, auth.clone());
            }
            let (status, answer) = match read(request).await {
                Ok(answer) => answer,
                Err(e) => {
                    let never_sent = e.is_connect() || e.is_builder();
                    let message = format!("{url}: {}", describe(e));
                    return Err(if never_sent {
                        CommitAnswer::NotProcessed(message)
                    } else {
                        CommitAnswer::Unknown(message)
                    });
                }
            };
            let status = status.as_u16();
            if matches!(status, 401 | TOKEN_EXPIRED) && !renewed && self.config.client_id.is_some()
            {
                renewed = true;
                self.forget(auth.as_ref()).await;
                continue;
            }
            return Ok((status, answer));
        }
    }

    /// `GET url`, decoded. Connection failures and answers that ask for it
    /// are retried; a refused OAuth2 token is replaced once.
    async fn get<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        query: &[(&str, &str)],
    ) -> Result<T, RestError> {
        let mut attempt = 0;
        let mut renewed = false;
        loop {
            let auth = self.authorization().await?;
            let mut request = self.http.request(Method::GET, with_query(url, query));
            if let Some(auth) = &auth {
                request = request.header(AUTHORIZATION, auth.clone());
            }
            let (status, body) = match read(request).await {
                Ok(answer) => answer,
                Err(e) if attempt < RETRIES && e.is_connect() => {
                    attempt += 1;
                    tokio::time::sleep(RETRY_BACKOFF * attempt).await;
                    continue;
                }
                Err(e) => return Err(RestError::Failed(format!("{url}: {}", describe(e)))),
            };
            if status.is_success() {
                return serde_json::from_slice(&body)
                    .map_err(|e| RestError::Failed(format!("{url}: unexpected answer: {e}")));
            }
            let unauthorized =
                status == StatusCode::UNAUTHORIZED || status.as_u16() == TOKEN_EXPIRED;
            if unauthorized && !renewed && self.config.client_id.is_some() {
                renewed = true;
                self.forget(auth.as_ref()).await;
                continue;
            }
            let retryable = matches!(status.as_u16(), 429 | 502 | 503 | 504);
            if retryable && attempt < RETRIES {
                attempt += 1;
                tokio::time::sleep(RETRY_BACKOFF * attempt).await;
                continue;
            }
            let message = format!("{url}: HTTP {}{}", status.as_u16(), error_text(&body));
            return Err(match status {
                StatusCode::NOT_FOUND => RestError::NotFound(message),
                StatusCode::FORBIDDEN => RestError::Forbidden(message),
                _ => RestError::Failed(message),
            });
        }
    }

    async fn authorization(&self) -> Result<Option<HeaderValue>, RestError> {
        let (Some(id), Some(secret)) = (&self.config.client_id, &self.config.secret) else {
            return Ok(self.fixed.clone());
        };
        // Held while a token is fetched: the other requests wait for it
        // instead of each asking for one.
        let mut token = self.token.lock().await;
        if let Some(t) = &*token {
            if t.renew_at.is_none_or(|at| Instant::now() < at) {
                return Ok(Some(t.header.clone()));
            }
        }
        let fresh = self.fetch_token(id, secret).await?;
        let header = fresh.header.clone();
        *token = Some(fresh);
        Ok(Some(header))
    }

    /// Drops the cached token, unless another request has replaced the
    /// refused one already.
    async fn forget(&self, refused: Option<&HeaderValue>) {
        let mut token = self.token.lock().await;
        if token.as_ref().map(|t| &t.header) == refused {
            *token = None;
        }
    }

    async fn fetch_token(&self, id: &str, secret: &str) -> Result<AccessToken, RestError> {
        let url = self.config.token_url();
        let scope = self.config.oauth2_scope.as_deref().unwrap_or(DEFAULT_SCOPE);
        let form = [
            ("grant_type", "client_credentials"),
            ("client_id", id),
            ("client_secret", secret),
            ("scope", scope),
        ]
        .map(|(k, v)| format!("{k}={}", encode(v)))
        .join("&");
        let request = self
            .http
            .post(&url)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(form);
        let asked = Instant::now();
        let (status, body) = read(request)
            .await
            .map_err(|e| RestError::Failed(format!("{url}: {}", describe(e))))?;
        if !status.is_success() {
            // Only the OAuth2 error code: the rest of the answer may quote
            // the request.
            let code = serde_json::from_slice::<serde_json::Value>(&body)
                .ok()
                .and_then(|v| Some(v.get("error")?.as_str()?.to_string()))
                .filter(|c| c.len() < 64 && c.bytes().all(|b| b == b'_' || b.is_ascii_lowercase()));
            return Err(RestError::Failed(format!(
                "{url}: no access token: HTTP {}{}",
                status.as_u16(),
                code.map(|c| format!(" ({c})")).unwrap_or_default()
            )));
        }
        let answer: TokenResponse = serde_json::from_slice(&body)
            .map_err(|_| RestError::Failed(format!("{url}: the answer has no access token")))?;
        Ok(AccessToken {
            header: bearer(&answer.access_token)?,
            renew_at: answer.expires_in.map(|secs| {
                let life = Duration::from_secs(secs);
                // Half of a life too short for the margin.
                asked + life.saturating_sub(TOKEN_MARGIN).max(life / 2)
            }),
        })
    }
}

/// What an answer says about the change that was asked for.
fn said(url: &str, status: u16, body: &[u8]) -> CommitAnswer {
    let message = format!("{url}: HTTP {status}{}", error_text(body));
    match status {
        // What the answer says about the table is not needed, so one that
        // cannot be decoded does not matter.
        200..=299 => CommitAnswer::Applied,
        409 => CommitAnswer::Conflict(message),
        429 => CommitAnswer::NotProcessed(message),
        // A proxy may say 408 after it has passed the request on.
        408 | 500.. => CommitAnswer::Unknown(message),
        _ => CommitAnswer::Rejected(message),
    }
}

/// Sends `request` and reads the whole answer.
async fn read(request: reqwest::RequestBuilder) -> Result<(StatusCode, Vec<u8>), reqwest::Error> {
    let response = request.send().await?;
    let status = response.status();
    Ok((status, response.bytes().await?.to_vec()))
}

/// The error and its causes, without the URL (the caller names it).
fn describe(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut cause = std::error::Error::source(&e);
    while let Some(c) = cause {
        let c_text = c.to_string();
        if !text.contains(&c_text) {
            text.push_str(": ");
            text.push_str(&c_text);
        }
        cause = c.source();
    }
    text
}

fn with_query(url: &str, query: &[(&str, &str)]) -> String {
    let mut out = url.to_string();
    for (i, (k, v)) in query.iter().enumerate() {
        out.push(if i == 0 { '?' } else { '&' });
        out.push_str(&format!("{k}={}", encode(v)));
    }
    out
}

fn page_query(token: &Option<String>) -> Vec<(&str, &str)> {
    // Without a token a server answers with everything, or with a first
    // page and the token for the next.
    token.iter().map(|t| ("pageToken", t.as_str())).collect()
}

fn next_page(next: Option<String>, current: &Option<String>) -> Result<Option<String>, RestError> {
    match next.filter(|t| !t.is_empty()) {
        Some(next) if Some(&next) == current.as_ref() => Err(RestError::Failed(
            "the catalog repeats a page of a listing".to_string(),
        )),
        next => Ok(next),
    }
}

fn listing(
    names: Result<Vec<String>, RestError>,
    what: &str,
) -> Result<Vec<String>, ConnectorError> {
    match names {
        Ok(names) => Ok(names),
        Err(RestError::NotFound(_)) => Ok(Vec::new()),
        Err(RestError::Forbidden(m)) => {
            warn!("the catalog refuses to list {what}: {m}");
            Ok(Vec::new())
        }
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_one_path_segment() {
        assert_eq!(encode("sales_2024"), "sales_2024");
        assert_eq!(encode("a/b?c#d e"), "a%2Fb%3Fc%23d%20e");
        assert_eq!(encode("訂單"), "%E8%A8%82%E5%96%AE");
        for bad in ["", ".", "..", "a\u{1F}b"] {
            assert!(!addressable(bad), "{bad:?}");
        }
        assert!(addressable("a.b"));
    }

    #[test]
    fn settings_are_checked_before_connecting() {
        let with = |f: &dyn Fn(&mut RestCatalogConfig)| {
            let mut c = RestCatalogConfig::new("https://catalog.example.com/api");
            f(&mut c);
            c.validate()
        };
        assert_eq!(with(&|_| {}), Ok(()));
        assert_eq!(with(&|c| c.secret = Some("token".into())), Ok(()));
        for uri in [
            "catalog.example.com",
            "thrift://h:9083",
            "https://h/?warehouse=w",
            "https://u:pw-1234@h/",
        ] {
            let err = with(&|c| c.uri = uri.into()).unwrap_err();
            assert!(!err.contains("pw-1234"), "{err}");
        }
        assert!(with(&|c| c.client_id = Some("id".into())).is_err());
        assert!(with(&|c| c.oauth2_scope = Some("s".into())).is_err());
    }

    #[test]
    fn debug_hides_the_secret() {
        let mut c = RestCatalogConfig::new("https://h");
        c.secret = Some("s3cr3t".into());
        assert!(!format!("{c:?}").contains("s3cr3t"));
    }

    #[test]
    fn a_secret_over_plain_http_is_noticed() {
        let targets = |uri: &str, id: Option<&str>, oauth: Option<&str>| {
            let mut c = RestCatalogConfig::new(uri);
            c.secret = Some("s".into());
            c.client_id = id.map(Into::into);
            c.oauth2_server_uri = oauth.map(Into::into);
            c.cleartext_targets().len()
        };
        assert_eq!(targets("https://h", None, None), 0);
        assert_eq!(targets("http://h", None, None), 1);
        assert_eq!(targets("http://127.0.0.1:8181", Some("id"), None), 0);
        assert_eq!(targets("http://[::1]:8181", None, None), 0);
        assert_eq!(targets("https://h", Some("id"), Some("http://auth/t")), 1);
    }
}
