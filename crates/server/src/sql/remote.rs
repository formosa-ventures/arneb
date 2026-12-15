//! `arneb sql --server`: statements run on a server through `/api/v2`.
//!
//! A statement is submitted to `POST /api/v2/statements`, polled with
//! `GET /statements/{id}?wait_ms=` until it ends, and its rows fetched page
//! by page from `/statements/{id}/results`. It is then released with
//! `DELETE /statements/{id}`, the same call that cancels it on Ctrl-C.
//!
//! Rows arrive as Trino-encoded JSON. They are turned back into Arrow
//! with the column types the server reports, so the REPL's formatter
//! writes them exactly as it writes a local result. A column whose cells
//! do not decode as their type (a nested value the server cut to
//! `max_cell_bytes`) is shown as text.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use base64::Engine as _;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;

/// How long a poll asks the server to wait for the statement to change.
/// A server whose `max_wait_ms` is lower says so, and later polls use its
/// limit instead.
const POLL_WAIT_MS: u64 = 1000;
/// The pause between polls when the server allows no wait at all, so the
/// client does not spin.
const MIN_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How long one request may take: a poll waits about [`POLL_WAIT_MS`], and a
/// page is at most a few MiB.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
/// How long cancelling or releasing a statement may take before the REPL
/// moves on.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

/// The credentials sent with each request.
#[derive(Clone)]
pub(crate) enum Auth {
    /// None: the server runs with `[auth] type = "none"`.
    None,
    /// An API token (`Authorization: Bearer`).
    Token(String),
    /// A user and a password (`Authorization: Basic`).
    Basic { user: String, password: String },
}

impl std::fmt::Debug for Auth {
    /// Never shows a secret.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Token(_) => f.write_str("Token(…)"),
            Self::Basic { user, .. } => write!(f, "Basic({user}, …)"),
        }
    }
}

/// A server reached over `/api/v2`, with the session's default catalog and
/// schema.
pub(crate) struct Remote {
    client: reqwest::Client,
    /// The Web port's base URL, without a trailing `/`.
    server: String,
    auth: Auth,
    pub(crate) catalog: Option<String>,
    pub(crate) schema: Option<String>,
    max_rows: Option<usize>,
    /// The `wait_ms` polls send: [`POLL_WAIT_MS`], or the server's
    /// `max_wait_ms` once it has refused a longer wait.
    poll_wait_ms: AtomicU64,
}

/// A finished statement's rows, ready for the formatter.
pub(crate) struct RemoteResult {
    pub(crate) schema: SchemaRef,
    pub(crate) batch: Option<RecordBatch>,
    /// Why the server kept only part of the rows, when it did.
    pub(crate) truncated: Option<String>,
    /// Values the server cut, to print as a warning.
    pub(crate) warnings: Vec<String>,
}

#[derive(Deserialize)]
struct Status {
    id: String,
    state: String,
    #[serde(default)]
    columns: Option<Vec<Column>>,
    #[serde(default)]
    truncated: bool,
    #[serde(default)]
    truncated_by: Option<String>,
    #[serde(default)]
    truncated_hint: Option<String>,
    #[serde(default)]
    max_rows: Option<usize>,
    #[serde(default)]
    first_page: Option<Page>,
    #[serde(default)]
    error: Option<Value>,
}

#[derive(Deserialize, Clone)]
struct Column {
    name: String,
    #[serde(rename = "type")]
    type_name: String,
}

#[derive(Deserialize)]
struct Page {
    rows: Vec<Vec<Value>>,
    #[serde(default)]
    next_cursor: Option<u64>,
    #[serde(default)]
    truncated_cells: u64,
}

#[derive(Deserialize)]
struct Listing {
    items: Vec<Named>,
    #[serde(default)]
    truncated: bool,
}

#[derive(Deserialize)]
struct Named {
    name: String,
}

#[derive(Deserialize)]
struct Description {
    columns: Vec<DescribedColumn>,
}

/// A table column, as the describe route reports it (or, locally, as the
/// table's schema has it).
#[derive(Deserialize)]
pub(crate) struct DescribedColumn {
    pub(crate) name: String,
    #[serde(rename = "type")]
    pub(crate) type_name: String,
    pub(crate) nullable: bool,
}

#[derive(Deserialize)]
struct Whoami {
    user: String,
    via: String,
}

impl Remote {
    pub(crate) fn new(
        server: &str,
        auth: Auth,
        ca_cert: Option<&std::path::Path>,
        catalog: Option<String>,
        schema: Option<String>,
        max_rows: Option<usize>,
    ) -> Result<Self, String> {
        let server = super::profile::normalize_server(server);
        let url = reqwest::Url::parse(&server)
            .map_err(|e| format!("--server {server} is not a URL: {e}"))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(format!(
                "--server {server}: use an http:// or https:// URL of the server's Web port"
            ));
        }
        Ok(Self {
            client: crate::http_client::client(REQUEST_TIMEOUT, ca_cert)?,
            server,
            auth,
            catalog,
            schema,
            max_rows,
            poll_wait_ms: AtomicU64::new(POLL_WAIT_MS),
        })
    }

    /// The server's base URL, as the banner shows it.
    pub(crate) fn server(&self) -> &str {
        &self.server
    }

    /// `/api/v2/<segments...>`, each segment percent-encoded.
    fn url(&self, segments: &[&str]) -> reqwest::Url {
        let mut url = reqwest::Url::parse(&self.server).expect("checked in Remote::new");
        url.path_segments_mut()
            .expect("an http(s) URL has a path")
            .pop_if_empty()
            .extend(["api", "v2"])
            .extend(segments);
        url
    }

    fn request(&self, method: reqwest::Method, url: reqwest::Url) -> reqwest::RequestBuilder {
        let request = self.client.request(method, url);
        match &self.auth {
            Auth::None => request,
            Auth::Token(token) => request.bearer_auth(token),
            Auth::Basic { user, password } => request.basic_auth(user, Some(password)),
        }
    }

    /// Sends `request` and parses a successful reply; an HTTP error becomes
    /// its envelope's message.
    async fn call<T: DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<T, String> {
        let (status, body) = self.send(request).await?;
        self.parse(status, &body)
    }

    /// Sends `request` and reads the whole reply, whatever its status.
    async fn send(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let response = request.send().await.map_err(|e| self.unreachable(&e))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|e| format!("cannot read the reply from {}: {}", self.server, chain(&e)))?;
        Ok((status, body))
    }

    /// A successful reply's body, parsed; an HTTP error becomes its
    /// envelope's message.
    fn parse<T: DeserializeOwned>(
        &self,
        status: reqwest::StatusCode,
        body: &str,
    ) -> Result<T, String> {
        if !status.is_success() {
            return Err(self.refusal(status, body));
        }
        serde_json::from_str(body).map_err(|e| {
            format!(
                "{} sent a reply arneb cannot read ({e}); is it an arneb server's Web port?",
                self.server
            )
        })
    }

    /// What to tell the user about an HTTP error reply: its envelope's
    /// message, and for a `401` how to sign in.
    pub(crate) fn refusal(&self, status: reqwest::StatusCode, body: &str) -> String {
        match status.as_u16() {
            401 => format!(
                "{} refused the credentials ({}): pass a token (ARNEB_TOKEN, \
                 --token-file or arneb login) or --user",
                self.server,
                crate::http_client::envelope_message(body)
                    .unwrap_or_else(|| "unauthenticated".to_string())
            ),
            _ => crate::http_client::error_message(status, body),
        }
    }

    /// `method` on `/api/v2/<segments...>` with `query` and, when given, a
    /// JSON `body`; a successful reply's JSON (`null` when it has no body,
    /// as a `204` does). An HTTP error becomes its envelope's message.
    pub(crate) async fn api(
        &self,
        method: reqwest::Method,
        segments: &[&str],
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Value, String> {
        let mut url = self.url(segments);
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query {
                pairs.append_pair(key, value);
            }
        }
        let mut request = self.request(method, url);
        if let Some(body) = body {
            request = request.json(body);
        }
        let (status, text) = self.send(request).await?;
        if status.is_success() && text.trim().is_empty() {
            return Ok(Value::Null);
        }
        self.parse(status, &text)
    }

    fn unreachable(&self, e: &reqwest::Error) -> String {
        format!("cannot reach {}: {}", self.server, chain(e))
    }

    /// Who the server says we are: `(user, how)`.
    pub(crate) async fn whoami(&self) -> Result<(String, String), String> {
        let me: Whoami = self
            .call(self.request(reqwest::Method::GET, self.url(&["whoami"])))
            .await?;
        Ok((me.user, me.via))
    }

    /// Runs `sql` to the end and returns its rows. The statement's id is
    /// put in `running` once the server has it, so a caller that stops
    /// waiting (Ctrl-C) can [`Self::cancel`] it.
    pub(crate) async fn query(
        &self,
        sql: &str,
        running: &Mutex<Option<String>>,
    ) -> Result<RemoteResult, String> {
        let mut body = serde_json::json!({ "sql": sql });
        if let Some(catalog) = &self.catalog {
            body["catalog"] = Value::from(catalog.as_str());
        }
        if let Some(schema) = &self.schema {
            body["schema"] = Value::from(schema.as_str());
        }
        if let Some(max_rows) = self.max_rows {
            body["max_rows"] = Value::from(max_rows);
        }
        // Submitted without waiting, so the id is known (and Ctrl-C can
        // cancel the statement) before it runs for long.
        let mut url = self.url(&["statements"]);
        url.query_pairs_mut().append_pair("wait_ms", "0");
        let mut status: Status = self
            .call(self.request(reqwest::Method::POST, url).json(&body))
            .await?;
        *running.lock().expect("not poisoned") = Some(status.id.clone());
        let result = self.finish(&mut status).await;
        // Done with it: release its rows on the server.
        self.release(&status.id).await;
        running.lock().expect("not poisoned").take();
        result
    }

    /// Polls `status` until the statement ends, then reads every page.
    async fn finish(&self, status: &mut Status) -> Result<RemoteResult, String> {
        while matches!(status.state.as_str(), "queued" | "running") {
            *status = self.poll(&status.id).await?;
        }
        match status.state.as_str() {
            "finished" => {}
            "cancelled" => {
                let why = status.error.as_ref().map(error_text).unwrap_or_default();
                return Err(if why.is_empty() {
                    "statement cancelled".to_string()
                } else {
                    format!("statement cancelled: {why}")
                });
            }
            _ => {
                return Err(status
                    .error
                    .as_ref()
                    .map(error_text)
                    .filter(|m| !m.is_empty())
                    .unwrap_or_else(|| format!("statement {}", status.state)))
            }
        }
        let columns = status.columns.clone().unwrap_or_default();
        let mut warnings = Vec::new();
        let truncated = status.truncated.then(|| truncation_warning(status));
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut cut_cells = 0u64;
        let mut next = match status.first_page.take() {
            Some(page) => {
                cut_cells += page.truncated_cells;
                rows.extend(page.rows);
                page.next_cursor
            }
            None if columns.is_empty() => None,
            None => Some(0),
        };
        while let Some(cursor) = next {
            let mut url = self.url(&["statements", &status.id, "results"]);
            url.query_pairs_mut()
                .append_pair("cursor", &cursor.to_string());
            let page: Page = self.call(self.request(reqwest::Method::GET, url)).await?;
            cut_cells += page.truncated_cells;
            if page.rows.is_empty() && page.next_cursor == Some(cursor) {
                return Err(format!("{} sent no rows at cursor {cursor}", self.server));
            }
            rows.extend(page.rows);
            next = page.next_cursor;
        }
        if cut_cells > 0 {
            let noun = if cut_cells == 1 { "value" } else { "values" };
            warnings.push(format!(
                "{cut_cells} {noun} longer than the server's max_cell_bytes were cut \
                 (they end with …)"
            ));
        }
        let (schema, batch) = to_arrow(&columns, rows)?;
        Ok(RemoteResult {
            schema,
            batch,
            truncated,
            warnings,
        })
    }

    /// One poll of statement `id`. A server whose `max_wait_ms` is below the
    /// wait asked for refuses it and names its limit in the hint: the poll
    /// is then retried with that limit, which later polls keep.
    async fn poll(&self, id: &str) -> Result<Status, String> {
        loop {
            let wait_ms = self.poll_wait_ms.load(Ordering::Relaxed);
            if wait_ms == 0 {
                tokio::time::sleep(MIN_POLL_INTERVAL).await;
            }
            let mut url = self.url(&["statements", id]);
            url.query_pairs_mut()
                .append_pair("wait_ms", &wait_ms.to_string());
            let (status, body) = self.send(self.request(reqwest::Method::GET, url)).await?;
            if status == reqwest::StatusCode::BAD_REQUEST {
                if let Some(max) = max_wait_hint(&body).filter(|max| *max < wait_ms) {
                    self.poll_wait_ms.store(max, Ordering::Relaxed);
                    continue;
                }
            }
            return self.parse(status, &body);
        }
    }

    /// Cancels a statement that is still running, or releases one that has
    /// ended; returns whether the server confirmed it. The server cancels
    /// a statement it hears nothing about after its idle timeout anyway.
    pub(crate) async fn cancel(&self, id: &str) -> bool {
        self.release(id).await
    }

    async fn release(&self, id: &str) -> bool {
        let request = self
            .request(reqwest::Method::DELETE, self.url(&["statements", id]))
            .timeout(CANCEL_TIMEOUT);
        matches!(request.send().await, Ok(r) if r.status().is_success())
    }

    /// The tables of the default schema.
    pub(crate) async fn tables(&self) -> Result<Vec<String>, String> {
        let (catalog, schema) = self.default_schema()?;
        let listing: Listing = self
            .call(self.request(
                reqwest::Method::GET,
                self.url(&["catalogs", catalog, "schemas", schema, "tables"]),
            ))
            .await?;
        if listing.truncated {
            eprintln!(
                "Warning: the server listed only the first {} tables",
                listing.items.len()
            );
        }
        Ok(listing.items.into_iter().map(|n| n.name).collect())
    }

    fn default_schema(&self) -> Result<(&str, &str), String> {
        match (&self.catalog, &self.schema) {
            (Some(catalog), Some(schema)) => Ok((catalog, schema)),
            _ => Err(
                "no schema is selected: run USE catalog.schema, or pass --catalog and --schema"
                    .to_string(),
            ),
        }
    }

    /// The columns of `table` (`t`, `s.t` or `c.s.t`), and its full name.
    pub(crate) async fn describe(
        &self,
        table: &str,
    ) -> Result<(String, Vec<DescribedColumn>), String> {
        let parts = split_name(table)?;
        let (catalog, schema, name) = match parts.as_slice() {
            [t] => {
                let (c, s) = self.default_schema()?;
                (c.to_string(), s.to_string(), t.clone())
            }
            [s, t] => {
                let catalog = self.catalog.clone().ok_or_else(|| {
                    "no catalog is selected: name the table as catalog.schema.table, or run \
                     USE catalog.schema"
                        .to_string()
                })?;
                (catalog, s.clone(), t.clone())
            }
            [c, s, t] => (c.clone(), s.clone(), t.clone()),
            _ => return Err(format!("{table} is not a table name")),
        };
        let description: Description = self
            .call(self.request(
                reqwest::Method::GET,
                self.url(&["catalogs", &catalog, "schemas", &schema, "tables", &name]),
            ))
            .await?;
        Ok((
            format!(
                "{}.{}.{}",
                super::format::quote_ident(&catalog),
                super::format::quote_ident(&schema),
                super::format::quote_ident(&name)
            ),
            description.columns,
        ))
    }

    /// `USE catalog.schema` or `USE schema`: checks that the schema exists,
    /// then makes it the default for later statements.
    pub(crate) async fn use_schema(&mut self, target: &str) -> Result<(), String> {
        let parts = split_name(target)?;
        let (catalog, schema) = match parts.as_slice() {
            [s] => (
                self.catalog
                    .clone()
                    .ok_or_else(|| format!("no catalog is selected: USE catalog.{s}"))?,
                s.clone(),
            ),
            [c, s] => (c.clone(), s.clone()),
            _ => return Err(format!("USE {target}: name a schema or catalog.schema")),
        };
        let mut url = self.url(&["catalogs", &catalog, "schemas", &schema, "tables"]);
        url.query_pairs_mut().append_pair("limit", "1");
        let _: Listing = self.call(self.request(reqwest::Method::GET, url)).await?;
        self.catalog = Some(catalog);
        self.schema = Some(schema);
        Ok(())
    }
}

/// An error and its sources, joined: reqwest's own message alone ("error
/// sending request") hides the cause, such as a certificate problem.
fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(e) = source {
        let next = e.to_string();
        if !text.contains(&next) {
            text.push_str(": ");
            text.push_str(&next);
        }
        source = e.source();
    }
    text
}

/// The limit in a refused wait's hint (`wait_ms must be at most N`).
fn max_wait_hint(body: &str) -> Option<u64> {
    let envelope: Value = serde_json::from_str(body).ok()?;
    let error = envelope.get("error")?;
    if error.get("code")?.as_str()? != "invalid_argument" {
        return None;
    }
    error
        .get("hint")?
        .as_str()?
        .trim()
        .strip_prefix("wait_ms must be at most ")?
        .trim()
        .parse()
        .ok()
}

/// A statement error's message, as local mode prints the same error.
fn error_text(error: &Value) -> String {
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    message
        .strip_prefix("error: ")
        .unwrap_or(message)
        .trim()
        .to_string()
}

fn truncation_warning(status: &Status) -> String {
    let what = match status.truncated_by.as_deref() {
        Some("max_rows") => format!(
            "the result has more than {} rows: add a LIMIT or a filter, or raise --max-rows \
             (the server caps it)",
            status.max_rows.unwrap_or_default()
        ),
        Some("max_retained_bytes") => {
            "the rows reached the server's per-statement byte limit: select fewer or \
             narrower columns"
                .to_string()
        }
        Some("user_budget") => {
            "your statements' results reached your share of the server's memory".to_string()
        }
        Some("server_budget") => {
            "results across the server reached its memory budget: retry later".to_string()
        }
        _ => "the server kept only part of the result".to_string(),
    };
    match &status.truncated_hint {
        Some(hint) => format!("result truncated: {what} ({hint})"),
        None => format!("result truncated: {what}"),
    }
}

/// Splits `a.b."C d"` into its names: quoted parts as written, others in
/// lower case, as SQL reads them.
fn split_name(name: &str) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut chars = name.trim().chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                chars.next();
                current.push('"');
            }
            '"' => {
                quoted = !quoted;
                was_quoted = true;
            }
            '.' if !quoted => {
                parts.push(finish_part(&mut current, &mut was_quoted));
            }
            c if quoted => current.push(c),
            c => current.push(c.to_ascii_lowercase()),
        }
    }
    if quoted {
        return Err(format!("{name}: unclosed quote"));
    }
    parts.push(finish_part(&mut current, &mut was_quoted));
    if parts.iter().any(String::is_empty) {
        return Err(format!("{name} is not a name"));
    }
    Ok(parts)
}

fn finish_part(current: &mut String, was_quoted: &mut bool) -> String {
    let part = std::mem::take(current);
    let part = if *was_quoted {
        part
    } else {
        part.trim().to_string()
    };
    *was_quoted = false;
    part
}

/// `USE x` / `USE x.y`: the target, when `sql` is one. Comments are
/// ignored.
pub(crate) fn use_target(sql: &str) -> Option<String> {
    let sql = strip_comments(sql);
    let sql = sql.trim().trim_end_matches(';').trim();
    let (keyword, rest) = sql.split_at(sql.find(char::is_whitespace)?);
    keyword
        .eq_ignore_ascii_case("use")
        .then(|| rest.trim().to_string())
        .filter(|r| !r.is_empty())
}

/// `sql` with its `--` and `/* */` comments replaced by a space; quoted
/// identifiers and strings are kept as they are.
fn strip_comments(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' | '\'' => {
                out.push(c);
                for next in chars.by_ref() {
                    out.push(next);
                    if next == c {
                        break;
                    }
                }
            }
            '-' if chars.peek() == Some(&'-') => {
                for next in chars.by_ref() {
                    if next == '\n' {
                        break;
                    }
                }
                out.push(' ');
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut last = '\0';
                for next in chars.by_ref() {
                    if last == '*' && next == '/' {
                        break;
                    }
                    last = next;
                }
                out.push(' ');
            }
            c => out.push(c),
        }
    }
    out
}

/// The Arrow type of a Trino type name (`bigint`, `decimal(12,2)`,
/// `array(row("a" bigint))`, …); text for a type it does not know.
pub(crate) fn arrow_type(type_name: &str) -> DataType {
    let mut parser = TypeParser {
        text: type_name.as_bytes(),
        pos: 0,
    };
    match parser.parse() {
        Some(ty) if parser.at_end() => ty,
        _ => DataType::Utf8,
    }
}

struct TypeParser<'a> {
    text: &'a [u8],
    pos: usize,
}

impl TypeParser<'_> {
    fn skip_space(&mut self) {
        while self.text.get(self.pos).is_some_and(u8::is_ascii_whitespace) {
            self.pos += 1;
        }
    }

    fn at_end(&mut self) -> bool {
        self.skip_space();
        self.pos == self.text.len()
    }

    fn peek(&mut self) -> Option<u8> {
        self.skip_space();
        self.text.get(self.pos).copied()
    }

    fn eat(&mut self, byte: u8) -> bool {
        if self.peek() == Some(byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    /// A word: letters, digits and `_`.
    fn word(&mut self) -> Option<String> {
        self.skip_space();
        let start = self.pos;
        while self
            .text
            .get(self.pos)
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
        {
            self.pos += 1;
        }
        (self.pos > start)
            .then(|| String::from_utf8_lossy(&self.text[start..self.pos]).to_ascii_lowercase())
    }

    /// A field name: a quoted identifier or a word.
    fn name(&mut self) -> Option<String> {
        if !self.eat(b'"') {
            return self.word();
        }
        let mut name = Vec::new();
        loop {
            let byte = *self.text.get(self.pos)?;
            self.pos += 1;
            if byte == b'"' {
                if self.text.get(self.pos) == Some(&b'"') {
                    self.pos += 1;
                    name.push(b'"');
                } else {
                    break;
                }
            } else {
                name.push(byte);
            }
        }
        Some(String::from_utf8_lossy(&name).into_owned())
    }

    fn number(&mut self) -> Option<u32> {
        self.word()?.parse().ok()
    }

    fn numbers(&mut self) -> Option<Vec<u32>> {
        let mut values = Vec::new();
        if self.eat(b'(') {
            loop {
                values.push(self.number()?);
                if self.eat(b')') {
                    break;
                }
                if !self.eat(b',') {
                    return None;
                }
            }
        }
        Some(values)
    }

    /// `with time zone`, when it follows.
    fn with_time_zone(&mut self) -> bool {
        let save = self.pos;
        if self.word().as_deref() == Some("with")
            && self.word().as_deref() == Some("time")
            && self.word().as_deref() == Some("zone")
        {
            return true;
        }
        self.pos = save;
        false
    }

    fn parse(&mut self) -> Option<DataType> {
        let word = self.word()?;
        Some(match word.as_str() {
            "boolean" => DataType::Boolean,
            "tinyint" => DataType::Int8,
            "smallint" => DataType::Int16,
            "integer" | "int" => DataType::Int32,
            "bigint" => DataType::Int64,
            "real" => DataType::Float32,
            "double" => DataType::Float64,
            "varchar" | "char" => {
                self.numbers()?;
                DataType::Utf8
            }
            "varbinary" => DataType::Binary,
            "date" => DataType::Date32,
            "unknown" => DataType::Null,
            "decimal" => match self.numbers()?.as_slice() {
                [p, s] if *p <= 38 => DataType::Decimal128(*p as u8, *s as i8),
                [p, s] if *p <= 76 => DataType::Decimal256(*p as u8, *s as i8),
                [p] if *p <= 38 => DataType::Decimal128(*p as u8, 0),
                _ => return None,
            },
            "time" => {
                let precision = self.numbers()?.first().copied().unwrap_or(3);
                if self.with_time_zone() {
                    DataType::Utf8
                } else {
                    match precision {
                        0 => DataType::Time32(TimeUnit::Second),
                        1..=3 => DataType::Time32(TimeUnit::Millisecond),
                        4..=6 => DataType::Time64(TimeUnit::Microsecond),
                        _ => DataType::Time64(TimeUnit::Nanosecond),
                    }
                }
            }
            "timestamp" => {
                let precision = self.numbers()?.first().copied().unwrap_or(3);
                let unit = match precision {
                    0 => TimeUnit::Second,
                    1..=3 => TimeUnit::Millisecond,
                    4..=6 => TimeUnit::Microsecond,
                    _ => TimeUnit::Nanosecond,
                };
                let zone = self.with_time_zone().then(|| Arc::from("UTC"));
                DataType::Timestamp(unit, zone)
            }
            "array" => {
                if !self.eat(b'(') {
                    return None;
                }
                let item = self.parse()?;
                if !self.eat(b')') {
                    return None;
                }
                DataType::List(Arc::new(Field::new("item", item, true)))
            }
            "map" => {
                if !self.eat(b'(') {
                    return None;
                }
                let key = self.parse()?;
                if !self.eat(b',') {
                    return None;
                }
                let value = self.parse()?;
                if !self.eat(b')') {
                    return None;
                }
                let entries = Fields::from(vec![
                    Field::new("key", key, false),
                    Field::new("value", value, true),
                ]);
                DataType::Map(
                    Arc::new(Field::new("entries", DataType::Struct(entries), false)),
                    false,
                )
            }
            "row" => {
                if !self.eat(b'(') {
                    return None;
                }
                let mut fields = Vec::new();
                loop {
                    let name = self.name()?;
                    let ty = self.parse()?;
                    fields.push(Field::new(name, ty, true));
                    if self.eat(b')') {
                        break;
                    }
                    if !self.eat(b',') {
                        return None;
                    }
                }
                DataType::Struct(Fields::from(fields))
            }
            // `interval day to second`, `json`, `uuid`, …: shown as text.
            _ => return None,
        })
    }
}

/// The rows of a result as one Arrow batch with the columns' types (`None`
/// for a statement with no result columns).
fn to_arrow(
    columns: &[Column],
    rows: Vec<Vec<Value>>,
) -> Result<(SchemaRef, Option<RecordBatch>), String> {
    if columns.is_empty() {
        return Ok((Arc::new(Schema::empty()), None));
    }
    let mut cells: Vec<Vec<Value>> = vec![Vec::with_capacity(rows.len()); columns.len()];
    for row in rows {
        let mut row = row.into_iter();
        for column in cells.iter_mut() {
            column.push(row.next().unwrap_or(Value::Null));
        }
    }
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
    for (column, values) in columns.iter().zip(cells) {
        let ty = arrow_type(&column.type_name);
        let typed = Field::new(&column.name, ty.clone(), true);
        let normalized: Vec<Value> = values.iter().map(|v| normalize(&ty, v)).collect();
        let (field, array) = match decode_column(&typed, normalized) {
            Ok(array) => (typed, array),
            Err(_) => (
                Field::new(&column.name, DataType::Utf8, true),
                text_column(&values),
            ),
        };
        fields.push(field);
        arrays.push(array);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|e| e.to_string())?;
    Ok((schema, Some(batch)))
}

/// Rewrites the Trino encodings the JSON decoder reads differently: binary
/// is base64 (the decoder takes hex), and a zoned timestamp ends in ` UTC`.
fn normalize(ty: &DataType, value: &Value) -> Value {
    match (ty, value) {
        (DataType::Binary, Value::String(text)) => {
            match base64::engine::general_purpose::STANDARD.decode(text) {
                Ok(bytes) => Value::String(bytes.iter().map(|b| format!("{b:02x}")).collect()),
                Err(_) => value.clone(),
            }
        }
        (DataType::Timestamp(_, Some(_)), Value::String(text)) => match text.strip_suffix(" UTC") {
            Some(instant) => Value::String(format!("{instant}Z")),
            None => value.clone(),
        },
        (DataType::List(item), Value::Array(items)) => Value::Array(
            items
                .iter()
                .map(|v| normalize(item.data_type(), v))
                .collect(),
        ),
        (DataType::Struct(fields), Value::Array(items)) => Value::Array(
            fields
                .iter()
                .zip(items)
                .map(|(f, v)| normalize(f.data_type(), v))
                .collect(),
        ),
        (DataType::Map(entries, _), Value::Object(map)) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => Value::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), normalize(kv[1].data_type(), v)))
                    .collect(),
            ),
            _ => value.clone(),
        },
        _ => value.clone(),
    }
}

/// Decodes one column's cells as `field`'s type.
fn decode_column(field: &Field, values: Vec<Value>) -> Result<ArrayRef, String> {
    let rows = values.len();
    let schema = Arc::new(Schema::new(vec![field.clone()]));
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone())
        .with_batch_size(rows.max(1))
        .with_struct_mode(arrow_json::StructMode::ListOnly)
        .build_decoder()
        .map_err(|e| e.to_string())?;
    let mut buffer = Vec::new();
    for value in values {
        serde_json::to_writer(&mut buffer, &[value]).map_err(|e| e.to_string())?;
        buffer.push(b'\n');
    }
    let mut offset = 0;
    while offset < buffer.len() {
        let read = decoder
            .decode(&buffer[offset..])
            .map_err(|e| e.to_string())?;
        if read == 0 {
            break;
        }
        offset += read;
    }
    let batch = decoder
        .flush()
        .map_err(|e| e.to_string())?
        .unwrap_or_else(|| RecordBatch::new_empty(schema));
    if batch.num_rows() != rows {
        return Err(format!("decoded {} of {rows} rows", batch.num_rows()));
    }
    Ok(batch.column(0).clone())
}

/// Cells as text: strings as they are, other values as their JSON.
fn text_column(values: &[Value]) -> ArrayRef {
    Arc::new(StringArray::from_iter(values.iter().map(|v| match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn col(name: &str, ty: &str) -> Column {
        Column {
            name: name.into(),
            type_name: ty.into(),
        }
    }

    fn table(columns: &[Column], rows: Vec<Vec<Value>>) -> String {
        let (schema, batch) = to_arrow(columns, rows).unwrap();
        let batches: Vec<RecordBatch> = batch.into_iter().collect();
        let mut out = Vec::new();
        super::super::format::write_text(
            super::super::OutputFormat::Table,
            &schema,
            &batches,
            &mut out,
        )
        .unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn trino_type_names_map_to_arrow() {
        assert_eq!(arrow_type("bigint"), DataType::Int64);
        assert_eq!(arrow_type("varchar(10)"), DataType::Utf8);
        assert_eq!(arrow_type("decimal(12,2)"), DataType::Decimal128(12, 2));
        assert_eq!(
            arrow_type("timestamp(6)"),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            arrow_type("timestamp(3) with time zone"),
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
        );
        assert_eq!(
            arrow_type("array(bigint)"),
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
        );
        let DataType::Struct(fields) = arrow_type(r#"row("a b" bigint, "x""y" array(varchar))"#)
        else {
            panic!("a row is a struct");
        };
        assert_eq!(fields[0].name(), "a b");
        assert_eq!(fields[1].name(), "x\"y");
        assert!(matches!(
            arrow_type("map(varchar, bigint)"),
            DataType::Map(..)
        ));
        assert_eq!(arrow_type("interval day to second"), DataType::Utf8);
        assert_eq!(arrow_type("decimal(12,2"), DataType::Utf8);
        assert_eq!(arrow_type("unknown"), DataType::Null);
    }

    #[test]
    fn rows_decode_to_their_types_and_render_as_local_results_do() {
        let columns = [
            col("id", "bigint"),
            col("s", "varchar"),
            col("f", "decimal(2,1)"),
            col("d", "date"),
            col("ts", "timestamp(6)"),
            col("arr", "array(bigint)"),
            col("n", "double"),
            col("sa", "array(varchar)"),
        ];
        let rows = vec![
            vec![
                json!(1),
                json!("x"),
                json!("2.5"),
                json!("2024-01-02"),
                json!("2024-01-02 03:04:05.123000"),
                json!([1, 2]),
                json!("NaN"),
                json!(["a", null]),
            ],
            vec![
                json!(2),
                Value::Null,
                json!("3.5"),
                json!("2024-02-03"),
                json!("2024-01-02 03:04:05.000000"),
                json!([1, 2]),
                json!(1.5),
                json!(["a", null]),
            ],
        ];
        let (schema, _) = to_arrow(&columns, rows.clone()).unwrap();
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(2).data_type(), &DataType::Decimal128(2, 1));
        // What `arneb sql` prints for the same query on a local file.
        let expected = "\
+----+------+-----+------------+-------------------------+--------+-----+-----------+
| id | s    | f   | d          | ts                      | arr    | n   | sa        |
+----+------+-----+------------+-------------------------+--------+-----+-----------+
| 1  | x    | 2.5 | 2024-01-02 | 2024-01-02T03:04:05.123 | [1, 2] | NaN | [a, NULL] |
| 2  | NULL | 3.5 | 2024-02-03 | 2024-01-02T03:04:05     | [1, 2] | 1.5 | [a, NULL] |
+----+------+-----+------------+-------------------------+--------+-----+-----------+
(2 rows)
";
        assert_eq!(table(&columns, rows), expected);
    }

    #[test]
    fn binary_zoned_timestamps_rows_and_maps_decode() {
        let columns = [
            col("b", "varbinary"),
            col("tz", "timestamp(3) with time zone"),
            col("r", r#"row("a" bigint, "b" varchar)"#),
            col("m", "map(varchar, bigint)"),
        ];
        let rows = vec![vec![
            json!("/wA="),
            json!("2024-01-02 03:04:05.123 UTC"),
            json!([1, "x"]),
            json!({"k": 7}),
        ]];
        let (schema, batch) = to_arrow(&columns, rows).unwrap();
        for (i, ty) in [
            DataType::Binary,
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        ]
        .iter()
        .enumerate()
        {
            assert_eq!(schema.field(i).data_type(), ty);
        }
        assert!(matches!(schema.field(2).data_type(), DataType::Struct(_)));
        assert!(matches!(schema.field(3).data_type(), DataType::Map(..)));
        let batch = batch.unwrap();
        let shown = arrow::util::display::array_value_to_string(batch.column(0), 0).unwrap();
        assert_eq!(shown, "ff00");
    }

    #[test]
    fn doubles_with_17_significant_digits_parse_exactly() {
        // Each one parses one ulp off without serde_json's float_roundtrip.
        let expected = [
            985.6906946328695_f64,
            212.91890726713459,
            479.60756426982596,
            92.42132512813595,
            925.9338926496359,
            0.30000000000000004,
        ];
        let body = serde_json::to_string(&json!({ "rows": [expected] })).unwrap();
        let page: Page = serde_json::from_str(&body).unwrap();
        let columns: Vec<Column> = (0..expected.len())
            .map(|i| col(&format!("c{i}"), "double"))
            .collect();
        let (_, batch) = to_arrow(&columns, page.rows).unwrap();
        let batch = batch.unwrap();
        for (i, want) in expected.iter().enumerate() {
            let got = batch
                .column(i)
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .unwrap()
                .value(0);
            assert_eq!(got.to_bits(), want.to_bits(), "{want}");
        }
    }

    #[test]
    fn a_cell_that_does_not_decode_makes_its_column_text() {
        let columns = [col("a", "array(bigint)"), col("n", "bigint")];
        let rows = vec![vec![json!("[1,2,3…"), json!(1)], vec![json!([4]), json!(2)]];
        let (schema, batch) = to_arrow(&columns, rows).unwrap();
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(1).data_type(), &DataType::Int64);
        let batch = batch.unwrap();
        let shown = arrow::util::display::array_value_to_string(batch.column(0), 1).unwrap();
        assert_eq!(shown, "[4]");
    }

    #[test]
    fn a_result_with_no_rows_keeps_its_columns() {
        let (schema, batch) = to_arrow(&[col("x", "bigint")], Vec::new()).unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(batch.unwrap().num_rows(), 0);
        let (schema, batch) = to_arrow(&[], Vec::new()).unwrap();
        assert!(schema.fields().is_empty() && batch.is_none());
    }

    #[test]
    fn names_split_on_dots_outside_quotes() {
        assert_eq!(split_name("Cat.Sch.T").unwrap(), ["cat", "sch", "t"]);
        assert_eq!(
            split_name(r#"c."My.Schema"."a""b""#).unwrap(),
            ["c", "My.Schema", "a\"b"]
        );
        assert!(split_name("a..b").is_err());
        assert!(split_name("\"a").is_err());
    }

    #[test]
    fn use_statements_are_recognized() {
        let target = |sql: &str| use_target(sql);
        assert_eq!(target("USE file.default;").as_deref(), Some("file.default"));
        assert_eq!(target("  use\n  x ").as_deref(), Some("x"));
        assert_eq!(target("user"), None);
        assert_eq!(target("USE"), None);
        assert_eq!(target("SELECT 1"), None);
        // Comments are not part of the name.
        assert_eq!(target("USE a.b -- note").as_deref(), Some("a.b"));
        assert_eq!(target("USE a.b; -- note").as_deref(), Some("a.b"));
        assert_eq!(target("-- pick one\nUSE a.b").as_deref(), Some("a.b"));
        assert_eq!(target("USE /* x */ a.b /* y */").as_deref(), Some("a.b"));
        assert_eq!(target("USE a.\"b -- c\"").as_deref(), Some("a.\"b -- c\""));
        assert_eq!(target("USE -- nothing"), None);
    }

    #[test]
    fn a_refused_wait_names_the_server_limit() {
        let refused = r#"{"error":{"code":"invalid_argument","message":"wait_ms 1000 is above the maximum","hint":"wait_ms must be at most 200"}}"#;
        assert_eq!(max_wait_hint(refused), Some(200));
        assert_eq!(
            max_wait_hint(r#"{"error":{"code":"invalid_argument","message":"m","hint":"other"}}"#),
            None
        );
        assert_eq!(max_wait_hint("not json"), None);
    }

    #[test]
    fn statement_errors_read_as_local_ones() {
        assert_eq!(
            error_text(
                &json!({"code": "table_not_found", "message": "error: table not found: nope\n\n"})
            ),
            "table not found: nope"
        );
    }

    #[test]
    fn credentials_never_show_in_debug_output() {
        let shown = format!(
            "{:?} {:?}",
            Auth::Token("arneb_secret".into()),
            Auth::Basic {
                user: "alice".into(),
                password: "hunter2".into()
            }
        );
        assert!(
            !shown.contains("secret") && !shown.contains("hunter2"),
            "{shown}"
        );
    }
}
