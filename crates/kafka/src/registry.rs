//! Client of a Confluent-compatible schema registry.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};

use crate::config::KafkaConfig;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How often each server is asked before a request fails, and the wait in
/// between.
const ROUNDS: u32 = 3;
const PAUSE: Duration = Duration::from_millis(200);
/// Largest answer read.
const MAX_ANSWER: usize = 16 << 20;
/// Most schemas that one schema may use, directly or not.
const MAX_REFERENCES: usize = 500;

const ACCEPT: &str = "application/vnd.schemaregistry.v1+json, application/json";

/// What messages of a schema look like.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Kind {
    Avro,
    /// JSON text.
    Json,
    Protobuf,
}

impl Kind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Avro => "Avro",
            Self::Json => "JSON",
            Self::Protobuf => "Protobuf",
        }
    }
}

/// A schema with everything needed to read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Registered {
    pub(crate) id: i32,
    pub(crate) kind: Kind,
    pub(crate) text: String,
    /// The schemas it uses, each after those that it uses itself.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) references: Vec<Reference>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Reference {
    /// What the schema that uses it calls it.
    pub(crate) name: String,
    pub(crate) text: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SchemaAnswer {
    /// Missing in the answer about an ID.
    id: Option<i32>,
    schema: String,
    /// Missing for Avro.
    schema_type: Option<String>,
    #[serde(default)]
    references: Vec<ReferenceAnswer>,
}

#[derive(Deserialize)]
struct ReferenceAnswer {
    name: String,
    subject: String,
    version: i32,
}

#[derive(Deserialize)]
struct ErrorAnswer {
    error_code: i64,
    message: Option<String>,
}

pub(crate) struct Registry {
    http: Client,
    servers: Vec<Url>,
    login: Option<(String, String)>,
    /// The schemas looked up by ID. One never changes.
    by_id: Mutex<HashMap<i32, Arc<Registered>>>,
    /// The schemas whose omitted fields were logged.
    warned: Mutex<HashSet<i32>>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("servers", &self.servers)
            .finish_non_exhaustive()
    }
}

impl Registry {
    /// `None` if the catalog has none.
    pub(crate) fn new(config: &KafkaConfig) -> Result<Option<Self>, String> {
        let servers = config.registry_servers()?;
        if servers.is_empty() {
            return Ok(None);
        }
        let mut http = Client::builder()
            .connect_timeout(Duration::from_secs(config.connect_timeout_secs))
            .timeout(REQUEST_TIMEOUT)
            // The password goes only where the configuration says.
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("arneb/", env!("CARGO_PKG_VERSION")));
        if let Some(path) = &config.schema_registry_ssl_root_cert {
            let bad = |e: String| format!("schema_registry_ssl_root_cert: {e}");
            let pem = std::fs::read(path).map_err(|e| bad(e.to_string()))?;
            let certificates =
                reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| bad(e.to_string()))?;
            if certificates.is_empty() {
                return Err(bad("no certificate in the file".into()));
            }
            http = http.tls_certs_only(certificates);
        }
        Ok(Some(Self {
            http: http
                .build()
                .map_err(|e| format!("schema registry client: {e}"))?,
            servers,
            login: config
                .schema_registry_user
                .clone()
                .zip(config.schema_registry_password.clone()),
            by_id: Mutex::default(),
            warned: Mutex::default(),
        }))
    }

    /// Checks that the registry answers and accepts the login.
    pub(crate) async fn check(&self) -> Result<(), String> {
        self.get::<serde_json::Value>(&["schemas", "types"], &[])
            .await
            .map(|_| ())
    }

    /// The latest schema of a subject; `None` if it has none.
    pub(crate) async fn latest(&self, subject: &str) -> Result<Option<Registered>, String> {
        let Some(answer) = self
            .get(
                &["subjects", subject, "versions", "latest"],
                &[40401, 40402],
            )
            .await?
        else {
            return Ok(None);
        };
        self.complete(None, answer).await.map(Some)
    }

    /// The schema a message was written with.
    pub(crate) async fn by_id(&self, id: i32) -> Result<Arc<Registered>, String> {
        if let Some(found) = self.by_id.lock().unwrap().get(&id) {
            return Ok(found.clone());
        }
        let answer = self
            .get(&["schemas", "ids", &id.to_string()], &[40403])
            .await?
            .ok_or_else(|| format!("the schema registry has no schema with ID {id}"))?;
        let schema = Arc::new(self.complete(Some(id), answer).await?);
        self.by_id.lock().unwrap().insert(id, schema.clone());
        Ok(schema)
    }

    /// Whether this is the first call for the schema.
    pub(crate) fn first_warning(&self, id: i32) -> bool {
        self.warned.lock().unwrap().insert(id)
    }

    /// Looks up what the schema uses, depth first.
    async fn complete(&self, id: Option<i32>, answer: SchemaAnswer) -> Result<Registered, String> {
        let id = id
            .or(answer.id)
            .ok_or("the schema registry's answer has no schema ID")?;
        let kind = match answer.schema_type.as_deref() {
            None | Some("AVRO") => Kind::Avro,
            Some("JSON") => Kind::Json,
            Some("PROTOBUF") => Kind::Protobuf,
            Some(other) => {
                return Err(format!(
                    "schema {id} has the type '{other}', which Arneb does not read"
                ))
            }
        };
        let mut references = Vec::new();
        if kind != Kind::Json {
            let mut seen: HashSet<(String, i32)> = HashSet::new();
            // What is left to look up, and after it the schema to add.
            enum Next {
                Look(ReferenceAnswer),
                Add(Reference),
            }
            let mut next: Vec<Next> = answer
                .references
                .into_iter()
                .rev()
                .map(Next::Look)
                .collect();
            while let Some(step) = next.pop() {
                let reference = match step {
                    Next::Add(reference) => {
                        references.push(reference);
                        continue;
                    }
                    Next::Look(reference) => reference,
                };
                let ReferenceAnswer {
                    name,
                    subject,
                    version,
                } = reference;
                if !seen.insert((subject.clone(), version)) {
                    continue;
                }
                if seen.len() > MAX_REFERENCES {
                    return Err(format!("schema {id} uses too many others"));
                }
                let used: SchemaAnswer = self
                    .get(
                        &["subjects", &subject, "versions", &version.to_string()],
                        &[],
                    )
                    .await?
                    .ok_or("unreachable: no error is expected")?;
                next.push(Next::Add(Reference {
                    name,
                    text: used.schema,
                }));
                next.extend(used.references.into_iter().rev().map(Next::Look));
            }
        }
        Ok(Registered {
            id,
            kind,
            // JSON messages are read as text, whatever their schema says.
            text: if kind == Kind::Json {
                String::new()
            } else {
                answer.schema
            },
            references,
        })
    }

    /// `None` if the registry answers with one of the error codes `missing`.
    async fn get<T: serde::de::DeserializeOwned>(
        &self,
        path: &[&str],
        missing: &[i64],
    ) -> Result<Option<T>, String> {
        let mut last = String::new();
        for round in 0..ROUNDS {
            if round > 0 {
                tokio::time::sleep(PAUSE * round).await;
            }
            for server in &self.servers {
                match self.get_once(server, path, missing).await {
                    Ok(answer) => return Ok(answer),
                    Err((true, e)) => last = e,
                    Err((false, e)) => return Err(e),
                }
            }
        }
        Err(last)
    }

    /// An error comes with whether to try again.
    async fn get_once<T: serde::de::DeserializeOwned>(
        &self,
        server: &Url,
        path: &[&str],
        missing: &[i64],
    ) -> Result<Option<T>, (bool, String)> {
        let mut url = server.clone();
        // Percent-encodes what needs it, also a `/` in a subject.
        url.path_segments_mut()
            .map_err(|()| (false, "invalid schema_registry_url".to_string()))?
            .pop_if_empty()
            .extend(path);
        let failed = |e: String| format!("schema registry {url}: {e}");
        let mut request = self.http.get(url.clone()).header("accept", ACCEPT);
        if let Some((user, password)) = &self.login {
            request = request.basic_auth(user, Some(password));
        }
        let network = |e: reqwest::Error| {
            let mut text = e.to_string();
            let mut source = std::error::Error::source(&e);
            while let Some(e) = source {
                text = format!("{text}: {e}");
                source = e.source();
            }
            (true, failed(text))
        };
        let mut response = request.send().await.map_err(network)?;
        let status = response.status();
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(network)? {
            if body.len() + chunk.len() > MAX_ANSWER {
                return Err((false, failed("the answer is too large".into())));
            }
            body.extend_from_slice(&chunk);
        }
        if status.is_success() {
            return serde_json::from_slice(&body)
                .map(Some)
                .map_err(|e| (false, failed(format!("cannot read the answer: {e}"))));
        }
        let error: Option<ErrorAnswer> = serde_json::from_slice(&body).ok();
        if status == StatusCode::NOT_FOUND
            && error
                .as_ref()
                .is_some_and(|e| missing.contains(&e.error_code))
        {
            return Ok(None);
        }
        let retry = status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS;
        let message = error.and_then(|e| e.message).unwrap_or_default();
        Err((
            retry,
            failed(format!("{status} {message}").trim_end().to_string()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Request, State};
    use axum::http::HeaderMap;
    use axum::response::{IntoResponse, Response};

    type Requests = Arc<Mutex<Vec<(String, HeaderMap)>>>;

    /// A registry that answers every request with `answer(path, how many
    /// requests came before)`.
    async fn serve(
        answer: impl Fn(&str, usize) -> Response + Clone + Send + Sync + 'static,
    ) -> (String, Requests) {
        let requests = Requests::default();
        let app = axum::Router::new()
            .fallback(move |State(seen): State<Requests>, request: Request| {
                let answer = answer.clone();
                async move {
                    let path = request.uri().path().to_string();
                    let before = {
                        let mut seen = seen.lock().unwrap();
                        seen.push((path.clone(), request.headers().clone()));
                        seen.len() - 1
                    };
                    answer(&path, before)
                }
            })
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async { axum::serve(listener, app).await.unwrap() });
        (url, requests)
    }

    fn registry(url: &str) -> Registry {
        let mut config = KafkaConfig::new("kafka://h");
        config.schema_registry_url = Some(url.into());
        config.schema_registry_user = Some("reader".into());
        config.schema_registry_password = Some("hunter2".into());
        Registry::new(&config).unwrap().unwrap()
    }

    fn json(body: &str) -> Response {
        body.to_string().into_response()
    }

    fn error(status: u16, code: i64) -> Response {
        let body = format!(r#"{{"error_code": {code}, "message": "no such thing"}}"#);
        (StatusCode::from_u16(status).unwrap(), body).into_response()
    }

    #[tokio::test]
    async fn references_come_before_what_uses_them() {
        let (url, requests) = serve(|path, _| {
            json(match path {
                "/base/subjects/a%2Fb%20c-value/versions/latest" => {
                    r#"{"id": 9, "schema": "S", "references": [
                        {"name": "x", "subject": "X", "version": 1},
                        {"name": "y", "subject": "Y", "version": 2}]}"#
                }
                // Both use the third, and so does it itself.
                "/base/subjects/X/versions/1" => {
                    r#"{"schema": "X", "references": [{"name": "z", "subject": "Z", "version": 3}]}"#
                }
                "/base/subjects/Y/versions/2" => {
                    r#"{"schema": "Y", "references": [{"name": "z", "subject": "Z", "version": 3}]}"#
                }
                "/base/subjects/Z/versions/3" => {
                    r#"{"schema": "Z", "references": [{"name": "z", "subject": "Z", "version": 3}]}"#
                }
                other => panic!("{other}"),
            })
        })
        .await;
        let found = registry(&format!("{url}/base/"))
            .latest("a/b c-value")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((found.id, found.kind), (9, Kind::Avro));
        let order: Vec<_> = found.references.iter().map(|r| r.text.as_str()).collect();
        assert_eq!(order, ["Z", "X", "Y"]);
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        // reader:hunter2
        assert_eq!(requests[3].1["authorization"], "Basic cmVhZGVyOmh1bnRlcjI=");
    }

    #[tokio::test]
    async fn a_schema_is_looked_up_once() {
        let (url, requests) = serve(|_, _| json(r#"{"schema": "{}", "schemaType": "JSON"}"#)).await;
        let r = registry(&url);
        for _ in 0..3 {
            assert_eq!(r.by_id(7).await.unwrap().kind, Kind::Json);
        }
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, "/schemas/ids/7");
        assert!(r.first_warning(7) && !r.first_warning(7));
    }

    #[tokio::test]
    async fn missing_is_not_the_same_as_failed() {
        let (url, _) = serve(|path, _| match path {
            "/subjects/none/versions/latest" => error(404, 40401),
            // A proxy, or a wrong path in the URL.
            _ => (StatusCode::NOT_FOUND, "<html>").into_response(),
        })
        .await;
        let r = registry(&url);
        assert_eq!(r.latest("none").await, Ok(None));
        let e = r.latest("other").await.unwrap_err();
        assert!(e.contains("404"), "{e}");
        assert!(r.by_id(1).await.unwrap_err().contains("404"));

        let (url, requests) = serve(|_, _| error(401, 401)).await;
        let e = registry(&url).check().await.unwrap_err();
        assert!(e.contains("401") && e.contains("no such thing"), "{e}");
        assert!(!e.contains("hunter2"), "{e}");
        assert_eq!(requests.lock().unwrap().len(), 1, "not tried again");
    }

    #[tokio::test]
    async fn a_server_that_fails_is_tried_again() {
        let (url, requests) = serve(|_, before| match before {
            0 => error(500, 50001),
            _ => json("[]"),
        })
        .await;
        registry(&url).check().await.unwrap();
        assert_eq!(requests.lock().unwrap().len(), 2);
        // The next server takes over from one that is down.
        registry(&format!("http://127.0.0.1:1, {url}"))
            .check()
            .await
            .unwrap();
        let e = registry("http://127.0.0.1:1").check().await.unwrap_err();
        assert!(e.contains("127.0.0.1:1"), "{e}");
    }

    /// The login must not follow a redirect to another server.
    #[tokio::test]
    async fn redirects_are_not_followed() {
        let (elsewhere, requests) = serve(|_, _| json("[]")).await;
        let (url, _) = serve(move |_, _| {
            let to = [("location", elsewhere.clone())];
            (StatusCode::TEMPORARY_REDIRECT, to, "").into_response()
        })
        .await;
        let e = registry(&url).check().await.unwrap_err();
        assert!(e.contains("307"), "{e}");
        assert!(requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_huge_answer_is_refused() {
        let (url, _) = serve(|_, _| json(&"x".repeat(MAX_ANSWER + 1))).await;
        let e = registry(&url).check().await.unwrap_err();
        assert!(e.contains("too large"), "{e}");
    }
}
