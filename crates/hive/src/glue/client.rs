//! Signed Glue JSON requests, retries and pagination.

use std::collections::HashSet;
use std::time::Duration;

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::CloudStorageConfig;
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use object_store::aws::AwsAuthorizer;
use object_store::client::{HttpClient, HttpError, HttpErrorKind, HttpRequest};
use serde_json::{json, Value};
use tracing::warn;

use super::types::Named;
use super::{GlueClient, GlueConfig, TABLE_COLUMN_STATS};

impl GlueConfig {
    /// Resolve the regional endpoint unless a custom API origin was supplied.
    pub fn new(
        region: &str,
        catalog_id: Option<&str>,
        endpoint: Option<&str>,
    ) -> Result<Self, String> {
        if region.is_empty()
            || !region
                .bytes()
                .all(|c: u8| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err("Glue requires a valid region".into());
        }

        if catalog_id.is_some_and(|id: &str| id.trim().is_empty() || id.chars().count() > 255) {
            return Err("invalid Glue catalog_id".into());
        }

        let endpoint = match endpoint {
            Some(origin) => {
                let Ok(url) = reqwest::Url::parse(origin) else {
                    return Err("invalid Glue endpoint".into());
                };
                let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));

                if !(url.scheme() == "https" || (local && url.scheme() == "http"))
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || url.path() != "/"
                {
                    return Err(
                        "Glue endpoint must be an HTTPS origin (HTTP allowed on loopback)".into(),
                    );
                }

                url.to_string()
            }
            None => {
                let suffix = if region.starts_with("cn-") {
                    "amazonaws.com.cn"
                } else {
                    "amazonaws.com"
                };
                format!("https://glue.{region}.{suffix}/")
            }
        };

        Ok(Self {
            region: region.to_owned(),
            endpoint: endpoint
                .parse()
                .map_err(|_: http::uri::InvalidUri| "invalid Glue endpoint")?,
            catalog_id: catalog_id.map(str::to_owned),
        })
    }
}

impl GlueClient {
    /// Build a client without contacting Glue or S3.
    pub fn new(config: GlueConfig, storage: &CloudStorageConfig) -> Result<Self, String> {
        let credentials = storage
            .aws_credentials(&config.region)
            .map_err(|e: ConnectorError| e.to_string())?;

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_: reqwest::Error| "cannot create Glue HTTP client")?;

        Ok(Self {
            http: HttpClient::new(client),
            credentials,
            config,
        })
    }

    // A connection can fail while receiving the body as well as the headers.
    async fn send(&self, request: HttpRequest) -> Result<Response<Bytes>, HttpError> {
        let response = self.http.execute(request).await?;
        let (parts, body) = response.into_parts();

        Ok(Response::from_parts(parts, body.bytes().await?))
    }

    pub(super) async fn call(
        &self,
        operation: &str,
        mut input: Value,
    ) -> Result<Value, ConnectorError> {
        if let Some(id) = &self.config.catalog_id {
            input["CatalogId"] = json!(id);
        }

        let body = Bytes::from(input.to_string());
        let failed = || ConnectorError::ConnectionFailed(format!("Glue {operation} failed"));

        // All operations are read-only. Transport and service errors share a budget.
        let mut delays = [100, 200, 400].into_iter();

        loop {
            let creds =
                self.credentials
                    .get_credential()
                    .await
                    .map_err(|_: object_store::Error| {
                        ConnectorError::ConnectionFailed("Glue credentials unavailable".into())
                    })?;

            let mut request = Request::post(&self.config.endpoint)
                .header("content-type", "application/x-amz-json-1.1")
                .header("x-amz-target", format!("AWSGlue.{operation}"))
                .body(body.clone().into())
                .map_err(|_: http::Error| failed())?;

            AwsAuthorizer::new(&creds, "glue", &self.config.region)
                .try_authorize(&mut request, None)
                .map_err(|_: object_store::Error| failed())?;

            let (failure, retryable) = match self.send(request).await {
                Ok(response) if response.status().is_success() => {
                    return serde_json::from_slice(response.body())
                        .map_err(|_: serde_json::Error| malformed(operation));
                }
                Ok(response) => service_failure(operation, &response),
                Err(error) => {
                    let kind = error.kind();
                    let retryable = matches!(
                        kind,
                        HttpErrorKind::Connect
                            | HttpErrorKind::Request
                            | HttpErrorKind::Timeout
                            | HttpErrorKind::Interrupted
                    );
                    let failure = ConnectorError::ConnectionFailed(format!(
                        "Glue {operation} transport failure ({kind:?})"
                    ));

                    (failure, retryable)
                }
            };

            match (retryable, delays.next()) {
                (true, Some(delay)) => tokio::time::sleep(Duration::from_millis(delay)).await,
                _ => return Err(failure),
            }
        }
    }

    /// Visit rows in service order. A visitor error stops pagination immediately.
    pub(super) async fn visit_pages<T: serde::de::DeserializeOwned>(
        &self,
        operation: &str,
        mut request: Value,
        key: &str,
        mut visit: impl FnMut(T) -> Result<(), ConnectorError> + Send,
    ) -> Result<(), ConnectorError> {
        let mut seen = HashSet::new();

        loop {
            let mut page = self.call(operation, request.clone()).await?;
            let rows: Vec<T> = take_field(&mut page, key, operation)?;

            for row in rows {
                visit(row)?;
            }

            match page.get("NextToken") {
                None | Some(Value::Null) => return Ok(()),
                Some(Value::String(token)) if token.is_empty() => return Ok(()),
                Some(Value::String(token)) if seen.insert(token.clone()) => {
                    request["NextToken"] = json!(token)
                }
                _ => return Err(malformed(operation)),
            }
        }
    }

    pub(super) async fn names(
        &self,
        operation: &str,
        request: Value,
        key: &str,
    ) -> Result<Vec<String>, ConnectorError> {
        let mut names = Vec::new();
        let result = self
            .visit_pages(operation, request, key, |row: Named| {
                names.push(row.name);

                Ok(())
            })
            .await;

        match result {
            Ok(()) => Ok(names),
            Err(ConnectorError::TableNotFound(_)) => Ok(vec![]),
            Err(e) => Err(e),
        }
    }
}

pub(super) fn take_field<T: serde::de::DeserializeOwned>(
    response: &mut Value,
    key: &str,
    operation: &str,
) -> Result<T, ConnectorError> {
    let field = response.get_mut(key).ok_or_else(|| malformed(operation))?;
    serde_json::from_value(field.take()).map_err(|_: serde_json::Error| malformed(operation))
}

pub(super) fn malformed(operation: &str) -> ConnectorError {
    ConnectorError::ConnectionFailed(format!("invalid Glue {operation} response"))
}

/// Return the error and whether this read can be retried.
fn service_failure(operation: &str, response: &Response<Bytes>) -> (ConnectorError, bool) {
    let status = response.status();
    let error: Value = serde_json::from_slice(response.body()).unwrap_or_default();
    let code = response
        .headers()
        .get("x-amzn-errortype")
        .and_then(|v: &http::HeaderValue| v.to_str().ok())
        .or_else(|| error["__type"].as_str())
        .unwrap_or_default();

    // AWS JSON errors may include a namespace and a suffix.
    let code = code
        .rsplit_once('#')
        .map_or(code, |(_, name): (&str, &str)| name);
    let code = code
        .split_once(':')
        .map_or(code, |(name, _): (&str, &str)| name);

    let denied = (status == StatusCode::FORBIDDEN && code.is_empty())
        || matches!(code, "AccessDeniedException" | "AccessDenied");

    if denied {
        warn!(operation, %status, aws_code = code, "Glue access denied");
    }

    if denied || code == "EntityNotFoundException" {
        return (
            ConnectorError::TableNotFound(format!("Glue {operation}")),
            false,
        );
    }

    let retryable = status == StatusCode::TOO_MANY_REQUESTS
        || (status.is_server_error() && operation != TABLE_COLUMN_STATS)
        || matches!(
            code,
            "ThrottlingException"
                | "Throttling"
                | "TooManyRequestsException"
                | "RequestLimitExceeded"
        );

    let mut message = format!("Glue {operation} returned {status}");

    if !code.is_empty() {
        message.push_str(&format!(" ({code})"));
    }

    (ConnectorError::ConnectionFailed(message), retryable)
}
