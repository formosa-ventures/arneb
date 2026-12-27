//! HTTP Basic authentication for the Trino listener (`[auth] type =
//! "password"`), verified against the same `[[auth.users]]` SCRAM verifiers
//! as pgwire.
//!
//! - `/v1/info`, `/v1/info/state` and `/v1/status` stay open for health
//!   checks; everything else needs `Authorization: Basic`.
//! - Failure is `401` with `WWW-Authenticate: Basic realm="arneb"`.
//! - The authenticated user is the query's user: any non-blank
//!   `X-Trino-User` / `X-Presto-User` naming someone else is `403`, and the
//!   session takes its user from the [`AuthUser`] extension, never from the
//!   headers.
//! - The shared [`BasicAuthenticator`] verifies credentials. A full queue
//!   returns `503` with `Retry-After` so clients can retry.

use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::engine::general_purpose::STANDARD;
use serde_json::json;

use super::session::claimed_users;
use crate::auth::{decode_basic, BasicAuthenticator, BasicVerdict};

/// `Retry-After` (seconds) on the `503` returned when the queue is full.
const OVERLOADED_RETRY_AFTER_SECS: &str = "1";

/// Paths reachable without credentials (load-balancer health checks).
const PUBLIC_PATHS: &[&str] = &["/v1/info", "/v1/info/state", "/v1/status"];

/// The user a request authenticated as, stored in request extensions.
#[derive(Debug, Clone)]
pub(crate) struct AuthUser {
    pub(crate) user: String,
    pub(crate) read_only: bool,
}

fn overloaded() -> Response {
    let mut resp = (
        StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(json!({ "error": {
            "message": "Too many pending authentication requests; retry later",
            "errorName": "SERVICE_UNAVAILABLE",
        } })),
    )
        .into_response();
    resp.headers_mut().insert(
        "Retry-After",
        HeaderValue::from_static(OVERLOADED_RETRY_AFTER_SECS),
    );
    resp
}

fn unauthorized(message: &str) -> Response {
    let mut resp = (
        StatusCode::UNAUTHORIZED,
        axum::Json(json!({ "error": { "message": message, "errorName": "UNAUTHORIZED" } })),
    )
        .into_response();
    resp.headers_mut().insert(
        "WWW-Authenticate",
        HeaderValue::from_static("Basic realm=\"arneb\""),
    );
    resp
}

pub(crate) fn forbidden(message: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        axum::Json(json!({ "error": { "message": message, "errorName": "PERMISSION_DENIED" } })),
    )
        .into_response()
}

/// `user:password` from an `Authorization: Basic` header.
fn basic_credentials(req: &Request) -> Option<(String, String)> {
    let value = req.headers().get("Authorization")?.to_str().ok()?;
    decode_basic(value, &STANDARD)
}

/// Axum middleware enforcing Basic auth when the server has an
/// [`BasicAuthenticator`].
pub(crate) async fn require_auth(
    State(auth): State<Option<BasicAuthenticator>>,
    mut req: Request,
    next: Next,
) -> Response {
    let Some(auth) = auth else {
        return next.run(req).await;
    };
    if PUBLIC_PATHS.contains(&req.uri().path()) {
        return next.run(req).await;
    }
    let Some((user, password)) = basic_credentials(&req) else {
        return unauthorized("Authentication required");
    };
    if user.is_empty() {
        return unauthorized("Invalid credentials");
    }
    let read_only = match auth.check(&user, &password).await {
        BasicVerdict::Valid { read_only } => read_only,
        BasicVerdict::Invalid => {
            tracing::warn!(user = %user, "Trino password authentication failed");
            return unauthorized("Invalid credentials");
        }
        BasicVerdict::Overloaded => {
            tracing::warn!(user = %user, "Trino authentication queue full; returning 503");
            return overloaded();
        }
    };

    // The authenticated user is the session user (`ClientSession` reads it
    // from the extension): any user header naming someone else is
    // impersonation.
    if let Some(claimed) = claimed_users(req.headers()).find(|c| *c != user) {
        return forbidden(&format!(
            "User '{user}' cannot impersonate user '{claimed}'"
        ));
    }
    req.extensions_mut().insert(AuthUser { user, read_only });
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overloaded_response_is_503_with_retry_after() {
        let resp = overloaded();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers().get("Retry-After").unwrap(),
            OVERLOADED_RETRY_AFTER_SECS
        );
    }
}
