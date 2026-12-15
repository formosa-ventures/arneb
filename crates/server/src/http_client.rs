//! The HTTP client the command-line tools use to reach a server: `arneb mcp
//! --url`, and `arneb sql --server` / `arneb login`. One place builds the
//! client (rustls, an optional extra CA) and finds the bearer token.

use std::path::Path;
use std::time::Duration;

/// A client with `timeout` per request, trusting the platform's roots and,
/// when given, the CA certificates (PEM) in `ca_cert` as well.
pub(crate) fn client(timeout: Duration, ca_cert: Option<&Path>) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(timeout);
    if let Some(path) = ca_cert {
        let pem = std::fs::read(path)
            .map_err(|e| format!("cannot read --ca-cert {}: {e}", path.display()))?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .map_err(|e| format!("--ca-cert {} is not a PEM certificate: {e}", path.display()))?;
        if certs.is_empty() {
            return Err(format!(
                "--ca-cert {} holds no PEM certificate",
                path.display()
            ));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder
        .build()
        .map_err(|e| format!("cannot start an HTTP client: {e}"))
}

/// The bearer token from `token_file`, else from `ARNEB_TOKEN`; `None`
/// when neither is set. An empty token is an error.
pub(crate) fn token(token_file: Option<&Path>) -> Result<Option<String>, String> {
    let token = match token_file {
        Some(path) => std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read --token-file {}: {e}", path.display()))?,
        None => match std::env::var("ARNEB_TOKEN") {
            Ok(token) => token,
            Err(_) => return Ok(None),
        },
    };
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err(match token_file {
            Some(path) => format!("--token-file {} is empty", path.display()),
            None => "ARNEB_TOKEN is empty".to_string(),
        });
    }
    Ok(Some(token))
}

/// The message in a `/api/v2` error envelope (`{"error":{"code","message",
/// "hint"}}`), or the body as it is when it is not one.
pub(crate) fn error_message(status: reqwest::StatusCode, body: &str) -> String {
    let envelope: Option<serde_json::Value> = serde_json::from_str(body).ok();
    let error = envelope.as_ref().and_then(|v| v.get("error"));
    let text = |key: &str| {
        error
            .and_then(|e| e.get(key))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    match (text("message"), text("code")) {
        (Some(message), Some(code)) => match text("hint") {
            Some(hint) => format!("{message} ({code}; {hint})"),
            None => format!("{message} ({code})"),
        },
        _ => {
            let body = body.trim();
            if body.is_empty() {
                format!("the server answered {status}")
            } else {
                format!("the server answered {status}: {body}")
            }
        }
    }
}

/// Just the message of a `/api/v2` error envelope.
pub(crate) fn envelope_message(body: &str) -> Option<String> {
    let envelope: serde_json::Value = serde_json::from_str(body).ok()?;
    let message = envelope.get("error")?.get("message")?.as_str()?.trim();
    (!message.is_empty()).then(|| message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_envelope_gives_its_message_and_code() {
        let status = reqwest::StatusCode::UNAUTHORIZED;
        assert_eq!(
            error_message(
                status,
                r#"{"error":{"code":"unauthenticated","message":"bad","hint":null}}"#
            ),
            "bad (unauthenticated)"
        );
        assert_eq!(
            error_message(
                status,
                r#"{"error":{"code":"x","message":"m","hint":"do y"}}"#
            ),
            "m (x; do y)"
        );
        assert_eq!(
            error_message(status, "nope"),
            "the server answered 401 Unauthorized: nope"
        );
    }

    #[test]
    fn a_ca_file_must_hold_a_certificate() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "not a certificate").unwrap();
        let err = client(Duration::from_secs(1), Some(file.path())).unwrap_err();
        assert!(err.contains("no PEM certificate"), "{err}");
        let err = client(Duration::from_secs(1), Some(Path::new("/no/such/ca.pem"))).unwrap_err();
        assert!(err.contains("cannot read --ca-cert"), "{err}");
    }
}
