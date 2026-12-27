//! `arneb login`: exchange a user and password for an API token
//! (`POST /api/v2/tokens` with HTTP Basic) and keep it in a profile, so
//! `arneb sql --profile NAME` (or `--server URL`) signs in with it.

use std::io::BufRead;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

use super::profile::{self, Profile, ProfileFile, DEFAULT_PROFILE};

/// `arneb login` options.
#[derive(clap::Args, Clone, Debug)]
pub(crate) struct LoginArgs {
    /// The URL of the server's Web port, e.g. https://db.example.com:6432.
    /// Defaults to the profile's server.
    #[arg(long, value_name = "URL")]
    server: Option<String>,

    /// The profile to write (also ARNEB_PROFILE; default: `default`).
    #[arg(long, value_name = "NAME")]
    profile: Option<String>,

    /// The user to sign in as. Defaults to the profile's user.
    #[arg(long, value_name = "USER")]
    user: Option<String>,

    /// Read the password from the first line of stdin instead of asking
    /// for it.
    #[arg(long)]
    password_stdin: bool,

    /// Trust the CA certificates in this PEM file for the server's TLS
    /// certificate, besides the system's; kept in the profile.
    #[arg(long, value_name = "PATH")]
    ca_cert: Option<PathBuf>,

    /// The token's name, as the server lists it.
    #[arg(long, value_name = "NAME", default_value = "arneb-cli")]
    token_name: String,

    /// Days until the token expires (1 to 3650). Without it, the token
    /// lives until it is revoked.
    #[arg(long, value_name = "DAYS",
          value_parser = clap::value_parser!(u32).range(1..=3650))]
    expires_in_days: Option<u32>,

    /// Get a token that may read what the user may, and change nothing.
    #[arg(long)]
    read_only: bool,
}

#[derive(Deserialize)]
struct Minted {
    token: String,
    #[serde(default)]
    read_only: bool,
    #[serde(default)]
    expires_ms: Option<i64>,
    #[serde(default)]
    persistent: Option<bool>,
    #[serde(default)]
    hint: Option<String>,
}

/// Runs `arneb login` and returns the exit status.
pub(crate) fn run(args: LoginArgs) -> i32 {
    match login(args) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("Error: {e}");
            1
        }
    }
}

fn login(args: LoginArgs) -> Result<(), String> {
    let path = profile::path()?;
    let mut file = ProfileFile::load(&path)?;
    let name = args
        .profile
        .clone()
        .or_else(|| {
            std::env::var("ARNEB_PROFILE")
                .ok()
                .filter(|p| !p.trim().is_empty())
        })
        .unwrap_or_else(|| DEFAULT_PROFILE.to_string());
    let existing = file.get(&name).cloned().unwrap_or_default();
    let server = args
        .server
        .clone()
        .or_else(|| existing.server.clone())
        .ok_or_else(|| format!("name the server with --server (profile {name} has none)"))
        .and_then(|s| profile::check_server(&s))?;
    let same_server = existing
        .server
        .as_deref()
        .is_some_and(|s| profile::normalize_server(s) == server);
    let user = args
        .user
        .clone()
        .or_else(|| existing.user.clone().filter(|_| same_server))
        .ok_or_else(|| "name the user with --user".to_string())?;
    let ca_cert = match &args.ca_cert {
        Some(path) => Some(
            std::fs::canonicalize(path)
                .map_err(|e| format!("cannot read --ca-cert {}: {e}", path.display()))?,
        ),
        None => existing.ca_cert.clone().filter(|_| same_server),
    };
    // Before the password is asked for, so the user is told first.
    warn_if_plain_http(&server);
    let password = if args.password_stdin {
        let mut line = String::new();
        std::io::stdin()
            .lock()
            .read_line(&mut line)
            .map_err(|e| format!("cannot read the password from stdin: {e}"))?;
        line.trim_end_matches(['\r', '\n']).to_string()
    } else {
        password(&user, &server)?
    };
    if password.is_empty() {
        return Err("the password is empty".to_string());
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("cannot start a runtime: {e}"))?;
    let client = crate::http_client::client(Duration::from_secs(60), ca_cert.as_deref())?;
    let minted = runtime.block_on(mint(&client, &server, &user, &password, &args))?;
    // A server before 0.3.7 ignores `read_only` and grants full rights.
    if args.read_only && !minted.read_only {
        let revoked = revoke_old_token(&minted.token, Some(&server), ca_cert.as_deref());
        let note = match runtime.block_on(revoked) {
            Ok(_) => {
                "The token it issued instead, with all of the user's rights, was revoked.".into()
            }
            Err(why) => why,
        };
        return Err(format!(
            "{server} does not support read-only tokens; nothing was saved. {note}"
        ));
    }

    // The token this one replaces, wherever it was issued: the profile no
    // longer keeps it, so it is revoked below.
    let old_token = existing.token.clone().filter(|old| *old != minted.token);
    let old_server = existing.server.as_deref().map(profile::normalize_server);
    let old_ca_cert = existing.ca_cert.clone();
    let mut updated = Profile {
        server: Some(server.clone()),
        user: Some(user.clone()),
        token: Some(minted.token.clone()),
        ca_cert,
        ..existing
    };
    if !same_server {
        // Defaults chosen for another server do not carry over.
        updated.catalog = None;
        updated.schema = None;
    }
    file.profiles.insert(name.clone(), updated);
    file.save(&path)?;

    if let Some(old) = old_token {
        let revoked = runtime.block_on(revoke_old_token(
            &old,
            old_server.as_deref(),
            old_ca_cert.as_deref(),
        ));
        match revoked {
            Ok(note) => eprintln!("{note}"),
            Err(why) => eprintln!("Warning: {why}"),
        }
    }

    eprintln!(
        "Logged in to {server} as {user}. The token is saved in profile {name} ({}).",
        path.display()
    );
    if let Some(expires_ms) = minted.expires_ms {
        let days = (expires_ms - now_ms()).max(0) / 86_400_000;
        eprintln!("It expires in {days} days; run arneb login again then.");
    }
    match minted.hint.filter(|h| !h.is_empty()) {
        Some(hint) => eprintln!("Note: {hint}"),
        None if minted.persistent == Some(false) => eprintln!(
            "Note: the server keeps tokens in memory only, so it forgets this one when it \
             restarts."
        ),
        None => {}
    }
    eprintln!("Run SQL there with: arneb sql --profile {name}");
    Ok(())
}

/// Revokes `token`, the API token a profile kept before this login, on the
/// server that issued it (`server`, reached with `ca_cert`), signing in
/// with the token itself: it may belong to another server or user than
/// the new one. Returns what to tell the user; an error says the token
/// is still valid, by its id (never the token).
async fn revoke_old_token(
    token: &str,
    server: Option<&str>,
    ca_cert: Option<&std::path::Path>,
) -> Result<String, String> {
    let Some(id) = token_id(token) else {
        return Err(
            "the profile's previous token is not an API token arneb login can revoke; if it \
             is still valid, revoke it on its server"
                .to_string(),
        );
    };
    let still_valid = |server: &str, why: &str| {
        format!(
            "could not revoke the previous token {id} on {server} ({why}); it is still valid \
             until it expires: revoke it there (DELETE /api/v2/tokens/{id}, or the Web UI)"
        )
    };
    let Some(server) = server else {
        return Err(format!(
            "the profile's previous token {id} named no server, so it was not revoked; if it \
             is still valid, revoke it on its server"
        ));
    };
    let client = crate::http_client::client(Duration::from_secs(10), ca_cert)
        .map_err(|e| still_valid(server, &e))?;
    let response = client
        .delete(format!("{server}/api/v2/tokens/{id}"))
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| still_valid(server, &error_chain(&e)))?;
    let status = response.status();
    if status.is_success() {
        return Ok(format!("Revoked the previous token {id} on {server}."));
    }
    // Refused or unknown: the token no longer signs in (it expired, was
    // revoked, or the server forgot it), so there is nothing to revoke.
    if matches!(status.as_u16(), 401 | 404) {
        return Ok(format!(
            "The previous token {id} is no longer valid on {server}; nothing to revoke."
        ));
    }
    let body = response.text().await.unwrap_or_default();
    Err(still_valid(
        server,
        &crate::http_client::error_message(status, &body),
    ))
}

async fn mint(
    client: &reqwest::Client,
    server: &str,
    user: &str,
    password: &str,
    args: &LoginArgs,
) -> Result<Minted, String> {
    let mut body = serde_json::json!({ "name": args.token_name });
    if let Some(days) = args.expires_in_days {
        body["expires_in_days"] = serde_json::Value::from(days);
    }
    if args.read_only {
        body["read_only"] = serde_json::Value::from(true);
    }
    let response = client
        .post(format!("{server}/api/v2/tokens"))
        .basic_auth(user, Some(password))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("cannot reach {server}: {}", error_chain(&e)))?;
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|e| format!("cannot read the reply from {server}: {e}"))?;
    if !status.is_success() {
        let message = crate::http_client::error_message(status, &text);
        return Err(match status.as_u16() {
            401 => format!(
                "{server} refused the user or password ({})",
                crate::http_client::envelope_message(&text)
                    .unwrap_or_else(|| "unauthenticated".to_string())
            ),
            409 if text.contains("auth_disabled") => format!(
                "{server} does not use password sign-in ([auth] type = \"none\"), so there \
                 is no token to get: run arneb sql --server {server}"
            ),
            _ => format!("{server} did not issue a token: {message}"),
        });
    }
    serde_json::from_str(&text).map_err(|e| {
        format!("{server} sent a reply arneb login cannot read ({e}); is it an arneb server's Web port?")
    })
}

fn error_chain(error: &dyn std::error::Error) -> String {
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

/// The id in an API token (`arneb_<16 hex>_<secret>`).
fn token_id(token: &str) -> Option<&str> {
    let id = token.strip_prefix("arneb_")?.split('_').next()?;
    (id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit())).then_some(id)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// `user`'s password: `ARNEB_PASSWORD`, or asked for on the terminal
/// without echo.
pub(crate) fn password(user: &str, server: &str) -> Result<String, String> {
    if let Ok(password) = std::env::var("ARNEB_PASSWORD") {
        if !password.is_empty() {
            return Ok(password);
        }
    }
    rpassword::prompt_password(format!("Password for {user} at {server}: ")).map_err(|e| {
        format!(
            "cannot ask for {user}'s password ({e}): set ARNEB_PASSWORD, or sign in with a \
             token (arneb login, ARNEB_TOKEN or --token-file)"
        )
    })
}

/// Warns that credentials would cross the network unencrypted.
pub(crate) fn warn_if_plain_http(server: &str) {
    let Ok(url) = reqwest::Url::parse(server) else {
        return;
    };
    let loopback = match url.host() {
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    if url.scheme() == "http" && !loopback {
        eprintln!(
            "Warning: {server} is plain HTTP: the password or token is sent unencrypted. \
             Put TLS in front of the server's Web port and use https://."
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_names_its_id() {
        assert_eq!(
            token_id("arneb_0123456789abcdef_c2VjcmV0"),
            Some("0123456789abcdef")
        );
        assert_eq!(token_id("arneb_s_session"), None);
        assert_eq!(token_id("other"), None);
    }
}
