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
}

#[derive(Deserialize)]
struct Minted {
    token: String,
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
        .map(|s| profile::normalize_server(&s))
        .ok_or_else(|| format!("name the server with --server (profile {name} has none)"))?;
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
    warn_if_plain_http(&server);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("cannot start a runtime: {e}"))?;
    let client = crate::http_client::client(Duration::from_secs(60), ca_cert.as_deref())?;
    let minted = runtime.block_on(mint(&client, &server, &user, &password, &args))?;

    let old_token = existing
        .token
        .clone()
        .filter(|_| same_server && existing.user.as_deref() == Some(user.as_str()));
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

    // The token this one replaces is no longer kept anywhere: revoke it so
    // it does not linger (best effort; it may already be gone).
    if let Some(old) = old_token.filter(|old| *old != minted.token) {
        if let Some(id) = token_id(&old) {
            let url = format!("{server}/api/v2/tokens/{id}");
            let revoke = client.delete(url).bearer_auth(&minted.token);
            let _ = runtime.block_on(async move { revoke.send().await });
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
