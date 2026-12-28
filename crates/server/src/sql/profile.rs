//! Connection profiles for `arneb sql --profile` and `arneb login`, kept in
//! `~/.config/arneb/config.toml` (`$XDG_CONFIG_HOME/arneb/config.toml` when
//! that is set; `~` is `%USERPROFILE%` on Windows):
//!
//! ```toml
//! [profiles.prod]
//! server = "https://db.example.com:6432"
//! user = "alice"
//! token = "arneb_…"        # written by `arneb login`
//! ca_cert = "/etc/arneb/ca.pem"
//! catalog = "datalake"
//! schema = "tpch"
//! max_rows = 10000
//! ```
//!
//! The file is written with mode 0600, as it may hold tokens. Tokens are
//! never printed.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// The profile `arneb login` writes when none is named.
pub(crate) const DEFAULT_PROFILE: &str = "default";

/// One `[profiles.NAME]` table.
#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    /// The server's Web port, e.g. `https://db.example.com:6432`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) server: Option<String>,
    /// The user for Basic auth and `arneb login`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) user: Option<String>,
    /// An API token, sent as `Authorization: Bearer`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) token: Option<String>,
    /// PEM CA certificates to trust for the server, besides the system's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ca_cert: Option<PathBuf>,
    /// Default catalog for unqualified names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) catalog: Option<String>,
    /// Default schema for unqualified names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) schema: Option<String>,
    /// Rows a statement keeps for the client (the server caps it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) max_rows: Option<usize>,
}

impl std::fmt::Debug for Profile {
    /// Never shows the token.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Profile")
            .field("server", &self.server)
            .field("user", &self.user)
            .field("token", &self.token.as_ref().map(|_| "…"))
            .field("ca_cert", &self.ca_cert)
            .field("catalog", &self.catalog)
            .field("schema", &self.schema)
            .field("max_rows", &self.max_rows)
            .finish()
    }
}

/// The whole file. Unknown top-level keys are kept as they are.
#[derive(Debug, Default, Deserialize, Serialize)]
pub(crate) struct ProfileFile {
    #[serde(default)]
    pub(crate) profiles: std::collections::BTreeMap<String, Profile>,
    #[serde(flatten)]
    rest: toml::Table,
}

/// Where profiles live: `$XDG_CONFIG_HOME/arneb/config.toml`, else
/// `~/.config/arneb/config.toml`.
pub(crate) fn path() -> Result<PathBuf, String> {
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .or_else(|| home_dir().map(|home| home.join(".config")))
        .ok_or_else(|| "cannot find the profile file: set HOME or XDG_CONFIG_HOME".to_string())?;
    Ok(config.join("arneb").join("config.toml"))
}

/// The user's home directory, if the system knows one: `$HOME`, or
/// `%USERPROFILE%` on Windows.
pub(crate) fn home_dir() -> Option<PathBuf> {
    std::env::home_dir().filter(|home| !home.as_os_str().is_empty())
}

impl ProfileFile {
    /// Reads `path`; a missing file has no profiles.
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
        };
        let file: Self =
            toml::from_str(&text).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        if file.profiles.values().any(|p| p.token.is_some()) {
            warn_if_shared(path);
        }
        Ok(file)
    }

    /// The profile named `name`.
    pub(crate) fn get(&self, name: &str) -> Option<&Profile> {
        self.profiles.get(name)
    }

    /// The first profile (by name) for `server`, ignoring a trailing `/`.
    pub(crate) fn for_server(&self, server: &str) -> Option<&Profile> {
        let server = normalize_server(server);
        self.profiles
            .values()
            .find(|p| p.server.as_deref().map(normalize_server).as_deref() == Some(&*server))
    }

    /// Writes the file to `path` with mode 0600 (its directory 0700 when
    /// created), replacing it in one step.
    pub(crate) fn save(&self, path: &Path) -> Result<(), String> {
        let err = |e: &dyn std::fmt::Display| format!("cannot write {}: {e}", path.display());
        let dir = path
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if !dir.exists() {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(dir).map_err(|e| err(&e))?;
        }
        let text = toml::to_string_pretty(self).map_err(|e| err(&e))?;
        // A temporary file is created 0600 by `tempfile`, so the token is
        // never readable by others, even for a moment.
        let mut temp = tempfile::Builder::new()
            .prefix(".config.toml.")
            .tempfile_in(dir)
            .map_err(|e| err(&e))?;
        std::io::Write::write_all(&mut temp, text.as_bytes()).map_err(|e| err(&e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(0o600))
                .map_err(|e| err(&e))?;
        }
        temp.persist(path).map_err(|e| err(&e.error))?;
        Ok(())
    }
}

/// `server` without a trailing `/` or `/api/v2`.
pub(crate) fn normalize_server(server: &str) -> String {
    let mut s = server.trim().trim_end_matches('/');
    if let Some(stripped) = s.strip_suffix("/api/v2") {
        s = stripped;
    }
    s.trim_end_matches('/').to_string()
}

/// `server`, normalized, once it is known to be an http(s) URL with no
/// user name or password in it: those would be echoed in banners and
/// errors and kept in the profile, so they are refused (and not repeated
/// in the error).
pub(crate) fn check_server(server: &str) -> Result<String, String> {
    let server = normalize_server(server);
    let userinfo_error = || {
        "the server URL carries a user name or password (user:password@host): leave it \
         out, and sign in with --user and ARNEB_PASSWORD, a token, or arneb login"
            .to_string()
    };
    match reqwest::Url::parse(&server) {
        Ok(url) if matches!(url.scheme(), "http" | "https") => {
            if !url.username().is_empty() || url.password().is_some() {
                return Err(userinfo_error());
            }
            Ok(server)
        }
        // Anything else is refused; one that may hold a password is not
        // echoed.
        _ if server.contains('@') => Err(userinfo_error()),
        Ok(_) => Err(format!(
            "--server {server}: use an http:// or https:// URL of the server's Web port"
        )),
        Err(e) => Err(format!("--server {server} is not a URL: {e}")),
    }
}

/// Warns when a file holding tokens can be read by other users.
fn warn_if_shared(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            if meta.permissions().mode() & 0o077 != 0 {
                eprintln!(
                    "Warning: {} holds tokens and other users can read it; run chmod 600 on it",
                    path.display()
                );
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profiles_round_trip_and_keep_other_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("arneb/config.toml");
        let mut file = ProfileFile::load(&path).unwrap();
        assert!(file.profiles.is_empty());
        file.rest.insert("note".into(), toml::Value::from("kept"));
        file.profiles.insert(
            "prod".into(),
            Profile {
                server: Some("https://db:6432/".into()),
                user: Some("alice".into()),
                token: Some("arneb_x".into()),
                ..Profile::default()
            },
        );
        file.save(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
            let dir_mode = std::fs::metadata(path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(dir_mode & 0o777, 0o700);
        }
        let again = ProfileFile::load(&path).unwrap();
        assert_eq!(again.get("prod"), file.get("prod"));
        assert_eq!(
            again.rest.get("note").and_then(|v| v.as_str()),
            Some("kept")
        );
        assert_eq!(
            again
                .for_server("https://db:6432/api/v2")
                .and_then(|p| p.user.as_deref()),
            Some("alice")
        );
        assert!(again.for_server("https://other:6432").is_none());
    }

    #[test]
    fn an_unknown_profile_key_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[profiles.a]\nservr = \"x\"\n").unwrap();
        let err = ProfileFile::load(&path).unwrap_err();
        assert!(err.contains("servr"), "{err}");
    }

    #[test]
    fn a_profile_never_shows_its_token_in_debug_output() {
        let profile = Profile {
            server: Some("https://db".into()),
            token: Some("arneb_0123456789abcdef_c2VjcmV0".into()),
            ..Profile::default()
        };
        let shown = format!("{profile:?}");
        assert!(!shown.contains("c2VjcmV0"), "{shown}");
        assert!(shown.contains("https://db"), "{shown}");
    }

    #[test]
    fn a_server_url_with_credentials_is_refused_without_echoing_them() {
        for url in [
            "https://alice:pw@db:6432",
            "https://alice@db:6432",
            "alice:pw@db:6432",
        ] {
            let err = check_server(url).unwrap_err();
            assert!(!err.contains("pw") && !err.contains("alice"), "{err}");
        }
        assert_eq!(check_server("https://db:6432/").unwrap(), "https://db:6432");
        assert!(check_server("ftp://db").is_err());
    }

    #[test]
    fn servers_are_compared_without_trailing_parts() {
        assert_eq!(normalize_server("https://h:1/"), "https://h:1");
        assert_eq!(normalize_server("https://h:1/api/v2/"), "https://h:1");
        assert_eq!(normalize_server(" http://h "), "http://h");
    }
}
