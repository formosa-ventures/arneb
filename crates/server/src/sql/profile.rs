//! Connection profiles for `arneb sql --profile` and `arneb login`, kept in
//! `~/.config/arneb/config.toml` (`$XDG_CONFIG_HOME/arneb/config.toml` when
//! that is set):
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
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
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
    let non_empty = |name: &str| std::env::var_os(name).filter(|v| !v.is_empty());
    if let Some(dir) = non_empty("XDG_CONFIG_HOME") {
        return Ok(PathBuf::from(dir).join("arneb").join("config.toml"));
    }
    non_empty("HOME")
        .map(|home| PathBuf::from(home).join(".config/arneb/config.toml"))
        .ok_or_else(|| "cannot find the profile file: set HOME or XDG_CONFIG_HOME".to_string())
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
    fn servers_are_compared_without_trailing_parts() {
        assert_eq!(normalize_server("https://h:1/"), "https://h:1");
        assert_eq!(normalize_server("https://h:1/api/v2/"), "https://h:1");
        assert_eq!(normalize_server(" http://h "), "http://h");
    }
}
