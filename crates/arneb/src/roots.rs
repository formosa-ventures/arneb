//! Limits the files a connection's queries may read directly
//! (`read_parquet('...')`, `FROM 'path'`) to those under a set of roots.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use arneb_catalog::{FileResolver, FileScanRequest, FileSink, FileWriteRequest, TableProvider};
use arneb_common::error::CatalogError;
use arneb_common::types::TableReference;
use async_trait::async_trait;

/// Where direct file access may reach.
#[derive(Debug, Clone)]
enum Root {
    /// A local file or directory, canonical.
    Local(PathBuf),
    /// An object-store URI prefix (`s3://bucket/data`), without a trailing
    /// `/`.
    Uri(String),
}

/// A [`FileResolver`] that refuses paths outside its roots.
#[derive(Debug)]
pub(crate) struct RootedResolver {
    inner: Arc<dyn FileResolver>,
    roots: Vec<Root>,
}

impl RootedResolver {
    /// `inner`, limited to `roots` (local paths, which must exist, or
    /// object-store URIs). Fails naming a local root that cannot be
    /// opened.
    pub(crate) fn new(inner: Arc<dyn FileResolver>, roots: &[String]) -> Result<Self, String> {
        let roots = roots
            .iter()
            .map(|r| match local_path(r) {
                Some(path) => std::fs::canonicalize(path)
                    .map(Root::Local)
                    .map_err(|e| format!("cannot open {r}: {e}")),
                None => Ok(Root::Uri(r.trim_end_matches('/').to_string())),
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { inner, roots })
    }

    fn check(&self, path: &str, verb: &str) -> Result<(), CatalogError> {
        if self.allows(path) {
            return Ok(());
        }
        let roots: Vec<String> = self
            .roots
            .iter()
            .map(|r| match r {
                Root::Local(p) => p.display().to_string(),
                Root::Uri(u) => u.clone(),
            })
            .collect();
        Err(CatalogError::AccessDenied(format!(
            "Cannot {verb} {path}: files may be {} directly only under {}",
            if verb == "write" { "written" } else { "read" },
            if roots.is_empty() {
                "no path (none was given)".to_string()
            } else {
                roots.join(", ")
            }
        )))
    }

    fn allows(&self, path: &str) -> bool {
        match local_path(path) {
            None => self.roots.iter().any(|r| match r {
                Root::Uri(prefix) => {
                    path == prefix
                        || path
                            .strip_prefix(prefix.as_str())
                            .is_some_and(|rest| rest.starts_with('/'))
                }
                Root::Local(_) => false,
            }),
            Some(local) => {
                let Some(resolved) = resolve_local(local) else {
                    return false;
                };
                self.roots.iter().any(|r| match r {
                    Root::Local(root) => resolved.starts_with(root),
                    Root::Uri(_) => false,
                })
            }
        }
    }
}

/// The local path `path` names, or `None` for an object-store URI.
fn local_path(path: &str) -> Option<&str> {
    match path.strip_prefix("file://") {
        Some(local) => Some(local),
        None if path.contains("://") => None,
        None => Some(path),
    }
}

/// Where a local path (perhaps with wildcards, perhaps not existing yet)
/// lands once symlinks are followed: the deepest existing directory
/// before any wildcard, canonical, joined with the rest. `None` when the
/// rest climbs with `..`, which canonicalizing cannot check.
fn resolve_local(path: &str) -> Option<PathBuf> {
    let absolute = std::path::absolute(path).ok()?;
    let text = absolute.to_string_lossy();
    // Up to the directory holding the first wildcard: wildcards never
    // match `/`, so everything they match is under it.
    let fixed = match text.find(['*', '?', '[']) {
        Some(at) => PathBuf::from(&text[..text[..at].rfind('/').map_or(0, |s| s + 1)]),
        None => absolute.clone(),
    };
    let mut existing = fixed.as_path();
    let mut rest = Vec::new();
    let canonical = loop {
        match std::fs::canonicalize(existing) {
            Ok(canonical) => break canonical,
            Err(_) => {
                rest.push(existing.file_name()?.to_owned());
                existing = existing.parent()?;
            }
        }
    };
    let tail = absolute.strip_prefix(&fixed).unwrap_or(Path::new(""));
    if tail
        .components()
        .chain(rest.iter().map(|c| Component::Normal(c)))
        .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    let mut resolved = canonical;
    resolved.extend(rest.iter().rev());
    Some(resolved)
}

#[async_trait]
impl FileResolver for RootedResolver {
    async fn resolve(
        &self,
        request: &FileScanRequest,
    ) -> Result<(TableReference, Arc<dyn TableProvider>), CatalogError> {
        self.check(&request.path, "read")?;
        self.inner.resolve(request).await
    }

    async fn create(&self, request: &FileWriteRequest) -> Result<Box<dyn FileSink>, CatalogError> {
        self.check(&request.path, "write")?;
        self.inner.create(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Nothing;

    #[async_trait]
    impl FileResolver for Nothing {
        async fn resolve(
            &self,
            _: &FileScanRequest,
        ) -> Result<(TableReference, Arc<dyn TableProvider>), CatalogError> {
            Err(CatalogError::Files("not here".into()))
        }
    }

    #[test]
    fn only_paths_under_a_root_are_allowed() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(data.join("sub")).unwrap();
        std::fs::write(data.join("a.csv"), "x\n").unwrap();
        let other = dir.path().join("other.csv");
        std::fs::write(&other, "x\n").unwrap();
        let single = dir.path().join("single.csv");
        std::fs::write(&single, "x\n").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&other, data.join("link.csv")).unwrap();

        let roots = [
            data.display().to_string(),
            single.display().to_string(),
            "s3://bucket/prefix/".to_string(),
        ];
        let r = RootedResolver::new(Arc::new(Nothing), &roots).unwrap();
        let d = data.display();
        for ok in [
            format!("{d}/a.csv"),
            format!("{d}/sub/missing.parquet"),
            format!("{d}/*.csv"),
            format!("{d}/sub/*/x.csv"),
            format!("file://{d}/a.csv"),
            single.display().to_string(),
            "s3://bucket/prefix/x.parquet".to_string(),
            "s3://bucket/prefix".to_string(),
        ] {
            assert!(r.allows(&ok), "{ok}");
        }
        for refused in [
            other.display().to_string(),
            format!("{d}/../other.csv"),
            format!("{d}/sub/../../other.csv"),
            format!("{d}/*/../../other.csv"),
            format!("{}/*.csv", dir.path().display()),
            "/etc/passwd".to_string(),
            "s3://bucket/prefixed/x.parquet".to_string(),
            "s3://other/prefix/x.parquet".to_string(),
        ] {
            assert!(!r.allows(&refused), "{refused}");
        }
        // A symlink under a root that leads out of it is refused.
        #[cfg(unix)]
        assert!(!r.allows(&format!("{d}/link.csv")));

        let err = r.check("/etc/passwd", "read").unwrap_err().to_string();
        assert!(err.contains("Cannot read /etc/passwd"), "{err}");
        assert!(
            err.contains(&data.canonicalize().unwrap().display().to_string()),
            "{err}"
        );
    }
}
