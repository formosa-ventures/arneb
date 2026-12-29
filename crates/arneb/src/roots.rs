//! Limits the files a connection's statements may read or write directly
//! (`read_parquet('...')`, `FROM 'path'`, `COPY ... TO`) to those under a
//! set of roots.

use arneb_common::error::CatalogError;
use arneb_connectors::files::file_uri;
use arneb_connectors::StorageUri;

/// The places direct file access may reach: local files and directories, by
/// where their paths lead, and object-store prefixes.
#[derive(Debug)]
pub(crate) struct Roots(Vec<StorageUri>);

impl Roots {
    /// `roots`: local paths, which must exist, or object-store URIs. Fails
    /// naming a root that cannot be opened.
    pub(crate) fn new(roots: &[String]) -> Result<Self, String> {
        let open = |root: &String| {
            let uri = StorageUri::parse(root)
                .and_then(StorageUri::follow_symlinks)
                .map_err(|e| e.to_string())?;
            if let Some(file) = uri.local_file() {
                std::fs::metadata(file).map_err(|e| e.to_string())?;
            }
            Ok(uri)
        };
        roots
            .iter()
            .map(|r| open(r).map_err(|e: String| format!("cannot open {r}: {e}")))
            .collect::<Result<_, _>>()
            .map(Self)
    }

    /// Where `path` leads, symlinks followed, if that is under a root: the
    /// caller opens that, so a symlink on the way to it no longer matters.
    /// Any other path is refused in the same words, whether or not there is
    /// something there.
    pub(crate) fn check(&self, path: &str, verb: &str) -> Result<StorageUri, CatalogError> {
        if let Ok(uri) = StorageUri::parse(path).and_then(StorageUri::follow_symlinks) {
            if self.0.iter().any(|root| uri.is_under(root)) {
                return Ok(uri);
            }
        }
        let roots: Vec<String> = self
            .0
            .iter()
            .map(|root| file_uri(root, &root.object_path()))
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

    #[cfg(test)]
    fn allows(&self, path: &str) -> bool {
        self.check(path, "read").is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let r = Roots::new(&roots).unwrap();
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
        let mut root = data.canonicalize().unwrap().display().to_string();
        if cfg!(windows) {
            // `C:/dir`, where the system says `\\?\C:\dir`.
            root = root.trim_start_matches(r"\\?\").replace('\\', "/");
        }
        assert!(err.contains(&root), "{err}");
    }

    /// A directory with `root/a.csv` and `outside/s.csv`, its canonical
    /// path, and a connection that may use the files under `root`.
    #[cfg(unix)]
    fn rooted() -> (tempfile::TempDir, std::path::PathBuf, crate::Connection) {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        std::fs::create_dir(base.join("root")).unwrap();
        std::fs::create_dir(base.join("outside")).unwrap();
        std::fs::write(base.join("root/a.csv"), "x\n1\n").unwrap();
        std::fs::write(base.join("outside/s.csv"), "x\n42\n").unwrap();
        let options =
            crate::OpenOptions::default().with_file_roots([base.join("root").to_str().unwrap()]);
        let conn = crate::Connection::open_in_memory_with(options).unwrap();
        (dir, base, conn)
    }

    /// The file the check allowed is the one opened: a symlink that is
    /// pointed out of the root as soon as the check has answered changes
    /// nothing, for a scan or for COPY.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_file_opened_is_the_one_the_check_allowed() {
        use arneb_catalog::{FileResolver, FileScanRequest, FileWriteRequest};
        use std::sync::Arc;
        let (_dir, base, _) = rooted();
        std::fs::write(base.join("outside/a.csv"), "secret\n42\n").unwrap();
        let roots = Roots::new(&[base.join("root").display().to_string()]).unwrap();
        let link = base.join("link");
        let lead_to = {
            let (base, link) = (base.clone(), link.clone());
            move |dir: &str| {
                let _ = std::fs::remove_file(&link);
                std::os::unix::fs::symlink(base.join(dir), &link).unwrap();
            }
        };
        let files = arneb_connectors::files::FilesResolver::new(Default::default())
            .with_file_check(Arc::new(move |path: &str, verb: &str| {
                lead_to("root");
                let allowed = roots.check(path, verb);
                lead_to("outside");
                allowed
            }));

        let (_, table) = files
            .resolve(&FileScanRequest {
                path: link.join("a.csv").display().to_string(),
                format: None,
                options: vec![],
            })
            .await
            .unwrap();
        assert_eq!(table.schema()[0].name, "x");

        let schema = Arc::new(arrow::datatypes::Schema::empty());
        let sink = files
            .create(&FileWriteRequest {
                path: link.join("new.csv").display().to_string(),
                format: None,
                header: None,
                delimiter: None,
                schema: Arc::clone(&schema),
            })
            .await
            .unwrap();
        sink.finish(schema).await.unwrap();
        assert!(base.join("root/new.csv").exists());
        assert!(!base.join("outside/new.csv").exists());
    }

    /// COPY writes where a symlink leads, if that is under a root, and
    /// leaves nothing outside: no file, no replaced symlink, no temporary
    /// file beside the root.
    #[cfg(unix)]
    #[tokio::test]
    async fn copy_writes_only_under_the_roots() {
        use std::os::unix::fs::symlink;
        let (_dir, base, conn) = rooted();
        let at = |path: &str| base.join(path);
        symlink(at("root/new.csv"), at("outside/in.csv")).unwrap();
        symlink(at("outside/new.csv"), at("root/out.csv")).unwrap();
        symlink(at("outside"), at("root/out")).unwrap();
        let copy = |path: &str| {
            let to = at(path).display().to_string();
            let conn = conn.clone();
            async move {
                conn.sql(&format!("COPY (SELECT 7 AS x) TO '{to}' (FORMAT csv)"))
                    .await
            }
        };

        copy("outside/in.csv").await.unwrap();
        assert_eq!(
            std::fs::read_to_string(at("root/new.csv")).unwrap(),
            "x\n7\n"
        );
        for (path, expected) in [
            ("root/out.csv", "only under"),
            ("root/out/x.csv", "only under"),
            ("root/out/../x.csv", "only under"),
            ("root/../outside/x.csv", "only under"),
            ("root/missing/../x.csv", "only under"),
            ("root", "names a directory"),
        ] {
            let err = copy(path).await.unwrap_err().to_string();
            assert!(err.contains(expected), "{path}: {err}");
        }

        assert!(at("outside/in.csv").is_symlink());
        let names = |path: &str| {
            let mut names: Vec<_> = std::fs::read_dir(at(path))
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();
            names
        };
        assert_eq!(names(""), ["outside", "root"]);
        assert_eq!(names("outside"), ["in.csv", "s.csv"]);
    }

    /// A wildcard's match is checked by its own name, and the directory it
    /// searches as well: a symlink named with wildcard characters hides
    /// neither.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_named_like_a_wildcard_is_checked() {
        use std::os::unix::fs::symlink;
        let (_dir, base, conn) = rooted();
        symlink(base.join("outside/s.csv"), base.join("root/[b].csv")).unwrap();
        symlink(base.join("root/a.csv"), base.join("outside/[s].csv")).unwrap();
        for (path, refused) in [
            ("root/*.csv", "root/[b].csv"),
            ("outside/[s].csv", "outside/"),
            ("outside/*.csv", "outside/*.csv"),
        ] {
            let path = base.join(path).display().to_string();
            let err = conn
                .sql(&format!("SELECT x FROM '{path}'"))
                .await
                .unwrap_err()
                .to_string();
            let refused = format!("Cannot read {}: ", base.join(refused).display());
            assert!(err.contains(&refused), "{path}: {err}");
        }
    }
}
