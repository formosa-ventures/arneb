//! Storage abstraction over local filesystem and cloud object stores.
//!
//! Provides [`StorageRegistry`] for managing [`ObjectStore`] instances
//! and [`StorageUri`] for parsing storage URIs.

use std::collections::HashMap;
use std::io;
use std::path::{Component, Path, PathBuf, Prefix};
use std::sync::{Arc, OnceLock, RwLock};

use object_store::aws::{AmazonS3Builder, AwsCredentialProvider};
use object_store::client::SpawnedReqwestConnector;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;

use arneb_common::error::ConnectorError;

/// Default for [`storage_io_threads`]: off. On 2-CPU SF30 nodes a
/// separate runtime made the execution runtime stall about five times as
/// often, with 1, 2 or 4 threads alike (#549's review), so S3 requests run
/// on the caller's runtime unless a host with cores to spare opts in.
const STORAGE_IO_RUNTIME_THREADS: usize = 0;

/// Worker threads of [`storage_io_runtime`]: `ARNEB_S3_IO_THREADS`, default
/// [`STORAGE_IO_RUNTIME_THREADS`] (0). `0` keeps S3 requests on the
/// runtime that polls the read; `n > 0` moves them to a runtime of `n`
/// threads, which keeps a body arriving while that runtime is busy. Read once
/// and logged on `arneb::config`; a value that does not parse is reported
/// and the default used.
pub fn storage_io_threads() -> usize {
    #[cfg(test)]
    if let Some(n) = TEST_IO_THREADS.get() {
        return n;
    }
    static THREADS: OnceLock<usize> = OnceLock::new();
    *THREADS.get_or_init(|| {
        let raw = std::env::var("ARNEB_S3_IO_THREADS").ok();
        let value = match raw.as_deref().map(|s| s.trim().parse::<usize>()) {
            Some(Ok(n)) => n,
            Some(Err(_)) => {
                tracing::warn!(
                    target: "arneb::config",
                    value = raw.as_deref().unwrap_or_default(),
                    "ARNEB_S3_IO_THREADS is not a thread count; using the default"
                );
                STORAGE_IO_RUNTIME_THREADS
            }
            None => STORAGE_IO_RUNTIME_THREADS,
        };
        tracing::info!(
            target: "arneb::config",
            s3_io_threads = value,
            "ARNEB_S3_IO_THREADS effective value (default 0: S3 requests run on the caller's runtime)"
        );
        value
    })
}

/// The runtime that drives every S3 request's connection and body (#542).
///
/// The object_store client otherwise does its HTTP I/O on the runtime of
/// whoever polls the read, which for a scan is the execution runtime.
/// When query operators hold every execution thread for a minute or more,
/// nothing reads the response: the body read fails (`request or response
/// body error`) or the request runs out of object_store's 180 s retry
/// timeout, and the query fails although S3 answered in time. On a
/// runtime of its own the request completes and its body is buffered for
/// the reader, however busy the execution runtime is; the read then waits
/// only for the operator that stalled it. #530 proposes the same for
/// outbound Flight connections (#512).
fn storage_io_runtime() -> &'static tokio::runtime::Handle {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(storage_io_threads().max(1))
                .thread_name("arneb-storage-io")
                .enable_all()
                .build()
                .expect("build the storage I/O runtime")
        })
        .handle()
}

/// AWS S3 storage configuration for lazy ObjectStore creation.
///
/// Credential resolution order: **config > env var > IAM role**.
/// If `access_key_id`/`secret_access_key` are set here, they override
/// `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` environment variables.
#[derive(Debug, Clone, Default)]
pub struct S3StorageConfig {
    /// AWS region (e.g., "us-east-1").
    pub region: Option<String>,
    /// Custom endpoint URL (for MinIO, LocalStack, etc.).
    pub endpoint: Option<String>,
    /// Allow HTTP (non-TLS) connections. Default: false.
    pub allow_http: bool,
    /// AWS access key ID. Overrides `AWS_ACCESS_KEY_ID` env var when set.
    pub access_key_id: Option<String>,
    /// AWS secret access key. Overrides `AWS_SECRET_ACCESS_KEY` env var when set.
    pub secret_access_key: Option<String>,
}

/// Cloud storage configuration for [`StorageRegistry`].
#[derive(Debug, Clone, Default)]
pub struct CloudStorageConfig {
    /// AWS S3 configuration.
    pub s3: Option<S3StorageConfig>,
}

impl CloudStorageConfig {
    /// Use the S3 credential chain for another AWS service in this region.
    pub fn aws_credentials(&self, region: &str) -> Result<AwsCredentialProvider, ConnectorError> {
        // object_store requires a bucket to build the provider. No S3 request is sent.
        let store = self
            .aws_builder()
            .with_region(region)
            .with_bucket_name("credentials")
            .build()
            .map_err(|_: object_store::Error| {
                ConnectorError::ConnectionFailed("invalid AWS credential configuration".into())
            })?;

        Ok(store.credentials().clone())
    }

    fn aws_builder(&self) -> AmazonS3Builder {
        let mut builder = AmazonS3Builder::from_env();

        if let Some(s3) = &self.s3 {
            if let Some(key) = &s3.access_key_id {
                builder = builder.with_access_key_id(key);
            }
            if let Some(secret) = &s3.secret_access_key {
                builder = builder.with_secret_access_key(secret);
            }
        }

        builder
    }
}

/// Parsed storage URI with scheme, bucket, and object path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageUri {
    /// Storage scheme (e.g., "s3", "gs", "abfss", "file", "local")
    pub scheme: StorageScheme,
    /// Bucket or container name (empty for local filesystem)
    pub bucket: String,
    /// Object path within the bucket (or local filesystem path), as written
    pub path: String,
    /// What `path` names in the store: see [`Self::object_path`].
    object: ObjectPath,
}

/// Supported storage schemes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StorageScheme {
    /// Local filesystem
    Local,
    /// AWS S3
    S3,
    /// Google Cloud Storage
    Gcs,
    /// Azure Blob Storage
    Azure,
}

impl std::fmt::Display for StorageScheme {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageScheme::Local => write!(f, "local"),
            StorageScheme::S3 => write!(f, "s3"),
            StorageScheme::Gcs => write!(f, "gs"),
            StorageScheme::Azure => write!(f, "abfss"),
        }
    }
}

impl StorageScheme {
    /// Whether `c` separates the names in a path of this scheme: `/`, and in
    /// a local path on Windows also `\`.
    pub(crate) fn separates(&self, c: char) -> bool {
        match self {
            StorageScheme::Local => std::path::is_separator(c),
            _ => c == '/',
        }
    }
}

impl StorageUri {
    /// Parse a URI string into a `StorageUri`.
    ///
    /// Supports:
    /// - `s3://bucket/path/to/file` → S3
    /// - `s3a://bucket/path/to/file` → S3 (Hadoop-style)
    /// - `gs://bucket/path/to/file` → GCS
    /// - `abfss://container@account.dfs.core.windows.net/path` → Azure
    /// - `az://container/path` → Azure
    /// - `file:///path/to/file`, `file:/path/to/file` → Local
    /// - `/path/to/file` or `relative/path` → Local
    /// - on Windows, `C:\dir\file`, `C:/dir/file`, `\\?\C:\dir\file` and
    ///   `file:///C:/dir/file` → Local
    ///
    /// This is the one place that decides what a path opens. In an object
    /// store, the path is the object's key, literally: `%2F` in it is those
    /// three characters. Empty segments do not count. A local path is the
    /// file the system finds by it: a relative one starts in the current
    /// directory, and `..` after a symlink goes up from where that leads (on
    /// Windows, from the symlink). A path that names nothing (`..` after a
    /// missing directory, or in a key) is an error, and so is one without a
    /// drive on Windows (a network share).
    pub fn parse(uri: &str) -> Result<Self, ConnectorError> {
        let (scheme, bucket, path) = split_uri(uri);
        let object = match scheme {
            StorageScheme::Local => resolve_local(path)
                .map_err(|e| e.to_string())
                .and_then(|file| local_object(&file)),
            _ => literal_object(path),
        }
        .map_err(|e| cannot_resolve(uri, e))?;
        Ok(StorageUri {
            scheme,
            bucket: bucket.to_string(),
            path: path.to_string(),
            object,
        })
    }

    /// Get the object store path for this URI. The local store is rooted at
    /// `/`; on Windows its first name is the drive (`C:/dir/file`).
    pub fn object_path(&self) -> ObjectPath {
        self.object.clone()
    }

    /// The local file this URI names, as an absolute path; `None` in an
    /// object store.
    pub fn local_file(&self) -> Option<PathBuf> {
        match self.scheme {
            StorageScheme::Local => Some(PathBuf::from(local_path(&self.object))),
            _ => None,
        }
    }

    /// Whether this is a whole drive on Windows, which the local store cannot
    /// list: it takes `C:` for the current directory of that drive.
    pub(crate) fn is_drive(&self) -> bool {
        self.scheme == StorageScheme::Local && is_drive(&self.object)
    }

    /// The same file or object, by where its path leads: with every symlink
    /// followed, the last one too. A name that is not there yet stays.
    /// [`Self::parse`] leaves these symlinks to the system, which follows
    /// them when it opens the file; this is for a caller that renames
    /// another file over it, or that checks which directory it is in. An
    /// object store has no symlinks.
    pub fn follow_symlinks(mut self) -> Result<Self, ConnectorError> {
        if let Some(file) = self.local_file() {
            self.object = where_symlinks_lead(file)
                .map_err(|e| e.to_string())
                .and_then(|file| local_object(&file))
                .map_err(|e| cannot_resolve(&self.path, e))?;
        }
        Ok(self)
    }

    /// Whether this is `root` or something under it.
    pub fn is_under(&self, root: &StorageUri) -> bool {
        self.scheme == root.scheme
            && self.bucket == root.bucket
            && self.object.prefix_matches(&root.object)
    }

    /// Get the cache key for StorageRegistry (scheme + bucket).
    pub fn cache_key(&self) -> String {
        match self.scheme {
            StorageScheme::Local => "local".to_string(),
            _ => format!("{}://{}", self.scheme, self.bucket),
        }
    }
}

/// The scheme, the bucket and the path of `uri`. The path is the end of
/// `uri`, as written.
pub(crate) fn split_uri(uri: &str) -> (StorageScheme, &str, &str) {
    if let Some(rest) = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("s3a://"))
    {
        let (bucket, path) = split_bucket_path(rest);
        (StorageScheme::S3, bucket, path)
    } else if let Some(rest) = uri.strip_prefix("gs://") {
        let (bucket, path) = split_bucket_path(rest);
        (StorageScheme::Gcs, bucket, path)
    } else if let Some(rest) = uri.strip_prefix("abfss://") {
        // abfss://container@account.dfs.core.windows.net/path
        let (container, path) = match rest.split_once('@') {
            Some((container, after_at)) => (container, split_bucket_path(after_at).1),
            None => split_bucket_path(rest),
        };
        (StorageScheme::Azure, container, path)
    } else if let Some(rest) = uri.strip_prefix("az://") {
        let (container, path) = split_bucket_path(rest);
        (StorageScheme::Azure, container, path)
    } else {
        // A local path, with or without `file://`. Hadoop and Spark write
        // `file:/path`.
        let path = uri
            .strip_prefix("file://")
            .or_else(|| uri.strip_prefix("file:").filter(|p| p.starts_with('/')))
            .unwrap_or(uri);
        (StorageScheme::Local, "", from_drive(path))
    }
}

/// On Windows, the local path `path` from its drive on: `C:/dir` for
/// `/C:/dir` (what `file:///C:/dir` leaves) and `C:\dir` for `\\?\C:\dir`
/// (what `std::fs::canonicalize` answers). Any other path is unchanged.
fn from_drive(path: &str) -> &str {
    if !cfg!(windows) {
        return path;
    }
    let rest = path
        .strip_prefix(r"\\?\")
        .or_else(|| path.strip_prefix('/'))
        .unwrap_or(path);
    match rest.as_bytes() {
        [letter, b':', b'/' | b'\\', ..] if letter.is_ascii_alphabetic() => rest,
        _ => path,
    }
}

fn split_bucket_path(s: &str) -> (&str, &str) {
    s.split_once('/').unwrap_or((s, ""))
}

fn cannot_resolve(path: &str, e: String) -> ConnectorError {
    ConnectorError::ReadError(format!("cannot resolve '{path}': {e}"))
}

/// The object whose key is `key` as it is, without its empty segments.
/// (`ObjectPath::from` would percent-encode `%`, `~`, `#`, non-ASCII letters
/// and the like, and so name another object.)
fn literal_object(key: &str) -> Result<ObjectPath, String> {
    let segments: Vec<&str> = key.split('/').filter(|s| !s.is_empty()).collect();
    ObjectPath::parse(segments.join("/")).map_err(|e| e.to_string())
}

/// The object that `file`, absolute and without `..`, is in the local store.
/// On Windows, where the path starts with a prefix, that is `C:/dir/file`.
fn local_object(file: &Path) -> Result<ObjectPath, String> {
    let Some(path) = file.to_str() else {
        return Err(format!("{} is not valid UTF-8", file.display()));
    };
    let Some(Component::Prefix(prefix)) = file.components().next() else {
        return literal_object(path);
    };
    match prefix.kind() {
        Prefix::Disk(letter) | Prefix::VerbatimDisk(letter) => {
            let names = path[prefix.as_os_str().len()..].replace('\\', "/");
            literal_object(&format!("{}:{names}", char::from(letter)))
        }
        _ => Err(
            "a path needs a drive, as in C:\\data: map the network share to one, or copy \
             the files"
                .to_string(),
        ),
    }
}

/// The path by which the system finds `object` of the local store.
pub(crate) fn local_path(object: &ObjectPath) -> String {
    if is_drive(object) {
        // `C:` alone is the current directory of that drive.
        format!("{object}/")
    } else if cfg!(windows) {
        object.to_string()
    } else {
        format!("/{object}")
    }
}

fn is_drive(object: &ObjectPath) -> bool {
    cfg!(windows) && object.parts().count() == 1
}

/// The file that the system finds by the local path `path`, absolute and
/// without `..`: a relative path starts in the current directory, and `..`
/// goes up from where the path before it leads, through symlinks. Symlinks
/// after the last `..` are left for the system to follow when it opens the
/// file.
fn resolve_local(path: &str) -> io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    if cfg!(windows) {
        // Before the system looks for anything, which would ask the server
        // of a network share.
        local_object(&absolute).map_err(io::Error::other)?;
        check_directories(path, &absolute)?;
        return Ok(absolute);
    }
    if path.ends_with(['/', '.']) {
        // The system finds no file by `file/` or `file/.`.
        match std::fs::metadata(path) {
            Err(e) if e.kind() == io::ErrorKind::NotADirectory => return Err(e),
            _ => {}
        }
    }
    let parts: Vec<Component> = absolute.components().collect();
    let Some(last) = parts.iter().rposition(|p| *p == Component::ParentDir) else {
        return Ok(absolute);
    };
    let (climb, rest) = parts.split_at(last + 1);
    let mut file = canonicalize(&climb.iter().collect::<PathBuf>())?;
    file.extend(rest);
    Ok(file)
}

/// Windows takes `..` away before it looks for a file, whatever stands before
/// it. Fails, as other systems do, unless what stands before each `..` in
/// `path` is a directory, and what stands before a `/` at its end is not a
/// file. `absolute` is `path` made absolute.
fn check_directories(path: &str, absolute: &Path) -> io::Result<()> {
    let mut before = PathBuf::new();
    for part in Path::new(path).components() {
        if part == Component::ParentDir
            && !before.as_os_str().is_empty()
            && !std::fs::metadata(&before)?.is_dir()
        {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        before.push(part);
    }
    // Put together again, it has no `/` at its end.
    let file: PathBuf = absolute.components().collect();
    if path.ends_with(std::path::is_separator) && file.is_file() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    Ok(())
}

/// `std::fs::canonicalize`, for a path the system finds: on macOS alone, it
/// also takes `file/..`. On Windows, a path on a network drive keeps its
/// drive, where the system answers with the share.
fn canonicalize(path: &Path) -> io::Result<PathBuf> {
    std::fs::metadata(path)?;
    let found = std::fs::canonicalize(path)?;
    if let Some(Component::Prefix(drive)) = path.components().next() {
        if local_object(&found).is_err() {
            let drive = Path::new(drive.as_os_str()).join(std::path::MAIN_SEPARATOR_STR);
            if let Ok(names) = found.strip_prefix(std::fs::canonicalize(&drive)?) {
                return Ok(drive.join(names));
            }
        }
    }
    Ok(found)
}

/// Where the absolute path `path` leads once every symlink is followed. A
/// name the system cannot find, or may not look up, is kept, under where the
/// path before it leads; a symlink to such a name leads to it, as it does for
/// the system.
fn where_symlinks_lead(mut path: PathBuf) -> io::Result<PathBuf> {
    use io::ErrorKind::{InvalidFilename, NotADirectory, NotFound, PermissionDenied};
    let mut kept = Vec::new();
    loop {
        let error = match canonicalize(&path) {
            Ok(mut found) => {
                found.extend(kept.iter().rev());
                return Ok(found);
            }
            Err(e) => e,
        };
        // On Windows, `*` and `?` cannot be in a name.
        let unknown = matches!(error.kind(), NotFound | NotADirectory | PermissionDenied)
            || (cfg!(windows) && error.kind() == InvalidFilename);
        if !unknown {
            // Symlinks that go round, a path that is too long.
            return Err(error);
        }
        if let Ok(target) = std::fs::read_link(&path) {
            path.pop();
            path.push(target);
        } else if let Some(name) = path.file_name() {
            kept.push(name.to_owned());
            path.pop();
        } else {
            // `..` after a name that is not there.
            return Err(error);
        }
    }
}

/// Registry that manages and caches ObjectStore instances.
///
/// Stores are cached by scheme+bucket to avoid recreating clients.
/// When constructed with [`CloudStorageConfig`], cloud stores are
/// lazy-created on first access using the provided configuration.
pub struct StorageRegistry {
    stores: RwLock<HashMap<String, Arc<dyn ObjectStore>>>,
    local: Arc<dyn ObjectStore>,
    config: CloudStorageConfig,
}

impl std::fmt::Debug for StorageRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let stores = self.stores.read().unwrap();
        f.debug_struct("StorageRegistry")
            .field("cached_stores", &stores.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Default for StorageRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl StorageRegistry {
    /// Create a new StorageRegistry with local filesystem support only.
    pub fn new() -> Self {
        Self {
            stores: RwLock::new(HashMap::new()),
            local: Arc::new(LocalFileSystem::new()),
            config: CloudStorageConfig::default(),
        }
    }

    /// Create a new StorageRegistry with cloud storage configuration.
    ///
    /// Cloud ObjectStore instances (S3, GCS, Azure) are lazy-created
    /// on first access using the provided config.
    pub fn with_config(config: CloudStorageConfig) -> Self {
        Self {
            stores: RwLock::new(HashMap::new()),
            local: Arc::new(LocalFileSystem::new()),
            config,
        }
    }

    /// Get or create an ObjectStore for the given URI.
    ///
    /// For local URIs, returns the built-in `LocalFileSystem`.
    /// For cloud URIs, checks the cache first, then lazy-creates
    /// from config if not found.
    pub fn get_store(&self, uri: &StorageUri) -> Result<Arc<dyn ObjectStore>, ConnectorError> {
        match uri.scheme {
            StorageScheme::Local => Ok(self.local.clone()),
            _ => {
                let key = uri.cache_key();
                // Check cache first
                {
                    let stores = self.stores.read().unwrap();
                    if let Some(store) = stores.get(&key) {
                        return Ok(store.clone());
                    }
                }
                // Cache miss — try to build from config
                let store = self.build_store(uri)?;
                let mut stores = self.stores.write().unwrap();
                // Double-check after acquiring write lock
                if let Some(existing) = stores.get(&key) {
                    return Ok(existing.clone());
                }
                stores.insert(key, store.clone());
                Ok(store)
            }
        }
    }

    /// Register a pre-configured ObjectStore for a given cache key.
    ///
    /// Used for testing (e.g., injecting `InMemory` stores) or manual overrides.
    pub fn register_store(&self, key: &str, store: Arc<dyn ObjectStore>) {
        let mut stores = self.stores.write().unwrap();
        stores.insert(key.to_string(), store);
    }

    /// Build a cloud ObjectStore from config.
    fn build_store(&self, uri: &StorageUri) -> Result<Arc<dyn ObjectStore>, ConnectorError> {
        match uri.scheme {
            StorageScheme::S3 => self.build_s3_store(&uri.bucket),
            StorageScheme::Gcs | StorageScheme::Azure => {
                Err(ConnectorError::UnsupportedOperation(format!(
                    "Cloud storage backend '{}' is not yet implemented.",
                    uri.scheme
                )))
            }
            StorageScheme::Local => unreachable!("local handled in get_store"),
        }
    }

    /// Build an S3 ObjectStore from config.
    ///
    /// Credential resolution: `from_env()` loads AWS env vars as a base,
    /// then config values override when present (config > env > defaults).
    fn build_s3_store(&self, bucket: &str) -> Result<Arc<dyn ObjectStore>, ConnectorError> {
        let mut builder = self.config.aws_builder().with_bucket_name(bucket);

        // Config values override env vars when present
        if let Some(s3_config) = &self.config.s3 {
            if let Some(region) = &s3_config.region {
                builder = builder.with_region(region);
            }
            if let Some(endpoint) = &s3_config.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            if s3_config.allow_http {
                builder = builder.with_allow_http(true);
            }
        }

        if storage_io_threads() > 0 {
            builder = builder
                .with_http_connector(SpawnedReqwestConnector::new(storage_io_runtime().clone()));
        }
        let store = builder.build().map_err(|e| {
            ConnectorError::ConnectionFailed(format!(
                "Failed to create S3 client for '{bucket}': {e}"
            ))
        })?;

        Ok(Arc::new(store))
    }
}

#[cfg(test)]
thread_local! {
    /// Overrides [`storage_io_threads`] on the current test thread.
    static TEST_IO_THREADS: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #542: a read whose caller's runtime stops polling must still be
    /// served. A fake S3 endpoint sends a body several times larger than
    /// the socket buffers, so it finishes writing only once the client has
    /// read the whole body. The test takes the response headers, then
    /// blocks its (current-thread) runtime: the body must still be read,
    /// on the storage I/O runtime. With the default connector it was read
    /// only when polled, and the endpoint's write stalled for as long as
    /// the runtime did.
    #[test]
    fn an_s3_body_is_read_while_the_caller_runtime_is_blocked() {
        // The S3 runtime is off by default; this checks what it does when on.
        TEST_IO_THREADS.set(Some(2));
        use std::io::{Read, Write};
        use std::sync::mpsc;

        use object_store::ObjectStoreExt;
        use std::time::Duration;

        const BODY: usize = 8 << 20;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (written_tx, written_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut req = Vec::new();
            let mut buf = [0u8; 4096];
            while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = sock.read(&mut buf).unwrap();
                assert!(n > 0, "request ended early");
                req.extend_from_slice(&buf[..n]);
            }
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {BODY}\r\n\
                 Last-Modified: Mon, 14 Dec 2026 00:00:00 GMT\r\nETag: \"e\"\r\n\r\n"
            );
            sock.write_all(head.as_bytes()).unwrap();
            sock.write_all(&vec![7u8; BODY]).unwrap();
            let _ = written_tx.send(());
            // Keep the socket open until the client is done.
            let _ = sock.read(&mut buf);
        });

        let registry = StorageRegistry::with_config(CloudStorageConfig {
            s3: Some(S3StorageConfig {
                region: Some("us-east-1".into()),
                endpoint: Some(format!("http://127.0.0.1:{port}")),
                allow_http: true,
                access_key_id: Some("k".into()),
                secret_access_key: Some("s".into()),
            }),
        });
        let uri = StorageUri::parse("s3://bucket/object.bin").unwrap();
        let store = registry.get_store(&uri).unwrap();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = rt.block_on(async { store.get(&uri.object_path()).await.unwrap() });
        // The caller's runtime is not polled from here on.
        let written = written_rx.recv_timeout(Duration::from_secs(10));
        assert!(
            written.is_ok(),
            "the body was not read while the caller's runtime was not polled"
        );
        let bytes = rt.block_on(result.bytes()).unwrap();
        assert_eq!(bytes.len(), BODY);
    }

    #[tokio::test]
    async fn aws_credentials_use_the_configured_keys() {
        let config = CloudStorageConfig {
            s3: Some(S3StorageConfig {
                access_key_id: Some("configured".into()),
                secret_access_key: Some("local-secret".into()),
                ..Default::default()
            }),
        };

        let provider = config.aws_credentials("us-east-1").unwrap();
        let credentials = provider.get_credential().await.unwrap();

        assert_eq!(credentials.key_id, "configured");
        assert_eq!(credentials.secret_key, "local-secret");
    }

    #[test]
    fn test_parse_s3_uri() {
        let uri = StorageUri::parse("s3://my-bucket/path/to/file.parquet").unwrap();
        assert_eq!(uri.scheme, StorageScheme::S3);
        assert_eq!(uri.bucket, "my-bucket");
        assert_eq!(uri.path, "path/to/file.parquet");
    }

    #[test]
    fn test_parse_s3a_uri() {
        let uri = StorageUri::parse("s3a://bucket/data/table").unwrap();
        assert_eq!(uri.scheme, StorageScheme::S3);
        assert_eq!(uri.bucket, "bucket");
        assert_eq!(uri.path, "data/table");
    }

    #[test]
    fn test_parse_gs_uri() {
        let uri = StorageUri::parse("gs://analytics-bucket/events.parquet").unwrap();
        assert_eq!(uri.scheme, StorageScheme::Gcs);
        assert_eq!(uri.bucket, "analytics-bucket");
        assert_eq!(uri.path, "events.parquet");
    }

    #[test]
    fn test_parse_abfss_uri() {
        let uri =
            StorageUri::parse("abfss://container@account.dfs.core.windows.net/path/file.parquet")
                .unwrap();
        assert_eq!(uri.scheme, StorageScheme::Azure);
        assert_eq!(uri.bucket, "container");
        assert_eq!(uri.path, "path/file.parquet");
    }

    #[test]
    fn test_parse_az_uri() {
        let uri = StorageUri::parse("az://container/path/file.parquet").unwrap();
        assert_eq!(uri.scheme, StorageScheme::Azure);
        assert_eq!(uri.bucket, "container");
        assert_eq!(uri.path, "path/file.parquet");
    }

    #[test]
    fn test_parse_file_uri() {
        let uri = StorageUri::parse("file:///data/local.parquet").unwrap();
        assert_eq!(uri.scheme, StorageScheme::Local);
        assert_eq!(uri.bucket, "");
        assert_eq!(uri.path, "/data/local.parquet");
        assert_eq!(
            StorageUri::parse("file:/data/local.parquet").unwrap().path,
            uri.path
        );
    }

    #[test]
    fn test_parse_plain_path() {
        let uri = StorageUri::parse("/data/local.parquet").unwrap();
        assert_eq!(uri.scheme, StorageScheme::Local);
        assert_eq!(uri.bucket, "");
        assert_eq!(uri.path, "/data/local.parquet");
    }

    #[test]
    fn test_parse_relative_path() {
        let uri = StorageUri::parse("data/local.parquet").unwrap();
        assert_eq!(uri.scheme, StorageScheme::Local);
        assert_eq!(uri.path, "data/local.parquet");
    }

    /// A URI names its object literally. `%2F` in it is part of the key, as
    /// in the partition directories Hive and Iceberg write, and so are the
    /// characters `ObjectPath::from` would escape.
    #[test]
    fn a_uri_names_its_object_literally() {
        for path in [
            "t/city=%E5%8F%B0%E5%8C%97/k=a%2Fb/part-0.parquet",
            "t/a~b/{x}/c#d/100%/e.parquet",
            "t/\u{53f0}\u{5317}/\u{e9}t\u{e9} 1.parquet",
        ] {
            let mut uris = vec![
                format!("s3://b/{path}"),
                format!("s3a://b/{path}"),
                format!("gs://b/{path}"),
                format!("az://b/{path}"),
                format!("abfss://b@account.dfs.core.windows.net/{path}"),
            ];
            if cfg!(unix) {
                uris.extend([format!("file:///{path}"), format!("/{path}")]);
            }
            for uri in uris {
                let parsed = StorageUri::parse(&uri).unwrap();
                assert_eq!(parsed.object_path().as_ref(), path, "{uri}");
            }
        }
        // Empty segments still do not count.
        for uri in ["s3://b/t//a.parquet", "//t///a.parquet"] {
            if cfg!(windows) && uri.starts_with('/') {
                continue; // A network share there.
            }
            let parsed = StorageUri::parse(uri).unwrap();
            assert_eq!(parsed.object_path().as_ref(), "t/a.parquet", "{uri}");
        }
    }

    /// Every way to write a path on Windows names the one file, which the
    /// local store knows by its drive, in upper case, and with `/`.
    #[cfg(windows)]
    #[test]
    fn a_windows_path_is_the_file_the_system_finds() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("a b.csv"), "x").unwrap();
        // `\\?\C:\...`, with short names (`RUNNER~1`) written out.
        let verbatim = std::fs::canonicalize(dir.path()).unwrap();
        let verbatim = verbatim.to_str().unwrap();
        let plain = verbatim.strip_prefix(r"\\?\").unwrap();
        let slashes = plain.replace('\\', "/");
        let lower = plain[..1].to_ascii_lowercase() + &plain[1..];
        for path in [
            format!(r"{plain}\a b.csv"),
            format!("{slashes}/a b.csv"),
            format!(r"{slashes}\a b.csv"),
            format!(r"{lower}\a b.csv"),
            format!(r"{verbatim}\a b.csv"),
            format!(r"{plain}\.\sub\..\\a b.csv"),
            format!("file:///{slashes}/a b.csv"),
            format!("file:///{slashes}/sub/../a b.csv"),
        ] {
            let uri = StorageUri::parse(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
            assert_eq!(uri.scheme, StorageScheme::Local, "{path}");
            assert_eq!(
                uri.object_path().as_ref(),
                format!("{slashes}/a b.csv"),
                "{path}"
            );
            assert_eq!(
                uri.local_file(),
                Some(PathBuf::from(format!(r"{plain}\a b.csv"))),
                "{path}"
            );
            let followed = uri.follow_symlinks().unwrap();
            assert_eq!(
                followed.object_path().as_ref(),
                format!("{slashes}/a b.csv"),
                "{path}"
            );
        }

        // A relative path starts in the working directory.
        let here = std::env::current_dir().unwrap();
        let here = here.to_str().unwrap();
        let here = here.strip_prefix(r"\\?\").unwrap_or(here);
        for path in [
            r"no such dir\x.csv",
            "no such dir/x.csv",
            r".\no such dir\x.csv",
        ] {
            assert_eq!(
                StorageUri::parse(path).unwrap().local_file(),
                Some(PathBuf::from(format!(r"{here}\no such dir\x.csv"))),
                "{path}"
            );
        }

        // A share has no drive for the local store to name it by.
        let error = StorageUri::parse(r"\\server\share\x.csv").unwrap_err();
        assert!(error.to_string().contains("drive"), "{error}");
    }

    #[test]
    fn test_parse_s3_bucket_only() {
        let uri = StorageUri::parse("s3://my-bucket").unwrap();
        assert_eq!(uri.scheme, StorageScheme::S3);
        assert_eq!(uri.bucket, "my-bucket");
        assert_eq!(uri.path, "");
    }

    #[test]
    fn test_cache_key() {
        let s3 = StorageUri::parse("s3://bucket/path").unwrap();
        assert_eq!(s3.cache_key(), "s3://bucket");

        let local = StorageUri::parse("/data/file").unwrap();
        assert_eq!(local.cache_key(), "local");
    }

    #[test]
    fn test_storage_registry_local() {
        let registry = StorageRegistry::new();
        let uri = StorageUri::parse("/data/file.parquet").unwrap();
        let store = registry.get_store(&uri);
        assert!(store.is_ok());
    }

    #[test]
    fn test_storage_registry_s3_without_config_uses_env() {
        // With from_env(), S3 stores can be built even without explicit config
        // (credentials come from AWS_* env vars or instance profile).
        let registry = StorageRegistry::new();
        let uri = StorageUri::parse("s3://bucket/file.parquet").unwrap();
        let store = registry.get_store(&uri);
        assert!(
            store.is_ok(),
            "S3 store should build via from_env() even without config"
        );
    }

    #[test]
    fn test_storage_registry_manual_caching() {
        let registry = StorageRegistry::new();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        registry.register_store("s3://my-bucket", store);

        let uri = StorageUri::parse("s3://my-bucket/file.parquet").unwrap();
        assert!(registry.get_store(&uri).is_ok());

        // Different bucket is lazily created (not cached yet, but builds via from_env)
        let uri2 = StorageUri::parse("s3://other-bucket/file.parquet").unwrap();
        assert!(registry.get_store(&uri2).is_ok());
    }

    #[test]
    fn test_storage_registry_lazy_creation_with_s3_config() {
        let config = CloudStorageConfig {
            s3: Some(S3StorageConfig {
                region: Some("us-east-1".to_string()),
                endpoint: Some("http://localhost:9000".to_string()),
                allow_http: true,
                ..Default::default()
            }),
        };
        let registry = StorageRegistry::with_config(config);

        // Lazy creation should succeed (builds AmazonS3 client from config)
        let uri = StorageUri::parse("s3://test-bucket/data/file.parquet").unwrap();
        let store = registry.get_store(&uri);
        assert!(store.is_ok(), "lazy S3 store creation should succeed");

        // Second call should hit cache
        let store2 = registry.get_store(&uri);
        assert!(store2.is_ok(), "cached S3 store lookup should succeed");
    }

    #[test]
    fn test_storage_registry_lazy_creation_different_buckets() {
        let config = CloudStorageConfig {
            s3: Some(S3StorageConfig {
                region: Some("us-west-2".to_string()),
                ..Default::default()
            }),
        };
        let registry = StorageRegistry::with_config(config);

        let uri1 = StorageUri::parse("s3://bucket-a/data.parquet").unwrap();
        let uri2 = StorageUri::parse("s3://bucket-b/data.parquet").unwrap();

        assert!(registry.get_store(&uri1).is_ok());
        assert!(registry.get_store(&uri2).is_ok());
    }

    #[test]
    fn test_storage_registry_no_s3_config_still_uses_env() {
        // Even without [storage.s3] config, from_env() can build a client
        // using AWS_* environment variables.
        let config = CloudStorageConfig { s3: None };
        let registry = StorageRegistry::with_config(config);

        let uri = StorageUri::parse("s3://bucket/file.parquet").unwrap();
        let result = registry.get_store(&uri);
        assert!(
            result.is_ok(),
            "S3 store should build via from_env() even without config section"
        );
    }

    #[test]
    fn test_storage_registry_manual_override_takes_precedence() {
        let config = CloudStorageConfig {
            s3: Some(S3StorageConfig {
                region: Some("us-east-1".to_string()),
                endpoint: Some("http://localhost:9000".to_string()),
                allow_http: true,
                ..Default::default()
            }),
        };
        let registry = StorageRegistry::with_config(config);

        // Pre-register an InMemory store for a specific bucket
        let mock_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        registry.register_store("s3://my-bucket", mock_store);

        // Should return the manually registered store, not build a new one
        let uri = StorageUri::parse("s3://my-bucket/file.parquet").unwrap();
        assert!(registry.get_store(&uri).is_ok());
    }
}
