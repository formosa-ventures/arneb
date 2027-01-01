//! Connections: opening one, and the pool that keeps them.
//!
//! The driver blocks its thread until the server answers. Its calls run on
//! threads of their own rather than on tokio's blocking pool: a statement
//! that thinks for minutes must not take a thread from the rest of the
//! server, nor hold up its shutdown.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arneb_rdbms::tls::{load_roots, SslMode};
use base64::Engine as _;
use deadpool::managed::{self, Metrics, Object, Pool, PoolError, RecycleError, TimeoutType};
use oracledb::{Config, Connection, Error, ToDbValue};
use tempfile::TempDir;
use tokio::sync::{oneshot, Semaphore};

use crate::config::OracleConfig;

/// What every connection runs when it is opened: strings compare byte by
/// byte, whatever the client's or the database's language, and the years of
/// `TO_CHAR` and `TO_DATE` are Gregorian, whatever the database's calendar.
const SESSION_SETUP: &str = "ALTER SESSION SET NLS_COMP = BINARY NLS_SORT = BINARY \
                             NLS_CALENDAR = GREGORIAN TIME_ZONE = '+00:00'";

/// A pooled connection idle for longer than this is tested before it is
/// used: a firewall or a restarted server may have dropped it.
const IDLE_BEFORE_TEST: Duration = Duration::from_secs(30);
/// How long that test may take.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Runs `work` on a thread of its own.
pub(crate) fn spawn(work: impl FnOnce() + Send + 'static) -> Result<(), String> {
    std::thread::Builder::new()
        .name("arneb-oracle".into())
        .spawn(work)
        .map(|_| ())
        .map_err(|e| format!("starting a thread: {e}"))
}

/// The result of `work`, run on a thread of its own. Dropping the future
/// does not stop the thread; its result is then dropped.
async fn on_thread<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let (send, receive) = oneshot::channel();
    spawn(move || {
        let _ = send.send(work());
    })?;
    receive
        .await
        .map_err(|_| "the Oracle driver panicked".to_string())
}

/// An open connection. Closing one waits for the server's answer, so that is
/// done on a thread too, wherever it is dropped.
pub(crate) struct Open(Option<Connection>);

impl std::ops::Deref for Open {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.0.as_ref().expect("there until dropped")
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        let connection = self.0.take();
        let _ = spawn(move || drop(connection));
    }
}

/// Opens the pool's connections.
pub(crate) struct Manager {
    config: Config,
    connect_timeout: Duration,
    /// Attempts under way, those given up on after `connect_timeout`
    /// included: a server that accepts connections and says nothing must not
    /// gather threads.
    attempts: Arc<Semaphore>,
    /// The CA certificates, which the driver reads from a directory.
    _roots: Option<TempDir>,
}

impl Manager {
    async fn connect(&self) -> Result<Open, String> {
        let connect = async {
            let permit = self.attempts.clone().acquire_owned().await;
            let config = self.config.clone();
            on_thread(move || {
                let _permit = permit;
                let connection = Open(Some(oracledb::connect(config)?));
                connection.execute(SESSION_SETUP, &[])?;
                Ok(connection)
            })
            .await?
            .map_err(|e: Error| oracle_error(&e))
        };
        tokio::time::timeout(self.connect_timeout, connect)
            .await
            .map_err(|_| "connecting took longer than connect_timeout_secs".to_string())?
    }
}

impl managed::Manager for Manager {
    /// `None` while the connection is being tested on its thread.
    type Type = Option<Open>;
    type Error = String;

    async fn create(&self) -> Result<Option<Open>, String> {
        self.connect().await.map(Some)
    }

    async fn recycle(
        &self,
        connection: &mut Option<Open>,
        metrics: &Metrics,
    ) -> managed::RecycleResult<String> {
        if metrics.last_used() < IDLE_BEFORE_TEST && connection.is_some() {
            return Ok(());
        }
        let tested = connection
            .take()
            .ok_or_else(|| RecycleError::message("its test was given up"))?;
        let tested = on_thread(move || {
            tested.set_call_timeout(Some(TEST_TIMEOUT))?;
            tested.ping()?;
            tested.set_call_timeout(None)?;
            Ok(tested)
        });
        let tested = tested.await.map_err(RecycleError::Backend)?;
        *connection = Some(tested.map_err(|e: Error| RecycleError::Backend(oracle_error(&e)))?);
        Ok(())
    }
}

/// What the server reported when the catalog connected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServerInfo {
    /// Such as `19.23.0.0.0`.
    pub(crate) version: String,
    /// The database character set, such as `AL32UTF8`.
    pub(crate) charset: String,
    /// Whether the dictionary has each column's collation (from 12.2).
    pub(crate) has_collations: bool,
}

impl ServerInfo {
    fn read(connection: &Connection) -> Result<Self, String> {
        let charset = "SELECT value FROM nls_database_parameters \
                       WHERE parameter = 'NLS_CHARACTERSET'";
        let collations = "SELECT column_name FROM all_tab_columns WHERE owner = 'SYS' \
                          AND table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'";
        let version = connection.version().map_err(|e| oracle_error(&e))?;
        let charset = rows(connection, charset, &[])?;
        Ok(Self {
            version: version.to_string(),
            charset: charset
                .into_iter()
                .flatten()
                .flatten()
                .next()
                .unwrap_or_default(),
            has_collations: !rows(connection, collations, &[])?.is_empty(),
        })
    }
}

/// The connections of one mounted catalog.
#[derive(Clone)]
pub(crate) struct Connections {
    pool: Pool<Manager>,
    pub(crate) server: Arc<ServerInfo>,
}

impl Connections {
    /// Connects once, to check the settings and to read [`ServerInfo`].
    pub(crate) async fn open(config: &OracleConfig) -> Result<Self, String> {
        let mut driver_config = config.driver_config()?;
        let roots = match config.ssl_mode {
            SslMode::VerifyFull => Some(root_directory(config.ssl_root_cert.as_deref())?),
            _ => None,
        };
        if let Some(roots) = &roots {
            let path = roots.path().to_str().ok_or("TMPDIR is not UTF-8")?;
            driver_config = driver_config.set_wallet_location(path);
        }
        let max_connections = config.max_connections.max(1);
        let manager = Manager {
            config: driver_config,
            connect_timeout: config.connect_timeout(),
            attempts: Arc::new(Semaphore::new(max_connections)),
            _roots: roots,
        };
        let connection = manager.connect().await?;
        let server = on_thread(move || ServerInfo::read(&connection));
        let server = tokio::time::timeout(config.connect_timeout(), server)
            .await
            .map_err(|_| "the server did not answer within connect_timeout_secs")???;
        let pool = Pool::builder(manager)
            .max_size(max_connections)
            .wait_timeout(Some(Duration::from_secs(config.pool_wait_timeout_secs)))
            .runtime(deadpool::Runtime::Tokio1)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            pool,
            server: Arc::new(server),
        })
    }

    /// A connection for one or more statements.
    pub(crate) async fn get(&self) -> Result<Lease, String> {
        match self.pool.get().await {
            Ok(object) => Ok(Lease(Some(object))),
            Err(PoolError::Backend(e)) => Err(e),
            Err(PoolError::Timeout(TimeoutType::Wait)) => Err("no connection within \
                 pool_wait_timeout_secs (all max_connections busy)"
                .into()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// The result of `work` with a pooled connection, on a thread.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Connection) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let lease = self.get().await?;
        on_thread(move || lease.run(work)).await?
    }
}

/// A pooled connection. It is closed rather than returned unless the work
/// done with it succeeded.
pub(crate) struct Lease(Option<Object<Manager>>);

impl Lease {
    /// Runs `work`, which blocks.
    pub(crate) fn run<T>(
        mut self,
        work: impl FnOnce(&Connection) -> Result<T, String>,
    ) -> Result<T, String> {
        let object = self.0.as_deref().expect("held until dropped");
        let connection = object.as_ref().expect("tested connections are put back");
        let result = work(connection)?;
        drop(self.0.take());
        Ok(result)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // After an error or a panic.
        if let Some(object) = self.0.take() {
            drop(Object::take(object));
        }
    }
}

/// All rows of a metadata query whose columns are all strings.
pub(crate) fn rows(
    connection: &Connection,
    sql: &str,
    params: &[&str],
) -> Result<Vec<Vec<Option<String>>>, String> {
    let params: Vec<&dyn ToDbValue> = params.iter().map(|p| p as &dyn ToDbValue).collect();
    let read = || {
        let statement = connection.statement(sql)?.fetch_array_size(1000).build()?;
        let mut out = Vec::new();
        for row in statement.query(&params)? {
            let row = row?;
            let width = row.columns().len();
            out.push((0..width).map(|i| row.get(i)).collect::<Result<_, _>>()?);
        }
        Ok(out)
    };
    read().map_err(|e: Error| oracle_error(&e))
}

/// The CA certificates as the driver wants them: a directory with an
/// `ewallet.pem`.
fn root_directory(root_cert: Option<&Path>) -> Result<TempDir, String> {
    let mut pem = String::new();
    for cert in load_roots(root_cert)? {
        let text = base64::engine::general_purpose::STANDARD.encode(&cert);
        pem.push_str("-----BEGIN CERTIFICATE-----\n");
        for line in text.as_bytes().chunks(64) {
            let _ = writeln!(pem, "{}", String::from_utf8_lossy(line));
        }
        pem.push_str("-----END CERTIFICATE-----\n");
    }
    let write = || {
        let directory = tempfile::Builder::new().prefix("arneb-oracle-").tempdir()?;
        std::fs::write(directory.path().join("ewallet.pem"), pem)?;
        Ok(directory)
    };
    write().map_err(|e: std::io::Error| format!("writing the CA certificates: {e}"))
}

/// A driver error as text, with what caused it. Nothing here contains
/// connection credentials.
pub(crate) fn oracle_error(e: &Error) -> String {
    let mut text = e.to_string();
    let mut source = std::error::Error::source(e);
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            let _ = write!(text, ": {cause_text}");
        }
        source = cause.source();
    }
    // A link to Oracle's page on the error.
    match text.split_once("\nHelp: ") {
        Some((message, _)) => message.to_string(),
        None => text,
    }
}
