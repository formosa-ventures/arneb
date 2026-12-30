//! Connections: opening one, and the pool that keeps them.

use std::sync::Arc;
use std::time::Duration;

use arneb_rdbms::tls::SslMode;
use deadpool::managed::{self, Metrics, Object, Pool, PoolError, RecycleError, TimeoutType};
use tiberius::error::Error;
use tiberius::{Client, Config, Row, ToSql};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use tracing::instrument::WithSubscriber;
use tracing::subscriber::NoSubscriber;

use crate::config::SqlServerConfig;

/// Statements every connection runs when it is opened.
///
/// The login flag the driver sets turns on `ANSI_DEFAULTS`, and with it
/// `IMPLICIT_TRANSACTIONS` on some servers: the first `SELECT` would then
/// open a transaction nobody ends. `TEXTSIZE` cuts `text` and `(max)` values
/// silently, so it is not left to a default either.
const SESSION_SETUP: &str = "SET IMPLICIT_TRANSACTIONS OFF; SET TEXTSIZE -1; SET ROWCOUNT 0;";

/// A pooled connection idle for longer than this is tested before it is
/// used: a firewall or a restarted server may have dropped it.
const IDLE_BEFORE_TEST: Duration = Duration::from_secs(30);
/// How long that test may take.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) type SqlClient = Client<Compat<TcpStream>>;

/// Opens one connection, following at most one redirect (Azure SQL sends
/// clients on to the node that holds the database).
async fn open(config: &Config) -> Result<SqlClient, Error> {
    let mut config = config.clone();
    let mut redirected = false;
    loop {
        let tcp = TcpStream::connect(config.get_addr()).await?;
        tcp.set_nodelay(true)?;
        // Without the driver's own events: it warns for each connection whose
        // certificate is not checked, which `ssl_mode` says once.
        let connected = Client::connect(config.clone(), tcp.compat_write())
            .with_subscriber(NoSubscriber::default())
            .await;
        match connected {
            Err(Error::Routing { host, port }) if !redirected => {
                redirected = true;
                config.host(host);
                config.port(port);
            }
            other => return other,
        }
    }
}

/// A connection attempt that failed.
pub(crate) enum ConnectError {
    Driver(Error),
    TimedOut,
}

impl std::fmt::Display for ConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Driver(e) => f.write_str(&sqlserver_error(e)),
            Self::TimedOut => f.write_str("connecting took longer than connect_timeout_secs"),
        }
    }
}

/// Opens the pool's connections.
pub(crate) struct Manager {
    config: Config,
    connect_timeout: Duration,
    snapshot: bool,
}

impl Manager {
    async fn connect(&self) -> Result<SqlClient, ConnectError> {
        let connect = async {
            let mut client = open(&self.config).await?;
            let mut setup = SESSION_SETUP.to_string();
            if self.snapshot {
                setup.push_str(" SET TRANSACTION ISOLATION LEVEL SNAPSHOT;");
            }
            client.simple_query(setup).await?.into_results().await?;
            Ok(client)
        };
        match tokio::time::timeout(self.connect_timeout, connect).await {
            Ok(connected) => connected.map_err(ConnectError::Driver),
            Err(_) => Err(ConnectError::TimedOut),
        }
    }
}

impl managed::Manager for Manager {
    type Type = SqlClient;
    type Error = ConnectError;

    async fn create(&self) -> Result<SqlClient, ConnectError> {
        self.connect().await
    }

    async fn recycle(
        &self,
        client: &mut SqlClient,
        metrics: &Metrics,
    ) -> managed::RecycleResult<ConnectError> {
        if metrics.last_used() < IDLE_BEFORE_TEST {
            return Ok(());
        }
        let test = async { client.simple_query("SELECT 1").await?.into_results().await };
        match tokio::time::timeout(TEST_TIMEOUT, test).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(RecycleError::Backend(ConnectError::Driver(e))),
            Err(_) => Err(RecycleError::Backend(ConnectError::TimedOut)),
        }
    }
}

/// What the server reported when the catalog connected.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ServerInfo {
    /// `SERVERPROPERTY('ProductVersion')`, e.g. `16.0.4335.5`.
    pub(crate) version: String,
    /// Whether the database allows `SNAPSHOT` isolation.
    pub(crate) snapshot_allowed: bool,
}

const SERVER_INFO: &str = "SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)), \
     snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()";

/// The connections of one mounted catalog.
#[derive(Clone)]
pub(crate) struct Connections {
    pool: Pool<Manager>,
    pub(crate) server: Arc<ServerInfo>,
    /// Whether connections use TLS.
    pub(crate) encrypted: bool,
    /// Whether connections read under `SNAPSHOT` isolation.
    pub(crate) snapshot: bool,
}

/// Whether an unencrypted connection may work where one that asked for TLS
/// failed with `e`. An answer from the server, such as a wrong password,
/// does not count.
fn unencrypted_may_work(e: &ConnectError) -> bool {
    matches!(
        e,
        ConnectError::Driver(Error::Tls(_) | Error::Io { .. } | Error::Protocol(_))
    )
}

impl Connections {
    /// Connects once, to check the settings and to read [`ServerInfo`].
    pub(crate) async fn open(name: &str, config: &SqlServerConfig) -> Result<Self, String> {
        let manager = |encrypt: bool| -> Result<Manager, String> {
            Ok(Manager {
                config: config.driver_config(encrypt)?,
                connect_timeout: config.connect_timeout(),
                snapshot: false,
            })
        };
        let mut encrypted = config.ssl_mode != SslMode::Disable;
        let mut manager_used = manager(encrypted)?;
        let mut client = manager_used.connect().await;
        if let Err(e) = &client {
            if config.ssl_mode == SslMode::Prefer && unencrypted_may_work(e) {
                let plain = manager(false)?;
                // If this fails too, the first error is the one to report.
                if let Ok(connected) = plain.connect().await {
                    tracing::warn!(
                        catalog = name,
                        error = %e,
                        "TLS to SQL Server failed; ssl_mode = prefer connects unencrypted"
                    );
                    client = Ok(connected);
                    manager_used = plain;
                    encrypted = false;
                }
            }
        }
        let mut client = client.map_err(|e| e.to_string())?;
        let info = async { client.simple_query(SERVER_INFO).await?.into_row().await };
        let row = tokio::time::timeout(config.connect_timeout(), info)
            .await
            .map_err(|_| ConnectError::TimedOut.to_string())?
            .map_err(|e| sqlserver_error(&e))?;
        let mut server = ServerInfo::default();
        if let Some(row) = row {
            let get = |e: Error| sqlserver_error(&e);
            server = ServerInfo {
                version: row
                    .try_get::<&str, _>(0)
                    .map_err(get)?
                    .unwrap_or_default()
                    .to_string(),
                // 1 is ON; 2 and 3 are transitions, in which starting a
                // snapshot transaction can fail.
                snapshot_allowed: row.try_get::<u8, _>(1).map_err(get)? == Some(1),
            };
        }
        let snapshot = config.snapshot_isolation_enabled && server.snapshot_allowed;
        manager_used.snapshot = snapshot;
        let pool = Pool::builder(manager_used)
            .max_size(config.max_connections.max(1))
            .wait_timeout(Some(Duration::from_secs(config.pool_wait_timeout_secs)))
            .runtime(deadpool::Runtime::Tokio1)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            pool,
            server: Arc::new(server),
            encrypted,
            snapshot,
        })
    }

    /// A connection for one or more statements.
    pub(crate) async fn get(&self) -> Result<Lease, String> {
        match self.pool.get().await {
            Ok(object) => Ok(Lease {
                object: Some(object),
                busy: false,
            }),
            Err(PoolError::Backend(e)) => Err(e.to_string()),
            Err(PoolError::Timeout(TimeoutType::Wait)) => Err("no connection within \
                 pool_wait_timeout_secs (all max_connections busy)"
                .into()),
            Err(e) => Err(e.to_string()),
        }
    }
}

/// A pooled connection. One that is dropped in the middle of a result is
/// closed, which stops its statement on the server, rather than returned.
pub(crate) struct Lease {
    object: Option<Object<Manager>>,
    busy: bool,
}

impl Lease {
    /// The client, for a statement whose result may be left unread; call
    /// [`finished`](Self::finished) once all of it has been read.
    pub(crate) fn client(&mut self) -> &mut SqlClient {
        self.busy = true;
        self.object.as_mut().expect("held until dropped")
    }

    pub(crate) fn finished(&mut self) {
        self.busy = false;
    }

    /// All rows of a metadata query.
    pub(crate) async fn rows(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<Vec<Row>, String> {
        let client = self.client();
        let result = async { client.query(sql, params).await?.into_first_result().await };
        let rows = result.await.map_err(|e| sqlserver_error(&e))?;
        self.finished();
        Ok(rows)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.busy {
            if let Some(object) = self.object.take() {
                drop(Object::take(object));
            }
        }
    }
}

/// A driver error as text. Server errors carry SQL Server's number and
/// message; nothing here contains connection credentials.
pub(crate) fn sqlserver_error(e: &Error) -> String {
    match e {
        Error::Server(e) => format!("error {}: {}", e.code(), e.message()),
        // The driver goes on to name its own functions as remedies.
        Error::Tls(message) => format!(
            "TLS: {}",
            message
                .split(" To connect anyway")
                .next()
                .unwrap_or(message)
        ),
        other => other.to_string(),
    }
}
