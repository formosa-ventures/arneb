//! Cluster RPC security: a shared bearer secret on every Flight call and
//! optional TLS between nodes (`[cluster] secret`, `[cluster.tls]`).
//!
//! The server binary installs one [`ClusterSecurity`] at startup with
//! [`install_cluster_security`]; every outbound Flight connection
//! ([`crate::submit_task`], [`crate::send_heartbeat`],
//! [`crate::ExchangeClient`], the dynamic-filter RPCs) goes through
//! [`FlightPeer`], which adds `authorization: Bearer <secret>` and, with TLS,
//! switches `http://` peer addresses to `https://` and verifies the peer
//! against the cluster CA. [`crate::start_flight_server`] checks the secret
//! in an interceptor that runs before any handler, so heartbeat
//! registration, task submission, exchange and status calls are all
//! covered. With nothing installed, behavior is unchanged.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use arrow_flight::flight_service_client::FlightServiceClient;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::{
    Certificate, Channel, ClientTlsConfig, Endpoint, Identity, ServerTlsConfig,
};
use tonic::{Request, Status};

/// Minimum accepted length of `[cluster] secret`.
pub const MIN_CLUSTER_SECRET_LEN: usize = 32;

/// Shared secret, redacted from `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct ClusterSecret(String);

impl ClusterSecret {
    /// Wrap a secret, enforcing [`MIN_CLUSTER_SECRET_LEN`].
    pub fn new(secret: impl Into<String>) -> Result<Self, String> {
        let secret = secret.into();
        if secret.chars().count() < MIN_CLUSTER_SECRET_LEN {
            return Err(format!(
                "[cluster] secret must be at least {MIN_CLUSTER_SECRET_LEN} characters"
            ));
        }
        if MetadataValue::<Ascii>::try_from(format!("Bearer {secret}")).is_err() {
            return Err("[cluster] secret must be printable ASCII".to_owned());
        }
        Ok(Self(secret))
    }

    fn bearer(&self) -> MetadataValue<Ascii> {
        MetadataValue::try_from(format!("Bearer {}", self.0)).expect("validated in new")
    }
}

impl std::fmt::Debug for ClusterSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterSecret(<redacted>)")
    }
}

/// PEM material for `[cluster.tls]`.
#[derive(Clone)]
pub struct ClusterTls {
    /// This node's certificate chain (PEM).
    pub cert_pem: Vec<u8>,
    /// This node's private key (PEM).
    pub key_pem: Vec<u8>,
    /// CA that signed every node's certificate (PEM).
    pub ca_pem: Vec<u8>,
}

impl std::fmt::Debug for ClusterTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterTls").finish_non_exhaustive()
    }
}

/// Security settings for both directions of cluster RPC.
#[derive(Debug, Clone, Default)]
pub struct ClusterSecurity {
    pub secret: Option<ClusterSecret>,
    pub tls: Option<ClusterTls>,
}

impl ClusterSecurity {
    /// Server-side TLS config for [`crate::start_flight_server`].
    pub(crate) fn server_tls(&self) -> Option<ServerTlsConfig> {
        self.tls
            .as_ref()
            .map(|t| ServerTlsConfig::new().identity(Identity::from_pem(&t.cert_pem, &t.key_pem)))
    }
}

static INSTALLED: OnceLock<ClusterSecurity> = OnceLock::new();
static NONE: ClusterSecurity = ClusterSecurity {
    secret: None,
    tls: None,
};

/// Install the process-wide security used by outbound Flight calls. Call
/// once at startup, before any RPC; later calls are ignored (returns
/// `false`).
pub fn install_cluster_security(security: ClusterSecurity) -> bool {
    INSTALLED.set(security).is_ok()
}

/// The installed security, or none.
pub fn cluster_security() -> &'static ClusterSecurity {
    INSTALLED.get().unwrap_or(&NONE)
}

/// Adds the bearer secret to every outbound request.
#[derive(Clone)]
pub struct BearerInterceptor(Option<MetadataValue<Ascii>>);

impl Interceptor for BearerInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if let Some(value) = &self.0 {
            req.metadata_mut().insert("authorization", value.clone());
        }
        Ok(req)
    }
}

/// Flight client carrying the cluster credentials.
pub type FlightClient = FlightServiceClient<InterceptedService<Channel, BearerInterceptor>>;

/// Open a Flight connection to `address` with `security`. With TLS, an
/// `http://` address is upgraded to `https://` and the peer must present a
/// certificate signed by the cluster CA.
pub async fn connect(address: &str, security: &ClusterSecurity) -> Result<FlightClient, String> {
    FlightPeer::new(address, security)?.connect().await
}

/// h2 keep-alive on every Flight client connection: once a connection
/// with a call in flight has received nothing for this long, it sends a
/// PING...
pub(crate) const FLIGHT_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// ...and fails its calls when the PING goes unanswered this long.
///
/// Without it a call waiting on a peer that vanished without a FIN or a
/// RST that arrived (a host that lost power, a network partition, a RST
/// the kernel dropped) waits forever: the socket stays `ESTABLISHED` and
/// the client has nothing to send, so nothing ever fails (#440). The
/// PING also makes a closed peer port answer with a fresh RST, which
/// fails the call at once.
pub(crate) const FLIGHT_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Largest h2 frame a Flight client connection accepts, announced to the
/// peer as SETTINGS_MAX_FRAME_SIZE.
///
/// A batch is mostly a few hundred KiB. In frames of 16 KiB, the h2
/// default, it arrives in dozens of pieces, and each one can wake the task
/// that reads the response, on another runtime than the connection's (see
/// [`connection_runtime`]). With 1 MiB, TPC-H q18 at SF30 took 26% less
/// time. Memory stayed the same: the flow-control windows, not the frame
/// size, limit what a peer may send ahead of the reader.
const FLIGHT_MAX_FRAME_SIZE: u32 = 1024 * 1024;

/// Default worker threads of [`connection_runtime`]. A connection's task
/// only moves h2 frames (the response's batches are decoded by the reader,
/// on its own runtime), so two are plenty.
const DEFAULT_FLIGHT_IO_THREADS: usize = 2;

/// `ARNEB_FLIGHT_IO_THREADS` as given: `Some(n)` for a thread count
/// (surrounding spaces ignored), `None` for a value that is not one.
/// Unset means [`DEFAULT_FLIGHT_IO_THREADS`].
fn parse_flight_io_threads(raw: Option<&str>) -> Option<usize> {
    match raw {
        Some(raw) => raw.trim().parse::<usize>().ok(),
        None => Some(DEFAULT_FLIGHT_IO_THREADS),
    }
}

/// Worker threads of [`connection_runtime`]: `ARNEB_FLIGHT_IO_THREADS`,
/// default [`DEFAULT_FLIGHT_IO_THREADS`]. `0` turns the runtime off:
/// outbound Flight connections are then opened and driven on the runtime
/// that makes them, as before #530, so both paths can be compared on one
/// image (#557). Read once and logged on `arneb::config`; a value that does
/// not parse is reported and the default used.
pub fn flight_io_threads() -> usize {
    static THREADS: OnceLock<usize> = OnceLock::new();
    *THREADS.get_or_init(|| {
        let raw = std::env::var("ARNEB_FLIGHT_IO_THREADS").ok();
        let value = parse_flight_io_threads(raw.as_deref()).unwrap_or_else(|| {
            tracing::warn!(
                target: "arneb::config",
                value = raw.as_deref().unwrap_or_default(),
                "ARNEB_FLIGHT_IO_THREADS is not a thread count; using the default"
            );
            DEFAULT_FLIGHT_IO_THREADS
        });
        tracing::info!(
            target: "arneb::config",
            flight_io_threads = value,
            "ARNEB_FLIGHT_IO_THREADS effective value (default 2; 0 keeps outbound Flight \
             connections on the caller's runtime)"
        );
        value
    })
}

/// The runtime that owns every outbound Flight connection: its socket,
/// its h2 connection task and its keep-alive timer (#512). `None` when
/// `ARNEB_FLIGHT_IO_THREADS=0` (see [`flight_io_threads`]).
///
/// A tonic channel otherwise lives on the runtime that opened it, which
/// for exchange reads is the execution runtime. hyper checks a sent
/// keep-alive PING for a timeout before it reads the connection, so when
/// query operators hold every execution thread for longer than
/// [`FLIGHT_KEEP_ALIVE_TIMEOUT`] right after a PING, the PONG that came
/// back in time sits unread, the PING counts as missed, and hyper drops
/// the connection. Every stream on it then fails with
/// `error reading a body from connection: stream closed because of a
/// broken pipe`, against a producer that was healthy all along, and a
/// partitioned stream cannot be resumed, so the query fails. On a runtime
/// of its own the connection answers its keep-alive however busy the
/// execution runtime is, as the Flight server already does on the control
/// runtime (#294).
pub(crate) fn connection_runtime() -> Option<&'static tokio::runtime::Handle> {
    static RUNTIME: OnceLock<Option<tokio::runtime::Runtime>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            let threads = flight_io_threads();
            (threads > 0).then(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(threads)
                    .thread_name("arneb-flight-conn")
                    .enable_all()
                    .build()
                    .expect("build the Flight connection runtime")
            })
        })
        .as_ref()
        .map(tokio::runtime::Runtime::handle)
}

/// A Flight peer prepared once (address resolved for TLS, CA parsed,
/// bearer built), for a caller that connects to it more than once.
#[derive(Clone)]
pub(crate) struct FlightPeer {
    address: String,
    endpoint: Endpoint,
    interceptor: BearerInterceptor,
}

impl FlightPeer {
    pub(crate) fn new(address: &str, security: &ClusterSecurity) -> Result<Self, String> {
        let address = match (&security.tls, address.strip_prefix("http://")) {
            (Some(_), Some(rest)) => format!("https://{rest}"),
            _ => address.to_owned(),
        };
        let mut endpoint = Channel::from_shared(address.clone())
            .map_err(|e| format!("invalid flight address {address}: {e}"))?
            .max_frame_size(FLIGHT_MAX_FRAME_SIZE);
        if let Some(tls) = &security.tls {
            endpoint = endpoint
                .tls_config(
                    ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&tls.ca_pem)),
                )
                .map_err(|e| format!("invalid [cluster.tls] client config: {e}"))?;
        }
        let interceptor = BearerInterceptor(security.secret.as_ref().map(ClusterSecret::bearer));
        Ok(Self {
            address,
            endpoint,
            interceptor,
        }
        .with_keep_alive(FLIGHT_KEEP_ALIVE_INTERVAL, FLIGHT_KEEP_ALIVE_TIMEOUT))
    }

    /// h2 keep-alive for this peer's connections (see
    /// [`FLIGHT_KEEP_ALIVE_INTERVAL`]). It pings "while idle" too: hyper
    /// counts a connection as idle by the references to its ping state,
    /// and a response stream being read does not hold one, so without it
    /// a stalled stream is never pinged and still waits forever.
    pub(crate) fn with_keep_alive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.endpoint = self
            .endpoint
            .http2_keep_alive_interval(interval)
            .keep_alive_timeout(timeout)
            .keep_alive_while_idle(true);
        self
    }

    /// A client whose channel connects on its first call and reconnects
    /// after a lost connection, for a caller that keeps it. The channel's
    /// connections live on [`connection_runtime`].
    pub(crate) fn connect_lazy(&self) -> FlightClient {
        self.connect_lazy_on(connection_runtime())
    }

    /// [`Self::connect_lazy`] with the channel's connections on `runtime`,
    /// or on the current runtime for `None`.
    pub(crate) fn connect_lazy_on(&self, runtime: Option<&tokio::runtime::Handle>) -> FlightClient {
        // The channel spawns its worker with `tokio::spawn`, and that
        // worker opens (and reopens) every connection.
        let _on_connection_runtime = runtime.map(tokio::runtime::Handle::enter);
        FlightServiceClient::with_interceptor(
            self.endpoint.connect_lazy(),
            self.interceptor.clone(),
        )
    }

    /// Connect now, on [`connection_runtime`].
    pub(crate) async fn connect(&self) -> Result<FlightClient, String> {
        self.connect_on(connection_runtime()).await
    }

    /// Connect now, on `runtime`: the socket registers with the runtime
    /// that opens it, and tonic spawns the connection task with
    /// `tokio::spawn`, so both must happen there. `None` connects on the
    /// current runtime, with no hand-off.
    pub(crate) async fn connect_on(
        &self,
        runtime: Option<&tokio::runtime::Handle>,
    ) -> Result<FlightClient, String> {
        let channel = match runtime {
            Some(runtime) => {
                let endpoint = self.endpoint.clone();
                runtime
                    .spawn(async move { endpoint.connect().await })
                    .await
                    .map_err(|e| format!("failed to connect to {}: {e}", self.address))?
            }
            None => self.endpoint.connect().await,
        }
        .map_err(|e| format!("failed to connect to {}: {e}", self.address))?;
        Ok(FlightServiceClient::with_interceptor(
            channel,
            self.interceptor.clone(),
        ))
    }
}

/// Constant-time byte comparison (length is not secret).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

const REJECT_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Server-side check of the bearer secret; runs before every handler.
/// Without a secret it passes everything through.
#[derive(Clone)]
pub struct SecretCheck {
    expected: Option<Arc<MetadataValue<Ascii>>>,
    last_logged: Arc<Mutex<HashMap<Option<IpAddr>, Instant>>>,
}

impl SecretCheck {
    pub(crate) fn new(secret: Option<&ClusterSecret>) -> Self {
        Self {
            expected: secret.map(|s| Arc::new(s.bearer())),
            last_logged: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// WARN on `arneb::cluster`, at most once per peer per minute.
    fn log_rejection(&self, peer: Option<std::net::SocketAddr>) {
        let ip = peer.map(|p| p.ip());
        let now = Instant::now();
        let mut last = self.last_logged.lock().unwrap_or_else(|e| e.into_inner());
        if last
            .get(&ip)
            .is_some_and(|at| now.duration_since(*at) < REJECT_LOG_INTERVAL)
        {
            return;
        }
        last.insert(ip, now);
        tracing::warn!(
            target: "arneb::cluster",
            peer = ?peer,
            "rejected cluster RPC with a missing or wrong [cluster] secret"
        );
    }
}

impl Interceptor for SecretCheck {
    fn call(&mut self, req: Request<()>) -> Result<Request<()>, Status> {
        let Some(expected) = &self.expected else {
            return Ok(req);
        };
        let ok = req
            .metadata()
            .get("authorization")
            .is_some_and(|got| ct_eq(got.as_bytes(), expected.as_bytes()));
        if ok {
            Ok(req)
        } else {
            self.log_rejection(req.remote_addr());
            Err(Status::unauthenticated("missing or invalid cluster secret"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flight_io_threads_parses_a_count_and_defaults_otherwise() {
        assert_eq!(
            parse_flight_io_threads(None),
            Some(DEFAULT_FLIGHT_IO_THREADS)
        );
        assert_eq!(parse_flight_io_threads(Some("0")), Some(0));
        assert_eq!(parse_flight_io_threads(Some(" 8 ")), Some(8));
        assert_eq!(parse_flight_io_threads(Some("")), None);
        assert_eq!(parse_flight_io_threads(Some("-1")), None);
        assert_eq!(parse_flight_io_threads(Some("two")), None);
    }

    #[test]
    fn secret_length_and_redaction() {
        assert!(ClusterSecret::new("short").is_err());
        let s = ClusterSecret::new("x".repeat(32)).unwrap();
        assert_eq!(format!("{s:?}"), "ClusterSecret(<redacted>)");
        assert!(ClusterSecret::new(format!("{}\n", "x".repeat(32))).is_err());
    }

    #[test]
    fn ct_eq_matches_eq() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"ab"));
    }

    #[test]
    fn secret_check_requires_the_bearer() {
        let secret = ClusterSecret::new("s".repeat(40)).unwrap();
        let mut check = SecretCheck::new(Some(&secret));
        assert_eq!(
            check.call(Request::new(())).unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
        let mut req = Request::new(());
        req.metadata_mut()
            .insert("authorization", "Bearer wrong".parse().unwrap());
        assert!(check.call(req).is_err());
        let mut req = Request::new(());
        req.metadata_mut().insert("authorization", secret.bearer());
        assert!(check.call(req).is_ok());

        let mut open = SecretCheck::new(None);
        assert!(open.call(Request::new(())).is_ok());
    }

    /// The value of the h2 setting `id` that a client announces in the
    /// SETTINGS frame it opens a connection with.
    async fn announced_setting(
        client: impl std::io::Read + Send + 'static,
        id: u16,
    ) -> Option<u32> {
        let mut client = client;
        tokio::task::spawn_blocking(move || {
            // The preface, then the header of the first frame: a 24-bit
            // length, the type (4 = SETTINGS), flags and the stream.
            let mut head = [0u8; 24 + 9];
            client.read_exact(&mut head).unwrap();
            assert_eq!(&head[..24], b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
            let length = u32::from_be_bytes([0, head[24], head[25], head[26]]) as usize;
            assert_eq!((head[27], length % 6), (4, 0));
            let mut settings = vec![0u8; length];
            client.read_exact(&mut settings).unwrap();
            settings.chunks(6).find_map(|s| {
                (u16::from_be_bytes([s[0], s[1]]) == id)
                    .then(|| u32::from_be_bytes([s[2], s[3], s[4], s[5]]))
            })
        })
        .await
        .unwrap()
    }

    /// A batch is mostly a few hundred KiB. In frames of 16 KiB, the h2
    /// default, it takes dozens of reads, and each can wake the reader on the
    /// other runtime.
    #[tokio::test]
    async fn a_peer_may_send_a_batch_in_large_frames() {
        const MAX_FRAME_SIZE: u16 = 5;
        for lazy in [false, true] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = format!("http://{}", listener.local_addr().unwrap());
            let peer = FlightPeer::new(&address, &ClusterSecurity::default()).unwrap();
            let client = tokio::spawn(async move {
                if lazy {
                    let _ = peer
                        .connect_lazy()
                        .do_get(arrow_flight::Ticket::default())
                        .await;
                } else {
                    let _client = peer.connect().await;
                    std::future::pending::<()>().await;
                }
            });
            let (socket, _) = tokio::task::spawn_blocking(move || listener.accept())
                .await
                .unwrap()
                .unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let size = announced_setting(socket, MAX_FRAME_SIZE).await;
            client.abort();
            assert_eq!(size, Some(1024 * 1024), "lazy: {lazy}");
        }
    }
}
