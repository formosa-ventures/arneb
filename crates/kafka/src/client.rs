//! A Kafka client for bounded reads: metadata, offsets and fetches. No
//! consumer group and no writes.
//!
//! Every request is a read, so one that fails is sent again; a connection
//! serves one request at a time and is taken from the pool only for it.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arneb_rdbms::tls::{client_config, SslMode};
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::fetch_response::PartitionData;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    ApiVersionsRequest, FetchRequest, ListOffsetsRequest, MetadataRequest, MetadataResponse,
    RequestHeader, ResponseHeader, SaslAuthenticateRequest, SaslHandshakeRequest, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio_rustls::TlsConnector;
use uuid::Uuid;

use crate::config::{display_server, KafkaConfig, SaslMechanism};
use crate::scram::Scram;

const CLIENT_ID: &str = "arneb";
/// How long a broker may take to answer.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// Unused connections older than this are closed; brokers close theirs after
/// 10 minutes by default, and load balancers sooner.
const MAX_IDLE: Duration = Duration::from_secs(60);
/// How often a request that may succeed later is sent, and the wait after
/// the first failure; it doubles each time.
const ATTEMPTS: u32 = 7;
const BACKOFF: Duration = Duration::from_millis(100);
/// Largest answers accepted. The one to the first request is small, so a
/// larger length means that the other side does not speak Kafka.
const MAX_FIRST_ANSWER: usize = 1 << 20;
const MAX_ANSWER: usize = 1 << 30;

/// `isolation_level`: only committed messages.
const READ_COMMITTED: i8 = 1;
/// `ListOffsets` timestamps with a special meaning.
pub(crate) const LATEST: i64 = -1;
pub(crate) const EARLIEST: i64 = -2;
const EARLIEST_LOCAL: i64 = -4;

type Server = (String, u16);

/// Why a request failed.
#[derive(Debug)]
pub(crate) enum Failure {
    /// Sending it again may help, perhaps to another broker.
    Transient(String),
    Permanent(String),
}

impl Failure {
    fn broker(code: i16, what: &str) -> Self {
        let error = ResponseError::try_from_code(code);
        let message = match error {
            Some(e) => format!("{what}: {e}"),
            None => format!("{what}: error code {code}"),
        };
        match error {
            Some(e) if e.is_retriable() => Self::Transient(message),
            _ => Self::Permanent(message),
        }
    }
}

impl From<Failure> for String {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Transient(message) | Failure::Permanent(message) => message,
        }
    }
}

/// A topic and where its partitions are.
#[derive(Debug, Clone)]
pub(crate) struct Topic {
    pub(crate) name: String,
    /// Nil on brokers that have no topic IDs.
    pub(crate) id: Uuid,
    /// Each partition's leader; `None` while it has none.
    pub(crate) leaders: BTreeMap<i32, Option<Server>>,
}

/// The answer to looking up one topic.
#[derive(Debug)]
pub(crate) enum Lookup {
    Found(Topic),
    Missing,
}

pub(crate) struct Client {
    servers: Vec<Server>,
    tls: Option<TlsConnector>,
    login: Option<(SaslMechanism, String, String)>,
    connect_timeout: Duration,
    wait_timeout: Duration,
    permits: Semaphore,
    idle: Mutex<HashMap<Server, Vec<Connection>>>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("servers", &self.servers)
            .finish_non_exhaustive()
    }
}

impl Client {
    pub(crate) fn new(config: &KafkaConfig) -> Result<Self, String> {
        let servers = config.servers()?;
        config.validate_security()?;
        let tls = match config.ssl_mode {
            SslMode::Disable => None,
            mode => Some(TlsConnector::from(Arc::new(client_config(
                mode,
                config.ssl_root_cert.clone(),
            )?))),
        };
        let login = match (config.sasl_mechanism, &config.user, &config.password) {
            (Some(mechanism), Some(user), Some(password)) => {
                Some((mechanism, user.clone(), password.clone()))
            }
            _ => None,
        };
        Ok(Self {
            servers,
            tls,
            login,
            connect_timeout: Duration::from_secs(config.connect_timeout_secs),
            wait_timeout: Duration::from_secs(config.pool_wait_timeout_secs),
            permits: Semaphore::new(config.max_connections.max(1)),
            idle: Mutex::default(),
        })
    }

    /// Checks that a bootstrap server answers and is recent enough.
    pub(crate) async fn check(&self) -> Result<(), String> {
        self.metadata(Some(vec![])).await?;
        Ok(())
    }

    /// The names of all topics this user may see but Kafka's own.
    pub(crate) async fn topic_names(&self) -> Result<Vec<String>, String> {
        let answer = self.metadata(None).await?;
        let mut names: Vec<String> = answer
            .topics
            .into_iter()
            .filter(|t| !t.is_internal && t.error_code == 0)
            .filter_map(|t| t.name.map(|n| n.to_string()))
            .collect();
        names.sort();
        Ok(names)
    }

    /// Looks up one topic by its exact name. Never creates it.
    pub(crate) async fn topic(&self, name: &str) -> Result<Lookup, Failure> {
        let answer = self.metadata_once(Some(vec![name])).await?;
        let brokers: HashMap<i32, Server> = answer
            .brokers
            .iter()
            .filter_map(|b| Some((b.node_id.0, (b.host.to_string(), b.port.try_into().ok()?))))
            .collect();
        let Some(topic) = answer.topics.into_iter().next() else {
            return Ok(Lookup::Missing);
        };
        match ResponseError::try_from_code(topic.error_code) {
            None if topic.error_code == 0 => {}
            Some(ResponseError::UnknownTopicOrPartition | ResponseError::InvalidTopicException) => {
                return Ok(Lookup::Missing)
            }
            _ => return Err(Failure::broker(topic.error_code, "topic metadata")),
        }
        Ok(Lookup::Found(Topic {
            name: name.to_string(),
            id: topic.topic_id,
            leaders: topic
                .partitions
                .iter()
                .map(|p| (p.partition_index, brokers.get(&p.leader_id.0).cloned()))
                .collect(),
        }))
    }

    /// [`topic`](Self::topic), trying again while the answer may change.
    pub(crate) async fn topic_with_retries(&self, name: &str) -> Result<Lookup, String> {
        let mut backoff = Backoff::new();
        loop {
            match self.topic(name).await {
                Ok(lookup) => return Ok(lookup),
                Err(failure) => backoff.wait(failure).await?,
            }
        }
    }

    /// For each `(partition, timestamp)`, the first offset at or after the
    /// time, or what [`LATEST`] and [`EARLIEST`] stand for; -1 if there is
    /// none. `LATEST` is where the committed messages end.
    pub(crate) async fn offsets(
        &self,
        topic: &Topic,
        wanted: &[(i32, i64)],
    ) -> Result<HashMap<i32, i64>, String> {
        let mut found = HashMap::with_capacity(wanted.len());
        let mut topic = topic.clone();
        let mut backoff = Backoff::new();
        loop {
            let mut failure = None;
            let mut by_leader: BTreeMap<&Server, Vec<(i32, i64)>> = BTreeMap::new();
            for (partition, timestamp) in wanted {
                if found.contains_key(partition) {
                    continue;
                }
                match topic.leaders.get(partition) {
                    Some(Some(leader)) => by_leader
                        .entry(leader)
                        .or_default()
                        .push((*partition, *timestamp)),
                    _ => failure = Some(no_leader(*partition)),
                }
            }
            for (leader, partitions) in by_leader {
                match self.offsets_once(leader, &topic.name, &partitions).await {
                    Ok(answers) => {
                        for (partition, answer) in answers {
                            match answer {
                                Ok(offset) => {
                                    found.insert(partition, offset);
                                }
                                Err(e) => failure = Some(e),
                            }
                        }
                    }
                    Err(e) => failure = Some(e),
                }
            }
            let Some(e) = failure else {
                if wanted.iter().all(|(p, _)| found.contains_key(p)) {
                    return Ok(found);
                }
                return Err("the broker left partitions out of its answer about offsets".into());
            };
            backoff.wait(e).await?;
            topic = self.same_topic(&topic).await?;
        }
    }

    /// Waits until the leaders know that the committed messages go up to the
    /// given end of each partition. See [`behind`].
    pub(crate) async fn reach(&self, topic: &Topic, ends: &[(i32, i64)]) -> Result<(), String> {
        let latest: Vec<_> = ends.iter().map(|(p, _)| (*p, LATEST)).collect();
        let mut topic = topic.clone();
        let mut backoff = Backoff::new();
        loop {
            let known = self.offsets(&topic, &latest).await?;
            let Some((partition, _)) = ends.iter().find(|(p, end)| known[p] < *end) else {
                return Ok(());
            };
            backoff.wait(behind(*partition, known[partition])).await?;
            topic = self.same_topic(&topic).await?;
        }
    }

    async fn offsets_once(
        &self,
        leader: &Server,
        topic: &str,
        partitions: &[(i32, i64)],
    ) -> Result<Vec<(i32, Result<i64, Failure>)>, Failure> {
        let request = ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_isolation_level(READ_COMMITTED)
            .with_topics(vec![ListOffsetsTopic::default()
                .with_name(topic_name(topic))
                .with_partitions(
                    partitions
                        .iter()
                        .map(|(partition, timestamp)| {
                            ListOffsetsPartition::default()
                                .with_partition_index(*partition)
                                .with_timestamp(*timestamp)
                        })
                        .collect(),
                )]);
        // The meaning of -4 came with version 8.
        let min = if partitions.iter().any(|(_, t)| *t == EARLIEST_LOCAL) {
            8
        } else {
            2
        };
        let answer = self.request(leader, &request, (min, 9)).await?;
        Ok(answer
            .topics
            .into_iter()
            .flat_map(|t| t.partitions)
            .map(|p| {
                let offset = match p.error_code {
                    0 => Ok(p.offset),
                    code => Err(Failure::broker(
                        code,
                        &format!("offsets of partition {}", p.partition_index),
                    )),
                };
                (p.partition_index, offset)
            })
            .collect())
    }

    /// Whether messages before the first one on the broker's own disk were
    /// moved to remote storage, and `offset` is among them.
    pub(crate) async fn is_remote(&self, topic: &Topic, partition: i32, offset: i64) -> bool {
        let Some(Some(leader)) = topic.leaders.get(&partition) else {
            return false;
        };
        // A broker that does not know the question has no remote storage.
        match self
            .offsets_once(leader, &topic.name, &[(partition, EARLIEST_LOCAL)])
            .await
        {
            Ok(answers) => matches!(answers.first(), Some((_, Ok(local))) if offset < *local),
            Err(_) => false,
        }
    }

    /// Messages of one partition from `offset` on, at least one if there is
    /// one, with the time the broker asks to wait before the next request.
    pub(crate) async fn fetch(
        &self,
        topic: &Topic,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        max_wait: Duration,
    ) -> Result<(PartitionData, Duration), Failure> {
        let Some(Some(leader)) = topic.leaders.get(&partition) else {
            return Err(no_leader(partition));
        };
        let request = FetchRequest::default()
            .with_max_wait_ms(max_wait.as_millis() as i32)
            .with_min_bytes(1)
            .with_max_bytes(max_bytes)
            .with_isolation_level(READ_COMMITTED)
            .with_topics(vec![FetchTopic::default()
                .with_topic(topic_name(&topic.name))
                .with_partitions(vec![FetchPartition::default()
                    .with_partition(partition)
                    .with_fetch_offset(offset)
                    .with_partition_max_bytes(max_bytes)])]);
        // Version 13 identifies topics by ID alone.
        let answer = self.request(leader, &request, (4, 12)).await?;
        if answer.error_code != 0 {
            return Err(Failure::broker(answer.error_code, "fetch"));
        }
        let throttle = Duration::from_millis(answer.throttle_time_ms.max(0) as u64);
        // Over a quota, the broker leaves the partitions out.
        if answer.responses.is_empty() && !throttle.is_zero() {
            return Ok((PartitionData::default(), throttle));
        }
        let data = answer
            .responses
            .into_iter()
            .flat_map(|t| t.partitions)
            .find(|p| p.partition_index == partition)
            .ok_or_else(|| {
                Failure::Permanent(format!(
                    "the broker did not answer for partition {partition}"
                ))
            })?;
        match ResponseError::try_from_code(data.error_code) {
            None if data.error_code == 0 => Ok((data, throttle)),
            Some(ResponseError::OffsetOutOfRange) => Err(Failure::Permanent(format!(
                "offset {offset} of partition {partition} is gone: the topic's retention or \
                 truncation removed messages while the query ran; run it again"
            ))),
            _ => Err(Failure::broker(
                data.error_code,
                &format!("fetch from partition {partition}"),
            )),
        }
    }

    /// The topic's current leaders; an error if it is no longer the topic
    /// that was planned.
    pub(crate) async fn same_topic(&self, planned: &Topic) -> Result<Topic, String> {
        let changed =
            |what: &str| format!("the topic was {what} while the query ran; run it again");
        let mut backoff = Backoff::new();
        loop {
            let failure = match self.topic(&planned.name).await {
                Ok(Lookup::Found(topic)) if topic.id == planned.id => return Ok(topic),
                Ok(Lookup::Found(_)) => return Err(changed("deleted and created again")),
                // Or it is new, and this broker has not heard of it yet.
                Ok(Lookup::Missing) => Failure::Transient(changed("deleted")),
                Err(failure) => failure,
            };
            backoff.wait(failure).await?;
        }
    }

    async fn metadata(&self, topics: Option<Vec<&str>>) -> Result<MetadataResponse, String> {
        let mut backoff = Backoff::new();
        loop {
            match self.metadata_once(topics.clone()).await {
                Ok(answer) => return Ok(answer),
                // Nothing to wait for before the first contact.
                Err(e @ Failure::Transient(_)) if topics.as_ref().is_some_and(Vec::is_empty) => {
                    return Err(e.into())
                }
                Err(e) => backoff.wait(e).await?,
            }
        }
    }

    /// Asks the bootstrap servers in turn; `None` = all topics.
    async fn metadata_once(&self, topics: Option<Vec<&str>>) -> Result<MetadataResponse, Failure> {
        let request = MetadataRequest::default()
            .with_allow_auto_topic_creation(false)
            .with_topics(topics.map(|names| {
                names
                    .into_iter()
                    .map(|name| MetadataRequestTopic::default().with_name(Some(topic_name(name))))
                    .collect()
            }));
        let mut last = Failure::Permanent("no bootstrap server".into());
        for server in &self.servers {
            // Before version 4 the request cannot say not to create topics.
            match self.request(server, &request, (4, 12)).await {
                Ok(answer) => return Ok(answer),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Sends one request in the highest version of `versions` (inclusive)
    /// that the broker knows.
    async fn request<R: Request>(
        &self,
        server: &Server,
        request: &R,
        versions: (i16, i16),
    ) -> Result<R::Response, Failure> {
        let _permit = tokio::time::timeout(self.wait_timeout, self.permits.acquire())
            .await
            .map_err(|_| {
                Failure::Permanent(format!(
                    "no free connection within {} s (max_connections)",
                    self.wait_timeout.as_secs()
                ))
            })?
            .expect("the semaphore is never closed");
        let name = display_server(&server.0, server.1);
        let transient = |e: io::Error| Failure::Transient(format!("{name}: {e}"));

        // The broker may have closed an unused connection in the meantime.
        while let Some(mut connection) = self.take_idle(server) {
            match connection.exchange(request, versions).await {
                Ok(answer) => {
                    self.put_idle(server, connection);
                    return Ok(answer);
                }
                Err(ExchangeError::Io(e)) if e.kind() != io::ErrorKind::TimedOut => {}
                Err(e) => return Err(e.into_failure(&name)),
            }
        }
        let mut connection = tokio::time::timeout(self.connect_timeout, self.connect(server))
            .await
            .map_err(|_| {
                transient(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("no connection within {} s", self.connect_timeout.as_secs()),
                ))
            })?
            .map_err(|e| e.into_failure(&name))?;
        let answer = connection
            .exchange(request, versions)
            .await
            .map_err(|e| e.into_failure(&name))?;
        self.put_idle(server, connection);
        Ok(answer)
    }

    fn take_idle(&self, server: &Server) -> Option<Connection> {
        let mut idle = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        let connections = idle.get_mut(server)?;
        let now = Instant::now();
        connections.retain(|c| c.usable_until > now);
        connections.pop()
    }

    fn put_idle(&self, server: &Server, mut connection: Connection) {
        let until = Instant::now() + MAX_IDLE;
        connection.usable_until = connection.session_end.map_or(until, |end| end.min(until));
        let mut idle = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        idle.entry(server.clone()).or_default().push(connection);
    }

    async fn connect(&self, server: &Server) -> Result<Connection, ExchangeError> {
        let (host, port) = server;
        let tcp = TcpStream::connect((host.as_str(), *port)).await?;
        tcp.set_nodelay(true)?;
        let stream: Pin<Box<dyn Stream>> = match &self.tls {
            None => Box::pin(tcp),
            Some(tls) => {
                let name = ServerName::try_from(host.clone())
                    .map_err(|_| ExchangeError::Refused("invalid host name for TLS".into()))?;
                let tls = tls.connect(name, tcp).await.map_err(|e| match e.kind() {
                    // A certificate does not get better by asking again.
                    io::ErrorKind::InvalidData => ExchangeError::Refused(format!("TLS: {e}")),
                    _ => ExchangeError::Io(io::Error::new(e.kind(), format!("TLS: {e}"))),
                })?;
                Box::pin(tls)
            }
        };
        let mut connection = Connection {
            stream,
            versions: HashMap::new(),
            next_id: 0,
            session_end: None,
            usable_until: Instant::now(),
        };
        connection.read_versions(self.tls.is_some()).await?;
        if let Some((mechanism, user, password)) = &self.login {
            connection.log_in(*mechanism, user, password).await?;
        }
        Ok(connection)
    }
}

/// Waits between attempts.
pub(crate) struct Backoff {
    failures: u32,
}

impl Backoff {
    pub(crate) fn new() -> Self {
        Self { failures: 0 }
    }

    /// Waits after a transient failure; the failure itself once there were
    /// too many, or if it is permanent.
    pub(crate) async fn wait(&mut self, failure: Failure) -> Result<(), String> {
        let message = match failure {
            Failure::Permanent(message) => return Err(message),
            Failure::Transient(message) => message,
        };
        self.failures += 1;
        if self.failures >= ATTEMPTS {
            return Err(message);
        }
        tracing::debug!(target: "arneb::kafka", error = %message, "trying again");
        tokio::time::sleep(BACKOFF * 2u32.pow(self.failures - 1)).await;
        Ok(())
    }
}

fn no_leader(partition: i32) -> Failure {
    Failure::Transient(format!("partition {partition} has no leader"))
}

/// The leader has committed messages up to `known` only, but there were more
/// when the query was planned. A new leader learns only after a while how far
/// they go, and until then answers as if there were no more.
pub(crate) fn behind(partition: i32, known: i64) -> Failure {
    Failure::Transient(format!(
        "the leader of partition {partition} has messages only up to offset {known}, fewer than \
         when the query was planned: it has not caught up yet, or messages were lost"
    ))
}

fn topic_name(name: &str) -> TopicName {
    StrBytes::from_string(name.to_string()).into()
}

trait Stream: AsyncRead + AsyncWrite + Send + Sync {}
impl<T: AsyncRead + AsyncWrite + Send + Sync> Stream for T {}

enum ExchangeError {
    Io(io::Error),
    /// Trying again gives the same.
    Refused(String),
}

impl From<io::Error> for ExchangeError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl ExchangeError {
    fn into_failure(self, server: &str) -> Failure {
        match self {
            Self::Io(e) => Failure::Transient(format!("{server}: {e}")),
            Self::Refused(e) => Failure::Permanent(format!("{server}: {e}")),
        }
    }
}

struct Connection {
    stream: Pin<Box<dyn Stream>>,
    /// The versions of each request the broker knows.
    versions: HashMap<i16, (i16, i16)>,
    next_id: i32,
    /// When the broker wants a new login.
    session_end: Option<Instant>,
    usable_until: Instant,
}

impl Connection {
    /// The first request on a connection. Version 0, which every broker
    /// answers.
    async fn read_versions(&mut self, encrypted: bool) -> Result<(), ExchangeError> {
        let answer = self
            .call(&ApiVersionsRequest::default(), 0, MAX_FIRST_ANSWER)
            .await
            .map_err(|e| match e {
                ExchangeError::Io(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    let hint = if encrypted {
                        "the broker closed the connection"
                    } else {
                        "the broker closed the connection; if this listener uses TLS, set \
                         ssl_mode"
                    };
                    ExchangeError::Io(io::Error::new(e.kind(), hint))
                }
                e => e,
            })?;
        if answer.error_code != 0 {
            return Err(ExchangeError::Refused(format!(
                "API versions: error code {}",
                answer.error_code
            )));
        }
        self.versions = answer
            .api_keys
            .iter()
            .map(|k| (k.api_key, (k.min_version, k.max_version)))
            .collect();
        Ok(())
    }

    async fn log_in(
        &mut self,
        mechanism: SaslMechanism,
        user: &str,
        password: &str,
    ) -> Result<(), ExchangeError> {
        let handshake = SaslHandshakeRequest::default()
            .with_mechanism(StrBytes::from_static_str(mechanism.as_str()));
        let answer = self.exchange(&handshake, (1, 1)).await?;
        if answer.error_code != 0 {
            let offered: Vec<&str> = answer.mechanisms.iter().map(|m| m.as_str()).collect();
            return Err(ExchangeError::Refused(format!(
                "the broker does not accept SASL {} on this listener (it offers: {})",
                mechanism.as_str(),
                if offered.is_empty() {
                    "none".into()
                } else {
                    offered.join(", ")
                }
            )));
        }
        match Scram::new(mechanism, user, password) {
            None => {
                self.authenticate(format!("\0{user}\0{password}")).await?;
            }
            Some(scram) => {
                let challenge = self.authenticate(scram.first_message()).await?;
                let (message, proof) = scram
                    .final_message(&challenge)
                    .map_err(ExchangeError::Refused)?;
                let last = self.authenticate(message).await?;
                proof.verify(&last).map_err(ExchangeError::Refused)?;
            }
        }
        Ok(())
    }

    async fn authenticate(&mut self, message: String) -> Result<Bytes, ExchangeError> {
        let request = SaslAuthenticateRequest::default().with_auth_bytes(message.into());
        let answer = self.exchange(&request, (0, 2)).await?;
        if answer.error_code != 0 {
            let reason = answer.error_message.as_ref().map_or("", |m| m.as_str());
            return Err(ExchangeError::Refused(format!(
                "authentication failed: {reason}"
            )));
        }
        if answer.session_lifetime_ms > 0 {
            // Leaves time for a request sent just before the end.
            let lifetime = Duration::from_millis(answer.session_lifetime_ms as u64);
            self.session_end = Some(Instant::now() + lifetime.mul_f32(0.8));
        }
        Ok(answer.auth_bytes)
    }

    async fn exchange<R: Request>(
        &mut self,
        request: &R,
        (min, max): (i16, i16),
    ) -> Result<R::Response, ExchangeError> {
        let version = self
            .versions
            .get(&R::KEY)
            .map(|(low, high)| (min.max(*low), max.min(*high)))
            .filter(|(low, high)| low <= high)
            .map(|(_, high)| high)
            .ok_or_else(|| {
                ExchangeError::Refused(format!(
                    "the broker does not support request {} in version {min} to {max}; Arneb \
                     needs Kafka 1.0 or later",
                    R::KEY
                ))
            })?;
        self.call(request, version, MAX_ANSWER).await
    }

    async fn call<R: Request>(
        &mut self,
        request: &R,
        version: i16,
        max_answer: usize,
    ) -> Result<R::Response, ExchangeError> {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let frame = encode(request, version, id).map_err(ExchangeError::Refused)?;
        let mut answer = tokio::time::timeout(REQUEST_TIMEOUT, async {
            self.stream.write_all(&frame).await?;
            self.stream.flush().await?;
            self.read_frame(max_answer).await
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("no answer within {} s", REQUEST_TIMEOUT.as_secs()),
            )
        })??;
        let bad = |e: String| ExchangeError::Refused(format!("cannot read the answer: {e}"));
        let header = ResponseHeader::decode(&mut answer, R::Response::header_version(version))
            .map_err(|e| bad(format!("{e:#}")))?;
        if header.correlation_id != id {
            return Err(bad("it is for another request".into()));
        }
        R::Response::decode(&mut answer, version).map_err(|e| bad(format!("{e:#}")))
    }

    async fn read_frame(&mut self, max: usize) -> Result<Bytes, ExchangeError> {
        let length = self.stream.read_i32().await?;
        let length = usize::try_from(length)
            .ok()
            .filter(|l| (4..=max).contains(l))
            .ok_or_else(|| {
                ExchangeError::Refused(
                    "this is not a Kafka listener, or it uses TLS (set ssl_mode)".into(),
                )
            })?;
        // Grows with what arrives, not with what the length claims.
        let mut frame = BytesMut::with_capacity(length.min(1 << 20));
        let mut rest = (&mut self.stream).take(length as u64);
        while rest.read_buf(&mut frame).await? > 0 {}
        if frame.len() < length {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        Ok(frame.freeze())
    }
}

/// A request with its header and length.
fn encode<R: Request>(request: &R, version: i16, id: i32) -> Result<BytesMut, String> {
    let header = RequestHeader::default()
        .with_request_api_key(R::KEY)
        .with_request_api_version(version)
        .with_correlation_id(id)
        .with_client_id(Some(StrBytes::from_static_str(CLIENT_ID)));
    let mut frame = BytesMut::new();
    frame.put_i32(0);
    header
        .encode(&mut frame, R::header_version(version))
        .and_then(|_| request.encode(&mut frame, version))
        .map_err(|e| format!("cannot encode the request: {e:#}"))?;
    let length = (frame.len() - 4) as i32;
    (&mut frame[..4]).put_i32(length);
    Ok(frame)
}
