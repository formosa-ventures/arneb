//! Reused Flight channels for the coordinator's `cancel_query` and
//! `release_query` actions (#181).
//!
//! Every distributed query ends with one of these actions on each worker
//! it ran on. Opening a new connection per call costs a TCP connect, and a
//! TLS handshake with `[cluster.tls]`, on every query's teardown. A
//! [`QueryChannels`] keeps one lazily connected channel per worker address
//! instead; tonic multiplexes concurrent calls over it.
//!
//! A channel is built from the same [`FlightPeer`] as every other
//! outbound call, so TLS (including the `http://` → `https://` upgrade),
//! the bearer secret and h2 keep-alive are exactly those of
//! [`crate::connect`]. No timeout is added: a call waits as long as a
//! one-shot connection did.
//!
//! Entries go away in two ways:
//! - a failed call evicts its channel, so the next call reconnects from
//!   scratch (a worker restarted on the same address is reached again);
//!   a call that fails at the transport level on a cached channel is
//!   retried once on a fresh one, so a connection that died unnoticed
//!   does not lose that call (both actions are idempotent);
//! - [`QueryChannels::retain`] drops the channels of addresses the caller
//!   no longer knows (the coordinator keeps its live workers' addresses,
//!   so a worker that left or moved does not keep a channel).

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use arrow_flight::Action;

use crate::security::{cluster_security, ClusterSecurity, FlightClient, FlightPeer};
use crate::task_submission::drain_ack;

/// One worker's cached channel. `id` tells a stale entry from its
/// replacement, so a late failure does not evict a fresh channel.
struct Entry {
    id: u64,
    client: FlightClient,
}

/// One reusable Flight channel per worker address for `cancel_query` and
/// `release_query`. See the module docs.
pub struct QueryChannels {
    security: ClusterSecurity,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    next_id: u64,
    channels: HashMap<String, Entry>,
}

impl QueryChannels {
    /// An empty set of channels whose connections use `security`.
    pub fn new(security: ClusterSecurity) -> Self {
        Self {
            security,
            inner: Mutex::new(Inner::default()),
        }
    }

    /// Cancel every task of `query_id` on the worker at `address`.
    pub async fn cancel_query(
        &self,
        address: &str,
        query_id: arneb_common::QueryId,
    ) -> Result<(), String> {
        self.query_action(address, "cancel_query", query_id).await
    }

    /// Release `query_id`'s tasks and buffers on the worker at `address`.
    pub async fn release_query(
        &self,
        address: &str,
        query_id: arneb_common::QueryId,
    ) -> Result<(), String> {
        self.query_action(address, "release_query", query_id).await
    }

    /// Keep only the channels whose address `keep` accepts.
    pub fn retain(&self, mut keep: impl FnMut(&str) -> bool) {
        self.lock().channels.retain(|address, _| keep(address));
    }

    /// Number of cached channels.
    pub fn len(&self) -> usize {
        self.lock().channels.len()
    }

    /// Whether no channel is cached.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    async fn query_action(
        &self,
        address: &str,
        kind: &str,
        query_id: arneb_common::QueryId,
    ) -> Result<(), String> {
        let (id, client, reused) = self.channel(address)?;
        match Self::call(client, kind, query_id).await {
            Ok(()) => Ok(()),
            Err(failure) => {
                self.evict(address, id);
                // A reused channel may sit on a connection that died
                // unnoticed (a worker restarted on the same address before
                // keep-alive caught it). Both actions are idempotent, so
                // one retry on a fresh channel keeps the call from being
                // lost. A refusal, such as a wrong secret, is not retried.
                if !(reused && failure.transport) {
                    return Err(failure.message);
                }
                let (id, client, _) = self.channel(address)?;
                Self::call(client, kind, query_id).await.map_err(|retry| {
                    self.evict(address, id);
                    retry.message
                })
            }
        }
    }

    async fn call(
        mut client: FlightClient,
        kind: &str,
        query_id: arneb_common::QueryId,
    ) -> Result<(), CallFailure> {
        let action = Action {
            r#type: kind.to_string(),
            body: query_id.0.to_string().into_bytes().into(),
        };
        let stream = client
            .do_action(action)
            .await
            .map_err(|status| CallFailure {
                transport: is_transport_failure(&status),
                message: format!("{kind} RPC failed: {status}"),
            })?
            .into_inner();
        drain_ack(stream, kind)
            .await
            .map_err(|message| CallFailure {
                transport: false,
                message,
            })
    }

    /// The cached channel to `address`, or a new lazily connected one.
    /// The flag is true for a cached channel.
    fn channel(&self, address: &str) -> Result<(u64, FlightClient, bool), String> {
        let mut inner = self.lock();
        if let Some(entry) = inner.channels.get(address) {
            return Ok((entry.id, entry.client.clone(), true));
        }
        let client = FlightPeer::new(address, &self.security)?
            .connect_lazy()
            .max_decoding_message_size(crate::MAX_FLIGHT_MESSAGE_BYTES)
            .max_encoding_message_size(crate::MAX_FLIGHT_MESSAGE_BYTES);
        inner.next_id += 1;
        let id = inner.next_id;
        inner.channels.insert(
            address.to_owned(),
            Entry {
                id,
                client: client.clone(),
            },
        );
        Ok((id, client, false))
    }

    /// Drop the channel to `address` if it is still the one with `id`.
    fn evict(&self, address: &str, id: u64) {
        let mut inner = self.lock();
        if inner.channels.get(address).is_some_and(|e| e.id == id) {
            inner.channels.remove(address);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A failed call, and whether it failed below gRPC (the connection, not
/// the worker's answer).
struct CallFailure {
    transport: bool,
    message: String,
}

/// Whether `status` reports a lost connection rather than an answer from
/// the worker: `Unavailable`, or a status carrying a transport or I/O error.
fn is_transport_failure(status: &tonic::Status) -> bool {
    if status.code() == tonic::Code::Unavailable {
        return true;
    }
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if error.is::<tonic::transport::Error>() || error.is::<std::io::Error>() {
            return true;
        }
        source = error.source();
    }
    false
}

/// The process-wide channels used by [`crate::cancel_query`] and
/// [`crate::release_query`], built on first use with the installed
/// [`cluster_security`] (installed at startup, before any RPC).
pub fn query_channels() -> &'static QueryChannels {
    static CHANNELS: OnceLock<QueryChannels> = OnceLock::new();
    CHANNELS.get_or_init(|| QueryChannels::new(cluster_security().clone()))
}
