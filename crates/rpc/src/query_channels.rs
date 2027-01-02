//! Shared Flight channels for task submission, failure reports, dynamic
//! filters and query cancellation and release.
//!
//! [`QueryChannels`] keeps one lazily connected channel per node address.
//! tonic multiplexes concurrent actions over it. Exchange streams have
//! separate connections so a slow reader cannot block these actions.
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
//!   does not lose that call. The receiver must tolerate a duplicate;
//! - [`QueryChannels::retain`] drops the channels of addresses the caller
//!   no longer knows (the coordinator keeps its live workers' addresses,
//!   so a worker that left or moved does not keep a channel).

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use arrow_flight::Action;

use crate::security::{cluster_security, ClusterSecurity, FlightClient, FlightPeer};

/// One node's cached channel. `id` tells a stale entry from its
/// replacement, so a late failure does not evict a fresh channel.
struct Entry {
    id: u64,
    client: FlightClient,
}

/// One reusable Flight channel per node address for query actions.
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
        self.action(address, "cancel_query", query_id.0.to_string().into_bytes())
            .await
    }

    /// Release `query_id`'s tasks and buffers on the worker at `address`.
    pub async fn release_query(
        &self,
        address: &str,
        query_id: arneb_common::QueryId,
    ) -> Result<(), String> {
        self.action(
            address,
            "release_query",
            query_id.0.to_string().into_bytes(),
        )
        .await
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

    pub(crate) async fn action(
        &self,
        address: &str,
        kind: &str,
        body: Vec<u8>,
    ) -> Result<(), String> {
        let action = Action::new(kind, body);
        let mut retried = false;
        loop {
            let (id, client, reused) = self.channel(address)?;
            let Err(status) = Self::call(client, action.clone()).await else {
                return Ok(());
            };
            self.evict(address, id);
            if !is_transport_failure(&status) {
                return Err(format!("{kind} RPC failed: {status}"));
            }
            // The node may have restarted before keep-alive noticed.
            if reused && !retried {
                retried = true;
                continue;
            }
            // The coordinator uses this text to identify a lost worker.
            return Err(format!(
                "{kind} RPC failed: transport error to {address}: {status}"
            ));
        }
    }

    async fn call(mut client: FlightClient, action: Action) -> Result<(), tonic::Status> {
        let mut stream = client.do_action(action).await?.into_inner();
        stream.message().await?;
        Ok(())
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

/// A server can also return Unavailable. Only local errors have a source.
fn is_transport_failure(status: &tonic::Status) -> bool {
    let mut source = std::error::Error::source(status);
    if status.code() == tonic::Code::Unavailable && source.is_some() {
        return true;
    }
    while let Some(error) = source {
        if error.is::<tonic::transport::Error>()
            || error.is::<std::io::Error>()
            || error.is::<h2::Error>()
        {
            return true;
        }
        source = error.source();
    }
    false
}

/// The process-wide query channels, built on first use with the installed
/// [`cluster_security`] (installed at startup, before any RPC).
pub fn query_channels() -> &'static QueryChannels {
    static CHANNELS: OnceLock<QueryChannels> = OnceLock::new();
    CHANNELS.get_or_init(|| QueryChannels::new(cluster_security().clone()))
}
