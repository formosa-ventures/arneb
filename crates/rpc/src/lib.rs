//! Arrow Flight RPC layer for inter-node data exchange.
//!
//! Provides the communication infrastructure for distributed query execution:
//! - [`OutputBuffer`]: Bounded, partition-aware buffer for task output
//! - [`SharedOutputBuffer`]: Task output kept for the stages that read it
//! - [`ExchangeClient`] + [`ExchangePool`]: Remote reads with one connection per active stream
//! - [`FlightState`] + [`start_flight_server`]: Arrow Flight server for streaming RecordBatches
//! - [`HeartbeatMessage`] + [`send_heartbeat`]: Worker → coordinator heartbeat
//! - [`QueryChannels`]: Shared channels for tasks, dynamic filters and query cleanup
//! - [`CatalogSet`] + [`push_catalogs`] / [`fetch_catalogs`]: catalog sync

mod catalog_sync;
mod dynamic_filter;
mod exchange_client;
mod flight_conn;
mod flight_service;
mod heartbeat;
mod output_buffer;
mod query_channels;
mod security;
mod shared_output;
pub mod task_descriptor;
mod task_error;
mod task_submission;

/// Max Arrow Flight gRPC message size (encode + decode) for the
/// `do_action` control RPCs. tonic defaults to 4 MB, but a cross-fragment
/// Bloom dynamic-filter Domain serialises to ~20 MB (fixed-size 2^26-bit
/// filter), so the default silently fails `report_dynamic_filters` /
/// `notify_dynamic_filter`. 64 MB leaves comfortable headroom. Data
/// exchange (`do_get`) is streamed per-batch and unaffected.
pub const MAX_FLIGHT_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

pub use catalog_sync::{
    fetch_catalogs, push_catalogs, CatalogSet, CatalogSourceCallback, CatalogSyncCallback,
    FETCH_CATALOGS_TIMEOUT,
};
pub use dynamic_filter::{NotifyDynamicFilterRequest, ReportDynamicFilterRequest};
pub use exchange_client::{ExchangeClient, ExchangePool};
pub use flight_service::{
    serve_flight, start_flight_server, BufferKind, CancelQueryCallback, DfNotifyCallback,
    DfReportCallback, FlightState, HeartbeatCallback, ReleaseQueryCallback, TaskCallback,
    TaskFailureCallback, TaskStatusCallback, TaskStatusResponse,
};
pub use heartbeat::{
    send_heartbeat, send_heartbeat_with, HeartbeatError, HeartbeatMessage, HeartbeatReply,
    WorkerState, LEGACY_VERSION, VERSION,
};
pub use output_buffer::{
    BroadcastOutputBuffer, BroadcastStream, OutputBuffer, TrackedReceiver, TrackedSendOutcome,
    TrackedSender,
};
pub use query_channels::{query_channels, QueryChannels};
pub use security::{
    cluster_security, connect, flight_io_threads, install_cluster_security, ClusterSecret,
    ClusterSecurity, ClusterTls, FlightClient, MIN_CLUSTER_SECRET_LEN,
};
pub use shared_output::{OpenSpilled, SharedOutputBuffer, SharedStream, SpilledBatches};
pub use task_descriptor::{SourceExchange, TaskDescriptor};
pub use task_error::{TaskFailure, TaskFailureReport};
pub use task_submission::{
    cancel_query, cancel_query_with, notify_dynamic_filter, ping, ping_with, release_query,
    report_dynamic_filters, report_task_failure, submit_task, submit_task_with,
};

/// Test helper: create a FlightServiceServer for integration tests.
#[doc(hidden)]
pub fn __flight_service_for_test(
    state: FlightState,
) -> arrow_flight::flight_service_server::FlightServiceServer<flight_service::TrinoFlightService> {
    arrow_flight::flight_service_server::FlightServiceServer::new(
        flight_service::TrinoFlightService::new(state),
    )
}

/// Test helper: serve a Flight server for `state` on an already-bound
/// listener until the runtime shuts down.
#[doc(hidden)]
pub async fn __serve_flight_for_test(listener: tokio::net::TcpListener, state: FlightState) {
    let _ = tonic::transport::Server::builder()
        .add_service(__flight_service_for_test(state))
        .serve_with_incoming(flight_service::flight_incoming(listener))
        .await;
}
