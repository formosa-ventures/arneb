//! Client-side Flight `do_action` helpers.
//!
//! Each helper opens a channel, sends one `Action`, and drains the
//! single ack frame the server returns. The wire formats are owned by
//! [`crate::task_descriptor`] and [`crate::dynamic_filter`].

use arrow_flight::Action;
use prost::Message;

use crate::dynamic_filter::{NotifyDynamicFilterRequest, ReportDynamicFilterRequest};
use crate::security::{cluster_security, ClusterSecurity, FlightClient};
use crate::task_descriptor::TaskDescriptor;

pub(crate) async fn connect(
    address: &str,
    security: &ClusterSecurity,
) -> Result<FlightClient, String> {
    let client = crate::security::connect(address, security).await?;
    // A Bloom dynamic-filter Domain serialises to ~20 MB (fixed-size
    // 2^26-bit filter), which blows past tonic's 4 MB default message cap
    // and silently fails the `report_dynamic_filters` / `notify_dynamic_filter`
    // RPCs. Raise both directions so cross-fragment DF reports deliver.
    Ok(client
        .max_decoding_message_size(crate::MAX_FLIGHT_MESSAGE_BYTES)
        .max_encoding_message_size(crate::MAX_FLIGHT_MESSAGE_BYTES))
}

pub(crate) async fn drain_ack(
    mut stream: tonic::Streaming<arrow_flight::Result>,
    label: &str,
) -> Result<(), String> {
    use futures::StreamExt;
    if let Some(result) = stream.next().await {
        let _ = result.map_err(|e| format!("{label} response error: {e}"))?;
    }
    Ok(())
}

/// Submit a task to a remote worker via Flight RPC.
pub async fn submit_task(worker_address: &str, descriptor: &TaskDescriptor) -> Result<(), String> {
    submit_task_with(worker_address, descriptor, cluster_security()).await
}

/// [`submit_task`] with explicit cluster security instead of the installed one.
pub async fn submit_task_with(
    worker_address: &str,
    descriptor: &TaskDescriptor,
    security: &ClusterSecurity,
) -> Result<(), String> {
    let action = Action {
        r#type: "submit_task".to_string(),
        body: descriptor.encode().into(),
    };

    check_task_size(&action, crate::MAX_FLIGHT_MESSAGE_BYTES)?;

    let mut client = connect(worker_address, security).await?;
    let stream = client
        .do_action(action)
        .await
        .map_err(|e| format!("submit_task RPC failed: {e}"))?
        .into_inner();
    drain_ack(stream, "submit_task").await
}

// Include the protobuf envelope and the JSON escaping of the entire fragment.
fn check_task_size(action: &Action, limit: usize) -> Result<(), String> {
    let bytes = action.encoded_len();

    if bytes > limit {
        return Err(format!(
            "encoded task is {bytes} bytes, exceeding the Flight message limit of {limit} bytes"
        ));
    }

    Ok(())
}

/// Worker → coord: report one partition's partial dynamic filter Domain.
///
/// A1.3 (2026-05-27): defined but currently has no producer call site.
/// A1.5 wires `HashJoinExec` / `SemiJoinExec` build phases to invoke it
/// once a partition's `JoinDomainBuilder` finalises.
pub async fn report_dynamic_filters(
    coord_address: &str,
    request: &ReportDynamicFilterRequest,
) -> Result<(), String> {
    let mut client = connect(coord_address, cluster_security()).await?;
    let action = Action {
        r#type: "report_dynamic_filters".to_string(),
        body: request.encode().into(),
    };
    let stream = client
        .do_action(action)
        .await
        .map_err(|e| format!("report_dynamic_filters RPC failed: {e}"))?
        .into_inner();
    drain_ack(stream, "report_dynamic_filters").await
}

/// Worker → coord: a task failed. Best effort: the coordinator also
/// learns of the failure when a consumer reads the task's output.
pub async fn report_task_failure(
    coord_address: &str,
    report: &crate::task_error::TaskFailureReport,
) -> Result<(), String> {
    let mut client = connect(coord_address, cluster_security()).await?;
    let action = Action {
        r#type: "report_task_failure".to_string(),
        body: report.encode().into(),
    };
    let stream = client
        .do_action(action)
        .await
        .map_err(|e| format!("report_task_failure RPC failed: {e}"))?
        .into_inner();
    drain_ack(stream, "report_task_failure").await
}

/// Coord → worker: notify a worker task that a dynamic filter resolved.
///
/// A1.3 (2026-05-27): defined but currently has no producer call site.
/// A1.5's `QueryCoordinator` glue will invoke it from a
/// `DynamicFilterService` subscription handler once the service fires.
pub async fn notify_dynamic_filter(
    worker_address: &str,
    request: &NotifyDynamicFilterRequest,
) -> Result<(), String> {
    let mut client = connect(worker_address, cluster_security()).await?;
    let action = Action {
        r#type: "notify_dynamic_filter".to_string(),
        body: request.encode().into(),
    };
    let stream = client
        .do_action(action)
        .await
        .map_err(|e| format!("notify_dynamic_filter RPC failed: {e}"))?
        .into_inner();
    drain_ack(stream, "notify_dynamic_filter").await
}

/// Coord → worker: cancel every task of `query_id` on that worker
/// (admission-control D4). Idempotent; an unknown query is a no-op ack.
/// Reuses the worker's channel in [`crate::query_channels`].
pub async fn cancel_query(
    worker_address: &str,
    query_id: arneb_common::QueryId,
) -> Result<(), String> {
    crate::query_channels()
        .cancel_query(worker_address, query_id)
        .await
}

/// [`cancel_query`] with explicit cluster security instead of the installed
/// one, over a connection of its own.
pub async fn cancel_query_with(
    worker_address: &str,
    query_id: arneb_common::QueryId,
    security: &ClusterSecurity,
) -> Result<(), String> {
    query_action(worker_address, "cancel_query", query_id, security).await
}

/// Coord → worker liveness probe: `Ok` once the worker's Flight server
/// answers a `ping` action within `timeout`, connecting included.
pub async fn ping(worker_address: &str, timeout: std::time::Duration) -> Result<(), String> {
    ping_with(worker_address, timeout, cluster_security()).await
}

/// [`ping`] with explicit cluster security instead of the installed one.
pub async fn ping_with(
    worker_address: &str,
    timeout: std::time::Duration,
    security: &ClusterSecurity,
) -> Result<(), String> {
    let call = async {
        let mut client = connect(worker_address, security).await?;
        let action = Action {
            r#type: "ping".to_string(),
            body: Default::default(),
        };
        let stream = client
            .do_action(action)
            .await
            .map_err(|e| format!("ping RPC failed: {e}"))?
            .into_inner();
        drain_ack(stream, "ping").await
    };
    tokio::time::timeout(timeout, call)
        .await
        .unwrap_or_else(|_| Err(format!("no answer within {} ms", timeout.as_millis())))
}

/// Coord → worker: `query_id` finished, so drop its tasks and buffers on
/// that worker. Idempotent; an unknown query is a no-op ack. Reuses the
/// worker's channel in [`crate::query_channels`].
pub async fn release_query(
    worker_address: &str,
    query_id: arneb_common::QueryId,
) -> Result<(), String> {
    crate::query_channels()
        .release_query(worker_address, query_id)
        .await
}

async fn query_action(
    worker_address: &str,
    kind: &str,
    query_id: arneb_common::QueryId,
    security: &ClusterSecurity,
) -> Result<(), String> {
    let mut client = connect(worker_address, security).await?;
    let action = Action {
        r#type: kind.to_string(),
        body: query_id.0.to_string().into_bytes().into(),
    };
    let stream = client
        .do_action(action)
        .await
        .map_err(|e| format!("{kind} RPC failed: {e}"))?
        .into_inner();
    drain_ack(stream, kind).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_size_includes_the_action_envelope() {
        let action = Action {
            r#type: "submit_task".into(),
            body: vec![0; 1024].into(),
        };

        let bytes = action.encode_to_vec().len();

        check_task_size(&action, bytes).unwrap();
        let error = check_task_size(&action, bytes - 1).unwrap_err();

        assert!(error.contains(&format!("{bytes} bytes")));
        assert!(error.contains(&format!("{} bytes", bytes - 1)));
    }
}
