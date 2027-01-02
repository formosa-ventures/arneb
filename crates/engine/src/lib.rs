//! Arneb's query engine: the planning and execution pipeline shared by
//! pgwire, the Trino listener, the HTTP agent API, MCP and the server
//! binary. It has no wire-protocol dependencies.

mod command;
mod copy;
mod engine;
pub mod memory_table;
mod params;
mod pipeline;
mod read_query;
mod remote_write;
pub mod runtime_queries;
mod write_table;

pub use command::CommandExec;
pub use engine::{node_memory_pool, Engine, EngineBuilder, Session};
pub use params::{bind_parameters, parameter_count, ParameterTemplate};
pub use read_query::ReadQuery;
pub use remote_write::RemoteWrite;

tokio::task_local! {
    static STATEMENT: arneb_common::identifiers::QueryId;
}

/// Runs a statement under the ID that its caller tracks it by, so that what
/// it writes can be traced back to it.
pub async fn with_query_id<F: std::future::Future>(
    id: arneb_common::identifiers::QueryId,
    statement: F,
) -> F::Output {
    STATEMENT.scope(id, statement).await
}

/// The ID from [`with_query_id`], or a new one for a caller without tracking.
fn statement_query_id() -> arneb_common::identifiers::QueryId {
    STATEMENT.try_with(|id| *id).unwrap_or_default()
}

pub use arneb_planner::SqlDialect;
pub use pipeline::{
    admission_label, check_write_privileges, execute_query, execute_query_capped,
    execute_query_with_limit, needs_admission, query_planner, scanned_tables, BatchSink,
    DistributedExecutor, RowCap,
};

#[cfg(test)]
mod row_change_tests;
