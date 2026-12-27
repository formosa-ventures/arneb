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
pub mod runtime_queries;
mod write_table;

pub use command::CommandExec;
pub use engine::{node_memory_pool, Engine, EngineBuilder, Session};
pub use params::{bind_parameters, parameter_count, ParameterTemplate};
pub use read_query::ReadQuery;

pub use arneb_planner::SqlDialect;
pub use pipeline::{
    admission_label, check_write_privileges, execute_query, execute_query_capped,
    execute_query_with_limit, needs_admission, query_planner, BatchSink, DistributedExecutor,
    RowCap,
};
