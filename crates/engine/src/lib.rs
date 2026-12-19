//! Arneb's query engine: the planning and execution pipeline shared by
//! pgwire, the Trino listener, the HTTP agent API, MCP and the server
//! binary. It has no wire-protocol dependencies.

mod command;
mod copy;
mod engine;
mod local_query;
pub mod memory_table;
mod params;
mod pipeline;
pub mod runtime_queries;

pub use command::CommandExec;
pub use engine::{node_memory_pool, Engine, EngineBuilder, Session};
pub use local_query::{LocalQuery, ReadQuery};
pub use params::{bind_parameters, parameter_count, ParameterTemplate};

pub use arneb_planner::SqlDialect;
pub use pipeline::{
    admission_label, check_write_privileges, execute_query, execute_query_capped,
    execute_query_with_limit, needs_admission, query_planner, BatchSink, DistributedExecutor,
    RowCap,
};
