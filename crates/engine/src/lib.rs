//! Arneb's query engine: the planning and execution pipeline shared by
//! pgwire, the Trino listener, the HTTP agent API, MCP and the server
//! binary. It has no wire-protocol dependencies.

mod command;
mod engine;
mod pipeline;

pub use command::CommandExec;
pub use engine::{node_memory_pool, Engine, EngineBuilder};

pub use pipeline::{
    admission_label, check_write_privileges, execute_query, execute_query_capped,
    execute_query_with_limit, needs_admission, BatchSink, DistributedExecutor, RowCap,
};
