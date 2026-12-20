//! Query scheduling: state machines, query tracking, and admission control.

mod admission;
mod dynamic_filter;
mod dynamic_filter_registry;
mod kill_switch;
mod node_registry;
mod state;
mod tracker;

pub use admission::{
    AdmissionController, AdmissionError, AdmissionPermit, AdmissionSnapshot, Pending, QueueTicket,
};
pub use dynamic_filter::DynamicFilterService;
pub use dynamic_filter_registry::DynamicFilterServiceRegistry;
pub use kill_switch::{Guarded, Kill, KillSwitch};
pub use node_registry::{
    CordonMode, InFlightGuard, LostWorker, NodeRegistry, SchedulingState, WorkerInfo,
};
pub use state::{
    QueryState, QueryStateMachine, StageState, StageStateMachine, TaskState, TaskStateMachine,
};
pub use tracker::{
    format_query_tags, CancelFuture, Canceller, KillOutcome, QueryInfo, QueryTags, QueryTracker,
    DEFAULT_QUERY_HISTORY_SIZE,
};
