//! Query planner for the arneb query engine.
//!
//! Converts parsed SQL AST into a logical query plan tree that the
//! optimizer and execution engine consume.

// `PlanExpr::Function::order_by` is `Option<Box<Vec<_>>>` on purpose: it keeps
// the variant (and so `PlanExpr`) small; see `plan::size_tests`.
#![allow(clippy::box_collection)]

pub mod analyzer;
pub mod cost;
mod depth;
pub mod dynamic_filter;
pub mod explain;
pub mod fragment;
mod optimizer;
mod plan;
mod planner;
pub mod properties;
pub mod pushdown;
pub mod remote_join;
pub mod selectivity;
pub mod topn;
mod write_stages;

pub use analyzer::{
    parse_hints, AnalysisPass, Analyzer, AnalyzerContext, Hint, HintSet, SqlDialect,
};
pub use arneb_catalog::{ROW_IDS_PROPERTY, TABLE_VERSION_PROPERTY};
pub use cost::{
    estimate_row_width_bytes, estimated_bytes, estimated_cardinality, CatalogStats, Cost,
    DEFAULT_PLANNING_PARALLELISM, DEFAULT_TABLE_SIZE,
};
pub use dynamic_filter::{join_key_column, DynamicFilterIdAllocator};
pub use explain::{format_plan_with_estimates, plan_children};
pub use fragment::{
    Distribution, FragmentType, PartitioningScheme, PlanFragment, PlanFragmenter, QueryStage,
    DEFAULT_HASH_PARTITION_TARGET_ROWS, DEFAULT_MAX_HASH_PARTITIONS,
};
pub use optimizer::{LogicalOptimizer, LogicalRule};
pub use plan::{
    map_array_contains, map_array_contains_ref, map_array_element, map_array_element_ref,
    map_get_field, map_get_field_ref, null_extend, scan_name, simple_column_projection_indices,
    try_map_array_contains, try_map_array_contains_ref, try_map_array_element,
    try_map_array_element_ref, try_map_get_field, try_map_get_field_ref, DynamicFilterConsumer,
    DynamicFilterProducer, JoinCondition, LogicalPlan, MergeActions, NewView, PlanExpr,
    PlannedWrite, RowChange, SortExpr, SrfKind, WindowFunctionDef,
};
pub use planner::{
    default_max_recursion_depth, parse_max_recursion_depth, ConstantEvaluator, QueryPlanner,
    APPROX_DISTINCT_MAX_ERROR, APPROX_DISTINCT_MIN_ERROR,
};
pub use properties::ActualProperties;
pub use selectivity::{selectivity, ColumnStatsLookup, EmptyLookup};
pub use write_stages::write_in_stages;
