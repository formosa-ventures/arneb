//! Cardinality propagation cost model.
//!
//! Defines `Cost = f64` representing expected output row count, and
//! `estimated_cardinality(plan, stats)` walking a `LogicalPlan` to compute
//! that cost. The model is the basis for the cost-based join reorderer.
//!
//! Conservative semantics: every estimate is clamped to `[1.0, f64::MAX]`,
//! never panics, never returns NaN or negative.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{ColumnStatistics, TableStatistics};
use arneb_common::types::{ScalarValue, TableReference};
use arneb_sql_parser::ast;

use crate::plan::{JoinCondition, LogicalPlan, PlanExpr, SrfKind};
use crate::selectivity::{self, ColumnStatsLookup};

/// Cost of a logical plan node. Currently expected output row count.
pub type Cost = f64;

/// Default row count used when a `TableScan`'s underlying provider returns
/// no statistics. Picked to be small enough that the reorderer prefers
/// known-larger tables on the probe side, but large enough not to dwarf
/// real stats.
pub const DEFAULT_TABLE_SIZE: u64 = 10_000;

/// Assumed elements of an array or map that is not a literal.
const DEFAULT_ARRAY_LENGTH: Cost = 10.0;

/// The rows a set-returning function makes of one row.
fn array_length(kind: SrfKind, array: &PlanExpr) -> Cost {
    match (kind, array) {
        (SrfKind::Ordinality, _) => 0.0,
        (_, PlanExpr::Cast { expr, .. }) => array_length(kind, expr),
        (_, PlanExpr::Array { elements, .. }) => elements.len() as Cost,
        (
            _,
            PlanExpr::Literal {
                value: ScalarValue::List { values, .. },
                ..
            },
        ) => values.len() as Cost,
        _ => DEFAULT_ARRAY_LENGTH,
    }
}

/// Per-query snapshot of statistics for every `TableScan`-referenced table.
///
/// Populated once at the start of planning (after the `LogicalPlan` is
/// built, before the analyzer runs) by walking every `TableScan` and
/// invoking `TableProvider::statistics()`. Threaded through
/// `AnalyzerContext` so cost-using passes (notably `JoinReorder`) can read
/// stats without re-hitting the catalog.
///
/// The snapshot also carries the parallelism the cost model assumes
/// ([`Self::parallelism`]). It is part of the planning input, not read from
/// the planning host, so the same query with the same statistics gets the
/// same join order on any coordinator (#442).
#[derive(Debug, Clone)]
pub struct CatalogStats {
    tables: HashMap<TableReference, Arc<TableStatistics>>,
    parallelism: u64,
    distributed: bool,
    dynamic_filters: bool,
}

impl Default for CatalogStats {
    fn default() -> Self {
        Self {
            tables: HashMap::new(),
            parallelism: DEFAULT_PLANNING_PARALLELISM,
            distributed: false,
            dynamic_filters: false,
        }
    }
}

impl CatalogStats {
    /// Creates an empty snapshot. Useful as a fallback when no statistics
    /// are available; the cost model degrades to defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the parallelism the cost model assumes. `0` is read as `1`.
    pub fn with_parallelism(mut self, parallelism: u64) -> Self {
        self.parallelism = parallelism.max(1);
        self
    }

    /// The number of partitions the cost model assumes a scan, and the
    /// left-deep join chain above it, runs on. Defaults to
    /// [`DEFAULT_PLANNING_PARALLELISM`].
    pub fn parallelism(&self) -> u64 {
        self.parallelism
    }

    pub(crate) fn with_distributed_execution(mut self, distributed: bool) -> Self {
        self.distributed = distributed;
        self
    }

    /// Whether the cost model expects the query to run on workers.
    pub fn is_distributed(&self) -> bool {
        self.distributed
    }

    pub(crate) fn with_dynamic_filters(mut self, enabled: bool) -> Self {
        self.dynamic_filters = enabled;
        self
    }

    /// Whether a join's dynamic filter reaches the scans it is tagged on,
    /// also scans below another operator (a `PartialAggregate`): the query
    /// runs on workers with distributed dynamic filtering on
    /// (`ARNEB_DISTRIBUTED_DF`, read on the coordinator). Standalone and
    /// with the flag off, only a scan directly in the join's probe input
    /// gets the join's keys.
    pub fn dynamic_filters_reach_scans(&self) -> bool {
        self.distributed && self.dynamic_filters
    }

    /// Returns the statistics for `reference`, or `None`.
    pub fn get(&self, reference: &TableReference) -> Option<&TableStatistics> {
        self.tables.get(reference).map(|arc| arc.as_ref())
    }

    /// Inserts statistics for `reference`. Replaces any existing entry.
    pub fn insert(&mut self, reference: TableReference, stats: TableStatistics) {
        self.tables.insert(reference, Arc::new(stats));
    }

    /// Returns the number of tables with statistics in this snapshot.
    pub fn len(&self) -> usize {
        self.tables.len()
    }

    /// Returns whether the snapshot is empty.
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }
}

/// Resolver bridging the cost model's `(input, stats)` view into the
/// `ColumnStatsLookup` shape expected by `selectivity::selectivity`.
///
/// Bound positions disambiguate columns across join inputs.
struct PlanLookup<'a> {
    input: &'a LogicalPlan,
    stats: &'a CatalogStats,
}

impl ColumnStatsLookup for PlanLookup<'_> {
    fn lookup(&self, column: &str) -> Option<ColumnStatistics> {
        self.column_stats(column, None)
    }

    fn lookup_at(&self, column: &str, index: usize) -> Option<ColumnStatistics> {
        self.column_stats(column, Some(index))
    }
}

impl PlanLookup<'_> {
    fn column_stats(&self, column: &str, index: Option<usize>) -> Option<ColumnStatistics> {
        walk_scans(
            self.input,
            index,
            false,
            &mut |table_ref, scan_column, _, null_extended| {
                let name = scan_column.unwrap_or(column);
                let mut column_stats = self.stats.get(table_ref)?.columns.get(name)?.clone();
                if null_extended {
                    // Unmatched rows introduce NULLs absent from the base statistics.
                    column_stats.null_fraction = column_stats
                        .null_fraction
                        .map(|fraction| fraction.max(selectivity::DEFAULT_NULL_SELECTIVITY));
                }
                Some(column_stats)
            },
        )
    }
}

struct JoinLookup<'a> {
    left: &'a LogicalPlan,
    right: &'a LogicalPlan,
    stats: &'a CatalogStats,
}

impl ColumnStatsLookup for JoinLookup<'_> {
    fn lookup(&self, column: &str) -> Option<ColumnStatistics> {
        PlanLookup {
            input: self.left,
            stats: self.stats,
        }
        .lookup(column)
        .or_else(|| {
            PlanLookup {
                input: self.right,
                stats: self.stats,
            }
            .lookup(column)
        })
    }

    /// A join condition is bound to the left columns followed by the right.
    fn lookup_at(&self, column: &str, index: usize) -> Option<ColumnStatistics> {
        let (input, index) = join_side(self.left, self.right, index);
        PlanLookup {
            input,
            stats: self.stats,
        }
        .lookup_at(column, index)
    }
}

/// The join input that `index` (over the left columns, then the right)
/// belongs to, and the position within it.
fn join_side<'a>(
    left: &'a LogicalPlan,
    right: &'a LogicalPlan,
    index: usize,
) -> (&'a LogicalPlan, usize) {
    let width = left.width();
    if index < width {
        (left, index)
    } else {
        (right, index - width)
    }
}

/// Estimates the output cardinality of `plan` in rows.
///
/// Always returns a finite, non-negative `f64`. The result is clamped to
/// `[1.0, f64::MAX]` so downstream consumers (notably the inner-join NDV
/// formula `left*right / max(ndv_l, ndv_r)`) cannot divide by zero.
pub fn estimated_cardinality(plan: &LogicalPlan, stats: &CatalogStats) -> Cost {
    let raw = match plan {
        LogicalPlan::TableScan { table, .. } => stats
            .get(table)
            .and_then(|s| s.row_count)
            .unwrap_or(DEFAULT_TABLE_SIZE) as f64,

        LogicalPlan::Filter { .. } => {
            let mut input = plan;
            let mut predicates = Vec::new();
            while let LogicalPlan::Filter {
                input: child,
                predicate,
            } = input
            {
                predicates.push(predicate);
                input = child;
            }
            let lookup = PlanLookup { input, stats };
            estimated_cardinality(input, stats)
                * selectivity::filter_selectivity(&predicates, &lookup)
        }

        LogicalPlan::Projection { input, .. } => estimated_cardinality(input, stats),

        LogicalPlan::Sort { input, .. } => estimated_cardinality(input, stats),

        LogicalPlan::Limit { input, limit, .. } => {
            let child = estimated_cardinality(input, stats);
            match limit {
                Some(n) => child.min(*n as f64),
                None => child,
            }
        }

        LogicalPlan::Explain { input, .. } => estimated_cardinality(input, stats),

        LogicalPlan::Distinct { input } => {
            // Without per-column NDV walk, the safest conservative is
            // "distinct does not increase rows". Tightened in 2.3 when
            // selectivity hooks in.
            estimated_cardinality(input, stats)
        }

        LogicalPlan::Aggregate {
            input,
            group_by,
            schema,
            ..
        }
        | LogicalPlan::RollupAggregate {
            input,
            group_by,
            schema,
            ..
        }
        | LogicalPlan::PartialAggregate {
            input,
            group_by,
            schema,
            ..
        }
        | LogicalPlan::FinalAggregate {
            input,
            group_by,
            schema,
            ..
        } => {
            let child = estimated_cardinality(input, stats);
            if group_by.is_empty() {
                // Global aggregate collapses to one row.
                1.0
            } else {
                let ndv_product = group_by_ndv_product(group_by, input, stats, schema);
                child.min(ndv_product)
            }
        }

        LogicalPlan::Window { input, .. } => estimated_cardinality(input, stats),

        LogicalPlan::ProjectSet { input, srfs, .. } => {
            estimated_cardinality(input, stats)
                * srfs
                    .iter()
                    .map(|(kind, array)| array_length(*kind, array))
                    .fold(1.0, f64::max)
        }

        LogicalPlan::AssignUniqueId { input, .. } => estimated_cardinality(input, stats),

        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => return estimate_join(left, right, *join_type, condition, stats),

        LogicalPlan::SemiJoin { left, .. } | LogicalPlan::AntiJoin { left, .. } => {
            // Semi/anti: at most |left|; conservatively use 50% selectivity
            // when stats are not informative.
            estimated_cardinality(left, stats) * 0.5
        }

        LogicalPlan::UnionAll { inputs } => inputs
            .iter()
            .map(|p| estimated_cardinality(p, stats))
            .sum::<f64>(),

        LogicalPlan::Intersect { left, right } => {
            let l = estimated_cardinality(left, stats);
            let r = estimated_cardinality(right, stats);
            l.min(r)
        }

        LogicalPlan::Except { left, .. } => estimated_cardinality(left, stats),

        LogicalPlan::ScalarSubquery { subplan } => {
            // The subquery produces at most one row by definition.
            estimated_cardinality(subplan, stats).min(1.0)
        }

        LogicalPlan::ExchangeNode { .. } => DEFAULT_TABLE_SIZE as f64,

        // DDL/DML: no rows materialized to the planner cost model. Return
        // 1.0 so downstream consumers don't divide by zero.
        LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::CreateTableAsSelect { .. }
        | LogicalPlan::InsertInto { .. }
        | LogicalPlan::DeleteFrom { .. }
        | LogicalPlan::CreateView { .. }
        | LogicalPlan::DropView { .. } => 1.0,

        // Synthetic single-row source (`SELECT 1`, `SELECT 1 + 1`).
        LogicalPlan::OneRow => 1.0,
        LogicalPlan::EmptyRelation { .. } => 0.0,
    };
    clamp(raw)
}

// ---------------------------------------------------------------------------
// A2.2 broadcast-eligibility size estimate (2026-05-28)
// ---------------------------------------------------------------------------

/// Estimate the average row width in bytes for an Arneb logical schema.
///
/// Per-column estimates use Arrow's fixed widths where known and a
/// conservative ~16 bytes for variable-length types (Utf8 / Binary /
/// LargeUtf8) — this matches Trino's `VariableWidthBlock` heuristic for
/// VARCHAR build-side estimation. Used by `estimated_bytes` for
/// broadcast-join eligibility decisions; not a memory accounting tool.
pub fn estimate_row_width_bytes(schema: &[arneb_common::types::ColumnInfo]) -> usize {
    use arneb_common::types::DataType;
    schema
        .iter()
        .map(|col| match &col.data_type {
            DataType::Null => 0,
            DataType::Boolean | DataType::Int8 => 1,
            DataType::Int16 => 2,
            DataType::Int32 | DataType::Date32 | DataType::Float32 => 4,
            DataType::Int64 | DataType::Float64 | DataType::Timestamp { .. } => 8,
            DataType::Decimal64 { .. } => 8,
            DataType::Decimal128 { .. } => 16,
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Char(_)
            | DataType::Json
            | DataType::Binary => 16,
            DataType::List(_) | DataType::Map(_, _) | DataType::Struct(_) => 32,
            // `DataType` is `#[non_exhaustive]`; conservative default for
            // future variants. The fragmenter falls back to "not broadcastable"
            // when bytes overflow, so over-estimating is safe.
            _ => 32,
        })
        .sum()
}

/// Estimate the total in-memory size of `plan`'s output in bytes
/// (`estimated_cardinality(plan, stats) × estimate_row_width_bytes(schema)`).
///
/// Used by the fragmenter to gate broadcast-join eligibility against the
/// `ExecutionContext.broadcast_max_build_bytes` threshold. Saturates at
/// `usize::MAX` rather than panicking on overflow; returns 0 when the
/// plan's schema is empty (no columns => can't broadcast meaningful data).
pub fn estimated_bytes(plan: &LogicalPlan, stats: &CatalogStats) -> usize {
    let rows = estimated_cardinality(plan, stats);
    let width = estimate_row_width_bytes(&plan.schema());
    if width == 0 {
        return 0;
    }
    let bytes = (rows * width as f64).max(0.0);
    if bytes >= usize::MAX as f64 {
        usize::MAX
    } else {
        bytes as usize
    }
}

// ---------------------------------------------------------------------------
// Partition-aware Selinger cost
// ---------------------------------------------------------------------------

/// Default rowgroup-aligned target bytes per Parquet partition. Used to
/// infer parallelism from `TableStatistics::size_bytes` when the
/// connector hasn't published an explicit partition count.
///
/// Tuned at 32MB to match the median Parquet file size produced by our
/// docker compose TPC-H seed (files range 4–55 MiB); a higher threshold
/// (e.g. 128MB) collapses tables like SF1 lineitem (149MB across 4
/// files) to a single-partition estimate, defeating Selinger DP's
/// reorder decisions for two-table queries (Q14/Q19).
const BYTES_PER_PARTITION: u64 = 32 * 1024 * 1024;

/// The parallelism the cost model assumes when the planner is not told the
/// cluster's ([`CatalogStats::with_parallelism`]). A fixed value rather than
/// the planning host's CPU count: execution parallelism comes from the
/// workers, and reading the coordinator's cores made the join order depend
/// on the machine that planned the query (#442).
///
/// `2` is what the SF30 benchmark coordinator (2-CPU container) has always
/// planned with, so the join orders every remote benchmark run measured stay
/// as they were; hosts with more cores now plan those same orders.
pub const DEFAULT_PLANNING_PARALLELISM: u64 = 2;

/// Estimate the number of parallel partitions a `TableStatistics` will
/// produce at execution time. Approximated as `size_bytes /
/// BYTES_PER_PARTITION`, clamped to `[1, max_partitions]` (normally
/// [`CatalogStats::parallelism`]). Returns `1` when `size_bytes` is unknown.
pub fn estimate_partitions_for_stats(s: &TableStatistics, max_partitions: u64) -> u64 {
    let bytes = s.size_bytes.unwrap_or(0);
    if bytes == 0 {
        return 1;
    }
    (bytes / BYTES_PER_PARTITION)
        .max(1)
        .min(max_partitions.max(1))
}

/// Walks down the *left spine* of `plan` (Joins always recurse into
/// `left`, sub-plan wrappers recurse into `input`) to find the
/// outermost `TableScan` and return its estimated partition count.
/// Drives the parallelism factor used by [`selinger_cost`] — the entire
/// left-deep tree shares its leftmost leaf's partition count, mirroring
/// `HashJoinExec::output_partitioning` (Step 3.6).
pub fn leftmost_leaf_partitions(plan: &LogicalPlan, stats: &CatalogStats) -> u64 {
    match plan {
        LogicalPlan::Join { left, .. } => leftmost_leaf_partitions(left, stats),
        LogicalPlan::TableScan { table, .. } => stats
            .get(table)
            .map(|s| estimate_partitions_for_stats(s, stats.parallelism()))
            .unwrap_or(1),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Projection { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input } => leftmost_leaf_partitions(input, stats),
        _ => 1,
    }
}

/// Partition-aware cost function for the Selinger DP. Returns a
/// wall-clock-proxy cost that accounts for executor parallelism:
///
/// - **Probe / output cost** of every join in the left spine is divided
///   by the uniform partition factor — these stages parallelise per the
///   v1 probe-side parallel hash join (Step 3.6).
/// - **Build cost** at every level is the right-subtree cardinality
///   *without* parallelism division — `HashJoinExec` collects and
///   builds the right side sequentially (single `OnceCell`).
/// - **Leaf scan cost** is paralleled by the uniform factor.
///
/// Step SP (per-file row-range splits) means every Hive table exposes
/// `~target_partitions` partitions at execution time regardless of
/// file/byte size, so the DP no longer needs to use the leftmost-leaf
/// partition count as a tie-breaker. Using a uniform factor lets the
/// build_cost term differentiate orderings cleanly — the DP picks the
/// order with the smallest sum of right-subtree cardinalities, which
/// matches our v1 hash-join's actual wall-clock bottleneck. Without
/// this fix, Selinger picked Q12's lineitem-LEFT/orders-RIGHT (build
/// 1.5M) over orders-LEFT/lineitem-RIGHT (build 245K) because orders'
/// 50MB size mapped to a 1-partition estimate that inflated cost
/// division for orderings with orders on the outer.
///
/// The uniform factor is [`CatalogStats::parallelism`], never the planning
/// host's CPU count (#442).
pub fn selinger_cost(plan: &LogicalPlan, stats: &CatalogStats) -> Cost {
    let outermost = stats.parallelism().max(1) as f64;
    selinger_cost_inner(plan, stats, outermost).0
}

/// Enables selective-dimension candidate selection and the scoring
/// adjustment for qualifying joins. Default on.
pub fn selective_dim_first_enabled() -> bool {
    #[cfg(test)]
    if let Some(enabled) = crate::analyzer::join_reorder::test_selective_dim_first_override() {
        return enabled;
    }

    // Read per call, not cached: the suite flips this variable between tests
    // and each call must observe the current value.
    std::env::var("ARNEB_SELECTIVE_DIM_FIRST")
        .map(|v| v != "0" && !v.is_empty())
        .unwrap_or(true)
}

pub(crate) const SELECTIVE_DIM_TINY_FILTER_ROWS: Cost = 10.0;
pub(crate) const SELECTIVE_DIM_CHAIN_SMALL_ROWS: Cost = 50_000.0;

/// The cost of `plan` and its [`estimated_cardinality`]. A join estimates its
/// size from the sizes of its inputs, so a chain is estimated once and not
/// again at each of its joins.
fn selinger_cost_inner(plan: &LogicalPlan, stats: &CatalogStats, p: f64) -> (Cost, Cost) {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => {
            let (left_cost, left_card) = selinger_cost_inner(left, stats, p);
            let build_cost = estimated_cardinality(right, stats);
            let output_card = estimate_join_with_cardinalities(
                left,
                right,
                *join_type,
                condition,
                stats,
                (left_card, build_cost),
            );
            let output_cost = output_card / p;
            if selective_dim_first_enabled() && matches!(condition, JoinCondition::On(_)) {
                let reduction = if output_card > 0.0 {
                    build_cost / output_card
                } else {
                    f64::INFINITY
                };
                if reduction >= 10.0
                    && left_card <= 100_000.0
                    && (10_000_000.0..=100_000_000.0).contains(&build_cost)
                    && min_filtered_leaf_cardinality(left, stats) <= SELECTIVE_DIM_TINY_FILTER_ROWS
                {
                    return (left_cost + output_card, output_card);
                }
            }
            (left_cost + build_cost + output_cost, output_card)
        }
        _ => {
            let card = estimated_cardinality(plan, stats);
            (card / p, card)
        }
    }
}

fn min_filtered_leaf_cardinality(plan: &LogicalPlan, stats: &CatalogStats) -> Cost {
    match plan {
        LogicalPlan::Join { left, right, .. } => min_filtered_leaf_cardinality(left, stats)
            .min(min_filtered_leaf_cardinality(right, stats)),
        LogicalPlan::Filter { .. } | LogicalPlan::TableScan { .. } => {
            estimated_cardinality(plan, stats)
        }
        LogicalPlan::Projection { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::RollupAggregate { input, .. }
        | LogicalPlan::PartialAggregate { input, .. }
        | LogicalPlan::FinalAggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::AssignUniqueId { input, .. } => min_filtered_leaf_cardinality(input, stats),
        _ => estimated_cardinality(plan, stats),
    }
}

/// Estimates the output cardinality of a join.
fn estimate_join(
    left: &LogicalPlan,
    right: &LogicalPlan,
    join_type: ast::JoinType,
    condition: &JoinCondition,
    stats: &CatalogStats,
) -> Cost {
    estimate_join_with_cardinalities(
        left,
        right,
        join_type,
        condition,
        stats,
        (
            estimated_cardinality(left, stats),
            estimated_cardinality(right, stats),
        ),
    )
}

/// Estimate a join from its input cardinalities.
pub(crate) fn estimate_join_with_cardinalities(
    left: &LogicalPlan,
    right: &LogicalPlan,
    join_type: ast::JoinType,
    condition: &JoinCondition,
    stats: &CatalogStats,
    (left_card, right_card): (Cost, Cost),
) -> Cost {
    let inner_estimate = match condition {
        // Cross join has no condition — product is exact.
        JoinCondition::None => left_card * right_card,
        // Use NDV only for equi-join atoms. Estimate the remaining ON
        // predicates with the same selectivity model as a Filter.
        JoinCondition::On(expr) => {
            let mut equi = Vec::new();
            let mut residual = Vec::new();
            collect_join_atoms(expr, &mut equi, &mut residual);
            let ndv = equi
                .iter()
                .map(|atom| best_effort_join_ndv(atom, left, right, stats))
                .fold(1.0_f64, f64::max);
            let lookup = JoinLookup { left, right, stats };
            let selectivity = residual
                .iter()
                .map(|atom| selectivity::selectivity(atom, &lookup))
                .product::<f64>();
            let est = (left_card * right_card) / ndv * selectivity;
            if std::env::var("ARNEB_TRACE_FRAGMENTS")
                .map(|v| v != "0" && !v.is_empty())
                .unwrap_or(false)
            {
                let mut owners = Vec::new();
                visit_columns(expr, &mut |name, index| {
                    let (input, index) = join_side(left, right, index);
                    owners.push(match key_owner_unfiltered_card(name, index, input, stats) {
                        Some(v) => format!("{name}={v:.0}"),
                        None => format!("{name}=none"),
                    });
                });
                eprintln!(
                    "[CARDTRACE] est={est:.0} left_card={left_card:.0} right_card={right_card:.0} \
ndv={ndv:.0} keys=[{}]",
                    owners.join(", ")
                );
            }
            est
        }
    };

    clamp(match join_type {
        ast::JoinType::Inner => inner_estimate,
        ast::JoinType::Left => left_card.max(inner_estimate),
        ast::JoinType::Right => right_card.max(inner_estimate),
        ast::JoinType::Full => left_card + right_card + inner_estimate,
        ast::JoinType::Cross => left_card * right_card,
    })
}

fn collect_join_atoms<'a>(
    expr: &'a PlanExpr,
    equi: &mut Vec<&'a PlanExpr>,
    residual: &mut Vec<&'a PlanExpr>,
) {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: ast::BinaryOp::And,
            right,
            ..
        } => {
            collect_join_atoms(left, equi, residual);
            collect_join_atoms(right, equi, residual);
        }
        PlanExpr::BinaryOp {
            left,
            op: ast::BinaryOp::Eq,
            right,
            ..
        } if matches!(**left, PlanExpr::Column { .. })
            && matches!(**right, PlanExpr::Column { .. }) =>
        {
            equi.push(expr)
        }
        _ => residual.push(expr),
    }
}

/// Best-effort NDV estimate for an equi-join key referenced by an `ON`
/// expression. Walks the `PlanExpr` tree for column references and looks
/// up their `ColumnStatistics::ndv` in either side's stats. Returns
/// `DEFAULT_TABLE_SIZE as f64` when nothing is known (yields the input
/// row count as a conservative NDV, which means `inner_estimate` collapses
/// to `min(L, R)`).
fn best_effort_join_ndv(
    expr: &PlanExpr,
    left: &LogicalPlan,
    right: &LogicalPlan,
    stats: &CatalogStats,
) -> f64 {
    let mut best: f64 = 1.0;
    visit_columns(expr, &mut |name, index| {
        let (input, index) = join_side(left, right, index);
        if let Some(ndv) = lookup_column_ndv(name, Some(index), input, stats) {
            best = best.max(ndv as f64);
        }
    });
    if best > 1.0 {
        return best;
    }
    // No column NDV resolved (common with HMS-managed tables that lack
    // column statistics). Fall back to the **unfiltered scan cardinality
    // of the table that OWNS each join-key column**, taking the min across
    // the key columns as the equi-key distinct-count proxy.
    //
    // Why per-key-owner: an equi-key's distinct-count is bounded by its
    // underlying (PK) table. For `lineitem ⋈ filtered_part` on partkey
    // that is `part` (200k) — preserving the filter's selectivity through
    // the join `(6M filtered_L * 20k filtered_R) / 200k = ~600k`.
    //
    // The earlier `unfiltered_scan_card(left).min(right)` proxy took the
    // min over EVERY base scan in the subtree. That is correct for a
    // 2-table join, but BREAKS on a 3+ table chain: once a small selective
    // dimension (TPC-H Q08 `part`, 13k) is already in the intermediate, it
    // caps EVERY later join key's NDV at part's size, inflating downstream
    // join estimates (q08 `lineitem⋈part⋈orders`: orderkey wrongly capped
    // at 2M -> output (6M*3.75M)/2M = 11.25M instead of ~1.5M) and pushing
    // the selective dimension LATE in the join order. Resolving each key by
    // its owning table keeps the 2-table answer identical while fixing the
    // chain case. Falls back to the old subtree-min when no key column
    // resolves to a scan (e.g. a key over a computed column).
    let mut owner_cards: Vec<f64> = Vec::new();
    visit_columns(expr, &mut |name, index| {
        let (input, index) = join_side(left, right, index);
        if let Some(c) = key_owner_unfiltered_card(name, index, input, stats) {
            owner_cards.push(c);
        }
    });
    if let Some(min_owner) = owner_cards.into_iter().reduce(f64::min) {
        return min_owner.max(1.0);
    }
    let l_unfiltered = unfiltered_scan_card(left, stats);
    let r_unfiltered = unfiltered_scan_card(right, stats);
    l_unfiltered.min(r_unfiltered).max(1.0)
}

/// Unfiltered row count of the scan supplying a bound key column.
fn key_owner_unfiltered_card(
    name: &str,
    index: usize,
    plan: &LogicalPlan,
    stats: &CatalogStats,
) -> Option<f64> {
    walk_scans(plan, Some(index), false, &mut |table, column, schema, _| {
        (column.is_some() || schema.iter().any(|c| c.name == name)).then(|| {
            stats
                .get(table)
                .and_then(|s| s.row_count)
                .unwrap_or(DEFAULT_TABLE_SIZE) as f64
        })
    })
}

/// Walk past `Filter` / `Projection` / `Sort` / `Limit` / `Distinct`
/// / `Explain` / `Aggregate` wrappers to the underlying `TableScan`'s
/// declared `row_count`. For composite plans (Join / Union / etc.)
/// returns the same value as the regular `estimated_cardinality`.
///
/// Used by [`best_effort_join_ndv`] to compute a join key's expected
/// distinct-count from the scan's row count when column-level NDV stats
/// are unavailable. The recursive `min` of two child scans on a `Join`
/// matches the intuition that an equi-key on a chain of joins is
/// distinct-count-bounded by whichever underlying table is smallest.
fn unfiltered_scan_card(plan: &LogicalPlan, stats: &CatalogStats) -> f64 {
    match plan {
        LogicalPlan::TableScan { table, .. } => stats
            .get(table)
            .and_then(|s| s.row_count)
            .unwrap_or(DEFAULT_TABLE_SIZE) as f64,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Projection { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::RollupAggregate { input, .. }
        | LogicalPlan::PartialAggregate { input, .. }
        | LogicalPlan::FinalAggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::AssignUniqueId { input, .. } => unfiltered_scan_card(input, stats),
        LogicalPlan::Join { left, right, .. }
        | LogicalPlan::SemiJoin { left, right, .. }
        | LogicalPlan::AntiJoin { left, right, .. }
        | LogicalPlan::Intersect { left, right }
        | LogicalPlan::Except { left, right } => {
            unfiltered_scan_card(left, stats).min(unfiltered_scan_card(right, stats))
        }
        _ => estimated_cardinality(plan, stats),
    }
}

/// Total rows of every base table `plan` scans, before any filter: a proxy
/// for how long the subtree takes to drain, since each of those rows is
/// read whatever the filters keep.
pub fn total_scanned_rows(plan: &LogicalPlan, stats: &CatalogStats) -> f64 {
    match plan {
        LogicalPlan::TableScan { table, .. } => stats
            .get(table)
            .and_then(|s| s.row_count)
            .unwrap_or(DEFAULT_TABLE_SIZE) as f64,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Projection { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::RollupAggregate { input, .. }
        | LogicalPlan::PartialAggregate { input, .. }
        | LogicalPlan::FinalAggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::AssignUniqueId { input, .. } => total_scanned_rows(input, stats),
        LogicalPlan::Join { left, right, .. }
        | LogicalPlan::SemiJoin { left, right, .. }
        | LogicalPlan::AntiJoin { left, right, .. }
        | LogicalPlan::Intersect { left, right }
        | LogicalPlan::Except { left, right } => {
            total_scanned_rows(left, stats) + total_scanned_rows(right, stats)
        }
        LogicalPlan::UnionAll { inputs } => {
            inputs.iter().map(|i| total_scanned_rows(i, stats)).sum()
        }
        LogicalPlan::ScalarSubquery { subplan } => total_scanned_rows(subplan, stats),
        _ => 0.0,
    }
}

fn lookup_column_ndv(
    name: &str,
    index: Option<usize>,
    plan: &LogicalPlan,
    stats: &CatalogStats,
) -> Option<u64> {
    walk_scans(plan, index, false, &mut |scan_table, scan_column, _, _| {
        stats
            .get(scan_table)
            .and_then(|t| t.columns.get(scan_column.unwrap_or(name)))
            .and_then(|c| c.ndv)
    })
}

fn walk_scans<T, F>(
    plan: &LogicalPlan,
    index: Option<usize>,
    null_extended: bool,
    callback: &mut F,
) -> Option<T>
where
    F: FnMut(&TableReference, Option<&str>, &[arneb_common::types::ColumnInfo], bool) -> Option<T>,
{
    match plan {
        LogicalPlan::TableScan { table, schema, .. } => {
            // A bound position names the scan column, whatever alias the
            // predicate carries.
            let column = index.and_then(|i| schema.get(i)).map(|c| c.name.as_str());
            callback(table, column, schema, null_extended)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::Distinct { input } => walk_scans(input, index, null_extended, callback),
        // Both append columns after their input's: a position past the
        // input is a window result or the unique id, which no table column
        // supplies, so it stops here (falls to `None` below) rather than
        // borrowing statistics by name.
        LogicalPlan::Window { input, .. } | LogicalPlan::AssignUniqueId { input, .. }
            if index.is_none_or(|i| i < input.schema().len()) =>
        {
            walk_scans(input, index, null_extended, callback)
        }
        LogicalPlan::Projection { input, exprs, .. } => {
            let source = index.and_then(|i| match exprs.get(i)? {
                PlanExpr::Column { index, .. } => Some(*index),
                _ => None,
            });
            walk_scans(input, source, null_extended, callback)
        }
        LogicalPlan::Aggregate {
            input, group_by, ..
        }
        | LogicalPlan::PartialAggregate {
            input, group_by, ..
        }
        | LogicalPlan::FinalAggregate {
            input, group_by, ..
        }
        | LogicalPlan::RollupAggregate {
            input, group_by, ..
        } => {
            // Aggregate results have no source column. Computed grouping
            // keys can still use the name fallback.
            if index.is_some_and(|i| i >= group_by.len()) {
                return None;
            }
            let extended = null_extended || matches!(plan, LogicalPlan::RollupAggregate { .. });
            walk_scans(input, key_source(group_by, index), extended, callback)
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            use ast::JoinType::{Full, Left, Right};
            let left_extended = null_extended || matches!(join_type, Right | Full);
            let right_extended = null_extended || matches!(join_type, Left | Full);
            if let Some(i) = index {
                let width = left.width();
                if i >= width {
                    return walk_scans(right, Some(i - width), right_extended, callback);
                }
                return walk_scans(left, Some(i), left_extended, callback);
            }
            walk_scans(left, None, left_extended, callback)
                .or_else(|| walk_scans(right, None, right_extended, callback))
        }
        LogicalPlan::SemiJoin { left, .. } | LogicalPlan::AntiJoin { left, .. }
            if index.is_some() =>
        {
            walk_scans(left, index, null_extended, callback)
        }
        LogicalPlan::SemiJoin { left, right, .. }
        | LogicalPlan::AntiJoin { left, right, .. }
        | LogicalPlan::Intersect { left, right }
        | LogicalPlan::Except { left, right } => walk_scans(left, index, null_extended, callback)
            .or_else(|| walk_scans(right, index, null_extended, callback)),
        LogicalPlan::UnionAll { inputs } => {
            for input in inputs {
                if let Some(v) = walk_scans(input, index, null_extended, callback) {
                    return Some(v);
                }
            }
            None
        }
        LogicalPlan::ScalarSubquery { subplan } => {
            walk_scans(subplan, index, null_extended, callback)
        }
        _ => None,
    }
}

/// The input position of the grouping key at output position `index`, when
/// that key is a plain column.
fn key_source(group_by: &[PlanExpr], index: Option<usize>) -> Option<usize> {
    match group_by.get(index?)? {
        PlanExpr::Column { index, .. } => Some(*index),
        _ => None,
    }
}

/// Calls `callback` with the name and index of every column `expr` reads.
pub fn visit_columns<F>(expr: &PlanExpr, callback: &mut F)
where
    F: FnMut(&str, usize),
{
    arneb_common::stack::with_room(|| visit_node_columns(expr, callback))
}

fn visit_node_columns<F>(expr: &PlanExpr, callback: &mut F)
where
    F: FnMut(&str, usize),
{
    match expr {
        PlanExpr::Column { name, index, .. } => callback(name, *index),
        PlanExpr::BinaryOp { left, right, .. } => {
            visit_columns(left, callback);
            visit_columns(right, callback);
        }
        PlanExpr::UnaryOp { expr, .. }
        | PlanExpr::IsNull { expr, .. }
        | PlanExpr::IsNotNull { expr, .. }
        | PlanExpr::Cast { expr, .. } => visit_columns(expr, callback),
        PlanExpr::Between {
            expr, low, high, ..
        } => {
            visit_columns(expr, callback);
            visit_columns(low, callback);
            visit_columns(high, callback);
        }
        PlanExpr::InList { expr, list, .. } => {
            visit_columns(expr, callback);
            for item in list {
                visit_columns(item, callback);
            }
        }
        PlanExpr::Array { elements, .. } => {
            for item in elements {
                visit_columns(item, callback);
            }
        }
        PlanExpr::ArrayContains { expr, array, .. } => {
            visit_columns(expr, callback);
            visit_columns(array, callback);
        }
        PlanExpr::ArrayElement(pair) => {
            visit_columns(&pair.0, callback);
            visit_columns(&pair.1, callback);
        }
        PlanExpr::GetField(pair) => visit_columns(&pair.0, callback),
        PlanExpr::Function { args, order_by, .. } => {
            for a in args {
                visit_columns(a, callback);
            }
            for s in order_by.iter().flat_map(|v| v.iter()) {
                visit_columns(&s.expr, callback);
            }
        }
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                visit_columns(op, callback);
            }
            for (w, t) in when_clauses {
                visit_columns(w, callback);
                visit_columns(t, callback);
            }
            if let Some(e) = else_result {
                visit_columns(e, callback);
            }
        }
        // Literals, parameters, wildcards, and scalar subqueries don't
        // contribute column NDV information.
        _ => {}
    }
}

fn group_by_ndv_product(
    group_by: &[PlanExpr],
    input: &LogicalPlan,
    stats: &CatalogStats,
    _schema: &[arneb_common::types::ColumnInfo],
) -> f64 {
    let mut product = 1.0_f64;
    for expr in group_by {
        let mut col_ndv: Option<u64> = None;
        visit_columns(expr, &mut |name, index| {
            if col_ndv.is_some() {
                return;
            }
            col_ndv = lookup_column_ndv(name, Some(index), input, stats);
        });
        let ndv = col_ndv.map(|v| v as f64).unwrap_or_else(|| {
            // No column NDV stat (e.g. HMS never supplies column
            // statistics). Bound the group-by key's distinct-count by the
            // row count of the table that OWNS it — the same technique
            // `best_effort_join_ndv` uses for equi-join keys when column
            // stats are unavailable. A guessed `sqrt(child)` badly
            // under-estimates a GROUP BY on a high-cardinality key (e.g.
            // TPC-H q02's `GROUP BY ps_partkey` over 1.6M rows): sqrt(1.6M)
            // = 1265 groups when the real answer is ~1.6M, which then
            // propagates into join/broadcast sizing. Falls back to the old
            // sqrt heuristic only when no owning scan can be found (e.g. a
            // computed grouping expression). The caller's `child.min(...)`
            // still caps the final result, so an owner larger than the
            // child (e.g. a filtered/joined-down input) can't inflate it.
            let mut owner: Option<f64> = None;
            visit_columns(expr, &mut |name, index| {
                if owner.is_some() {
                    return;
                }
                owner = key_owner_unfiltered_card(name, index, input, stats);
            });
            owner.unwrap_or_else(|| estimated_cardinality(input, stats).sqrt().max(1.0))
        });
        product = product.saturating_mul_f64(ndv);
    }
    product
}

/// Saturating-multiply for f64 in `[0, f64::MAX]`.
trait SaturatingMulF64 {
    fn saturating_mul_f64(self, other: f64) -> f64;
}
impl SaturatingMulF64 for f64 {
    fn saturating_mul_f64(self, other: f64) -> f64 {
        let prod = self * other;
        if prod.is_finite() {
            prod
        } else {
            f64::MAX
        }
    }
}

/// Returns a borrow of the named column's `ColumnStatistics` from `stats`
/// for the given `table`, or `None`.
pub fn column_stats<'a>(
    stats: &'a CatalogStats,
    table: &TableReference,
    column: &str,
) -> Option<&'a ColumnStatistics> {
    stats.get(table).and_then(|t| t.columns.get(column))
}

fn clamp(value: f64) -> Cost {
    if !value.is_finite() || value < 1.0 {
        1.0
    } else {
        value
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
    use arneb_sql_parser::ast::{BinaryOp as AstBinaryOp, JoinType};

    fn col(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int64,
            nullable: false,
        }
    }

    fn make_scan(table_name: &str, cols: Vec<&str>) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(table_name),
            schema: cols.iter().map(|c| col(c)).collect(),
            alias: None,
            properties: HashMap::new(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn make_stats(row_count: u64) -> TableStatistics {
        TableStatistics {
            row_count: Some(row_count),
            ..TableStatistics::default()
        }
    }

    fn make_stats_with_col(row_count: u64, col_name: &str, ndv: u64) -> TableStatistics {
        let mut columns = HashMap::new();
        columns.insert(
            col_name.to_string(),
            ColumnStatistics {
                ndv: Some(ndv),
                ..ColumnStatistics::default()
            },
        );
        TableStatistics {
            row_count: Some(row_count),
            size_bytes: None,
            columns,
        }
    }

    fn col_expr(idx: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index: idx,
            name: name.to_string(),
            span: None,
        }
    }

    fn lit(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    fn eq(left: PlanExpr, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op: AstBinaryOp::Eq,
            right: Box::new(right),
            span: None,
        }
    }

    #[test]
    fn unnest_multiplies_the_rows_by_the_length_of_the_longest_array() {
        let mut stats = CatalogStats::new();
        stats.insert(TableReference::table("t"), make_stats(100));
        let rows = |srfs: Vec<(SrfKind, PlanExpr)>| {
            let input = make_scan("t", vec!["a"]);
            let mut schema = input.schema();
            schema.extend(srfs.iter().map(|_| col("u")));
            let plan = LogicalPlan::ProjectSet {
                input: Box::new(input),
                srfs,
                schema,
            };
            estimated_cardinality(&plan, &stats)
        };
        let literal = PlanExpr::Array {
            elements: vec![lit(ScalarValue::Int64(1)); 3],
            element_type: DataType::Int64,
            span: None,
        };
        let count = (SrfKind::Ordinality, lit(ScalarValue::Null));
        assert_eq!(rows(vec![(SrfKind::Unnest, literal.clone())]), 300.0);
        assert_eq!(
            rows(vec![
                (SrfKind::UnnestOuter, literal),
                (SrfKind::UnnestOuter, col_expr(0, "a")),
                count
            ]),
            1000.0
        );
    }

    // -- Planning parallelism (#442) --

    #[test]
    fn planning_parallelism_comes_from_the_snapshot_not_the_host() {
        assert_eq!(
            CatalogStats::new().parallelism(),
            DEFAULT_PLANNING_PARALLELISM
        );
        assert_eq!(CatalogStats::new().with_parallelism(0).parallelism(), 1);

        let scan = make_scan("t", vec!["a"]);
        let mut stats = CatalogStats::new();
        stats.insert(TableReference::table("t"), make_stats(1_200));
        assert_eq!(
            selinger_cost(&scan, &stats.clone().with_parallelism(2)),
            600.0
        );
        assert_eq!(selinger_cost(&scan, &stats.with_parallelism(12)), 100.0);

        let big = TableStatistics {
            size_bytes: Some(100 * BYTES_PER_PARTITION),
            ..make_stats(1)
        };
        assert_eq!(estimate_partitions_for_stats(&big, 4), 4);
        assert_eq!(estimate_partitions_for_stats(&big, 1_000), 100);
        assert_eq!(estimate_partitions_for_stats(&make_stats(1), 4), 1);
    }

    // -- TableScan --

    #[test]
    fn tablescan_with_row_count_uses_stats() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("lineitem"), make_stats(6_000_000));
        let plan = make_scan("lineitem", vec!["x"]);
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 6_000_000.0);
    }

    #[test]
    fn tablescan_without_row_count_uses_default() {
        let catalog_stats = CatalogStats::new();
        let plan = make_scan("orders", vec!["x"]);
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, DEFAULT_TABLE_SIZE as f64);
    }

    // -- Filter --

    #[test]
    fn filter_without_column_ndv_uses_default_eq_selectivity() {
        // No `ndv` recorded for column "x" → selectivity estimator falls
        // back to `DEFAULT_EQ_SELECTIVITY` (0.1).
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("orders"), make_stats(1_500_000));
        let plan = LogicalPlan::Filter {
            input: Box::new(make_scan("orders", vec!["x"])),
            predicate: eq(col_expr(0, "x"), lit(ScalarValue::Int64(1))),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(
            cost,
            1_500_000.0 * crate::selectivity::DEFAULT_EQ_SELECTIVITY
        );
    }

    #[test]
    fn filter_with_column_ndv_uses_one_over_ndv() {
        // With ndv=25, equality selectivity is 1/25 = 0.04.
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("orders"),
            make_stats_with_col(1_500_000, "x", 25),
        );
        let plan = LogicalPlan::Filter {
            input: Box::new(make_scan("orders", vec!["x"])),
            predicate: eq(col_expr(0, "x"), lit(ScalarValue::Int64(1))),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert!((cost - 1_500_000.0 / 25.0).abs() < 1e-6);
    }

    // -- Projection --

    #[test]
    fn projection_preserves_row_count() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("orders"), make_stats(1_500_000));
        let scan = make_scan("orders", vec!["x"]);
        let plan = LogicalPlan::Projection {
            input: Box::new(scan),
            exprs: vec![col_expr(0, "x")],
            schema: vec![col("x")],
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 1_500_000.0);
    }

    // -- Limit --

    #[test]
    fn limit_caps_at_n() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("orders"), make_stats(1_500_000));
        let plan = LogicalPlan::Limit {
            input: Box::new(make_scan("orders", vec!["x"])),
            limit: Some(100),
            offset: None,
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 100.0);
    }

    #[test]
    fn limit_below_child_returns_n() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("nation"), make_stats(25));
        let plan = LogicalPlan::Limit {
            input: Box::new(make_scan("nation", vec!["x"])),
            limit: Some(100),
            offset: None,
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 25.0);
    }

    #[test]
    fn limit_none_is_passthrough() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("orders"), make_stats(1_500_000));
        let plan = LogicalPlan::Limit {
            input: Box::new(make_scan("orders", vec!["x"])),
            limit: None,
            offset: None,
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 1_500_000.0);
    }

    // -- Sort --

    #[test]
    fn sort_is_passthrough() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("orders"), make_stats(1_500_000));
        let plan = LogicalPlan::Sort {
            input: Box::new(make_scan("orders", vec!["x"])),
            order_by: vec![],
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 1_500_000.0);
    }

    /// [`selinger_cost`] with every join estimated on its own.
    fn cost_join_by_join(plan: &LogicalPlan, stats: &CatalogStats) -> Cost {
        let p = stats.parallelism() as f64;
        let output = estimated_cardinality(plan, stats);
        let LogicalPlan::Join { left, right, .. } = plan else {
            return output / p;
        };
        let below = cost_join_by_join(left, stats);
        let build = estimated_cardinality(right, stats);
        if build / output >= 10.0
            && estimated_cardinality(left, stats) <= 100_000.0
            && (10_000_000.0..=100_000_000.0).contains(&build)
            && min_filtered_leaf_cardinality(left, stats) <= SELECTIVE_DIM_TINY_FILTER_ROWS
        {
            return below + output;
        }
        below + build + output / p
    }

    #[test]
    fn a_chain_costs_what_each_of_its_joins_costs() {
        let tables = [
            ("fact", 50_000_000),
            ("tiny", 7),
            ("dim", 40_000),
            ("wide", 900_000),
            ("late", 20_000_000),
        ];
        let mut stats = CatalogStats::new();
        for (name, rows) in tables {
            stats.insert(
                TableReference::table(name),
                make_stats_with_col(rows, "k", rows / 3 + 1),
            );
        }
        for first in 0..tables.len() {
            let mut chain = make_scan(tables[first].0, vec!["k"]);
            for step in 1..tables.len() {
                let right = make_scan(tables[(first + step) % tables.len()].0, vec!["k"]);
                chain = LogicalPlan::Join {
                    left: Box::new(chain),
                    right: Box::new(right),
                    join_type: JoinType::Inner,
                    condition: JoinCondition::On(eq(col_expr(0, "k"), col_expr(step, "k"))),
                    dynamic_filter_ids: vec![],
                };
                assert_eq!(
                    selinger_cost(&chain, &stats),
                    cost_join_by_join(&chain, &stats),
                    "{step} joins from {}",
                    tables[first].0
                );
            }
        }
    }

    // -- InnerJoin --

    #[test]
    fn join_estimate_reuses_supplied_cardinalities_and_clamps_results() {
        let mut stats = CatalogStats::new();
        stats.insert(
            TableReference::table("a"),
            make_stats_with_col(100, "ak", 100),
        );
        stats.insert(
            TableReference::table("b"),
            make_stats_with_col(50, "bk", 50),
        );
        let left = make_scan("a", vec!["ak"]);
        let right = make_scan("b", vec!["bk"]);
        let condition = JoinCondition::On(eq(col_expr(0, "ak"), col_expr(1, "bk")));
        for (kind, condition, expected) in [
            (JoinType::Inner, condition.clone(), 6.0),
            (JoinType::Left, condition.clone(), 20.0),
            (JoinType::Right, condition.clone(), 30.0),
            (JoinType::Full, condition.clone(), 56.0),
            (JoinType::Cross, JoinCondition::None, 600.0),
        ] {
            assert_eq!(
                estimate_join_with_cardinalities(
                    &left,
                    &right,
                    kind,
                    &condition,
                    &stats,
                    (20.0, 30.0)
                ),
                expected,
                "{kind:?}"
            );
            let cards = (
                estimated_cardinality(&left, &stats),
                estimated_cardinality(&right, &stats),
            );
            let plan = LogicalPlan::Join {
                left: Box::new(left.clone()),
                right: Box::new(right.clone()),
                join_type: kind,
                condition: condition.clone(),
                dynamic_filter_ids: vec![],
            };
            assert_eq!(
                estimate_join_with_cardinalities(&left, &right, kind, &condition, &stats, cards),
                estimated_cardinality(&plan, &stats)
            );
        }
        for cards in [(0.0, 30.0), (1.0, 1.0), (f64::MAX, f64::MAX)] {
            assert_eq!(
                estimate_join_with_cardinalities(
                    &left,
                    &right,
                    JoinType::Inner,
                    &condition,
                    &stats,
                    cards
                ),
                1.0
            );
        }
    }

    #[test]
    fn inner_join_uses_ndv_formula() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("lineitem"),
            make_stats_with_col(6_000_000, "l_orderkey", 1_500_000),
        );
        catalog_stats.insert(
            TableReference::table("orders"),
            make_stats_with_col(1_500_000, "o_orderkey", 1_500_000),
        );
        let plan = LogicalPlan::Join {
            left: Box::new(make_scan("lineitem", vec!["l_orderkey"])),
            right: Box::new(make_scan("orders", vec!["o_orderkey"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "l_orderkey"), col_expr(0, "o_orderkey"))),
            dynamic_filter_ids: Vec::new(),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        // (6M * 1.5M) / max(1.5M, 1.5M) = 6M
        assert_eq!(cost, 6_000_000.0);
    }

    #[test]
    fn chained_join_ndv_fallback_uses_key_owner_not_subtree_min() {
        // Regression for the q08 join-order bug: with NO column NDV stats
        // (the HMS reality), the join-key NDV fallback must size each key
        // by the table that OWNS it, not by the smallest scan anywhere in
        // the subtree. Chain mirrors q08's `lineitem ⋈ part ⋈ orders`.
        let mut s = CatalogStats::new();
        s.insert(TableReference::table("lineitem"), make_stats(6_000_000));
        s.insert(TableReference::table("part"), make_stats(200_000));
        s.insert(TableReference::table("orders"), make_stats(1_500_000));

        // lineitem ⋈ part ON l_partkey = p_partkey  -> ~6M (FK side)
        let li_part = LogicalPlan::Join {
            left: Box::new(make_scan("lineitem", vec!["l_orderkey", "l_partkey"])),
            right: Box::new(make_scan("part", vec!["p_partkey"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(1, "l_partkey"), col_expr(2, "p_partkey"))),
            dynamic_filter_ids: Vec::new(),
        };
        assert_eq!(estimated_cardinality(&li_part, &s), 6_000_000.0);

        // (lineitem ⋈ part) ⋈ orders ON l_orderkey = o_orderkey.
        // orderkey NDV must resolve to its owners min(lineitem 6M,
        // orders 1.5M) = 1.5M, giving (6M*1.5M)/1.5M = 6M — NOT the
        // subtree-min proxy (part's 200k) which inflates to 45M and
        // makes the cost model defer the selective `part`.
        let li_part_orders = LogicalPlan::Join {
            left: Box::new(li_part),
            right: Box::new(make_scan("orders", vec!["o_orderkey"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "l_orderkey"), col_expr(3, "o_orderkey"))),
            dynamic_filter_ids: Vec::new(),
        };
        assert_eq!(estimated_cardinality(&li_part_orders, &s), 6_000_000.0);
    }

    #[test]
    fn cross_join_is_full_product() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("a"), make_stats(100));
        catalog_stats.insert(TableReference::table("b"), make_stats(50));
        let plan = LogicalPlan::Join {
            left: Box::new(make_scan("a", vec!["x"])),
            right: Box::new(make_scan("b", vec!["x"])),
            join_type: JoinType::Cross,
            condition: JoinCondition::None,
            dynamic_filter_ids: Vec::new(),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 100.0 * 50.0);
    }

    #[test]
    fn left_join_is_at_least_left_size() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("a"),
            make_stats_with_col(1000, "k", 1000),
        );
        catalog_stats.insert(TableReference::table("b"), make_stats_with_col(50, "k", 50));
        let plan = LogicalPlan::Join {
            left: Box::new(make_scan("a", vec!["k"])),
            right: Box::new(make_scan("b", vec!["k"])),
            join_type: JoinType::Left,
            condition: JoinCondition::On(eq(col_expr(0, "k"), col_expr(0, "k"))),
            dynamic_filter_ids: Vec::new(),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        // inner = (1000 * 50) / 1000 = 50; left = max(1000, 50) = 1000
        assert_eq!(cost, 1000.0);
    }

    #[test]
    fn full_join_is_sum_of_sides_and_inner() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("a"),
            make_stats_with_col(100, "k", 100),
        );
        catalog_stats.insert(TableReference::table("b"), make_stats_with_col(50, "k", 50));
        let plan = LogicalPlan::Join {
            left: Box::new(make_scan("a", vec!["k"])),
            right: Box::new(make_scan("b", vec!["k"])),
            join_type: JoinType::Full,
            condition: JoinCondition::On(eq(col_expr(0, "k"), col_expr(0, "k"))),
            dynamic_filter_ids: Vec::new(),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        // inner = (100*50)/100 = 50; full = 100 + 50 + 50 = 200
        assert_eq!(cost, 200.0);
    }

    // -- Aggregate --

    #[test]
    fn global_aggregate_is_one_row() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("lineitem"), make_stats(6_000_000));
        let plan = LogicalPlan::Aggregate {
            input: Box::new(make_scan("lineitem", vec!["x"])),
            group_by: vec![],
            aggr_exprs: vec![],
            schema: vec![col("count")],
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 1.0);
    }

    #[test]
    fn grouped_aggregate_uses_ndv_product() {
        let mut catalog_stats = CatalogStats::new();
        let mut stats = make_stats(10_000_000);
        stats.columns.insert(
            "col_a".to_string(),
            ColumnStatistics {
                ndv: Some(25),
                ..ColumnStatistics::default()
            },
        );
        stats.columns.insert(
            "col_b".to_string(),
            ColumnStatistics {
                ndv: Some(100),
                ..ColumnStatistics::default()
            },
        );
        catalog_stats.insert(TableReference::table("t"), stats);
        let plan = LogicalPlan::Aggregate {
            input: Box::new(make_scan("t", vec!["col_a", "col_b"])),
            group_by: vec![col_expr(0, "col_a"), col_expr(1, "col_b")],
            aggr_exprs: vec![],
            schema: vec![col("col_a"), col("col_b")],
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        // min(10M, 25 * 100) = 2500
        assert_eq!(cost, 2500.0);
    }

    // -- Distinct --

    #[test]
    fn distinct_is_passthrough_default() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("orders"), make_stats(1_500_000));
        let plan = LogicalPlan::Distinct {
            input: Box::new(make_scan("orders", vec!["x"])),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 1_500_000.0);
    }

    // -- UnionAll / Intersect / Except --

    #[test]
    fn union_all_sums_branches() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("a"), make_stats(100));
        catalog_stats.insert(TableReference::table("b"), make_stats(50));
        let plan = LogicalPlan::UnionAll {
            inputs: vec![make_scan("a", vec!["x"]), make_scan("b", vec!["x"])],
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 150.0);
    }

    #[test]
    fn intersect_takes_min() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("a"), make_stats(100));
        catalog_stats.insert(TableReference::table("b"), make_stats(50));
        let plan = LogicalPlan::Intersect {
            left: Box::new(make_scan("a", vec!["x"])),
            right: Box::new(make_scan("b", vec!["x"])),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 50.0);
    }

    #[test]
    fn except_returns_left_size() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("a"), make_stats(100));
        catalog_stats.insert(TableReference::table("b"), make_stats(50));
        let plan = LogicalPlan::Except {
            left: Box::new(make_scan("a", vec!["x"])),
            right: Box::new(make_scan("b", vec!["x"])),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 100.0);
    }

    // -- Semi/Anti join --

    #[test]
    fn semi_join_is_half_of_left() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("a"), make_stats(1000));
        catalog_stats.insert(TableReference::table("b"), make_stats(50));
        let plan = LogicalPlan::SemiJoin {
            left: Box::new(make_scan("a", vec!["k"])),
            right: Box::new(make_scan("b", vec!["k"])),
            left_key: col_expr(0, "k"),
            right_key: col_expr(0, "k"),
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 500.0);
    }

    // -- Scalar subquery --

    #[test]
    fn scalar_subquery_caps_at_one() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(TableReference::table("orders"), make_stats(1_500_000));
        let plan = LogicalPlan::ScalarSubquery {
            subplan: Box::new(make_scan("orders", vec!["x"])),
        };
        let cost = estimated_cardinality(&plan, &catalog_stats);
        assert_eq!(cost, 1.0);
    }

    // -- CatalogStats API --

    #[test]
    fn catalog_stats_empty_lookup_returns_none() {
        let stats = CatalogStats::new();
        assert!(stats.get(&TableReference::table("missing")).is_none());
        assert!(stats.is_empty());
        assert_eq!(stats.len(), 0);
    }

    #[test]
    fn catalog_stats_insert_and_get() {
        let mut stats = CatalogStats::new();
        stats.insert(TableReference::table("t"), make_stats(123));
        assert_eq!(stats.len(), 1);
        let s = stats.get(&TableReference::table("t")).unwrap();
        assert_eq!(s.row_count, Some(123));
    }

    // -- Robustness: always finite and >= 1 --

    #[test]
    fn cost_is_finite_for_empty_stats() {
        let catalog_stats = CatalogStats::new();
        // Build a moderately complex plan with no stats at all.
        let scan_a = make_scan("a", vec!["k"]);
        let scan_b = make_scan("b", vec!["k"]);
        let join = LogicalPlan::Join {
            left: Box::new(scan_a),
            right: Box::new(scan_b),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "k"), col_expr(0, "k"))),
            dynamic_filter_ids: Vec::new(),
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: eq(col_expr(0, "k"), lit(ScalarValue::Int64(0))),
        };
        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(filter),
            group_by: vec![col_expr(0, "k")],
            aggr_exprs: vec![],
            schema: vec![col("k")],
        };
        let cost = estimated_cardinality(&aggregate, &catalog_stats);
        assert!(cost.is_finite());
        assert!(cost >= 1.0);
    }

    #[test]
    fn cost_clamps_negative_to_one() {
        // Sanity: even if a future variant accidentally produces a
        // negative intermediate, the public function clamps.
        assert_eq!(clamp(-100.0), 1.0);
        assert_eq!(clamp(f64::NAN), 1.0);
        assert_eq!(clamp(f64::INFINITY), 1.0);
        assert_eq!(clamp(0.5), 1.0);
        assert_eq!(clamp(42.0), 42.0);
    }

    // Shipped defaults (2026-09-08). Every knob asserted here was validated on
    // TPC-H and then carried ONLY by docker/arneb-bench/docker-compose.bench.yml,
    // so a plain `cargo run --bin arneb` shipped an un-tuned engine: 12 of the 16
    // knobs that config sets were default-off in code. An engine's default
    // behaviour should be its validated behaviour; the env vars stay as opt-outs
    // (`=0`), not as the only way to get the measured numbers.

    #[test]
    fn selective_dim_first_ships_enabled() {
        assert!(
            selective_dim_first_enabled(),
            "ARNEB_SELECTIVE_DIM_FIRST must ship on; set it to 0 to opt out"
        );
    }
    /// A grouped aggregate with no column NDV must be bounded by the grouping
    /// column's owning table, not guessed as `sqrt(child)`.
    ///
    /// Measured on q02 at SF10 (2026-09-08, `[CARDTRACE]`): the metastore
    /// supplies no column statistics, so `GROUP BY ps_partkey` over the
    /// ~1,600,000-row EUROPE partsupp fell back to `sqrt(1_600_000)` = 1265
    /// groups. The real answer is ~1.6M — a 1265x under-estimate — and it
    /// propagates: the fragmenter then sized a join intermediate at 3.52 MB
    /// while the operator actually built 20,150,881 rows / 2.37 GB, and
    /// broadcast it to every worker. Same `sqrt` fallback the June
    /// `ARNEB_AGG_PRESIZE_ADAPTIVE` work had to defeat at runtime; the planner
    /// side was never fixed.
    ///
    /// `best_effort_join_ndv` already resolves an unknown key NDV from the
    /// table that OWNS the column. The group count wants the same rule, and
    /// the second case below is what stops "just use the child cardinality"
    /// from passing: a grouping column owned by a 25-row table must still
    /// estimate 25 groups, however large the input.
    #[test]
    fn grouped_aggregate_without_column_ndv_is_bounded_by_the_key_owner() {
        // --- q02 shape: high-cardinality key, no stats -----------------
        {
            let mut catalog_stats = CatalogStats::new();
            catalog_stats.insert(TableReference::table("partsupp"), make_stats(1_600_000));
            let plan = LogicalPlan::Aggregate {
                input: Box::new(make_scan("partsupp", vec!["ps_partkey"])),
                group_by: vec![col_expr(0, "ps_partkey")],
                aggr_exprs: vec![],
                schema: vec![col("ps_partkey")],
            };
            assert_eq!(
                estimated_cardinality(&plan, &catalog_stats),
                1_600_000.0,
                "GROUP BY on a key of a 1.6M-row table must not be guessed as \
                 sqrt(child) = 1265; nothing known about the column justifies \
                 assuming it collapses"
            );
        }

        // --- the over-correction guard: tiny owning table --------------
        {
            let mut catalog_stats = CatalogStats::new();
            catalog_stats.insert(TableReference::table("orders"), make_stats(15_000_000));
            catalog_stats.insert(TableReference::table("nation"), make_stats(25));
            let join = LogicalPlan::Join {
                left: Box::new(make_scan("orders", vec!["o_nationkey"])),
                right: Box::new(make_scan("nation", vec!["n_nationkey"])),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(eq(
                    col_expr(0, "o_nationkey"),
                    col_expr(1, "n_nationkey"),
                )),
                dynamic_filter_ids: Vec::new(),
            };
            let plan = LogicalPlan::Aggregate {
                input: Box::new(join),
                group_by: vec![col_expr(1, "n_nationkey")],
                aggr_exprs: vec![],
                schema: vec![col("n_nationkey")],
            };
            assert_eq!(
                estimated_cardinality(&plan, &catalog_stats),
                25.0,
                "GROUP BY a column owned by a 25-row table can never exceed 25 \
                 groups, no matter how large the aggregate's input"
            );
        }
    }

    // -- Join: non-equi ON atoms vs the same predicate in a Filter --
    //
    // A non-equi atom must shrink a join estimate exactly as much whether it
    // sits in the ON clause or in a Filter above the join; otherwise the join
    // reorderer's output-cardinality guard rejects an order only because the
    // atom moved from a Filter into a join condition (TPC-DS q72).

    fn bin(left: PlanExpr, op: AstBinaryOp, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        }
    }

    fn fact_stats() -> CatalogStats {
        let mut stats = CatalogStats::new();
        stats.insert(
            TableReference::table("fa"),
            make_stats_with_col(1_000, "a_k", 10),
        );
        stats.insert(
            TableReference::table("fb"),
            make_stats_with_col(2_000, "b_k", 10),
        );
        stats
    }

    // fa = [a_k, a_x] (0, 1), fb = [b_k, b_y, b_z] (2, 3, 4) in the joined schema.
    fn fact_join(join_type: JoinType, condition: JoinCondition) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(make_scan("fa", vec!["a_k", "a_x"])),
            right: Box::new(make_scan("fb", vec!["b_k", "b_y", "b_z"])),
            join_type,
            condition,
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn keys_eq() -> PlanExpr {
        eq(col_expr(0, "a_k"), col_expr(2, "b_k"))
    }

    fn x_lt_y() -> PlanExpr {
        bin(col_expr(1, "a_x"), AstBinaryOp::Lt, col_expr(3, "b_y"))
    }

    fn assert_close(a: f64, b: f64) {
        assert!(((a - b) / b).abs() < 1e-9, "estimates differ: {a} vs {b}");
    }

    #[test]
    fn non_equi_on_atom_estimates_like_the_same_filter_over_the_join() {
        let stats = fact_stats();
        let in_on = fact_join(
            JoinType::Inner,
            JoinCondition::On(bin(keys_eq(), AstBinaryOp::And, x_lt_y())),
        );
        let in_filter = LogicalPlan::Filter {
            input: Box::new(fact_join(JoinType::Inner, JoinCondition::On(keys_eq()))),
            predicate: x_lt_y(),
        };
        let on_est = estimated_cardinality(&in_on, &stats);
        let filter_est = estimated_cardinality(&in_filter, &stats);
        assert!(
            on_est
                < estimated_cardinality(
                    &fact_join(JoinType::Inner, JoinCondition::On(keys_eq())),
                    &stats
                ),
            "the non-equi atom must reduce the estimate"
        );
        assert_close(on_est, filter_est);
    }

    #[test]
    fn non_equi_only_on_estimates_like_a_filter_over_the_cross_product() {
        let stats = fact_stats();
        let in_on = fact_join(JoinType::Inner, JoinCondition::On(x_lt_y()));
        let over_cross = LogicalPlan::Filter {
            input: Box::new(fact_join(JoinType::Cross, JoinCondition::None)),
            predicate: x_lt_y(),
        };
        let on_est = estimated_cardinality(&in_on, &stats);
        assert!(on_est.is_finite());
        assert!(on_est <= 1_000.0 * 2_000.0);
        assert_close(on_est, estimated_cardinality(&over_cross, &stats));
    }

    #[test]
    fn disjunction_of_non_equi_atoms_in_on_estimates_like_the_same_filter() {
        let stats = fact_stats();
        let either = bin(
            x_lt_y(),
            AstBinaryOp::Or,
            bin(col_expr(1, "a_x"), AstBinaryOp::Gt, col_expr(4, "b_z")),
        );
        let in_on = fact_join(
            JoinType::Inner,
            JoinCondition::On(bin(keys_eq(), AstBinaryOp::And, either.clone())),
        );
        let in_filter = LogicalPlan::Filter {
            input: Box::new(fact_join(JoinType::Inner, JoinCondition::On(keys_eq()))),
            predicate: either,
        };
        assert_close(
            estimated_cardinality(&in_on, &stats),
            estimated_cardinality(&in_filter, &stats),
        );
    }

    mod outer_join_null_side {
        //! `<col> IS NULL` above an outer join, where `<col>` comes from the
        //! null-supplying side: every row the join could not match has NULL
        //! there, so the base table's null fraction (from table stats) does
        //! not describe the join output. TPC-DS q78's
        //! `store_sales LEFT JOIN store_returns ... WHERE sr_ticket_number IS NULL`
        //! was estimated at 0 rows from `sr_ticket_number`'s null fraction of
        //! 0.0, so the planner broadcast 78 M fact rows as a hash-join build.

        use super::*;

        const SALES_ROWS: u64 = 86_406_277;
        const RETURNS_ROWS: u64 = 8_639_377;

        fn table_stats(rows: u64, column: &str, null_fraction: f64) -> TableStatistics {
            let mut columns = HashMap::new();
            columns.insert(
                column.to_string(),
                ColumnStatistics {
                    null_fraction: Some(null_fraction),
                    ..ColumnStatistics::default()
                },
            );
            TableStatistics {
                row_count: Some(rows),
                size_bytes: None,
                columns,
            }
        }

        fn stats() -> CatalogStats {
            let mut s = CatalogStats::new();
            s.insert(
                TableReference::table("store_sales"),
                table_stats(SALES_ROWS, "ss_ticket_number", 0.0),
            );
            s.insert(
                TableReference::table("store_returns"),
                table_stats(RETURNS_ROWS, "sr_ticket_number", 0.0),
            );
            s
        }

        /// `store_sales <join_type> store_returns ON ss_ticket_number = sr_ticket_number`
        /// filtered on `<column> IS NULL` (index 0 = left key, 1 = right key).
        fn filtered(join_type: JoinType, index: usize, column: &str) -> LogicalPlan {
            LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Join {
                    left: Box::new(make_scan("store_sales", vec!["ss_ticket_number"])),
                    right: Box::new(make_scan("store_returns", vec!["sr_ticket_number"])),
                    join_type,
                    condition: JoinCondition::On(eq(
                        col_expr(0, "ss_ticket_number"),
                        col_expr(1, "sr_ticket_number"),
                    )),
                    dynamic_filter_ids: Vec::new(),
                }),
                predicate: PlanExpr::IsNull {
                    expr: Box::new(col_expr(index, column)),
                    span: None,
                },
            }
        }

        fn join_rows(join_type: JoinType) -> f64 {
            match filtered(join_type, 1, "sr_ticket_number") {
                LogicalPlan::Filter { input, .. } => estimated_cardinality(&input, &stats()),
                _ => unreachable!(),
            }
        }

        #[test]
        fn left_join_right_column_is_null_is_not_estimated_from_base_null_fraction() {
            let estimate =
                estimated_cardinality(&filtered(JoinType::Left, 1, "sr_ticket_number"), &stats());
            let floor = join_rows(JoinType::Left) * selectivity::DEFAULT_NULL_SELECTIVITY;
            assert!(
                estimate >= floor,
                "IS NULL on the null-supplying side estimated at {estimate} rows, below {floor}"
            );
        }

        #[test]
        fn right_join_left_column_is_null_is_not_estimated_from_base_null_fraction() {
            let estimate =
                estimated_cardinality(&filtered(JoinType::Right, 0, "ss_ticket_number"), &stats());
            let floor = join_rows(JoinType::Right) * selectivity::DEFAULT_NULL_SELECTIVITY;
            assert!(
                estimate >= floor,
                "IS NULL on the null-supplying side estimated at {estimate} rows, below {floor}"
            );
        }

        #[test]
        fn left_join_preserved_side_keeps_its_null_fraction() {
            // `ss_ticket_number` is never NULL-extended by a LEFT join, so its
            // null fraction of 0.0 still applies (estimates are clamped to 1 row).
            let estimate =
                estimated_cardinality(&filtered(JoinType::Left, 0, "ss_ticket_number"), &stats());
            assert_eq!(estimate, 1.0);
        }

        #[test]
        fn inner_join_keeps_the_null_fraction() {
            let estimate =
                estimated_cardinality(&filtered(JoinType::Inner, 1, "sr_ticket_number"), &stats());
            assert_eq!(estimate, 1.0);
        }

        /// `predicate` over `input`, and the join rows (`input`'s estimate).
        fn estimate_over(
            input: LogicalPlan,
            predicate: PlanExpr,
            stats: &CatalogStats,
        ) -> (f64, f64) {
            let rows = estimated_cardinality(&input, stats);
            let filtered = LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
            (estimated_cardinality(&filtered, stats), rows)
        }

        fn is_null(index: usize, column: &str) -> PlanExpr {
            PlanExpr::IsNull {
                expr: Box::new(col_expr(index, column)),
                span: None,
            }
        }

        fn sales_join(join_type: JoinType) -> LogicalPlan {
            match filtered(join_type, 0, "ss_ticket_number") {
                LogicalPlan::Filter { input, .. } => *input,
                _ => unreachable!(),
            }
        }

        fn assert_default_null_share(estimate: f64, rows: f64, what: &str) {
            let expected = rows * selectivity::DEFAULT_NULL_SELECTIVITY;
            assert!(
                (estimate - expected).abs() <= expected * 0.01 + 1.0,
                "{what}: estimated {estimate} rows, expected about {expected} of {rows}"
            );
        }

        #[test]
        fn full_join_null_extends_both_sides() {
            for (index, column) in [(0, "ss_ticket_number"), (1, "sr_ticket_number")] {
                let (estimate, rows) =
                    estimate_over(sales_join(JoinType::Full), is_null(index, column), &stats());
                assert_default_null_share(estimate, rows, column);
            }
        }

        #[test]
        fn right_join_preserved_side_keeps_its_null_fraction() {
            let (estimate, _) = estimate_over(
                sales_join(JoinType::Right),
                is_null(1, "sr_ticket_number"),
                &stats(),
            );
            assert_eq!(estimate, 1.0);
        }

        #[test]
        fn null_side_is_null_is_the_default_share_of_the_join_rows() {
            let (estimate, rows) = estimate_over(
                sales_join(JoinType::Left),
                is_null(1, "sr_ticket_number"),
                &stats(),
            );
            assert_default_null_share(estimate, rows, "LEFT join, sr_ticket_number IS NULL");
        }

        #[test]
        fn null_side_is_not_null_leaves_room_for_unmatched_rows() {
            let (estimate, rows) = estimate_over(
                sales_join(JoinType::Left),
                PlanExpr::IsNotNull {
                    expr: Box::new(col_expr(1, "sr_ticket_number")),
                    span: None,
                },
                &stats(),
            );
            let expected = rows * (1.0 - selectivity::DEFAULT_NULL_SELECTIVITY);
            assert!(
                (estimate - expected).abs() <= expected * 0.01 + 1.0,
                "IS NOT NULL on the null side estimated at {estimate} rows, expected about {expected}"
            );
        }

        #[test]
        fn null_side_never_estimates_below_its_base_null_fraction() {
            // An outer join only adds NULLs: a column already 40 % NULL keeps
            // at least that share, not the 5 % default.
            let mut s = stats();
            s.insert(
                TableReference::table("store_returns"),
                table_stats(RETURNS_ROWS, "sr_ticket_number", 0.4),
            );
            let (estimate, rows) = estimate_over(
                sales_join(JoinType::Left),
                is_null(1, "sr_ticket_number"),
                &s,
            );
            assert!(
                estimate >= rows * 0.4 * 0.99,
                "estimated {estimate} of {rows} rows, below the base 40 %"
            );
        }

        #[test]
        fn null_side_stays_null_extended_under_an_inner_join_above() {
            // (store_sales LEFT JOIN store_returns) JOIN date_dim, then
            // sr_ticket_number IS NULL above the inner join.
            let mut s = stats();
            s.insert(
                TableReference::table("date_dim"),
                table_stats(73_049, "d_date_sk", 0.0),
            );
            let nested = LogicalPlan::Join {
                left: Box::new(sales_join(JoinType::Left)),
                right: Box::new(make_scan("date_dim", vec!["d_date_sk"])),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(eq(
                    col_expr(0, "ss_ticket_number"),
                    col_expr(2, "d_date_sk"),
                )),
                dynamic_filter_ids: Vec::new(),
            };
            let (estimate, rows) = estimate_over(nested, is_null(1, "sr_ticket_number"), &s);
            assert_default_null_share(estimate, rows, "nested");
        }

        /// `orders LEFT JOIN refunds ON orders.id = refunds.order_id`, where
        /// both tables have a never-NULL column named `id`.
        fn orders_refunds() -> (LogicalPlan, CatalogStats) {
            let mut s = CatalogStats::new();
            s.insert(
                TableReference::table("orders"),
                table_stats(1_000_000, "id", 0.0),
            );
            let mut refunds = table_stats(50_000, "id", 0.0);
            refunds.columns.insert(
                "order_id".to_string(),
                ColumnStatistics {
                    null_fraction: Some(0.0),
                    ..ColumnStatistics::default()
                },
            );
            s.insert(TableReference::table("refunds"), refunds);
            let join = LogicalPlan::Join {
                left: Box::new(make_scan("orders", vec!["id"])),
                right: Box::new(make_scan("refunds", vec!["id", "order_id"])),
                join_type: JoinType::Left,
                condition: JoinCondition::On(eq(col_expr(0, "id"), col_expr(2, "order_id"))),
                dynamic_filter_ids: Vec::new(),
            };
            (join, s)
        }

        #[test]
        fn same_named_null_side_column_is_resolved_by_position() {
            // refunds.id (output index 1) IS NULL: the null-supplying side,
            // even though the preserved side also has a column named `id`.
            let (join, s) = orders_refunds();
            let (estimate, rows) = estimate_over(join, is_null(1, "id"), &s);
            assert_default_null_share(estimate, rows, "refunds.id IS NULL");
        }

        #[test]
        fn same_named_preserved_column_is_resolved_by_position() {
            // orders.id (output index 0) IS NULL: the preserved side keeps its
            // null fraction of 0.0 (estimates are clamped to 1 row).
            let (join, s) = orders_refunds();
            let (estimate, _) = estimate_over(join, is_null(0, "id"), &s);
            assert_eq!(estimate, 1.0);
        }
    }

    mod same_named_columns {
        //! `orders JOIN refunds ON orders.id = refunds.order_id`, where both
        //! tables have a column named `id` with different statistics. Every
        //! estimate below must use refunds' `id`, the column at the bound
        //! position, not the first scan that has a column of that name.

        use super::*;

        const ORDERS: u64 = 1_000_000;
        const REFUNDS: u64 = 50_000;

        fn column(ndv: u64, null_fraction: f64, max: i64) -> ColumnStatistics {
            ColumnStatistics {
                ndv: Some(ndv),
                null_fraction: Some(null_fraction),
                min_value: Some(ScalarValue::Int64(1)),
                max_value: Some(ScalarValue::Int64(max)),
            }
        }

        fn stats() -> CatalogStats {
            let mut s = CatalogStats::new();
            let orders = TableStatistics {
                row_count: Some(ORDERS),
                size_bytes: None,
                columns: HashMap::from([("id".to_string(), column(ORDERS, 0.0, ORDERS as i64))]),
            };
            let refunds = TableStatistics {
                row_count: Some(REFUNDS),
                size_bytes: None,
                columns: HashMap::from([
                    ("id".to_string(), column(100, 0.5, 100)),
                    ("order_id".to_string(), column(REFUNDS, 0.0, ORDERS as i64)),
                ]),
            };
            s.insert(TableReference::table("orders"), orders);
            s.insert(TableReference::table("refunds"), refunds);
            s
        }

        /// orders.id at 0, refunds.id at 1, refunds.order_id at 2.
        fn join(residual: Option<PlanExpr>) -> LogicalPlan {
            let keys = eq(col_expr(0, "id"), col_expr(2, "order_id"));
            let condition = match residual {
                Some(residual) => PlanExpr::BinaryOp {
                    left: Box::new(keys),
                    op: AstBinaryOp::And,
                    right: Box::new(residual),
                    span: None,
                },
                None => keys,
            };
            LogicalPlan::Join {
                left: Box::new(make_scan("orders", vec!["id"])),
                right: Box::new(make_scan("refunds", vec!["id", "order_id"])),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(condition),
                dynamic_filter_ids: Vec::new(),
            }
        }

        fn is_null(index: usize, name: &str) -> PlanExpr {
            PlanExpr::IsNull {
                expr: Box::new(col_expr(index, name)),
                span: None,
            }
        }

        fn compare(index: usize, name: &str, op: AstBinaryOp, value: i64) -> PlanExpr {
            PlanExpr::BinaryOp {
                left: Box::new(col_expr(index, name)),
                op,
                right: Box::new(lit(ScalarValue::Int64(value))),
                span: None,
            }
        }

        /// The share of `input`'s rows that `predicate` keeps.
        fn share(input: LogicalPlan, predicate: PlanExpr) -> f64 {
            let s = stats();
            let rows = estimated_cardinality(&input, &s);
            let filtered = LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
            estimated_cardinality(&filtered, &s) / rows
        }

        fn assert_close(actual: f64, expected: f64, what: &str) {
            assert!(
                (actual - expected).abs() <= expected * 0.02,
                "{what}: {actual}, expected about {expected}"
            );
        }

        #[test]
        fn having_on_a_grouping_key_resolves_through_the_aggregate() {
            // GROUP BY o.id, r.id HAVING r.id IS NULL
            let keys = vec![col_expr(0, "id"), col_expr(1, "id")];
            for plan in [
                LogicalPlan::Aggregate {
                    input: Box::new(join(None)),
                    group_by: keys.clone(),
                    aggr_exprs: Vec::new(),
                    schema: vec![col("id"), col("id")],
                },
                LogicalPlan::PartialAggregate {
                    input: Box::new(join(None)),
                    group_by: keys.clone(),
                    aggr_exprs: Vec::new(),
                    schema: vec![col("id"), col("id")],
                },
            ] {
                assert_close(share(plan, is_null(1, "id")), 0.5, "r.id IS NULL");
            }
        }

        #[test]
        fn join_residual_resolves_to_its_side() {
            // ON o.id = r.order_id AND r.id IS NULL
            let s = stats();
            let without = estimated_cardinality(&join(None), &s);
            let with = estimated_cardinality(&join(Some(is_null(1, "id"))), &s);
            assert_close(with / without, 0.5, "residual r.id IS NULL");
        }

        #[test]
        fn an_alias_above_the_join_finds_the_scan_column() {
            // SELECT r.id AS rid ... WHERE rid IS NULL / rid = 5 / rid <= 50
            let aliased = || LogicalPlan::Projection {
                input: Box::new(join(None)),
                exprs: vec![col_expr(1, "id")],
                schema: vec![col("rid")],
            };
            assert_close(share(aliased(), is_null(0, "rid")), 0.5, "rid IS NULL");
            assert_close(
                share(aliased(), compare(0, "rid", AstBinaryOp::Eq, 5)),
                0.01,
                "rid = 5",
            );
            assert_close(
                share(aliased(), compare(0, "rid", AstBinaryOp::LtEq, 50)),
                49.0 / 99.0,
                "rid <= 50",
            );
        }

        #[test]
        fn equality_and_range_resolve_by_position() {
            assert_close(
                share(join(None), compare(1, "id", AstBinaryOp::Eq, 5)),
                0.01,
                "r.id = 5",
            );
            assert_close(
                share(join(None), compare(1, "id", AstBinaryOp::LtEq, 50)),
                49.0 / 99.0,
                "r.id <= 50",
            );
        }

        #[test]
        fn group_by_ndv_resolves_by_position() {
            // GROUP BY r.id: refunds.id has 100 distinct values.
            let s = stats();
            let grouped = LogicalPlan::Aggregate {
                input: Box::new(join(None)),
                group_by: vec![col_expr(1, "id")],
                aggr_exprs: Vec::new(),
                schema: vec![col("id")],
            };
            assert_eq!(estimated_cardinality(&grouped, &s), 100.0);
        }
    }

    /// Several equality / IN filters on ONE column are not independent: the
    /// rows that pass `x = 1` are a subset of those that pass
    /// `x IN (1, 2)`. Multiplying their selectivities turned TPC-DS q74's
    /// date_dim (`d_year IN (2001, 2002)` in the CTE, `d_year = 2001` pushed
    /// onto it) from 727 estimated rows into 4, and the join above it then
    /// built its hash table on the 43 M-row side.
    mod same_column_point_filters {
        use super::*;

        const ROWS: f64 = 100_000.0;
        const NDV: f64 = 200.0;

        fn stats() -> CatalogStats {
            let mut columns = HashMap::new();
            for name in ["x", "y"] {
                columns.insert(
                    name.to_string(),
                    ColumnStatistics {
                        ndv: Some(NDV as u64),
                        ..ColumnStatistics::default()
                    },
                );
            }
            let mut stats = CatalogStats::new();
            stats.insert(
                TableReference::table("t"),
                TableStatistics {
                    row_count: Some(ROWS as u64),
                    size_bytes: None,
                    columns,
                },
            );
            stats
        }

        fn t() -> LogicalPlan {
            make_scan("t", vec!["x", "y"])
        }

        fn x() -> PlanExpr {
            col_expr(0, "x")
        }

        fn y() -> PlanExpr {
            col_expr(1, "y")
        }

        fn n(v: i64) -> PlanExpr {
            lit(ScalarValue::Int64(v))
        }

        fn in_list(expr: PlanExpr, values: &[i64]) -> PlanExpr {
            PlanExpr::InList {
                expr: Box::new(expr),
                list: values.iter().map(|v| n(*v)).collect(),
                negated: false,
                span: None,
            }
        }

        fn cast(expr: PlanExpr) -> PlanExpr {
            PlanExpr::Cast {
                expr: Box::new(expr),
                data_type: DataType::Int64,
                span: None,
            }
        }

        fn binary(left: PlanExpr, op: AstBinaryOp, right: PlanExpr) -> PlanExpr {
            PlanExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
                span: None,
            }
        }

        fn filter(input: LogicalPlan, predicate: PlanExpr) -> LogicalPlan {
            LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }
        }

        fn rows(plan: &LogicalPlan) -> f64 {
            estimated_cardinality(plan, &stats())
        }

        fn assert_rows(plan: &LogicalPlan, expected: f64) {
            let got = rows(plan);
            assert!(
                (got - expected).abs() < 1e-6,
                "estimated {got}, expected {expected}"
            );
        }

        #[test]
        fn an_equality_stacked_on_an_in_list_keeps_the_equality_estimate() {
            let plan = filter(filter(t(), in_list(x(), &[1, 2])), eq(x(), n(1)));
            assert_rows(&plan, ROWS / NDV);
            // The order of the two filters does not matter.
            let plan = filter(filter(t(), eq(x(), n(1))), in_list(x(), &[1, 2]));
            assert_rows(&plan, ROWS / NDV);
        }

        #[test]
        fn the_same_holds_inside_one_and() {
            let both = binary(in_list(x(), &[1, 2]), AstBinaryOp::And, eq(x(), n(1)));
            assert_rows(&filter(t(), both), ROWS / NDV);
        }

        /// The q74 shape: the column is compared through a cast, in both
        /// filters.
        #[test]
        fn a_cast_around_the_column_is_still_that_column() {
            let plan = filter(
                filter(t(), in_list(cast(x()), &[1, 2])),
                eq(cast(x()), n(1)),
            );
            let alone = rows(&filter(t(), eq(cast(x()), n(1))));
            assert_rows(&plan, alone);
        }

        #[test]
        fn three_filters_on_one_column_keep_the_most_selective() {
            let plan = filter(
                filter(
                    filter(t(), in_list(x(), &[1, 2, 3, 4])),
                    in_list(x(), &[1, 2]),
                ),
                eq(x(), n(1)),
            );
            assert_rows(&plan, ROWS / NDV);
        }

        #[test]
        fn filters_on_different_columns_still_multiply() {
            let plan = filter(filter(t(), in_list(x(), &[1, 2])), eq(y(), n(1)));
            assert_rows(&plan, ROWS * (2.0 / NDV) * (1.0 / NDV));
            let both = binary(in_list(x(), &[1, 2]), AstBinaryOp::And, eq(y(), n(1)));
            assert_rows(&filter(t(), both), ROWS * (2.0 / NDV) * (1.0 / NDV));
        }

        /// A filter on another column between the two does not hide that
        /// they are on the same column.
        #[test]
        fn another_column_in_between_changes_nothing() {
            let plan = filter(
                filter(filter(t(), in_list(x(), &[1, 2])), eq(y(), n(1))),
                eq(x(), n(1)),
            );
            assert_rows(&plan, ROWS * (1.0 / NDV) * (1.0 / NDV));
        }

        /// Range bounds on one column are left as they were: `x >= a AND
        /// x < b` narrows a range from both ends, and this change is only
        /// about equality and IN.
        #[test]
        fn range_bounds_on_one_column_are_estimated_as_before() {
            let lower = binary(x(), AstBinaryOp::GtEq, n(10));
            let upper = binary(x(), AstBinaryOp::Lt, n(20));
            let separate = rows(&filter(t(), lower.clone())) / ROWS
                * (rows(&filter(t(), upper.clone())) / ROWS)
                * ROWS;
            assert_rows(&filter(filter(t(), lower.clone()), upper.clone()), separate);
            assert_rows(
                &filter(t(), binary(lower, AstBinaryOp::And, upper)),
                separate,
            );
        }

        /// An equality next to a range bound on the same column multiplies
        /// as before too.
        #[test]
        fn an_equality_and_a_range_bound_are_estimated_as_before() {
            let lower = binary(x(), AstBinaryOp::GtEq, n(10));
            let separate = rows(&filter(t(), lower.clone())) / ROWS * (ROWS / NDV);
            assert_rows(&filter(filter(t(), lower), eq(x(), n(1))), separate);
        }

        /// q74 as it is really planned: the CTE says `d_year IN (2001,
        /// 2001 + 1)`, and nothing folds `2001 + 1` to a literal. A list
        /// item that reads no column is still a constant.
        #[test]
        fn an_in_list_of_constant_expressions_is_a_point_filter_too() {
            let one_plus_one = binary(n(1), AstBinaryOp::Plus, n(1));
            let list = PlanExpr::InList {
                expr: Box::new(cast(x())),
                list: vec![n(1), one_plus_one],
                negated: false,
                span: None,
            };
            let alone = rows(&filter(t(), eq(cast(x()), n(1))));
            assert_rows(
                &filter(filter(t(), list.clone()), eq(cast(x()), n(1))),
                alone,
            );
            assert_rows(&filter(filter(t(), eq(cast(x()), n(1))), list), alone);
        }

        /// The other half of q74: `d_year = 2001 + 1` pushed onto the same
        /// IN list.
        #[test]
        fn an_equality_with_a_constant_expression_is_a_point_filter_too() {
            let one_plus_one = || binary(n(1), AstBinaryOp::Plus, n(1));
            let list = PlanExpr::InList {
                expr: Box::new(x()),
                list: vec![n(1), one_plus_one()],
                negated: false,
                span: None,
            };
            let point = eq(x(), one_plus_one());
            let alone = rows(&filter(t(), point.clone()));
            let in_alone = rows(&filter(t(), list.clone()));
            assert_rows(&filter(filter(t(), list), point), alone.min(in_alone));
        }

        /// A list item that reads a column is not a constant: `x IN (1, y)`
        /// and `x = 1` keep multiplying, as do `x = y` and `x = 1`.
        #[test]
        fn a_list_item_or_operand_that_reads_a_column_still_multiplies() {
            let list = PlanExpr::InList {
                expr: Box::new(x()),
                list: vec![n(1), binary(y(), AstBinaryOp::Plus, n(1))],
                negated: false,
                span: None,
            };
            let separate = rows(&filter(t(), list.clone())) / ROWS * (ROWS / NDV);
            assert_rows(&filter(filter(t(), list), eq(x(), n(1))), separate);

            let on_y = eq(x(), binary(y(), AstBinaryOp::Plus, n(1)));
            let separate = rows(&filter(t(), on_y.clone())) / ROWS * (ROWS / NDV);
            assert_rows(&filter(filter(t(), on_y), eq(x(), n(1))), separate);
        }

        /// Point filters on one column whose literals share no value cannot
        /// both hold, so the filter returns no rows and is estimated at the
        /// one-row floor. Keeping the tighter of the two would estimate
        /// `x = 1 AND x = 2` like `x = 1`.
        #[test]
        fn two_different_literals_on_one_column_estimate_one_row() {
            let both = binary(eq(x(), n(1)), AstBinaryOp::And, eq(x(), n(2)));
            assert_rows(&filter(t(), both), 1.0);
            assert_rows(&filter(filter(t(), eq(x(), n(1))), eq(x(), n(2))), 1.0);
        }

        #[test]
        fn an_equality_outside_an_in_list_estimates_one_row() {
            let plan = filter(filter(t(), in_list(x(), &[1, 2])), eq(x(), n(3)));
            assert_rows(&plan, 1.0);
            let plan = filter(filter(t(), in_list(x(), &[1, 2])), in_list(x(), &[3, 4]));
            assert_rows(&plan, 1.0);
        }

        /// The floor holds above the contradiction too: a join over it is
        /// never estimated at zero rows.
        #[test]
        fn a_projection_over_a_contradiction_keeps_the_floor() {
            let both = binary(eq(x(), n(1)), AstBinaryOp::And, eq(x(), n(2)));
            let plan = LogicalPlan::Projection {
                input: Box::new(filter(t(), both)),
                exprs: vec![x()],
                schema: vec![ColumnInfo {
                    name: "x".into(),
                    data_type: DataType::Int64,
                    nullable: true,
                }],
            };
            assert_rows(&plan, 1.0);
        }

        /// The same filter twice is not a contradiction.
        #[test]
        fn the_same_equality_twice_keeps_its_estimate() {
            let plan = filter(filter(t(), eq(x(), n(1))), eq(x(), n(1)));
            assert_rows(&plan, ROWS / NDV);
        }

        /// Lists that share a value can both hold.
        #[test]
        fn overlapping_in_lists_keep_the_tighter_estimate() {
            let plan = filter(filter(t(), in_list(x(), &[1, 2])), in_list(x(), &[2, 3, 4]));
            assert_rows(&plan, 2.0 * ROWS / NDV);
        }

        /// `1` and `1.0` are the same number written as two literal types,
        /// so they are not told apart: the tighter estimate stays.
        #[test]
        fn literals_of_different_types_are_not_a_contradiction() {
            let one_float = lit(ScalarValue::Float64(1.0));
            let plan = filter(filter(t(), eq(x(), n(1))), eq(x(), one_float));
            assert_rows(&plan, ROWS / NDV);
        }

        /// A constant expression is not evaluated, so `x = 1` next to
        /// `x = 1 + 1` keeps the tighter estimate.
        #[test]
        fn a_constant_expression_is_not_compared_with_a_literal() {
            let one_plus_one = binary(n(1), AstBinaryOp::Plus, n(1));
            let plan = filter(filter(t(), eq(x(), n(1))), eq(x(), one_plus_one));
            let alone = rows(&filter(t(), eq(x(), n(1))));
            assert_rows(&plan, alone);
        }

        /// Different literals on different columns still multiply.
        #[test]
        fn different_literals_on_different_columns_still_multiply() {
            let plan = filter(filter(t(), eq(x(), n(1))), eq(y(), n(2)));
            assert_rows(&plan, ROWS * (1.0 / NDV) * (1.0 / NDV));
        }
    }

    mod aggregate_results_by_position {
        //! Two joined tables may both have a column named `id`. A position
        //! that ends at an aggregate result belongs to no table column, so
        //! the estimate must not borrow the statistics of a column that
        //! happens to share the result's name (#318).

        use super::*;

        /// orders.id: never NULL, 1 000 distinct values in 0..=1 000 000.
        /// refunds.id: 40 % NULL, 50 distinct values in 0..=100.
        fn catalog_stats() -> CatalogStats {
            let id = |ndv, null_fraction, max| ColumnStatistics {
                ndv: Some(ndv),
                null_fraction: Some(null_fraction),
                min_value: Some(ScalarValue::Int64(0)),
                max_value: Some(ScalarValue::Int64(max)),
            };
            let table = |rows, id: ColumnStatistics| TableStatistics {
                row_count: Some(rows),
                size_bytes: None,
                columns: HashMap::from([("id".to_string(), id)]),
            };
            let mut s = CatalogStats::new();
            s.insert(
                TableReference::table("orders"),
                table(1_000_000, id(1_000, 0.0, 1_000_000)),
            );
            s.insert(
                TableReference::table("refunds"),
                table(50_000, id(50, 0.4, 100)),
            );
            s
        }

        /// `orders JOIN refunds ON orders.id = refunds.order_id [AND extra]`.
        /// Output columns: 0 = orders.id, 1 = refunds.id, 2 = refunds.order_id.
        fn orders_refunds(join_type: JoinType, extra: Option<PlanExpr>) -> LogicalPlan {
            let keys = eq(col_expr(0, "id"), col_expr(2, "order_id"));
            let condition = match extra {
                Some(extra) => PlanExpr::BinaryOp {
                    left: Box::new(keys),
                    op: AstBinaryOp::And,
                    right: Box::new(extra),
                    span: None,
                },
                None => keys,
            };
            LogicalPlan::Join {
                left: Box::new(make_scan("orders", vec!["id"])),
                right: Box::new(make_scan("refunds", vec!["id", "order_id"])),
                join_type,
                condition: JoinCondition::On(condition),
                dynamic_filter_ids: Vec::new(),
            }
        }

        fn is_null(index: usize, column: &str) -> PlanExpr {
            PlanExpr::IsNull {
                expr: Box::new(col_expr(index, column)),
                span: None,
            }
        }

        /// The share of `input`'s rows that `predicate` is estimated to keep.
        fn kept(input: LogicalPlan, predicate: PlanExpr) -> f64 {
            let s = catalog_stats();
            let rows = estimated_cardinality(&input, &s);
            let filtered = LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
            estimated_cardinality(&filtered, &s) / rows
        }

        fn assert_share(got: f64, expected: f64, what: &str) {
            assert!(
                (got - expected).abs() <= expected * 0.02,
                "{what}: kept {got}, expected about {expected}"
            );
        }

        #[test]
        fn an_aggregate_result_does_not_borrow_a_same_named_columns_statistics() {
            // SELECT o.id, max(r.order_id) AS id ... GROUP BY o.id HAVING id IS NULL
            // (output 1): the result of max() is no table's `id`, so its NULL
            // share is the default, not orders.id's 0 %.
            let plan = LogicalPlan::Aggregate {
                input: Box::new(orders_refunds(JoinType::Inner, None)),
                group_by: vec![col_expr(0, "id")],
                aggr_exprs: vec![PlanExpr::Function {
                    name: "max".to_string(),
                    args: vec![col_expr(2, "order_id")],
                    distinct: false,
                    order_by: None,
                    span: None,
                }],
                schema: vec![col("id"), col("id")],
            };
            assert_share(
                kept(plan, is_null(1, "id")),
                selectivity::DEFAULT_NULL_SELECTIVITY,
                "max(refunds.order_id) IS NULL",
            );
        }

        #[test]
        fn a_window_result_does_not_borrow_a_same_named_columns_statistics() {
            // SELECT *, rank() OVER (ORDER BY r.order_id) AS id ...
            // WHERE id IS NULL (output 3, past the join's three columns):
            // the rank is no table's `id`, so its NULL share is the default,
            // not refunds.id's 40 % or orders.id's 0 %.
            let plan = LogicalPlan::Window {
                input: Box::new(orders_refunds(JoinType::Inner, None)),
                functions: vec![crate::plan::WindowFunctionDef {
                    name: "rank".to_string(),
                    args: vec![],
                    partition_by: vec![],
                    order_by: vec![crate::plan::SortExpr {
                        expr: col_expr(2, "order_id"),
                        asc: true,
                        nulls_first: false,
                    }],
                    frame: arneb_sql_parser::ast::WindowFrame::Range,
                    ignore_nulls: false,
                    distinct: false,
                    arg_order: vec![],
                    output_name: "id".to_string(),
                }],
            };
            assert_share(
                kept(plan.clone(), is_null(3, "id")),
                selectivity::DEFAULT_NULL_SELECTIVITY,
                "rank() IS NULL",
            );
            // An input column passed through the window keeps its own
            // statistics: refunds.id (output 1) is 40 % NULL.
            assert_share(kept(plan, is_null(1, "id")), 0.4, "refunds.id IS NULL");
        }
    }

    mod join_key_statistics_by_position {
        //! Both sides of `big.id = small.id` are named `id`. Each side's
        //! distinct count (or, without column statistics, its table's row
        //! count) must come from the table that side's column belongs to,
        //! found by position, not from the first table that has an `id`.

        use super::*;

        const BIG_ROWS: u64 = 1_000_000;
        const SMALL_ROWS: u64 = 1_000;

        /// Row counts only, as the Hive catalog reports them.
        fn row_counts() -> CatalogStats {
            let mut s = CatalogStats::new();
            s.insert(TableReference::table("big"), make_stats(BIG_ROWS));
            s.insert(TableReference::table("small"), make_stats(SMALL_ROWS));
            s
        }

        /// big.id has 1 000 000 distinct values, small.id has 1 000.
        fn with_distinct_counts() -> CatalogStats {
            let mut s = CatalogStats::new();
            s.insert(
                TableReference::table("big"),
                make_stats_with_col(BIG_ROWS, "id", BIG_ROWS),
            );
            s.insert(
                TableReference::table("small"),
                make_stats_with_col(SMALL_ROWS, "id", SMALL_ROWS),
            );
            s
        }

        fn join(left: LogicalPlan, right: LogicalPlan, on: PlanExpr) -> LogicalPlan {
            LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(on),
                dynamic_filter_ids: Vec::new(),
            }
        }

        fn big() -> LogicalPlan {
            make_scan("big", vec!["id", "v"])
        }

        fn small() -> LogicalPlan {
            make_scan("small", vec!["id"])
        }

        /// `big JOIN small ON big.id = small.id`: output 0 = big.id, 2 = small.id.
        fn big_then_small() -> LogicalPlan {
            join(big(), small(), eq(col_expr(0, "id"), col_expr(2, "id")))
        }

        /// `small JOIN big ON small.id = big.id`: output 0 = small.id, 1 = big.id.
        fn small_then_big() -> LogicalPlan {
            join(small(), big(), eq(col_expr(0, "id"), col_expr(1, "id")))
        }

        fn assert_about(got: f64, expected: f64, what: &str) {
            assert!(
                (got - expected).abs() <= expected * 0.02,
                "{what}: estimated {got}, expected about {expected}"
            );
        }

        // Every big row finds its one small row: the join returns about as
        // many rows as `big` has, whichever side is written first.

        #[test]
        fn without_column_statistics_each_key_is_bounded_by_its_own_table() {
            let s = row_counts();
            assert_about(
                estimated_cardinality(&big_then_small(), &s),
                BIG_ROWS as f64,
                "big JOIN small",
            );
            assert_about(
                estimated_cardinality(&small_then_big(), &s),
                BIG_ROWS as f64,
                "small JOIN big",
            );
        }

        #[test]
        fn with_column_statistics_each_key_uses_its_own_distinct_count() {
            // (1 000 000 x 1 000) / max(1 000 000, 1 000) = 1 000.
            let s = with_distinct_counts();
            assert_about(
                estimated_cardinality(&big_then_small(), &s),
                SMALL_ROWS as f64,
                "big JOIN small",
            );
            assert_about(
                estimated_cardinality(&small_then_big(), &s),
                SMALL_ROWS as f64,
                "small JOIN big",
            );
        }

        /// `(SELECT id AS k FROM small) s JOIN big ON s.k = big.id`: no table
        /// has a column named `k`, and position 0 is still small.id.
        #[test]
        fn a_renamed_key_is_still_bounded_by_its_table() {
            let renamed = LogicalPlan::Projection {
                input: Box::new(small()),
                exprs: vec![col_expr(0, "id")],
                schema: vec![col("k")],
            };
            let plan = join(renamed, big(), eq(col_expr(0, "k"), col_expr(1, "id")));
            assert_about(
                estimated_cardinality(&plan, &row_counts()),
                BIG_ROWS as f64,
                "row counts only",
            );
            assert_about(
                estimated_cardinality(&plan, &with_distinct_counts()),
                SMALL_ROWS as f64,
                "distinct counts",
            );
        }

        /// `(SELECT max(v) AS id FROM big GROUP BY id) m JOIN small ON m.id =
        /// small.id`, where output 1 of the aggregate is the result of max():
        /// it is no table's `id`, so only small.id (1 000 distinct values, one
        /// per row) says anything about the key, and every aggregate row is
        /// estimated to find its match. Borrowing big.id's 1 000 000 would
        /// cut the estimate a thousandfold.
        #[test]
        fn an_aggregate_result_named_like_a_key_borrows_no_tables_distinct_count() {
            let grouped = LogicalPlan::Aggregate {
                input: Box::new(big()),
                group_by: vec![col_expr(0, "id")],
                aggr_exprs: vec![PlanExpr::Function {
                    name: "max".to_string(),
                    args: vec![col_expr(1, "v")],
                    distinct: false,
                    order_by: None,
                    span: None,
                }],
                schema: vec![col("g"), col("id")],
            };
            let s = with_distinct_counts();
            let grouped_rows = estimated_cardinality(&grouped, &s);
            let plan = join(grouped, small(), eq(col_expr(1, "id"), col_expr(2, "id")));
            assert_about(
                estimated_cardinality(&plan, &s),
                grouped_rows,
                "max(big.v) = small.id",
            );
        }

        /// A self join: both keys are the same table's column, so the answer
        /// does not depend on which copy is looked at.
        #[test]
        fn a_self_join_estimate_is_unchanged() {
            let plan = join(big(), big(), eq(col_expr(0, "id"), col_expr(2, "id")));
            assert_about(
                estimated_cardinality(&plan, &row_counts()),
                BIG_ROWS as f64,
                "row counts only",
            );
            assert_about(
                estimated_cardinality(&plan, &with_distinct_counts()),
                BIG_ROWS as f64,
                "distinct counts",
            );
        }
    }
}
