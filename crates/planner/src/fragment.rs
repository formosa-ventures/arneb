//! Plan fragmentation for distributed execution.
//!
//! Splits an optimized [`LogicalPlan`] into distributable fragments separated
//! by exchange boundaries. Each fragment can execute independently on a worker.

use std::fmt;
use std::sync::OnceLock;

use arneb_common::identifiers::StageId;
use arneb_common::stack::with_planning_stack;
use arneb_common::types::{ColumnInfo, DataType};

use crate::analyzer::assign_dynamic_filter_ids::{assign_for_join, tag_probe_side_consumer};
use crate::dynamic_filter::DynamicFilterIdAllocator;
use crate::plan::{
    simple_column_projection_indices, DynamicFilterProducer, JoinCondition, LogicalPlan, PlanExpr,
};
use arneb_sql_parser::ast::BinaryOp;

// A.4 (2026-05-20): the property-derivation visitor lives in
// `crate::properties` and is used inside the `Join` arm below to skip
// redundant repartitions when a child fragment is already partitioned
// on the join key (possibly via column equivalence).

/// W3-Hash.4: Walk a JOIN's ON expression to find equi-key pairs that
/// split cleanly across the two inputs. Returns `(left_keys, right_keys)`
/// as 0-based column indices in each input's schema. The right indices
/// are returned RELATIVE to the right schema (after subtracting
/// `left_col_count`).
///
/// Returns `None` when the condition is `JoinCondition::None`, when no
/// pure column-to-column equality predicates appear, or when the
/// expression mixes residuals in a way we don't recognize. The fragmenter
/// uses this strictly as a hint: missing equi-keys just means "don't
/// partition this join".
pub(crate) fn extract_partitioning_equi_keys(
    condition: &JoinCondition,
    left_col_count: usize,
) -> Option<(Vec<usize>, Vec<usize>)> {
    let JoinCondition::On(expr) = condition else {
        return None;
    };
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    collect_equi_pairs(expr, left_col_count, &mut left_keys, &mut right_keys);
    if left_keys.is_empty() {
        None
    } else {
        Some((left_keys, right_keys))
    }
}

fn collect_equi_pairs(
    expr: &PlanExpr,
    left_col_count: usize,
    left_keys: &mut Vec<usize>,
    right_keys: &mut Vec<usize>,
) {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            collect_equi_pairs(left, left_col_count, left_keys, right_keys);
            collect_equi_pairs(right, left_col_count, left_keys, right_keys);
        }
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => {
            if let (PlanExpr::Column { index: l, .. }, PlanExpr::Column { index: r, .. }) =
                (left.as_ref(), right.as_ref())
            {
                if *l < left_col_count && *r >= left_col_count {
                    left_keys.push(*l);
                    right_keys.push(*r - left_col_count);
                } else if *r < left_col_count && *l >= left_col_count {
                    left_keys.push(*r);
                    right_keys.push(*l - left_col_count);
                }
            }
        }
        _ => {}
    }
}

fn extract_pure_equi_join_keys(
    condition: &JoinCondition,
    left_col_count: usize,
) -> Option<(Vec<usize>, Vec<usize>)> {
    let JoinCondition::On(expr) = condition else {
        return None;
    };
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    if collect_pure_equi_pairs(expr, left_col_count, &mut left_keys, &mut right_keys)
        && !left_keys.is_empty()
    {
        Some((left_keys, right_keys))
    } else {
        None
    }
}

fn collect_pure_equi_pairs(
    expr: &PlanExpr,
    left_col_count: usize,
    left_keys: &mut Vec<usize>,
    right_keys: &mut Vec<usize>,
) -> bool {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            collect_pure_equi_pairs(left, left_col_count, left_keys, right_keys)
                && collect_pure_equi_pairs(right, left_col_count, left_keys, right_keys)
        }
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => {
            if let (PlanExpr::Column { index: l, .. }, PlanExpr::Column { index: r, .. }) =
                (left.as_ref(), right.as_ref())
            {
                if *l < left_col_count && *r >= left_col_count {
                    left_keys.push(*l);
                    right_keys.push(*r - left_col_count);
                    return true;
                }
                if *r < left_col_count && *l >= left_col_count {
                    left_keys.push(*r);
                    right_keys.push(*l - left_col_count);
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

fn is_fold_safe_cast_projection(exprs: &[PlanExpr], schema: &[ColumnInfo]) -> bool {
    exprs.len() == schema.len()
        && exprs.iter().enumerate().all(|(i, expr)| match expr {
            PlanExpr::Column { index, .. } => *index == i,
            PlanExpr::Cast { expr, .. } => {
                matches!(expr.as_ref(), PlanExpr::Column { index, .. } if *index == i)
            }
            _ => false,
        })
}

fn starts_with_whole_input_operator(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Distinct { .. } => true,
        LogicalPlan::Projection { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. } => starts_with_whole_input_operator(input),
        LogicalPlan::UnionAll { inputs, .. } => inputs.iter().any(starts_with_whole_input_operator),
        _ => false,
    }
}

fn remap_fragment_partitioning_for_projection(
    partitioning: &PartitioningScheme,
    projection: &[usize],
) -> Option<PartitioningScheme> {
    match partitioning {
        PartitioningScheme::Hash {
            columns,
            partition_count,
        } => {
            let mut remapped = Vec::with_capacity(columns.len());
            for column in columns {
                remapped.push(
                    projection
                        .iter()
                        .position(|projected| projected == column)?,
                );
            }
            Some(PartitioningScheme::Hash {
                columns: remapped,
                partition_count: *partition_count,
            })
        }
        PartitioningScheme::RoundRobin => Some(PartitioningScheme::RoundRobin),
        PartitioningScheme::Single => Some(PartitioningScheme::Single),
        PartitioningScheme::Broadcast => Some(PartitioningScheme::Broadcast),
    }
}

fn fold_join_key_projection(
    plan: LogicalPlan,
    fragments: &mut [PlanFragment],
    keys: &[usize],
) -> LogicalPlan {
    if let [fragment] = fragments {
        let mapped_keys: Vec<Option<usize>> = keys.iter().copied().map(Some).collect();
        if let Some((stage_id, mapped_keys)) = join_keys_at_exchange(&plan, mapped_keys, false) {
            if fragment.id == stage_id
                && fragment.fragment_type != FragmentType::Fixed
                && (plan.schema().len() != fragment.root.schema().len()
                    || keys
                        .iter()
                        .zip(mapped_keys)
                        .any(|(&key, mapped)| mapped != Some(key)))
            {
                let schema = plan.schema();
                let source = std::mem::replace(&mut fragment.root, LogicalPlan::OneRow);
                fragment.root = replace_first_exchange_or_fallback(plan, stage_id, source);
                return LogicalPlan::ExchangeNode { stage_id, schema };
            }
        }
    }
    plan
}

fn join_keys_at_exchange(
    plan: &LogicalPlan,
    keys: Vec<Option<usize>>,
    saw_projection: bool,
) -> Option<(StageId, Vec<Option<usize>>)> {
    match plan {
        LogicalPlan::Projection { input, exprs, .. } => {
            let mapped = keys
                .into_iter()
                .map(|key| match key.and_then(|index| exprs.get(index)) {
                    Some(PlanExpr::Column { index, .. }) => Some(*index),
                    _ => None,
                })
                .collect();
            join_keys_at_exchange(input, mapped, true)
        }
        LogicalPlan::Filter { input, .. } => join_keys_at_exchange(input, keys, saw_projection),
        LogicalPlan::ExchangeNode { stage_id, .. } if saw_projection => Some((*stage_id, keys)),
        _ => None,
    }
}

#[cfg(test)]
static MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> =
    OnceLock::new();
#[cfg(test)]
static MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

#[cfg(test)]
struct MinimalJoinCarryFragmentFoldOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for MinimalJoinCarryFragmentFoldOverride {
    fn drop(&mut self) {
        *MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
fn set_minimal_join_carry_fragment_fold_for_test(
    enabled: bool,
) -> MinimalJoinCarryFragmentFoldOverride {
    let guard = MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_LOCK mutex poisoned");
    *MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    MinimalJoinCarryFragmentFoldOverride { _guard: guard }
}

fn minimal_join_carry_fragment_fold_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("MINIMAL_JOIN_CARRY_FRAGMENT_FOLD_TEST_OVERRIDE mutex poisoned")
        .as_ref()
    {
        return *override_value;
    }

    std::env::var("ARNEB_MINIMAL_JOIN_CARRY")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("on"))
        .unwrap_or(false)
}

fn broadcast_build_side_swap_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();

    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_BROADCAST_BUILD_SIDE_SWAP")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(true);
        tracing::info!(
            target: "arneb::config",
            broadcast_build_side_swap = enabled,
            "ARNEB_BROADCAST_BUILD_SIDE_SWAP effective value (default on; =0 to disable)"
        );
        enabled
    })
}

fn all_scans_have_row_count(plan: &LogicalPlan, stats: &crate::cost::CatalogStats) -> bool {
    match plan {
        LogicalPlan::TableScan { table, .. } => {
            stats.get(table).and_then(|s| s.row_count).is_some()
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Projection { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::RollupAggregate { input, .. }
        | LogicalPlan::PartialAggregate { input, .. }
        | LogicalPlan::FinalAggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::ProjectSet { input, .. }
        | LogicalPlan::AssignUniqueId { input, .. }
        | LogicalPlan::ScalarSubquery { subplan: input } => all_scans_have_row_count(input, stats),
        LogicalPlan::Join { left, right, .. }
        | LogicalPlan::SemiJoin { left, right, .. }
        | LogicalPlan::AntiJoin { left, right, .. }
        | LogicalPlan::Intersect { left, right }
        | LogicalPlan::Except { left, right } => {
            all_scans_have_row_count(left, stats) && all_scans_have_row_count(right, stats)
        }
        LogicalPlan::UnionAll { inputs } => inputs
            .iter()
            .all(|input| all_scans_have_row_count(input, stats)),
        LogicalPlan::CreateTableAsSelect { source, .. }
        | LogicalPlan::InsertInto { source, .. }
        | LogicalPlan::CreateView { plan: source, .. } => all_scans_have_row_count(source, stats),
        LogicalPlan::ExchangeNode { .. } => false,
        LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::OneRow
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DeleteFrom { .. }
        | LogicalPlan::DropView { .. } => true,
    }
}

fn partitioned_build_side_swap_estimates(
    left: &LogicalPlan,
    right: &LogicalPlan,
    stats: &crate::cost::CatalogStats,
) -> Option<(f64, f64)> {
    if !all_scans_have_row_count(left, stats) || !all_scans_have_row_count(right, stats) {
        return None;
    }
    let left_rows = crate::cost::estimated_cardinality(left, stats);
    let right_rows = crate::cost::estimated_cardinality(right, stats);
    if left_rows.is_finite()
        && right_rows.is_finite()
        && left_rows > 0.0
        && right_rows > 0.0
        && left_rows < right_rows
    {
        Some((left_rows, right_rows))
    } else {
        None
    }
}

#[cfg(test)]
static PARALLEL_FINAL_AGG_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> = OnceLock::new();
#[cfg(test)]
static PARALLEL_FINAL_AGG_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();
#[cfg(test)]
static PARTIAL_AGG_OVER_JOIN_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> =
    OnceLock::new();
#[cfg(test)]
static PARTIAL_AGG_OVER_JOIN_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

#[cfg(test)]
struct ParallelFinalAggOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for ParallelFinalAggOverride {
    fn drop(&mut self) {
        *PARALLEL_FINAL_AGG_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("PARALLEL_FINAL_AGG_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
fn set_parallel_final_agg_for_test(enabled: bool) -> ParallelFinalAggOverride {
    let guard = PARALLEL_FINAL_AGG_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("PARALLEL_FINAL_AGG_TEST_LOCK mutex poisoned");
    *PARALLEL_FINAL_AGG_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PARALLEL_FINAL_AGG_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    ParallelFinalAggOverride { _guard: guard }
}

fn parallel_final_agg_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = PARALLEL_FINAL_AGG_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PARALLEL_FINAL_AGG_TEST_OVERRIDE mutex poisoned")
        .as_ref()
    {
        return *override_value;
    }

    static ENABLED: OnceLock<bool> = OnceLock::new();

    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_PARALLEL_FINAL_AGG")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(true);
        tracing::info!(
            target: "arneb::config",
            parallel_final_agg = enabled,
            "ARNEB_PARALLEL_FINAL_AGG effective value (default on; =0 to disable)"
        );
        enabled
    })
}

#[cfg(test)]
struct PartialAggOverJoinOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for PartialAggOverJoinOverride {
    fn drop(&mut self) {
        *PARTIAL_AGG_OVER_JOIN_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("PARTIAL_AGG_OVER_JOIN_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
fn set_partial_agg_over_join_for_test(enabled: bool) -> PartialAggOverJoinOverride {
    let guard = PARTIAL_AGG_OVER_JOIN_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("PARTIAL_AGG_OVER_JOIN_TEST_LOCK mutex poisoned");
    *PARTIAL_AGG_OVER_JOIN_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PARTIAL_AGG_OVER_JOIN_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    PartialAggOverJoinOverride { _guard: guard }
}

#[cfg(test)]
static ROLLUP_PARTIAL_AGG_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> = OnceLock::new();
#[cfg(test)]
static ROLLUP_PARTIAL_AGG_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

#[cfg(test)]
struct RollupPartialAggOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for RollupPartialAggOverride {
    fn drop(&mut self) {
        *ROLLUP_PARTIAL_AGG_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("ROLLUP_PARTIAL_AGG_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
fn set_rollup_partial_agg_for_test(enabled: bool) -> RollupPartialAggOverride {
    let guard = ROLLUP_PARTIAL_AGG_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *ROLLUP_PARTIAL_AGG_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("ROLLUP_PARTIAL_AGG_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    RollupPartialAggOverride { _guard: guard }
}

/// `ARNEB_ROLLUP_PARTIAL_AGG` (default on; `=0` keeps every rollup level
/// over the raw rows in one task).
fn rollup_partial_agg_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = *ROLLUP_PARTIAL_AGG_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("ROLLUP_PARTIAL_AGG_TEST_OVERRIDE mutex poisoned")
    {
        return override_value;
    }

    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_ROLLUP_PARTIAL_AGG")
            .map(|v| v != "0")
            .unwrap_or(true);
        tracing::info!(
            target: "arneb::config",
            rollup_partial_agg = enabled,
            "ARNEB_ROLLUP_PARTIAL_AGG effective value (default on; =0 to run every rollup level over the raw rows in one task)"
        );
        enabled
    })
}

fn partial_agg_over_join_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = PARTIAL_AGG_OVER_JOIN_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PARTIAL_AGG_OVER_JOIN_TEST_OVERRIDE mutex poisoned")
        .as_ref()
    {
        return *override_value;
    }

    static ENABLED: OnceLock<bool> = OnceLock::new();

    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_PARTIAL_AGG_OVER_JOIN")
            .map(|v| v != "0")
            .unwrap_or(true);
        tracing::info!(
            target: "arneb::config",
            partial_agg_over_join = enabled,
            "ARNEB_PARTIAL_AGG_OVER_JOIN effective value (default on; =0 to keep the partial aggregate in its own fragment after a join)"
        );
        enabled
    })
}

#[cfg(test)]
static PARTITIONED_SEMI_JOIN_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> =
    OnceLock::new();
#[cfg(test)]
static PARTITIONED_SEMI_JOIN_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

#[cfg(test)]
struct PartitionedSemiJoinOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for PartitionedSemiJoinOverride {
    fn drop(&mut self) {
        *PARTITIONED_SEMI_JOIN_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("PARTITIONED_SEMI_JOIN_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
fn set_partitioned_semi_join_for_test(enabled: bool) -> PartitionedSemiJoinOverride {
    let guard = PARTITIONED_SEMI_JOIN_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("PARTITIONED_SEMI_JOIN_TEST_LOCK mutex poisoned");
    *PARTITIONED_SEMI_JOIN_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PARTITIONED_SEMI_JOIN_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    PartitionedSemiJoinOverride { _guard: guard }
}

fn partitioned_semi_join_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = PARTITIONED_SEMI_JOIN_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PARTITIONED_SEMI_JOIN_TEST_OVERRIDE mutex poisoned")
        .as_ref()
    {
        return *override_value;
    }

    partitioned_semi_join_config_enabled()
}

/// The production partitioned-semi-join setting, shared with logical planning.
/// Fragmenter-specific test overrides do not affect unrelated analyzer tests.
pub(crate) fn partitioned_semi_join_config_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();

    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_PARTITIONED_SEMI_JOIN")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(true);
        tracing::info!(
            target: "arneb::config",
            partitioned_semi_join = enabled,
            "ARNEB_PARTITIONED_SEMI_JOIN effective value (default on; =0 to disable hash-partitioned semi/anti joins)"
        );
        enabled
    })
}

#[cfg(test)]
static PROBE_SIDE_FILTER_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> = OnceLock::new();
#[cfg(test)]
static PROBE_SIDE_FILTER_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

#[cfg(test)]
struct ProbeSideFilterOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for ProbeSideFilterOverride {
    fn drop(&mut self) {
        *PROBE_SIDE_FILTER_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("PROBE_SIDE_FILTER_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
fn set_probe_side_filter_for_test(enabled: bool) -> ProbeSideFilterOverride {
    let guard = PROBE_SIDE_FILTER_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("PROBE_SIDE_FILTER_TEST_LOCK mutex poisoned");
    *PROBE_SIDE_FILTER_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PROBE_SIDE_FILTER_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    ProbeSideFilterOverride { _guard: guard }
}

/// `ARNEB_SEMI_PROBE_FILTER` (default on; `=0` disables): on the partitioned semi/anti
/// path, let a small probe side prune the build-side scan through a
/// reverse-direction dynamic filter. Works without the general distributed
/// dynamic-filter runtime (`ARNEB_DISTRIBUTED_DF`) and without
/// `ARNEB_BLOOM_DF`: large key sets are published as Bloom filters directly.
fn probe_side_filter_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = PROBE_SIDE_FILTER_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("PROBE_SIDE_FILTER_TEST_OVERRIDE mutex poisoned")
        .as_ref()
    {
        return *override_value;
    }

    static ENABLED: OnceLock<bool> = OnceLock::new();

    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_SEMI_PROBE_FILTER")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(true);
        tracing::info!(
            target: "arneb::config",
            semi_probe_filter = enabled,
            "ARNEB_SEMI_PROBE_FILTER effective value (default on; =0 to stop a small semi/anti probe side from pruning the build-side scan)"
        );
        enabled
    })
}

/// The probe side must be estimated at least this many times smaller than
/// the build side before a probe-side filter is attached: the build-side
/// scan waits for the whole probe side to drain, which only pays off when
/// the key set is small next to the rows it prunes.
const PROBE_SIDE_FILTER_MIN_RATIO: f64 = 4.0;

/// Minimum estimated build-side rows before a probe-side filter is attached.
/// The filter has a roughly fixed cost — the build scan waits for the probe
/// side to drain, plus a coordinator round trip — while what it saves grows
/// with the rows it keeps off the shuffle. Calibrated on local SF10: TPC-H
/// q22's 15M-row `orders` build lost ~0.15 s with the filter, q04's 30M-row
/// and q21's 60M-row `lineitem` builds gained 0.3 s and 2 s.
const PROBE_SIDE_FILTER_MIN_BUILD_ROWS: f64 = 20_000_000.0;

/// Maximum base-table rows the probe side may scan before it can publish.
/// The build-side scan waits for that drain (up to the dynamic-filter wait
/// timeout, 10 s by default), so a probe side that cannot finish within the
/// wait only costs time. Calibrated on two-worker clusters draining roughly
/// 10M rows/s: TPC-H q21's probe side (`lineitem ⋈ orders ⋈ supplier`)
/// scans 75M rows at SF10 and publishes within the wait, but 225M at SF30
/// and publishes 22–32 s in, after every `lineitem` scan has timed out.
const PROBE_SIDE_FILTER_MAX_PROBE_SCAN_ROWS: f64 = 100_000_000.0;

#[cfg(test)]
static SWAP_DF_REGEN_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> = OnceLock::new();
#[cfg(test)]
static SWAP_DF_REGEN_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

#[cfg(test)]
struct SwapDfRegenOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for SwapDfRegenOverride {
    fn drop(&mut self) {
        *SWAP_DF_REGEN_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("SWAP_DF_REGEN_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
fn set_swap_df_regen_for_test(enabled: bool) -> SwapDfRegenOverride {
    let guard = SWAP_DF_REGEN_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("SWAP_DF_REGEN_TEST_LOCK mutex poisoned");
    *SWAP_DF_REGEN_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("SWAP_DF_REGEN_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    SwapDfRegenOverride { _guard: guard }
}

fn swap_df_regen_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = SWAP_DF_REGEN_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("SWAP_DF_REGEN_TEST_OVERRIDE mutex poisoned")
        .as_ref()
    {
        return *override_value;
    }

    static ENABLED: OnceLock<bool> = OnceLock::new();

    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_SWAP_DF_REGEN").is_ok_and(|v| v == "1");
        tracing::info!(
            target: "arneb::config",
            ARNEB_SWAP_DF_REGEN = enabled,
            "broadcast build-side swap dynamic-filter regeneration configured"
        );
        enabled
    })
}

fn remap_swapped_join_column_index(
    old_left_width: usize,
    old_right_width: usize,
    x: usize,
) -> usize {
    if x < old_left_width {
        x + old_right_width
    } else {
        x - old_left_width
    }
}

fn remap_expr_for_swapped_join(
    expr: PlanExpr,
    old_left_width: usize,
    old_right_width: usize,
) -> PlanExpr {
    match expr {
        PlanExpr::Column { index, name, span } => PlanExpr::Column {
            index: remap_swapped_join_column_index(old_left_width, old_right_width, index),
            name,
            span,
        },
        PlanExpr::Literal { value, span } => PlanExpr::Literal { value, span },
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => PlanExpr::BinaryOp {
            left: Box::new(remap_expr_for_swapped_join(
                *left,
                old_left_width,
                old_right_width,
            )),
            op,
            right: Box::new(remap_expr_for_swapped_join(
                *right,
                old_left_width,
                old_right_width,
            )),
            span,
        },
        PlanExpr::UnaryOp { op, expr, span } => PlanExpr::UnaryOp {
            op,
            expr: Box::new(remap_expr_for_swapped_join(
                *expr,
                old_left_width,
                old_right_width,
            )),
            span,
        },
        PlanExpr::Function {
            name,
            args,
            distinct,
            order_by,
            span,
        } => PlanExpr::Function {
            order_by: crate::plan::SortExpr::map_exprs(order_by, &mut |e| {
                remap_expr_for_swapped_join(e, old_left_width, old_right_width)
            }),
            name,
            args: args
                .into_iter()
                .map(|arg| remap_expr_for_swapped_join(arg, old_left_width, old_right_width))
                .collect(),
            distinct,
            span,
        },
        PlanExpr::IsNull { expr, span } => PlanExpr::IsNull {
            expr: Box::new(remap_expr_for_swapped_join(
                *expr,
                old_left_width,
                old_right_width,
            )),
            span,
        },
        PlanExpr::IsNotNull { expr, span } => PlanExpr::IsNotNull {
            expr: Box::new(remap_expr_for_swapped_join(
                *expr,
                old_left_width,
                old_right_width,
            )),
            span,
        },
        PlanExpr::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => PlanExpr::Between {
            expr: Box::new(remap_expr_for_swapped_join(
                *expr,
                old_left_width,
                old_right_width,
            )),
            negated,
            low: Box::new(remap_expr_for_swapped_join(
                *low,
                old_left_width,
                old_right_width,
            )),
            high: Box::new(remap_expr_for_swapped_join(
                *high,
                old_left_width,
                old_right_width,
            )),
            span,
        },
        PlanExpr::InList {
            expr,
            list,
            negated,
            span,
        } => PlanExpr::InList {
            expr: Box::new(remap_expr_for_swapped_join(
                *expr,
                old_left_width,
                old_right_width,
            )),
            list: list
                .into_iter()
                .map(|item| remap_expr_for_swapped_join(item, old_left_width, old_right_width))
                .collect(),
            negated,
            span,
        },
        PlanExpr::ArrayContains {
            expr,
            array,
            negated,
            span,
        } => crate::map_array_contains(expr, array, negated, span, |e| {
            remap_expr_for_swapped_join(e, old_left_width, old_right_width)
        }),
        PlanExpr::ArrayElement(pair) => crate::map_array_element(pair, |e| {
            remap_expr_for_swapped_join(e, old_left_width, old_right_width)
        }),
        PlanExpr::GetField(pair) => crate::map_get_field(pair, |e| {
            remap_expr_for_swapped_join(e, old_left_width, old_right_width)
        }),
        PlanExpr::Array {
            elements,
            element_type,
            span,
        } => PlanExpr::Array {
            elements: elements
                .into_iter()
                .map(|item| remap_expr_for_swapped_join(item, old_left_width, old_right_width))
                .collect(),
            element_type,
            span,
        },
        PlanExpr::Cast {
            expr,
            data_type,
            span,
        } => PlanExpr::Cast {
            expr: Box::new(remap_expr_for_swapped_join(
                *expr,
                old_left_width,
                old_right_width,
            )),
            data_type,
            span,
        },
        PlanExpr::Wildcard => PlanExpr::Wildcard,
        PlanExpr::ScalarSubquery { subplan, span } => PlanExpr::ScalarSubquery { subplan, span },
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            span,
        } => PlanExpr::CaseExpr {
            operand: operand.map(|expr| {
                Box::new(remap_expr_for_swapped_join(
                    *expr,
                    old_left_width,
                    old_right_width,
                ))
            }),
            when_clauses: when_clauses
                .into_iter()
                .map(|(when, then)| {
                    (
                        remap_expr_for_swapped_join(when, old_left_width, old_right_width),
                        remap_expr_for_swapped_join(then, old_left_width, old_right_width),
                    )
                })
                .collect(),
            else_result: else_result.map(|expr| {
                Box::new(remap_expr_for_swapped_join(
                    *expr,
                    old_left_width,
                    old_right_width,
                ))
            }),
            span,
        },
        PlanExpr::Parameter {
            index,
            type_hint,
            span,
        } => PlanExpr::Parameter {
            index,
            type_hint,
            span,
        },
    }
}

fn remap_join_condition_for_swapped_join(
    condition: JoinCondition,
    old_left_width: usize,
    old_right_width: usize,
) -> JoinCondition {
    match condition {
        JoinCondition::On(expr) => JoinCondition::On(remap_expr_for_swapped_join(
            expr,
            old_left_width,
            old_right_width,
        )),
        JoinCondition::None => JoinCondition::None,
    }
}

#[derive(Clone)]
struct SwappedJoinOutputRestore {
    old_left_width: usize,
    old_right_width: usize,
    original_schema: Vec<ColumnInfo>,
}

fn restore_swapped_join_output(
    join_plan: LogicalPlan,
    restore: Option<&SwappedJoinOutputRestore>,
) -> LogicalPlan {
    let Some(restore) = restore else {
        return join_plan;
    };

    let mut exprs = Vec::with_capacity(restore.original_schema.len());
    for old_left_idx in 0..restore.old_left_width {
        let index = restore.old_right_width + old_left_idx;
        exprs.push(PlanExpr::Column {
            index,
            name: restore.original_schema[old_left_idx].name.clone(),
            span: None,
        });
    }
    for old_right_idx in 0..restore.old_right_width {
        let schema_idx = restore.old_left_width + old_right_idx;
        exprs.push(PlanExpr::Column {
            index: old_right_idx,
            name: restore.original_schema[schema_idx].name.clone(),
            span: None,
        });
    }

    LogicalPlan::Projection {
        input: Box::new(join_plan),
        exprs,
        schema: restore.original_schema.clone(),
    }
}

fn remove_dynamic_filter_consumers_for_join(
    plan: LogicalPlan,
    producers: &[DynamicFilterProducer],
) -> LogicalPlan {
    if producers.is_empty() {
        return plan;
    }
    use LogicalPlan as L;
    match plan {
        L::TableScan {
            table,
            schema,
            alias,
            properties,
            mut dynamic_filters_consumed,
        } => {
            dynamic_filters_consumed
                .retain(|consumer| !producers.iter().any(|producer| producer.id == consumer.id));
            L::TableScan {
                table,
                schema,
                alias,
                properties,
                dynamic_filters_consumed,
            }
        }
        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            exprs,
            schema,
        },
        L::Filter { input, predicate } => L::Filter {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            predicate,
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } => L::Join {
            left: Box::new(remove_dynamic_filter_consumers_for_join(*left, producers)),
            right: Box::new(remove_dynamic_filter_consumers_for_join(*right, producers)),
            join_type,
            condition,
            dynamic_filter_ids,
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } => L::RollupAggregate {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            limit,
            offset,
        },
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            analyze,
        },
        L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::PartialAggregate {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::FinalAggregate {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        } => L::SemiJoin {
            left: Box::new(remove_dynamic_filter_consumers_for_join(*left, producers)),
            right: Box::new(remove_dynamic_filter_consumers_for_join(*right, producers)),
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        },
        L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        } => L::AntiJoin {
            left: Box::new(remove_dynamic_filter_consumers_for_join(*left, producers)),
            right: Box::new(remove_dynamic_filter_consumers_for_join(*right, producers)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(remove_dynamic_filter_consumers_for_join(
                *subplan, producers,
            )),
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs
                .into_iter()
                .map(|input| remove_dynamic_filter_consumers_for_join(input, producers))
                .collect(),
        },
        L::Distinct { input } => L::Distinct {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(remove_dynamic_filter_consumers_for_join(*left, producers)),
            right: Box::new(remove_dynamic_filter_consumers_for_join(*right, producers)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(remove_dynamic_filter_consumers_for_join(*left, producers)),
            right: Box::new(remove_dynamic_filter_consumers_for_join(*right, producers)),
        },
        L::CreateTable {
            name,
            schema,
            if_not_exists,
        } => L::CreateTable {
            name,
            schema,
            if_not_exists,
        },
        L::DropTable { name, if_exists } => L::DropTable { name, if_exists },
        L::CreateTableAsSelect { name, source } => L::CreateTableAsSelect {
            name,
            source: Box::new(remove_dynamic_filter_consumers_for_join(*source, producers)),
        },
        L::InsertInto {
            table,
            planned,
            source,
        } => L::InsertInto {
            table,
            planned,
            source: Box::new(remove_dynamic_filter_consumers_for_join(*source, producers)),
        },
        L::DeleteFrom {
            table,
            predicate,
            keep,
        } => L::DeleteFrom {
            table,
            predicate,
            keep,
        },
        L::CreateView { name, view, plan } => L::CreateView {
            name,
            view,
            plan: Box::new(remove_dynamic_filter_consumers_for_join(*plan, producers)),
        },
        L::DropView { name, if_exists } => L::DropView { name, if_exists },
        L::Window { input, functions } => L::Window {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => LogicalPlan::rebuild_project_set(
            Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            srfs,
            schema,
        ),
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(remove_dynamic_filter_consumers_for_join(*input, producers)),
            id_column,
        },
        L::ExchangeNode { stage_id, schema } => L::ExchangeNode { stage_id, schema },
        L::OneRow => L::OneRow,
        L::EmptyRelation { .. } => plan,
    }
}

fn remove_dynamic_filter_consumers_from_fragment(
    fragment: &mut PlanFragment,
    producers: &[DynamicFilterProducer],
) {
    if producers.is_empty() {
        return;
    }
    let root = std::mem::replace(&mut fragment.root, LogicalPlan::OneRow);
    fragment.root = remove_dynamic_filter_consumers_for_join(root, producers);
    for source in &mut fragment.source_fragments {
        remove_dynamic_filter_consumers_from_fragment(source, producers);
    }
}

fn simple_column_index(expr: &PlanExpr) -> Option<usize> {
    match expr {
        PlanExpr::Column { index, .. } => Some(*index),
        _ => None,
    }
}

fn peel_identity_projections_to_aggregate(
    plan: &LogicalPlan,
) -> Option<(&LogicalPlan, &[PlanExpr])> {
    match plan {
        LogicalPlan::Projection { input, exprs, .. }
            if projection_is_identity(exprs, input.schema().len()) =>
        {
            peel_identity_projections_to_aggregate(input)
        }
        LogicalPlan::Aggregate { group_by, .. }
        | LogicalPlan::PartialAggregate { group_by, .. }
        | LogicalPlan::FinalAggregate { group_by, .. } => Some((plan, group_by)),
        _ => None,
    }
}

fn projection_is_identity(exprs: &[PlanExpr], input_width: usize) -> bool {
    exprs.len() == input_width
        && exprs.iter().enumerate().all(
            |(expected, expr)| matches!(expr, PlanExpr::Column { index, .. } if *index == expected),
        )
}

// ===========================================================================
// PartitioningScheme
// ===========================================================================

/// How data is redistributed between fragments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitioningScheme {
    /// All data goes to a single node (gather).
    Single,
    /// Data is hash-partitioned by the given column indices into
    /// `partition_count` output streams.
    Hash {
        columns: Vec<usize>,
        partition_count: usize,
    },
    /// Data is distributed evenly across nodes.
    RoundRobin,
    /// Data is replicated to all nodes.
    Broadcast,
}

impl PartitioningScheme {
    /// Number of output partitions this scheme produces. Used by the coord
    /// to decide how many parallel tasks to launch for the consumer stage.
    pub fn partition_count(&self) -> usize {
        match self {
            Self::Single | Self::RoundRobin | Self::Broadcast => 1,
            Self::Hash {
                partition_count, ..
            } => *partition_count,
        }
    }

    /// Returns true if this partitioning's columns form a (set-wise) subset
    /// of `required`. Equivalent to: "if my data is hashed on my columns,
    /// are rows that share the same `required` values guaranteed to colocate?"
    ///
    /// Subset (not equality) is the right rule: `Hash([a])` colocates rows
    /// matching on `(a, b)` as well, because matching on `(a, b)` implies
    /// matching on `a`. Used by the property-derivation pass (A.3) to decide
    /// whether a `RepartitionExec` is redundant.
    ///
    /// Vendor-port of `Partitioning::is_partitioned_on` semantics from
    /// DataFusion (Apache-2.0) — see attribution on [`Distribution`].
    pub fn is_partitioned_on(&self, required: &[usize]) -> bool {
        match self {
            Self::Hash { columns, .. } => columns.iter().all(|c| required.contains(c)),
            _ => false,
        }
    }

    /// Returns true if this partitioning satisfies the given `required`
    /// input distribution. Used by the property-derivation pass to decide
    /// whether an upstream `RepartitionExec` is needed.
    ///
    /// Semantics tuned to arneb's distributed model (where a downstream
    /// `HashPartitioned` consumer is scheduled as N parallel tasks):
    /// - `Unspecified` is satisfied by anything.
    /// - `SinglePartition` requires exactly one non-replicated stream
    ///   (`Single`, or `Hash{..,n=1}`).
    /// - `HashPartitioned(cols)` requires a multi-partition `Hash` whose
    ///   columns are a subset of `cols` ([`Self::is_partitioned_on`]).
    ///   Single-partition producers cannot fan out to N hash-partitioned
    ///   consumer tasks without an intermediate repartition step, so they
    ///   do *not* satisfy.
    pub fn satisfy(&self, required: &Distribution) -> bool {
        match required {
            Distribution::Unspecified => true,
            Distribution::SinglePartition => {
                matches!(self, Self::Single)
                    || matches!(
                        self,
                        Self::Hash {
                            partition_count: 1,
                            ..
                        }
                    )
            }
            Distribution::HashPartitioned(cols) => match self {
                Self::Hash {
                    partition_count, ..
                } if *partition_count > 1 => self.is_partitioned_on(cols),
                _ => false,
            },
        }
    }
}

impl fmt::Display for PartitioningScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Single => write!(f, "SINGLE"),
            Self::Hash {
                columns,
                partition_count,
            } => write!(f, "HASH({columns:?}, n={partition_count})"),
            Self::RoundRobin => write!(f, "ROUND_ROBIN"),
            Self::Broadcast => write!(f, "BROADCAST"),
        }
    }
}

// ===========================================================================
// Distribution
// ===========================================================================
//
// Vendor-port of `datafusion-physical-expr::Distribution`, adapted to
// arneb's column-index representation. Apache-2.0 attribution:
//   https://github.com/apache/datafusion/blob/main/datafusion/physical-expr/src/partitioning.rs
//
// Why vendor instead of `cargo add datafusion-physical-expr`:
//   - DataFusion's `EnforceDistribution` rule requires their `ExecutionPlan`
//     trait, which arneb does not implement.
//   - DF 53.x pins arrow 56; arneb is on arrow 54.
//   - The DF trait surface has broken 7+ times in 18 months; a thin local
//     copy isolates arneb from upstream churn.
//
// Differences from DF:
//   - `Vec<usize>` column indices instead of `Vec<Arc<dyn PhysicalExpr>>`;
//     matches arneb's existing `PartitioningScheme::Hash` shape.

/// Distribution requirements that a plan node imposes on its input(s).
///
/// Produced by `ExecutionPlan::required_input_distribution()` (analogue
/// to come in A.3); consumed by the property-derivation pass to decide
/// whether to insert a `RepartitionExec` between operators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Distribution {
    /// No specific distribution required — any partitioning works.
    Unspecified,
    /// All input data must arrive on a single (non-replicated) partition.
    SinglePartition,
    /// Rows that share the same value on the given column indices must be
    /// colocated on the same partition. Indices are 0-based into the input
    /// schema.
    HashPartitioned(Vec<usize>),
}

impl fmt::Display for Distribution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unspecified => write!(f, "UNSPECIFIED"),
            Self::SinglePartition => write!(f, "SINGLE"),
            Self::HashPartitioned(cols) => write!(f, "HASH({cols:?})"),
        }
    }
}

// ===========================================================================
// FragmentType
// ===========================================================================

/// Classification of a plan fragment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FragmentType {
    /// Reads from a data source (leaf fragment).
    Source,
    /// Runs as a single instance (e.g., final aggregation, coordinator output).
    Fixed,
    /// Distributed by hash partitioning.
    HashPartitioned,
    /// Distributed round-robin.
    RoundRobin,
}

impl fmt::Display for FragmentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source => write!(f, "SOURCE"),
            Self::Fixed => write!(f, "FIXED"),
            Self::HashPartitioned => write!(f, "HASH_PARTITIONED"),
            Self::RoundRobin => write!(f, "ROUND_ROBIN"),
        }
    }
}

// ===========================================================================
// PlanFragment
// ===========================================================================

/// A distributable unit of a query plan.
///
/// Each fragment contains a sub-tree of the logical plan that can execute
/// on a single node. Exchange boundaries separate fragments.
#[derive(Debug, Clone)]
pub struct PlanFragment {
    /// Unique stage identifier.
    pub id: StageId,
    /// Classification of this fragment.
    pub fragment_type: FragmentType,
    /// The root logical plan node for this fragment.
    pub root: LogicalPlan,
    /// How this fragment's output is partitioned.
    pub output_partitioning: PartitioningScheme,
    /// Child fragments that feed into this fragment via exchanges.
    pub source_fragments: Vec<PlanFragment>,
}

impl fmt::Display for PlanFragment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Fragment[id={}, type={}, output={}, sources={}]",
            self.id,
            self.fragment_type,
            self.output_partitioning,
            self.source_fragments.len()
        )
    }
}

// ===========================================================================
// QueryStage
// ===========================================================================

/// Scheduling metadata for a fragment.
#[derive(Debug, Clone)]
pub struct QueryStage {
    /// The fragment to execute.
    pub fragment: PlanFragment,
    /// Desired parallelism (number of tasks).
    pub parallelism: usize,
}

// ===========================================================================
// PlanFragmenter
// ===========================================================================

/// Splits an optimized logical plan into a tree of fragments.
///
/// Rules:
/// - Each `TableScan` becomes a SOURCE fragment.
/// - Each side of a `Join` becomes a separate fragment (exchange boundary).
/// - `Aggregate` is split into PartialAggregate + Exchange + FinalAggregate.
/// - The root fragment is FIXED (coordinator output).
///
/// A2.2 (2026-05-28): when `broadcast_max_build_bytes` is `Some(n)` AND
/// `stats` is `Some(_)`, the Join arm checks whether the right (build)
/// child's estimated output size fits within `n` bytes. If yes, the
/// right child fragment's `output_partitioning` is set to
/// `PartitioningScheme::Broadcast` instead of `Hash`, and the join
/// remains a parallel HashPartitioned fragment whose tasks each
/// subscribe to the full right via a `BroadcastOutputBuffer`.
/// Default target rows per hash partition (`dist-adaptive-partition`). 4M is
/// large enough that SF1-scale joins still resolve to the 2-partition floor
/// (no behaviour change at small scale) while SF30-class intermediates
/// (~90M rows) fan out to ~23 partitions. Overridable via
/// `ARNEB_HASH_PARTITION_TARGET_ROWS`.
pub const DEFAULT_HASH_PARTITION_TARGET_ROWS: u64 = 4_000_000;

/// Default cap on the adaptive hash-partition count
/// (`ARNEB_MAX_HASH_PARTITIONS`). Bounds per-query fan-out so a bad estimate
/// cannot create thousands of tiny partitions.
///
/// PARKED at 2 (= effectively N=2 everywhere, the historical fixed fan-out)
/// until `dist-mxn-nested-joins` makes N>2 correct for nested joins. Without
/// that fix, fanning out past 2 drops rows from nested multi-way joins
/// (q09/q05 undercount, q07/q08 "partition already consumed"). Note: a high
/// `ARNEB_HASH_PARTITION_TARGET_ROWS` alone does NOT keep N=2 — nested-join
/// cardinality estimates explode — so the cap is the safe parking knob. Flip
/// this to a real cap (e.g. 64) once nested-join N>2 is correct.
pub const DEFAULT_MAX_HASH_PARTITIONS: usize = 2;

/// Diagnostic-only: short label for a plan node, used by `[BCASTTRACE]`.
fn plan_kind_label(plan: &LogicalPlan) -> String {
    match plan {
        LogicalPlan::TableScan {
            table, properties, ..
        } => format!("TableScan({})", crate::scan_name(table, properties)),
        LogicalPlan::ExchangeNode { stage_id, .. } => format!("ExchangeNode(stage={stage_id:?})"),
        LogicalPlan::Projection { input, .. } => format!("Projection<{}>", plan_kind_label(input)),
        LogicalPlan::Filter { input, .. } => format!("Filter<{}>", plan_kind_label(input)),
        LogicalPlan::Join { .. } => "Join".to_string(),
        LogicalPlan::FinalAggregate { .. } => "FinalAggregate".to_string(),
        LogicalPlan::PartialAggregate { .. } => "PartialAggregate".to_string(),
        other => format!("{:?}", std::mem::discriminant(other)),
    }
}

/// Where the root fragment's plan should run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum RootPlacement {
    /// Only per-row work over its exchanges: cheap on the coordinator.
    Light,
    /// A join, aggregation, sort, window or set operation: run it on a
    /// worker.
    Offload,
    /// Scans a table, writes data or explains: stays on the coordinator,
    /// whose catalogs and data sources the plan was registered against.
    Pinned,
}

/// Classify the root fragment's plan (down to its exchanges); the most
/// restrictive node wins.
fn root_placement(plan: &LogicalPlan) -> RootPlacement {
    use LogicalPlan as L;
    let own = match plan {
        L::ExchangeNode { .. }
        | L::EmptyRelation { .. }
        | L::OneRow
        | L::Projection { .. }
        | L::Filter { .. }
        | L::Limit { .. }
        | L::UnionAll { .. }
        | L::ProjectSet { .. }
        | L::AssignUniqueId { .. } => RootPlacement::Light,
        L::Join { .. }
        | L::SemiJoin { .. }
        | L::AntiJoin { .. }
        | L::Aggregate { .. }
        | L::RollupAggregate { .. }
        | L::PartialAggregate { .. }
        | L::FinalAggregate { .. }
        | L::Sort { .. }
        | L::Distinct { .. }
        | L::Intersect { .. }
        | L::Except { .. }
        | L::Window { .. } => RootPlacement::Offload,
        L::TableScan { .. }
        | L::Explain { .. }
        | L::ScalarSubquery { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::CreateTableAsSelect { .. }
        | L::InsertInto { .. }
        | L::DeleteFrom { .. }
        | L::CreateView { .. }
        | L::DropView { .. } => return RootPlacement::Pinned,
    };
    let children: Vec<&LogicalPlan> = match plan {
        L::Projection { input, .. }
        | L::Filter { input, .. }
        | L::Limit { input, .. }
        | L::ProjectSet { input, .. }
        | L::AssignUniqueId { input, .. }
        | L::Aggregate { input, .. }
        | L::RollupAggregate { input, .. }
        | L::PartialAggregate { input, .. }
        | L::FinalAggregate { input, .. }
        | L::Sort { input, .. }
        | L::Distinct { input }
        | L::Window { input, .. } => vec![input],
        L::Join { left, right, .. }
        | L::SemiJoin { left, right, .. }
        | L::AntiJoin { left, right, .. }
        | L::Intersect { left, right }
        | L::Except { left, right } => vec![left, right],
        L::UnionAll { inputs } => inputs.iter().collect(),
        _ => Vec::new(),
    };
    children
        .into_iter()
        .map(root_placement)
        .fold(own, std::cmp::max)
}

pub struct PlanFragmenter {
    next_stage_id: u32,
    swap_df_allocator: DynamicFilterIdAllocator,
    broadcast_max_build_bytes: Option<usize>,
    stats: Option<std::sync::Arc<crate::cost::CatalogStats>>,
    /// Live cluster worker count, used by the adaptive partition rule.
    /// Default 1 → the rule floors at 2 (old fixed behaviour) unless stats
    /// raise it. Set by the coordinator from the node registry.
    worker_count: usize,
    /// Target rows per hash partition (`dist-adaptive-partition`).
    hash_partition_target_rows: u64,
    /// Cap on the adaptive hash-partition count.
    max_hash_partitions: usize,
    /// Internal, per-recursion override used when a SemiJoin/AntiJoin build is
    /// a high-cardinality aggregate and `ARNEB_PARTITIONED_SEMI_JOIN` is on.
    force_parallel_final_agg: bool,
    join_child: bool,
    /// Move the root fragment's work to a single-task worker stage, so the
    /// coordinator only gathers the result (see
    /// [`Self::with_coordinator_offload`]).
    offload_coordinator_work: bool,
}

impl PlanFragmenter {
    /// Creates a new fragmenter with broadcast disabled (default).
    pub fn new() -> Self {
        Self {
            next_stage_id: 0,
            swap_df_allocator: DynamicFilterIdAllocator::new_starting_at(1_000_000),
            broadcast_max_build_bytes: None,
            stats: None,
            worker_count: 1,
            hash_partition_target_rows: DEFAULT_HASH_PARTITION_TARGET_ROWS,
            max_hash_partitions: DEFAULT_MAX_HASH_PARTITIONS,
            force_parallel_final_agg: false,
            join_child: false,
            offload_coordinator_work: false,
        }
    }

    /// When `true`, a root fragment that does real work (a join, an
    /// aggregation, a sort, a window, a set operation) is moved into a
    /// single-task `Fixed` fragment that runs on a worker, and the
    /// coordinator's root becomes a bare exchange over it. This keeps
    /// data-heavy operators off the coordinator, which also plans queries,
    /// serves clients and receives heartbeats (Trino's
    /// `node-scheduler.include-coordinator=false`). A root that only
    /// projects, filters or limits its exchanges stays on the coordinator,
    /// as does one that scans a table or writes data. Root work that reads
    /// only an INTERSECT or EXCEPT runs in the set operation's own
    /// single-task fragment instead of a new one. Default `false`.
    pub fn with_coordinator_offload(mut self, enabled: bool) -> Self {
        self.offload_coordinator_work = enabled;
        self
    }

    /// `dist-adaptive-partition`: set the live cluster worker count, a floor
    /// for the adaptive hash-partition fan-out (every worker gets work).
    pub fn with_worker_count(mut self, workers: usize) -> Self {
        self.worker_count = workers;
        self
    }

    /// The worker count the fan-out is sized for.
    pub fn worker_count(&self) -> usize {
        self.worker_count
    }

    /// `dist-adaptive-partition`: set the partition-count policy knobs
    /// (target rows-per-partition + a hard cap). Resolved by the server from
    /// `ARNEB_HASH_PARTITION_TARGET_ROWS` / `ARNEB_MAX_HASH_PARTITIONS`.
    pub fn with_partition_policy(mut self, target_rows: u64, max_partitions: usize) -> Self {
        self.hash_partition_target_rows = target_rows;
        self.max_hash_partitions = max_partitions;
        self
    }

    /// A2.2 (2026-05-28): set the broadcast-eligibility cap. `Some(n)`
    /// enables the Join arm to mark builds smaller than `n` bytes for
    /// `PartitioningScheme::Broadcast`. `None` (default) preserves the
    /// pre-A2.2 W3-Hash α-model behaviour.
    pub fn with_broadcast_threshold(mut self, bytes: Option<usize>) -> Self {
        self.broadcast_max_build_bytes = bytes;
        self
    }

    /// A2.2: attach the per-query `CatalogStats` snapshot used by the
    /// broadcast decision's `estimated_bytes` call. Without stats the
    /// broadcast check degrades to default row-count estimates from
    /// `cost::DEFAULT_TABLE_SIZE`, which is usually too coarse — most
    /// real builds either look way too big (skipped) or too small
    /// (false-positive broadcast); the wrapper passes `None` from the
    /// fragmenter in unit tests where stats are unavailable.
    pub fn with_stats(mut self, stats: Option<std::sync::Arc<crate::cost::CatalogStats>>) -> Self {
        self.stats = stats;
        self
    }

    /// A2.2: returns true when `(threshold, stats)` are both configured
    /// AND the plan's estimated output bytes fit within the cap.
    /// The Join arm calls this on the right (build) subtree before
    /// deciding to mark it broadcast.
    ///
    /// N3 fix (2026-05-28): the caller MUST pass the *original* (un-split)
    /// right subtree. After `self.split(*right)` runs, the right plan
    /// becomes a bare `ExchangeNode` placeholder for which
    /// `estimated_cardinality` returns `DEFAULT_TABLE_SIZE` (10 000),
    /// causing nearly every right side to look broadcast-eligible
    /// regardless of actual size.
    ///
    /// A build that fits the flat cap must ALSO show that replicating it
    /// (`build_bytes * worker_count`) is no more expensive than shuffling
    /// `probe_plan` (`probe_bytes`). A flat cap alone can't separate two
    /// builds of nearly the same size whose correct broadcast decisions are
    /// opposite (q02's ~253 MB partsupp must not broadcast; q08's ~300 MB
    /// orders must).
    fn is_broadcast_eligible(&self, build_plan: &LogicalPlan, probe_plan: &LogicalPlan) -> bool {
        let Some(threshold) = self.broadcast_max_build_bytes else {
            return false;
        };
        let Some(stats) = self.stats.as_deref() else {
            return false;
        };
        let build_bytes = crate::cost::estimated_bytes(build_plan, stats);
        let probe_bytes = crate::cost::estimated_bytes(probe_plan, stats);
        let verdict = build_bytes <= threshold
            && (build_bytes as u64).saturating_mul(self.worker_count.max(1) as u64)
                <= probe_bytes as u64;
        if std::env::var("ARNEB_TRACE_FRAGMENTS")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(false)
        {
            eprintln!(
                "[BCASTTRACE] verdict={verdict} workers={} \
build_bytes={build_bytes} probe_bytes={probe_bytes} build_root={} probe_root={}",
                self.worker_count,
                plan_kind_label(build_plan),
                plan_kind_label(probe_plan),
            );
        }
        verdict
    }

    fn high_cardinality_aggregate_build(
        &self,
        build_plan: &LogicalPlan,
        build_key_index: usize,
    ) -> bool {
        let Some(stats) = self.stats.as_deref() else {
            return false;
        };
        let Some((aggregate_plan, group_by)) = peel_identity_projections_to_aggregate(build_plan)
        else {
            return false;
        };
        if build_key_index >= group_by.len()
            || simple_column_index(&group_by[build_key_index]).is_none()
        {
            return false;
        }

        let estimated_groups = crate::cost::estimated_cardinality(aggregate_plan, stats);
        estimated_groups > self.hash_partition_target_rows as f64
    }

    /// Attaches a reverse-direction dynamic filter to a partitioned
    /// semi/anti join when its build (right) side is estimated large and its
    /// probe (left) side much smaller: tags the scan under `right_fragment` as
    /// the consumer, and returns the producer for the join's
    /// `probe_side_filter_ids`. The join tasks publish a Domain of their
    /// left keys, so the right scan drops rows that cannot match before
    /// they are shuffled. Returns no producer when the gate is off, stats
    /// are missing, the ratio is not met, the probe side scans too much to
    /// publish within the wait, or the key does not trace to a scan.
    fn attach_probe_side_filter(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        left_key_index: usize,
        right_key_index: usize,
        right_fragment: &mut PlanFragment,
    ) -> Vec<DynamicFilterProducer> {
        if !probe_side_filter_enabled() {
            return Vec::new();
        }
        let Some(stats) = self.stats.as_deref() else {
            return Vec::new();
        };
        let left_rows = crate::cost::estimated_cardinality(left, stats);
        let right_rows = crate::cost::estimated_cardinality(right, stats);
        let left_scanned_rows = crate::cost::total_scanned_rows(left, stats);
        let attach = left_rows.is_finite()
            && right_rows.is_finite()
            && right_rows >= PROBE_SIDE_FILTER_MIN_BUILD_ROWS
            && left_rows * PROBE_SIDE_FILTER_MIN_RATIO < right_rows
            && left_scanned_rows <= PROBE_SIDE_FILTER_MAX_PROBE_SCAN_ROWS;
        tracing::info!(
            target: "arneb::planner",
            left_rows,
            right_rows,
            left_scanned_rows,
            attach,
            "partitioned semi/anti probe-side filter decision"
        );
        if !attach {
            return Vec::new();
        }
        let column_name = right_fragment
            .root
            .schema()
            .get(right_key_index)
            .map(|c| c.name.clone())
            .unwrap_or_default();
        let id = self.swap_df_allocator.allocate();
        let root = std::mem::replace(&mut right_fragment.root, LogicalPlan::OneRow);
        match tag_probe_side_consumer(root, right_key_index, id, column_name.clone()) {
            Ok(tagged) => {
                right_fragment.root = tagged;
                vec![DynamicFilterProducer {
                    id,
                    build_index: right_key_index,
                    probe_index: left_key_index,
                    column_name,
                }]
            }
            Err(untagged) => {
                right_fragment.root = untagged;
                Vec::new()
            }
        }
    }

    /// Lets a partitioned anti join's build-side scan subscribe to the
    /// probe-side filter its left input already publishes, when that left
    /// input is a partitioned semi join keyed on the same column (TPC-H q21:
    /// `NOT EXISTS l3` over `EXISTS l2`). The semi join's left keys are a
    /// superset of the anti join's left keys, so the filter stays exact, and
    /// it resolves as soon as the semi join's left drains — the anti join's
    /// build scan then runs alongside the semi join's instead of after it.
    /// Returns false (and tags nothing) when the shape does not match.
    fn inherit_probe_side_filter(
        left_fragment: &PlanFragment,
        left_key_index: usize,
        right_key_index: usize,
        right_fragment: &mut PlanFragment,
    ) -> bool {
        if !probe_side_filter_enabled() {
            return false;
        }
        // A semi join's output is its left input, so the anti join's left key
        // column is the semi join's left column at the same index.
        let LogicalPlan::SemiJoin {
            probe_side_filter_ids,
            ..
        } = &left_fragment.root
        else {
            return false;
        };
        let Some(producer) = probe_side_filter_ids
            .iter()
            .find(|p| p.probe_index == left_key_index)
        else {
            return false;
        };
        let column_name = right_fragment
            .root
            .schema()
            .get(right_key_index)
            .map(|c| c.name.clone())
            .unwrap_or_default();
        let root = std::mem::replace(&mut right_fragment.root, LogicalPlan::OneRow);
        match tag_probe_side_consumer(root, right_key_index, producer.id, column_name) {
            Ok(tagged) => {
                right_fragment.root = tagged;
                true
            }
            Err(untagged) => {
                right_fragment.root = untagged;
                false
            }
        }
    }

    fn next_id(&mut self) -> StageId {
        let id = StageId(self.next_stage_id);
        self.next_stage_id += 1;
        id
    }

    fn isolate_whole_input_join_child(
        &mut self,
        plan: LogicalPlan,
        fragments: Vec<PlanFragment>,
    ) -> (LogicalPlan, Vec<PlanFragment>) {
        if fragments.is_empty() || !starts_with_whole_input_operator(&plan) {
            return (plan, fragments);
        }
        self.split_fixed(plan, fragments)
    }

    fn split_fixed(
        &mut self,
        plan: LogicalPlan,
        fragments: Vec<PlanFragment>,
    ) -> (LogicalPlan, Vec<PlanFragment>) {
        let schema = plan.schema();
        let fragment = PlanFragment {
            id: self.next_id(),
            fragment_type: FragmentType::Fixed,
            root: plan,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: fragments,
        };
        let exchange = LogicalPlan::ExchangeNode {
            stage_id: fragment.id,
            schema,
        };
        (exchange, vec![fragment])
    }

    /// Fragments the given logical plan into a tree of [`PlanFragment`]s.
    pub fn fragment(&mut self, plan: LogicalPlan) -> PlanFragment {
        with_planning_stack(|| self.fragment_plan(plan))
    }

    fn fragment_plan(&mut self, plan: LogicalPlan) -> PlanFragment {
        // Pre-fragmentation: decompose AVG into SUM/COUNT so AVG-bearing
        // aggregates become decomposable and split into Partial+Final
        // (workers emit O(groups) partial rows, not O(input) raw rows).
        let plan = rewrite_avg_for_split(plan);
        let (root_plan, source_fragments) = self.split(plan);
        let mut root = PlanFragment {
            id: self.next_id(),
            fragment_type: FragmentType::Fixed,
            root: root_plan,
            output_partitioning: PartitioningScheme::Single,
            source_fragments,
        };
        // dist-mxn-nested-joins: make every connected hash-exchange chain share
        // one `partition_count` so the M==N invariant holds at every boundary.
        // No-op at the historical fixed N=2 (already uniform).
        normalize_chain_partition_counts(&mut root);
        if self.offload_coordinator_work {
            root = self.offload_root_work(root);
        }
        root
    }

    /// The root fragment with its work moved to a worker stage, when
    /// [`root_placement`] says it holds work that may run there.
    fn offload_root_work(&mut self, mut root: PlanFragment) -> PlanFragment {
        if root.source_fragments.is_empty() || root_placement(&root.root) != RootPlacement::Offload
        {
            return root;
        }
        // The root reads only a set operation's single-task fragment: its
        // work (an ORDER BY, say) runs in that task, instead of a second
        // single-task stage the whole set-op result would move to first.
        if let [set_op] = root.source_fragments.as_mut_slice() {
            if is_single_task_set_op(set_op) {
                let plan = std::mem::replace(&mut root.root, LogicalPlan::OneRow);
                let fused;
                (root.root, fused) = fuse_over_fragment(plan, set_op);
                if fused {
                    return root;
                }
            }
        }
        let schema = root.root.schema();
        let stage = PlanFragment {
            id: self.next_id(),
            fragment_type: FragmentType::Fixed,
            root: std::mem::replace(&mut root.root, LogicalPlan::OneRow),
            output_partitioning: PartitioningScheme::Single,
            source_fragments: std::mem::take(&mut root.source_fragments),
        };
        root.root = LogicalPlan::ExchangeNode {
            stage_id: stage.id,
            schema,
        };
        root.source_fragments = vec![stage];
        root
    }

    /// Recursively split the plan. Returns (local plan, child fragments).
    fn split(&mut self, plan: LogicalPlan) -> (LogicalPlan, Vec<PlanFragment>) {
        self.split_with_parent_aggregate_projection(plan, None)
    }

    /// Out of line so the recursive `split` frame stays small.
    #[inline(never)]
    fn split_project_set(
        &mut self,
        input: LogicalPlan,
        srfs: Vec<(crate::plan::SrfKind, PlanExpr)>,
        schema: Vec<ColumnInfo>,
    ) -> (LogicalPlan, Vec<PlanFragment>) {
        let (input_plan, frags) = self.split(input);
        (
            LogicalPlan::rebuild_project_set(Box::new(input_plan), srfs, schema),
            frags,
        )
    }

    fn split_join_child(&mut self, plan: LogicalPlan) -> (LogicalPlan, Vec<PlanFragment>) {
        let previous = self.join_child;
        self.join_child = true;
        let result = self.split(plan);
        self.join_child = previous;
        result
    }

    fn split_set_op(
        &mut self,
        left: LogicalPlan,
        right: LogicalPlan,
        build: impl FnOnce(Box<LogicalPlan>, Box<LogicalPlan>) -> LogicalPlan,
    ) -> (LogicalPlan, Vec<PlanFragment>) {
        // Both inputs end in the set operation's single task, whatever reads
        // its result: a join or semi join above it must not shape them (a
        // parallel final aggregate, a fixed stage for a union's literal
        // branch), as in `split_rollup_aggregate`.
        let join_child = std::mem::replace(&mut self.join_child, false);
        let force_parallel_final_agg = std::mem::replace(&mut self.force_parallel_final_agg, false);
        let (left, mut fragments) = self.split(left);
        let (right, right_fragments) = self.split(right);
        self.join_child = join_child;
        self.force_parallel_final_agg = force_parallel_final_agg;
        fragments.extend(right_fragments);
        let plan = build(Box::new(left), Box::new(right));
        if fragments.is_empty() && !self.join_child {
            return (plan, fragments);
        }
        // Both complete inputs must meet in one task, even under a distributed join.
        self.split_fixed(plan, fragments)
    }

    fn split_union_all(&mut self, inputs: Vec<LogicalPlan>) -> (LogicalPlan, Vec<PlanFragment>) {
        let mut local_inputs = Vec::new();
        let mut fragments = Vec::new();
        let mut source_inputs = Vec::new();
        let mut source_fragments = Vec::new();
        let mut source_position = 0;
        let mut has_local_branch = false;

        for input in inputs {
            let (plan, mut children) = self.split(input);
            if let [source] = children.as_mut_slice() {
                if source.fragment_type == FragmentType::Source
                    && source.output_partitioning == PartitioningScheme::RoundRobin
                    && source
                        .source_fragments
                        .iter()
                        .all(|child| child.output_partitioning == PartitioningScheme::Broadcast)
                {
                    if let Some(root) =
                        inline_source_exchange(plan.clone(), source.id, &source.root)
                    {
                        if source_inputs.is_empty() {
                            source_position = local_inputs.len();
                        }
                        source_inputs.push(root);
                        source_fragments.append(&mut source.source_fragments);
                        continue;
                    }
                }
            }
            has_local_branch |= children.is_empty();
            local_inputs.push(plan);
            fragments.extend(children);
        }

        if !source_inputs.is_empty() {
            let root = LogicalPlan::UnionAll {
                inputs: source_inputs,
            };
            let id = self.next_id();
            let exchange = LogicalPlan::ExchangeNode {
                stage_id: id,
                schema: root.schema(),
            };
            fragments.push(PlanFragment {
                id,
                fragment_type: FragmentType::Source,
                root,
                output_partitioning: PartitioningScheme::RoundRobin,
                source_fragments,
            });
            if local_inputs.is_empty() {
                return (exchange, fragments);
            }
            // The first union input supplies its output column names.
            local_inputs.insert(source_position, exchange);
        }
        let union = LogicalPlan::UnionAll {
            inputs: local_inputs,
        };
        // A branch without a producer emits its rows in every task running the union.
        if has_local_branch && (self.join_child || !fragments.is_empty()) {
            return self.split_fixed(union, fragments);
        }
        (union, fragments)
    }

    /// Recursively split the plan. `parent_aggregate_projection` is populated
    /// only when this node is an Aggregate directly under a Projection, so the
    /// PFA split can preserve projection-required aggregate output ordering.
    fn split_with_parent_aggregate_projection(
        &mut self,
        plan: LogicalPlan,
        parent_aggregate_projection: Option<&[PlanExpr]>,
    ) -> (LogicalPlan, Vec<PlanFragment>) {
        if let Some(normalized) = crate::topn::topn_below_projection(&plan) {
            return self.split(normalized);
        }
        if let Some(topn) = crate::topn::scan_topn(&plan) {
            let id = self.next_id();
            let exchange = LogicalPlan::ExchangeNode {
                stage_id: id,
                schema: plan.schema(),
            };
            // Keep the global TopN above the exchange. The source can decline
            // pushdown, and a parent filter or aggregate must see the limited rows.
            let root = LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(exchange),
                    order_by: topn.order_by.to_vec(),
                }),
                limit: Some(topn.limit),
                offset: None,
            };
            return (
                root,
                vec![PlanFragment {
                    id,
                    fragment_type: FragmentType::Source,
                    root: plan,
                    output_partitioning: PartitioningScheme::Single,
                    source_fragments: vec![],
                }],
            );
        }
        match plan {
            LogicalPlan::Intersect { left, right } => {
                self.split_set_op(*left, *right, |left, right| LogicalPlan::Intersect {
                    left,
                    right,
                })
            }
            LogicalPlan::Except { left, right } => {
                self.split_set_op(*left, *right, |left, right| LogicalPlan::Except {
                    left,
                    right,
                })
            }
            // Eager aggregation can introduce a worker-local SUM before a join.
            // Its groups need no exchange: the outer SUM merges them after the join.
            LogicalPlan::PartialAggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            } => {
                let (input, mut fragments) = self.split(*input);
                let aggregate = |input| LogicalPlan::PartialAggregate {
                    input: Box::new(input),
                    group_by,
                    aggr_exprs,
                    schema: schema.clone(),
                };
                if let (LogicalPlan::ExchangeNode { stage_id, .. }, [source]) =
                    (&input, fragments.as_mut_slice())
                {
                    if *stage_id == source.id
                        && source.fragment_type == FragmentType::Source
                        && source.output_partitioning == PartitioningScheme::RoundRobin
                    {
                        let root = std::mem::replace(&mut source.root, LogicalPlan::OneRow);
                        source.root = aggregate(root);
                        return (
                            LogicalPlan::ExchangeNode {
                                stage_id: *stage_id,
                                schema,
                            },
                            fragments,
                        );
                    }
                }
                (aggregate(input), fragments)
            }
            LogicalPlan::UnionAll { inputs } => self.split_union_all(inputs),
            LogicalPlan::Distinct { input } => {
                let (input, fragments) = self.split(*input);
                (
                    LogicalPlan::Distinct {
                        input: Box::new(input),
                    },
                    fragments,
                )
            }
            LogicalPlan::TableScan {
                table,
                schema,
                alias,
                properties,
                dynamic_filters_consumed,
            } => {
                // TableScan becomes a SOURCE fragment. Preserve any
                // cross-fragment dynamic-filter consumer annotations
                // assigned by `AssignDynamicFilterIds`; the worker
                // that runs this fragment needs to know which DFs to
                // await before scan rows are read.
                let scan_plan = LogicalPlan::TableScan {
                    table: table.clone(),
                    schema: schema.clone(),
                    alias: alias.clone(),
                    properties: properties.clone(),
                    dynamic_filters_consumed: dynamic_filters_consumed.clone(),
                };
                let fragment = PlanFragment {
                    id: self.next_id(),
                    fragment_type: FragmentType::Source,
                    root: scan_plan,
                    output_partitioning: PartitioningScheme::RoundRobin,
                    source_fragments: vec![],
                };
                // Replace with an ExchangeNode placeholder in the parent.
                let exchange = LogicalPlan::ExchangeNode {
                    stage_id: fragment.id,
                    schema: schema.clone(),
                };
                (exchange, vec![fragment])
            }

            LogicalPlan::Filter { input, predicate } => {
                let (input_plan, mut frags) = self.split(*input);
                // W1 MVP push-down: when the filter sits directly above
                // a `TableScan` source fragment, fold it into the worker
                // task so the worker emits already-filtered rows. Without
                // this every worker ships the full table to the coord,
                // which then OOMs on multi-join queries (Q05/Q07/Q09/…)
                // because the coord buffers the full lineitem/orders/etc.
                // The exchange schema is preserved (Filter is a row-mask,
                // not a projection), so the upstream `ExchangeNode` and
                // any column-index baked into the coord plan stay valid.
                if let LogicalPlan::ExchangeNode { stage_id, .. } = &input_plan {
                    if frags.len() == 1 && frags[0].id == *stage_id {
                        let mut scan_frag = frags.pop().unwrap();
                        scan_frag.root = LogicalPlan::Filter {
                            input: Box::new(scan_frag.root),
                            predicate,
                        };
                        return (input_plan, vec![scan_frag]);
                    }
                }
                if let LogicalPlan::Projection {
                    input: proj_input,
                    exprs,
                    schema,
                } = &input_plan
                {
                    if let LogicalPlan::ExchangeNode { stage_id, .. } = proj_input.as_ref() {
                        if frags.len() == 1 && frags[0].id == *stage_id {
                            let partitioning = minimal_join_carry_fragment_fold_enabled()
                                .then(|| simple_column_projection_indices(exprs))
                                .flatten()
                                .and_then(|indices| {
                                    remap_fragment_partitioning_for_projection(
                                        &frags[0].output_partitioning,
                                        &indices,
                                    )
                                });
                            if is_fold_safe_cast_projection(exprs, schema) || partitioning.is_some()
                            {
                                let mut scan_frag = frags.pop().unwrap();
                                scan_frag.root = LogicalPlan::Filter {
                                    input: Box::new(LogicalPlan::Projection {
                                        input: Box::new(scan_frag.root),
                                        exprs: exprs.clone(),
                                        schema: schema.clone(),
                                    }),
                                    predicate,
                                };
                                if let Some(partitioning) = partitioning {
                                    scan_frag.output_partitioning = partitioning;
                                }
                                let new_exchange = LogicalPlan::ExchangeNode {
                                    stage_id: *stage_id,
                                    schema: schema.clone(),
                                };
                                return (new_exchange, vec![scan_frag]);
                            }
                        }
                    }
                }
                (
                    LogicalPlan::Filter {
                        input: Box::new(input_plan),
                        predicate,
                    },
                    frags,
                )
            }

            LogicalPlan::Projection {
                input,
                exprs,
                schema,
            } => {
                let parent_aggregate_projection =
                    matches!(input.as_ref(), LogicalPlan::Aggregate { .. })
                        .then_some(exprs.as_slice());
                let (input_plan, mut frags) = self
                    .split_with_parent_aggregate_projection(*input, parent_aggregate_projection);
                if parent_aggregate_projection.is_none()
                    && minimal_join_carry_fragment_fold_enabled()
                {
                    if let LogicalPlan::ExchangeNode { stage_id, .. } = &input_plan {
                        if frags.len() == 1 && frags[0].id == *stage_id {
                            if let Some(indices) = simple_column_projection_indices(&exprs) {
                                if let Some(partitioning) =
                                    remap_fragment_partitioning_for_projection(
                                        &frags[0].output_partitioning,
                                        &indices,
                                    )
                                {
                                    let mut fragment = frags.pop().unwrap();
                                    fragment.root = LogicalPlan::Projection {
                                        input: Box::new(fragment.root),
                                        exprs,
                                        schema: schema.clone(),
                                    };
                                    fragment.output_partitioning = partitioning;
                                    let exchange = LogicalPlan::ExchangeNode {
                                        stage_id: *stage_id,
                                        schema,
                                    };
                                    return (exchange, vec![fragment]);
                                }
                            }
                        }
                    }
                }
                (
                    LogicalPlan::Projection {
                        input: Box::new(input_plan),
                        exprs,
                        schema,
                    },
                    frags,
                )
            }

            LogicalPlan::Sort { input, order_by } => {
                let (input_plan, frags) = self.split(*input);
                (
                    LogicalPlan::Sort {
                        input: Box::new(input_plan),
                        order_by,
                    },
                    frags,
                )
            }

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => {
                let (input_plan, frags) = self.split(*input);
                (
                    LogicalPlan::Limit {
                        input: Box::new(input_plan),
                        limit,
                        offset,
                    },
                    frags,
                )
            }

            plan @ LogicalPlan::Join { .. } => self.split_join(plan),

            plan @ LogicalPlan::SemiJoin { .. } => self.split_semi_join(plan),

            plan @ LogicalPlan::AntiJoin { .. } => self.split_anti_join(plan),

            plan @ LogicalPlan::Aggregate { .. } => {
                self.split_aggregate(plan, parent_aggregate_projection)
            }

            plan @ LogicalPlan::RollupAggregate { .. } => self.split_rollup_aggregate(plan),

            // Like a plain Projection: evaluated in its input's fragment.
            LogicalPlan::ProjectSet {
                input,
                srfs,
                schema,
            } => self.split_project_set(*input, srfs, schema),

            LogicalPlan::Window { input, functions } => {
                let (input_plan, input_frags) = self.split(*input);
                let window_plan = LogicalPlan::Window {
                    input: Box::new(input_plan),
                    functions,
                };

                // A window must see every row of each of its partitions, so
                // it always runs in its own single-task fragment that gathers
                // its whole input. Left in place, an ancestor (e.g. a hash
                // partitioned join) could fold it into a multi-task fragment
                // where each task sees only a slice of a window partition.
                let output_schema = window_plan.schema();
                let window_fragment = PlanFragment {
                    id: self.next_id(),
                    fragment_type: FragmentType::Fixed,
                    root: window_plan,
                    output_partitioning: PartitioningScheme::Single,
                    source_fragments: input_frags,
                };
                let exchange = LogicalPlan::ExchangeNode {
                    stage_id: window_fragment.id,
                    schema: output_schema,
                };
                (exchange, vec![window_fragment])
            }

            LogicalPlan::Explain { input, analyze } => {
                let (input_plan, frags) = self.split(*input);
                (
                    LogicalPlan::Explain {
                        input: Box::new(input_plan),
                        analyze,
                    },
                    frags,
                )
            }

            // Pass through nodes that don't need fragmentation.
            other => (other, vec![]),
        }
    }

    // The large arms of `split_with_parent_aggregate_projection` live in their
    // own functions so each level of that recursion only reserves the stack of
    // the arm it takes. Unoptimized builds otherwise reserve every arm's locals
    // in one frame, and deep plans (TPC-DS q39b) overflow a 2 MiB thread stack.
    fn split_join(&mut self, plan: LogicalPlan) -> (LogicalPlan, Vec<PlanFragment>) {
        let LogicalPlan::Join {
            left,
            right,
            join_type,
            mut condition,
            mut dynamic_filter_ids,
        } = plan
        else {
            unreachable!("split_join is only called on a Join")
        };
        let mut left_input = *left;
        let mut right_input = *right;
        let mut restore_swapped_output = None;

        // N3 fix (2026-05-28): capture the UN-SPLIT right plan
        // for the broadcast eligibility check. After
        // `self.split(*right)` runs, `right_plan` becomes a
        // bare `ExchangeNode` placeholder pointing at the
        // newly created child fragment, and
        // `estimated_cardinality(ExchangeNode)` always returns
        // `DEFAULT_TABLE_SIZE` (10000) — so `is_broadcast_eligible`
        // was passing for nearly every right side regardless
        // of actual size, including 60 M-row filtered lineitem
        // in Q14/Q19. Cloning the boxed right is cheap (a
        // LogicalPlan tree is a handful of nodes).
        let mut original_right_for_broadcast = right_input.clone();
        // dist-adaptive-partition: same trap — the adaptive count must
        // estimate cardinality from the UN-SPLIT subtrees. After split,
        // `left_plan`/`right_plan` are bare `ExchangeNode` placeholders
        // whose `estimated_cardinality` is `DEFAULT_TABLE_SIZE` (10000),
        // which would pin the fan-out to the worker-count floor.
        let mut original_left_for_estimate = left_input.clone();

        if broadcast_build_side_swap_enabled()
            && matches!(join_type, arneb_sql_parser::ast::JoinType::Inner)
            && self.broadcast_max_build_bytes.is_some()
            && self.stats.is_some()
            && !self
                .is_broadcast_eligible(&original_right_for_broadcast, &original_left_for_estimate)
            && self
                .is_broadcast_eligible(&original_left_for_estimate, &original_right_for_broadcast)
        {
            let old_left_width = original_left_for_estimate.schema().len();
            let old_right_width = original_right_for_broadcast.schema().len();
            if let Some((left_keys, right_keys)) =
                extract_partitioning_equi_keys(&condition, old_left_width)
            {
                let original_schema = {
                    let mut schema = original_left_for_estimate.schema();
                    schema.extend(original_right_for_broadcast.schema());
                    schema
                };
                std::mem::swap(&mut left_input, &mut right_input);
                std::mem::swap(
                    &mut original_left_for_estimate,
                    &mut original_right_for_broadcast,
                );
                left_input =
                    remove_dynamic_filter_consumers_for_join(left_input, &dynamic_filter_ids);
                right_input =
                    remove_dynamic_filter_consumers_for_join(right_input, &dynamic_filter_ids);
                condition = remap_join_condition_for_swapped_join(
                    condition,
                    old_left_width,
                    old_right_width,
                );
                let _swapped_left_keys = right_keys;
                let _swapped_right_keys = left_keys;
                dynamic_filter_ids.clear();
                let regen_enabled = swap_df_regen_enabled();
                tracing::debug!(
                        "fragment_join_branch=swap df_regen={regen_enabled} old_left_width={old_left_width} old_right_width={old_right_width}"
                    );
                if regen_enabled {
                    let regenerated_join = assign_for_join(
                        left_input,
                        right_input,
                        join_type,
                        condition,
                        &self.swap_df_allocator,
                    );
                    let LogicalPlan::Join {
                        left,
                        right,
                        condition: regenerated_condition,
                        dynamic_filter_ids: regenerated_dynamic_filter_ids,
                        ..
                    } = regenerated_join
                    else {
                        unreachable!("assign_for_join always returns a Join");
                    };
                    left_input = *left;
                    right_input = *right;
                    condition = regenerated_condition;
                    dynamic_filter_ids = regenerated_dynamic_filter_ids;
                }
                restore_swapped_output = Some(SwappedJoinOutputRestore {
                    old_left_width,
                    old_right_width,
                    original_schema,
                });
            }
        }

        // Preserve an eligible broadcast build before considering a row-based swap.
        if restore_swapped_output.is_none()
            && matches!(join_type, arneb_sql_parser::ast::JoinType::Inner)
            && self.stats.is_some()
            && !self
                .is_broadcast_eligible(&original_right_for_broadcast, &original_left_for_estimate)
        {
            let old_left_width = original_left_for_estimate.schema().len();
            let old_right_width = original_right_for_broadcast.schema().len();
            let pure_equi = extract_pure_equi_join_keys(&condition, old_left_width).is_some();
            let estimates = self.stats.as_deref().and_then(|stats| {
                partitioned_build_side_swap_estimates(
                    &original_left_for_estimate,
                    &original_right_for_broadcast,
                    stats,
                )
            });
            if pure_equi {
                if let Some((left_rows, right_rows)) = estimates {
                    let original_schema = {
                        let mut schema = original_left_for_estimate.schema();
                        schema.extend(original_right_for_broadcast.schema());
                        schema
                    };
                    std::mem::swap(&mut left_input, &mut right_input);
                    std::mem::swap(
                        &mut original_left_for_estimate,
                        &mut original_right_for_broadcast,
                    );
                    left_input =
                        remove_dynamic_filter_consumers_for_join(left_input, &dynamic_filter_ids);
                    right_input =
                        remove_dynamic_filter_consumers_for_join(right_input, &dynamic_filter_ids);
                    condition = remap_join_condition_for_swapped_join(
                        condition,
                        old_left_width,
                        old_right_width,
                    );
                    dynamic_filter_ids.clear();
                    restore_swapped_output = Some(SwappedJoinOutputRestore {
                        old_left_width,
                        old_right_width,
                        original_schema,
                    });
                    tracing::info!(
                        target: "arneb::planner",
                        left_rows,
                        right_rows,
                        "partitioned build-side swap applied"
                    );
                }
            }
        }

        let (left_plan, left_frags) = self.split_join_child(left_input);
        let (right_plan, right_frags) = self.split_join_child(right_input);
        // Only introduce a boundary when the original join would run
        // in several tasks (or be folded into a multi-task probe).
        // A fixed join can safely read the whole-input operator in
        // its own fragment, and must retain that plan shape.
        let single_frags = left_frags.len() == 1 && right_frags.len() == 1;
        let would_partition = single_frags
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed
            && left_plan.schema().len() == left_frags[0].root.schema().len()
            && right_plan.schema().len() == right_frags[0].root.schema().len()
            && extract_partitioning_equi_keys(&condition, left_plan.schema().len()).is_some();
        let would_inline = matches!(join_type, arneb_sql_parser::ast::JoinType::Inner)
            && single_frags
            && matches!(
                left_frags[0].fragment_type,
                FragmentType::HashPartitioned | FragmentType::Source
            )
            && self
                .is_broadcast_eligible(&original_right_for_broadcast, &original_left_for_estimate);
        let (mut left_plan, mut left_frags) = if would_partition || would_inline {
            self.isolate_whole_input_join_child(left_plan, left_frags)
        } else {
            (left_plan, left_frags)
        };
        let broadcast_build = self
            .is_broadcast_eligible(&original_right_for_broadcast, &original_left_for_estimate)
            && !matches!(
                join_type,
                arneb_sql_parser::ast::JoinType::Right | arneb_sql_parser::ast::JoinType::Full
            );
        // A build-side swap can put the union on the right of the inlined join.
        let inline_build_union = would_inline && matches!(right_plan, LogicalPlan::UnionAll { .. });
        let (mut right_plan, mut right_frags) =
            if inline_build_union || (would_partition && !broadcast_build) {
                self.isolate_whole_input_join_child(right_plan, right_frags)
            } else {
                (right_plan, right_frags)
            };

        // Broadcast v2b (2026-06-03): INLINE a broadcast-build join
        // into the probe fragment when the probe is already a
        // partitioned (N-task) fragment. The probe keeps its
        // partitioning (a broadcast build needs no colocation), so
        // there is NO probe re-hash and NO new probe stage — a
        // left-deep chain of broadcast joins collapses into ONE
        // probe fragment with sibling Broadcast build sources.
        // Mirrors Trino's REPLICATE exchange not cutting the probe
        // fragment (`PlanFragmenter.visitExchange`), confirmed by
        // 2026-06-03 cross-engine research. This eliminates BOTH
        // the per-level probe re-shuffle (q09's ~50 GB) AND the
        // per-level re-partition+rebuild barrier (the
        // first_batch≈elapsed serialization), since the small
        // broadcast build has a fast barrier and the probe streams
        // straight through.
        //
        // Gate: only when the probe child is ALREADY HashPartitioned
        // (multi-task). For a bare-scan probe, inlining would
        // serialize the join to one task — those fall through to the
        // v2a path below (re-hash probe N-way, broadcast build, N
        // parallel join tasks), which keeps parallelism without the
        // q14-style serial-probe regression. INNER/LEFT only (the
        // probe is the left side; broadcast preserves its
        // partitioning for these — research-confirmed). Dormant
        // unless `broadcast_max_build_bytes` + `stats` are set.
        if matches!(join_type, arneb_sql_parser::ast::JoinType::Inner)
            && left_frags.len() == 1
            && right_frags.len() == 1
            && matches!(
                left_frags[0].fragment_type,
                FragmentType::HashPartitioned | FragmentType::Source
            )
            && self
                .is_broadcast_eligible(&original_right_for_broadcast, &original_left_for_estimate)
        {
            let mut build_frag = right_frags.pop().unwrap();
            build_frag.output_partitioning = PartitioningScheme::Broadcast;
            // Push the join INTO the probe fragment. Its root
            // becomes Join(probe_root, ExchangeNode(build)); the
            // build joins as a sibling source. output_partitioning
            // and fragment_type are UNCHANGED — broadcast preserves
            // the probe's existing N-way partitioning, so the next
            // join up still sees an N-partition exchange.
            let probe_id = left_frags[0].id;
            let scan_root = std::mem::replace(&mut left_frags[0].root, LogicalPlan::OneRow);
            let mut probe_root = replace_first_exchange_or_fallback(left_plan, probe_id, scan_root);
            let mut build_plan = right_plan;
            let regen_enabled = swap_df_regen_enabled();
            tracing::debug!(
                    "fragment_join_branch=v2b_inline df_regen={regen_enabled} probe_fragment={} build_fragment={}",
                    left_frags[0].id,
                    build_frag.id
                );
            if regen_enabled {
                probe_root =
                    remove_dynamic_filter_consumers_for_join(probe_root, &dynamic_filter_ids);
                build_plan =
                    remove_dynamic_filter_consumers_for_join(build_plan, &dynamic_filter_ids);
                build_frag.root =
                    remove_dynamic_filter_consumers_for_join(build_frag.root, &dynamic_filter_ids);
                dynamic_filter_ids.clear();
                let regenerated_join = assign_for_join(
                    probe_root,
                    build_plan,
                    join_type,
                    condition,
                    &self.swap_df_allocator,
                );
                let LogicalPlan::Join {
                    left,
                    right,
                    condition: regenerated_condition,
                    dynamic_filter_ids: regenerated_dynamic_filter_ids,
                    ..
                } = regenerated_join
                else {
                    unreachable!("assign_for_join always returns a Join");
                };
                probe_root = *left;
                build_plan = *right;
                condition = regenerated_condition;
                dynamic_filter_ids = regenerated_dynamic_filter_ids;
            }
            let join_plan = LogicalPlan::Join {
                left: Box::new(probe_root),
                right: Box::new(build_plan),
                join_type,
                condition,
                dynamic_filter_ids,
            };
            let join_plan = restore_swapped_join_output(join_plan, restore_swapped_output.as_ref());
            let output_schema = join_plan.schema();
            left_frags[0].root = join_plan;
            left_frags[0].source_fragments.push(build_frag);
            let exchange = LogicalPlan::ExchangeNode {
                stage_id: left_frags[0].id,
                schema: output_schema,
            };
            return (exchange, left_frags);
        }

        // M×N step 4 (2026-05-20): drop the `fragment_type == Source`
        // requirement from the A.4-era gate. With M×N runtime wired
        // (commit aa05e1f), an upstream HashPartitioned child whose
        // output_partitioning we overwrite here will re-hash its
        // output on the new keys via worker-side RepartitionExec.
        //
        // Preconditions for safely setting children's output_partitioning:
        //   (i)  `frags.len() == 1` — avoid mis-partitioning Union etc.
        //        where `frags[0]` would silently skip siblings.
        //   (ii) `plan.schema().len() == frags[0].root.schema().len()`
        //        — column indices extracted from the JOIN condition
        //        reference `left_plan`/`right_plan` schemas. When a
        //        schema-changing wrapper (Aggregate, projection) sits
        //        between the join and its child fragment, those
        //        indices no longer correspond to columns in the
        //        child's schema. Setting `frags[0].output_partitioning`
        //        to those indices hashes rows on the WRONG columns
        //        and silently drops joined rows downstream. Q02
        //        (Aggregate(ExchangeNode) right child) is the
        //        canonical case.
        let left_col_count = left_plan.schema().len();
        if let Some((left_keys, right_keys)) =
            extract_partitioning_equi_keys(&condition, left_col_count)
        {
            if left_frags.len() == 1
                && right_frags.len() == 1
                && left_frags[0].fragment_type != FragmentType::Fixed
                && right_frags[0].fragment_type != FragmentType::Fixed
                && left_plan.schema().len() == left_frags[0].root.schema().len()
                && right_plan.schema().len() == right_frags[0].root.schema().len()
                && (!self.is_broadcast_eligible(
                    &original_right_for_broadcast,
                    &original_left_for_estimate,
                ) || matches!(
                    join_type,
                    arneb_sql_parser::ast::JoinType::Right | arneb_sql_parser::ast::JoinType::Full
                ))
            {
                left_plan = fold_join_key_projection(left_plan, &mut left_frags, &left_keys);
                right_plan = fold_join_key_projection(right_plan, &mut right_frags, &right_keys);
            }
        }
        // dist-adaptive-partition: choose the hash fan-out from the
        // cluster size and the rows flowing through this exchange
        // (the larger of the two children being repartitioned), instead
        // of the old fixed 2. Without stats the estimate is `None` and
        // the rule falls back to a worker-count-only count.
        let estimated_rows = self.stats.as_deref().map(|stats| {
            let l = crate::cost::estimated_cardinality(&original_left_for_estimate, stats);
            let r = crate::cost::estimated_cardinality(&original_right_for_broadcast, stats);
            l.max(r).ceil() as u64
        });
        let partition_count = choose_partition_count(
            self.worker_count,
            estimated_rows,
            self.hash_partition_target_rows,
            self.max_hash_partitions,
        );
        // dist-mxn-nested-joins T2 (2026-06-05): env-gated trace of the
        // per-join count choice + what each child's output count was
        // BEFORE this join overwrites it. Confirms the `o_i` flow:
        // this join writes its own `partition_count` onto its children,
        // while its own output is later overwritten by its parent — the
        // non-uniformity that breaks the M==N exchange invariant.
        if std::env::var("ARNEB_TRACE_FRAGMENTS")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(false)
        {
            let lc = left_frags
                .first()
                .map(|f| (f.id.0, f.output_partitioning.partition_count()));
            let rc = right_frags
                .first()
                .map(|f| (f.id.0, f.output_partitioning.partition_count()));
            eprintln!(
                    "[FRAGTRACE] CHOOSE join o_i={partition_count} est_rows={estimated_rows:?} left_child(id,prev_n)={lc:?} right_child(id,prev_n)={rc:?}"
                );
        }
        tracing::debug!(
            worker_count = self.worker_count,
            estimated_rows = ?estimated_rows,
            target_rows = self.hash_partition_target_rows,
            max_partitions = self.max_hash_partitions,
            partition_count,
            "dist-adaptive-partition: hash fan-out chosen"
        );
        let single_frags = left_frags.len() == 1 && right_frags.len() == 1;
        let schemas_align = single_frags
            && left_plan.schema().len() == left_frags[0].root.schema().len()
            && right_plan.schema().len() == right_frags[0].root.schema().len();
        // Fixed children can't honour a non-Single output_partitioning
        // override: the coord match `(Fixed, _) -> (1, 1)` sends 1 task
        // with 1 output partition, no RepartitionExec wrap. Setting
        // their output to non-empty Hash here creates a mismatch where
        // the consumer expects N partitions but upstream emits 1 →
        // silent data loss. The canonical case is Q02 after JoinReorder
        // inlines the subquery Aggregate mid-chain (one join becomes
        // Fixed due to !schemas_align, then the join above it tries to
        // partition that Fixed fragment).
        let partitionable_children = single_frags
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed;
        let partitioning = if schemas_align && partitionable_children {
            extract_partitioning_equi_keys(&condition, left_col_count)
        } else {
            None
        };

        if let Some((left_keys, right_keys)) = partitioning {
            // Broadcast v2 (2026-06-03): if the right (build)
            // subtree is broadcast-eligible, keep the PROBE (left)
            // hash-partitioned N-way and the join HashPartitioned
            // (N parallel tasks) — ONLY the build switches to
            // Broadcast (1 producer, replayed to every probe task
            // via `BroadcastOutputBuffer.subscribe()`). Each probe
            // task K pulls its colocated probe partition K and the
            // FULL broadcast build, then probes locally.
            //
            // This replaces A2.3 v1, which collapsed the join to a
            // Fixed single-task fragment with left→Single. v1 was
            // (a) serial on the probe (the q14/q19 regression in
            // the A2.4 measurement) and (b) CORRECTNESS-BROKEN when
            // the left child was itself a multi-partition HASH
            // fragment: forcing its output to Single made the lone
            // consumer task pull only partition 0, silently
            // dropping the other buckets (measured SF30 q09 =
            // 0.496× = exactly half). Keeping the probe N-way both
            // fixes correctness and preserves parallelism. Dormant
            // when `broadcast_max_build_bytes` / `stats` are None.
            if !matches!(
                join_type,
                arneb_sql_parser::ast::JoinType::Right | arneb_sql_parser::ast::JoinType::Full
            ) && self
                .is_broadcast_eligible(&original_right_for_broadcast, &original_left_for_estimate)
            {
                tracing::debug!(
                        "fragment_join_branch=v2a_broadcast df_regen=false left_child={} right_child={} partition_count={partition_count}",
                        left_frags[0].id,
                        right_frags[0].id
                    );
                // Probe stays hashed on its equi-keys (N partitions,
                // one per parallel join task). The right equi-keys
                // aren't needed — a broadcast build needs no
                // colocation since every task holds the whole build.
                let _ = right_keys;
                left_frags[0].output_partitioning = PartitioningScheme::Hash {
                    columns: left_keys,
                    partition_count,
                };
                right_frags[0].output_partitioning = PartitioningScheme::Broadcast;
                left_frags.append(&mut right_frags);

                let join_plan = LogicalPlan::Join {
                    left: Box::new(left_plan),
                    right: Box::new(right_plan),
                    join_type,
                    condition,
                    dynamic_filter_ids: dynamic_filter_ids.clone(),
                };
                let join_plan =
                    restore_swapped_join_output(join_plan, restore_swapped_output.as_ref());
                let output_schema = join_plan.schema();

                let join_fragment = PlanFragment {
                    id: self.next_id(),
                    fragment_type: FragmentType::HashPartitioned,
                    root: join_plan,
                    output_partitioning: PartitioningScheme::Hash {
                        columns: Vec::new(),
                        partition_count,
                    },
                    source_fragments: left_frags,
                };

                let exchange = LogicalPlan::ExchangeNode {
                    stage_id: join_fragment.id,
                    schema: output_schema,
                };
                return (exchange, vec![join_fragment]);
            }

            // Default path (A2.2 W3-Hash α/β model): both sides
            // hash-partitioned on equi-keys, N parallel join
            // tasks each pulling colocated partition K.
            left_frags[0].output_partitioning = PartitioningScheme::Hash {
                columns: left_keys,
                partition_count,
            };
            right_frags[0].output_partitioning = PartitioningScheme::Hash {
                columns: right_keys,
                partition_count,
            };
            left_frags.append(&mut right_frags);

            let join_plan = LogicalPlan::Join {
                left: Box::new(left_plan),
                right: Box::new(right_plan),
                join_type,
                condition,
                dynamic_filter_ids: dynamic_filter_ids.clone(),
            };
            let join_plan = restore_swapped_join_output(join_plan, restore_swapped_output.as_ref());
            let output_schema = join_plan.schema();

            let join_fragment = PlanFragment {
                id: self.next_id(),
                fragment_type: FragmentType::HashPartitioned,
                root: join_plan,
                output_partitioning: PartitioningScheme::Hash {
                    columns: Vec::new(),
                    partition_count,
                },
                source_fragments: left_frags,
            };

            let exchange = LogicalPlan::ExchangeNode {
                stage_id: join_fragment.id,
                schema: output_schema,
            };
            (exchange, vec![join_fragment])
        } else {
            // Single-task join fragment, no hash repartitioning of
            // children — matches W3-Join MVP behaviour.
            left_frags.append(&mut right_frags);

            let join_plan = LogicalPlan::Join {
                left: Box::new(left_plan),
                right: Box::new(right_plan),
                join_type,
                condition,
                dynamic_filter_ids,
            };
            let join_plan = restore_swapped_join_output(join_plan, restore_swapped_output.as_ref());
            let output_schema = join_plan.schema();

            let join_fragment = PlanFragment {
                id: self.next_id(),
                fragment_type: FragmentType::Fixed,
                root: join_plan,
                output_partitioning: PartitioningScheme::Single,
                source_fragments: left_frags,
            };

            let exchange = LogicalPlan::ExchangeNode {
                stage_id: join_fragment.id,
                schema: output_schema,
            };
            (exchange, vec![join_fragment])
        }
    }

    fn split_semi_join(&mut self, plan: LogicalPlan) -> (LogicalPlan, Vec<PlanFragment>) {
        let LogicalPlan::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            ..
        } = plan
        else {
            unreachable!("split_semi_join is only called on a SemiJoin")
        };
        let original_left_for_estimate = left.as_ref().clone();
        let original_right_for_estimate = right.as_ref().clone();
        let left_key_index = simple_column_index(&left_key);
        let right_key_index = simple_column_index(&right_key);
        let prefer_hash_aggregate_build = partitioned_semi_join_enabled()
            && matches!((left_key_index, right_key_index), (Some(_), Some(_)))
            && self.high_cardinality_aggregate_build(
                &original_right_for_estimate,
                right_key_index.expect("checked Some above"),
            );
        let (mut left_plan, mut left_frags) = self.split_join_child(*left);
        let previous_force_parallel_final_agg = self.force_parallel_final_agg;
        self.force_parallel_final_agg =
            previous_force_parallel_final_agg || prefer_hash_aggregate_build;
        let (mut right_plan, mut right_frags) = self.split_join_child(*right);
        self.force_parallel_final_agg = previous_force_parallel_final_agg;

        if partitioned_semi_join_enabled()
            && left_frags.len() == 1
            && right_frags.len() == 1
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed
            && left_key_index.is_some()
            && right_key_index.is_some()
            && (peel_identity_projections_to_aggregate(&original_right_for_estimate).is_none()
                || prefer_hash_aggregate_build)
        {
            (left_plan, left_frags) = self.isolate_whole_input_join_child(left_plan, left_frags);
            (right_plan, right_frags) =
                self.isolate_whole_input_join_child(right_plan, right_frags);
        }

        if partitioned_semi_join_enabled()
            && left_frags.len() == 1
            && right_frags.len() == 1
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed
            && left_plan.schema().len() == left_frags[0].root.schema().len()
            && right_plan.schema().len() == right_frags[0].root.schema().len()
            && (peel_identity_projections_to_aggregate(&original_right_for_estimate).is_none()
                || prefer_hash_aggregate_build)
        {
            if let (Some(left_index), Some(right_index)) = (left_key_index, right_key_index) {
                left_plan = fold_join_key_projection(left_plan, &mut left_frags, &[left_index]);
                right_plan = fold_join_key_projection(right_plan, &mut right_frags, &[right_index]);
            }
        }

        let single_frags = left_frags.len() == 1 && right_frags.len() == 1;
        let schemas_align = single_frags
            && left_plan.schema().len() == left_frags[0].root.schema().len()
            && right_plan.schema().len() == right_frags[0].root.schema().len();
        let partitionable_children = single_frags
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed;
        let aggregate_build =
            peel_identity_projections_to_aggregate(&original_right_for_estimate).is_some();

        let partitioning = if partitioned_semi_join_enabled()
            && schemas_align
            && partitionable_children
            && (!aggregate_build || prefer_hash_aggregate_build)
        {
            left_key_index.zip(right_key_index)
        } else {
            None
        };

        if let Some((left_key_index, right_key_index)) = partitioning {
            let estimated_rows = self.stats.as_deref().map(|stats| {
                let l = crate::cost::estimated_cardinality(&original_left_for_estimate, stats);
                let r = crate::cost::estimated_cardinality(&original_right_for_estimate, stats);
                l.max(r).ceil() as u64
            });
            let partition_count = choose_partition_count(
                self.worker_count,
                estimated_rows,
                self.hash_partition_target_rows,
                self.max_hash_partitions,
            );

            left_frags[0].output_partitioning = PartitioningScheme::Hash {
                columns: vec![left_key_index],
                partition_count,
            };
            right_frags[0].output_partitioning = PartitioningScheme::Hash {
                columns: vec![right_key_index],
                partition_count,
            };
            for fragment in &mut left_frags {
                remove_dynamic_filter_consumers_from_fragment(fragment, &dynamic_filter_ids);
            }
            for fragment in &mut right_frags {
                remove_dynamic_filter_consumers_from_fragment(fragment, &dynamic_filter_ids);
            }
            let probe_side_filter_ids = self.attach_probe_side_filter(
                &original_left_for_estimate,
                &original_right_for_estimate,
                left_key_index,
                right_key_index,
                &mut right_frags[0],
            );
            left_frags.append(&mut right_frags);

            // Partitioned semi joins are exact by key colocation, but
            // this first gated path intentionally disables dynamic
            // filters so no producer/consumer state crosses partition
            // or fragment boundaries with unresolved ownership.
            let join_plan = LogicalPlan::SemiJoin {
                left: Box::new(remove_dynamic_filter_consumers_for_join(
                    left_plan,
                    &dynamic_filter_ids,
                )),
                right: Box::new(remove_dynamic_filter_consumers_for_join(
                    right_plan,
                    &dynamic_filter_ids,
                )),
                left_key,
                right_key,
                residual,
                dynamic_filter_ids: Vec::new(),
                probe_side_filter_ids,
            };
            let output_schema = join_plan.schema();

            let join_fragment = PlanFragment {
                id: self.next_id(),
                fragment_type: FragmentType::HashPartitioned,
                root: join_plan,
                output_partitioning: PartitioningScheme::Hash {
                    columns: Vec::new(),
                    partition_count,
                },
                source_fragments: left_frags,
            };

            let exchange = LogicalPlan::ExchangeNode {
                stage_id: join_fragment.id,
                schema: output_schema,
            };
            return (exchange, vec![join_fragment]);
        }

        left_frags.append(&mut right_frags);

        let join_plan = LogicalPlan::SemiJoin {
            left: Box::new(left_plan),
            right: Box::new(right_plan),
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids: Vec::new(),
        };
        let output_schema = join_plan.schema();

        let join_fragment = PlanFragment {
            id: self.next_id(),
            fragment_type: FragmentType::Fixed,
            root: join_plan,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: left_frags,
        };

        let exchange = LogicalPlan::ExchangeNode {
            stage_id: join_fragment.id,
            schema: output_schema,
        };
        (exchange, vec![join_fragment])
    }

    fn split_anti_join(&mut self, plan: LogicalPlan) -> (LogicalPlan, Vec<PlanFragment>) {
        let LogicalPlan::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } = plan
        else {
            unreachable!("split_anti_join is only called on an AntiJoin")
        };
        let original_left_for_estimate = left.as_ref().clone();
        let original_right_for_estimate = right.as_ref().clone();
        let left_key_index = simple_column_index(&left_key);
        let right_key_index = simple_column_index(&right_key);
        let prefer_hash_aggregate_build = partitioned_semi_join_enabled()
            && matches!((left_key_index, right_key_index), (Some(_), Some(_)))
            && self.high_cardinality_aggregate_build(
                &original_right_for_estimate,
                right_key_index.expect("checked Some above"),
            );
        let (mut left_plan, mut left_frags) = self.split_join_child(*left);
        let previous_force_parallel_final_agg = self.force_parallel_final_agg;
        self.force_parallel_final_agg =
            previous_force_parallel_final_agg || prefer_hash_aggregate_build;
        let (mut right_plan, mut right_frags) = self.split_join_child(*right);
        self.force_parallel_final_agg = previous_force_parallel_final_agg;

        if partitioned_semi_join_enabled()
            && left_frags.len() == 1
            && right_frags.len() == 1
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed
            && left_key_index.is_some()
            && right_key_index.is_some()
            && (peel_identity_projections_to_aggregate(&original_right_for_estimate).is_none()
                || prefer_hash_aggregate_build)
        {
            (left_plan, left_frags) = self.isolate_whole_input_join_child(left_plan, left_frags);
            (right_plan, right_frags) =
                self.isolate_whole_input_join_child(right_plan, right_frags);
        }

        if partitioned_semi_join_enabled()
            && left_frags.len() == 1
            && right_frags.len() == 1
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed
            && left_plan.schema().len() == left_frags[0].root.schema().len()
            && right_plan.schema().len() == right_frags[0].root.schema().len()
            && (peel_identity_projections_to_aggregate(&original_right_for_estimate).is_none()
                || prefer_hash_aggregate_build)
        {
            if let (Some(left_index), Some(right_index)) = (left_key_index, right_key_index) {
                left_plan = fold_join_key_projection(left_plan, &mut left_frags, &[left_index]);
                right_plan = fold_join_key_projection(right_plan, &mut right_frags, &[right_index]);
            }
        }

        let single_frags = left_frags.len() == 1 && right_frags.len() == 1;
        let schemas_align = single_frags
            && left_plan.schema().len() == left_frags[0].root.schema().len()
            && right_plan.schema().len() == right_frags[0].root.schema().len();
        let partitionable_children = single_frags
            && left_frags[0].fragment_type != FragmentType::Fixed
            && right_frags[0].fragment_type != FragmentType::Fixed;
        let aggregate_build =
            peel_identity_projections_to_aggregate(&original_right_for_estimate).is_some();

        let partitioning = if partitioned_semi_join_enabled()
            && schemas_align
            && partitionable_children
            && (!aggregate_build || prefer_hash_aggregate_build)
        {
            left_key_index.zip(right_key_index)
        } else {
            None
        };

        if let Some((left_key_index, right_key_index)) = partitioning {
            let estimated_rows = self.stats.as_deref().map(|stats| {
                let l = crate::cost::estimated_cardinality(&original_left_for_estimate, stats);
                let r = crate::cost::estimated_cardinality(&original_right_for_estimate, stats);
                l.max(r).ceil() as u64
            });
            let partition_count = choose_partition_count(
                self.worker_count,
                estimated_rows,
                self.hash_partition_target_rows,
                self.max_hash_partitions,
            );

            left_frags[0].output_partitioning = PartitioningScheme::Hash {
                columns: vec![left_key_index],
                partition_count,
            };
            right_frags[0].output_partitioning = PartitioningScheme::Hash {
                columns: vec![right_key_index],
                partition_count,
            };
            let probe_side_filter_ids = if Self::inherit_probe_side_filter(
                &left_frags[0],
                left_key_index,
                right_key_index,
                &mut right_frags[0],
            ) {
                Vec::new()
            } else {
                self.attach_probe_side_filter(
                    &original_left_for_estimate,
                    &original_right_for_estimate,
                    left_key_index,
                    right_key_index,
                    &mut right_frags[0],
                )
            };
            left_frags.append(&mut right_frags);

            let join_plan = LogicalPlan::AntiJoin {
                left: Box::new(left_plan),
                right: Box::new(right_plan),
                left_key,
                right_key,
                residual,
                probe_side_filter_ids,
            };
            let output_schema = join_plan.schema();

            let join_fragment = PlanFragment {
                id: self.next_id(),
                fragment_type: FragmentType::HashPartitioned,
                root: join_plan,
                output_partitioning: PartitioningScheme::Hash {
                    columns: Vec::new(),
                    partition_count,
                },
                source_fragments: left_frags,
            };

            let exchange = LogicalPlan::ExchangeNode {
                stage_id: join_fragment.id,
                schema: output_schema,
            };
            return (exchange, vec![join_fragment]);
        }

        left_frags.append(&mut right_frags);

        let join_plan = LogicalPlan::AntiJoin {
            left: Box::new(left_plan),
            right: Box::new(right_plan),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids: Vec::new(),
        };
        let output_schema = join_plan.schema();

        let join_fragment = PlanFragment {
            id: self.next_id(),
            fragment_type: FragmentType::Fixed,
            root: join_plan,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: left_frags,
        };

        let exchange = LogicalPlan::ExchangeNode {
            stage_id: join_fragment.id,
            schema: output_schema,
        };
        (exchange, vec![join_fragment])
    }

    fn split_aggregate(
        &mut self,
        plan: LogicalPlan,
        parent_aggregate_projection: Option<&[PlanExpr]>,
    ) -> (LogicalPlan, Vec<PlanFragment>) {
        let LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } = plan
        else {
            unreachable!("split_aggregate is only called on an Aggregate")
        };
        // Two-phase aggregation split (2026-05-26): when ALL
        // aggregate functions are decomposable, we split into a
        // PartialAggregate (worker) and a FinalAggregate (coord).
        // The worker emits one row per (partition × group);
        // the coord combines partials.
        //
        // Cuts coord-side network bytes + HT memory by orders
        // of magnitude when GROUP BY cardinality is small
        // (Q01 4 groups, Q09 25 groups, Q14 1 group, etc).
        //
        // AVG / COUNT(DISTINCT) require multi-output partial
        // state (sum + count) or extra hashing and aren't
        // worth the per-query complexity vs. just running the
        // existing single-phase aggregate. Those fall back to
        // the old behavior — `is_decomposable_for_split`
        // returns false and we keep the original Aggregate.
        let input = *input;
        let estimated_rows = self
            .stats
            .as_deref()
            .map(|stats| crate::cost::estimated_cardinality(&input, stats).ceil() as u64);
        let (input_plan, mut input_frags) = self.split(input);
        let group_by_only = !group_by.is_empty() && aggr_exprs.is_empty();

        // An empty input has no work to distribute. Keep the aggregate
        // itself so a global COUNT still emits its single row.
        if matches!(input_plan, LogicalPlan::EmptyRelation { .. })
            || (!group_by_only && !is_decomposable_for_split(&aggr_exprs))
        {
            return (
                LogicalPlan::Aggregate {
                    input: Box::new(input_plan),
                    group_by,
                    aggr_exprs,
                    schema,
                },
                input_frags,
            );
        }

        // Partial output schema = group_cols (positions 0..G)
        // followed by aggregate output cols (positions G..G+A).
        // For these aggregates the partial output type matches
        // the original aggregate's output type, so the partial
        // schema columns can reuse the final-aggregate's output
        // schema entries.
        let n_group = group_by.len();
        let partial_schema = schema.clone();

        // Final aggregate: group_by columns now reference
        // positions 0..G in the partial output. Aggregate exprs
        // are remapped: COUNT(*) / COUNT(col) -> SUM(partial_col)
        // because the partial step already counted rows; the
        // final step just sums the per-partition counts. SUM /
        // MIN / MAX keep their function names (idempotent).
        // Shared by both the fused (map-side) and separate-fragment
        // paths below.
        let final_group_by: Vec<PlanExpr> = group_by
            .iter()
            .enumerate()
            .map(|(i, g)| PlanExpr::Column {
                index: i,
                name: column_name_for_expr(g, &partial_schema, i),
                span: None,
            })
            .collect();
        let final_aggr_exprs: Vec<PlanExpr> = aggr_exprs
            .iter()
            .enumerate()
            .map(|(i, a)| build_final_aggr_expr(a, n_group + i, &partial_schema))
            .collect();

        // A1 map-side fuse (2026-06-10): when the aggregate's input
        // is a single scan SOURCE fragment, fold the PartialAggregate
        // INTO it so it aggregates the scan in-process and emits
        // partials (O(groups) rows), instead of a separate
        // `output=Single` fragment that gathers every input row
        // through a Flight exchange (q01's 177M-row / ~57 MB/s SF30
        // bottleneck). Mirrors the Filter push-down above: the
        // partial-agg's input subtree is inlined over the source's
        // own root, dropping the intervening ExchangeNode.
        let parallel_final = (parallel_final_agg_enabled()
                || self.force_parallel_final_agg)
                && n_group > 0
                // A GROUP BY with no functions gets a parallel final
                // step only under a join (the q97 shape, validated at
                // SF30). A standalone DISTINCT keeps its final step at
                // the root: that case has not been measured.
                && (!group_by_only || self.join_child)
                && ((self.join_child
                    && input_frags.len() == 1
                    && input_frags[0].source_fragments.is_empty())
                    || parent_projection_preserves_natural_aggregate_order(
                        parent_aggregate_projection,
                        n_group,
                        aggr_exprs.len(),
                    ));
        let partial_hash_keys: Vec<usize> = (0..n_group).collect();
        let partition_count = choose_partition_count(
            self.worker_count,
            estimated_rows,
            self.hash_partition_target_rows,
            self.max_hash_partitions,
        );
        let partial_output_partitioning = if parallel_final {
            PartitioningScheme::Hash {
                columns: partial_hash_keys.clone(),
                partition_count,
            }
        } else {
            PartitioningScheme::Single
        };
        let final_aggregate = |partial_exchange: LogicalPlan| LogicalPlan::FinalAggregate {
            input: Box::new(partial_exchange),
            group_by: final_group_by.clone(),
            aggr_exprs: final_aggr_exprs.clone(),
            schema: schema.clone(),
        };
        let finish_aggregate_split = |fragmenter: &mut Self,
                                      partial_exchange: LogicalPlan,
                                      partial_fragments: Vec<PlanFragment>|
         -> (LogicalPlan, Vec<PlanFragment>) {
            let final_plan = final_aggregate(partial_exchange);
            if !parallel_final {
                return (final_plan, partial_fragments);
            }

            let final_schema = final_plan.schema();
            let final_fragment = PlanFragment {
                id: fragmenter.next_id(),
                fragment_type: FragmentType::HashPartitioned,
                root: final_plan,
                // Empty hash columns means "N-way consumer,
                // single output partition per task" in the
                // existing distributed hash-join scheduler.
                output_partitioning: PartitioningScheme::Hash {
                    columns: Vec::new(),
                    partition_count,
                },
                source_fragments: partial_fragments,
            };
            let exchange = LogicalPlan::ExchangeNode {
                stage_id: final_fragment.id,
                schema: final_schema,
            };
            (exchange, vec![final_fragment])
        };
        if input_frags.len() == 1 && input_frags[0].fragment_type == FragmentType::Source {
            let src_id = input_frags[0].id;
            let fused = inline_source_exchange(input_plan.clone(), src_id, &input_frags[0].root);
            if let Some(fused_input) = fused {
                let mut src = input_frags.pop().unwrap();
                src.root = LogicalPlan::PartialAggregate {
                    input: Box::new(fused_input),
                    group_by: group_by.clone(),
                    aggr_exprs: aggr_exprs.clone(),
                    schema: partial_schema.clone(),
                };
                src.output_partitioning = partial_output_partitioning.clone();
                let partial_exchange = LogicalPlan::ExchangeNode {
                    stage_id: src.id,
                    schema: partial_schema,
                };
                return finish_aggregate_split(self, partial_exchange, vec![src]);
            }
        }

        // q08 partial-over-join (default on): when a decomposable
        // grouped aggregate consumes the output of a single worker-side
        // join fragment, push the PartialAggregate into that fragment
        // so join batches are reduced before the fragment exchange.
        // The coordinator still runs the FinalAggregate and any parent
        // Projection computes final-only expressions such as num/den.
        // The fused fragment's output partitioning also sets its task
        // count, and each task of a partitioned join reads bucket k
        // of the join's inputs: the fused fragment must keep one task
        // per join bucket. `None`: fusing would change it, keep the
        // separate partial fragment.
        let fused_output = input_frags
            .first()
            .and_then(|join| fused_join_output(join, &partial_output_partitioning))
            .filter(|_| {
                partial_agg_over_join_enabled()
                    && input_frags.len() == 1
                    && input_frags[0].fragment_type != FragmentType::Fixed
                    && matches!(input_frags[0].root, LogicalPlan::Join { .. })
            });
        if let Some(fused_output) = fused_output {
            let join_id = input_frags[0].id;
            if let Some(fused_input) =
                inline_source_exchange(input_plan.clone(), join_id, &input_frags[0].root)
            {
                let mut join_fragment = input_frags.pop().unwrap();
                join_fragment.root = LogicalPlan::PartialAggregate {
                    input: Box::new(fused_input),
                    group_by: group_by.clone(),
                    aggr_exprs: aggr_exprs.clone(),
                    schema: partial_schema.clone(),
                };
                join_fragment.output_partitioning = fused_output;
                let partial_exchange = LogicalPlan::ExchangeNode {
                    stage_id: join_fragment.id,
                    schema: partial_schema,
                };
                return finish_aggregate_split(self, partial_exchange, vec![join_fragment]);
            }
        }

        // Over a set operation's single-task fragment, the partial step runs
        // in that task: a fragment of its own would be one more task that the
        // whole set-op result moves to first (`SELECT count(*) FROM (..
        // INTERSECT ..)`, TPC-DS q38 / q87).
        if let [set_op] = input_frags.as_slice() {
            if is_single_task_set_op(set_op) {
                if let Some(fused_input) =
                    inline_source_exchange(input_plan.clone(), set_op.id, &set_op.root)
                {
                    let mut set_op = input_frags.pop().unwrap();
                    set_op.root = LogicalPlan::PartialAggregate {
                        input: Box::new(fused_input),
                        group_by: group_by.clone(),
                        aggr_exprs: aggr_exprs.clone(),
                        schema: partial_schema.clone(),
                    };
                    set_op.output_partitioning = partial_output_partitioning;
                    let partial_exchange = LogicalPlan::ExchangeNode {
                        stage_id: set_op.id,
                        schema: partial_schema,
                    };
                    return finish_aggregate_split(self, partial_exchange, vec![set_op]);
                }
            }
        }

        // Separate-fragment path: the input isn't a single scan
        // source (e.g. a post-join aggregate, whose input is already
        // reduced). Keep the partial in its own single-task fragment.
        let partial_aggregate = LogicalPlan::PartialAggregate {
            input: Box::new(input_plan),
            group_by: group_by.clone(),
            aggr_exprs: aggr_exprs.clone(),
            schema: partial_schema.clone(),
        };

        let partial_fragment = PlanFragment {
            id: self.next_id(),
            fragment_type: FragmentType::Fixed,
            root: partial_aggregate,
            output_partitioning: partial_output_partitioning,
            source_fragments: input_frags,
        };

        let partial_exchange = LogicalPlan::ExchangeNode {
            stage_id: partial_fragment.id,
            schema: partial_schema,
        };

        finish_aggregate_split(self, partial_exchange, vec![partial_fragment])
    }

    fn split_rollup_aggregate(&mut self, plan: LogicalPlan) -> (LogicalPlan, Vec<PlanFragment>) {
        let LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } = plan
        else {
            unreachable!("split_rollup_aggregate is only called on a RollupAggregate")
        };
        let pre_aggregated = rollup_partial_agg_enabled()
            // `GROUP BY ()` has nothing to group by at the finest level.
            && !group_by.is_empty()
            && (aggr_exprs.is_empty() || is_decomposable_for_split(&aggr_exprs));
        let (root, schema, input_frags) = if pre_aggregated {
            // Aggregate once at the finest level (all keys). That
            // Aggregate gets the usual partial/final split, so the
            // workers reduce the rows before the exchange. Every
            // rollup level is then computed from those groups
            // instead of from the raw rows (#232).
            let (inner, rollup) =
                pre_aggregate_rollup(*input, group_by, grouping_sets, aggr_exprs, schema);
            let previous = std::mem::replace(&mut self.join_child, false);
            let (inner_plan, input_frags) = self.split(inner);
            self.join_child = previous;
            let root = rollup(inner_plan);
            let schema = root.schema();
            (root, schema, input_frags)
        } else {
            let (input_plan, input_frags) = self.split(*input);
            let root = LogicalPlan::RollupAggregate {
                input: Box::new(input_plan),
                group_by,
                grouping_sets,
                aggr_exprs,
                schema: schema.clone(),
            };
            (root, schema, input_frags)
        };
        let fragment = PlanFragment {
            id: self.next_id(),
            fragment_type: FragmentType::Fixed,
            root,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: input_frags,
        };
        let exchange = LogicalPlan::ExchangeNode {
            stage_id: fragment.id,
            schema,
        };
        (exchange, vec![fragment])
    }
}

impl Default for PlanFragmenter {
    fn default() -> Self {
        Self::new()
    }
}

/// Returns true when EVERY aggregate in `aggr_exprs` is decomposable
/// into partial+final phases that arneb's single-output-column
/// `HashAggregateExec` can handle. SUM / MIN / MAX are idempotent
/// (partial and final use the same function). COUNT / COUNT(*) need
/// the final to use SUM over partial counts. DISTINCT and AVG need
/// multi-column partial state and are skipped here — caller falls
/// back to single-phase Aggregate.
/// Choose the hash-repartition fan-out (number of consumer partitions) for a
/// distributed exchange. Adaptive on cluster size and the estimated rows
/// flowing through the exchange, bounded to `[2, max_partitions]`.
///
/// `candidate = max(worker_count, ceil(estimated_rows / target_rows_per_partition))`
/// then clamped. An unknown / zero estimate (or zero target) drops the
/// cardinality term and falls back to a worker-count-only count — still
/// deterministic. See the `adaptive-partition-count` spec
/// (`openspec/changes/dist-adaptive-partition/`).
///
/// Pure and deterministic: the same inputs always yield the same N, which the
/// cell-parity gate and reproducible benches rely on.
fn choose_partition_count(
    worker_count: usize,
    estimated_rows: Option<u64>,
    target_rows_per_partition: u64,
    max_partitions: usize,
) -> usize {
    let by_workers = worker_count.max(1);
    let by_rows = match estimated_rows {
        Some(rows) if rows > 0 && target_rows_per_partition > 0 => {
            rows.div_ceil(target_rows_per_partition) as usize
        }
        // Unknown / degenerate estimate → worker-count-only (deterministic).
        _ => 0,
    };
    // Floor of 2; cap at the configured maximum (which is itself floored at 2
    // so a misconfigured `max < 2` cannot invert the clamp bounds).
    by_workers.max(by_rows).clamp(2, max_partitions.max(2))
}

/// dist-mxn-nested-joins (2026-06-05): enforce a single `partition_count` across
/// each connected hash-exchange chain so the distributed exchange's M==N
/// invariant holds.
///
/// Why this is needed: `choose_partition_count` sizes each join independently
/// from its OWN local cardinality estimate, and the fragmenter propagates a
/// parent's count onto its immediate children's `output_partitioning` only one
/// level deep. So a join's OUTPUT count (overwritten by its parent) can diverge
/// from the INPUT count its own children received (set by itself). The
/// coordinator uses the single `output_partitioning.partition_count` field for
/// BOTH `task_count` (how many buckets a consumer reads, one per parallel task)
/// AND `output_partitions` (how many buckets a producer emits). A non-uniform
/// producer→consumer boundary therefore either DROPS the high buckets
/// (parent < child → silent undercount, e.g. q09's 2/13) or pulls OUT-OF-RANGE
/// buckets (parent > child → "partition k already consumed" hard error, e.g.
/// q07/q08). At the historical fixed N=2 every stage is 2, so M==N held trivially.
///
/// A "chain" is a maximal set of fragments with `Hash` output partitioning
/// connected by parent→child edges where BOTH endpoints are hash. `Broadcast`,
/// `Single`, `RoundRobin` and non-hash fragments are chain boundaries (a
/// broadcast build is subscribed in full, not pulled per-partition; a
/// single-stream producer is pulled at partition 0). Each chain is set to its
/// own MAX `partition_count` — sized to the largest intermediate, which
/// over-partitions the small joins harmlessly (empty buckets are free) while
/// never under-partitioning the big ones. Only `partition_count` is changed;
/// hash columns and the partitioning scheme are untouched. Idempotent: a chain
/// that is already uniform (e.g. the fixed-N=2 case) is unchanged.
pub fn normalize_chain_partition_counts(frag: &mut PlanFragment) {
    if is_hash_output(frag) {
        // `frag` is the top of a hash chain (its parent is non-hash or it is
        // the root). Size the whole connected hash component to its max.
        let max = chain_max_count(frag);
        apply_chain_count(frag, max);
    } else {
        // Non-hash boundary — look for chain tops among the children.
        for child in &mut frag.source_fragments {
            normalize_chain_partition_counts(child);
        }
    }
}

fn is_hash_output(frag: &PlanFragment) -> bool {
    matches!(frag.output_partitioning, PartitioningScheme::Hash { .. })
}

/// Max `partition_count` over `frag` and its transitively hash-connected
/// descendants.
fn chain_max_count(frag: &PlanFragment) -> usize {
    let mut m = frag.output_partitioning.partition_count();
    for child in &frag.source_fragments {
        if is_hash_output(child) {
            m = m.max(chain_max_count(child));
        }
    }
    m
}

/// Set `frag` and every transitively hash-connected descendant to `n`. Non-hash
/// children are chain boundaries: recurse into them so any independent chain
/// nested below (e.g. inside a broadcast build) is normalized on its own.
fn apply_chain_count(frag: &mut PlanFragment, n: usize) {
    if let PartitioningScheme::Hash {
        partition_count, ..
    } = &mut frag.output_partitioning
    {
        *partition_count = n;
    }
    for child in &mut frag.source_fragments {
        if is_hash_output(child) {
            apply_chain_count(child, n);
        } else {
            normalize_chain_partition_counts(child);
        }
    }
}

// ---------------------------------------------------------------------------
// AVG decomposition (pre-fragmentation)
// ---------------------------------------------------------------------------

/// Pre-fragmentation rewrite: decompose `AVG(x)` into `SUM(x) / COUNT(x)`
/// so an aggregate that contains AVG becomes fully decomposable and can be
/// split into PartialAggregate (worker) + FinalAggregate (coord). Without
/// this, the AVG forces the entire aggregate onto the coordinator, which
/// then receives every input row (TPC-H Q01: 177 M rows) instead of one
/// partial row per (partition × group).
///
/// Each qualifying `Aggregate` is replaced by:
///   `Projection( …, AVG = SUM(x) / COUNT(x), … )`
///     over `Aggregate( …, SUM(x), COUNT(x), … )`
/// (a DECIMAL AVG divides with [`DECIMAL_AVG`] instead of `/`).
/// The inner aggregate is then SUM/COUNT-only (decomposable); the AVG
/// division lives in the projection above the FinalAggregate. The
/// projection OUTPUTs the original aggregate's schema, so upstream column
/// indices, names, and types are unchanged.
///
/// `approx_distinct(x)` takes the same rewrite: it becomes
/// `__approx_set_cardinality(__approx_set(x))`, whose sketches merge.
///
/// Opportunistic and conservative: an aggregate that does not qualify is
/// returned unchanged (the existing single-phase behavior), so partial
/// tree coverage never affects correctness.
fn rewrite_avg_for_split(plan: LogicalPlan) -> LogicalPlan {
    // Bottom-up: rewrite children first, then this node.
    let plan = recurse_avg_children(plan);
    match plan {
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => rewrite_avg_aggregate(*input, group_by, aggr_exprs, schema, None),
        // A rollup that will be pre-aggregated takes the same rewrite, so an
        // AVG does not keep it on the raw-row path.
        LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } if rollup_partial_agg_enabled() => {
            rewrite_avg_aggregate(*input, group_by, aggr_exprs, schema, Some(grouping_sets))
        }
        other => other,
    }
}

/// Recurse `rewrite_avg_for_split` into every plan child, rebuilding the
/// node. Mirrors the structural walk in `assign_dynamic_filter_ids`.
fn recurse_avg_children(plan: LogicalPlan) -> LogicalPlan {
    use LogicalPlan as L;
    match plan {
        L::TableScan { .. } | L::ExchangeNode { .. } | L::EmptyRelation { .. } | L::OneRow => plan,
        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(rewrite_avg_for_split(*input)),
            exprs,
            schema,
        },
        L::Filter { input, predicate } => L::Filter {
            input: Box::new(rewrite_avg_for_split(*input)),
            predicate,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(rewrite_avg_for_split(*input)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(rewrite_avg_for_split(*input)),
            limit,
            offset,
        },
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(rewrite_avg_for_split(*input)),
            analyze,
        },
        L::Distinct { input } => L::Distinct {
            input: Box::new(rewrite_avg_for_split(*input)),
        },
        L::Window { input, functions } => L::Window {
            input: Box::new(rewrite_avg_for_split(*input)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => {
            LogicalPlan::rebuild_project_set(Box::new(rewrite_avg_for_split(*input)), srfs, schema)
        }
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(rewrite_avg_for_split(*input)),
            id_column,
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(rewrite_avg_for_split(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } => L::RollupAggregate {
            input: Box::new(rewrite_avg_for_split(*input)),
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        },
        L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::PartialAggregate {
            input: Box::new(rewrite_avg_for_split(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::FinalAggregate {
            input: Box::new(rewrite_avg_for_split(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } => L::Join {
            left: Box::new(rewrite_avg_for_split(*left)),
            right: Box::new(rewrite_avg_for_split(*right)),
            join_type,
            condition,
            dynamic_filter_ids,
        },
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        } => L::SemiJoin {
            left: Box::new(rewrite_avg_for_split(*left)),
            right: Box::new(rewrite_avg_for_split(*right)),
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        },
        L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        } => L::AntiJoin {
            left: Box::new(rewrite_avg_for_split(*left)),
            right: Box::new(rewrite_avg_for_split(*right)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(rewrite_avg_for_split(*subplan)),
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs.into_iter().map(rewrite_avg_for_split).collect(),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(rewrite_avg_for_split(*left)),
            right: Box::new(rewrite_avg_for_split(*right)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(rewrite_avg_for_split(*left)),
            right: Box::new(rewrite_avg_for_split(*right)),
        },
        L::CreateTableAsSelect { name, source } => L::CreateTableAsSelect {
            name,
            source: Box::new(rewrite_avg_for_split(*source)),
        },
        L::InsertInto {
            table,
            planned,
            source,
        } => L::InsertInto {
            table,
            planned,
            source: Box::new(rewrite_avg_for_split(*source)),
        },
        L::CreateView { name, view, plan } => L::CreateView {
            name,
            view,
            plan: Box::new(rewrite_avg_for_split(*plan)),
        },
        L::CreateTable { .. } | L::DropTable { .. } | L::DeleteFrom { .. } | L::DropView { .. } => {
            plan
        }
    }
}

/// If `expr` is a rewritable `AVG(x)` — non-distinct, single-argument —
/// return its argument `x`. Other aggregates (and AVG DISTINCT / multi-arg)
/// return `None`.
fn rewritable_avg_arg(expr: &PlanExpr) -> Option<&PlanExpr> {
    match expr {
        PlanExpr::Function {
            name,
            args,
            distinct,
            ..
        } if !*distinct && args.len() == 1 && name.eq_ignore_ascii_case("AVG") => Some(&args[0]),
        _ => None,
    }
}

/// Internal scalar function `__decimal_avg(sum, count)`: the division of a
/// split DECIMAL AVG, rounded once, as the AVG accumulator rounds. `/` cannot
/// do it: its result has at least six fractional digits, so casting that to
/// the column's scale would round a second time.
const DECIMAL_AVG: &str = "__decimal_avg";

/// Aggregate that makes the sketch of an `approx_distinct`.
const APPROX_SET: &str = "__approx_set";
/// Aggregate that merges sketches: the final step of [`APPROX_SET`].
const APPROX_SET_MERGE: &str = "__approx_set_merge";
/// Scalar function that reads the count of a sketch.
const APPROX_SET_CARDINALITY: &str = "__approx_set_cardinality";

/// The arguments of an `approx_distinct` call.
fn approx_distinct_args(expr: &PlanExpr) -> Option<&[PlanExpr]> {
    match expr {
        PlanExpr::Function { name, args, .. } if name.eq_ignore_ascii_case("APPROX_DISTINCT") => {
            Some(args)
        }
        _ => None,
    }
}

fn internal_call(name: &str, args: Vec<PlanExpr>) -> PlanExpr {
    PlanExpr::Function {
        order_by: None,
        name: name.into(),
        args,
        distinct: false,
        span: None,
    }
}

/// Widest DECIMAL input whose AVG is split. SUM fails once it needs a 39th
/// digit, while the single-phase AVG goes on to `i128::MAX` (about 1.7 times
/// as far), so the split gives the same answers only where neither limit can
/// be reached: it takes more than 10^18 rows of DECIMAL(20) values.
const SPLIT_AVG_MAX_DECIMAL_PRECISION: u8 = 20;

/// Whether an AVG over `arg`, typed `output`, has the same value computed as
/// a SUM and a COUNT.
fn avg_splits_exactly(
    arg: &PlanExpr,
    input_schema: &[ColumnInfo],
    output: Option<&DataType>,
) -> bool {
    match output {
        Some(DataType::Float64) => true,
        Some(output @ DataType::Decimal128 { precision, .. }) => {
            *precision <= SPLIT_AVG_MAX_DECIMAL_PRECISION
                && crate::analyzer::plan_expr_type(arg, input_schema).as_ref() == Some(output)
        }
        _ => false,
    }
}

/// Replace an `Aggregate` containing AVG with `Projection(SUM/COUNT division)`
/// over an `Aggregate(SUM, COUNT)` so the inner aggregate is decomposable.
/// Returns the original `Aggregate` unchanged when the rewrite does not
/// apply (no AVG, an AVG we can't rewrite, a DECIMAL AVG too wide to split
/// exactly, or some other non-decomposable aggregate that would keep the
/// split blocked anyway).
fn rewrite_avg_aggregate(
    input: LogicalPlan,
    group_by: Vec<PlanExpr>,
    aggr_exprs: Vec<PlanExpr>,
    schema: Vec<ColumnInfo>,
    grouping_sets: Option<Vec<Vec<usize>>>,
) -> LogicalPlan {
    let n_group = group_by.len();
    let n_aggr = aggr_exprs.len();

    // Gate: at least one rewritable AVG, every AVG exact when split, and
    // every non-AVG aggregate already decomposable — otherwise the split
    // stays blocked, so rewriting would only churn the plan.
    let input_schema = input.schema();
    let mut has_rewritable_avg = false;
    for (j, agg) in aggr_exprs.iter().enumerate() {
        if approx_distinct_args(agg).is_some() {
            has_rewritable_avg = true;
            continue;
        }
        match rewritable_avg_arg(agg) {
            Some(arg) => {
                let output = schema.get(n_group + j).map(|c| &c.data_type);
                if !avg_splits_exactly(arg, &input_schema, output) {
                    return rebuild_aggregate(input, group_by, aggr_exprs, schema, grouping_sets);
                }
                has_rewritable_avg = true;
            }
            None => {
                if !is_decomposable_for_split(std::slice::from_ref(agg)) {
                    return rebuild_aggregate(input, group_by, aggr_exprs, schema, grouping_sets);
                }
            }
        }
    }
    if !has_rewritable_avg {
        return rebuild_aggregate(input, group_by, aggr_exprs, schema, grouping_sets);
    }

    // Build the inner aggregate (SUM/COUNT only) and the projection that
    // reconstructs the original output layout above it.
    let mut inner_aggr_exprs: Vec<PlanExpr> = Vec::with_capacity(aggr_exprs.len() + 1);
    let mut inner_agg_cols: Vec<ColumnInfo> = Vec::with_capacity(aggr_exprs.len() + 1);
    // Projection output: group passthrough first, then one expr per
    // original aggregate column.
    let mut proj_exprs: Vec<PlanExpr> = Vec::with_capacity(schema.len());
    for (i, c) in schema.iter().take(n_group).enumerate() {
        proj_exprs.push(PlanExpr::Column {
            index: i,
            name: c.name.clone(),
            span: None,
        });
    }

    for (j, agg) in aggr_exprs.into_iter().enumerate() {
        let orig_col = schema[n_group + j].clone();
        if let Some(args) = approx_distinct_args(&agg) {
            let sketch = ColumnInfo {
                name: format!("__approx_set_{j}"),
                data_type: DataType::Binary,
                nullable: true,
            };
            proj_exprs.push(internal_call(
                APPROX_SET_CARDINALITY,
                vec![PlanExpr::Column {
                    index: n_group + inner_aggr_exprs.len(),
                    name: sketch.name.clone(),
                    span: None,
                }],
            ));
            inner_aggr_exprs.push(internal_call(APPROX_SET, args.to_vec()));
            inner_agg_cols.push(sketch);
            continue;
        }
        match rewritable_avg_arg(&agg) {
            Some(arg) => {
                // SUM(x) — BIGINT for a narrower integer x, DECIMAL(38, s)
                // for a DECIMAL x, DOUBLE otherwise.
                // A BIGINT x sums as DOUBLE, like Trino's `avg(bigint)` and
                // the single-node AVG accumulator: a BIGINT sum of BIGINTs
                // can leave the 64-bit range even when the average fits
                // (#345). Narrower integers keep the exact BIGINT sum (it
                // would take ~2^32 rows to overflow), which PostgreSQL
                // aggregate pushdown can still push as a partial SUM.
                let sum_idx = n_group + inner_aggr_exprs.len();
                let sum_arg = match crate::analyzer::plan_expr_type(arg, &input_schema) {
                    Some(DataType::Int64) => cast_f64(arg.clone()),
                    _ => arg.clone(),
                };
                let sum_expr = PlanExpr::Function {
                    order_by: None,
                    name: "SUM".into(),
                    args: vec![sum_arg],
                    distinct: false,
                    span: None,
                };
                let sum_type = crate::analyzer::plan_expr_type(&sum_expr, &input_schema)
                    .unwrap_or(DataType::Float64);
                inner_aggr_exprs.push(sum_expr);
                inner_agg_cols.push(ColumnInfo {
                    name: format!("__avg_sum_{j}"),
                    data_type: sum_type,
                    nullable: true,
                });
                // COUNT(x) — non-null count of the same argument.
                let count_idx = n_group + inner_aggr_exprs.len();
                inner_aggr_exprs.push(PlanExpr::Function {
                    order_by: None,
                    name: "COUNT".into(),
                    args: vec![arg.clone()],
                    distinct: false,
                    span: None,
                });
                inner_agg_cols.push(ColumnInfo {
                    name: format!("__avg_count_{j}"),
                    data_type: DataType::Int64,
                    // A pre-aggregated rollup sums the counts, which is
                    // NULL over no rows (see `pre_aggregate_rollup`).
                    nullable: grouping_sets.is_some(),
                });
                let sum = PlanExpr::Column {
                    index: sum_idx,
                    name: inner_agg_cols[sum_idx - n_group].name.clone(),
                    span: None,
                };
                let count = PlanExpr::Column {
                    index: count_idx,
                    name: inner_agg_cols[count_idx - n_group].name.clone(),
                    span: None,
                };
                proj_exprs.push(match orig_col.data_type {
                    // The quotient has the sum's 38 digits; the average
                    // always fits the column's own precision.
                    DataType::Decimal128 { .. } => PlanExpr::Cast {
                        expr: Box::new(PlanExpr::Function {
                            order_by: None,
                            name: DECIMAL_AVG.into(),
                            args: vec![sum, count],
                            distinct: false,
                            span: None,
                        }),
                        data_type: orig_col.data_type,
                        span: None,
                    },
                    // AVG = SUM / COUNT. Both casts to Float64 are required —
                    // `arithmetic_op` rejects mismatched operand types.
                    _ => PlanExpr::BinaryOp {
                        left: Box::new(cast_f64(sum)),
                        op: BinaryOp::Divide,
                        right: Box::new(cast_f64(count)),
                        span: None,
                    },
                });
            }
            None => {
                // Decomposable aggregate carried through unchanged.
                let idx = n_group + inner_aggr_exprs.len();
                inner_aggr_exprs.push(agg);
                inner_agg_cols.push(orig_col.clone());
                proj_exprs.push(PlanExpr::Column {
                    index: idx,
                    name: orig_col.name,
                    span: None,
                });
            }
        }
    }

    // Inner aggregate schema = group columns + the rewritten aggregate
    // columns. The original `schema` becomes the projection's output, so
    // upstream indices/names/types are preserved exactly.
    let mut inner_schema: Vec<ColumnInfo> = schema[..n_group].to_vec();
    inner_schema.extend(inner_agg_cols);
    // A rollup also outputs one GROUPING column per key after the
    // aggregates; pass them through at their shifted positions.
    for column in &schema[n_group + n_aggr..] {
        proj_exprs.push(PlanExpr::Column {
            index: inner_schema.len(),
            name: column.name.clone(),
            span: None,
        });
        inner_schema.push(column.clone());
    }

    let inner_aggregate = rebuild_aggregate(
        input,
        group_by,
        inner_aggr_exprs,
        inner_schema,
        grouping_sets,
    );

    LogicalPlan::Projection {
        input: Box::new(inner_aggregate),
        exprs: proj_exprs,
        schema,
    }
}

/// Reassemble an unchanged `Aggregate` (the no-rewrite path).
fn rebuild_aggregate(
    input: LogicalPlan,
    group_by: Vec<PlanExpr>,
    aggr_exprs: Vec<PlanExpr>,
    schema: Vec<ColumnInfo>,
    grouping_sets: Option<Vec<Vec<usize>>>,
) -> LogicalPlan {
    let input = Box::new(input);
    if let Some(grouping_sets) = grouping_sets {
        LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        }
    } else {
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        }
    }
}

/// Wrap `expr` in a `CAST(… AS DOUBLE)`.
fn cast_f64(expr: PlanExpr) -> PlanExpr {
    PlanExpr::Cast {
        expr: Box::new(expr),
        data_type: DataType::Float64,
        span: None,
    }
}

/// Inline a single SOURCE fragment's plan in place of the `ExchangeNode`
/// that references it, walking through the schema-preserving wrappers
/// (`Projection`, `Filter`) the fragmenter may leave above a source
/// exchange. Used by the A1 map-side fuse to drop the exchange between a
/// PartialAggregate and the scan it sits on. Returns `None` if the target
/// `ExchangeNode` isn't reachable through those wrappers — the caller then
/// keeps the separate-fragment path, so this is always safe.
/// Output partitioning for a partial aggregate fused into `join`, or
/// `None` when fusing would change the join's task count.
///
/// A `HashPartitioned` join runs one task per bucket of its inputs, and its
/// task count follows its output partitioning. A partial aggregate's
/// `Single` output would make it one task, which reads bucket 0 only and
/// serializes the whole join; `Hash { columns: [] }` keeps the tasks and
/// still gives each one a single output partition. A hash-partitioned
/// partial output keeps them only when its partition count is the join's.
/// Other joins (a broadcast join in its probe scan's fragment) size their
/// tasks from their scans, so any output works.
fn fused_join_output(
    join: &PlanFragment,
    partial: &PartitioningScheme,
) -> Option<PartitioningScheme> {
    let join_tasks = match (&join.fragment_type, &join.output_partitioning) {
        (
            FragmentType::HashPartitioned,
            PartitioningScheme::Hash {
                partition_count, ..
            },
        ) => *partition_count,
        _ => return Some(partial.clone()),
    };
    match partial {
        PartitioningScheme::Single => Some(PartitioningScheme::Hash {
            columns: Vec::new(),
            partition_count: join_tasks,
        }),
        PartitioningScheme::Hash {
            partition_count, ..
        } if *partition_count == join_tasks => Some(partial.clone()),
        _ => None,
    }
}

fn inline_source_exchange(
    plan: LogicalPlan,
    target: StageId,
    replacement: &LogicalPlan,
) -> Option<LogicalPlan> {
    match plan {
        LogicalPlan::ExchangeNode { stage_id, .. } if stage_id == target => {
            Some(replacement.clone())
        }
        LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } => inline_source_exchange(*input, target, replacement).map(|inner| {
            LogicalPlan::Projection {
                input: Box::new(inner),
                exprs,
                schema,
            }
        }),
        LogicalPlan::Filter { input, predicate } => {
            inline_source_exchange(*input, target, replacement).map(|inner| LogicalPlan::Filter {
                input: Box::new(inner),
                predicate,
            })
        }
        _ => None,
    }
}

/// A fragment that runs an INTERSECT or EXCEPT in one task (see
/// `PlanFragmenter::split_set_op`).
fn is_single_task_set_op(fragment: &PlanFragment) -> bool {
    fragment.fragment_type == FragmentType::Fixed
        && fragment.output_partitioning == PartitioningScheme::Single
        && matches!(
            fragment.root,
            LogicalPlan::Intersect { .. } | LogicalPlan::Except { .. }
        )
}

/// Moves `plan`, which reads `fragment` through its exchange, into
/// `fragment` over the fragment's root, and returns the exchange that now
/// reads the result, and `true`. `plan` unchanged and `false` when it reads
/// the exchange through an operator [`replace_first_exchange`] does not
/// descend into. Only for a fragment that runs one task: `plan` then sees
/// all its rows, as it did through the exchange.
pub(crate) fn fuse_over_fragment(
    plan: LogicalPlan,
    fragment: &mut PlanFragment,
) -> (LogicalPlan, bool) {
    let fragment_root = std::mem::replace(&mut fragment.root, LogicalPlan::OneRow);
    match replace_first_exchange(plan, fragment.id, fragment_root) {
        (fused, None) => {
            let schema = fused.schema();
            fragment.root = fused;
            let exchange = LogicalPlan::ExchangeNode {
                stage_id: fragment.id,
                schema,
            };
            (exchange, true)
        }
        (plan, Some(fragment_root)) => {
            fragment.root = fragment_root;
            (plan, false)
        }
    }
}

fn replace_first_exchange_or_fallback(
    plan: LogicalPlan,
    target: StageId,
    replacement: LogicalPlan,
) -> LogicalPlan {
    let (rewritten, unused_replacement) = replace_first_exchange(plan, target, replacement);
    if let Some(replacement) = unused_replacement {
        replacement
    } else {
        rewritten
    }
}

fn replace_first_exchange(
    plan: LogicalPlan,
    target: StageId,
    replacement: LogicalPlan,
) -> (LogicalPlan, Option<LogicalPlan>) {
    match plan {
        LogicalPlan::ExchangeNode { stage_id, .. } if stage_id == target => (replacement, None),
        LogicalPlan::UnionAll { mut inputs } => {
            let mut pending = Some(replacement);
            for input in &mut inputs {
                let Some(replacement) = pending else { break };
                let plan = std::mem::replace(input, LogicalPlan::OneRow);
                (*input, pending) = replace_first_exchange(plan, target, replacement);
            }
            (LogicalPlan::UnionAll { inputs }, pending)
        }
        LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Projection {
                    input: Box::new(input),
                    exprs,
                    schema,
                },
                replacement,
            )
        }
        LogicalPlan::Filter { input, predicate } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                },
                replacement,
            )
        }
        LogicalPlan::Sort { input, order_by } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Sort {
                    input: Box::new(input),
                    order_by,
                },
                replacement,
            )
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Limit {
                    input: Box::new(input),
                    limit,
                    offset,
                },
                replacement,
            )
        }
        LogicalPlan::Distinct { input } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Distinct {
                    input: Box::new(input),
                },
                replacement,
            )
        }
        LogicalPlan::Window { input, functions } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Window {
                    input: Box::new(input),
                    functions,
                },
                replacement,
            )
        }
        LogicalPlan::ProjectSet {
            input,
            srfs,
            schema,
        } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::rebuild_project_set(Box::new(input), srfs, schema),
                replacement,
            )
        }
        LogicalPlan::AssignUniqueId { input, id_column } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::AssignUniqueId {
                    input: Box::new(input),
                    id_column,
                },
                replacement,
            )
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Aggregate {
                    input: Box::new(input),
                    group_by,
                    aggr_exprs,
                    schema,
                },
                replacement,
            )
        }
        LogicalPlan::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::PartialAggregate {
                    input: Box::new(input),
                    group_by,
                    aggr_exprs,
                    schema,
                },
                replacement,
            )
        }
        LogicalPlan::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::FinalAggregate {
                    input: Box::new(input),
                    group_by,
                    aggr_exprs,
                    schema,
                },
                replacement,
            )
        }
        LogicalPlan::Explain { input, analyze } => {
            let (input, replacement) = replace_first_exchange(*input, target, replacement);
            (
                LogicalPlan::Explain {
                    input: Box::new(input),
                    analyze,
                },
                replacement,
            )
        }
        other => (other, Some(replacement)),
    }
}

/// Splits a ROLLUP whose aggregates are all decomposable into an Aggregate
/// at the finest level (all keys) and a function that builds the rollup
/// over that Aggregate's output. The rollup's keys become the inner output's
/// key columns and each aggregate merges the inner values: `COUNT` becomes
/// `SUM` of the counts, the others apply the same function again.
///
/// `SUM` over no rows is NULL where `COUNT` is 0, so on an empty input the
/// grand-total row's counts are mapped back to 0 by a projection on top.
fn pre_aggregate_rollup(
    input: LogicalPlan,
    group_by: Vec<PlanExpr>,
    grouping_sets: Vec<Vec<usize>>,
    aggr_exprs: Vec<PlanExpr>,
    schema: Vec<ColumnInfo>,
) -> (LogicalPlan, impl FnOnce(LogicalPlan) -> LogicalPlan) {
    let n_keys = group_by.len();
    let inner_schema = schema[..n_keys + aggr_exprs.len()].to_vec();
    let rollup_group_by: Vec<PlanExpr> = inner_schema[..n_keys]
        .iter()
        .enumerate()
        .map(|(index, column)| PlanExpr::Column {
            index,
            name: column.name.clone(),
            span: None,
        })
        .collect();
    let rollup_aggr_exprs: Vec<PlanExpr> = aggr_exprs
        .iter()
        .enumerate()
        .map(|(i, a)| build_final_aggr_expr(a, n_keys + i, &inner_schema))
        .collect();
    let count_positions: Vec<usize> = aggr_exprs
        .iter()
        .enumerate()
        .filter(|(_, a)| {
            matches!(a, PlanExpr::Function { name, .. } if name.eq_ignore_ascii_case("COUNT"))
        })
        .map(|(i, _)| n_keys + i)
        .collect();
    let inner = LogicalPlan::Aggregate {
        input: Box::new(input),
        group_by,
        aggr_exprs,
        schema: inner_schema,
    };
    let build = move |inner_plan: LogicalPlan| {
        // The summed counts are NULL until the projection below maps them.
        let mut rollup_schema = schema.clone();
        for &index in &count_positions {
            rollup_schema[index].nullable = true;
        }
        let rollup = LogicalPlan::RollupAggregate {
            input: Box::new(inner_plan),
            group_by: rollup_group_by,
            grouping_sets,
            aggr_exprs: rollup_aggr_exprs,
            schema: rollup_schema,
        };
        if count_positions.is_empty() {
            return rollup;
        }
        let exprs = schema
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let value = PlanExpr::Column {
                    index,
                    name: column.name.clone(),
                    span: None,
                };
                if count_positions.contains(&index) {
                    zero_if_null(value)
                } else {
                    value
                }
            })
            .collect();
        LogicalPlan::Projection {
            input: Box::new(rollup),
            exprs,
            schema,
        }
    };
    (inner, build)
}

fn zero_if_null(expr: PlanExpr) -> PlanExpr {
    PlanExpr::CaseExpr {
        operand: None,
        when_clauses: vec![(
            PlanExpr::IsNull {
                expr: Box::new(expr.clone()),
                span: None,
            },
            PlanExpr::Literal {
                value: arneb_common::types::ScalarValue::Int64(0),
                span: None,
            },
        )],
        else_result: Some(Box::new(expr)),
        span: None,
    }
}

fn is_decomposable_for_split(aggr_exprs: &[PlanExpr]) -> bool {
    if aggr_exprs.is_empty() {
        return false;
    }
    aggr_exprs.iter().all(|e| match e {
        PlanExpr::Function { name, distinct, .. } => {
            if *distinct {
                return false;
            }
            matches!(
                name.to_uppercase().as_str(),
                "SUM"
                    | "COUNT"
                    | "MIN"
                    | "MAX"
                    | "BOOL_AND"
                    | "BOOL_OR"
                    | "ARBITRARY"
                    | "ANY_VALUE"
                    | "__APPROX_SET"
                    | "__APPROX_SET_MERGE"
            )
        }
        _ => false,
    })
}

/// Build the FinalAggregate's aggr_expr referencing the partial output
/// at `partial_idx`. COUNT becomes SUM of the partial counts, and sketches of
/// distinct values are merged. The other
/// decomposable aggregates apply the same function to the partial values.
pub fn build_final_aggr_expr(
    original: &PlanExpr,
    partial_idx: usize,
    partial_schema: &[ColumnInfo],
) -> PlanExpr {
    let PlanExpr::Function { name, .. } = original else {
        return original.clone();
    };
    let final_name = match name.to_uppercase().as_str() {
        "COUNT" => "SUM".to_string(),
        "__APPROX_SET" => APPROX_SET_MERGE.to_string(),
        _ => name.clone(),
    };
    let col_name = partial_schema
        .get(partial_idx)
        .map(|c| c.name.clone())
        .unwrap_or_default();
    PlanExpr::Function {
        order_by: None,
        name: final_name,
        args: vec![PlanExpr::Column {
            index: partial_idx,
            name: col_name,
            span: None,
        }],
        distinct: false,
        span: None,
    }
}

/// Best-effort column name for a group-by expression at `final_idx` in
/// the partial output. Used for display/serialization only; the index
/// is what matters at runtime.
fn column_name_for_expr(
    expr: &PlanExpr,
    partial_schema: &[ColumnInfo],
    final_idx: usize,
) -> String {
    if let PlanExpr::Column { name, .. } = expr {
        return name.clone();
    }
    partial_schema
        .get(final_idx)
        .map(|c| c.name.clone())
        .unwrap_or_default()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggregateOutputColumn {
    Group(usize),
    Aggregate(usize),
}

fn aggregate_projection_output_order(
    exprs: &[PlanExpr],
    group_count: usize,
    aggr_count: usize,
) -> Option<Vec<AggregateOutputColumn>> {
    exprs
        .iter()
        .map(|expr| match expr {
            PlanExpr::Column { index, .. } if *index < group_count => {
                Some(AggregateOutputColumn::Group(*index))
            }
            PlanExpr::Column { index, .. } if *index < group_count + aggr_count => {
                Some(AggregateOutputColumn::Aggregate(*index - group_count))
            }
            _ => None,
        })
        .collect()
}

fn parent_projection_preserves_natural_aggregate_order(
    parent_projection: Option<&[PlanExpr]>,
    group_count: usize,
    aggr_count: usize,
) -> bool {
    let Some(exprs) = parent_projection else {
        return true;
    };
    let Some(output_order) = aggregate_projection_output_order(exprs, group_count, aggr_count)
    else {
        return true;
    };
    let natural_order: Vec<AggregateOutputColumn> = (0..group_count)
        .map(AggregateOutputColumn::Group)
        .chain((0..aggr_count).map(AggregateOutputColumn::Aggregate))
        .collect();
    output_order == natural_order
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{PlanExpr, SortExpr, WindowFunctionDef};
    use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference};
    use arneb_sql_parser::ast;

    fn scan(name: &str) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: vec![ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int32,
                nullable: false,
            }],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn scan_with_columns(name: &str, columns: &[&str]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: columns
                .iter()
                .map(|column| ColumnInfo {
                    name: (*column).into(),
                    data_type: DataType::Int32,
                    nullable: false,
                })
                .collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn qualified_scan(name: &str, columns: &[(&str, DataType)]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::parse(name).expect("valid table reference"),
            schema: columns
                .iter()
                .map(|(column, data_type)| ColumnInfo {
                    name: (*column).into(),
                    data_type: data_type.clone(),
                    nullable: false,
                })
                .collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn count_table_scans_in_plan(plan: &LogicalPlan, table_name: &str) -> usize {
        match plan {
            LogicalPlan::TableScan { table, .. } => usize::from(table.table == table_name),
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Explain { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::RollupAggregate { input, .. }
            | LogicalPlan::PartialAggregate { input, .. }
            | LogicalPlan::FinalAggregate { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::ProjectSet { input, .. }
            | LogicalPlan::AssignUniqueId { input, .. } => {
                count_table_scans_in_plan(input, table_name)
            }
            LogicalPlan::Join { left, right, .. }
            | LogicalPlan::SemiJoin { left, right, .. }
            | LogicalPlan::AntiJoin { left, right, .. }
            | LogicalPlan::Intersect { left, right }
            | LogicalPlan::Except { left, right } => {
                count_table_scans_in_plan(left, table_name)
                    + count_table_scans_in_plan(right, table_name)
            }
            LogicalPlan::UnionAll { inputs } => inputs
                .iter()
                .map(|input| count_table_scans_in_plan(input, table_name))
                .sum(),
            LogicalPlan::ScalarSubquery { subplan } => {
                count_table_scans_in_plan(subplan, table_name)
            }
            LogicalPlan::CreateTableAsSelect { source, .. }
            | LogicalPlan::InsertInto { source, .. } => {
                count_table_scans_in_plan(source, table_name)
            }
            LogicalPlan::CreateView { plan, .. } => count_table_scans_in_plan(plan, table_name),
            LogicalPlan::ExchangeNode { .. }
            | LogicalPlan::EmptyRelation { .. }
            | LogicalPlan::OneRow
            | LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::DeleteFrom { .. }
            | LogicalPlan::DropView { .. } => 0,
        }
    }

    fn count_table_scans_in_fragments(fragment: &PlanFragment, table_name: &str) -> usize {
        count_table_scans_in_plan(&fragment.root, table_name)
            + fragment
                .source_fragments
                .iter()
                .map(|source| count_table_scans_in_fragments(source, table_name))
                .sum::<usize>()
    }

    fn find_source_scan_fragment<'a>(
        fragment: &'a PlanFragment,
        table_name: &str,
    ) -> Option<&'a PlanFragment> {
        if fragment.fragment_type == FragmentType::Source
            && count_table_scans_in_plan(&fragment.root, table_name) > 0
        {
            return Some(fragment);
        }
        fragment
            .source_fragments
            .iter()
            .find_map(|source| find_source_scan_fragment(source, table_name))
    }

    fn table_scan_reference<'a>(
        plan: &'a LogicalPlan,
        table_name: &str,
    ) -> Option<&'a TableReference> {
        match plan {
            LogicalPlan::TableScan { table, .. } if table.table == table_name => Some(table),
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Explain { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::RollupAggregate { input, .. }
            | LogicalPlan::PartialAggregate { input, .. }
            | LogicalPlan::FinalAggregate { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::AssignUniqueId { input, .. } => table_scan_reference(input, table_name),
            LogicalPlan::Join { left, right, .. }
            | LogicalPlan::SemiJoin { left, right, .. }
            | LogicalPlan::AntiJoin { left, right, .. }
            | LogicalPlan::Intersect { left, right }
            | LogicalPlan::Except { left, right } => table_scan_reference(left, table_name)
                .or_else(|| table_scan_reference(right, table_name)),
            LogicalPlan::UnionAll { inputs } => inputs
                .iter()
                .find_map(|input| table_scan_reference(input, table_name)),
            LogicalPlan::ScalarSubquery { subplan } => table_scan_reference(subplan, table_name),
            LogicalPlan::CreateTableAsSelect { source, .. }
            | LogicalPlan::InsertInto { source, .. } => table_scan_reference(source, table_name),
            LogicalPlan::CreateView { plan, .. } => table_scan_reference(plan, table_name),
            _ => None,
        }
    }

    #[test]
    fn postgres_topn_places_primary_key_and_candidate_reads_separately() {
        for (sort_column, primary_key, expression) in
            [(0, true, false), (1, false, false), (0, false, true)]
        {
            let mut scan = qualified_scan(
                "pg.public.t",
                &[("id", DataType::Int64), ("score", DataType::Int32)],
            );
            let LogicalPlan::TableScan { properties, .. } = &mut scan else {
                unreachable!()
            };
            properties.insert(crate::topn::TOPN_KEY.into(), "id".into());
            let key = column(sort_column, ["id", "score"][sort_column]);
            let expr = if expression {
                PlanExpr::BinaryOp {
                    left: Box::new(key),
                    op: BinaryOp::Plus,
                    right: Box::new(PlanExpr::Literal {
                        value: ScalarValue::Int64(1),
                        span: None,
                    }),
                    span: None,
                }
            } else {
                key
            };
            let order_by = vec![SortExpr {
                expr,
                asc: false,
                nulls_first: false,
            }];
            let plan = LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(scan),
                    order_by,
                }),
                limit: Some(3),
                offset: None,
            };
            let result = PlanFragmenter::new().with_worker_count(2).fragment(plan);
            assert_eq!(result.source_fragments.len(), 1);
            assert_eq!(
                crate::topn::scan_topn(&result.source_fragments[0].root)
                    .unwrap()
                    .primary_key,
                primary_key
            );
            let LogicalPlan::Limit {
                input,
                limit: Some(3),
                ..
            } = result.root
            else {
                panic!("expected global limit")
            };
            assert!(matches!(*input, LogicalPlan::Sort { .. }));
        }
    }

    #[test]
    fn postgres_primary_key_topn_keeps_global_limit_below_filter_and_aggregate() {
        let mut scan = qualified_scan(
            "pg.public.t",
            &[("id", DataType::Int64), ("name", DataType::Utf8)],
        );
        let LogicalPlan::TableScan { properties, .. } = &mut scan else {
            unreachable!()
        };
        properties.insert(crate::topn::TOPN_KEY.into(), "id".into());
        let inner = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: PlanExpr::BinaryOp {
                op: BinaryOp::Eq,
                left: Box::new(column(1, "name")),
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Utf8("x".into()),
                    span: None,
                }),
                span: None,
            },
        };
        let topn = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(inner),
                order_by: vec![SortExpr {
                    expr: column(0, "id"),
                    asc: true,
                    nulls_first: false,
                }],
            }),
            limit: Some(10),
            offset: None,
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(topn.clone()),
            predicate: PlanExpr::BinaryOp {
                op: BinaryOp::Gt,
                left: Box::new(column(0, "id")),
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int64(0),
                    span: None,
                }),
                span: None,
            },
        };
        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(topn),
            group_by: vec![],
            aggr_exprs: vec![PlanExpr::Function {
                name: "SUM".into(),
                args: vec![column(0, "id")],
                distinct: false,
                order_by: None,
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: "sum".into(),
                data_type: DataType::Int64,
                nullable: true,
            }],
        };
        for parent in [filter, aggregate] {
            let root = PlanFragmenter::new().with_worker_count(2).fragment(parent);
            let mut stage = &root;
            while !stage.source_fragments.is_empty() {
                assert_eq!(stage.source_fragments.len(), 1);
                if let Some(LogicalPlan::Limit {
                    input,
                    limit: Some(10),
                    ..
                }) = crate::plan_children(&stage.root).first()
                {
                    assert!(
                        matches!(input.as_ref(), LogicalPlan::Sort {input, ..} if matches!(input.as_ref(), LogicalPlan::ExchangeNode {..}))
                    );
                    break;
                }
                stage = &stage.source_fragments[0];
            }
            let [source] = stage.source_fragments.as_slice() else {
                panic!("expected global TopN above source exchange")
            };
            assert!(crate::topn::scan_topn(&source.root).unwrap().primary_key);
        }
    }

    #[test]
    fn fragment_simple_scan() {
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(scan("t"));
        // Root is FIXED, with one SOURCE child.
        assert_eq!(result.fragment_type, FragmentType::Fixed);
        assert_eq!(result.source_fragments.len(), 1);
        assert_eq!(
            result.source_fragments[0].fragment_type,
            FragmentType::Source
        );
        assert!(matches!(result.root, LogicalPlan::ExchangeNode { .. }));
    }

    #[test]
    fn fragment_filter_scan_pushes_filter_to_worker() {
        // W1 MVP (2026-05-20): Filter sitting directly above TableScan is
        // pushed INTO the source fragment so workers emit already-filtered
        // rows. Coord sees just `ExchangeNode` at root level.
        let plan = LogicalPlan::Filter {
            input: Box::new(scan("t")),
            predicate: PlanExpr::Literal {
                value: ScalarValue::Boolean(true),
                span: None,
            },
        };
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);
        assert_eq!(result.fragment_type, FragmentType::Fixed);
        assert_eq!(result.source_fragments.len(), 1);
        // Root collapsed to the ExchangeNode placeholder — Filter moved
        // into the worker fragment below.
        assert!(matches!(result.root, LogicalPlan::ExchangeNode { .. }));
        assert!(matches!(
            result.source_fragments[0].root,
            LogicalPlan::Filter { .. }
        ));
    }

    #[test]
    fn fragment_column_subset_projection_scan_stays_in_source_fragment() {
        let _fold = set_minimal_join_carry_fragment_fold_for_test(true);
        let plan = LogicalPlan::Projection {
            input: Box::new(scan_with_columns("t", &["id", "payload", "dead"])),
            exprs: vec![
                PlanExpr::Column {
                    index: 0,
                    name: "id".to_string(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 1,
                    name: "payload".to_string(),
                    span: None,
                },
            ],
            schema: vec![
                ColumnInfo {
                    name: "id".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "payload".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
            ],
        };

        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);

        assert_eq!(result.source_fragments.len(), 1);
        assert!(
            matches!(result.root, LogicalPlan::ExchangeNode { .. }),
            "projection should be folded below the exchange"
        );
        assert!(
            matches!(
                result.source_fragments[0].root,
                LogicalPlan::Projection { .. }
            ),
            "source fragment should own the column-subset projection"
        );
        assert_eq!(result.root.schema().len(), 2);
        assert_eq!(result.source_fragments[0].root.schema().len(), 2);
    }

    #[test]
    fn fragment_join_creates_dedicated_join_fragment() {
        // W3-Join (2026-05-20): a Join becomes its own worker-side
        // fragment, with the two scan-source fragments as children of
        // that join fragment. The ROOT fragment sees only an
        // `ExchangeNode` pointing to the join fragment.
        let plan = LogicalPlan::Join {
            left: Box::new(scan("left_table")),
            right: Box::new(scan("right_table")),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::None,
            dynamic_filter_ids: Vec::new(),
        };
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);
        // Root has exactly one source: the join fragment.
        assert_eq!(result.source_fragments.len(), 1);
        assert!(matches!(result.root, LogicalPlan::ExchangeNode { .. }));
        // The join fragment's root is the Join node, and it has two
        // children (one per scan).
        assert!(matches!(
            result.source_fragments[0].root,
            LogicalPlan::Join { .. }
        ));
        assert_eq!(result.source_fragments[0].source_fragments.len(), 2);
    }

    #[test]
    fn fragment_global_window_over_grouped_scan_keeps_scan_as_single_source_fragment() {
        let lineitem = LogicalPlan::Filter {
            input: Box::new(qualified_scan(
                "datalake.tpch.lineitem",
                &[
                    ("l_suppkey", DataType::Int32),
                    ("l_extendedprice", DataType::Float64),
                    ("l_discount", DataType::Float64),
                ],
            )),
            predicate: PlanExpr::Literal {
                value: ScalarValue::Boolean(true),
                span: None,
            },
        };
        let revenue_schema = vec![
            ColumnInfo {
                name: "supplier_no".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "total_revenue".into(),
                data_type: DataType::Float64,
                nullable: false,
            },
        ];
        let revenue = LogicalPlan::Aggregate {
            input: Box::new(lineitem),
            group_by: vec![column(0, "l_suppkey")],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "SUM".into(),
                args: vec![column(1, "l_extendedprice")],
                distinct: false,
                span: None,
            }],
            schema: revenue_schema,
        };
        let windowed_revenue = LogicalPlan::Window {
            input: Box::new(revenue),
            functions: vec![WindowFunctionDef {
                name: "MAX".into(),
                args: vec![column(1, "total_revenue")],
                partition_by: Vec::new(),
                order_by: Vec::new(),
                frame: arneb_sql_parser::ast::WindowFrame::Range,
                ignore_nulls: false,
                distinct: false,
                arg_order: vec![],
                output_name: "__cte_max".into(),
            }],
        };
        let plan = LogicalPlan::Join {
            left: Box::new(scan_with_columns("supplier", &["s_suppkey"])),
            right: Box::new(windowed_revenue),
            join_type: ast::JoinType::Inner,
            condition: JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(column(0, "s_suppkey")),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 1,
                    name: "supplier_no".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };

        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);

        assert_eq!(
            count_table_scans_in_fragments(&result, "lineitem"),
            1,
            "window-wrapped revenue CTE must not duplicate or orphan the lineitem scan"
        );
        let lineitem_source = find_source_scan_fragment(&result, "lineitem")
            .expect("lineitem scan should be owned by a Source fragment");
        let table = table_scan_reference(&lineitem_source.root, "lineitem")
            .expect("source fragment should contain the lineitem scan");
        assert_eq!(table.catalog.as_deref(), Some("datalake"));
        assert_eq!(table.schema.as_deref(), Some("tpch"));
        assert_eq!(table.table, "lineitem");
    }

    #[test]
    fn fragment_partitioned_window_runs_in_its_own_single_fragment() {
        // rank() OVER (PARTITION BY k ORDER BY v) over a scan, joined to
        // another table: the window must not be folded into the join's
        // (hash-partitioned) fragment, where a task sees a slice of a window
        // partition.
        let windowed = LogicalPlan::Window {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(scan_with_columns("facts", &["k", "v"])),
                order_by: vec![
                    SortExpr {
                        expr: column(0, "k"),
                        asc: true,
                        nulls_first: false,
                    },
                    SortExpr {
                        expr: column(1, "v"),
                        asc: true,
                        nulls_first: false,
                    },
                ],
            }),
            functions: vec![WindowFunctionDef {
                name: "RANK".into(),
                args: Vec::new(),
                partition_by: vec![column(0, "k")],
                order_by: vec![SortExpr {
                    expr: column(1, "v"),
                    asc: true,
                    nulls_first: false,
                }],
                frame: arneb_sql_parser::ast::WindowFrame::Range,
                ignore_nulls: false,
                distinct: false,
                arg_order: vec![],
                output_name: "r".into(),
            }],
        };
        let plan = LogicalPlan::Join {
            left: Box::new(windowed),
            right: Box::new(scan_with_columns("dims", &["d_k"])),
            join_type: ast::JoinType::Inner,
            condition: JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(column(0, "k")),
                op: ast::BinaryOp::Eq,
                right: Box::new(column(3, "d_k")),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };

        let result = PlanFragmenter::new().fragment(plan);

        fn window_fragments(f: &PlanFragment, out: &mut Vec<(FragmentType, bool)>) {
            if matches!(f.root, LogicalPlan::Window { .. }) {
                out.push((
                    f.fragment_type.clone(),
                    matches!(f.output_partitioning, PartitioningScheme::Single),
                ));
            }
            for s in &f.source_fragments {
                window_fragments(s, out);
            }
        }
        let mut found = Vec::new();
        window_fragments(&result, &mut found);
        assert_eq!(found, vec![(FragmentType::Fixed, true)]);
    }

    fn column(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    fn semi_join_plan() -> LogicalPlan {
        LogicalPlan::SemiJoin {
            left: Box::new(scan_with_columns("left_table", &["l_id", "l_payload"])),
            right: Box::new(scan_with_columns("right_table", &["r_payload", "r_id"])),
            left_key: column(0, "l_id"),
            right_key: column(1, "r_id"),
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        }
    }

    fn anti_join_plan() -> LogicalPlan {
        LogicalPlan::AntiJoin {
            left: Box::new(scan_with_columns("left_table", &["l_id", "l_payload"])),
            right: Box::new(scan_with_columns("right_table", &["r_payload", "r_id"])),
            left_key: column(0, "l_id"),
            right_key: column(1, "r_id"),
            residual: None,
            probe_side_filter_ids: Vec::new(),
        }
    }

    fn semi_join_with_aggregate_build() -> LogicalPlan {
        let aggregate_schema = vec![
            ColumnInfo {
                name: "r_id".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "sum_payload".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
        ];
        LogicalPlan::SemiJoin {
            left: Box::new(scan_with_columns("left_table", &["l_id", "l_payload"])),
            right: Box::new(LogicalPlan::Aggregate {
                input: Box::new(scan_with_columns("right_table", &["r_payload", "r_id"])),
                group_by: vec![column(1, "r_id")],
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: None,
                    name: "SUM".into(),
                    args: vec![column(0, "r_payload")],
                    distinct: false,
                    span: None,
                }],
                schema: aggregate_schema,
            }),
            left_key: column(0, "l_id"),
            right_key: column(0, "r_id"),
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        }
    }

    fn stats_for_aggregate_build(build_rows: u64, build_ndv: u64) -> crate::cost::CatalogStats {
        let mut columns = std::collections::HashMap::new();
        columns.insert(
            "r_id".to_string(),
            arneb_catalog::ColumnStatistics {
                ndv: Some(build_ndv),
                ..arneb_catalog::ColumnStatistics::default()
            },
        );

        let mut stats = crate::cost::CatalogStats::new();
        stats.insert(
            TableReference::table("left_table"),
            arneb_catalog::TableStatistics {
                row_count: Some(10_000_000),
                size_bytes: Some(80_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats.insert(
            TableReference::table("right_table"),
            arneb_catalog::TableStatistics {
                row_count: Some(build_rows),
                size_bytes: Some(build_rows * 8),
                columns,
            },
        );
        stats
    }

    fn assert_hash_partitioning(
        partitioning: &PartitioningScheme,
        expected_columns: &[usize],
    ) -> usize {
        let PartitioningScheme::Hash {
            columns,
            partition_count,
        } = partitioning
        else {
            panic!("expected Hash partitioning, got {partitioning:?}");
        };
        assert_eq!(columns, expected_columns);
        assert!(
            *partition_count >= 2,
            "partitioned semi/anti joins should use at least 2 partitions"
        );
        *partition_count
    }

    #[test]
    fn high_cardinality_aggregate_semi_build_prefers_hash_when_gate_enabled() {
        let _gate = set_partitioned_semi_join_for_test(true);
        let _pfa = set_parallel_final_agg_for_test(false);
        let mut frag = PlanFragmenter::new()
            .with_worker_count(4)
            .with_partition_policy(1_000_000, 64)
            .with_broadcast_threshold(Some(512 * 1024 * 1024))
            .with_stats(Some(std::sync::Arc::new(stats_for_aggregate_build(
                8_000_000, 5_000_000,
            ))));
        let result = frag.fragment(semi_join_with_aggregate_build());
        let join_frag = &result.source_fragments[0];

        assert_eq!(join_frag.fragment_type, FragmentType::HashPartitioned);
        assert!(matches!(join_frag.root, LogicalPlan::SemiJoin { .. }));
        assert_eq!(join_frag.source_fragments.len(), 2);
        let join_n = assert_hash_partitioning(&join_frag.output_partitioning, &[]);
        assert_hash_partitioning(&join_frag.source_fragments[0].output_partitioning, &[0]);

        let build_final = &join_frag.source_fragments[1];
        let build_n = assert_hash_partitioning(&build_final.output_partitioning, &[0]);
        assert_eq!(build_n, join_n);
        assert_eq!(build_final.fragment_type, FragmentType::HashPartitioned);
        assert!(matches!(
            build_final.root,
            LogicalPlan::FinalAggregate { .. }
        ));
        assert_eq!(build_final.source_fragments.len(), 1);
        let partial_n =
            assert_hash_partitioning(&build_final.source_fragments[0].output_partitioning, &[0]);
        assert_eq!(partial_n, join_n);
        assert!(matches!(
            build_final.source_fragments[0].root,
            LogicalPlan::PartialAggregate { .. }
        ));
    }

    #[test]
    fn small_aggregate_semi_build_does_not_trigger_hash_override() {
        let _gate = set_partitioned_semi_join_for_test(true);
        let _pfa = set_parallel_final_agg_for_test(false);
        let mut frag = PlanFragmenter::new()
            .with_worker_count(4)
            .with_partition_policy(1_000_000, 64)
            .with_broadcast_threshold(Some(512 * 1024 * 1024))
            .with_stats(Some(std::sync::Arc::new(stats_for_aggregate_build(
                10_000, 10,
            ))));
        let result = frag.fragment(semi_join_with_aggregate_build());
        let join_frag = &result.source_fragments[0];

        assert_eq!(join_frag.fragment_type, FragmentType::Fixed);
        assert_eq!(join_frag.output_partitioning, PartitioningScheme::Single);
        assert!(matches!(join_frag.root, LogicalPlan::SemiJoin { .. }));
        assert_eq!(join_frag.source_fragments.len(), 2);
        assert_eq!(
            join_frag.source_fragments[1].output_partitioning,
            PartitioningScheme::Single
        );
    }

    #[test]
    fn high_cardinality_aggregate_semi_build_gate_off_preserves_fallback_shape() {
        let _gate = set_partitioned_semi_join_for_test(false);
        let _pfa = set_parallel_final_agg_for_test(false);
        let mut frag = PlanFragmenter::new()
            .with_worker_count(4)
            .with_partition_policy(1_000_000, 64)
            .with_broadcast_threshold(Some(512 * 1024 * 1024))
            .with_stats(Some(std::sync::Arc::new(stats_for_aggregate_build(
                8_000_000, 5_000_000,
            ))));
        let result = frag.fragment(semi_join_with_aggregate_build());
        let join_frag = &result.source_fragments[0];

        assert_eq!(join_frag.fragment_type, FragmentType::Fixed);
        assert_eq!(join_frag.output_partitioning, PartitioningScheme::Single);
        assert!(matches!(join_frag.root, LogicalPlan::SemiJoin { .. }));
        assert_eq!(
            join_frag.source_fragments[1].output_partitioning,
            PartitioningScheme::Single
        );
    }

    #[test]
    fn partitioned_semi_join_hashes_both_children_when_gate_enabled() {
        let _gate = set_partitioned_semi_join_for_test(true);
        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(semi_join_plan());
        let join_frag = &result.source_fragments[0];

        assert_eq!(join_frag.fragment_type, FragmentType::HashPartitioned);
        assert!(matches!(join_frag.root, LogicalPlan::SemiJoin { .. }));
        assert_eq!(join_frag.source_fragments.len(), 2);

        let join_n = assert_hash_partitioning(&join_frag.output_partitioning, &[]);
        let left_n =
            assert_hash_partitioning(&join_frag.source_fragments[0].output_partitioning, &[0]);
        let right_n =
            assert_hash_partitioning(&join_frag.source_fragments[1].output_partitioning, &[1]);
        assert_eq!(left_n, join_n);
        assert_eq!(right_n, join_n);
    }

    #[test]
    fn partitioned_anti_join_hashes_both_children_when_gate_enabled() {
        let _gate = set_partitioned_semi_join_for_test(true);
        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(anti_join_plan());
        let join_frag = &result.source_fragments[0];

        assert_eq!(join_frag.fragment_type, FragmentType::HashPartitioned);
        assert!(matches!(join_frag.root, LogicalPlan::AntiJoin { .. }));
        assert_eq!(join_frag.source_fragments.len(), 2);

        let join_n = assert_hash_partitioning(&join_frag.output_partitioning, &[]);
        let left_n =
            assert_hash_partitioning(&join_frag.source_fragments[0].output_partitioning, &[0]);
        let right_n =
            assert_hash_partitioning(&join_frag.source_fragments[1].output_partitioning, &[1]);
        assert_eq!(left_n, join_n);
        assert_eq!(right_n, join_n);
    }

    #[test]
    fn semi_and_anti_join_stay_fixed_single_when_partition_gate_disabled() {
        let _gate = set_partitioned_semi_join_for_test(false);

        let mut semi_frag = PlanFragmenter::new();
        let semi_result = semi_frag.fragment(semi_join_plan());
        let semi_join_frag = &semi_result.source_fragments[0];
        assert_eq!(semi_join_frag.fragment_type, FragmentType::Fixed);
        assert_eq!(
            semi_join_frag.output_partitioning,
            PartitioningScheme::Single
        );
        assert!(matches!(semi_join_frag.root, LogicalPlan::SemiJoin { .. }));

        let mut anti_frag = PlanFragmenter::new();
        let anti_result = anti_frag.fragment(anti_join_plan());
        let anti_join_frag = &anti_result.source_fragments[0];
        assert_eq!(anti_join_frag.fragment_type, FragmentType::Fixed);
        assert_eq!(
            anti_join_frag.output_partitioning,
            PartitioningScheme::Single
        );
        assert!(matches!(anti_join_frag.root, LogicalPlan::AntiJoin { .. }));
    }

    #[test]
    fn partitioned_semi_join_falls_back_when_key_is_not_simple_column() {
        let _gate = set_partitioned_semi_join_for_test(true);
        let mut plan = semi_join_plan();
        if let LogicalPlan::SemiJoin { left_key, .. } = &mut plan {
            *left_key = PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None,
            };
        }

        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];

        assert_eq!(join_frag.fragment_type, FragmentType::Fixed);
        assert_eq!(join_frag.output_partitioning, PartitioningScheme::Single);
        assert!(matches!(join_frag.root, LogicalPlan::SemiJoin { .. }));
    }

    // dist-mxn-nested-joins (2026-06-05): build a synthetic fragment with a
    // hand-set output partitioning, for testing `normalize_chain_partition_counts`
    // directly without depending on cardinality estimation.
    fn hash_frag(
        id: u32,
        ftype: FragmentType,
        cols: Vec<usize>,
        n: usize,
        sources: Vec<PlanFragment>,
    ) -> PlanFragment {
        PlanFragment {
            id: StageId(id),
            fragment_type: ftype,
            root: LogicalPlan::OneRow,
            output_partitioning: PartitioningScheme::Hash {
                columns: cols,
                partition_count: n,
            },
            source_fragments: sources,
        }
    }

    fn count_of(f: &PlanFragment) -> usize {
        f.output_partitioning.partition_count()
    }

    #[test]
    fn normalize_makes_nested_join_chain_uniform_at_max() {
        // Mirrors the q09 boundary: a deep join (n=13) feeds a shallower join
        // (n=2). The coord reads `consumer.partition_count` buckets from a
        // producer that emitted `producer.partition_count` — so a non-uniform
        // chain drops buckets (parent<child) or pulls out-of-range (parent>child).
        // After normalization every hash fragment in the chain shares the max,
        // restoring the M==N exchange invariant.
        let src_a = hash_frag(0, FragmentType::Source, vec![0], 13, vec![]);
        let src_b = hash_frag(1, FragmentType::Source, vec![0], 13, vec![]);
        let join1 = hash_frag(
            2,
            FragmentType::HashPartitioned,
            vec![0],
            13,
            vec![src_a, src_b],
        );
        let src_c = hash_frag(3, FragmentType::Source, vec![0], 2, vec![]);
        // join2 reads n=2 but join1 produces n=13 → the bug.
        let join2 = hash_frag(
            4,
            FragmentType::HashPartitioned,
            vec![1],
            2,
            vec![join1, src_c],
        );
        let mut root = PlanFragment {
            id: StageId(5),
            fragment_type: FragmentType::Fixed,
            root: LogicalPlan::OneRow,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: vec![join2],
        };

        normalize_chain_partition_counts(&mut root);

        // Root (non-hash) is untouched.
        assert!(matches!(
            root.output_partitioning,
            PartitioningScheme::Single
        ));
        let join2 = &root.source_fragments[0];
        assert_eq!(count_of(join2), 13, "join2 normalized to chain max");
        let join1 = &join2.source_fragments[0];
        let src_c = &join2.source_fragments[1];
        assert_eq!(count_of(join1), 13, "join1 stays at chain max");
        assert_eq!(count_of(src_c), 13, "src_c lifted to chain max");
        assert_eq!(count_of(&join1.source_fragments[0]), 13, "src_a at max");
        assert_eq!(count_of(&join1.source_fragments[1]), 13, "src_b at max");
        // Columns are NOT touched by the normalization (only counts).
        let PartitioningScheme::Hash { columns, .. } = &join2.output_partitioning else {
            panic!("join2 should stay Hash");
        };
        assert_eq!(columns, &vec![1], "join2 keys unchanged");
    }

    #[test]
    fn normalize_exempts_broadcast_build() {
        // A broadcast build is subscribed in full (not pulled per-partition), so
        // it must NOT be forced to the probe chain's count — it stays Broadcast.
        let probe = hash_frag(0, FragmentType::Source, vec![0], 8, vec![]);
        let mut build = hash_frag(1, FragmentType::Source, vec![0], 3, vec![]);
        build.output_partitioning = PartitioningScheme::Broadcast;
        let mut root = PlanFragment {
            id: StageId(2),
            fragment_type: FragmentType::HashPartitioned,
            root: LogicalPlan::OneRow,
            output_partitioning: PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 8,
            },
            source_fragments: vec![probe, build],
        };

        normalize_chain_partition_counts(&mut root);

        assert_eq!(count_of(&root), 8);
        assert_eq!(count_of(&root.source_fragments[0]), 8, "probe normalized");
        assert!(
            matches!(
                root.source_fragments[1].output_partitioning,
                PartitioningScheme::Broadcast
            ),
            "broadcast build stays Broadcast (not pulled into the chain)"
        );
    }

    #[test]
    fn normalize_is_idempotent_on_uniform_chain() {
        // The fixed-N=2 case: every fragment already shares the count → no change.
        let src_a = hash_frag(0, FragmentType::Source, vec![0], 2, vec![]);
        let src_b = hash_frag(1, FragmentType::Source, vec![0], 2, vec![]);
        let mut join = hash_frag(
            2,
            FragmentType::HashPartitioned,
            vec![0],
            2,
            vec![src_a, src_b],
        );

        normalize_chain_partition_counts(&mut join);

        assert_eq!(count_of(&join), 2);
        assert_eq!(count_of(&join.source_fragments[0]), 2);
        assert_eq!(count_of(&join.source_fragments[1]), 2);
    }

    #[test]
    fn normalize_treats_independent_chains_separately() {
        // Two hash chains under one non-hash (Single) root must NOT be merged:
        // each keeps its own max. The root is a chain boundary.
        let chain_x = hash_frag(
            0,
            FragmentType::HashPartitioned,
            vec![0],
            8,
            vec![hash_frag(1, FragmentType::Source, vec![0], 8, vec![])],
        );
        let chain_y = hash_frag(
            2,
            FragmentType::HashPartitioned,
            vec![0],
            3,
            vec![hash_frag(3, FragmentType::Source, vec![0], 3, vec![])],
        );
        let mut root = PlanFragment {
            id: StageId(4),
            fragment_type: FragmentType::Fixed,
            root: LogicalPlan::OneRow,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: vec![chain_x, chain_y],
        };

        normalize_chain_partition_counts(&mut root);

        let x = &root.source_fragments[0];
        let y = &root.source_fragments[1];
        assert_eq!(count_of(x), 8, "chain X keeps its own max");
        assert_eq!(count_of(&x.source_fragments[0]), 8);
        assert_eq!(
            count_of(y),
            3,
            "chain Y keeps its own max — not merged with X"
        );
        assert_eq!(count_of(&y.source_fragments[0]), 3);
    }

    /// A GROUP BY with no aggregate functions (a DISTINCT over its keys)
    /// splits like a decomposable aggregate: each worker de-duplicates its
    /// rows and the final step de-duplicates the partials. Kept single-phase,
    /// TPC-DS q97 ran both of its `GROUP BY customer, item` CTEs and the FULL
    /// JOIN above them in one task (SF30: 121-125 s and 12.6-13.3 GB, against
    /// 28-30 s and 2.0 GB split).
    #[test]
    fn group_by_without_aggregates_splits_into_partial_and_final() {
        let _pfa = set_parallel_final_agg_for_test(false);
        let schema = vec![ColumnInfo {
            name: "key".into(),
            data_type: DataType::Int32,
            nullable: false,
        }];
        let key = PlanExpr::Column {
            index: 0,
            name: "key".into(),
            span: None,
        };
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan_with_columns("t", &["key", "value"])),
            group_by: vec![key],
            aggr_exprs: vec![],
            schema: schema.clone(),
        };
        let result = PlanFragmenter::new().fragment(plan);
        let LogicalPlan::FinalAggregate {
            group_by,
            aggr_exprs,
            schema: final_schema,
            ..
        } = &result.root
        else {
            panic!("expected a FinalAggregate root: {:?}", result.root);
        };
        assert_eq!(group_by.len(), 1);
        assert!(aggr_exprs.is_empty());
        assert_eq!(final_schema, &schema);
        assert_eq!(result.source_fragments.len(), 1);
        let LogicalPlan::PartialAggregate {
            group_by,
            aggr_exprs,
            ..
        } = &result.source_fragments[0].root
        else {
            panic!(
                "expected a PartialAggregate in the scan fragment: {:?}",
                result.source_fragments[0].root
            );
        };
        assert_eq!(group_by.len(), 1);
        assert!(aggr_exprs.is_empty());
    }

    /// Lines of `fragment`'s own plan that are a `TableScan` below a
    /// `UnionAll` (by the plan's indentation).
    fn scans_under_a_union(fragment: &PlanFragment) -> Vec<String> {
        let mut found = Vec::new();
        let mut union_indent: Option<usize> = None;
        for line in fragment.root.to_string().lines() {
            let indent = line.len() - line.trim_start().len();
            if union_indent.is_some_and(|u| indent <= u) {
                union_indent = None;
            }
            if line.trim_start().starts_with("UnionAll") {
                union_indent.get_or_insert(indent);
            } else if union_indent.is_some() && line.trim_start().starts_with("TableScan") {
                found.push(line.trim().to_string());
            }
        }
        found
    }

    /// Every fragment of `root`, depth first.
    fn all_fragments(root: &PlanFragment) -> Vec<&PlanFragment> {
        let mut out = vec![root];
        let mut i = 0;
        while i < out.len() {
            let next: Vec<&PlanFragment> = out[i].source_fragments.iter().collect();
            out.extend(next);
            i += 1;
        }
        out
    }

    /// Scans below a UNION ALL are read data-parallel like any other scan:
    /// the branches become one round-robin SOURCE fragment rooted at the
    /// union, so each task reads its share of every branch. Left inside
    /// the union, they ran in the enclosing single-task fragment (TPC-DS
    /// q02 read all of web_sales and catalog_sales in one task; q04 / q11
    /// ran every branch's aggregate on one worker).
    #[test]
    fn union_all_of_scans_reads_as_one_source_fragment() {
        let result = PlanFragmenter::new().fragment(LogicalPlan::UnionAll {
            inputs: vec![scan("a"), scan("b")],
        });
        let LogicalPlan::ExchangeNode { stage_id, .. } = &result.root else {
            panic!("the root gathers one exchange: {:?}", result.root);
        };
        let [source] = result.source_fragments.as_slice() else {
            panic!("one source fragment: {:?}", result.source_fragments);
        };
        assert_eq!(source.id, *stage_id);
        assert_eq!(source.fragment_type, FragmentType::Source);
        assert_eq!(source.output_partitioning, PartitioningScheme::RoundRobin);
        let LogicalPlan::UnionAll { inputs } = &source.root else {
            panic!(
                "the source fragment is rooted at the union: {:?}",
                source.root
            );
        };
        assert_eq!(inputs.len(), 2);
        assert!(inputs
            .iter()
            .all(|input| matches!(input, LogicalPlan::TableScan { .. })));
    }

    /// Projections and filters over a branch's scan stay with the scan, in
    /// the same SOURCE fragment, with no exchange inside the union.
    #[test]
    fn union_all_branches_keep_their_projections_and_filters_with_the_scan() {
        let projected = LogicalPlan::Projection {
            input: Box::new(scan_with_columns("a", &["id", "v"])),
            exprs: vec![PlanExpr::Column {
                index: 0,
                name: "id".into(),
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int32,
                nullable: false,
            }],
        };
        let filtered = LogicalPlan::Filter {
            input: Box::new(scan("b")),
            predicate: PlanExpr::Literal {
                value: ScalarValue::Boolean(true),
                span: None,
            },
        };
        let result = PlanFragmenter::new().fragment(LogicalPlan::UnionAll {
            inputs: vec![projected, filtered],
        });
        let fragments = all_fragments(&result);
        let sources: Vec<_> = fragments
            .iter()
            .filter(|f| f.fragment_type == FragmentType::Source)
            .collect();
        assert_eq!(sources.len(), 1, "{fragments:?}");
        let text = sources[0].root.to_string();
        assert!(text.starts_with("UnionAll"), "{text}");
        assert_eq!(text.matches("TableScan").count(), 2, "{text}");
        assert!(!text.contains("Exchange"), "{text}");
    }

    /// A branch that already splits into its own stages (here an aggregate)
    /// stays an exchange under the union; the scan branch still reads as a
    /// SOURCE fragment. No scan is left in a non-SOURCE fragment.
    #[test]
    fn union_all_with_an_aggregate_branch_still_reads_its_scans_in_source_fragments() {
        let count_by_id = LogicalPlan::Aggregate {
            input: Box::new(scan_with_columns("a", &["id", "v"])),
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "id".into(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".into(),
                args: vec![],
                distinct: false,
                span: None,
            }],
            schema: vec![
                ColumnInfo {
                    name: "id".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "count".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
            ],
        };
        let other = scan_with_columns("b", &["id", "count"]);
        let result = PlanFragmenter::new().fragment(LogicalPlan::UnionAll {
            inputs: vec![count_by_id, other],
        });
        for fragment in all_fragments(&result) {
            if fragment.fragment_type != FragmentType::Source {
                assert!(
                    !fragment.root.to_string().contains("TableScan"),
                    "a scan outside a SOURCE fragment: {}",
                    fragment.root
                );
            }
        }
        let scans_of_b: Vec<_> = all_fragments(&result)
            .into_iter()
            .filter(|f| {
                f.fragment_type == FragmentType::Source
                    && f.root.to_string().contains("TableScan: b")
            })
            .collect();
        assert_eq!(scans_of_b.len(), 1);
        for fragment in all_fragments(&result) {
            if fragment.fragment_type != FragmentType::Source {
                assert!(
                    scans_under_a_union(fragment).is_empty(),
                    "a scan under a union outside a SOURCE fragment: {}",
                    fragment.root
                );
            }
        }
    }

    /// SQL never produces a UNION ALL with one input, but if a rule left one
    /// over a DISTINCT or a LIMIT, inlining a broadcast join into the
    /// multi-task probe fragment would run that operator once per task, each
    /// on its share of the rows: duplicates, or too many rows. The union
    /// starts with that operator, so it stays out of the probe fragment like
    /// the bare operator does.
    #[test]
    fn a_single_input_union_over_a_whole_input_operator_stays_out_of_a_multi_task_probe() {
        let distinct = LogicalPlan::Distinct {
            input: Box::new(scan_with_columns("fact_t", &["f_id"])),
        };
        let limit = LogicalPlan::Limit {
            input: Box::new(scan_with_columns("fact_t", &["f_id"])),
            limit: Some(10),
            offset: None,
        };
        for (operator, start) in [("Distinct", distinct), ("Limit", limit)] {
            let probe = LogicalPlan::UnionAll {
                inputs: vec![start],
            };
            let plan = LogicalPlan::Join {
                left: Box::new(probe),
                right: Box::new(scan_with_columns("dim_t", &["d_id"])),
                join_type: ast::JoinType::Inner,
                condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                    left: Box::new(PlanExpr::Column {
                        index: 0,
                        name: "f_id".into(),
                        span: None,
                    }),
                    op: ast::BinaryOp::Eq,
                    right: Box::new(PlanExpr::Column {
                        index: 1,
                        name: "d_id".into(),
                        span: None,
                    }),
                    span: None,
                }),
                dynamic_filter_ids: Vec::new(),
            };
            let result = PlanFragmenter::new()
                .with_broadcast_threshold(Some(1024))
                .with_stats(Some(std::sync::Arc::new(
                    stats_for_inline_broadcast_df_regen(),
                )))
                .fragment(plan);

            let holding: Vec<_> = all_fragments(&result)
                .into_iter()
                .filter(|f| f.root.to_string().contains(operator))
                .collect();
            assert_eq!(holding.len(), 1, "{operator}: {result:?}");
            assert!(
                !matches!(
                    holding[0].fragment_type,
                    FragmentType::Source | FragmentType::HashPartitioned
                ),
                "{operator} runs in a multi-task fragment: {}",
                holding[0].root
            );
        }
    }

    #[test]
    fn boolean_aggregates_merge_partial_values_with_the_same_function() {
        let _override = set_parallel_final_agg_for_test(true);
        let names = ["BOOL_AND", "BOOL_OR"];
        for grouped in [false, true] {
            let mut group_by = Vec::new();
            let mut schema = Vec::new();
            if grouped {
                group_by.push(PlanExpr::Column {
                    index: 0,
                    name: "g".into(),
                    span: None,
                });
                schema.push(ColumnInfo {
                    name: "g".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                });
            }
            let aggregate_offset = group_by.len();
            schema.extend(names.map(|name| ColumnInfo {
                name: name.into(),
                data_type: DataType::Boolean,
                nullable: true,
            }));
            let plan = LogicalPlan::Aggregate {
                input: Box::new(qualified_scan(
                    "t",
                    &[("g", DataType::Int32), ("flag", DataType::Boolean)],
                )),
                group_by,
                aggr_exprs: names
                    .map(|name| PlanExpr::Function {
                        name: name.into(),
                        args: vec![PlanExpr::Column {
                            index: 1,
                            name: "flag".into(),
                            span: None,
                        }],
                        distinct: false,
                        order_by: None,
                        span: None,
                    })
                    .to_vec(),
                schema,
            };
            let result = PlanFragmenter::new().with_worker_count(4).fragment(plan);
            let final_stage = if grouped {
                &result.source_fragments[0]
            } else {
                &result
            };
            let partial = &final_stage.source_fragments[0];
            if grouped {
                assert_eq!(final_stage.fragment_type, FragmentType::HashPartitioned);
                assert!(
                    matches!(&partial.output_partitioning, PartitioningScheme::Hash { columns, partition_count } if columns == &[0] && *partition_count > 1)
                );
            } else {
                assert_eq!(partial.output_partitioning, PartitioningScheme::Single);
            }
            let LogicalPlan::PartialAggregate { schema, .. } = &partial.root else {
                panic!("expected partial aggregate");
            };
            let LogicalPlan::FinalAggregate { aggr_exprs, .. } = &final_stage.root else {
                panic!("expected final aggregate");
            };
            for (i, name) in names.iter().enumerate() {
                let index = aggregate_offset + i;
                assert_eq!(schema[index].data_type, DataType::Boolean);
                assert!(schema[index].nullable);
                let PlanExpr::Function {
                    name: func, args, ..
                } = &aggr_exprs[i]
                else {
                    panic!("expected {name} in final aggregate");
                };
                assert_eq!(func, name);
                assert!(
                    matches!(args.as_slice(), [PlanExpr::Column { index: pos, .. }] if *pos == index)
                );
            }
        }
    }

    #[test]
    fn fragment_decomposable_aggregate_splits_into_partial_and_final() {
        // ARNEB_PARALLEL_FINAL_AGG now ships ON; this test asserts the
        // non-partitioned split shape, so pin the gate off explicitly.
        let _pfa = set_parallel_final_agg_for_test(false);
        // 2026-05-26: COUNT is decomposable (partial COUNT -> final SUM),
        // so the fragmenter splits into PartialAggregate (worker) +
        // FinalAggregate (coord) with a new fragment in between.
        let schema = vec![
            ColumnInfo {
                name: "key".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "count".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan_with_columns("t", &["key", "value"])),
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "key".into(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".into(),
                args: vec![],
                distinct: false,
                span: None,
            }],
            schema,
        };
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);
        // Root is FinalAggregate wrapping an ExchangeNode placeholder.
        assert!(matches!(result.root, LogicalPlan::FinalAggregate { .. }));
        // One child: the partial-aggregate fragment.
        assert_eq!(result.source_fragments.len(), 1);
        // The partial fragment's root is PartialAggregate.
        assert!(matches!(
            result.source_fragments[0].root,
            LogicalPlan::PartialAggregate { .. }
        ));
        // Verify the COUNT was rewritten to SUM at the final step
        // (correctness gate — partial counted rows, final must sum).
        let LogicalPlan::FinalAggregate { aggr_exprs, .. } = &result.root else {
            unreachable!();
        };
        assert_eq!(aggr_exprs.len(), 1);
        let PlanExpr::Function { name, .. } = &aggr_exprs[0] else {
            panic!("expected final aggr to be a Function expr");
        };
        assert_eq!(name, "SUM", "COUNT should be rewritten to SUM in final");
    }

    fn aggregate_over_join_plan() -> LogicalPlan {
        let join = LogicalPlan::Join {
            left: Box::new(scan_with_columns("orders", &["o_orderkey", "o_year"])),
            right: Box::new(scan_with_columns("lineitem", &["l_orderkey", "volume"])),
            join_type: ast::JoinType::Inner,
            condition: JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(column(0, "o_orderkey")),
                op: ast::BinaryOp::Eq,
                right: Box::new(column(2, "l_orderkey")),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };
        LogicalPlan::Aggregate {
            input: Box::new(join),
            group_by: vec![column(1, "o_year")],
            aggr_exprs: vec![
                PlanExpr::Function {
                    order_by: None,
                    name: "SUM".into(),
                    args: vec![column(3, "volume")],
                    distinct: false,
                    span: None,
                },
                PlanExpr::Function {
                    order_by: None,
                    name: "SUM".into(),
                    args: vec![PlanExpr::CaseExpr {
                        operand: None,
                        when_clauses: vec![(
                            PlanExpr::Literal {
                                value: ScalarValue::Boolean(true),
                                span: None,
                            },
                            column(3, "volume"),
                        )],
                        else_result: Some(Box::new(PlanExpr::Literal {
                            value: ScalarValue::Int32(0),
                            span: None,
                        })),
                        span: None,
                    }],
                    distinct: false,
                    span: None,
                },
            ],
            schema: vec![
                ColumnInfo {
                    name: "o_year".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "sum_volume".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "sum_brazil_volume".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
            ],
        }
    }

    /// `ROLLUP(a, b)` over `t(a, b, v)` with the given aggregates, each
    /// typed BIGINT.
    fn rollup_plan(aggr_exprs: Vec<PlanExpr>) -> LogicalPlan {
        let column_info = |name: &str, data_type: DataType| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        };
        let mut schema = vec![
            column_info("a", DataType::Int32),
            column_info("b", DataType::Int32),
        ];
        schema.extend(
            (0..aggr_exprs.len()).map(|i| column_info(&format!("agg{i}"), DataType::Int64)),
        );
        schema.push(column_info("grouping_a", DataType::Int64));
        schema.push(column_info("grouping_b", DataType::Int64));
        LogicalPlan::RollupAggregate {
            input: Box::new(scan_with_columns("t", &["a", "b", "v"])),
            group_by: vec![column(0, "a"), column(1, "b")],
            grouping_sets: vec![vec![0, 1], vec![0], vec![]],
            aggr_exprs,
            schema,
        }
    }

    fn aggregate_call(name: &str, distinct: bool) -> PlanExpr {
        PlanExpr::Function {
            order_by: None,
            name: name.into(),
            args: vec![column(2, "v")],
            distinct,
            span: None,
        }
    }

    /// The fragment that runs the rollup: the only child of the root.
    fn rollup_fragment(result: &PlanFragment) -> &PlanFragment {
        assert_eq!(result.source_fragments.len(), 1, "{result}");
        let fragment = &result.source_fragments[0];
        assert_eq!(fragment.fragment_type, FragmentType::Fixed);
        assert_eq!(fragment.output_partitioning, PartitioningScheme::Single);
        fragment
    }

    fn function_names(exprs: &[PlanExpr]) -> Vec<String> {
        exprs
            .iter()
            .map(|e| match e {
                PlanExpr::Function { name, .. } => name.clone(),
                other => panic!("expected a function, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn decomposable_rollup_is_pre_aggregated_on_the_scan_fragment() {
        let _gate = set_rollup_partial_agg_for_test(true);
        let _pfa = set_parallel_final_agg_for_test(true);
        let plan = rollup_plan(vec![
            aggregate_call("SUM", false),
            aggregate_call("COUNT", false),
            aggregate_call("MAX", false),
        ]);
        let result = PlanFragmenter::new().with_worker_count(4).fragment(plan);
        let fragment = rollup_fragment(&result);

        // COUNT's grand total over no rows is a SUM of nothing: the
        // projection maps it back to 0.
        let LogicalPlan::Projection { input, exprs, .. } = &fragment.root else {
            panic!("expected a projection over the rollup: {fragment}");
        };
        assert!(matches!(exprs[3], PlanExpr::CaseExpr { .. }), "{exprs:?}");
        assert!(matches!(exprs[2], PlanExpr::Column { index: 2, .. }));
        let LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets: _,
            aggr_exprs,
            schema,
        } = input.as_ref()
        else {
            panic!("expected a rollup: {fragment}");
        };
        assert_eq!(function_names(aggr_exprs), ["SUM", "SUM", "MAX"]);
        assert!(matches!(group_by[1], PlanExpr::Column { index: 1, .. }));
        assert!(schema[3].nullable);
        assert!(matches!(input.as_ref(), LogicalPlan::ExchangeNode { .. }));

        // The finest-level aggregate is split as usual: a hash-partitioned
        // final step over a partial step that runs in the scan's fragment.
        assert_eq!(fragment.source_fragments.len(), 1);
        let final_fragment = &fragment.source_fragments[0];
        assert_eq!(final_fragment.fragment_type, FragmentType::HashPartitioned);
        let LogicalPlan::FinalAggregate { aggr_exprs, .. } = &final_fragment.root else {
            panic!("expected the final aggregate: {final_fragment}");
        };
        assert_eq!(function_names(aggr_exprs), ["SUM", "SUM", "MAX"]);
        assert_eq!(final_fragment.source_fragments.len(), 1);
        let scan_fragment = &final_fragment.source_fragments[0];
        let LogicalPlan::PartialAggregate {
            aggr_exprs, input, ..
        } = &scan_fragment.root
        else {
            panic!("expected the partial aggregate on the scan: {scan_fragment}");
        };
        assert_eq!(function_names(aggr_exprs), ["SUM", "COUNT", "MAX"]);
        assert!(matches!(input.as_ref(), LogicalPlan::TableScan { .. }));
    }

    #[test]
    fn rollup_with_a_distinct_aggregate_runs_over_the_raw_rows() {
        let _gate = set_rollup_partial_agg_for_test(true);
        let plan = rollup_plan(vec![
            aggregate_call("SUM", false),
            aggregate_call("COUNT", true),
        ]);
        let result = PlanFragmenter::new().with_worker_count(4).fragment(plan);
        let fragment = rollup_fragment(&result);
        let LogicalPlan::RollupAggregate { input, .. } = &fragment.root else {
            panic!("expected a bare rollup: {fragment}");
        };
        assert!(matches!(input.as_ref(), LogicalPlan::ExchangeNode { .. }));
        assert!(matches!(
            fragment.source_fragments[0].root,
            LogicalPlan::TableScan { .. }
        ));
    }

    #[test]
    fn rollup_partial_agg_gate_off_runs_the_rollup_over_the_raw_rows() {
        let _gate = set_rollup_partial_agg_for_test(false);
        let plan = rollup_plan(vec![aggregate_call("SUM", false)]);
        let result = PlanFragmenter::new().with_worker_count(4).fragment(plan);
        let fragment = rollup_fragment(&result);
        let LogicalPlan::RollupAggregate { input, .. } = &fragment.root else {
            panic!("expected a bare rollup: {fragment}");
        };
        assert!(matches!(input.as_ref(), LogicalPlan::ExchangeNode { .. }));
    }

    #[test]
    fn partial_agg_over_join_gate_off_keeps_existing_fixed_partial_fragment() {
        let _override = set_partial_agg_over_join_for_test(false);
        let _pfa = set_parallel_final_agg_for_test(false);
        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(aggregate_over_join_plan());

        assert!(matches!(result.root, LogicalPlan::FinalAggregate { .. }));
        assert_eq!(result.source_fragments.len(), 1);
        let partial_frag = &result.source_fragments[0];
        assert_eq!(partial_frag.fragment_type, FragmentType::Fixed);
        assert!(matches!(
            partial_frag.root,
            LogicalPlan::PartialAggregate { .. }
        ));
        assert_eq!(partial_frag.source_fragments.len(), 1);
        assert!(matches!(
            partial_frag.source_fragments[0].root,
            LogicalPlan::Join { .. }
        ));
    }

    #[test]
    fn partial_agg_over_join_gate_on_fuses_partial_into_join_fragment() {
        let _override = set_partial_agg_over_join_for_test(true);
        let _pfa = set_parallel_final_agg_for_test(false);
        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(aggregate_over_join_plan());

        assert!(matches!(result.root, LogicalPlan::FinalAggregate { .. }));
        assert_eq!(result.source_fragments.len(), 1);
        let join_frag = &result.source_fragments[0];
        assert_eq!(join_frag.fragment_type, FragmentType::HashPartitioned);
        // One task per join bucket: the join's inputs are hash-partitioned
        // into N buckets, and the fused fragment must keep N tasks, each
        // with a single output partition (#258: `Single` made it one task).
        let input_buckets = join_frag
            .source_fragments
            .iter()
            .map(|f| match f.output_partitioning {
                PartitioningScheme::Hash {
                    partition_count, ..
                } => partition_count,
                ref other => panic!("join input not hash-partitioned: {other:?}"),
            })
            .collect::<Vec<_>>();
        assert!(input_buckets.iter().all(|&n| n == input_buckets[0]) && input_buckets[0] > 1);
        assert_eq!(
            join_frag.output_partitioning,
            PartitioningScheme::Hash {
                columns: Vec::new(),
                partition_count: input_buckets[0],
            }
        );
        let LogicalPlan::PartialAggregate {
            input, aggr_exprs, ..
        } = &join_frag.root
        else {
            panic!("expected PartialAggregate fused into join fragment");
        };
        assert_eq!(aggr_exprs.len(), 2);
        assert!(matches!(**input, LogicalPlan::Join { .. }));
    }

    fn join_fragment(output: PartitioningScheme) -> PlanFragment {
        PlanFragment {
            id: StageId(7),
            fragment_type: FragmentType::HashPartitioned,
            root: scan_with_columns("t", &["k"]),
            output_partitioning: output,
            source_fragments: Vec::new(),
        }
    }

    #[test]
    fn a_fused_partial_keeps_the_partitioned_joins_task_count() {
        let join = join_fragment(PartitioningScheme::Hash {
            columns: vec![0],
            partition_count: 4,
        });
        assert_eq!(
            fused_join_output(&join, &PartitioningScheme::Single),
            Some(PartitioningScheme::Hash {
                columns: Vec::new(),
                partition_count: 4
            })
        );
        let same = PartitioningScheme::Hash {
            columns: vec![1],
            partition_count: 4,
        };
        assert_eq!(fused_join_output(&join, &same), Some(same));
        // A parallel final with another partition count would change the
        // join's task count, so the partial stays in its own fragment.
        let other = PartitioningScheme::Hash {
            columns: vec![1],
            partition_count: 3,
        };
        assert_eq!(fused_join_output(&join, &other), None);
        // A join sized by its scans takes the partial's output as is.
        let mut source_join = join_fragment(PartitioningScheme::Single);
        source_join.fragment_type = FragmentType::Source;
        assert_eq!(
            fused_join_output(&source_join, &PartitioningScheme::Single),
            Some(PartitioningScheme::Single)
        );
    }

    #[test]
    fn parallel_final_agg_hash_partitions_grouped_partials_when_enabled() {
        let _override = set_parallel_final_agg_for_test(true);
        let schema = vec![
            ColumnInfo {
                name: "key".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "sum_v".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan_with_columns("t", &["key", "value"])),
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "key".into(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "SUM".into(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "value".into(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            schema,
        };

        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(plan);

        assert!(matches!(result.root, LogicalPlan::ExchangeNode { .. }));
        assert_eq!(result.source_fragments.len(), 1);
        let final_frag = &result.source_fragments[0];
        assert_eq!(final_frag.fragment_type, FragmentType::HashPartitioned);
        assert!(matches!(
            final_frag.output_partitioning,
            PartitioningScheme::Hash {
                ref columns,
                partition_count
            } if columns.is_empty() && partition_count > 1
        ));
        assert!(matches!(
            final_frag.root,
            LogicalPlan::FinalAggregate { .. }
        ));
        assert_eq!(final_frag.source_fragments.len(), 1);
        assert!(matches!(
            final_frag.source_fragments[0].output_partitioning,
            PartitioningScheme::Hash {
                ref columns,
                partition_count
            } if columns == &vec![0] && partition_count > 1
        ));
    }

    #[test]
    fn test_pfa_skipped_for_interleaved_aggregate_output() {
        let _override = set_parallel_final_agg_for_test(true);
        let aggregate_schema = vec![
            ColumnInfo {
                name: "g0".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "g1".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "a0".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let projection_schema = vec![
            aggregate_schema[0].clone(),
            aggregate_schema[2].clone(),
            aggregate_schema[1].clone(),
        ];
        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(scan_with_columns("t", &["g0", "g1", "v"])),
            group_by: vec![
                PlanExpr::Column {
                    index: 0,
                    name: "g0".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 1,
                    name: "g1".into(),
                    span: None,
                },
            ],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "SUM".into(),
                args: vec![PlanExpr::Column {
                    index: 2,
                    name: "v".into(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            schema: aggregate_schema,
        };
        let plan = LogicalPlan::Projection {
            input: Box::new(aggregate),
            exprs: vec![
                PlanExpr::Column {
                    index: 0,
                    name: "g0".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 2,
                    name: "a0".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 1,
                    name: "g1".into(),
                    span: None,
                },
            ],
            schema: projection_schema,
        };

        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(plan);

        let LogicalPlan::Projection { input, .. } = &result.root else {
            panic!("expected Projection at root, got {:?}", result.root);
        };
        assert!(
            matches!(**input, LogicalPlan::FinalAggregate { .. }),
            "interleaved output should keep FinalAggregate in the root plan, got {:?}",
            input
        );
        assert_eq!(result.source_fragments.len(), 1);
        assert!(matches!(
            result.source_fragments[0].output_partitioning,
            PartitioningScheme::Single
        ));
    }

    #[test]
    fn test_pfa_applied_for_natural_order_aggregate() {
        let _override = set_parallel_final_agg_for_test(true);
        let aggregate_schema = vec![
            ColumnInfo {
                name: "g0".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "g1".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "a0".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(scan_with_columns("t", &["g0", "g1", "v"])),
            group_by: vec![
                PlanExpr::Column {
                    index: 0,
                    name: "g0".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 1,
                    name: "g1".into(),
                    span: None,
                },
            ],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "SUM".into(),
                args: vec![PlanExpr::Column {
                    index: 2,
                    name: "v".into(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            schema: aggregate_schema.clone(),
        };
        let natural_projection = LogicalPlan::Projection {
            input: Box::new(aggregate.clone()),
            exprs: vec![
                PlanExpr::Column {
                    index: 0,
                    name: "g0".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 1,
                    name: "g1".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 2,
                    name: "a0".into(),
                    span: None,
                },
            ],
            schema: aggregate_schema,
        };

        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(natural_projection);
        let LogicalPlan::Projection { input, .. } = &result.root else {
            panic!("expected Projection at root, got {:?}", result.root);
        };
        assert!(
            matches!(**input, LogicalPlan::ExchangeNode { .. }),
            "natural projection should PFA-split behind an exchange, got {:?}",
            input
        );
        assert_eq!(result.source_fragments.len(), 1);
        assert_eq!(
            result.source_fragments[0].fragment_type,
            FragmentType::HashPartitioned
        );
        assert!(matches!(
            result.source_fragments[0].root,
            LogicalPlan::FinalAggregate { .. }
        ));

        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(aggregate);
        assert!(matches!(result.root, LogicalPlan::ExchangeNode { .. }));
        assert_eq!(result.source_fragments.len(), 1);
        assert_eq!(
            result.source_fragments[0].fragment_type,
            FragmentType::HashPartitioned
        );
        assert!(matches!(
            result.source_fragments[0].root,
            LogicalPlan::FinalAggregate { .. }
        ));
    }

    #[test]
    fn parallel_final_agg_default_off_keeps_single_gather() {
        let _override = set_parallel_final_agg_for_test(false);
        let schema = vec![
            ColumnInfo {
                name: "key".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "count".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan("t")),
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "key".into(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".into(),
                args: vec![],
                distinct: false,
                span: None,
            }],
            schema,
        };

        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(plan);

        assert!(matches!(result.root, LogicalPlan::FinalAggregate { .. }));
        assert_eq!(result.source_fragments.len(), 1);
        assert_eq!(
            result.source_fragments[0].output_partitioning,
            PartitioningScheme::Single
        );
    }

    #[test]
    fn parallel_final_agg_keeps_global_aggregate_single_even_when_enabled() {
        let _override = set_parallel_final_agg_for_test(true);
        let schema = vec![ColumnInfo {
            name: "count".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan("t")),
            group_by: vec![],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".into(),
                args: vec![],
                distinct: false,
                span: None,
            }],
            schema,
        };

        let mut frag = PlanFragmenter::new().with_worker_count(4);
        let result = frag.fragment(plan);

        assert!(matches!(result.root, LogicalPlan::FinalAggregate { .. }));
        assert_eq!(result.source_fragments.len(), 1);
        assert_eq!(
            result.source_fragments[0].output_partitioning,
            PartitioningScheme::Single
        );
    }

    #[test]
    fn fragment_distinct_aggregate_stays_single_phase() {
        // COUNT(DISTINCT col) needs multi-output partial state; we don't
        // support that yet, so the fragmenter leaves it as single-phase
        // Aggregate at the coord. Falls back to the legacy behavior.
        let schema = vec![ColumnInfo {
            name: "count".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan("t")),
            group_by: vec![],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".into(),
                args: vec![PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                }],
                distinct: true,
                span: None,
            }],
            schema,
        };
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);
        // Should remain single-phase Aggregate (not split).
        assert!(matches!(result.root, LogicalPlan::Aggregate { .. }));
    }

    #[test]
    fn fragment_percentile_aggregate_stays_single_phase() {
        // Percentiles buffer every value of a group, like `array_agg ORDER
        // BY`: never split into partial and final.
        let col = PlanExpr::Column {
            index: 0,
            name: "id".into(),
            span: None,
        };
        for name in ["percentile_cont", "percentile_disc"] {
            let plan = LogicalPlan::Aggregate {
                input: Box::new(scan("t")),
                group_by: vec![],
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: Some(Box::new(vec![SortExpr {
                        expr: col.clone(),
                        asc: true,
                        nulls_first: false,
                    }])),
                    name: name.into(),
                    args: vec![
                        PlanExpr::Literal {
                            value: arneb_common::types::ScalarValue::Float64(0.5),
                            span: None,
                        },
                        col.clone(),
                    ],
                    distinct: false,
                    span: None,
                }],
                schema: vec![ColumnInfo {
                    name: name.into(),
                    data_type: DataType::Float64,
                    nullable: true,
                }],
            };
            let result = PlanFragmenter::new().fragment(plan);
            assert!(
                matches!(result.root, LogicalPlan::Aggregate { .. }),
                "{name}: {:?}",
                result.root
            );
        }
    }

    /// A two-column scan (`key` Int32, `v` Float64) so an aggregate can
    /// AVG over a Float64 column — the q01 shape (decimals load as DOUBLE).
    fn scan_key_value(name: &str) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: vec![
                ColumnInfo {
                    name: "key".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "v".into(),
                    data_type: DataType::Float64,
                    nullable: true,
                },
            ],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    #[test]
    fn fragment_avg_aggregate_rewritten_to_sum_count_division_and_splits() {
        // ARNEB_PARALLEL_FINAL_AGG now ships ON; this test asserts the
        // non-partitioned split shape, so pin the gate off explicitly.
        let _pfa = set_parallel_final_agg_for_test(false);
        // 2026-06-10: AVG is decomposed into SUM/COUNT before
        // fragmentation, so an aggregate that was previously single-phase
        // (AVG blocks `is_decomposable_for_split`) now splits into
        // PartialAggregate (worker SUM+COUNT) + FinalAggregate (coord),
        // with AVG = SUM/COUNT computed in a Projection above the
        // FinalAggregate. Cuts coord-side rows from O(input) to O(groups).
        let schema = vec![
            ColumnInfo {
                name: "key".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "avg_v".into(),
                data_type: DataType::Float64,
                nullable: true,
            },
        ];
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan_key_value("t")),
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "key".into(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "AVG".into(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "v".into(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            schema,
        };
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);

        // Root coord plan: Projection (the AVG division) over a
        // FinalAggregate. The projection preserves the ORIGINAL aggregate
        // output schema so upstream column indices are unchanged.
        let LogicalPlan::Projection {
            input: proj_input,
            exprs,
            schema: proj_schema,
        } = &result.root
        else {
            panic!("expected Projection at root, got {:?}", result.root);
        };
        assert_eq!(proj_schema.len(), 2, "preserves [key, avg_v] layout");
        assert_eq!(proj_schema[1].name, "avg_v");
        assert_eq!(proj_schema[1].data_type, DataType::Float64);
        // The avg output expression is a Divide (sum / count).
        assert!(
            matches!(
                exprs[1],
                PlanExpr::BinaryOp {
                    op: ast::BinaryOp::Divide,
                    ..
                }
            ),
            "avg column should be a division, got {:?}",
            exprs[1]
        );
        assert!(
            matches!(**proj_input, LogicalPlan::FinalAggregate { .. }),
            "projection should wrap a FinalAggregate"
        );

        // One child fragment: the PartialAggregate with SUM + COUNT and no
        // AVG (proving the split fired — pre-fix this stayed single-phase).
        assert_eq!(result.source_fragments.len(), 1);
        let LogicalPlan::PartialAggregate { aggr_exprs, .. } = &result.source_fragments[0].root
        else {
            panic!("expected PartialAggregate in child fragment");
        };
        assert_eq!(aggr_exprs.len(), 2, "AVG expands to SUM + COUNT");
        let names: Vec<String> = aggr_exprs
            .iter()
            .map(|e| match e {
                PlanExpr::Function { name, .. } => name.to_uppercase(),
                other => panic!("expected aggregate function, got {other:?}"),
            })
            .collect();
        assert_eq!(names, vec!["SUM".to_string(), "COUNT".to_string()]);
    }

    #[test]
    fn fragment_decomposable_aggregate_over_scan_fuses_partial_into_source() {
        // ARNEB_PARALLEL_FINAL_AGG now ships ON; this test asserts the
        // non-partitioned split shape, so pin the gate off explicitly.
        let _pfa = set_parallel_final_agg_for_test(false);
        // A1 map-side (2026-06-10): when a decomposable aggregate sits
        // directly over a scan SOURCE fragment, the PartialAggregate is
        // FUSED INTO that source fragment (aggregates the scan in-process,
        // emits partials) instead of a separate single-task `output=Single`
        // fragment that gathers every scan row through a Flight exchange.
        // Removes the O(input)-row scan→partial-agg gather (q01's 177M-row,
        // 57 MB/s bottleneck at SF30).
        let schema = vec![
            ColumnInfo {
                name: "key".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "s".into(),
                data_type: DataType::Float64,
                nullable: true,
            },
        ];
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan_key_value("t")),
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "key".into(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "SUM".into(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "v".into(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            schema,
        };
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);

        // Root = FinalAggregate over the fused source's exchange.
        assert!(matches!(result.root, LogicalPlan::FinalAggregate { .. }));
        assert_eq!(result.source_fragments.len(), 1);
        let src = &result.source_fragments[0];
        assert_eq!(
            src.fragment_type,
            FragmentType::Source,
            "partial-agg fused into the scan SOURCE fragment"
        );
        // FUSION: no sub-fragment — the scan is consumed in-process, not
        // gathered from a separate fragment through an exchange.
        assert!(
            src.source_fragments.is_empty(),
            "scan fused in-process, no sub-fragment to gather; got {} children",
            src.source_fragments.len()
        );
        // Its root is a PartialAggregate reading the TableScan directly (no
        // ExchangeNode between the partial-agg and the scan).
        let LogicalPlan::PartialAggregate { input, .. } = &src.root else {
            panic!("source root should be PartialAggregate, got {:?}", src.root);
        };
        assert!(
            matches!(**input, LogicalPlan::TableScan { .. }),
            "PartialAggregate input should be the TableScan (fused), got {:?}",
            input
        );
    }

    #[test]
    fn fragment_approx_distinct_splits_into_sketches_and_their_merge() {
        let _pfa = set_parallel_final_agg_for_test(false);
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan_key_value("t")),
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "key".into(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "approx_distinct".into(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "v".into(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            schema: vec![
                ColumnInfo {
                    name: "key".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "n".into(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
        };
        let result = PlanFragmenter::new().fragment(plan);
        let LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } = &result.root
        else {
            panic!("expected a Projection: {:?}", result.root);
        };
        assert_eq!(schema[1].data_type, DataType::Int64);
        assert!(
            matches!(&exprs[1], PlanExpr::Function { name, .. } if name == "__approx_set_cardinality"),
            "{exprs:?}"
        );
        let LogicalPlan::FinalAggregate { aggr_exprs, .. } = input.as_ref() else {
            panic!("expected a FinalAggregate: {input:?}");
        };
        assert!(
            matches!(&aggr_exprs[0], PlanExpr::Function { name, .. } if name == "__approx_set_merge"),
            "{aggr_exprs:?}"
        );
        let LogicalPlan::PartialAggregate { aggr_exprs, .. } = &result.source_fragments[0].root
        else {
            panic!("expected a PartialAggregate: {:?}", result.source_fragments);
        };
        assert!(
            matches!(&aggr_exprs[0], PlanExpr::Function { name, .. } if name == "__approx_set"),
            "{aggr_exprs:?}"
        );
    }

    #[test]
    fn fragment_avg_of_integer_splits_with_bigint_sum() {
        let _pfa = set_parallel_final_agg_for_test(false);
        // AVG(integer) is DOUBLE (Trino), so the SUM/COUNT rewrite applies.
        // INTEGER sums exactly as BIGINT. BIGINT sums as DOUBLE, like
        // Trino's `avg(bigint)`: its BIGINT sum can overflow (#345).
        for (input_type, sum_type, sum_is_cast) in [
            (DataType::Int32, DataType::Int64, false),
            (DataType::Int64, DataType::Float64, true),
        ] {
            let input = LogicalPlan::TableScan {
                table: TableReference::table("t"),
                schema: vec![ColumnInfo {
                    name: "id".into(),
                    data_type: input_type.clone(),
                    nullable: false,
                }],
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            };
            let plan = LogicalPlan::Aggregate {
                input: Box::new(input),
                group_by: vec![],
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: None,
                    name: "AVG".into(),
                    args: vec![PlanExpr::Column {
                        index: 0,
                        name: "id".into(),
                        span: None,
                    }],
                    distinct: false,
                    span: None,
                }],
                schema: vec![ColumnInfo {
                    name: "avg_id".into(),
                    data_type: DataType::Float64,
                    nullable: true,
                }],
            };
            let mut frag = PlanFragmenter::new();
            let result = frag.fragment(plan);
            let LogicalPlan::PartialAggregate {
                schema, aggr_exprs, ..
            } = &result.source_fragments[0].root
            else {
                panic!("expected PartialAggregate in child fragment");
            };
            let types: Vec<_> = schema.iter().map(|c| c.data_type.clone()).collect();
            assert_eq!(types, vec![sum_type, DataType::Int64], "{input_type:?}");
            let PlanExpr::Function { args, .. } = &aggr_exprs[0] else {
                panic!("expected SUM, got {:?}", aggr_exprs[0]);
            };
            assert_eq!(
                matches!(
                    &args[0],
                    PlanExpr::Cast {
                        data_type: DataType::Float64,
                        ..
                    }
                ),
                sum_is_cast,
                "{input_type:?}: {:?}",
                args[0]
            );
        }
    }

    /// `SELECT [key,] count(*), avg(d), min(d), sum(d)` over a scan with a
    /// DECIMAL(`precision`, 2) column `d`; `avg(DISTINCT d)` if `distinct`.
    fn decimal_avg_plan(precision: u8, grouped: bool, distinct: bool) -> LogicalPlan {
        let decimal = |precision| DataType::Decimal128 {
            precision,
            scale: 2,
        };
        let input = LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: vec![
                ColumnInfo {
                    name: "key".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "d".into(),
                    data_type: decimal(precision),
                    nullable: true,
                },
            ],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        let key = grouped.then(|| input.schema()[0].clone());
        let output = [
            ("n", DataType::Int64),
            ("a", decimal(precision)),
            ("lo", decimal(precision)),
            ("s", decimal(38)),
        ]
        .map(|(name, data_type)| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        });
        LogicalPlan::Aggregate {
            input: Box::new(input),
            group_by: key.iter().map(|_| decimal_avg_column(0, "key")).collect(),
            aggr_exprs: vec![
                decimal_avg_call("COUNT", PlanExpr::Wildcard, false),
                decimal_avg_call("AVG", decimal_avg_column(1, "d"), distinct),
                decimal_avg_call("MIN", decimal_avg_column(1, "d"), false),
                decimal_avg_call("SUM", decimal_avg_column(1, "d"), false),
            ],
            schema: key.into_iter().chain(output).collect(),
        }
    }

    fn decimal_avg_column(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    fn decimal_avg_call(name: &str, arg: PlanExpr, distinct: bool) -> PlanExpr {
        PlanExpr::Function {
            order_by: None,
            name: name.into(),
            args: vec![arg],
            distinct,
            span: None,
        }
    }

    #[test]
    fn fragment_avg_of_decimal_splits_into_sum_and_count() {
        let _pfa = set_parallel_final_agg_for_test(false);
        for grouped in [false, true] {
            for precision in [7, SPLIT_AVG_MAX_DECIMAL_PRECISION] {
                let plan = decimal_avg_plan(precision, grouped, false);
                let original_schema = plan.schema();
                let result = PlanFragmenter::new().fragment(plan);
                let keys = usize::from(grouped);

                // Root: the original columns, the average divided from the
                // sum and count of the FinalAggregate below.
                let LogicalPlan::Projection {
                    input,
                    exprs,
                    schema,
                } = &result.root
                else {
                    panic!("expected a projection at the root: {result}");
                };
                assert_eq!(schema, &original_schema);
                let PlanExpr::Cast {
                    expr, data_type, ..
                } = &exprs[keys + 1]
                else {
                    panic!("expected a cast to the column's type: {exprs:?}");
                };
                assert_eq!(data_type, &original_schema[keys + 1].data_type);
                let PlanExpr::Function { name, args, .. } = expr.as_ref() else {
                    panic!("expected the exact division: {expr:?}");
                };
                assert_eq!(name, DECIMAL_AVG);
                let column = |expr: &PlanExpr| match expr {
                    PlanExpr::Column { index, .. } => *index,
                    other => panic!("expected a column, got {other:?}"),
                };
                assert_eq!(
                    args.iter().map(column).collect::<Vec<_>>(),
                    [keys + 1, keys + 2]
                );
                // The others pass through, shifted past the extra column.
                assert_eq!(column(&exprs[keys]), keys);
                assert_eq!(column(&exprs[keys + 2]), keys + 3);
                assert_eq!(column(&exprs[keys + 3]), keys + 4);
                let LogicalPlan::FinalAggregate { aggr_exprs, .. } = input.as_ref() else {
                    panic!("expected the final aggregate: {result}");
                };
                assert_eq!(
                    function_names(aggr_exprs),
                    ["SUM", "SUM", "SUM", "MIN", "SUM"]
                );

                // The scan's fragment sums and counts.
                assert_eq!(result.source_fragments.len(), 1);
                let LogicalPlan::PartialAggregate {
                    input,
                    aggr_exprs,
                    schema,
                    ..
                } = &result.source_fragments[0].root
                else {
                    panic!("expected the partial aggregate on the scan: {result}");
                };
                assert!(matches!(input.as_ref(), LogicalPlan::TableScan { .. }));
                assert_eq!(
                    function_names(aggr_exprs),
                    ["COUNT", "SUM", "COUNT", "MIN", "SUM"]
                );
                let sum = DataType::Decimal128 {
                    precision: 38,
                    scale: 2,
                };
                assert_eq!(schema[keys + 1].data_type, sum);
                assert_eq!(schema[keys + 2].data_type, DataType::Int64);
            }
        }
    }

    #[test]
    fn fragment_avg_of_decimal_that_cannot_split_exactly_stays_single_phase() {
        for (precision, distinct) in [
            // A SUM can fail here where the average has a value.
            (SPLIT_AVG_MAX_DECIMAL_PRECISION + 1, false),
            (38, false),
            (7, true),
        ] {
            for grouped in [false, true] {
                let plan = decimal_avg_plan(precision, grouped, distinct);
                let result = PlanFragmenter::new().fragment(plan);
                let LogicalPlan::Aggregate { aggr_exprs, .. } = &result.root else {
                    panic!("expected a single-phase aggregate: {result}");
                };
                assert_eq!(function_names(aggr_exprs), ["COUNT", "AVG", "MIN", "SUM"]);
            }
        }
    }

    #[test]
    fn partitioning_scheme_display() {
        assert_eq!(PartitioningScheme::Single.to_string(), "SINGLE");
        assert_eq!(
            PartitioningScheme::Hash {
                columns: vec![0, 1],
                partition_count: 4,
            }
            .to_string(),
            "HASH([0, 1], n=4)"
        );
        assert_eq!(PartitioningScheme::RoundRobin.to_string(), "ROUND_ROBIN");
        assert_eq!(PartitioningScheme::Broadcast.to_string(), "BROADCAST");
    }

    #[test]
    fn distribution_display() {
        assert_eq!(Distribution::Unspecified.to_string(), "UNSPECIFIED");
        assert_eq!(Distribution::SinglePartition.to_string(), "SINGLE");
        assert_eq!(
            Distribution::HashPartitioned(vec![0, 1]).to_string(),
            "HASH([0, 1])"
        );
    }

    #[test]
    fn partitioning_is_partitioned_on_subset() {
        let p2 = PartitioningScheme::Hash {
            columns: vec![0, 1],
            partition_count: 4,
        };
        assert!(p2.is_partitioned_on(&[0, 1]), "exact match");
        assert!(p2.is_partitioned_on(&[1, 0]), "set semantics");
        assert!(
            !p2.is_partitioned_on(&[0]),
            "self {{0,1}} is not subset of {{0}}"
        );

        let p1 = PartitioningScheme::Hash {
            columns: vec![0],
            partition_count: 4,
        };
        assert!(
            p1.is_partitioned_on(&[0, 1]),
            "self {{0}} IS subset of {{0,1}}; Hash([0]) colocates rows that match on (0,1) too"
        );
    }

    #[test]
    fn partitioning_is_partitioned_on_non_hash() {
        assert!(!PartitioningScheme::Single.is_partitioned_on(&[0]));
        assert!(!PartitioningScheme::RoundRobin.is_partitioned_on(&[0]));
        assert!(!PartitioningScheme::Broadcast.is_partitioned_on(&[0]));
    }

    #[test]
    fn partitioning_satisfies_unspecified() {
        for p in [
            PartitioningScheme::Single,
            PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 4,
            },
            PartitioningScheme::RoundRobin,
            PartitioningScheme::Broadcast,
        ] {
            assert!(
                p.satisfy(&Distribution::Unspecified),
                "{p} should satisfy UNSPECIFIED"
            );
        }
    }

    #[test]
    fn partitioning_satisfies_single() {
        assert!(PartitioningScheme::Single.satisfy(&Distribution::SinglePartition));
        assert!(
            !PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 4,
            }
            .satisfy(&Distribution::SinglePartition),
            "Hash with N>1 doesn't gather"
        );
        assert!(
            PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 1,
            }
            .satisfy(&Distribution::SinglePartition),
            "Hash with N=1 is effectively single"
        );
        assert!(
            !PartitioningScheme::RoundRobin.satisfy(&Distribution::SinglePartition),
            "RoundRobin distributes, doesn't gather"
        );
        assert!(
            !PartitioningScheme::Broadcast.satisfy(&Distribution::SinglePartition),
            "Broadcast has N replicas, not a single partition"
        );
    }

    #[test]
    fn partitioning_satisfies_hash() {
        let p2 = PartitioningScheme::Hash {
            columns: vec![0, 1],
            partition_count: 4,
        };
        let p1 = PartitioningScheme::Hash {
            columns: vec![0],
            partition_count: 4,
        };

        assert!(p2.satisfy(&Distribution::HashPartitioned(vec![0, 1])));
        assert!(
            p1.satisfy(&Distribution::HashPartitioned(vec![0, 1])),
            "subset rule: self {{0}} ⊆ required {{0,1}}"
        );
        assert!(!p2.satisfy(&Distribution::HashPartitioned(vec![0])));

        assert!(
            !PartitioningScheme::Single.satisfy(&Distribution::HashPartitioned(vec![0])),
            "single partition can't fan out to N hash-partitioned consumers"
        );
        assert!(
            !PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 1,
            }
            .satisfy(&Distribution::HashPartitioned(vec![0])),
            "Hash with n=1 is effectively single"
        );
        assert!(!PartitioningScheme::RoundRobin.satisfy(&Distribution::HashPartitioned(vec![0])));
        assert!(
            !PartitioningScheme::Broadcast.satisfy(&Distribution::HashPartitioned(vec![0])),
            "broadcast has replicas everywhere; downstream would do duplicate work"
        );
    }

    #[test]
    fn fragment_type_display() {
        assert_eq!(FragmentType::Source.to_string(), "SOURCE");
        assert_eq!(FragmentType::Fixed.to_string(), "FIXED");
    }

    #[test]
    fn plan_fragment_display() {
        let frag = PlanFragment {
            id: StageId(0),
            fragment_type: FragmentType::Source,
            root: scan("t"),
            output_partitioning: PartitioningScheme::RoundRobin,
            source_fragments: vec![],
        };
        assert!(frag.to_string().contains("Fragment[id=0"));
    }

    // ------------------------------------------------------------------
    // A2.2 (2026-05-28): broadcast eligibility tests
    // ------------------------------------------------------------------

    fn join_with_equi_keys(left_name: &str, right_name: &str) -> LogicalPlan {
        // Equi-join `left.id = right.id`. Two single-column Int32 schemas
        // → left_col_count == 1, right column referenced as index 1.
        LogicalPlan::Join {
            left: Box::new(scan(left_name)),
            right: Box::new(scan(right_name)),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 1,
                    name: "id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn stats_with_small_right() -> crate::cost::CatalogStats {
        let mut stats = crate::cost::CatalogStats::new();
        // Right table 25 rows (TPC-H nation cardinality). At 4 bytes/row
        // (Int32) → estimated_bytes = 100 bytes, well under any reasonable
        // threshold.
        stats.insert(
            TableReference::table("right_t"),
            arneb_catalog::TableStatistics {
                row_count: Some(25),
                size_bytes: Some(100),
                columns: std::collections::HashMap::new(),
            },
        );
        stats
    }

    fn stats_for_build_side_swap() -> crate::cost::CatalogStats {
        let mut stats = crate::cost::CatalogStats::new();
        stats.insert(
            TableReference::table("small_left"),
            arneb_catalog::TableStatistics {
                row_count: Some(25),
                size_bytes: Some(200),
                columns: std::collections::HashMap::new(),
            },
        );
        stats.insert(
            TableReference::table("big_right"),
            arneb_catalog::TableStatistics {
                row_count: Some(1_000_000),
                size_bytes: Some(16_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats
    }

    fn stats_for_nested_build_side_swap() -> crate::cost::CatalogStats {
        let mut stats = stats_for_build_side_swap();
        stats.insert(
            TableReference::table("fact_probe"),
            arneb_catalog::TableStatistics {
                row_count: Some(1_000_000),
                size_bytes: Some(16_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats.insert(
            TableReference::table("fact_side"),
            arneb_catalog::TableStatistics {
                row_count: Some(1_000_000),
                size_bytes: Some(16_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats
    }

    fn stats_for_inline_broadcast_df_regen() -> crate::cost::CatalogStats {
        let mut stats = crate::cost::CatalogStats::new();
        stats.insert(
            TableReference::table("dim_t"),
            arneb_catalog::TableStatistics {
                row_count: Some(25),
                size_bytes: Some(100),
                columns: std::collections::HashMap::new(),
            },
        );
        stats
    }

    fn nested_fact_probe_for_swap() -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(scan_with_columns("fact_probe", &["f_id"])),
            right: Box::new(scan_with_columns("fact_side", &["s_id"])),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::None,
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn join_that_swaps_small_left_to_build() -> LogicalPlan {
        let mut fact_probe = nested_fact_probe_for_swap();
        fact_probe = add_dynamic_filter_consumer_to_table(
            fact_probe,
            "fact_probe",
            arneb_common::DynamicFilterId(7),
        );
        LogicalPlan::Join {
            left: Box::new(scan_with_columns("small_left", &["d_id"])),
            right: Box::new(fact_probe),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "d_id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 1,
                    name: "f_id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: vec![crate::plan::DynamicFilterProducer {
                id: arneb_common::DynamicFilterId(7),
                build_index: 0,
                probe_index: 0,
                column_name: "d_id".into(),
            }],
        }
    }

    fn inline_broadcast_join_with_mis_sided_df() -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(scan_with_columns("fact_t", &["f_id"])),
            right: Box::new(add_dynamic_filter_consumer_to_table(
                scan_with_columns("dim_t", &["d_id"]),
                "dim_t",
                arneb_common::DynamicFilterId(7),
            )),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "f_id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 1,
                    name: "d_id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: vec![crate::plan::DynamicFilterProducer {
                id: arneb_common::DynamicFilterId(7),
                build_index: 0,
                probe_index: 0,
                column_name: "d_id".into(),
            }],
        }
    }

    fn add_dynamic_filter_consumer_to_table(
        plan: LogicalPlan,
        table_name: &str,
        id: arneb_common::DynamicFilterId,
    ) -> LogicalPlan {
        match plan {
            LogicalPlan::TableScan {
                table,
                schema,
                alias,
                properties,
                mut dynamic_filters_consumed,
            } => {
                if table.table == table_name {
                    dynamic_filters_consumed.push(crate::plan::DynamicFilterConsumer {
                        id,
                        column_index: 0,
                        column_name: "old_mis_sided".into(),
                        probe_side: false,
                    });
                }
                LogicalPlan::TableScan {
                    table,
                    schema,
                    alias,
                    properties,
                    dynamic_filters_consumed,
                }
            }
            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
                dynamic_filter_ids,
            } => LogicalPlan::Join {
                left: Box::new(add_dynamic_filter_consumer_to_table(*left, table_name, id)),
                right: Box::new(add_dynamic_filter_consumer_to_table(*right, table_name, id)),
                join_type,
                condition,
                dynamic_filter_ids,
            },
            other => other,
        }
    }

    fn collect_dynamic_filter_producers(
        plan: &LogicalPlan,
        out: &mut Vec<crate::plan::DynamicFilterProducer>,
    ) {
        match plan {
            LogicalPlan::Join {
                left,
                right,
                dynamic_filter_ids,
                ..
            } => {
                out.extend(dynamic_filter_ids.iter().cloned());
                collect_dynamic_filter_producers(left, out);
                collect_dynamic_filter_producers(right, out);
            }
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => collect_dynamic_filter_producers(input, out),
            _ => {}
        }
    }

    fn collect_table_consumers(
        plan: &LogicalPlan,
        table_name: &str,
        out: &mut Vec<crate::plan::DynamicFilterConsumer>,
    ) {
        match plan {
            LogicalPlan::TableScan {
                table,
                dynamic_filters_consumed,
                ..
            } if table.table == table_name => {
                out.extend(dynamic_filters_consumed.iter().cloned());
            }
            LogicalPlan::Join { left, right, .. } => {
                collect_table_consumers(left, table_name, out);
                collect_table_consumers(right, table_name, out);
            }
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => collect_table_consumers(input, table_name, out),
            _ => {}
        }
    }

    fn collect_fragment_dynamic_filter_producers(
        fragment: &PlanFragment,
    ) -> Vec<crate::plan::DynamicFilterProducer> {
        let mut out = Vec::new();
        collect_dynamic_filter_producers(&fragment.root, &mut out);
        for source in &fragment.source_fragments {
            out.extend(collect_fragment_dynamic_filter_producers(source));
        }
        out
    }

    fn collect_fragment_table_consumers(
        fragment: &PlanFragment,
        table_name: &str,
    ) -> Vec<crate::plan::DynamicFilterConsumer> {
        let mut out = Vec::new();
        collect_table_consumers(&fragment.root, table_name, &mut out);
        for source in &fragment.source_fragments {
            out.extend(collect_fragment_table_consumers(source, table_name));
        }
        out
    }

    /// Broadcast v2b inlines the probe's scan fragment under the join. A
    /// ProjectSet between the join and the probe exchange must survive
    /// that inlining, with the scan beneath it in the worker fragment.
    #[test]
    fn inline_broadcast_join_keeps_project_set_over_the_probe_scan() {
        let col = |index: usize, name: &str| PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        };
        let probe = LogicalPlan::rebuild_project_set(
            Box::new(scan_with_columns("fact_t", &["f_id", "arr"])),
            vec![(crate::plan::SrfKind::Unnest, col(1, "arr"))],
            vec![ColumnInfo {
                name: "unnest(arr)".into(),
                data_type: DataType::Int32,
                nullable: true,
            }],
        );
        let plan = LogicalPlan::Join {
            left: Box::new(probe),
            right: Box::new(scan_with_columns("dim_t", &["d_id"])),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(col(0, "f_id")),
                op: ast::BinaryOp::Eq,
                right: Box::new(col(3, "d_id")),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };
        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(std::sync::Arc::new(
                stats_for_inline_broadcast_df_regen(),
            )));
        let result = frag.fragment(plan);

        assert_eq!(result.source_fragments.len(), 1, "{result:?}");
        let probe_frag = &result.source_fragments[0];
        let LogicalPlan::Join { left, .. } = &probe_frag.root else {
            panic!("expected the join inlined into the probe fragment: {probe_frag:?}");
        };
        let LogicalPlan::ProjectSet { input, srfs, .. } = left.as_ref() else {
            panic!("expected ProjectSet over the probe scan, got {left}");
        };
        assert_eq!(srfs.len(), 1);
        assert!(
            matches!(input.as_ref(), LogicalPlan::TableScan { table, .. } if table.table == "fact_t"),
            "{input}"
        );
        assert_eq!(
            probe_frag.source_fragments[0].output_partitioning,
            PartitioningScheme::Broadcast
        );
    }

    #[test]
    fn inline_broadcast_join_regenerates_dynamic_filter_on_fact_probe_scan() {
        let _swap_df_regen = set_swap_df_regen_for_test(true);
        let _df_through_joins =
            crate::analyzer::assign_dynamic_filter_ids::set_df_through_joins_for_test(true);
        let plan = inline_broadcast_join_with_mis_sided_df();

        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(std::sync::Arc::new(
                stats_for_inline_broadcast_df_regen(),
            )));
        let result = frag.fragment(plan);

        assert_eq!(result.source_fragments.len(), 1);
        let probe_frag = &result.source_fragments[0];
        assert!(matches!(probe_frag.root, LogicalPlan::Join { .. }));
        assert_eq!(probe_frag.source_fragments.len(), 1);
        assert_eq!(
            probe_frag.source_fragments[0].output_partitioning,
            PartitioningScheme::Broadcast
        );

        let producers = collect_fragment_dynamic_filter_producers(&result);
        assert_eq!(producers.len(), 1, "expected regenerated producer only");
        assert!(producers[0].id.0 >= 1_000_000);
        assert_eq!(producers[0].build_index, 0);
        assert_eq!(producers[0].probe_index, 0);
        assert_eq!(producers[0].column_name, "d_id");

        let fact_consumers = collect_fragment_table_consumers(&result, "fact_t");
        assert_eq!(fact_consumers.len(), 1);
        assert_eq!(fact_consumers[0].id, producers[0].id);
        assert_eq!(fact_consumers[0].column_index, 0);

        let dim_consumers = collect_fragment_table_consumers(&result, "dim_t");
        assert!(
            dim_consumers.is_empty(),
            "old dim-side consumer should be stripped before regeneration"
        );
    }

    #[test]
    fn inline_broadcast_join_preserves_original_dynamic_filter_when_regen_disabled() {
        let _swap_df_regen = set_swap_df_regen_for_test(false);
        let _df_through_joins =
            crate::analyzer::assign_dynamic_filter_ids::set_df_through_joins_for_test(true);
        let plan = inline_broadcast_join_with_mis_sided_df();

        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(std::sync::Arc::new(
                stats_for_inline_broadcast_df_regen(),
            )));
        let result = frag.fragment(plan);

        let producers = collect_fragment_dynamic_filter_producers(&result);
        assert_eq!(producers.len(), 1);
        assert_eq!(producers[0].id, arneb_common::DynamicFilterId(7));
        assert_eq!(producers[0].build_index, 0);
        assert_eq!(producers[0].probe_index, 0);
        assert_eq!(producers[0].column_name, "d_id");

        assert!(
            collect_fragment_table_consumers(&result, "fact_t").is_empty(),
            "gate off should not move the consumer onto the fact probe"
        );

        let dim_consumers = collect_fragment_table_consumers(&result, "dim_t");
        assert_eq!(dim_consumers.len(), 1);
        assert_eq!(dim_consumers[0].id, arneb_common::DynamicFilterId(7));
        assert_eq!(dim_consumers[0].column_index, 0);
    }

    #[test]
    fn broadcast_when_build_under_threshold() {
        let left_probe = join_with_equi_keys("left_t", "big_t");
        let plan = LogicalPlan::Join {
            left: Box::new(left_probe),
            right: Box::new(scan("right_t")),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 2,
                    name: "id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };
        let mut stats = stats_with_small_right();
        stats.insert(
            TableReference::table("big_t"),
            arneb_catalog::TableStatistics {
                row_count: Some(1_000_000),
                size_bytes: Some(4_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(std::sync::Arc::new(stats)));
        let result = frag.fragment(plan);
        // Root → ExchangeNode → outer join fragment; the probe side is an
        // already HashPartitioned inner join, and the outer build is appended
        // as a Broadcast source.
        let join_frag = &result.source_fragments[0];
        assert_eq!(join_frag.source_fragments.len(), 3);
        let right_child = &join_frag.source_fragments[2];
        // A2.3: right is Broadcast, left collapses to Single (skips the
        // hash redistribution), join fragment becomes Fixed (1 task).
        assert!(
            matches!(
                right_child.output_partitioning,
                PartitioningScheme::Broadcast
            ),
            "right (build) child should be Broadcast, got {:?}",
            right_child.output_partitioning
        );
        // v2 (2026-06-03): the probe (left) child stays Hash-partitioned
        // N-way and the join fragment stays HashPartitioned (N tasks).
        // v1 collapsed left→Single + join→Fixed, which serialized the
        // probe AND silently dropped half the rows when the left child
        // was itself a multi-partition HASH fragment (SF30 q09 = 0.496×).
        // Only the BUILD (right) side is broadcast.
        assert_eq!(
            join_frag.fragment_type,
            FragmentType::HashPartitioned,
            "v2: broadcast join stays HashPartitioned (N parallel probe tasks)"
        );
        assert!(
            matches!(
                join_frag.output_partitioning,
                PartitioningScheme::Hash { .. }
            ),
            "v2: join fragment outputs Hash (N tasks), got {:?}",
            join_frag.output_partitioning
        );
    }

    #[test]
    fn broadcast_inlines_source_probe_without_hash_repartition() {
        let plan = join_with_equi_keys("left_t", "right_t");
        let stats = stats_with_small_right();
        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(100 * 1024 * 1024))
            .with_stats(Some(std::sync::Arc::new(stats)));
        let result = frag.fragment(plan);

        assert_eq!(result.source_fragments.len(), 1);
        let probe_frag = &result.source_fragments[0];
        assert_eq!(probe_frag.fragment_type, FragmentType::Source);
        assert!(
            matches!(probe_frag.root, LogicalPlan::Join { .. }),
            "Source probe fragment root should be the Join"
        );
        assert_eq!(probe_frag.source_fragments.len(), 1);
        assert!(
            matches!(
                probe_frag.source_fragments[0].output_partitioning,
                PartitioningScheme::Broadcast
            ),
            "build side should be Broadcast, got {:?}",
            probe_frag.source_fragments[0].output_partitioning
        );
        assert!(
            !matches!(
                probe_frag.output_partitioning,
                PartitioningScheme::Hash { .. }
            ),
            "Source probe should not be hash-repartitioned, got {:?}",
            probe_frag.output_partitioning
        );
        assert!(
            !result
                .source_fragments
                .iter()
                .any(|f| f.fragment_type == FragmentType::HashPartitioned),
            "Source probe should not become a separate HashPartitioned fragment"
        );
    }

    #[test]
    fn swapped_join_column_index_remap_moves_old_left_after_old_right() {
        assert_eq!(remap_swapped_join_column_index(2, 3, 0), 3);
        assert_eq!(remap_swapped_join_column_index(2, 3, 1), 4);
        assert_eq!(remap_swapped_join_column_index(2, 3, 2), 0);
        assert_eq!(remap_swapped_join_column_index(2, 3, 4), 2);
    }

    #[test]
    fn inner_join_swaps_left_broadcast_candidate_to_build_and_restores_output_order() {
        let _swap_df_regen = set_swap_df_regen_for_test(false);
        let left = scan_with_columns("small_left", &["l_id", "l_payload"]);
        let right = scan_with_columns("big_right", &["r_id"]);
        let original_schema = {
            let mut schema = left.schema();
            schema.extend(right.schema());
            schema
        };
        let plan = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "l_id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 2,
                    name: "r_id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: vec![crate::plan::DynamicFilterProducer {
                id: arneb_common::DynamicFilterId(7),
                build_index: 0,
                probe_index: 0,
                column_name: "l_id".into(),
            }],
        };

        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(std::sync::Arc::new(stats_for_build_side_swap())));
        let result = frag.fragment(plan);

        let probe_frag = &result.source_fragments[0];
        assert_eq!(probe_frag.fragment_type, FragmentType::Source);
        assert_eq!(probe_frag.root.schema(), original_schema);
        assert_eq!(
            probe_frag.source_fragments[0].output_partitioning,
            PartitioningScheme::Broadcast
        );
        assert!(matches!(
            probe_frag.source_fragments[0].root,
            LogicalPlan::TableScan { .. }
        ));

        let LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } = &probe_frag.root
        else {
            panic!("swapped join root should be Projection restoring original output order");
        };
        assert_eq!(schema, &original_schema);
        let projected_indices: Vec<_> = exprs
            .iter()
            .map(|expr| match expr {
                PlanExpr::Column { index, .. } => *index,
                other => panic!("restore projection should contain only columns, got {other:?}"),
            })
            .collect();
        assert_eq!(projected_indices, vec![1, 2, 0]);

        let LogicalPlan::Join {
            left,
            right,
            condition,
            dynamic_filter_ids,
            ..
        } = input.as_ref()
        else {
            panic!("restore projection should wrap the swapped Join");
        };
        assert!(dynamic_filter_ids.is_empty());
        assert!(matches!(left.as_ref(), LogicalPlan::TableScan { .. }));
        assert!(matches!(right.as_ref(), LogicalPlan::ExchangeNode { .. }));
        let crate::plan::JoinCondition::On(PlanExpr::BinaryOp { left, right, .. }) = condition
        else {
            panic!("expected remapped equi-join condition");
        };
        assert!(matches!(left.as_ref(), PlanExpr::Column { index: 1, .. }));
        assert!(matches!(right.as_ref(), PlanExpr::Column { index: 0, .. }));
    }

    #[test]
    fn swapped_inner_join_regenerates_dynamic_filter_on_new_probe_fact_scan() {
        let _swap_df_regen = set_swap_df_regen_for_test(true);
        let _df_through_joins =
            crate::analyzer::assign_dynamic_filter_ids::set_df_through_joins_for_test(true);
        let plan = join_that_swaps_small_left_to_build();

        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(
                std::sync::Arc::new(stats_for_nested_build_side_swap()),
            ));
        let result = frag.fragment(plan);

        let producers = collect_fragment_dynamic_filter_producers(&result);
        assert_eq!(producers.len(), 1, "expected regenerated producer only");
        assert!(producers[0].id.0 >= 1_000_000);
        assert_eq!(producers[0].build_index, 0);
        assert_eq!(producers[0].probe_index, 0);
        assert_eq!(producers[0].column_name, "d_id");

        let fact_consumers = collect_fragment_table_consumers(&result, "fact_probe");
        assert_eq!(fact_consumers.len(), 1);
        assert_eq!(fact_consumers[0].id, producers[0].id);
        assert_eq!(fact_consumers[0].column_index, 0);

        let dim_consumers = collect_fragment_table_consumers(&result, "small_left");
        assert!(
            dim_consumers.is_empty(),
            "new build side should not keep the old probe-side consumer"
        );
    }

    #[test]
    fn swapped_inner_join_clears_dynamic_filter_when_regeneration_is_disabled() {
        let _swap_df_regen = set_swap_df_regen_for_test(false);
        let _df_through_joins =
            crate::analyzer::assign_dynamic_filter_ids::set_df_through_joins_for_test(true);
        let plan = join_that_swaps_small_left_to_build();

        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(
                std::sync::Arc::new(stats_for_nested_build_side_swap()),
            ));
        let result = frag.fragment(plan);

        assert!(
            collect_fragment_dynamic_filter_producers(&result).is_empty(),
            "swap should preserve current behavior when regeneration is disabled"
        );
        assert!(
            collect_fragment_table_consumers(&result, "fact_probe").is_empty(),
            "old mis-sided consumer should be stripped and not regenerated"
        );
    }

    #[test]
    fn non_inner_join_does_not_swap_left_broadcast_candidate() {
        let plan = LogicalPlan::Join {
            left: Box::new(scan_with_columns("small_left", &["l_id", "l_payload"])),
            right: Box::new(scan_with_columns("big_right", &["r_id"])),
            join_type: ast::JoinType::Left,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "l_id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 2,
                    name: "r_id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };

        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(std::sync::Arc::new(stats_for_build_side_swap())));
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];

        assert!(matches!(join_frag.root, LogicalPlan::Join { .. }));
        assert!(
            !join_frag
                .source_fragments
                .iter()
                .any(|fragment| fragment.output_partitioning == PartitioningScheme::Broadcast),
            "left/right eligibility shape should not broadcast after a non-inner swap"
        );
    }

    fn stats_for_equal_build_side_estimates() -> crate::cost::CatalogStats {
        let mut stats = crate::cost::CatalogStats::new();
        for name in ["peer_a", "peer_b"] {
            stats.insert(
                TableReference::table(name),
                arneb_catalog::TableStatistics {
                    row_count: Some(1_000),
                    size_bytes: Some(4_000),
                    columns: std::collections::HashMap::new(),
                },
            );
        }
        stats
    }

    fn stats_for_byte_small_but_row_large_left() -> crate::cost::CatalogStats {
        // narrow_left: MORE rows but FEWER bytes (1 Int32 column) than
        // wide_right (8 Int32 columns). Bytes decide broadcast; rows decide
        // the partitioned rule — the two rules disagree on this shape.
        let mut stats = crate::cost::CatalogStats::new();
        stats.insert(
            TableReference::table("narrow_left"),
            arneb_catalog::TableStatistics {
                row_count: Some(2_000),
                size_bytes: Some(8_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats.insert(
            TableReference::table("wide_right"),
            arneb_catalog::TableStatistics {
                row_count: Some(1_000),
                size_bytes: Some(32_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats
    }

    fn equi_join_on(
        left: LogicalPlan,
        right: LogicalPlan,
        left_col: (usize, &str),
        right_col: (usize, &str),
    ) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: left_col.0,
                    name: left_col.1.into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: right_col.0,
                    name: right_col.1.into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        }
    }

    #[test]
    fn partitioned_build_side_swap_keeps_build_when_right_is_estimated_smaller() {
        // Reverse orientation of the firing case: the right (build) side is
        // already the estimated-smaller one, so the rule must not touch it.
        let plan = equi_join_on(
            scan_with_columns("big_right", &["r_id"]),
            scan_with_columns("small_left", &["l_id", "l_payload"]),
            (0, "r_id"),
            (1, "l_id"),
        );

        let mut frag = PlanFragmenter::new()
            .with_stats(Some(std::sync::Arc::new(stats_for_build_side_swap())));
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];

        let LogicalPlan::Join { left, right, .. } = &join_frag.root else {
            panic!("smaller right side must leave root as an unswapped Join");
        };
        assert!(matches!(left.as_ref(), LogicalPlan::ExchangeNode { .. }));
        assert!(matches!(right.as_ref(), LogicalPlan::ExchangeNode { .. }));
        assert!(matches!(
            join_frag.source_fragments[0].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "big_right"
        ));
        assert!(matches!(
            join_frag.source_fragments[1].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "small_left"
        ));
    }

    #[test]
    fn partitioned_build_side_swap_keeps_original_on_equal_estimates() {
        // Tie: no evidence either side is smaller, so keep the SQL order.
        let plan = equi_join_on(
            scan_with_columns("peer_a", &["a_id"]),
            scan_with_columns("peer_b", &["b_id"]),
            (0, "a_id"),
            (1, "b_id"),
        );

        let mut frag = PlanFragmenter::new().with_stats(Some(std::sync::Arc::new(
            stats_for_equal_build_side_estimates(),
        )));
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];

        assert!(
            matches!(join_frag.root, LogicalPlan::Join { .. }),
            "equal estimates must not swap (got {:?})",
            join_frag.root
        );
        assert!(matches!(
            join_frag.source_fragments[0].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "peer_a"
        ));
        assert!(matches!(
            join_frag.source_fragments[1].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "peer_b"
        ));
    }

    #[test]
    fn broadcast_swapped_join_is_not_swapped_again_by_partitioned_rule() {
        // q18 SF30 shape (observed 2026-10-10 with the partitioned swap at
        // factor 1 → query returned 0 rows): the broadcast rule (bytes) swaps
        // the join, then the partitioned rule (rows) sees the swapped
        // children and swaps AGAIN. A join may be swapped at most once; the
        // byte-smaller side stays the broadcast build and the output keeps
        // the original column order.
        let narrow_left = scan_with_columns("narrow_left", &["n_id"]);
        let wide_right = scan_with_columns(
            "wide_right",
            &["w_id", "w1", "w2", "w3", "w4", "w5", "w6", "w7"],
        );
        let original_schema = {
            let mut schema = narrow_left.schema();
            schema.extend(wide_right.schema());
            schema
        };
        let plan = equi_join_on(narrow_left, wide_right, (0, "n_id"), (1, "w_id"));

        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(10_000))
            .with_stats(Some(std::sync::Arc::new(
                stats_for_byte_small_but_row_large_left(),
            )));
        let result = frag.fragment(plan);
        let probe_frag = &result.source_fragments[0];

        assert_eq!(
            probe_frag.root.schema(),
            original_schema,
            "output column order must survive the swap"
        );
        let broadcast_sources: Vec<_> = probe_frag
            .source_fragments
            .iter()
            .filter(|fragment| fragment.output_partitioning == PartitioningScheme::Broadcast)
            .collect();
        assert_eq!(broadcast_sources.len(), 1, "exactly one broadcast build");
        assert!(matches!(
            broadcast_sources[0].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "narrow_left"
        ));

        let LogicalPlan::Projection { input, exprs, .. } = &probe_frag.root else {
            panic!("swapped join root should be the output-restore Projection");
        };
        let projected_indices: Vec<_> = exprs
            .iter()
            .map(|expr| match expr {
                PlanExpr::Column { index, .. } => *index,
                other => panic!("restore projection should contain only columns, got {other:?}"),
            })
            .collect();
        assert_eq!(projected_indices, vec![8, 0, 1, 2, 3, 4, 5, 6, 7]);

        let LogicalPlan::Join { condition, .. } = input.as_ref() else {
            panic!("restore projection should wrap the swapped Join");
        };
        let crate::plan::JoinCondition::On(PlanExpr::BinaryOp { left, right, .. }) = condition
        else {
            panic!("expected remapped equi-join condition");
        };
        assert!(matches!(left.as_ref(), PlanExpr::Column { index: 8, .. }));
        assert!(matches!(right.as_ref(), PlanExpr::Column { index: 0, .. }));
    }

    fn stats_for_broadcast_eligible_narrow_right() -> crate::cost::CatalogStats {
        // wide_left: FEWER rows but MORE bytes (250 Int32 columns, ~1 MB)
        // than narrow_right (100K rows x 1 Int32 column, 400 KB). With two
        // workers and a 2 MB threshold the right side is broadcast-eligible
        // (400 KB x 2 <= 1 MB) and the left side is not (1 MB x 2 > 400 KB).
        let mut stats = crate::cost::CatalogStats::new();
        stats.insert(
            TableReference::table("wide_left"),
            arneb_catalog::TableStatistics {
                row_count: Some(1_000),
                size_bytes: Some(1_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats.insert(
            TableReference::table("narrow_right"),
            arneb_catalog::TableStatistics {
                row_count: Some(100_000),
                size_bytes: Some(400_000),
                columns: std::collections::HashMap::new(),
            },
        );
        stats
    }

    #[test]
    fn partitioned_build_side_swap_keeps_broadcast_eligible_right_as_build() {
        // The row-based rule must not undo a broadcast the byte-based rule
        // left in place: when the ORIGINAL right side is already
        // broadcast-eligible, swapping on row count alone would move the
        // wider left side to the build position, where it is no longer
        // broadcast-eligible, and the join would degrade to a two-sided
        // hash shuffle that builds the side with MORE bytes.
        let wide_columns: Vec<String> = (0..250).map(|i| format!("w{i}")).collect();
        let wide_column_refs: Vec<&str> = wide_columns.iter().map(String::as_str).collect();
        let wide_left = scan_with_columns("wide_left", &wide_column_refs);
        let narrow_right = scan_with_columns("narrow_right", &["n_id"]);
        let original_schema = {
            let mut schema = wide_left.schema();
            schema.extend(narrow_right.schema());
            schema
        };
        let plan = equi_join_on(wide_left, narrow_right, (0, "w0"), (250, "n_id"));

        let mut frag = PlanFragmenter::new()
            .with_worker_count(2)
            .with_broadcast_threshold(Some(2_000_000))
            .with_stats(Some(std::sync::Arc::new(
                stats_for_broadcast_eligible_narrow_right(),
            )));
        let result = frag.fragment(plan);

        assert_eq!(result.source_fragments.len(), 1, "one probe fragment");
        let probe_frag = &result.source_fragments[0];
        assert_eq!(
            probe_frag.root.schema(),
            original_schema,
            "output column order must be untouched"
        );
        assert!(
            matches!(probe_frag.root, LogicalPlan::Join { .. }),
            "join must stay unswapped (no restore Projection), got {:?}",
            plan_kind_label(&probe_frag.root)
        );
        let broadcast_sources: Vec<_> = probe_frag
            .source_fragments
            .iter()
            .filter(|fragment| fragment.output_partitioning == PartitioningScheme::Broadcast)
            .collect();
        assert_eq!(
            broadcast_sources.len(),
            1,
            "the broadcast-eligible right side must remain the broadcast build"
        );
        assert!(matches!(
            broadcast_sources[0].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "narrow_right"
        ));
        assert!(
            !result_has_hash_output(&result),
            "neither side may be hash-shuffled when the right side broadcasts"
        );
    }

    fn result_has_hash_output(fragment: &PlanFragment) -> bool {
        matches!(
            fragment.output_partitioning,
            PartitioningScheme::Hash { .. }
        ) || fragment.source_fragments.iter().any(result_has_hash_output)
    }

    #[test]
    fn partitioned_build_side_swap_fires_and_restores_output_order() {
        // Default behaviour, no env knob: an inner pure-equi partitioned join
        // builds the estimated-smaller side.
        let left = scan_with_columns("small_left", &["l_id", "l_payload"]);
        let right = scan_with_columns("big_right", &["r_id"]);
        let original_schema = {
            let mut schema = left.schema();
            schema.extend(right.schema());
            schema
        };
        let plan = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "l_id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 2,
                    name: "r_id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: vec![crate::plan::DynamicFilterProducer {
                id: arneb_common::DynamicFilterId(7),
                build_index: 0,
                probe_index: 0,
                column_name: "l_id".into(),
            }],
        };

        let mut frag = PlanFragmenter::new()
            .with_stats(Some(std::sync::Arc::new(stats_for_build_side_swap())));
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];

        assert_eq!(join_frag.root.schema(), original_schema);
        let LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } = &join_frag.root
        else {
            panic!("partitioned swap should wrap Join in output restore Projection");
        };
        assert_eq!(schema, &original_schema);
        let projected_indices: Vec<_> = exprs
            .iter()
            .map(|expr| match expr {
                PlanExpr::Column { index, .. } => *index,
                other => panic!("restore projection should contain only columns, got {other:?}"),
            })
            .collect();
        assert_eq!(projected_indices, vec![1, 2, 0]);

        let LogicalPlan::Join {
            left,
            right,
            condition,
            dynamic_filter_ids,
            ..
        } = input.as_ref()
        else {
            panic!("restore projection should wrap the swapped Join");
        };
        assert!(dynamic_filter_ids.is_empty());
        assert!(matches!(left.as_ref(), LogicalPlan::ExchangeNode { .. }));
        assert!(matches!(right.as_ref(), LogicalPlan::ExchangeNode { .. }));
        assert!(matches!(
            join_frag.source_fragments[0].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "big_right"
        ));
        assert!(matches!(
            join_frag.source_fragments[1].root,
            LogicalPlan::TableScan { ref table, .. } if table.table == "small_left"
        ));
        let crate::plan::JoinCondition::On(PlanExpr::BinaryOp { left, right, .. }) = condition
        else {
            panic!("expected remapped equi-join condition");
        };
        assert!(matches!(left.as_ref(), PlanExpr::Column { index: 1, .. }));
        assert!(matches!(right.as_ref(), PlanExpr::Column { index: 0, .. }));
    }

    #[test]
    fn adaptive_partition_count_scales_with_cardinality() {
        // dist-adaptive-partition: a large child cardinality must fan the hash
        // exchange out well beyond the worker-count floor. The estimate MUST
        // come from the un-split child — if it read the post-split
        // `ExchangeNode` placeholder it would see `DEFAULT_TABLE_SIZE` (10000)
        // and pin the count at 2. This test guards exactly that regression.
        let plan = join_with_equi_keys("left_t", "right_t");
        let mut stats = crate::cost::CatalogStats::new();
        stats.insert(
            TableReference::table("left_t"),
            arneb_catalog::TableStatistics {
                row_count: Some(6_000_000),
                size_bytes: Some(24_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        let mut frag = PlanFragmenter::new()
            .with_stats(Some(std::sync::Arc::new(stats)))
            .with_worker_count(2)
            .with_partition_policy(500_000, 64);
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];
        let n = join_frag.output_partitioning.partition_count();
        assert_eq!(
            n, 12,
            "6M rows / 500k target = 12 partitions (estimate from un-split child); got {n}"
        );
        // The repartitioned children carry the same N.
        for child in &join_frag.source_fragments {
            if let PartitioningScheme::Hash {
                partition_count, ..
            } = child.output_partitioning
            {
                assert_eq!(partition_count, 12, "child fan-out matches the join");
            }
        }
    }

    #[test]
    fn adaptive_partition_count_floors_at_two_without_stats() {
        // No stats → estimate is None → worker-count-only. With the default
        // single-worker fragmenter the count is the floor of 2 (the previous
        // fixed behaviour), so existing distributed plans are unaffected.
        let plan = join_with_equi_keys("left_t", "right_t");
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];
        assert_eq!(
            join_frag.output_partitioning.partition_count(),
            2,
            "no stats + 1 worker → floor of 2 (unchanged behaviour)"
        );
    }

    #[test]
    fn no_broadcast_when_threshold_none() {
        // Default fragmenter — no threshold, no stats. Should never
        // produce Broadcast regardless of build size.
        let plan = join_with_equi_keys("left_t", "right_t");
        let mut frag = PlanFragmenter::new();
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];
        let right_child = &join_frag.source_fragments[1];
        assert!(
            matches!(
                right_child.output_partitioning,
                PartitioningScheme::Hash { .. }
            ),
            "default fragmenter must not produce Broadcast"
        );
    }

    #[test]
    fn no_broadcast_when_stats_missing() {
        // Threshold set but stats=None. Falls back to Hash because the
        // broadcast eligibility check requires a stats snapshot.
        let plan = join_with_equi_keys("left_t", "right_t");
        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(100 * 1024 * 1024))
            .with_stats(None);
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];
        let right_child = &join_frag.source_fragments[1];
        assert!(matches!(
            right_child.output_partitioning,
            PartitioningScheme::Hash { .. }
        ));
    }

    #[test]
    fn no_broadcast_when_build_too_big() {
        // Right has explicit stats showing 1 M rows × 4 bytes = 4 MB.
        // Threshold 1 KB → too small, falls back to Hash partitioning.
        let plan = join_with_equi_keys("left_t", "right_t");
        let mut stats = crate::cost::CatalogStats::new();
        stats.insert(
            TableReference::table("right_t"),
            arneb_catalog::TableStatistics {
                row_count: Some(1_000_000),
                size_bytes: Some(4_000_000),
                columns: std::collections::HashMap::new(),
            },
        );
        let mut frag = PlanFragmenter::new()
            .with_broadcast_threshold(Some(1024))
            .with_stats(Some(std::sync::Arc::new(stats)));
        let result = frag.fragment(plan);
        let join_frag = &result.source_fragments[0];
        let right_child = &join_frag.source_fragments[1];
        assert!(
            matches!(
                right_child.output_partitioning,
                PartitioningScheme::Hash { .. }
            ),
            "build too big for threshold should stay Hash"
        );
    }

    // ---- choose_partition_count (dist-adaptive-partition) ----

    #[test]
    fn partition_count_floor_is_two() {
        // Single worker, tiny estimate, generous max → still at least 2.
        assert_eq!(choose_partition_count(1, Some(10), 1_000_000, 64), 2);
        // Zero workers (degenerate) also floors at 2.
        assert_eq!(choose_partition_count(0, None, 1_000_000, 64), 2);
    }

    #[test]
    fn partition_count_capped_at_max() {
        // Huge estimate would want many partitions; capped at max.
        assert_eq!(choose_partition_count(2, Some(1_000_000_000), 1, 16), 16);
        // Worker count above max is also capped.
        assert_eq!(choose_partition_count(100, None, 1_000_000, 8), 8);
    }

    #[test]
    fn partition_count_unknown_estimate_uses_worker_count_only() {
        // No estimate → deterministic worker-count-only (here 6), clamped.
        assert_eq!(choose_partition_count(6, None, 1_000_000, 64), 6);
        // Zero rows is treated like unknown.
        assert_eq!(choose_partition_count(6, Some(0), 1_000_000, 64), 6);
    }

    #[test]
    fn partition_count_monotonic_in_workers() {
        let max = 256;
        let mut prev = 0;
        for w in [1usize, 2, 4, 8, 16, 32] {
            let n = choose_partition_count(w, None, 1_000_000, max);
            assert!(n >= prev, "non-decreasing in worker_count");
            prev = n;
        }
    }

    #[test]
    fn partition_count_monotonic_in_cardinality() {
        let max = 1_000_000; // effectively uncapped for this range
        let mut prev = 0;
        for rows in [1u64, 10_000, 1_000_000, 90_000_000, 180_000_000] {
            let n = choose_partition_count(2, Some(rows), 4_000_000, max);
            assert!(n >= prev, "non-decreasing in estimated_rows");
            prev = n;
        }
    }

    #[test]
    fn partition_count_cardinality_drives_above_workers() {
        // 90M rows / 4M target = 23 partitions, well above the 2-worker floor.
        // This is the q09/q18 SF30 case: wide intermediate, small cluster.
        assert_eq!(
            choose_partition_count(2, Some(90_000_000), 4_000_000, 256),
            23
        );
    }

    // -----------------------------------------------------------------
    // -----------------------------------------------------------------
    // Relative broadcast criterion
    // -----------------------------------------------------------------

    fn any_broadcast_fragment(fragment: &PlanFragment) -> bool {
        fragment.output_partitioning == PartitioningScheme::Broadcast
            || fragment.source_fragments.iter().any(any_broadcast_fragment)
    }

    fn peels_to_join(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Join { .. } => true,
            LogicalPlan::Projection { input, .. } | LogicalPlan::Filter { input, .. } => {
                peels_to_join(input)
            }
            _ => false,
        }
    }

    fn broadcast_join_intermediates(fragment: &PlanFragment) -> usize {
        let here = usize::from(
            fragment.output_partitioning == PartitioningScheme::Broadcast
                && peels_to_join(&fragment.root),
        );
        here + fragment
            .source_fragments
            .iter()
            .map(broadcast_join_intermediates)
            .sum::<usize>()
    }

    /// `scan()` schemas are a single Int32 column and `estimated_bytes` is
    /// `row_count * row_width`, so rows are the only lever that moves bytes.
    fn stats_by_megabytes(left_mb: u64, right_mb: u64) -> crate::cost::CatalogStats {
        let rows = |mb: u64| mb * 1024 * 1024 / 4;
        let mut stats = crate::cost::CatalogStats::new();
        for (name, mb) in [("left_t", left_mb), ("right_t", right_mb)] {
            stats.insert(
                TableReference::table(name),
                arneb_catalog::TableStatistics {
                    row_count: Some(rows(mb)),
                    size_bytes: Some(rows(mb) * 4),
                    columns: std::collections::HashMap::new(),
                },
            );
        }
        stats
    }

    fn fragment_two_table_join(stats: crate::cost::CatalogStats, workers: usize) -> PlanFragment {
        let mut frag = PlanFragmenter::new()
            .with_worker_count(workers)
            // Deliberately generous: the flat cap admits every build below, so
            // whatever these tests observe comes from the relative rule.
            .with_broadcast_threshold(Some(1024 * 1024 * 1024))
            .with_stats(Some(std::sync::Arc::new(stats)));
        frag.fragment(join_with_equi_keys("left_t", "right_t"))
    }

    fn left_deep_join_with_join_on_the_probe_side() -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(join_with_equi_keys("tiny_a", "tiny_b")),
            right: Box::new(scan("big_t")),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 2,
                    name: "id".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn stats_for_join_intermediate_swap() -> crate::cost::CatalogStats {
        let rows = |mb: u64| mb * 1024 * 1024 / 4;
        let mut stats = crate::cost::CatalogStats::new();
        for (name, mb) in [("tiny_a", 1u64), ("tiny_b", 1), ("big_t", 352)] {
            stats.insert(
                TableReference::table(name),
                arneb_catalog::TableStatistics {
                    row_count: Some(rows(mb)),
                    size_bytes: Some(rows(mb) * 4),
                    columns: std::collections::HashMap::new(),
                },
            );
        }
        stats
    }

    /// A flat byte cap cannot separate q02 from q08, so the decision is made on
    /// replication cost instead.
    ///
    /// Measured at SF10 (2026-09-08): q02's `partsupp` build is ~253 MB and
    /// q08's `orders` build is ~300 MB. Any flat
    /// `ARNEB_BROADCAST_MAX_BUILD_BYTES` therefore either broadcasts both — q02
    /// then replicates partsupp twice per worker and peaks at 1.79x Trino's
    /// memory — or neither, at which point q08 hash-shuffles its 60M-row
    /// lineitem probe (+167% latency). Replicating a build costs
    /// `build_bytes * worker_count`, and that is only worth paying when it
    /// beats shuffling the probe. Unlike the byte cap this is scale-relative:
    /// both sides grow with the scale factor, so the comparison holds.
    #[test]
    fn broadcast_rejects_a_build_costlier_than_the_probe_shuffle() {
        // q08-shaped: 300 MB x 2 workers = 600 MB replicated beats shuffling a
        // 2400 MB probe.
        assert!(
            any_broadcast_fragment(&fragment_two_table_join(stats_by_megabytes(2400, 300), 2)),
            "replicating a 300 MB build onto 2 workers is cheaper than shuffling \
             a 2400 MB probe, so it must still broadcast"
        );

        // q02-shaped: 253 MB x 2 workers = 506 MB replicated loses to shuffling
        // a 300 MB probe. Neither side is eligible, so the build-side swap
        // cannot fire either.
        assert!(
            !any_broadcast_fragment(&fragment_two_table_join(stats_by_megabytes(300, 253), 2)),
            "replicating a 253 MB build onto 2 workers costs more than shuffling \
             a 300 MB probe, so it must NOT broadcast"
        );
    }

    /// The rule is about replication cost, not about what kind of plan node is
    /// being replicated: a join intermediate is replicated when that wins.
    ///
    /// An earlier iteration restricted broadcasts to base tables, because
    /// `GROUP BY` cardinality was still guessed as `sqrt(child)` and made
    /// intermediate sizes untrustworthy (q02: 3.52 MB estimated for an operator
    /// that built 20,150,881 rows / 2.37 GB). That restriction measured 3.4x
    /// slower on q08 (2630 ms -> 8848 ms), which replicates a 216 MB
    /// intermediate onto 2 workers instead of hash-shuffling 9.1 GB of
    /// lineitem. The estimate is now bounded by the grouping key's owning
    /// table, so the criterion can be trusted with this decision.
    #[test]
    fn broadcast_replicates_a_join_intermediate_that_beats_the_shuffle() {
        let mut frag = PlanFragmenter::new()
            .with_worker_count(2)
            .with_broadcast_threshold(Some(1024 * 1024 * 1024))
            .with_stats(Some(
                std::sync::Arc::new(stats_for_join_intermediate_swap()),
            ));
        let result = frag.fragment(left_deep_join_with_join_on_the_probe_side());

        assert!(
            broadcast_join_intermediates(&result) > 0,
            "a few-MB join intermediate must be replicated rather than shuffled \
             against a 352 MB probe"
        );
    }

    fn stats_for_semi_sides(left_rows: u64, right_rows: u64) -> crate::cost::CatalogStats {
        let mut stats = crate::cost::CatalogStats::new();
        for (table, rows) in [("left_table", left_rows), ("right_table", right_rows)] {
            stats.insert(
                TableReference::table(table),
                arneb_catalog::TableStatistics {
                    row_count: Some(rows),
                    size_bytes: Some(rows * 16),
                    columns: std::collections::HashMap::new(),
                },
            );
        }
        stats
    }

    fn probe_side_producers(plan: &LogicalPlan) -> Vec<DynamicFilterProducer> {
        match plan {
            LogicalPlan::SemiJoin {
                probe_side_filter_ids,
                ..
            }
            | LogicalPlan::AntiJoin {
                probe_side_filter_ids,
                ..
            } => probe_side_filter_ids.clone(),
            _ => Vec::new(),
        }
    }

    fn scan_consumers(plan: &LogicalPlan) -> Vec<crate::plan::DynamicFilterConsumer> {
        match plan {
            LogicalPlan::TableScan {
                dynamic_filters_consumed,
                ..
            } => dynamic_filters_consumed.clone(),
            LogicalPlan::Projection { input, .. } | LogicalPlan::Filter { input, .. } => {
                scan_consumers(input)
            }
            _ => Vec::new(),
        }
    }

    fn fragment_with_probe_side_filter(
        plan: LogicalPlan,
        left_rows: u64,
        right_rows: u64,
        gate: bool,
    ) -> PlanFragment {
        let _partitioned = set_partitioned_semi_join_for_test(true);
        let _probe_side = set_probe_side_filter_for_test(gate);
        PlanFragmenter::new()
            .with_worker_count(2)
            .with_stats(Some(std::sync::Arc::new(stats_for_semi_sides(
                left_rows, right_rows,
            ))))
            .fragment(plan)
    }

    #[test]
    fn probe_side_filter_tags_build_scan_when_probe_is_small() {
        for plan in [semi_join_plan(), anti_join_plan()] {
            let result = fragment_with_probe_side_filter(plan, 1_000, 100_000_000, true);
            let join_frag = &result.source_fragments[0];
            assert_eq!(join_frag.fragment_type, FragmentType::HashPartitioned);

            let producers = probe_side_producers(&join_frag.root);
            assert_eq!(producers.len(), 1);
            let producer = &producers[0];
            // build_index is the right key (r_id), probe_index the left key (l_id).
            assert_eq!(producer.build_index, 1);
            assert_eq!(producer.probe_index, 0);

            // The consumer sits on the build-side (right) scan, at the key
            // column, and nowhere on the probe side.
            let right_consumers = scan_consumers(&join_frag.source_fragments[1].root);
            assert_eq!(right_consumers.len(), 1);
            assert_eq!(right_consumers[0].id, producer.id);
            assert_eq!(right_consumers[0].column_index, 1);
            assert!(scan_consumers(&join_frag.source_fragments[0].root).is_empty());
        }
    }

    #[test]
    fn probe_side_filter_skipped_when_probe_is_not_small() {
        for plan in [semi_join_plan(), anti_join_plan()] {
            let result = fragment_with_probe_side_filter(plan, 30_000_000, 100_000_000, true);
            let join_frag = &result.source_fragments[0];
            assert!(probe_side_producers(&join_frag.root).is_empty());
            assert!(scan_consumers(&join_frag.source_fragments[1].root).is_empty());
        }
    }

    #[test]
    fn probe_side_filter_skipped_when_build_is_not_large() {
        for plan in [semi_join_plan(), anti_join_plan()] {
            let result = fragment_with_probe_side_filter(plan, 1_000, 10_000_000, true);
            let join_frag = &result.source_fragments[0];
            assert!(probe_side_producers(&join_frag.root).is_empty());
            assert!(scan_consumers(&join_frag.source_fragments[1].root).is_empty());
        }
    }

    #[test]
    fn probe_side_filter_skipped_when_probe_scans_too_much_to_publish_in_time() {
        // The ratio holds (150M * 4 < 1B), but draining 150M probe rows
        // takes longer than the build scan's wait.
        for plan in [semi_join_plan(), anti_join_plan()] {
            let result = fragment_with_probe_side_filter(plan, 150_000_000, 1_000_000_000, true);
            let join_frag = &result.source_fragments[0];
            assert!(probe_side_producers(&join_frag.root).is_empty());
            assert!(scan_consumers(&join_frag.source_fragments[1].root).is_empty());
        }
    }

    #[test]
    fn probe_side_filter_skipped_when_gate_off() {
        for plan in [semi_join_plan(), anti_join_plan()] {
            let result = fragment_with_probe_side_filter(plan, 1_000, 100_000_000, false);
            let join_frag = &result.source_fragments[0];
            assert_eq!(join_frag.fragment_type, FragmentType::HashPartitioned);
            assert!(probe_side_producers(&join_frag.root).is_empty());
            assert!(scan_consumers(&join_frag.source_fragments[1].root).is_empty());
        }
    }

    #[test]
    fn anti_join_over_semi_join_inherits_the_semi_probe_side_filter() {
        // Anti(Semi(left, right), right): the q21 EXISTS / NOT EXISTS shape.
        let plan = LogicalPlan::AntiJoin {
            left: Box::new(semi_join_plan()),
            right: Box::new(scan_with_columns("right_table", &["r_payload", "r_id"])),
            left_key: column(0, "l_id"),
            right_key: column(1, "r_id"),
            residual: None,
            probe_side_filter_ids: Vec::new(),
        };
        let result = fragment_with_probe_side_filter(plan, 1_000, 100_000_000, true);
        let anti_frag = &result.source_fragments[0];
        assert!(matches!(anti_frag.root, LogicalPlan::AntiJoin { .. }));
        // No filter of its own: it reuses the semi join's.
        assert!(probe_side_producers(&anti_frag.root).is_empty());

        let semi_frag = &anti_frag.source_fragments[0];
        let semi_producers = probe_side_producers(&semi_frag.root);
        assert_eq!(semi_producers.len(), 1);
        let semi_id = semi_producers[0].id;

        // Both build scans wait on the same filter.
        let semi_build = scan_consumers(&semi_frag.source_fragments[1].root);
        let anti_build = scan_consumers(&anti_frag.source_fragments[1].root);
        assert_eq!(semi_build.len(), 1);
        assert_eq!(anti_build.len(), 1);
        assert_eq!(semi_build[0].id, semi_id);
        assert_eq!(anti_build[0].id, semi_id);
        assert_eq!(anti_build[0].column_index, 1);
    }

    fn sorted_scan() -> LogicalPlan {
        LogicalPlan::Sort {
            input: Box::new(scan("t")),
            order_by: vec![SortExpr {
                expr: column(0, "id"),
                asc: true,
                nulls_first: false,
            }],
        }
    }

    fn joined_scans() -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(scan("left_table")),
            right: Box::new(scan("right_table")),
            join_type: ast::JoinType::Inner,
            condition: crate::plan::JoinCondition::None,
            dynamic_filter_ids: Vec::new(),
        }
    }

    #[test]
    fn coordinator_offload_moves_root_work_to_a_single_worker_stage() {
        let plain = PlanFragmenter::new().fragment(sorted_scan());
        assert!(
            matches!(plain.root, LogicalPlan::Sort { .. }),
            "without offload the sort runs on the coordinator: {:?}",
            plain.root
        );

        let result = PlanFragmenter::new()
            .with_coordinator_offload(true)
            .fragment(sorted_scan());
        let LogicalPlan::ExchangeNode { stage_id, schema } = &result.root else {
            panic!("the coordinator only gathers: {:?}", result.root);
        };
        assert_eq!(schema, &sorted_scan().schema());
        assert_eq!(result.output_partitioning, PartitioningScheme::Single);
        let [stage] = result.source_fragments.as_slice() else {
            panic!("one offloaded stage: {:?}", result.source_fragments);
        };
        assert_eq!(stage.id, *stage_id);
        assert_ne!(stage.id, result.id);
        assert_eq!(stage.fragment_type, FragmentType::Fixed);
        assert_eq!(stage.output_partitioning, PartitioningScheme::Single);
        let LogicalPlan::Sort { input, .. } = &stage.root else {
            panic!("the sort moved to the worker stage: {:?}", stage.root);
        };
        let LogicalPlan::ExchangeNode {
            stage_id: scan_stage,
            ..
        } = input.as_ref()
        else {
            panic!("the sort still reads the scan stage: {input:?}");
        };
        assert_eq!(stage.source_fragments.len(), 1);
        assert_eq!(stage.source_fragments[0].id, *scan_stage);
        assert_eq!(count_table_scans_in_fragments(&result, "t"), 1);
    }

    #[test]
    fn coordinator_offload_keeps_stage_ids_unique() {
        let result = PlanFragmenter::new()
            .with_coordinator_offload(true)
            .fragment(LogicalPlan::Limit {
                input: Box::new(joined_scans()),
                limit: Some(10),
                offset: None,
            });
        let mut ids = Vec::new();
        let mut pending = vec![&result];
        while let Some(fragment) = pending.pop() {
            ids.push(fragment.id);
            pending.extend(&fragment.source_fragments);
        }
        let unique: std::collections::HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "{ids:?}");
    }

    #[test]
    fn coordinator_offload_leaves_a_light_root_alone() {
        for plan in [
            scan("t"),
            LogicalPlan::Limit {
                input: Box::new(scan("t")),
                limit: Some(5),
                offset: None,
            },
            LogicalPlan::UnionAll {
                inputs: vec![scan("a"), scan("b")],
            },
        ] {
            let plain = PlanFragmenter::new().fragment(plan.clone());
            let offloaded = PlanFragmenter::new()
                .with_coordinator_offload(true)
                .fragment(plan);
            assert_eq!(
                format!("{offloaded:?}"),
                format!("{plain:?}"),
                "a light root is not moved"
            );
        }
    }

    #[test]
    fn root_placement_takes_the_most_restrictive_node() {
        let exchange = || LogicalPlan::ExchangeNode {
            stage_id: StageId(0),
            schema: scan("t").schema(),
        };
        let limit = |input: LogicalPlan| LogicalPlan::Limit {
            input: Box::new(input),
            limit: Some(1),
            offset: None,
        };
        let sort = |input: LogicalPlan| LogicalPlan::Sort {
            input: Box::new(input),
            order_by: Vec::new(),
        };
        assert_eq!(root_placement(&limit(exchange())), RootPlacement::Light);
        assert_eq!(
            root_placement(&limit(sort(exchange()))),
            RootPlacement::Offload
        );
        // A scan left in the root was registered on the coordinator only.
        let union = LogicalPlan::UnionAll {
            inputs: vec![sort(exchange()), scan("t")],
        };
        assert_eq!(root_placement(&union), RootPlacement::Pinned);
        let insert = LogicalPlan::InsertInto {
            table: TableReference::table("t"),
            planned: Default::default(),
            source: Box::new(sort(exchange())),
        };
        assert_eq!(root_placement(&insert), RootPlacement::Pinned);
    }
}
