//! `RemoteJoinPushdown`: run a join of two tables of the same remote
//! database as one remote statement.
//!
//! A `Join` whose inputs are both (filtered, column-projected) scans with the
//! same [`JOIN_GROUP_PROPERTY`] becomes
//! `Filter*(TableScan)`: one scan whose [`PUSHED_JOIN_PROPERTY`] describes
//! the join and whose columns are the join's output columns in order, with
//! the inputs' filters lifted above it. A column only a lifted filter reads
//! is appended after the join's columns, and a projection then drops it
//! (a prefix, so cross-fragment pruning removes it like any other). The
//! connector runs the join and translates what it can of the lifted filters
//! into the remote `WHERE` (what it cannot stays in Arneb's `FilterExec`).
//! Joins of joined scans merge, so a chain of joins over one database
//! becomes one scan.
//!
//! Pushed:
//! - `INNER` joins with at least one `left_col = right_col` conjunct over
//!   key columns ([`JOIN_KEY_COLUMNS_PROPERTY`]) of equal type, and no other
//!   equality between the two sides (one on a column that is not a key,
//!   e.g. a float, would be a local hash key: left above the scan, the
//!   remote join would ship the product of the other keys). The other `ON`
//!   conjuncts are lifted as filters (`L ⋈_{k ∧ r} R = σ_r(L ⋈_k R)`).
//! - `LEFT` joins whose `ON` is only such equalities, and whose right input
//!   has no filter (a filter on the NULL-filled side cannot move above the
//!   join). Filters of the left input move above it unchanged.
//!
//! Everything else (other join types, no equi key, a key column of a type
//! the connector did not mark, a join already producing dynamic filters, a
//! scan consuming them) is left to Arneb. The pass runs after `JoinReorder`
//! (it only merges the pairs the reorder made adjacent) and before
//! `AssignDynamicFilterIds`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arneb_catalog::{ColumnStatistics, TableStatistics};
use arneb_common::error::PlanError;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_sql_parser::ast::{BinaryOp, JoinType};

use crate::analyzer::predicate_pushdown::is_spanning_equality;
use crate::analyzer::{AnalysisPass, AnalyzerContext};
use crate::cost::{estimated_cardinality, CatalogStats};
use crate::depth::MAX_SINGLE_FILTERS;
use crate::plan::{simple_column_projection_indices, JoinCondition, LogicalPlan, PlanExpr};
use crate::remote_join::{
    parse_key_columns, PushedJoin, PushedJoinKind, JOIN_GROUP_PROPERTY, JOIN_KEY_COLUMNS_PROPERTY,
    PUSHED_JOIN_PROPERTY,
};

/// The most tables one remote scan joins; the tables after them join in
/// Arneb. The scan carries its join as JSON, where a join nests two levels,
/// and serde_json reads no more than 127.
const MAX_JOINED_TABLES: usize = 60;

/// Analysis pass that pushes joins of same-database scans into one remote
/// scan; see the module documentation.
#[derive(Debug, Default)]
pub struct RemoteJoinPushdown;

impl RemoteJoinPushdown {
    pub fn new() -> Self {
        Self
    }
}

impl AnalysisPass for RemoteJoinPushdown {
    fn name(&self) -> &'static str {
        "RemoteJoinPushdown"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        let mut stats = (*ctx.catalog_stats).clone();
        let before = stats.len();
        let plan = rewrite_all(plan, &mut stats);
        if stats.len() != before {
            ctx.catalog_stats = Arc::new(stats);
        }
        Ok(plan)
    }
}

fn rewrite_all(plan: LogicalPlan, stats: &mut CatalogStats) -> LogicalPlan {
    let plan = rewrite(plan, stats);
    super::type_coercion::walk_plan_exprs(plan, &mut |expr| match expr {
        PlanExpr::ScalarSubquery { subplan, span } => PlanExpr::ScalarSubquery {
            subplan: Box::new(rewrite_all(*subplan, stats)),
            span,
        },
        other => other,
    })
}

fn rewrite(plan: LogicalPlan, stats: &mut CatalogStats) -> LogicalPlan {
    let plan = recurse_children(plan, &mut |child| rewrite(child, stats));
    match try_push(&plan, stats) {
        Some((pushed, table, table_stats)) => {
            tracing::debug!(
                target: "arneb::rdbms",
                table = %table,
                filter_only_columns = matches!(pushed, LogicalPlan::Projection { .. }),
                "join pushed into one remote scan"
            );
            stats.insert(table, table_stats);
            pushed
        }
        None => plan,
    }
}

/// One join input: a scan under column-only projections and filters.
struct Side {
    table: TableReference,
    schema: Vec<ColumnInfo>,
    group: String,
    keys: HashSet<usize>,
    join: PushedJoin,
    /// Input output column → scan column.
    projection: Vec<usize>,
    /// Filters in scan columns, outermost first.
    filters: Vec<PlanExpr>,
}

fn side(plan: &LogicalPlan) -> Option<Side> {
    let mut projection: Vec<usize> = (0..plan.schema().len()).collect();
    let mut filters: Vec<PlanExpr> = Vec::new();
    let mut node = plan;
    loop {
        match node {
            LogicalPlan::Filter { input, predicate } => {
                filters.push(predicate.clone());
                node = input;
            }
            LogicalPlan::Projection { input, exprs, .. } => {
                let columns = simple_column_projection_indices(exprs)?;
                for index in &mut projection {
                    *index = *columns.get(*index)?;
                }
                filters = filters
                    .into_iter()
                    .map(|f| remap(f, &mut |i| columns.get(i).copied()))
                    .collect::<Option<_>>()?;
                node = input;
            }
            LogicalPlan::TableScan {
                table,
                schema,
                properties,
                dynamic_filters_consumed,
                ..
            } if dynamic_filters_consumed.is_empty() => {
                let group = properties.get(JOIN_GROUP_PROPERTY)?.clone();
                let keys = properties
                    .get(JOIN_KEY_COLUMNS_PROPERTY)
                    .map(|v| parse_key_columns(v).into_iter().collect())
                    .unwrap_or_default();
                let join = match PushedJoin::from_properties(properties) {
                    Some(parsed) => parsed.ok()?,
                    None => PushedJoin::single(
                        table.clone(),
                        schema.iter().map(|c| c.name.clone()).collect(),
                        properties,
                    ),
                };
                if join.output.len() != schema.len() {
                    return None;
                }
                return Some(Side {
                    table: table.clone(),
                    schema: schema.clone(),
                    group,
                    keys,
                    join,
                    projection,
                    filters,
                });
            }
            _ => return None,
        }
    }
}

type Pushed = (LogicalPlan, TableReference, TableStatistics);

fn try_push(plan: &LogicalPlan, stats: &CatalogStats) -> Option<Pushed> {
    let LogicalPlan::Join {
        left,
        right,
        join_type,
        condition: JoinCondition::On(condition),
        dynamic_filter_ids,
    } = plan
    else {
        return None;
    };
    if !dynamic_filter_ids.is_empty() {
        return None;
    }
    let kind = match join_type {
        JoinType::Inner => PushedJoinKind::Inner,
        JoinType::Left => PushedJoinKind::Left,
        _ => return None,
    };
    let l = side(left)?;
    let r = side(right)?;
    if l.group != r.group {
        return None;
    }
    if l.join.relations.len() + r.join.relations.len() > MAX_JOINED_TABLES {
        return None;
    }
    if kind == PushedJoinKind::Left && !r.filters.is_empty() {
        return None;
    }
    let left_width = l.projection.len();
    // Side scan column → merged base-layout column.
    let l_base = |c: usize| l.join.output.get(c).copied();
    let r_shift = l.join.width();
    let r_base = |c: usize| r.join.output.get(c).map(|b| r_shift + b);

    let mut on = Vec::new();
    let mut residual = Vec::new();
    for conjunct in conjuncts(condition) {
        if let Some((a, b)) = equi_columns(&conjunct) {
            let (a, b) = if a < left_width { (a, b) } else { (b, a) };
            if a < left_width && b >= left_width {
                let la = l.projection.get(a).copied()?;
                let rb = r.projection.get(b - left_width).copied()?;
                if l.keys.contains(&la)
                    && r.keys.contains(&rb)
                    && l.schema[la].data_type == r.schema[rb].data_type
                {
                    on.push((l_base(la)?, r_base(rb)?));
                    continue;
                }
            }
        }
        if kind != PushedJoinKind::Inner {
            return None;
        }
        // An equality between the two sides that cannot join remotely
        // (a key type the connector did not mark, a cast) is a hash key of
        // the local join; left above the scan, the remote join would ship
        // the product of the other keys and filter it here.
        if is_spanning_equality(&conjunct, left_width) {
            return None;
        }
        // Join output columns are the joined scan's first columns.
        residual.push(conjunct);
    }
    if on.is_empty() {
        return None;
    }

    // The joined scan's columns: the join's output in its order, then any
    // column only a lifted input filter reads. `origins[k]` is
    // (right side?, side scan column) of scan column `k`.
    let output_schema = plan.schema();
    let mut origins: Vec<(bool, usize)> = (0..output_schema.len())
        .map(|k| {
            if k < left_width {
                l.projection.get(k).map(|&c| (false, c))
            } else {
                r.projection.get(k - left_width).map(|&c| (true, c))
            }
        })
        .collect::<Option<_>>()?;
    let mut position: HashMap<(bool, usize), usize> = HashMap::new();
    for (k, origin) in origins.iter().enumerate() {
        position.entry(*origin).or_insert(k);
    }
    let mut lift = |filter: PlanExpr, right: bool| {
        remap(filter, &mut |c| {
            Some(*position.entry((right, c)).or_insert_with(|| {
                origins.push((right, c));
                origins.len() - 1
            }))
        })
    };
    let mut filters = Vec::new();
    for f in l.filters {
        filters.push(lift(f, false)?);
    }
    for f in r.filters {
        filters.push(lift(f, true)?);
    }
    if residual.len() > MAX_SINGLE_FILTERS {
        filters.extend(PlanExpr::conjunction(residual));
    } else {
        filters.extend(residual);
    }

    let schema: Vec<ColumnInfo> = origins
        .iter()
        .enumerate()
        .map(|(k, &(right, c))| {
            let mut column = match output_schema.get(k) {
                Some(column) => column.clone(),
                None if right => r.schema[c].clone(),
                None => l.schema[c].clone(),
            };
            if right && kind == PushedJoinKind::Left {
                column.nullable = true;
            }
            column
        })
        .collect();
    let output = origins
        .iter()
        .map(|&(right, c)| if right { r_base(c) } else { l_base(c) })
        .collect::<Option<Vec<_>>>()?;
    let keys: Vec<String> = origins
        .iter()
        .enumerate()
        .filter(|(_, (right, c))| {
            if *right {
                r.keys.contains(c)
            } else {
                l.keys.contains(c)
            }
        })
        .map(|(k, _)| k.to_string())
        .collect();
    let join = PushedJoin::merge(l.join, r.join, kind, on, output);
    let json = join.to_json();
    let table = TableReference {
        catalog: l.table.catalog.clone(),
        schema: l.table.schema.clone(),
        table: format!("{}#{:08x}", join.label(), fnv1a(json.as_bytes())),
    };
    let properties = HashMap::from([
        (JOIN_GROUP_PROPERTY.to_string(), l.group.clone()),
        (JOIN_KEY_COLUMNS_PROPERTY.to_string(), keys.join(",")),
        (PUSHED_JOIN_PROPERTY.to_string(), json),
    ]);

    let width = schema.len();
    let scan = LogicalPlan::TableScan {
        table: table.clone(),
        schema,
        alias: None,
        properties,
        dynamic_filters_consumed: Vec::new(),
    };
    // Innermost filter first, as the inputs had them.
    let filtered = filters
        .into_iter()
        .rev()
        .fold(scan, |input, predicate| LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        });
    // The scan already has the join's columns in order; a projection only
    // drops the trailing filter-only columns.
    let pushed = if width == output_schema.len() {
        filtered
    } else {
        LogicalPlan::Projection {
            input: Box::new(filtered),
            exprs: output_schema
                .iter()
                .enumerate()
                .map(|(k, c)| PlanExpr::Column {
                    index: k,
                    name: c.name.clone(),
                    span: None,
                })
                .collect(),
            schema: output_schema,
        }
    };

    let names: Vec<&str> = scan_schema_names(&pushed);
    let table_stats = joined_statistics(plan, &pushed, &table, &join, &names, stats);
    Some((pushed, table, table_stats))
}

/// Statistics for the joined scan: a row count that makes the rewritten
/// plan's estimate equal the original join's (the lifted filters above it
/// apply their selectivity again), and the relations' column statistics.
///
/// Column statistics are keyed by name, and `names` (the scan's column
/// names) can repeat (`a.id`, `b.id`): each scan column takes its own
/// relation column's statistics, and a name whose columns come from
/// different relation columns gets none rather than one table's for both.
/// A relation a `LEFT JOIN` fills with NULL gets the null fraction the
/// estimator gives a null-extended column.
fn joined_statistics(
    original: &LogicalPlan,
    pushed: &LogicalPlan,
    table: &TableReference,
    join: &PushedJoin,
    names: &[&str],
    stats: &CatalogStats,
) -> TableStatistics {
    let null_supplying = join.null_supplying();
    // Name → the relation column it reads (`None` once it reads several;
    // a self-join reads one table column twice) and that column's
    // statistics.
    type Source<'a> = (&'a TableReference, &'a str, bool);
    let mut by_name: HashMap<&str, Option<(Source, Option<ColumnStatistics>)>> = HashMap::new();
    for (&name, &base) in names.iter().zip(&join.output) {
        let Some((r, c)) = join.locate(base) else {
            continue;
        };
        let relation = &join.relations[r];
        let source = (
            &relation.table,
            relation.columns[c].as_str(),
            null_supplying[r],
        );
        let column = stats
            .get(&relation.table)
            .and_then(|s| s.columns.get(&relation.columns[c]))
            .map(|column| {
                let mut column = column.clone();
                if null_supplying[r] {
                    column.null_fraction = column
                        .null_fraction
                        .map(|f| f.max(crate::selectivity::DEFAULT_NULL_SELECTIVITY));
                }
                column
            });
        by_name
            .entry(name)
            .and_modify(|seen| {
                if seen.as_ref().is_some_and(|(s, _)| *s != source) {
                    *seen = None;
                }
            })
            .or_insert(Some((source, column)));
    }
    let columns: HashMap<String, ColumnStatistics> = by_name
        .into_iter()
        .filter_map(|(name, entry)| Some((name.to_string(), entry?.1?)))
        .collect();
    let target = estimated_cardinality(original, stats);
    const PROBE: u64 = 1_000_000;
    let mut probe = stats.clone();
    probe.insert(
        table.clone(),
        TableStatistics {
            row_count: Some(PROBE),
            size_bytes: None,
            columns: columns.clone(),
        },
    );
    let at_probe = estimated_cardinality(pushed, &probe);
    let rows = if at_probe.is_finite() && at_probe > 0.0 && target.is_finite() {
        (target * PROBE as f64 / at_probe).round().max(1.0) as u64
    } else {
        PROBE
    };
    TableStatistics {
        row_count: Some(rows),
        size_bytes: None,
        columns,
    }
}

/// The column names of the joined scan under `pushed`'s filters and
/// projection.
fn scan_schema_names(pushed: &LogicalPlan) -> Vec<&str> {
    let mut node = pushed;
    loop {
        match node {
            LogicalPlan::Projection { input, .. } | LogicalPlan::Filter { input, .. } => {
                node = input
            }
            LogicalPlan::TableScan { schema, .. } => {
                return schema.iter().map(|c| c.name.as_str()).collect()
            }
            _ => return Vec::new(),
        }
    }
}

fn conjuncts(expr: &PlanExpr) -> Vec<PlanExpr> {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            let mut out = conjuncts(left);
            out.extend(conjuncts(right));
            out
        }
        other => vec![other.clone()],
    }
}

fn equi_columns(expr: &PlanExpr) -> Option<(usize, usize)> {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => match (left.as_ref(), right.as_ref()) {
            (PlanExpr::Column { index: a, .. }, PlanExpr::Column { index: b, .. }) => {
                Some((*a, *b))
            }
            _ => None,
        },
        _ => None,
    }
}

fn remap(expr: PlanExpr, map: &mut dyn FnMut(usize) -> Option<usize>) -> Option<PlanExpr> {
    super::pullup_semi_anti::rewrite_expr(expr, &mut |index, name, span| {
        Some(PlanExpr::Column {
            index: map(index)?,
            name,
            span,
        })
    })
}

/// FNV-1a: a stable, dependency-free hash that keeps scan names unique.
fn fnv1a(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(0x0100_0193)
    })
}

/// One-step recursion: rebuild `plan` with `f` applied to each child.
fn recurse_children<F>(plan: LogicalPlan, f: &mut F) -> LogicalPlan
where
    F: FnMut(LogicalPlan) -> LogicalPlan,
{
    use LogicalPlan as L;
    match plan {
        L::TableScan { .. }
        | L::ExchangeNode { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DeleteFrom { .. }
        | L::DropView { .. }
        | L::EmptyRelation { .. }
        | L::OneRow => plan,
        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(f(*input)),
            exprs,
            schema,
        },
        L::Filter { input, predicate } => L::Filter {
            input: Box::new(f(*input)),
            predicate,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(f(*input)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(f(*input)),
            limit,
            offset,
        },
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(f(*input)),
            analyze,
        },
        L::Distinct { input } => L::Distinct {
            input: Box::new(f(*input)),
        },
        L::Window { input, functions } => L::Window {
            input: Box::new(f(*input)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => LogicalPlan::rebuild_project_set(Box::new(f(*input)), srfs, schema),
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(f(*input)),
            id_column,
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(f(*input)),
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
            input: Box::new(f(*input)),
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
            input: Box::new(f(*input)),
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
            input: Box::new(f(*input)),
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
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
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
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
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
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(f(*subplan)),
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs.into_iter().map(f).collect(),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
        },
        L::CreateTableAsSelect { name, source } => L::CreateTableAsSelect {
            name,
            source: Box::new(f(*source)),
        },
        L::InsertInto {
            table,
            planned,
            source,
        } => L::InsertInto {
            table,
            planned,
            source: Box::new(f(*source)),
        },
        L::CreateView { name, view, plan } => L::CreateView {
            name,
            view,
            plan: Box::new(f(*plan)),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_join::JoinTree;
    use arneb_common::types::{DataType, ScalarValue};

    fn ci(name: &str, data_type: DataType) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type,
            nullable: false,
        }
    }

    fn scan(name: &str, group: &str, cols: &[(&str, DataType)], keys: &str) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference {
                catalog: Some(group.into()),
                schema: Some("s".into()),
                table: name.into(),
            },
            schema: cols.iter().map(|(n, t)| ci(n, t.clone())).collect(),
            alias: None,
            properties: HashMap::from([
                (JOIN_GROUP_PROPERTY.to_string(), group.to_string()),
                (JOIN_KEY_COLUMNS_PROPERTY.to_string(), keys.to_string()),
                (
                    "rdbms.table".to_string(),
                    format!("{{\"name\":\"{name}\"}}"),
                ),
            ]),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    /// nation(n_nationkey, n_name, n_regionkey), keys 0 and 2.
    fn nation(group: &str) -> LogicalPlan {
        scan(
            "nation",
            group,
            &[
                ("n_nationkey", DataType::Int32),
                ("n_name", DataType::Utf8),
                ("n_regionkey", DataType::Int32),
            ],
            "0,2",
        )
    }

    /// region(r_regionkey, r_name, r_ratio), key 0.
    fn region(group: &str) -> LogicalPlan {
        scan(
            "region",
            group,
            &[
                ("r_regionkey", DataType::Int32),
                ("r_name", DataType::Utf8),
                ("r_ratio", DataType::Float64),
            ],
            "0",
        )
    }

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: format!("#{index}"),
            span: None,
        }
    }

    fn binary(left: PlanExpr, op: BinaryOp, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        }
    }

    fn eq(a: usize, b: usize) -> PlanExpr {
        binary(col(a), BinaryOp::Eq, col(b))
    }

    fn filter(input: LogicalPlan, predicate: PlanExpr) -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        }
    }

    fn name_is(index: usize, value: &str) -> PlanExpr {
        binary(
            col(index),
            BinaryOp::Eq,
            PlanExpr::Literal {
                value: ScalarValue::Utf8(value.into()),
                span: None,
            },
        )
    }

    fn join(
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        on: PlanExpr,
    ) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type,
            condition: JoinCondition::On(on),
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn run(plan: LogicalPlan) -> (LogicalPlan, AnalyzerContext) {
        let mut ctx = AnalyzerContext::new();
        let out = RemoteJoinPushdown::new().analyze(plan, &mut ctx).unwrap();
        (out, ctx)
    }

    /// [`run`] on the stack the analyzer gives its passes.
    fn run_deep(plan: LogicalPlan) -> (LogicalPlan, AnalyzerContext) {
        arneb_common::stack::with_planning_stack(|| run(plan))
    }

    fn unchanged(plan: LogicalPlan) {
        let expected = format!("{plan:?}");
        assert_eq!(format!("{:?}", run(plan).0), expected);
    }

    /// The pushed scan under `plan`'s filters (and the projection dropping
    /// filter-only columns, if any).
    fn pushed(plan: &LogicalPlan) -> (PushedJoin, Vec<PlanExpr>, &LogicalPlan) {
        let mut node = match plan {
            LogicalPlan::Projection { input, .. } => input.as_ref(),
            other => other,
        };
        let mut filters = Vec::new();
        while let LogicalPlan::Filter { input, predicate } = node {
            filters.push(predicate.clone());
            node = input;
        }
        let LogicalPlan::TableScan { properties, .. } = node else {
            panic!("expected a scan, got\n{node}");
        };
        let join = PushedJoin::from_properties(properties).unwrap().unwrap();
        (join, filters, node)
    }

    #[test]
    fn inner_join_with_filters_becomes_one_scan() {
        // nation ⋈ σ(r_name = 'ASIA')(region) ON n_regionkey = r_regionkey
        let plan = join(
            nation("pg"),
            filter(region("pg"), name_is(1, "ASIA")),
            JoinType::Inner,
            eq(2, 3),
        );
        let schema = plan.schema();
        let (out, ctx) = run(plan);
        assert_eq!(out.schema(), schema);
        // The scan has the join's columns in order: no projection on top.
        assert!(matches!(out, LogicalPlan::Filter { .. }), "{out}");
        let (join, filters, scan) = pushed(&out);
        assert_eq!(join.relations.len(), 2);
        assert_eq!(join.output, vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(
            join.tree,
            JoinTree::Join {
                kind: PushedJoinKind::Inner,
                left: Box::new(JoinTree::Relation(0)),
                right: Box::new(JoinTree::Relation(1)),
                on: vec![(2, 3)],
            }
        );
        // The region filter moved to the joined layout (r_name = 4).
        let [PlanExpr::BinaryOp { left, .. }] = filters.as_slice() else {
            panic!("expected one filter, got {filters:?}");
        };
        assert!(matches!(**left, PlanExpr::Column { index: 4, .. }));
        let LogicalPlan::TableScan {
            table, properties, ..
        } = scan
        else {
            unreachable!()
        };
        assert!(table.table.starts_with("nation⋈region#"), "{table}");
        assert_eq!(table.catalog.as_deref(), Some("pg"));
        assert_eq!(properties[JOIN_KEY_COLUMNS_PROPERTY], "0,2,3");
        assert_eq!(properties[JOIN_GROUP_PROPERTY], "pg");
        // The relations keep their own scan properties, without the markers.
        assert!(join.relations[1].properties.contains_key("rdbms.table"));
        assert!(!join.relations[1]
            .properties
            .contains_key(JOIN_GROUP_PROPERTY));
        assert!(ctx.catalog_stats.get(table).is_some());
        let text = out.to_string();
        assert!(
            text.contains(
                "remote join: s.nation t0 INNER JOIN s.region t1 ON t0.n_regionkey = t1.r_regionkey"
            ),
            "{text}"
        );
    }

    #[test]
    fn refuses_other_groups_non_keys_and_type_mismatches() {
        unchanged(join(nation("pg"), region("pg2"), JoinType::Inner, eq(2, 3)));
        // n_name is not a key column.
        unchanged(join(nation("pg"), region("pg"), JoinType::Inner, eq(1, 4)));
        // Int32 = Int64 is refused even on key columns.
        unchanged(join(
            nation("pg"),
            scan("region", "pg", &[("r_regionkey", DataType::Int64)], "0"),
            JoinType::Inner,
            eq(2, 3),
        ));
        // A scan without the group property (another connector).
        let mut plain = region("pg");
        if let LogicalPlan::TableScan { properties, .. } = &mut plain {
            properties.remove(JOIN_GROUP_PROPERTY);
        }
        unchanged(join(nation("pg"), plain, JoinType::Inner, eq(2, 3)));
        // Full joins stay.
        unchanged(join(nation("pg"), region("pg"), JoinType::Full, eq(2, 3)));
        // A scan that consumes a dynamic filter stays.
        let mut consuming = region("pg");
        if let LogicalPlan::TableScan {
            dynamic_filters_consumed,
            ..
        } = &mut consuming
        {
            dynamic_filters_consumed.push(crate::DynamicFilterConsumer {
                id: arneb_common::dynamic_filter::DynamicFilterId(1),
                column_index: 0,
                column_name: "r_regionkey".into(),
                probe_side: false,
            });
        }
        unchanged(join(nation("pg"), consuming, JoinType::Inner, eq(2, 3)));
    }

    #[test]
    fn a_long_join_chain_is_pushed_in_part() {
        let chain = |tables: usize| {
            (1..tables).fold(nation("pg"), |left, i| {
                join(left, nation("pg"), JoinType::Left, eq(0, 3 * i))
            })
        };
        let (out, _) = run_deep(chain(MAX_JOINED_TABLES));
        assert_eq!(pushed(&out).0.relations.len(), MAX_JOINED_TABLES);

        let plan = chain(MAX_JOINED_TABLES + 20);
        let schema = plan.schema();
        let (out, _) = run_deep(plan);
        assert_eq!(out.schema(), schema);
        let mut node = &out;
        let mut local = 0;
        while let LogicalPlan::Join { left, .. } = node {
            local += 1;
            node = left;
        }
        assert_eq!(local, 20);
        assert_eq!(pushed(node).0.relations.len(), MAX_JOINED_TABLES);
    }

    #[test]
    fn many_residuals_are_lifted_as_one_filter() {
        let residual = |i: i64| {
            let value = ScalarValue::Int64(i);
            let shifted = binary(
                col(3),
                BinaryOp::Plus,
                PlanExpr::Literal { value, span: None },
            );
            binary(col(0), BinaryOp::Lt, shifted)
        };
        let lifted = |residuals: usize| {
            let on = std::iter::once(eq(2, 3)).chain((0..residuals as i64).map(residual));
            let on = PlanExpr::conjunction(on.collect()).unwrap();
            let (out, _) = run_deep(join(nation("pg"), region("pg"), JoinType::Inner, on));
            pushed(&out).1
        };
        assert_eq!(lifted(MAX_SINGLE_FILTERS).len(), MAX_SINGLE_FILTERS);
        let all = lifted(5000);
        assert_eq!(all.len(), 1);
        assert_eq!(conjuncts(&all[0]).len(), 5000);
    }

    #[test]
    fn inner_residual_is_lifted_left_residual_is_refused() {
        let residual = binary(col(0), BinaryOp::Lt, col(3));
        let on = binary(eq(2, 3), BinaryOp::And, residual.clone());
        let (out, _) = run(join(
            nation("pg"),
            region("pg"),
            JoinType::Inner,
            on.clone(),
        ));
        let (spec, filters, _) = pushed(&out);
        assert_eq!(filters, vec![residual.clone()]);
        assert!(matches!(spec.tree, JoinTree::Join { ref on, .. } if on == &vec![(2, 3)]));
        unchanged(join(nation("pg"), region("pg"), JoinType::Left, on));
        // Only a residual: nothing to join on remotely.
        unchanged(join(nation("pg"), region("pg"), JoinType::Inner, residual));
    }

    #[test]
    fn inner_join_with_an_equality_that_cannot_join_remotely_is_refused() {
        // n_regionkey = r_regionkey AND n_name = r_name: n_name is not a key.
        unchanged(join(
            nation("pg"),
            region("pg"),
            JoinType::Inner,
            binary(eq(2, 3), BinaryOp::And, eq(1, 4)),
        ));
        // A float equality: r_ratio = r2.r_ratio.
        unchanged(join(
            region("pg"),
            region("pg"),
            JoinType::Inner,
            binary(eq(0, 3), BinaryOp::And, eq(2, 5)),
        ));
        // An equality over expressions of both sides (a cast).
        let cast = PlanExpr::Cast {
            expr: Box::new(col(0)),
            data_type: DataType::Int64,
            span: None,
        };
        unchanged(join(
            nation("pg"),
            region("pg"),
            JoinType::Inner,
            binary(eq(2, 3), BinaryOp::And, binary(cast, BinaryOp::Eq, col(3))),
        ));
        // An equality inside one side is an ordinary residual.
        let (out, _) = run(join(
            nation("pg"),
            region("pg"),
            JoinType::Inner,
            binary(eq(2, 3), BinaryOp::And, eq(0, 2)),
        ));
        let (_, filters, _) = pushed(&out);
        assert_eq!(filters, vec![eq(0, 2)]);
    }

    #[test]
    fn left_join_keeps_left_filters_and_refuses_right_filters() {
        let (out, _) = run(join(
            filter(nation("pg"), name_is(1, "CHINA")),
            region("pg"),
            JoinType::Left,
            eq(2, 3),
        ));
        let (spec, filters, scan) = pushed(&out);
        assert_eq!(filters, vec![name_is(1, "CHINA")]);
        assert_eq!(spec.null_supplying(), vec![false, true]);
        let LogicalPlan::TableScan { schema, .. } = scan else {
            unreachable!()
        };
        assert!(!schema[0].nullable);
        assert!(schema[3..].iter().all(|c| c.nullable));

        unchanged(join(
            nation("pg"),
            filter(region("pg"), name_is(1, "ASIA")),
            JoinType::Left,
            eq(2, 3),
        ));
    }

    #[test]
    fn chains_and_projections_merge_into_one_scan() {
        // π(r_name, n_nationkey)(nation ⋈ region) ⋈ nation2 ON n_nationkey = n2.n_nationkey
        let nr = join(nation("pg"), region("pg"), JoinType::Inner, eq(2, 3));
        let projected = LogicalPlan::Projection {
            input: Box::new(nr),
            exprs: vec![col(4), col(0)],
            schema: vec![
                ci("r_name", DataType::Utf8),
                ci("n_nationkey", DataType::Int32),
            ],
        };
        let chain = join(projected, nation("pg"), JoinType::Inner, eq(1, 2));
        let schema = chain.schema();
        let (out, _) = run(chain);
        assert_eq!(out.schema(), schema);
        let (spec, filters, _) = pushed(&out);
        assert!(filters.is_empty());
        assert_eq!(spec.relations.len(), 3);
        assert_eq!(spec.label(), "nation⋈region⋈nation");
        let JoinTree::Join { on, left, .. } = &spec.tree else {
            panic!("expected a join")
        };
        // n_nationkey (scan column 0) = nation2.n_nationkey (6 + 0).
        assert_eq!(on, &vec![(0, 6)]);
        assert!(matches!(**left, JoinTree::Join { .. }));
        // The scan's columns are the chain's output, in order.
        assert!(matches!(out, LogicalPlan::TableScan { .. }), "{out}");
        assert_eq!(spec.output, vec![4, 0, 6, 7, 8]);
        assert_eq!(
            out.to_string().lines().count(),
            1,
            "one scan, nothing above it"
        );
    }

    #[test]
    fn filter_only_columns_are_appended_and_projected_away() {
        // π(n_nationkey, n_regionkey)(σ(n_name = 'CHINA')(nation)) ⋈ region
        let side = LogicalPlan::Projection {
            input: Box::new(filter(nation("pg"), name_is(1, "CHINA"))),
            exprs: vec![col(0), col(2)],
            schema: vec![
                ci("n_nationkey", DataType::Int32),
                ci("n_regionkey", DataType::Int32),
            ],
        };
        let plan = join(side, region("pg"), JoinType::Inner, eq(1, 2));
        let schema = plan.schema();
        let (out, _) = run(plan);
        assert_eq!(out.schema(), schema);
        let LogicalPlan::Projection { exprs, .. } = &out else {
            panic!("expected a projection, got\n{out}");
        };
        let indices: Vec<usize> = exprs
            .iter()
            .map(|e| match e {
                PlanExpr::Column { index, .. } => *index,
                _ => usize::MAX,
            })
            .collect();
        // A prefix: the join's five columns, dropping n_name (scan column 5).
        assert_eq!(indices, vec![0, 1, 2, 3, 4]);
        let (spec, filters, scan) = pushed(&out);
        assert_eq!(spec.output, vec![0, 2, 3, 4, 5, 1]);
        let [PlanExpr::BinaryOp { left, .. }] = filters.as_slice() else {
            panic!("expected one filter, got {filters:?}");
        };
        assert!(matches!(**left, PlanExpr::Column { index: 5, .. }));
        let LogicalPlan::TableScan {
            schema, properties, ..
        } = scan
        else {
            unreachable!()
        };
        assert_eq!(schema[5].name, "n_name");
        // n_nationkey, n_regionkey and r_regionkey are keys.
        assert_eq!(properties[JOIN_KEY_COLUMNS_PROPERTY], "0,1,2");
    }

    #[test]
    fn scalar_subqueries_are_rewritten() {
        let inner = join(nation("pg"), region("pg"), JoinType::Inner, eq(2, 3));
        let plan = filter(
            nation("pg"),
            binary(
                col(0),
                BinaryOp::Lt,
                PlanExpr::ScalarSubquery {
                    subplan: Box::new(inner),
                    span: None,
                },
            ),
        );
        let (out, _) = run(plan);
        let LogicalPlan::Filter { predicate, .. } = &out else {
            panic!()
        };
        let PlanExpr::BinaryOp { right, .. } = predicate else {
            panic!()
        };
        let PlanExpr::ScalarSubquery { subplan, .. } = right.as_ref() else {
            panic!()
        };
        pushed(subplan);
    }

    #[test]
    fn column_statistics_follow_each_scan_column_source() {
        let reference = |name: &str| TableReference {
            catalog: Some("pg".into()),
            schema: Some("s".into()),
            table: name.into(),
        };
        let ndv = |n: u64| ColumnStatistics {
            ndv: Some(n),
            null_fraction: Some(0.0),
            ..Default::default()
        };
        let mut stats = CatalogStats::new();
        stats.insert(
            reference("a"),
            TableStatistics {
                row_count: Some(1000),
                size_bytes: None,
                columns: HashMap::from([("id".into(), ndv(1000)), ("grp".into(), ndv(10))]),
            },
        );
        stats.insert(
            reference("b"),
            TableStatistics {
                row_count: Some(10),
                size_bytes: None,
                columns: HashMap::from([("id".into(), ndv(10)), ("b_name".into(), ndv(7))]),
            },
        );
        let a = || {
            scan(
                "a",
                "pg",
                &[("id", DataType::Int32), ("grp", DataType::Int32)],
                "0,1",
            )
        };
        let b = || {
            scan(
                "b",
                "pg",
                &[("id", DataType::Int32), ("b_name", DataType::Utf8)],
                "0",
            )
        };
        let joined = |join_type| {
            let mut ctx = AnalyzerContext::with_stats(Arc::new(stats.clone()));
            let out = RemoteJoinPushdown::new()
                .analyze(join(a(), b(), join_type, eq(1, 2)), &mut ctx)
                .unwrap();
            let (_, _, scan) = pushed(&out);
            let LogicalPlan::TableScan { table, .. } = scan else {
                unreachable!()
            };
            ctx.catalog_stats.get(table).unwrap().columns.clone()
        };

        let columns = joined(JoinType::Inner);
        // `id` names a.id and b.id: neither table's statistics stand for both.
        assert!(!columns.contains_key("id"), "{columns:?}");
        assert_eq!(columns["grp"].ndv, Some(10));
        assert_eq!(columns["b_name"].ndv, Some(7));
        assert_eq!(columns["b_name"].null_fraction, Some(0.0));

        // A LEFT join fills b's columns with NULL for unmatched rows.
        let columns = joined(JoinType::Left);
        assert_eq!(columns["grp"].null_fraction, Some(0.0));
        assert_eq!(
            columns["b_name"].null_fraction,
            Some(crate::selectivity::DEFAULT_NULL_SELECTIVITY)
        );

        // A self-join's same-name columns share one source.
        let mut ctx = AnalyzerContext::with_stats(Arc::new(stats.clone()));
        let out = RemoteJoinPushdown::new()
            .analyze(join(a(), a(), JoinType::Inner, eq(0, 2)), &mut ctx)
            .unwrap();
        let (_, _, scan) = pushed(&out);
        let LogicalPlan::TableScan { table, .. } = scan else {
            unreachable!()
        };
        assert_eq!(
            ctx.catalog_stats.get(table).unwrap().columns["id"].ndv,
            Some(1000)
        );
    }

    #[test]
    fn row_count_matches_the_original_join_estimate() {
        let mut stats = CatalogStats::new();
        for (name, rows) in [("nation", 25), ("region", 5)] {
            stats.insert(
                TableReference {
                    catalog: Some("pg".into()),
                    schema: Some("s".into()),
                    table: name.into(),
                },
                TableStatistics {
                    row_count: Some(rows),
                    ..Default::default()
                },
            );
        }
        let plan = join(
            nation("pg"),
            filter(region("pg"), name_is(1, "ASIA")),
            JoinType::Inner,
            eq(2, 3),
        );
        let expected = estimated_cardinality(&plan, &stats);
        let mut ctx = AnalyzerContext::with_stats(Arc::new(stats));
        let out = RemoteJoinPushdown::new().analyze(plan, &mut ctx).unwrap();
        let got = estimated_cardinality(&out, &ctx.catalog_stats);
        assert!(
            (got - expected).abs() <= expected * 0.01 + 1.0,
            "{got} vs {expected}"
        );
    }
}
