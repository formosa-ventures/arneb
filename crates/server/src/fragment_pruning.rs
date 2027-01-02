//! Cross-fragment column pruning (2026-05-26).
//!
//! Each `PlanFragment` is planned independently by `convert_with_pruning`,
//! which prunes columns within the fragment but treats `ExchangeNode`
//! leaves as opaque (the producer always ships its full schema). For
//! Q09 this means a worker fragment with a 49-column output sends all
//! 49 columns to coord even when only 5 are referenced — the wasted 44
//! columns dominate worker peak RSS and inter-stage network bytes.
//!
//! `prune_fragment_tree` runs as a coordinator-side post-pass over the
//! `PlanFragment` tree. For each fragment, it uses `prune_for_columns`
//! (re-exported from `arneb_execution`) to compute which columns of each
//! child `ExchangeNode` are actually referenced in the parent's plan,
//! then PUSHES that projection into the matching child fragment by
//! wrapping `child.root` with a `Projection`. The parent's wrapping
//! `Projection` becomes redundant (its input already arrives pruned)
//! so we replace `Projection > ExchangeNode(full)` with
//! `ExchangeNode(pruned)` directly. Hash-partition columns on the
//! child's `output_partitioning` are always included in the projection
//! and re-indexed to the new positions.
//!
//! Algorithm:
//!
//! 1. For the root fragment, the needed-at-root set is identity.
//! 2. For the current fragment:
//!    1. Run `prune_for_columns(frag.root, needed)`.
//!    2. Walk the pruned plan to find `Projection > ExchangeNode` pairs.
//!       Each pair tells us which `child_id` needs which indices.
//!    3. For each source-fragment child: build its needed set from
//!       (a) the pushed projection's indices and (b) its own
//!       output_partitioning hash columns. Wrap `child.root` with a
//!       `Projection`, remap output partition hash columns.
//!    4. Strip the now-redundant `Projection > ExchangeNode` wrapper
//!       from this fragment's plan (replace with `ExchangeNode(pruned)`).
//!    5. Recurse into each child with its new needed set.

use std::collections::{BTreeSet, HashMap};

use arneb_common::identifiers::StageId;
use arneb_common::stack::with_planning_stack;
use arneb_common::types::ColumnInfo;
use arneb_execution::{prune_for_columns, prune_for_columns_with_exchange_fallback};
use arneb_planner::{LogicalPlan, PartitioningScheme, PlanExpr, PlanFragment};

/// Entry point: prune the entire `PlanFragment` tree from the root down.
/// Mutates each fragment's `root` and `output_partitioning` in place.
pub fn prune_fragment_tree(root: &mut PlanFragment) {
    let initial_needed: BTreeSet<usize> = (0..root.root.schema().len()).collect();
    with_planning_stack(|| prune_recursive(root, &initial_needed));
}

fn prune_recursive(frag: &mut PlanFragment, needed_at_root: &BTreeSet<usize>) {
    // Ensure output_partitioning hash columns are kept (downstream
    // shuffling needs them as data columns, not just metadata).
    let mut needed = needed_at_root.clone();
    if let PartitioningScheme::Hash { columns, .. } = &frag.output_partitioning {
        for &c in columns {
            needed.insert(c);
        }
    }

    // Prune this fragment's logical plan. The pruning algorithm inserts
    // `Projection > ExchangeNode(full)` wrappers — those tell us which
    // columns each child fragment needs to send.
    let exchange_fallback: HashMap<StageId, usize> = frag
        .source_fragments
        .iter()
        .map(|child| {
            let (_, mapping) = prune_for_columns(&child.root, &BTreeSet::new());
            let index = mapping
                .iter()
                .min_by_key(|(_, new)| *new)
                .map(|(old, _)| *old)
                .unwrap_or(0);
            (child.id, index)
        })
        .collect();
    let (pruned, output_mapping) =
        prune_for_columns_with_exchange_fallback(&frag.root, &needed, &exchange_fallback);

    // Re-index output_partitioning hash columns through the mapping
    // (their positions shifted because the root's schema shrank).
    if let PartitioningScheme::Hash { columns, .. } = &mut frag.output_partitioning {
        for c in columns.iter_mut() {
            *c = *output_mapping
                .get(c)
                .expect("hash partition column must be in needed set");
        }
    }

    // Collect the columns the parent reads from each child, by stage_id.
    let mut pushed: HashMap<StageId, BTreeSet<usize>> = HashMap::new();
    collect_pushed_projections(&pruned, &mut pushed);

    // What each child will produce, in order: the columns the parent
    // reads plus its hash-partition columns, ascending (as
    // `wrap_child_with_projection` emits them), or its full schema when
    // that is all of them or the parent doesn't reference the exchange
    // (rare — a dead exchange — kept whole so no batch has an empty
    // schema, which Arrow rejects).
    let child_outputs: HashMap<StageId, Vec<usize>> = frag
        .source_fragments
        .iter()
        .map(|child| {
            let n_out = child.root.schema().len();
            let mut cols = pushed
                .get(&child.id)
                .cloned()
                .unwrap_or_else(|| (0..n_out).collect());
            if let PartitioningScheme::Hash { columns, .. } = &child.output_partitioning {
                cols.extend(columns.iter().copied());
            }
            let cols = if cols.len() >= n_out {
                (0..n_out).collect()
            } else {
                cols.into_iter().collect()
            };
            (child.id, cols)
        })
        .collect();

    // Now rewrite the parent's plan: each `Projection > ExchangeNode`
    // reads the child's pruned output, and is dropped when it would only
    // forward that output as is. The parent's downstream operators
    // already reference the projected (smaller) schema positions because
    // `prune_for_columns` did the remap during step (a).
    let collapsed = collapse_exchange_projections(pruned, &child_outputs);
    frag.root = collapsed;

    // For each source-fragment child: wrap + recurse.
    for child in &mut frag.source_fragments {
        let child_needed: BTreeSet<usize> = child_outputs[&child.id].iter().copied().collect();

        // Wrap child.root with Projection that selects only the cols
        // in child_needed. This means the WORKER produces only those
        // cols, saving worker memory + network bytes.
        wrap_child_with_projection(child, &child_needed);

        // Recurse: the child's own children might be prunable too.
        prune_recursive(child, &child_needed);
    }
}

/// Walk `plan` looking for the pattern `Projection { input: ExchangeNode { stage_id, .. }, exprs }`.
/// For each, add the column indices the exprs reference to
/// `out[stage_id]`. A projection that is not only column refs (one the
/// query planned, not `prune_for_columns`) asks for every column.
fn collect_pushed_projections(plan: &LogicalPlan, out: &mut HashMap<StageId, BTreeSet<usize>>) {
    use LogicalPlan as L;
    match plan {
        L::Projection { input, exprs, .. } => {
            if let L::ExchangeNode { stage_id, schema } = input.as_ref() {
                let indices = out.entry(*stage_id).or_default();
                for e in exprs {
                    if let PlanExpr::Column { index, .. } = e {
                        indices.insert(*index);
                    } else {
                        indices.extend(0..schema.len());
                        return;
                    }
                }
                return;
            }
            collect_pushed_projections(input, out);
        }
        L::Filter { input, .. }
        | L::Sort { input, .. }
        | L::Limit { input, .. }
        | L::Distinct { input }
        | L::Explain { input, .. }
        | L::Aggregate { input, .. }
        | L::RollupAggregate { input, .. }
        | L::PartialAggregate { input, .. }
        | L::FinalAggregate { input, .. }
        | L::Window { input, .. }
        | L::ProjectSet { input, .. }
        | L::AssignUniqueId { input, .. } => collect_pushed_projections(input, out),
        L::Join { left, right, .. } => {
            collect_pushed_projections(left, out);
            collect_pushed_projections(right, out);
        }
        L::SemiJoin { left, right, .. } | L::AntiJoin { left, right, .. } => {
            collect_pushed_projections(left, out);
            collect_pushed_projections(right, out);
        }
        L::UnionAll { inputs } => {
            for i in inputs {
                collect_pushed_projections(i, out);
            }
        }
        L::Intersect { left, right } | L::Except { left, right } => {
            collect_pushed_projections(left, out);
            collect_pushed_projections(right, out);
        }
        L::ScalarSubquery { subplan } => collect_pushed_projections(subplan, out),
        _ => {}
    }
}

/// Point each `Projection { input: ExchangeNode { stage_id, schema }, exprs }`
/// at the columns the child fragment now produces (`pushed[stage_id]`, in
/// order): the exchange gets the pruned schema and the exprs index into
/// it. The projection is dropped when it forwards that output exactly; it
/// stays when it reorders or repeats columns, which the child's ascending
/// output does not.
fn collapse_exchange_projections(
    plan: LogicalPlan,
    pushed: &HashMap<StageId, Vec<usize>>,
) -> LogicalPlan {
    use LogicalPlan as L;
    match plan {
        L::Projection {
            input,
            exprs,
            schema,
        } => {
            if let L::ExchangeNode {
                stage_id,
                schema: full_schema,
            } = input.as_ref()
            {
                let remapped: Option<Vec<PlanExpr>> = pushed.get(stage_id).and_then(|indices| {
                    exprs
                        .iter()
                        .map(|e| match e {
                            PlanExpr::Column { index, name, span } => {
                                let index = indices.iter().position(|i| i == index)?;
                                Some(PlanExpr::Column {
                                    index,
                                    name: name.clone(),
                                    span: *span,
                                })
                            }
                            _ => None,
                        })
                        .collect()
                });
                if let Some(remapped) = remapped {
                    let indices = &pushed[stage_id];
                    let exchange = L::ExchangeNode {
                        stage_id: *stage_id,
                        schema: indices.iter().map(|&i| full_schema[i].clone()).collect(),
                    };
                    let forwards_as_is = remapped.len() == indices.len()
                        && remapped.iter().enumerate().all(
                            |(pos, e)| matches!(e, PlanExpr::Column { index, .. } if *index == pos),
                        );
                    if forwards_as_is {
                        return exchange;
                    }
                    return L::Projection {
                        input: Box::new(exchange),
                        exprs: remapped,
                        schema,
                    };
                }
            }
            L::Projection {
                input: Box::new(collapse_exchange_projections(*input, pushed)),
                exprs,
                schema,
            }
        }
        L::Filter { input, predicate } => L::Filter {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
            predicate,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
            limit,
            offset,
        },
        L::Distinct { input } => L::Distinct {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
        },
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
            analyze,
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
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
            input: Box::new(collapse_exchange_projections(*input, pushed)),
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
            input: Box::new(collapse_exchange_projections(*input, pushed)),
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
            input: Box::new(collapse_exchange_projections(*input, pushed)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::Window { input, functions } => L::Window {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => LogicalPlan::rebuild_project_set(
            Box::new(collapse_exchange_projections(*input, pushed)),
            srfs,
            schema,
        ),
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(collapse_exchange_projections(*input, pushed)),
            id_column,
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } => L::Join {
            left: Box::new(collapse_exchange_projections(*left, pushed)),
            right: Box::new(collapse_exchange_projections(*right, pushed)),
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
            left: Box::new(collapse_exchange_projections(*left, pushed)),
            right: Box::new(collapse_exchange_projections(*right, pushed)),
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
            left: Box::new(collapse_exchange_projections(*left, pushed)),
            right: Box::new(collapse_exchange_projections(*right, pushed)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs
                .into_iter()
                .map(|i| collapse_exchange_projections(i, pushed))
                .collect(),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(collapse_exchange_projections(*left, pushed)),
            right: Box::new(collapse_exchange_projections(*right, pushed)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(collapse_exchange_projections(*left, pushed)),
            right: Box::new(collapse_exchange_projections(*right, pushed)),
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(collapse_exchange_projections(*subplan, pushed)),
        },
        // Leaf nodes — no recursion needed.
        other => other,
    }
}

/// Wrap `child.root` with a `Projection` that selects only the columns
/// in `needed`. Updates `child.output_partitioning` hash columns to
/// reference new positions.
fn wrap_child_with_projection(child: &mut PlanFragment, needed: &BTreeSet<usize>) {
    let n_out = child.root.schema().len();
    if needed.len() >= n_out {
        return;
    }
    let indices: Vec<usize> = needed.iter().copied().collect();
    let schema = child.root.schema();
    let proj_exprs: Vec<PlanExpr> = indices
        .iter()
        .map(|&i| PlanExpr::Column {
            index: i,
            name: schema[i].name.clone(),
            span: None,
        })
        .collect();
    let projected_schema: Vec<ColumnInfo> = indices.iter().map(|&i| schema[i].clone()).collect();

    let mapping: HashMap<usize, usize> = indices
        .iter()
        .enumerate()
        .map(|(new, &old)| (old, new))
        .collect();

    // Move child.root into the projection's input.
    let original = std::mem::replace(&mut child.root, LogicalPlan::OneRow);
    child.root = LogicalPlan::Projection {
        input: Box::new(original),
        exprs: proj_exprs,
        schema: projected_schema,
    };

    // Re-index output_partitioning hash columns.
    if let PartitioningScheme::Hash { columns, .. } = &mut child.output_partitioning {
        for c in columns.iter_mut() {
            *c = *mapping
                .get(c)
                .expect("hash column must be retained in projection");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::DataType;
    use arneb_planner::FragmentType;

    fn cols(names: &[&str]) -> Vec<ColumnInfo> {
        names
            .iter()
            .map(|n| ColumnInfo {
                name: (*n).to_string(),
                data_type: DataType::Int64,
                nullable: true,
            })
            .collect()
    }

    fn column(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.to_string(),
            span: None,
        }
    }

    /// A child producing `c0..c3`, read by the parent through `exprs`.
    fn tree(exprs: &[usize], child_partitioning: PartitioningScheme) -> PlanFragment {
        let full = cols(&["c0", "c1", "c2", "c3"]);
        let child = PlanFragment {
            id: StageId(1),
            fragment_type: FragmentType::Source,
            root: LogicalPlan::ExchangeNode {
                stage_id: StageId(9),
                schema: full.clone(),
            },
            output_partitioning: child_partitioning,
            source_fragments: vec![],
        };
        let exprs: Vec<PlanExpr> = exprs.iter().map(|&i| column(i, &full[i].name)).collect();
        let schema = exprs
            .iter()
            .map(|e| match e {
                PlanExpr::Column { index, .. } => full[*index].clone(),
                _ => unreachable!(),
            })
            .collect();
        PlanFragment {
            id: StageId(2),
            fragment_type: FragmentType::Fixed,
            root: LogicalPlan::Projection {
                input: Box::new(LogicalPlan::ExchangeNode {
                    stage_id: StageId(1),
                    schema: full,
                }),
                exprs,
                schema,
            },
            output_partitioning: PartitioningScheme::Single,
            source_fragments: vec![child],
        }
    }

    /// The column names the parent's root returns, read through the
    /// child's actual output (not the schema the parent's exchange claims).
    fn root_output(root: &PlanFragment) -> Vec<String> {
        fn names_of(plan: &LogicalPlan, child: &[ColumnInfo]) -> Vec<String> {
            let names = |s: &[ColumnInfo]| s.iter().map(|c| c.name.clone()).collect::<Vec<_>>();
            match plan {
                LogicalPlan::ExchangeNode { schema, .. } => {
                    assert_eq!(names(schema), names(child), "exchange schema");
                    names(child)
                }
                LogicalPlan::Projection { input, exprs, .. } => {
                    let input = names_of(input, child);
                    exprs
                        .iter()
                        .map(|e| match e {
                            PlanExpr::Column { index, .. } => input[*index].clone(),
                            other => panic!("unexpected expr: {other:?}"),
                        })
                        .collect()
                }
                other => panic!("unexpected plan: {other:?}"),
            }
        }
        names_of(&root.root, &root.source_fragments[0].root.schema())
    }

    fn pruned(exprs: &[usize], child_partitioning: PartitioningScheme) -> PlanFragment {
        let mut root = tree(exprs, child_partitioning);
        prune_fragment_tree(&mut root);
        root
    }

    #[test]
    fn a_reordering_projection_over_an_exchange_keeps_its_order() {
        // #225: every column, reordered (the two sides of a self-join).
        let root = pruned(&[2, 3, 0, 1], PartitioningScheme::Single);
        assert_eq!(root_output(&root), ["c2", "c3", "c0", "c1"]);
        // Some columns, reordered.
        let root = pruned(&[3, 1], PartitioningScheme::Single);
        assert_eq!(root.source_fragments[0].root.schema(), cols(&["c1", "c3"]));
        assert_eq!(root_output(&root), ["c3", "c1"]);
    }

    #[test]
    fn a_repeated_column_over_an_exchange_is_kept() {
        let root = pruned(&[2, 2], PartitioningScheme::Single);
        assert_eq!(root_output(&root), ["c2", "c2"]);
    }

    #[test]
    fn a_projection_forwarding_the_childs_output_is_dropped() {
        let root = pruned(&[0, 1, 2, 3], PartitioningScheme::Single);
        assert!(matches!(root.root, LogicalPlan::ExchangeNode { .. }));
        assert_eq!(root_output(&root), ["c0", "c1", "c2", "c3"]);
        let root = pruned(&[0, 2], PartitioningScheme::Single);
        assert_eq!(root.source_fragments[0].root.schema(), cols(&["c0", "c2"]));
        assert_eq!(root_output(&root), ["c0", "c2"]);
    }

    #[test]
    fn a_hash_column_the_parent_does_not_read_stays_out_of_its_output() {
        let hash = PartitioningScheme::Hash {
            columns: vec![3],
            partition_count: 2,
        };
        let root = pruned(&[0], hash);
        assert_eq!(root_output(&root), ["c0"]);
        assert!(matches!(
            root.source_fragments[0].output_partitioning,
            PartitioningScheme::Hash { ref columns, .. } if columns == &[1]
        ));
    }

    // -----------------------------------------------------------------
    // Exchanges under a UNION ALL.
    //
    // The parent reads a UNION ALL by position, so every branch must
    // keep the same columns. A branch that is an exchange should have
    // its child fragment send only those columns, as an exchange under
    // a join does.
    // -----------------------------------------------------------------

    /// A leaf fragment producing `c0..c3`.
    fn leaf(id: u32) -> PlanFragment {
        PlanFragment {
            id: StageId(id),
            fragment_type: FragmentType::Source,
            root: LogicalPlan::ExchangeNode {
                stage_id: StageId(id + 100),
                schema: cols(&["c0", "c1", "c2", "c3"]),
            },
            output_partitioning: PartitioningScheme::Single,
            source_fragments: vec![],
        }
    }

    fn exchange(id: u32) -> LogicalPlan {
        LogicalPlan::ExchangeNode {
            stage_id: StageId(id),
            schema: cols(&["c0", "c1", "c2", "c3"]),
        }
    }

    /// A parent whose root is `root`, reading the leaf fragments `ids`.
    fn pruned_parent(root: LogicalPlan, ids: &[u32]) -> PlanFragment {
        let mut parent = PlanFragment {
            id: StageId(50),
            fragment_type: FragmentType::Fixed,
            root,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: ids.iter().map(|&id| leaf(id)).collect(),
        };
        prune_fragment_tree(&mut parent);
        parent
    }

    fn child_columns(parent: &PlanFragment, id: u32) -> Vec<String> {
        let child = parent
            .source_fragments
            .iter()
            .find(|f| f.id == StageId(id))
            .expect("child fragment");
        child.root.schema().iter().map(|c| c.name.clone()).collect()
    }

    /// Checks that every exchange in `plan` claims exactly what its child
    /// fragment now produces, and that the inputs of every UNION ALL have
    /// the same column names in the same order.
    fn check_exchanges_and_unions(plan: &LogicalPlan, parent: &PlanFragment) {
        match plan {
            LogicalPlan::ExchangeNode { stage_id, schema } => {
                let names: Vec<String> = schema.iter().map(|c| c.name.clone()).collect();
                assert_eq!(names, child_columns(parent, stage_id.0), "exchange schema");
            }
            LogicalPlan::UnionAll { inputs } => {
                let names = |p: &LogicalPlan| {
                    p.schema()
                        .iter()
                        .map(|c| c.name.clone())
                        .collect::<Vec<_>>()
                };
                for input in inputs {
                    assert_eq!(names(input), names(&inputs[0]), "union inputs differ");
                    check_exchanges_and_unions(input, parent);
                }
            }
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Distinct { input } => check_exchanges_and_unions(input, parent),
            other => panic!("unexpected plan: {other:?}"),
        }
    }

    fn names_of(plan: &LogicalPlan) -> Vec<String> {
        plan.schema().iter().map(|c| c.name.clone()).collect()
    }

    #[test]
    fn exchanges_under_a_union_all_send_only_the_columns_read() {
        // Nested, as `a UNION ALL b UNION ALL c` plans.
        let union = LogicalPlan::UnionAll {
            inputs: vec![
                LogicalPlan::UnionAll {
                    inputs: vec![exchange(1), exchange(2)],
                },
                exchange(3),
            ],
        };
        let root = LogicalPlan::Projection {
            input: Box::new(union),
            exprs: vec![column(2, "c2"), column(0, "c0")],
            schema: cols(&["c2", "c0"]),
        };
        let parent = pruned_parent(root, &[1, 2, 3]);
        for id in [1, 2, 3] {
            assert_eq!(child_columns(&parent, id), ["c0", "c2"], "child {id}");
        }
        assert_eq!(names_of(&parent.root), ["c2", "c0"]);
        check_exchanges_and_unions(&parent.root, &parent);
    }

    #[test]
    fn a_union_all_branch_that_needs_every_column_keeps_them() {
        // DISTINCT compares whole rows, so its input cannot lose a
        // column; the other branch can, and the two must still line up.
        let union = LogicalPlan::UnionAll {
            inputs: vec![
                exchange(1),
                LogicalPlan::Distinct {
                    input: Box::new(exchange(2)),
                },
            ],
        };
        let root = LogicalPlan::Projection {
            input: Box::new(union),
            exprs: vec![column(3, "c3")],
            schema: cols(&["c3"]),
        };
        let parent = pruned_parent(root, &[1, 2]);
        assert_eq!(child_columns(&parent, 1), ["c3"]);
        assert_eq!(child_columns(&parent, 2), ["c0", "c1", "c2", "c3"]);
        assert_eq!(names_of(&parent.root), ["c3"]);
        check_exchanges_and_unions(&parent.root, &parent);
    }

    #[test]
    fn computed_branches_under_a_distinct_ask_for_only_the_columns_they_read() {
        // UNION (distinct) of two computed branches, as in TPC-DS q75:
        // DISTINCT needs every column of the union, but each branch reads
        // only part of what its child produces.
        let greater = |left: usize, right: usize| PlanExpr::BinaryOp {
            left: Box::new(column(left, &format!("c{left}"))),
            op: arneb_sql_parser::ast::BinaryOp::Gt,
            right: Box::new(column(right, &format!("c{right}"))),
            span: None,
        };
        let branch = |id: u32, left: usize, right: usize| LogicalPlan::Projection {
            input: Box::new(exchange(id)),
            exprs: vec![greater(left, right), column(2, "c2")],
            schema: cols(&["x", "c2"]),
        };
        let root = LogicalPlan::Distinct {
            input: Box::new(LogicalPlan::UnionAll {
                inputs: vec![
                    branch(1, 1, 3),
                    LogicalPlan::Distinct {
                        input: Box::new(LogicalPlan::UnionAll {
                            inputs: vec![branch(2, 0, 1)],
                        }),
                    },
                ],
            }),
        };
        let parent = pruned_parent(root, &[1, 2]);
        assert_eq!(child_columns(&parent, 1), ["c1", "c2", "c3"]);
        assert_eq!(child_columns(&parent, 2), ["c0", "c1", "c2"]);
        assert_eq!(names_of(&parent.root), ["x", "c2"]);
        check_exchanges_and_unions(&parent.root, &parent);
    }

    #[test]
    fn exchanges_under_a_join_of_any_type_send_only_the_columns_read() {
        // `SELECT a.c1, b.c2 FROM a <type> JOIN b ON a.c0 = b.c0`.
        for join_type in [
            arneb_sql_parser::ast::JoinType::Inner,
            arneb_sql_parser::ast::JoinType::Left,
            arneb_sql_parser::ast::JoinType::Right,
            arneb_sql_parser::ast::JoinType::Full,
        ] {
            let root = LogicalPlan::Projection {
                input: Box::new(LogicalPlan::Join {
                    left: Box::new(exchange(1)),
                    right: Box::new(exchange(2)),
                    join_type,
                    condition: arneb_planner::JoinCondition::On(PlanExpr::BinaryOp {
                        left: Box::new(column(0, "c0")),
                        op: arneb_sql_parser::ast::BinaryOp::Eq,
                        right: Box::new(column(4, "c0")),
                        span: None,
                    }),
                    dynamic_filter_ids: vec![],
                }),
                exprs: vec![column(1, "c1"), column(6, "c2")],
                schema: cols(&["c1", "c2"]),
            };
            let parent = pruned_parent(root, &[1, 2]);
            assert_eq!(child_columns(&parent, 1), ["c0", "c1"], "{join_type:?}");
            assert_eq!(child_columns(&parent, 2), ["c0", "c2"], "{join_type:?}");
            assert_eq!(names_of(&parent.root), ["c1", "c2"], "{join_type:?}");
        }
    }

    #[test]
    fn an_aggregate_under_a_window_asks_its_child_for_only_what_it_reads() {
        // TPC-DS q44's shape: the window's fragment aggregates what a scan
        // fragment sends, and reads one of its four columns.
        let root = LogicalPlan::Window {
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(exchange(1)),
                group_by: vec![column(1, "c1")],
                aggr_exprs: vec![],
                schema: cols(&["c1"]),
            }),
            functions: vec![arneb_planner::WindowFunctionDef {
                name: "ROW_NUMBER".into(),
                args: vec![],
                partition_by: vec![column(0, "c1")],
                order_by: vec![],
                frame: arneb_sql_parser::ast::WindowFrame::Range,
                ignore_nulls: false,
                distinct: false,
                arg_order: vec![],
                output_name: "rn".into(),
            }],
        };
        let parent = pruned_parent(root, &[1]);
        assert_eq!(child_columns(&parent, 1), ["c1"]);
        let output: Vec<String> = parent
            .root
            .schema()
            .iter()
            .map(|c| c.name.clone())
            .collect();
        assert_eq!(output, ["c1", "rn"]);
    }

    #[test]
    fn a_union_all_read_for_its_row_count_keeps_one_column_per_branch() {
        // `SELECT 1 FROM (a UNION ALL b)`: no column is read, but each
        // branch must still send one so its batches carry a row count.
        let union = LogicalPlan::UnionAll {
            inputs: vec![exchange(1), exchange(2)],
        };
        let root = LogicalPlan::Projection {
            input: Box::new(union),
            exprs: vec![PlanExpr::Literal {
                value: arneb_common::types::ScalarValue::Int64(1),
                span: None,
            }],
            schema: cols(&["one"]),
        };
        let parent = pruned_parent(root, &[1, 2]);
        assert_eq!(child_columns(&parent, 1).len(), 1);
        assert_eq!(child_columns(&parent, 2).len(), 1);
        assert_eq!(names_of(&parent.root), ["one"]);
        check_exchanges_and_unions(&parent.root, &parent);
    }

    // -----------------------------------------------------------------
    // A plan that reads no column of its input (#258).
    //
    // Measured at TPC-H SF1 with a coordinator and one worker:
    // `SELECT count(*) FROM lineitem a JOIN lineitem b ON a.l_suppkey =
    // b.l_suppkey` read every lineitem column on both sides (186 bytes a
    // row, where a single-node run reads 16), and shipped both sides'
    // 32 columns out of the join (345 bytes a row) for the count. With
    // about 600 matches a row that is about 212 MB a probe batch, and the
    // worker grew past its memory limit. `count(*) FROM lineitem` alone
    // read every column too.
    // -----------------------------------------------------------------

    mod no_column_read {
        use std::collections::HashMap;
        use std::sync::Arc;

        use arneb_catalog::{
            CatalogManager, ColumnStatistics, MemoryCatalog, MemorySchema, TableProvider,
            TableStatistics,
        };
        use arneb_common::types::{ColumnInfo, DataType};
        use arneb_planner::{
            LogicalOptimizer, LogicalPlan, PlanExpr, PlanFragment, PlanFragmenter, QueryPlanner,
        };

        use super::super::prune_fragment_tree;

        const LINEITEM: &[(&str, DataType)] = &[
            ("l_orderkey", DataType::Int64),
            ("l_partkey", DataType::Int64),
            ("l_suppkey", DataType::Int64),
            ("l_linenumber", DataType::Int32),
            ("l_quantity", DataType::Float64),
            ("l_extendedprice", DataType::Float64),
            ("l_discount", DataType::Float64),
            ("l_tax", DataType::Float64),
            ("l_returnflag", DataType::Utf8),
            ("l_linestatus", DataType::Utf8),
            ("l_shipdate", DataType::Date32),
            ("l_commitdate", DataType::Date32),
            ("l_receiptdate", DataType::Date32),
            ("l_shipinstruct", DataType::Utf8),
            ("l_shipmode", DataType::Utf8),
            ("l_comment", DataType::Utf8),
        ];

        #[derive(Debug)]
        struct StatsTable {
            schema: Vec<ColumnInfo>,
            stats: TableStatistics,
        }

        impl TableProvider for StatsTable {
            fn schema(&self) -> Vec<ColumnInfo> {
                self.schema.clone()
            }
            fn statistics(&self) -> Option<TableStatistics> {
                Some(self.stats.clone())
            }
            fn canonical_name(&self) -> Option<(String, String)> {
                None
            }
        }

        /// `lineitem` with the SF1 row count and key distinct counts, so
        /// a self-join on `l_suppkey` is hash-partitioned.
        fn catalog() -> CatalogManager {
            let manager = CatalogManager::new("default", "public");
            let catalog = Arc::new(MemoryCatalog::new());
            let schema = Arc::new(MemorySchema::new());
            let columns = [
                ("l_orderkey", 1_500_000u64),
                ("l_partkey", 200_000),
                ("l_suppkey", 10_000),
            ]
            .into_iter()
            .map(|(name, ndv)| {
                (
                    name.to_string(),
                    ColumnStatistics {
                        ndv: Some(ndv),
                        null_fraction: Some(0.0),
                        min_value: None,
                        max_value: None,
                    },
                )
            })
            .collect::<HashMap<_, _>>();
            schema.register_table(
                "lineitem",
                Arc::new(StatsTable {
                    schema: LINEITEM
                        .iter()
                        .map(|(name, data_type)| ColumnInfo {
                            name: (*name).to_string(),
                            data_type: data_type.clone(),
                            nullable: false,
                        })
                        .collect(),
                    stats: TableStatistics {
                        row_count: Some(6_001_215),
                        size_bytes: Some(255_970_446),
                        columns,
                    },
                }),
            );
            catalog.register_schema("public", schema);
            manager.register_catalog("default", catalog);
            manager
        }

        /// The fragment tree the coordinator runs for `sql` on one worker:
        /// planned, optimized, fragmented and pruned as `coordinator.rs`
        /// does.
        async fn pruned_fragments(sql: &str) -> PlanFragment {
            pruned_fragments_on(sql, 1).await
        }

        async fn pruned_fragments_on(sql: &str, workers: usize) -> PlanFragment {
            let catalog = catalog();
            let stmt = arneb_sql_parser::parse(sql).expect("parse");
            let (plan, ctx) = QueryPlanner::new(&catalog)
                .plan_statement_with_context(&stmt)
                .await
                .expect("plan");
            let plan = LogicalOptimizer::default_rules()
                .optimize(plan)
                .expect("optimize");
            let mut root = PlanFragmenter::new()
                .with_broadcast_threshold(Some(100 * 1024 * 1024))
                .with_stats(Some(ctx.catalog_stats.clone()))
                .with_worker_count(workers)
                .fragment(plan);
            prune_fragment_tree(&mut root);
            root
        }

        fn fragments(root: &PlanFragment) -> Vec<&PlanFragment> {
            let mut out = vec![root];
            for child in &root.source_fragments {
                out.extend(fragments(child));
            }
            out
        }

        /// The inputs of `plan`, for the walks below.
        fn children(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
            use LogicalPlan as L;
            match plan {
                L::Projection { input, .. }
                | L::Filter { input, .. }
                | L::Aggregate { input, .. }
                | L::RollupAggregate { input, .. }
                | L::Sort { input, .. }
                | L::Limit { input, .. }
                | L::Explain { input, .. }
                | L::PartialAggregate { input, .. }
                | L::FinalAggregate { input, .. }
                | L::Distinct { input }
                | L::Window { input, .. }
                | L::ProjectSet { input, .. }
                | L::AssignUniqueId { input, .. } => vec![input],
                L::Join { left, right, .. }
                | L::SemiJoin { left, right, .. }
                | L::AntiJoin { left, right, .. }
                | L::Intersect { left, right }
                | L::Except { left, right } => vec![left, right],
                L::UnionAll { inputs } => inputs.iter().collect(),
                L::ScalarSubquery { subplan } => vec![subplan],
                _ => vec![],
            }
        }

        /// Column names of every exchange in `plan`.
        fn exchanges(plan: &LogicalPlan, out: &mut Vec<Vec<String>>) {
            if let LogicalPlan::ExchangeNode { schema, .. } = plan {
                out.push(schema.iter().map(|c| c.name.clone()).collect());
            }
            for child in children(plan) {
                exchanges(child, out);
            }
        }

        /// The columns `plan` reads from each table scan: those a
        /// projection right above the scan keeps, or all of the scan's.
        fn columns_read(plan: &LogicalPlan, out: &mut Vec<Vec<String>>) {
            if let LogicalPlan::Projection { input, exprs, .. } = plan {
                if let LogicalPlan::TableScan { .. } = input.as_ref() {
                    let scan = input.schema();
                    if let Some(read) = exprs
                        .iter()
                        .map(|e| match e {
                            PlanExpr::Column { index, .. } => Some(scan[*index].name.clone()),
                            _ => None,
                        })
                        .collect::<Option<Vec<_>>>()
                    {
                        out.push(read);
                        return;
                    }
                }
            }
            if let LogicalPlan::TableScan { .. } = plan {
                out.push(plan.schema().iter().map(|c| c.name.clone()).collect());
                return;
            }
            for child in children(plan) {
                columns_read(child, out);
            }
        }

        fn all_exchanges(root: &PlanFragment) -> Vec<Vec<String>> {
            let mut out = Vec::new();
            for fragment in fragments(root) {
                exchanges(&fragment.root, &mut out);
            }
            out
        }

        fn all_columns_read(root: &PlanFragment) -> Vec<Vec<String>> {
            let mut out = Vec::new();
            for fragment in fragments(root) {
                columns_read(&fragment.root, &mut out);
            }
            out
        }

        #[tokio::test]
        async fn a_count_over_a_partitioned_join_ships_only_the_join_keys() {
            let root = pruned_fragments(
                "SELECT count(*) FROM lineitem a JOIN lineitem b ON a.l_suppkey = b.l_suppkey",
            )
            .await;
            for read in all_columns_read(&root) {
                assert_eq!(read, ["l_suppkey"], "a scan reads more than the join key");
            }
            for schema in all_exchanges(&root) {
                assert!(
                    !schema.is_empty(),
                    "an exchange ships no column, so its batches cannot carry a row count"
                );
                assert!(
                    schema.len() == 1,
                    "an exchange ships {} columns where the count needs at most one: {schema:?}",
                    schema.len()
                );
            }
        }

        #[tokio::test]
        async fn a_count_of_a_table_reads_at_most_one_column() {
            let root = pruned_fragments("SELECT count(*) FROM lineitem").await;
            let read = all_columns_read(&root);
            assert_eq!(read.len(), 1);
            assert_eq!(
                read[0].len(),
                1,
                "count(*) reads {} columns: {:?}",
                read[0].len(),
                read[0]
            );
        }

        #[tokio::test]
        async fn a_count_reads_the_narrowest_column() {
            // l_linenumber is the first of the 4-byte columns; nothing in
            // lineitem is narrower.
            let root = pruned_fragments("SELECT count(*) FROM lineitem").await;
            assert_eq!(all_columns_read(&root), [vec!["l_linenumber"]]);
        }

        #[tokio::test]
        async fn a_count_through_union_all_keeps_the_narrowest_column() {
            let root = pruned_fragments(
                "SELECT count(*) FROM (SELECT l_comment, l_quantity FROM lineitem \
                 UNION ALL SELECT l_shipmode, l_tax FROM lineitem) t",
            )
            .await;
            assert_eq!(
                sorted_reads(&root),
                [vec!["l_quantity"], vec!["l_tax"]],
                "no branch reads its string column"
            );
        }

        #[tokio::test]
        async fn a_window_function_nobody_reads_is_dropped() {
            // The rank is never read: neither it nor its partition and order
            // columns are needed.
            let root = pruned_fragments(
                "SELECT l_suppkey FROM (SELECT l_suppkey, rank() OVER \
                 (PARTITION BY l_partkey ORDER BY l_quantity) AS r FROM lineitem) t",
            )
            .await;
            assert_eq!(sorted_reads(&root), [vec!["l_suppkey"]]);
            // Of two functions, only the one read is kept, with its columns.
            let root = pruned_fragments(
                "SELECT l_suppkey, r FROM (SELECT l_suppkey, \
                 rank() OVER (PARTITION BY l_partkey ORDER BY l_quantity) AS r, \
                 sum(l_tax) OVER (PARTITION BY l_shipmode) AS s FROM lineitem) t",
            )
            .await;
            assert_eq!(
                sorted_reads(&root),
                [vec!["l_partkey", "l_quantity", "l_suppkey"]]
            );
        }

        /// What every scan reads, each sorted, for comparing as a set.
        fn sorted_reads(root: &PlanFragment) -> Vec<Vec<String>> {
            let mut read = all_columns_read(root);
            for columns in &mut read {
                columns.sort();
            }
            read.sort();
            read
        }

        #[tokio::test]
        async fn a_window_over_an_aggregate_reads_only_the_aggregates_columns() {
            // TPC-DS q44's shape: rank() over a grouped subquery.
            let sql = "SELECT l_suppkey, rank() OVER (ORDER BY q DESC) FROM \
                 (SELECT l_suppkey, sum(l_quantity) AS q FROM lineitem GROUP BY l_suppkey) t";
            for workers in [1, 2] {
                let root = pruned_fragments_on(sql, workers).await;
                assert_eq!(
                    sorted_reads(&root),
                    [vec!["l_quantity", "l_suppkey"]],
                    "{workers} workers"
                );
                // No exchange carries a lineitem column the query does not use.
                for schema in all_exchanges(&root) {
                    assert!(!schema.is_empty(), "{workers} workers");
                    for (unused, _) in LINEITEM
                        .iter()
                        .filter(|(name, _)| !["l_suppkey", "l_quantity"].contains(name))
                    {
                        assert!(
                            !schema.iter().any(|column| column == unused),
                            "{workers} workers: {unused} in {schema:?}"
                        );
                    }
                }
            }
        }

        #[tokio::test]
        async fn a_window_keeps_the_columns_only_it_reads() {
            // The outer query reads l_suppkey and the rank; the window still
            // needs its partition and order columns.
            let root = pruned_fragments(
                "SELECT l_suppkey FROM (SELECT l_suppkey, rank() OVER \
                 (PARTITION BY l_partkey ORDER BY l_quantity) AS r FROM lineitem) t WHERE r = 1",
            )
            .await;
            assert_eq!(
                sorted_reads(&root),
                [vec!["l_partkey", "l_quantity", "l_suppkey"]]
            );
        }

        #[tokio::test]
        async fn intersect_and_except_read_only_their_own_columns() {
            for op in ["INTERSECT", "EXCEPT"] {
                let root = pruned_fragments(&format!(
                    "SELECT l_suppkey FROM lineitem {op} SELECT l_partkey FROM lineitem"
                ))
                .await;
                assert_eq!(
                    sorted_reads(&root),
                    [vec!["l_partkey"], vec!["l_suppkey"]],
                    "{op}"
                );
                for schema in all_exchanges(&root) {
                    assert_eq!(schema.len(), 1, "{op}: {schema:?}");
                }
            }
        }

        #[tokio::test]
        async fn a_join_that_reads_a_column_keeps_its_pruning() {
            let root = pruned_fragments(
                "SELECT sum(a.l_quantity) FROM lineitem a JOIN lineitem b ON a.l_suppkey = b.l_suppkey",
            )
            .await;
            let mut read = all_columns_read(&root);
            read.sort();
            assert_eq!(read, [vec!["l_suppkey"], vec!["l_suppkey", "l_quantity"]]);
            for schema in all_exchanges(&root) {
                assert!(!schema.is_empty() && schema.len() <= 2, "{schema:?}");
            }
        }
    }
}
