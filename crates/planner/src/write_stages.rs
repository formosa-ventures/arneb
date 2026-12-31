//! Which stages of a query write its rows to files, when their tasks can.

use std::collections::HashSet;

use arneb_common::identifiers::StageId;
use arneb_common::types::ColumnInfo;

use crate::fragment::{fuse_over_fragment, PartitioningScheme, PlanFragment};
use crate::plan::LogicalPlan;

/// Lets the tasks of the stages below `root` write the rows the query
/// returns, each its own, and send rows with the columns `files` instead.
/// Returns those stages: the caller has their tasks write. None, and `root`
/// unchanged, when the root does more than pass on rows one by one (a
/// `LIMIT`, a table of literals): then it has to write them.
pub fn write_in_stages(root: &mut PlanFragment, files: &[ColumnInfo]) -> HashSet<StageId> {
    let mut stages = HashSet::new();
    if !passes_rows_on(&root.root, &root.source_fragments, &mut stages) {
        return HashSet::new();
    }
    let plan = std::mem::replace(&mut root.root, LogicalPlan::OneRow);
    root.root = below(plan, &mut root.source_fragments, files);
    stages
}

/// Whether `plan` only projects, filters and puts together the rows of
/// `fragments`; collects those.
fn passes_rows_on(
    plan: &LogicalPlan,
    fragments: &[PlanFragment],
    stages: &mut HashSet<StageId>,
) -> bool {
    match plan {
        LogicalPlan::ExchangeNode { stage_id, .. } => {
            let own = fragments.iter().any(|f| {
                f.id == *stage_id && f.output_partitioning != PartitioningScheme::Broadcast
            });
            own && stages.insert(*stage_id)
        }
        LogicalPlan::Projection { input, .. } | LogicalPlan::Filter { input, .. } => {
            // A union below stays as it is: its branches would each need a
            // copy of what is above.
            !matches!(**input, LogicalPlan::UnionAll { .. })
                && passes_rows_on(input, fragments, stages)
        }
        LogicalPlan::UnionAll { inputs } => {
            !inputs.is_empty() && inputs.iter().all(|i| passes_rows_on(i, fragments, stages))
        }
        _ => false,
    }
}

/// Moves what `plan` does into the fragments it reads.
fn below(plan: LogicalPlan, fragments: &mut [PlanFragment], files: &[ColumnInfo]) -> LogicalPlan {
    if let LogicalPlan::UnionAll { inputs } = plan {
        let inputs = inputs.into_iter().map(|i| below(i, fragments, files));
        return LogicalPlan::UnionAll {
            inputs: inputs.collect(),
        };
    }
    let Some(fragment) = source(&plan).and_then(|id| fragments.iter_mut().find(|f| f.id == id))
    else {
        return plan;
    };
    let stage_id = fragment.id;
    fuse_over_fragment(plan, fragment);
    // The files all go to the root, so nothing is left to route rows by.
    match &mut fragment.output_partitioning {
        PartitioningScheme::Hash { columns, .. }
            if fragment.fragment_type == crate::fragment::FragmentType::HashPartitioned =>
        {
            columns.clear();
        }
        scheme @ PartitioningScheme::Hash { .. } => *scheme = PartitioningScheme::RoundRobin,
        _ => {}
    }
    LogicalPlan::ExchangeNode {
        stage_id,
        schema: files.to_vec(),
    }
}

/// The stage a chain of projections and filters reads.
fn source(plan: &LogicalPlan) -> Option<StageId> {
    match plan {
        LogicalPlan::ExchangeNode { stage_id, .. } => Some(*stage_id),
        LogicalPlan::Projection { input, .. } | LogicalPlan::Filter { input, .. } => source(input),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use arneb_common::types::DataType;

    use super::*;
    use crate::fragment::FragmentType;
    use crate::plan::PlanExpr;

    fn column(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type: DataType::Int64,
            nullable: true,
        }
    }

    fn exchange(id: u32) -> LogicalPlan {
        LogicalPlan::ExchangeNode {
            stage_id: StageId(id),
            schema: vec![column("a"), column("b")],
        }
    }

    fn second_of(input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Projection {
            input: Box::new(input),
            exprs: vec![PlanExpr::Column {
                index: 1,
                name: "b".into(),
                span: None,
            }],
            schema: vec![column("b")],
        }
    }

    fn fragment(
        id: u32,
        fragment_type: FragmentType,
        output_partitioning: PartitioningScheme,
    ) -> PlanFragment {
        PlanFragment {
            id: StageId(id),
            fragment_type,
            root: LogicalPlan::EmptyRelation {
                schema: vec![column("a"), column("b")],
            },
            output_partitioning,
            source_fragments: Vec::new(),
        }
    }

    fn root(plan: LogicalPlan) -> PlanFragment {
        let hash = |columns: Vec<usize>| PartitioningScheme::Hash {
            columns,
            partition_count: 4,
        };
        let mut root = fragment(9, FragmentType::Fixed, PartitioningScheme::Single);
        root.root = plan;
        root.source_fragments = vec![
            fragment(1, FragmentType::Source, PartitioningScheme::RoundRobin),
            fragment(2, FragmentType::HashPartitioned, hash(vec![0])),
            fragment(3, FragmentType::Source, hash(vec![0])),
            fragment(4, FragmentType::Source, PartitioningScheme::Broadcast),
        ];
        root
    }

    #[test]
    fn the_stages_do_the_work_of_the_root_and_send_files() {
        let files = [column("file")];
        let mut root = root(LogicalPlan::UnionAll {
            inputs: vec![second_of(exchange(1)), second_of(exchange(2)), exchange(3)],
        });
        let stages = write_in_stages(&mut root, &files);
        assert_eq!(stages, (1..=3).map(StageId).collect());
        assert_eq!(root.root.schema(), files);

        let [one, two, three, four] = &root.source_fragments[..] else {
            panic!()
        };
        assert_eq!(one.root.schema(), [column("b")]);
        assert!(matches!(one.root, LogicalPlan::Projection { .. }));
        assert_eq!(two.root.schema(), [column("b")]);
        // As many tasks as before, each with one output.
        assert_eq!(
            two.output_partitioning,
            PartitioningScheme::Hash {
                columns: vec![],
                partition_count: 4
            }
        );
        assert_eq!(three.output_partitioning, PartitioningScheme::RoundRobin);
        assert_eq!(four.root.schema().len(), 2);
    }

    #[test]
    fn a_root_that_counts_rows_or_has_its_own_writes_them() {
        let limit = LogicalPlan::Limit {
            input: Box::new(exchange(1)),
            limit: Some(5),
            offset: None,
        };
        for plan in [
            limit,
            LogicalPlan::OneRow,
            LogicalPlan::UnionAll {
                inputs: vec![exchange(1), LogicalPlan::OneRow],
            },
            // Read twice, or by others as well.
            LogicalPlan::UnionAll {
                inputs: vec![exchange(1), exchange(1)],
            },
            exchange(4),
            second_of(LogicalPlan::UnionAll {
                inputs: vec![exchange(1)],
            }),
        ] {
            let mut root = root(plan);
            let before = format!("{root:?}");
            assert!(write_in_stages(&mut root, &[column("file")]).is_empty());
            assert_eq!(format!("{root:?}"), before);
        }
    }
}
