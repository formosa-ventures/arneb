//! Equal stages of one query run once (shared-stages).
//!
//! The planner inlines a `WITH` query, so one that is read twice leaves its
//! stages twice in the stage tree, as does a subquery that is written twice.
//! [`SharedStages::find`] tells which stages are equal. One of them runs, its
//! workers keep the output, and the stages that read a copy of it read that
//! output as well, each under tickets of its own.
//!
//! Stages are compared by a key: their type, their output partitioning, and
//! their plan as JSON without what has no meaning for its rows. A stage that
//! is read stands in the key as the class of the stages equal to it, so one
//! pass over the tree from the leaves up finds every equal pair without
//! comparing any two stages.

use std::collections::{HashMap, HashSet};

use arneb_common::identifiers::StageId;
use arneb_common::stack::with_planning_stack;
use arneb_planner::analyzer::is_volatile_function;
use arneb_planner::{PartitioningScheme, PlanFragment};
use serde_json::Value;

use crate::coordinator::{
    data_parallel_scan_enabled, fragment_task_counts, hash_output_bucket_count,
    output_partition_count,
};

/// Which stages of a query run, and where the readers of the others find the
/// rows.
#[derive(Debug, Default)]
pub(crate) struct SharedStages {
    /// The copies of a stage that runs, with every stage below them.
    not_run: HashSet<StageId>,
    /// For a stage that is read: the one that runs for it, and the first
    /// ticket of its reader.
    reads: HashMap<StageId, (StageId, u32)>,
    /// For a stage that runs and may have copies.
    outputs: HashMap<StageId, SharedOutput>,
}

#[derive(Debug, Default)]
struct SharedOutput {
    copies: Vec<StageId>,
    /// Tickets of all readers so far.
    tickets: u32,
}

impl SharedStages {
    /// The equal stages of the tree under `root`, which itself runs on the
    /// coordinator, when `workers` workers run the others.
    /// Those in `writing` write their rows to files and send descriptions of
    /// them: each has to run, as a table must not list a file twice.
    pub(crate) fn find(root: &PlanFragment, workers: usize, writing: &HashSet<StageId>) -> Self {
        Self::find_with(
            root,
            workers,
            crate::dynamic_filter::distributed_df_enabled(),
            writing,
        )
    }

    fn find_with(
        root: &PlanFragment,
        workers: usize,
        dynamic_filters: bool,
        writing: &HashSet<StageId>,
    ) -> Self {
        with_planning_stack(|| {
            let mut classes = Classes::default();
            let described = classes.describe(root, dynamic_filters);
            classes.classify(described);
            classes
                .shareable
                .retain(|stage, _| !writing.contains(stage));
            let mut shared = Self::default();
            shared.share(root, 1, &classes.shareable, workers, &mut HashMap::new());
            shared
        })
    }

    /// Decide for every stage that `reader`, a stage of `reader_tasks` tasks
    /// that runs, reads. `running` holds the stage that runs for each class.
    /// Stages are visited in the order they are submitted in, so a stage was
    /// submitted before any of its copies is read.
    fn share(
        &mut self,
        reader: &PlanFragment,
        reader_tasks: u32,
        shareable: &HashMap<StageId, usize>,
        workers: usize,
        running: &mut HashMap<usize, StageId>,
    ) {
        for stage in &reader.source_fragments {
            let broadcast = stage.output_partitioning == PartitioningScheme::Broadcast;
            // Several tasks would all read the one partition of a stage that
            // neither hashes nor broadcasts. Without sharing that fails, as a
            // partition has one consumer; it must not repeat the rows.
            let one_consumer_each =
                broadcast || reader_tasks <= 1 || hash_output_bucket_count(stage).is_some();
            let class = shareable.get(&stage.id).filter(|_| one_consumer_each);
            let tickets = if broadcast {
                reader_tasks
            } else {
                output_partition_count(stage) as u32
            };
            if let Some(first) = class.and_then(|class| running.get(class)) {
                let output = self.outputs.entry(*first).or_default();
                self.reads.insert(stage.id, (*first, output.tickets));
                output.copies.push(stage.id);
                output.tickets += tickets;
                self.skip(stage);
                continue;
            }
            if let Some(class) = class {
                running.insert(*class, stage.id);
                let output = SharedOutput {
                    copies: Vec::new(),
                    tickets,
                };
                self.outputs.insert(stage.id, output);
            }
            let (tasks, _) = fragment_task_counts(stage, workers, data_parallel_scan_enabled());
            self.share(stage, tasks, shareable, workers, running);
        }
    }

    fn skip(&mut self, stage: &PlanFragment) {
        self.not_run.insert(stage.id);
        for child in &stage.source_fragments {
            self.skip(child);
        }
    }

    /// Whether some stage runs for another one.
    pub(crate) fn any(&self) -> bool {
        !self.not_run.is_empty()
    }

    /// Whether `stage` runs: no stage equal to it does so in its place, nor
    /// in the place of a stage that reads it.
    pub(crate) fn runs(&self, stage: StageId) -> bool {
        !self.not_run.contains(&stage)
    }

    /// The stage whose output the reader of `stage` reads: `stage` itself,
    /// or the one that runs for it.
    pub(crate) fn source_of(&self, stage: StageId) -> StageId {
        self.reads.get(&stage).map_or(stage, |(first, _)| *first)
    }

    /// The ticket of partition 0 (of consumer 0 for a broadcast output) for
    /// the reader of `stage`.
    pub(crate) fn first_ticket(&self, stage: StageId) -> u32 {
        self.reads.get(&stage).map_or(0, |(_, ticket)| *ticket)
    }

    /// How many stages read the output of `stage`, a stage that runs.
    pub(crate) fn readers(&self, stage: StageId) -> u32 {
        self.outputs
            .get(&stage)
            .map_or(1, |output| 1 + output.copies.len() as u32)
    }

    /// How many tasks read the output of `stage`, a stage that runs, when it
    /// is broadcast. `tasks` of them are of the reader of `stage` itself.
    pub(crate) fn broadcast_consumers(&self, stage: StageId, tasks: u32) -> u32 {
        self.outputs
            .get(&stage)
            .filter(|output| !output.copies.is_empty())
            .map_or(tasks, |output| output.tickets)
    }
}

/// Which stage runs for which others: `3 for 7, 11; 5 for 9`. Empty when all
/// stages run.
impl std::fmt::Display for SharedStages {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shared: Vec<_> = self
            .outputs
            .iter()
            .filter(|(_, output)| !output.copies.is_empty())
            .collect();
        shared.sort_by_key(|(stage, _)| stage.0);
        for (i, (stage, output)) in shared.into_iter().enumerate() {
            let copies: Vec<String> = output.copies.iter().map(|c| c.0.to_string()).collect();
            let separator = if i == 0 { "" } else { "; " };
            write!(f, "{separator}{} for {}", stage.0, copies.join(", "))?;
        }
        Ok(())
    }
}

/// A stage before it is known which stages are equal.
struct Described {
    stage: StageId,
    /// Type, output partitioning and plan, with each stage that is read as
    /// its position in `children`. `None` when the stage must not be shared
    /// or cannot be compared.
    own: Option<String>,
    filters: Filters,
    children: Vec<Described>,
}

/// The dynamic filters named in a stage that have an effect, in the order of
/// their first mark in its plan: the number of a filter is its position. It
/// stands in the key for the id, which differs from copy to copy.
#[derive(Default)]
struct Filters {
    numbers: HashMap<u64, usize>,
    /// Per filter: its id and how many marks it has here.
    marks: Vec<(u64, usize)>,
}

impl Filters {
    fn number(&mut self, id: u64, marks: usize) -> usize {
        let number = *self.numbers.entry(id).or_insert_with(|| {
            self.marks.push((id, 0));
            self.marks.len() - 1
        });
        self.marks[number].1 += marks;
        number
    }
}

/// A stage as the stage that reads it sees it.
struct Classified {
    class: usize,
    /// The filters that also have a mark in a stage that is not below this
    /// one, as (id, number here, marks here and below).
    open: Vec<(u64, usize, usize)>,
}

/// The classes of equal stages.
#[derive(Default)]
struct Classes {
    /// Marks of each dynamic filter in the whole tree.
    marks: HashMap<u64, usize>,
    /// The marks of some stage are not in `marks`.
    uncounted: bool,
    classes: HashMap<String, usize>,
    /// The class of every stage that may be shared.
    shareable: HashMap<StageId, usize>,
}

impl Classes {
    fn describe(&mut self, fragment: &PlanFragment, dynamic_filters: bool) -> Described {
        let children: Vec<_> = fragment
            .source_fragments
            .iter()
            .map(|child| self.describe(child, dynamic_filters))
            .collect();
        let mut key = PlanKey {
            dynamic_filters,
            filters: Filters::default(),
            children: &children,
            comparable: true,
        };
        // `to_value` refuses an integer past 64 bits, which only a decimal
        // literal has. Such a stage just runs.
        let mut plan = serde_json::to_value(&fragment.root).ok();
        if let Some(plan) = &mut plan {
            key.normalize(plan);
            // Sorted already, unless a dependency turns `preserve_order` on:
            // then the properties of a scan come in hash-map order.
            plan.sort_all_objects();
        }
        let PlanKey {
            filters,
            comparable,
            ..
        } = key;
        self.uncounted |= plan.is_none();
        for (id, marks) in &filters.marks {
            *self.marks.entry(*id).or_default() += marks;
        }
        let own = plan.filter(|_| comparable).map(|plan| {
            let kind = &fragment.fragment_type;
            format!("{kind:?} {:?} {plan}", fragment.output_partitioning)
        });
        Described {
            stage: fragment.id,
            own,
            filters,
            children,
        }
    }

    /// `None` when `described`, or a stage below it, must not be shared.
    fn classify(&mut self, described: Described) -> Option<Classified> {
        let Described {
            stage,
            own,
            mut filters,
            children,
        } = described;
        // All of them first: a stage below may be shared in any case.
        let children: Vec<_> = children.into_iter().map(|c| self.classify(c)).collect();
        let mut key = own?;
        for child in children {
            let child = child?;
            let open: Vec<_> = child
                .open
                .iter()
                .map(|(id, there, marks)| (*there, filters.number(*id, *marks)))
                .collect();
            key.push_str(&format!(" {} {open:?}", child.class));
        }
        let next = self.classes.len();
        let class = *self.classes.entry(key).or_insert(next);
        let open: Vec<_> = filters
            .marks
            .into_iter()
            .enumerate()
            .filter(|(_, (id, marks))| self.uncounted || self.marks[id] > *marks)
            .map(|(number, (id, marks))| (id, number, marks))
            .collect();
        // With an open filter, the stage waits for one made elsewhere, maybe
        // by a stage that reads this output, or makes one that a stage
        // elsewhere waits for.
        if open.is_empty() {
            self.shareable.insert(stage, class);
        }
        Some(Classified { class, open })
    }
}

/// Turns the JSON of a stage's plan into its part of the key.
struct PlanKey<'a> {
    /// Whether the query runs distributed dynamic filters.
    dynamic_filters: bool,
    filters: Filters,
    children: &'a [Described],
    /// Whether the key tells the rows of the stage from those of any other.
    comparable: bool,
}

impl PlanKey<'_> {
    /// Takes out of `plan` what has no meaning for its rows (the place of an
    /// expression in the SQL text is not in the JSON), and counts its filter
    /// marks, also when the stage turns out not to be comparable.
    fn normalize(&mut self, plan: &mut Value) {
        match plan {
            Value::Array(items) => items.iter_mut().for_each(|item| self.normalize(item)),
            // An enum value is an object with the name of the variant.
            Value::Object(fields) => {
                for (name, value) in fields {
                    self.variant(name, value);
                }
            }
            _ => {}
        }
    }

    fn variant(&mut self, name: &str, value: &mut Value) {
        match name {
            "TableScan" => {
                remove(value, "alias");
                let marks = value.get_mut("dynamic_filters_consumed");
                if let (false, Some(Value::Array(marks))) = (self.dynamic_filters, marks) {
                    // A scan waits for a probe-side filter in any case.
                    marks.retain(|mark| mark["probe_side"] == Value::Bool(true));
                }
                self.number_filters(value, "dynamic_filters_consumed");
                // The keys of its properties are names of its connector.
                return;
            }
            "Join" | "SemiJoin" | "AntiJoin" => {
                if !self.dynamic_filters {
                    remove(value, "dynamic_filter_ids");
                }
                self.number_filters(value, "dynamic_filter_ids");
                self.number_filters(value, "probe_side_filter_ids");
            }
            "ExchangeNode" => self.exchange(value),
            // Each run gives its own values.
            "Function" => {
                let name = value.get("name").and_then(Value::as_str);
                self.comparable &= name.is_some_and(|name| !is_volatile_function(name));
            }
            // Every NaN and infinity.
            "Float32" | "Float64" => self.comparable &= !value.is_null(),
            _ => {}
        }
        self.normalize(value);
    }

    /// The stage that is read by its position among those read.
    fn exchange(&mut self, exchange: &mut Value) {
        let stage = exchange.get("stage_id").and_then(Value::as_u64);
        let child = self
            .children
            .iter()
            .position(|child| stage == Some(u64::from(child.stage.0)));
        match child {
            Some(child) => exchange["stage_id"] = Value::from(child),
            None => self.comparable = false,
        }
    }

    fn number_filters(&mut self, node: &mut Value, field: &str) {
        let Some(Value::Array(marks)) = node.get_mut(field) else {
            return;
        };
        for mark in marks {
            match mark.get("id").and_then(Value::as_u64) {
                Some(id) => mark["id"] = Value::from(self.filters.number(id, 1)),
                None => self.comparable = false,
            }
        }
    }
}

fn remove(node: &mut Value, field: &str) {
    if let Value::Object(fields) = node {
        fields.remove(field);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference};
    use arneb_common::DynamicFilterId;
    use arneb_planner::{
        DynamicFilterConsumer, DynamicFilterProducer, FragmentType, JoinCondition, LogicalPlan,
        PlanExpr,
    };
    use arneb_sql_parser::ast::{BinaryOp, JoinType};
    use arneb_sql_parser::{Location, Span};

    fn schema() -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "a".into(),
            data_type: DataType::Int64,
            nullable: true,
        }]
    }

    fn scan_waiting(table: &str, filters: &[(u32, bool)]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(table),
            schema: schema(),
            alias: None,
            properties: HashMap::new(),
            dynamic_filters_consumed: filters
                .iter()
                .map(|(id, probe_side)| DynamicFilterConsumer {
                    id: DynamicFilterId(*id),
                    column_index: 0,
                    column_name: "a".into(),
                    probe_side: *probe_side,
                })
                .collect(),
        }
    }

    fn scan(table: &str) -> LogicalPlan {
        scan_waiting(table, &[])
    }

    fn exchange(stage: u32) -> LogicalPlan {
        LogicalPlan::ExchangeNode {
            stage_id: StageId(stage),
            schema: schema(),
        }
    }

    fn literal(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    fn filter(input: LogicalPlan, value: ScalarValue) -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(input),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "a".into(),
                    span: None,
                }),
                op: BinaryOp::Gt,
                right: Box::new(literal(value)),
                span: None,
            },
        }
    }

    fn call(input: LogicalPlan, function: &str) -> LogicalPlan {
        LogicalPlan::Projection {
            input: Box::new(input),
            exprs: vec![PlanExpr::Function {
                name: function.into(),
                args: Vec::new(),
                distinct: false,
                order_by: None,
                span: None,
            }],
            schema: schema(),
        }
    }

    fn join(left: LogicalPlan, right: LogicalPlan, filters: &[u32]) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            condition: JoinCondition::None,
            dynamic_filter_ids: filters.iter().map(|id| producer(*id)).collect(),
        }
    }

    fn producer(id: u32) -> DynamicFilterProducer {
        DynamicFilterProducer {
            id: DynamicFilterId(id),
            build_index: 0,
            probe_index: 0,
            column_name: "a".into(),
        }
    }

    /// A semi join that makes a filter from its left side for its right one.
    fn semi_join(left: LogicalPlan, right: LogicalPlan, filter: u32) -> LogicalPlan {
        let key = || PlanExpr::Column {
            index: 0,
            name: "a".into(),
            span: None,
        };
        LogicalPlan::SemiJoin {
            left: Box::new(left),
            right: Box::new(right),
            left_key: key(),
            right_key: key(),
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: vec![producer(filter)],
        }
    }

    fn stage(id: u32, root: LogicalPlan, children: Vec<PlanFragment>) -> PlanFragment {
        let leaf = children.is_empty();
        PlanFragment {
            id: StageId(id),
            fragment_type: if leaf {
                FragmentType::Source
            } else {
                FragmentType::Fixed
            },
            root,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: children,
        }
    }

    /// A stage that reads all of `children`, in their order.
    fn reading(id: u32, children: Vec<PlanFragment>) -> PlanFragment {
        let inputs = children.iter().map(|c| exchange(c.id.0)).collect();
        stage(id, LogicalPlan::UnionAll { inputs }, children)
    }

    fn find(root: &PlanFragment, dynamic_filters: bool) -> String {
        SharedStages::find_with(root, 2, dynamic_filters, &HashSet::new()).to_string()
    }

    /// What two leaf stages with these plans share, without dynamic filters.
    fn two(a: LogicalPlan, b: LogicalPlan) -> String {
        let root = reading(0, vec![stage(1, a, vec![]), stage(2, b, vec![])]);
        find(&root, false)
    }

    #[test]
    fn copies_that_differ_in_nothing_that_matters_are_equal() {
        let named = |name: &str, filters: &[(u32, bool)], column: u64| {
            let mut plan = scan_waiting("t", filters);
            if let LogicalPlan::TableScan {
                alias, properties, ..
            } = &mut plan
            {
                *alias = Some(name.into());
                // Every map has an order of its own.
                properties.extend((0..40).map(|i| (format!("key {i}"), format!("value {i}"))));
            }
            let mut plan = filter(plan, ScalarValue::Int64(5));
            if let LogicalPlan::Filter {
                predicate: PlanExpr::BinaryOp { span, .. },
                ..
            } = &mut plan
            {
                let at = |column| Location { line: 1, column };
                *span = Some(Span::new(at(column), at(column + 5)));
            }
            plan
        };
        let a = named("x", &[(7, false)], 1);
        let b = named("y", &[(8, false), (9, false)], 40);
        assert_eq!(two(a, b), "1 for 2");
    }

    #[test]
    fn copies_that_differ_in_anything_else_are_not() {
        let int = ScalarValue::Int64;
        let float = ScalarValue::Float64;
        assert_eq!(two(scan("t"), scan("t")), "1 for 2");
        assert_eq!(two(scan("t"), scan("u")), "");
        assert_eq!(two(filter(scan("t"), int(1)), scan("t")), "");
        let filtered = |value| filter(scan("t"), value);
        assert_eq!(two(filtered(int(1)), filtered(int(1))), "1 for 2");
        assert_eq!(two(filtered(int(1)), filtered(int(2))), "");
        assert_eq!(two(filtered(int(1)), filtered(ScalarValue::Int32(1))), "");
        assert_eq!(two(filtered(float(0.5)), filtered(float(0.5))), "1 for 2");
        assert_eq!(two(filtered(float(0.0)), filtered(float(-0.0))), "");
        // As JSON these are the same.
        assert_eq!(
            two(filtered(float(f64::INFINITY)), filtered(float(f64::NAN))),
            ""
        );
        // A decimal that JSON values do not hold is not compared.
        let large = |value| {
            filtered(ScalarValue::Decimal128 {
                value,
                precision: 38,
                scale: 0,
            })
        };
        assert_eq!(two(large(10_i128.pow(30)), large(10_i128.pow(30) + 1)), "");

        let renamed = |name: &str| {
            let mut plan = scan("t");
            if let LogicalPlan::TableScan { schema, .. } = &mut plan {
                schema[0].name = name.into();
            }
            plan
        };
        assert_eq!(two(renamed("a"), renamed("b")), "");
        let property = |value: &str| {
            let mut plan = scan("t");
            if let LogicalPlan::TableScan { properties, .. } = &mut plan {
                properties.insert("split".into(), value.into());
            }
            plan
        };
        assert_eq!(two(property("1"), property("1")), "1 for 2");
        assert_eq!(two(property("1"), property("2")), "");

        let hashed = |id, columns: Vec<usize>, partition_count| PlanFragment {
            output_partitioning: PartitioningScheme::Hash {
                columns,
                partition_count,
            },
            ..stage(id, scan("t"), vec![])
        };
        let shared = |a, b| find(&reading(0, vec![a, b]), false);
        assert_eq!(
            shared(hashed(1, vec![0], 4), hashed(2, vec![0], 4)),
            "1 for 2"
        );
        assert_eq!(shared(hashed(1, vec![0], 4), hashed(2, vec![0], 2)), "");
        assert_eq!(shared(hashed(1, vec![0], 4), hashed(2, vec![1], 4)), "");
        let fixed = PlanFragment {
            fragment_type: FragmentType::Fixed,
            ..stage(2, scan("t"), vec![])
        };
        assert_eq!(shared(stage(1, scan("t"), vec![]), fixed), "");
    }

    /// Equal stages above equal ones run once as well, and a stage that also
    /// has a reader outside of them is counted once for each reader that
    /// runs.
    #[test]
    fn stages_are_shared_in_layers() {
        let layer = |id| reading(id, vec![stage(id + 1, scan("t"), vec![])]);
        let root = reading(
            0,
            vec![
                layer(10),
                layer(20),
                reading(
                    30,
                    vec![stage(31, scan("t"), vec![]), stage(32, scan("u"), vec![])],
                ),
                layer(40),
            ],
        );
        let shared = SharedStages::find_with(&root, 2, false, &HashSet::new());
        assert_eq!(shared.to_string(), "10 for 20, 40; 11 for 31");
        assert!(shared.any());
        let runs = |id| shared.runs(StageId(id));
        assert!([10, 11, 30, 32].into_iter().all(runs));
        assert!(![20, 21, 31, 40, 41].into_iter().any(runs));
        assert_eq!(shared.source_of(StageId(40)), StageId(10));
        assert_eq!(shared.source_of(StageId(31)), StageId(11));
        assert_eq!(shared.source_of(StageId(32)), StageId(32));
        assert_eq!(shared.readers(StageId(10)), 3);
        assert_eq!(shared.readers(StageId(11)), 2);
        assert_eq!(shared.readers(StageId(32)), 1);
    }

    /// Equal stages that write files each run, and share what they read.
    #[test]
    fn stages_that_write_all_run() {
        let layer = |id| reading(id, vec![stage(id + 1, scan("t"), vec![])]);
        let root = reading(0, vec![layer(10), layer(20), layer(30)]);
        let share = |writing: &[u32]| {
            let writing = writing.iter().copied().map(StageId).collect();
            SharedStages::find_with(&root, 2, false, &writing).to_string()
        };
        assert_eq!(share(&[]), "10 for 20, 30");
        assert_eq!(share(&[10, 20, 30]), "11 for 21, 31");
        assert_eq!(share(&[10]), "11 for 21; 20 for 30");
    }

    /// Every reader has tickets of its own: one for each partition, or for
    /// each of its tasks when the output is broadcast.
    #[test]
    fn readers_do_not_share_tickets() {
        let source = |id, partitioning: &PartitioningScheme| PlanFragment {
            output_partitioning: partitioning.clone(),
            ..stage(id, scan("t"), vec![])
        };
        let hash = |partition_count| PartitioningScheme::Hash {
            columns: vec![0],
            partition_count,
        };
        // Stage 10 has three tasks, stages 20 and 0 one.
        let tree = |partitioning: PartitioningScheme| {
            let wide = PlanFragment {
                fragment_type: FragmentType::HashPartitioned,
                output_partitioning: hash(3),
                ..reading(10, vec![source(11, &partitioning)])
            };
            reading(
                0,
                vec![
                    wide,
                    reading(20, vec![source(21, &partitioning)]),
                    source(31, &partitioning),
                ],
            )
        };
        let tickets =
            |shared: &SharedStages| [11, 21, 31].map(|stage| shared.first_ticket(StageId(stage)));

        let shared = SharedStages::find_with(&tree(hash(3)), 2, false, &HashSet::new());
        assert_eq!(shared.to_string(), "11 for 21, 31");
        assert_eq!(tickets(&shared), [0, 3, 6]);

        let shared = SharedStages::find_with(
            &tree(PartitioningScheme::Broadcast),
            2,
            false,
            &HashSet::new(),
        );
        assert_eq!(shared.to_string(), "11 for 21, 31");
        assert_eq!(tickets(&shared), [0, 3, 4]);
        assert_eq!(shared.broadcast_consumers(StageId(11), 3), 5);
        assert_eq!(shared.broadcast_consumers(StageId(10), 1), 1);

        // Three tasks cannot read one partition: that stays an error of its
        // own stage and is not taken for three readers.
        let shared =
            SharedStages::find_with(&tree(PartitioningScheme::Single), 2, false, &HashSet::new());
        assert_eq!(shared.to_string(), "21 for 31");
    }

    #[test]
    fn a_volatile_function_keeps_a_stage_and_its_readers_apart() {
        for function in ["random", "RAND"] {
            let copy = |id| {
                let volatile = stage(
                    id + 1,
                    call(exchange(id + 2), function),
                    vec![stage(id + 2, scan("t"), vec![])],
                );
                reading(id, vec![volatile])
            };
            let root = reading(0, vec![copy(10), copy(20)]);
            assert_eq!(find(&root, false), "12 for 22", "{function}");
        }
        assert_eq!(
            two(call(scan("t"), "now"), call(scan("t"), "now")),
            "1 for 2"
        );
    }

    /// A filter made in a copy goes by its place there. One made outside
    /// keeps the stages that wait for it apart, but not those that make it.
    #[test]
    fn dynamic_filters_count_by_where_they_are_made() {
        // The join in stage `id` makes `filter` for the scan it probes.
        let copy = |id: u32, filter: u32| {
            let children = vec![
                stage(id + 1, scan_waiting("t", &[(filter, false)]), vec![]),
                stage(id + 2, scan("u"), vec![]),
            ];
            let root = join(exchange(id + 1), exchange(id + 2), &[filter]);
            stage(id, root, children)
        };
        let root = reading(0, vec![copy(10, 1), copy(20, 2)]);
        assert_eq!(find(&root, true), "10 for 20");
        assert_eq!(find(&root, false), "10 for 20");

        // Two joins on the coordinator, each with a filter for one copy.
        let probe = |id, filter| stage(id, scan_waiting("t", &[(filter, false)]), vec![]);
        let build = |id| stage(id, scan("u"), vec![]);
        let root = stage(
            0,
            join(
                join(exchange(1), exchange(2), &[1]),
                join(exchange(3), exchange(4), &[2]),
                &[],
            ),
            vec![probe(1, 1), build(2), probe(3, 2), build(4)],
        );
        assert_eq!(find(&root, true), "2 for 4");
        assert_eq!(find(&root, false), "1 for 3; 2 for 4");
    }

    /// Which scan waits for which join is part of a copy.
    #[test]
    fn copies_with_filters_wired_differently_are_not_equal() {
        let copy = |id: u32, base: u32, waits_for: u32| {
            let made = stage(
                id + 1,
                join(scan("t"), scan("u"), &[base, base + 1]),
                vec![],
            );
            let waits = stage(id + 2, scan_waiting("v", &[(waits_for, false)]), vec![]);
            reading(id, vec![made, waits])
        };
        let root = reading(0, vec![copy(10, 1, 1), copy(20, 3, 3)]);
        assert_eq!(find(&root, true), "10 for 20");
        let root = reading(0, vec![copy(10, 1, 1), copy(20, 3, 4)]);
        assert_eq!(find(&root, true), "");
        assert_eq!(find(&root, false), "10 for 20");
    }

    /// The filter that a semi join makes from its probe side is waited for
    /// also when distributed dynamic filters are off. A stage elsewhere may
    /// wait for it, and then the stage that makes it must run.
    #[test]
    fn probe_side_filters_always_count() {
        let makes = |id, filter| stage(id, semi_join(scan("t"), scan("u"), filter), vec![]);
        let waits = |id, filter| stage(id, scan_waiting("u", &[(filter, true)]), vec![]);
        for dynamic_filters in [false, true] {
            // Made and used in each copy.
            let copy = |id, filter| reading(id, vec![makes(id + 1, filter), waits(id + 2, filter)]);
            let root = reading(0, vec![copy(10, 1), copy(20, 2)]);
            assert_eq!(find(&root, dynamic_filters), "10 for 20");

            // Only the second one is used elsewhere.
            let root = reading(0, vec![makes(1, 1), makes(2, 2), waits(3, 2)]);
            assert_eq!(find(&root, dynamic_filters), "");
            // Both are used: each scan waits for its own.
            let root = reading(0, vec![makes(1, 1), makes(2, 2), waits(3, 1), waits(4, 2)]);
            assert_eq!(find(&root, dynamic_filters), "");
        }
    }

    /// The marks of a stage count also when the stage itself is not compared.
    #[test]
    fn a_filter_waited_for_in_a_volatile_stage_counts() {
        let makes = |id, filter| stage(id, semi_join(scan("t"), scan("u"), filter), vec![]);
        let volatile = stage(3, call(scan_waiting("u", &[(2, true)]), "random"), vec![]);
        let root = reading(0, vec![makes(1, 1), makes(2, 2), volatile]);
        assert_eq!(find(&root, false), "");
    }

    /// No pair of stages is compared, and a plan too deep for an ordinary
    /// stack is read as any other.
    #[test]
    fn large_plans_are_searched_quickly() {
        let started = std::time::Instant::now();
        let stages: Vec<_> = (1..5000)
            .map(|id| stage(id, scan(&format!("t{id}")), vec![]))
            .collect();
        assert_eq!(find(&reading(0, stages), true), "");

        let deep = |id| {
            let sum = (0..5000).fold(literal(ScalarValue::Int64(1)), |sum, _| {
                PlanExpr::BinaryOp {
                    left: Box::new(sum),
                    op: BinaryOp::Plus,
                    right: Box::new(literal(ScalarValue::Int64(1))),
                    span: None,
                }
            });
            let plan = LogicalPlan::Projection {
                input: Box::new(scan("t")),
                exprs: vec![sum],
                schema: schema(),
            };
            stage(id, plan, vec![])
        };
        let root = reading(0, vec![deep(1), deep(2)]);
        assert_eq!(find(&root, true), "1 for 2");
        // A debug build needs 0.2 s.
        let took = started.elapsed();
        assert!(took < std::time::Duration::from_secs(10), "{took:?}");
    }
}
