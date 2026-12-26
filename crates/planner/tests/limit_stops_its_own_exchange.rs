//! Which exchange a plan fragment may stop reading before its end. The producer
//! of any other one fails the query when its reader goes away: rows would be
//! missing without a trace. A `LIMIT` stops the exchange it reads from, wherever
//! it stands in the fragment, and no other.

use arneb_common::identifiers::StageId;
use arneb_common::types::ScalarValue;
use arneb_planner::{JoinCondition, LogicalPlan, PlanExpr};
use arneb_sql_parser::ast::JoinType;

fn exchange(stage: u32) -> LogicalPlan {
    LogicalPlan::ExchangeNode {
        stage_id: StageId(stage),
        schema: vec![],
    }
}

fn truth() -> PlanExpr {
    PlanExpr::Literal {
        value: ScalarValue::Boolean(true),
        span: None,
    }
}

fn limit(n: usize, input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Limit {
        input: Box::new(input),
        limit: Some(n),
        offset: None,
    }
}

fn filter(input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate: truth(),
    }
}

fn project(input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Projection {
        input: Box::new(input),
        exprs: vec![],
        schema: vec![],
    }
}

fn sort(input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Sort {
        input: Box::new(input),
        order_by: vec![],
    }
}

fn aggregate(input: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Aggregate {
        input: Box::new(input),
        group_by: vec![],
        aggr_exprs: vec![],
        schema: vec![],
    }
}

fn join(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Inner,
        condition: JoinCondition::None,
        dynamic_filter_ids: vec![],
    }
}

fn anti_join(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
    LogicalPlan::AntiJoin {
        left: Box::new(left),
        right: Box::new(right),
        left_key: truth(),
        right_key: truth(),
        residual: None,
        probe_side_filter_ids: vec![],
    }
}

fn union_all(inputs: Vec<LogicalPlan>) -> LogicalPlan {
    LogicalPlan::UnionAll { inputs }
}

/// The exchanges 1 to 4 that `plan` may stop early when its own output is read
/// to the end.
fn stoppable(plan: &LogicalPlan) -> Vec<u32> {
    (1..=4)
        .filter(|stage| plan.may_stop_exchange_early(StageId(*stage), false))
        .collect()
}

/// The same when the fragment that reads the output of `plan` may stop early.
fn stoppable_when_stopped(plan: &LogicalPlan) -> Vec<u32> {
    (1..=4)
        .filter(|stage| plan.may_stop_exchange_early(StageId(*stage), true))
        .collect()
}

#[test]
fn a_limit_stops_the_exchange_it_reads_and_no_other() {
    let cases = [
        ("at the root", limit(5, exchange(1)), vec![1]),
        ("no limit", project(exchange(1)), vec![]),
        // The plan of NOT IN: the rows, the subquery, and two probes of it.
        (
            "NOT IN",
            anti_join(
                anti_join(
                    anti_join(exchange(1), exchange(2)),
                    limit(1, filter(project(exchange(3)))),
                ),
                limit(1, exchange(4)),
            ),
            vec![3, 4],
        ),
        (
            "in one input of a join",
            join(limit(5, exchange(1)), exchange(2)),
            vec![1],
        ),
        (
            "below an aggregate",
            project(aggregate(limit(5, filter(exchange(1))))),
            vec![1],
        ),
        (
            "in the branches of a union",
            union_all(vec![
                limit(3, exchange(1)),
                exchange(2),
                limit(4, exchange(3)),
            ]),
            vec![1, 3],
        ),
        ("below a sort", sort(limit(3, exchange(1))), vec![1]),
    ];
    for (name, plan, expected) in cases {
        assert_eq!(stoppable(&plan), expected, "{name}");
    }
}

#[test]
fn what_reads_its_whole_input_first_protects_the_exchange_from_a_limit_above() {
    let cases = [
        ("sort", limit(5, sort(exchange(1))), vec![]),
        (
            "aggregate",
            limit(5, project(aggregate(exchange(1)))),
            vec![],
        ),
        // A join reads its right side first, then returns rows while it reads
        // the left one.
        ("join", limit(5, join(exchange(1), exchange(2))), vec![1]),
        (
            "an anti join",
            limit(5, filter(anti_join(exchange(1), exchange(2)))),
            vec![1],
        ),
        (
            "a sort below a join",
            limit(5, join(sort(exchange(1)), project(exchange(2)))),
            vec![],
        ),
        // ... but not what a second limit below it reads.
        (
            "a limit on both sides of an aggregate",
            limit(5, aggregate(limit(3, exchange(1)))),
            vec![1],
        ),
        (
            "a limit above a join with a limited input",
            limit(5, join(exchange(1), limit(3, exchange(2)))),
            vec![1, 2],
        ),
        // The rows of one branch of a union can be enough for a limit above it.
        // Then the other branches stop where they are, a sort in the middle of
        // its input included.
        (
            "union",
            limit(
                5,
                union_all(vec![exchange(1), sort(exchange(2)), exchange(3)]),
            ),
            vec![1, 2, 3],
        ),
        (
            "an aggregate over a union",
            limit(
                5,
                aggregate(union_all(vec![exchange(1), sort(exchange(2))])),
            ),
            vec![],
        ),
        // ORDER BY ... LIMIT 0 does not read at all.
        ("a sort with LIMIT 0", limit(0, sort(exchange(1))), vec![1]),
    ];
    for (name, plan, expected) in cases {
        assert_eq!(stoppable(&plan), expected, "{name}");
    }
}

#[test]
fn an_offset_alone_reads_to_the_end() {
    let plan = LogicalPlan::Limit {
        input: Box::new(exchange(1)),
        limit: None,
        offset: Some(3),
    };
    assert_eq!(stoppable(&plan), Vec::<u32>::new());
}

/// Two readers of one exchange: the producer cannot tell which one went away.
#[test]
fn an_exchange_read_twice_may_stop_when_one_reader_may() {
    let plan = join(exchange(1), limit(1, exchange(1)));
    assert_eq!(stoppable(&plan), vec![1]);
}

/// A producer whose output the fragment does not read has no reader that may
/// leave early.
#[test]
fn an_exchange_that_is_not_in_the_fragment_must_not_stop() {
    assert_eq!(stoppable(&limit(5, exchange(9))), Vec::<u32>::new());
}

/// A `LIMIT` in one fragment also stops the fragments below the one it reads
/// from: a task whose reader is gone stops reading, too.
#[test]
fn a_fragment_that_is_stopped_stops_what_it_streams() {
    let cases = [
        ("an exchange", project(exchange(1)), vec![1]),
        ("a join", join(exchange(1), exchange(2)), vec![1]),
        (
            "two joins",
            join(join(exchange(1), exchange(2)), exchange(3)),
            vec![1],
        ),
        ("a sort", sort(exchange(1)), vec![]),
        ("an aggregate", project(aggregate(exchange(1))), vec![]),
        (
            "a join above an aggregate",
            join(aggregate(exchange(1)), exchange(2)),
            vec![],
        ),
        (
            "a union",
            union_all(vec![exchange(1), sort(exchange(2))]),
            vec![1, 2],
        ),
        ("a limit", limit(3, exchange(1)), vec![1]),
    ];
    for (name, plan, expected) in cases {
        assert_eq!(stoppable_when_stopped(&plan), expected, "{name}");
    }
}
