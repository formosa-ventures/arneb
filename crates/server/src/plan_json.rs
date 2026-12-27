//! A fragment's plan as the JSON its tasks carry.
//!
//! serde_json refuses to read more than 128 nested brackets, and a plan is
//! deeper than its query: an operator of an expression is two to seven
//! brackets. So plans are read without that limit, on a stack that holds
//! [`MAX_NESTING`] of them.

use arneb_common::stack::with_planning_stack;
use arneb_planner::LogicalPlan;
use serde::de::{DeserializeOwned, Error as _};

/// How many brackets a plan may nest. The planner's own limits stop a query
/// before this; it is here for the stack of the worker, which reads what it
/// is sent.
const MAX_NESTING: usize = 100_000;

/// `plan` as JSON that [`from_json`] reads.
pub(crate) fn to_json(plan: &LogicalPlan) -> serde_json::Result<String> {
    let json = with_planning_stack(|| serde_json::to_string(plan))?;
    check_nesting(&json)?;
    Ok(json)
}

/// Reads a plan, or the JSON value it is, from what [`to_json`] wrote.
pub(crate) fn from_json<T: DeserializeOwned>(json: &str) -> serde_json::Result<T> {
    check_nesting(json)?;
    with_planning_stack(|| {
        let mut reader = serde_json::Deserializer::from_str(json);
        reader.disable_recursion_limit();
        let value = T::deserialize(&mut reader)?;
        reader.end()?;
        Ok(value)
    })
}

fn check_nesting(json: &str) -> serde_json::Result<()> {
    if nesting(json) > MAX_NESTING {
        return Err(serde_json::Error::custom(format!(
            "query is too deeply nested: the limit is {MAX_NESTING} brackets in the JSON of \
             its plan"
        )));
    }
    Ok(())
}

/// How deep the brackets of `json` nest, those in strings aside.
fn nesting(json: &str) -> usize {
    let (mut depth, mut deepest) = (0_usize, 0);
    let (mut in_string, mut escaped) = (false, false);
    for byte in json.bytes() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if in_string => escaped = true,
            b'"' => in_string = !in_string,
            b'{' | b'[' if !in_string => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' if !in_string => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::ScalarValue;
    use arneb_planner::PlanExpr;
    use arneb_sql_parser::ast::BinaryOp;

    /// `SELECT 1 + 1 + ... WHERE '{"[' = '{"['` with `operators` `+`.
    fn plan(operators: usize) -> LogicalPlan {
        let literal = |value| PlanExpr::Literal { value, span: None };
        let binary = |left, op, right| PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        };
        let one = || literal(ScalarValue::Int64(1));
        let brackets = || literal(ScalarValue::Utf8("{\"[\\".to_string()));
        LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::OneRow),
                predicate: binary(brackets(), BinaryOp::Eq, brackets()),
            }),
            exprs: vec![(0..operators).fold(one(), |sum, _| binary(sum, BinaryOp::Plus, one()))],
            schema: Vec::new(),
        }
    }

    #[test]
    fn a_plan_far_past_the_limit_of_serde_json_reads_back() {
        for operators in [0, 100, 5000] {
            let plan = plan(operators);
            let json = to_json(&plan).unwrap();
            let read: LogicalPlan = from_json(&json).unwrap();
            assert_eq!(read.to_string(), plan.to_string());
            let value: serde_json::Value = from_json(&json).unwrap();
            with_planning_stack(|| drop(value));
        }
    }

    #[test]
    fn brackets_in_strings_do_not_nest() {
        assert_eq!(nesting(r#"{"a[": [1, {"b": "\"[[["}], "c": [2]}"#), 3);
        assert_eq!(nesting(r#""\\" [ ]"#), 1);
    }

    #[test]
    fn json_past_the_limit_is_an_error() {
        let nested = |levels| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
        let value = from_json::<serde_json::Value>(&nested(MAX_NESTING)).unwrap();
        with_planning_stack(|| drop(value));
        for levels in [MAX_NESTING + 1, 10_000_000] {
            let error = from_json::<serde_json::Value>(&nested(levels)).unwrap_err();
            assert!(
                error.to_string().contains("too deeply nested"),
                "{levels}: {error}"
            );
        }
        // Not closed, or followed by something else.
        from_json::<serde_json::Value>(&"[".repeat(1000)).unwrap_err();
        from_json::<serde_json::Value>("[] []").unwrap_err();
    }
}
