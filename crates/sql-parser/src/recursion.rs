//! Which `WITH RECURSIVE` queries read themselves, and whether Arneb can run
//! them. The rules are Trino's: a recursive query is `base UNION [ALL] step`,
//! and `step` reads the query's name once, in its FROM, where each row of
//! the previous step can only add rows.

use std::ops::ControlFlow;

use arneb_common::error::ParseError;
use sqlparser::ast as sp;
use sqlparser::ast::{VisitMut, VisitorMut};

/// Whether `query`, defined as `name` after `WITH RECURSIVE`, reads itself.
/// Fails when it does so in a way that is not supported.
pub(crate) fn reads_itself(name: &str, query: &sp::Query) -> Result<bool, ParseError> {
    if references(query, name) == 0 {
        return Ok(false);
    }
    let refuse = |why: &str| Err(refused(name, why));
    let (base, step) = match query.body.as_ref() {
        sp::SetExpr::SetOperation {
            op: sp::SetOperator::Union,
            left,
            right,
            ..
        } => (left, right),
        _ => return refuse("a query that reads itself must be `base UNION [ALL] step`"),
    };
    if references(base, name) > 0 {
        return refuse("only the last branch of the UNION may read it");
    }
    if query.with.is_some() {
        return refuse("a query that reads itself cannot start with a WITH of its own");
    }
    if query.order_by.is_some() || query.limit_clause.is_some() || query.fetch.is_some() {
        return refuse(
            "a query that reads itself cannot end in ORDER BY, LIMIT or OFFSET (put them in the \
             query that reads it)",
        );
    }
    if references(step, name) > 1 {
        return refuse("it may read itself only once");
    }
    let mut body = step;
    while let sp::SetExpr::Query(query) = body.as_ref() {
        body = &query.body;
    }
    let from = match body.as_ref() {
        sp::SetExpr::Select(select) => &select.from,
        _ => return refuse("it may read itself only in the FROM of its last branch"),
    };
    if from.iter().all(|table| references(table, name) == 0) {
        return refuse("it may read itself only in the FROM of its last branch");
    }
    check_from(from, name)?;
    Ok(true)
}

fn refused(name: &str, why: &str) -> ParseError {
    ParseError::UnsupportedFeature(format!("WITH RECURSIVE: `{name}`: {why}"))
}

/// Refuses a reference to `name` where a row of the previous step could take
/// rows away: on the side of an outer join that is filled with NULLs, or
/// after EXCEPT.
fn check_from(from: &[sp::TableWithJoins], name: &str) -> Result<(), ParseError> {
    use sp::JoinOperator as J;
    for table in from {
        check_factor(&table.relation, name)?;
        let mut left = references(&table.relation, name);
        for join in &table.joins {
            check_factor(&join.relation, name)?;
            let right = references(&join.relation, name);
            let (left_filled, right_filled) = match join.join_operator {
                J::Left(_) | J::LeftOuter(_) => (false, true),
                J::Right(_) | J::RightOuter(_) => (true, false),
                J::FullOuter(_) => (true, true),
                _ => (false, false),
            };
            if (left_filled && left > 0) || (right_filled && right > 0) {
                return Err(refused(
                    name,
                    "it may not read itself on the side of an outer join that is filled with NULLs",
                ));
            }
            left += right;
        }
    }
    Ok(())
}

fn check_factor(factor: &sp::TableFactor, name: &str) -> Result<(), ParseError> {
    match factor {
        sp::TableFactor::NestedJoin {
            table_with_joins, ..
        } => check_from(std::slice::from_ref(table_with_joins), name),
        // A derived table that does not read `name` is not walked: it may
        // define a table of that name itself.
        sp::TableFactor::Derived { subquery, .. } if references(subquery, name) > 0 => {
            check_body(&subquery.body, name)
        }
        _ => Ok(()),
    }
}

fn check_body(body: &sp::SetExpr, name: &str) -> Result<(), ParseError> {
    match body {
        sp::SetExpr::Select(select) => check_from(&select.from, name),
        sp::SetExpr::Query(query) => check_body(&query.body, name),
        sp::SetExpr::SetOperation {
            op, left, right, ..
        } => {
            let removes = matches!(op, sp::SetOperator::Except | sp::SetOperator::Minus);
            if removes && references(right, name) > 0 {
                return Err(refused(name, "it may not read itself after EXCEPT"));
            }
            check_body(left, name)?;
            check_body(right, name)
        }
        _ => Ok(()),
    }
}

/// How often `node` reads the table `name`, other than one a WITH inside
/// `node` defines under the same name.
fn references<T: VisitMut + Clone>(node: &T, name: &str) -> usize {
    struct References<'a> {
        name: &'a str,
        found: usize,
        /// For each open query, whether `name` is its own or an outer one's.
        shadowed: Vec<bool>,
    }

    impl VisitorMut for References<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, query: &mut sp::Query) -> ControlFlow<()> {
            self.shadowed
                .push(self.shadowed.last().copied().unwrap_or(false));
            // Taken out, so that each query of the WITH is visited with the
            // names defined before it.
            if let Some(with) = query.with.take() {
                for mut cte in with.cte_tables {
                    let defines = cte.alias.name.value == self.name;
                    if defines && with.recursive {
                        *self.shadowed.last_mut().expect("pushed above") = true;
                    }
                    cte.query.visit(self)?;
                    if defines {
                        *self.shadowed.last_mut().expect("pushed above") = true;
                    }
                }
            }
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &mut sp::Query) -> ControlFlow<()> {
            self.shadowed.pop();
            ControlFlow::Continue(())
        }

        fn pre_visit_relation(&mut self, relation: &mut sp::ObjectName) -> ControlFlow<()> {
            let shadowed = self.shadowed.last().copied().unwrap_or(false);
            if let ([sp::ObjectNamePart::Identifier(table)], false) =
                (relation.0.as_slice(), shadowed)
            {
                self.found += usize::from(table.value == self.name);
            }
            ControlFlow::Continue(())
        }
    }

    let mut references = References {
        name,
        found: 0,
        shadowed: Vec::new(),
    };
    let _ = node.clone().visit(&mut references);
    references.found
}

#[cfg(test)]
mod tests {
    use crate::ast::{QueryBody, SetOperator, Statement};
    use crate::parse;

    /// Whether the first query of the WITH reads itself.
    fn recursive(sql: &str) -> Result<bool, String> {
        match parse(sql).map_err(|e| e.to_string())? {
            Statement::Query { query, .. } => Ok(query.ctes[0].recursive),
            other => panic!("not a query: {other:?}"),
        }
    }

    fn with(query: &str) -> String {
        format!("WITH RECURSIVE t(n) AS ({query}) SELECT n FROM t")
    }

    #[test]
    fn finds_the_queries_that_read_themselves() {
        for (query, expected) in [
            ("SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3", true),
            ("SELECT 1 UNION SELECT n + 1 FROM t WHERE n < 3", true),
            ("SELECT 1 UNION ALL (SELECT n + 1 FROM t AS x)", true),
            (
                "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT n FROM t",
                true,
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM u JOIN t ON u.a = t.n",
                true,
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM t LEFT JOIN u ON a = n",
                true,
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM u RIGHT JOIN t ON a = n",
                true,
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM (SELECT n FROM t EXCEPT SELECT 2) x",
                true,
            ),
            ("SELECT 1", false),
            ("SELECT 1 UNION ALL SELECT n FROM s.t", false),
            // The inner WITH defines another `t`.
            (
                "SELECT 1 UNION ALL SELECT n FROM (WITH t AS (SELECT 7 AS n) SELECT n FROM t) x",
                false,
            ),
            // Before it is defined, `t` is the outer one.
            (
                "SELECT 1 UNION ALL SELECT n FROM (WITH t AS (SELECT n FROM t) SELECT n FROM t) x",
                true,
            ),
        ] {
            assert_eq!(recursive(&with(query)), Ok(expected), "{query}");
        }
        // Without RECURSIVE the name is a table's.
        assert_eq!(
            recursive("WITH t AS (SELECT n FROM t) SELECT n FROM t"),
            Ok(false)
        );
    }

    #[test]
    fn refuses_what_is_not_a_linear_recursion() {
        for (query, why) in [
            ("SELECT n FROM t", "`base UNION [ALL] step`"),
            (
                "SELECT 1 INTERSECT SELECT n FROM t",
                "`base UNION [ALL] step`",
            ),
            ("SELECT n FROM t UNION ALL SELECT 1", "only the last branch"),
            (
                "SELECT 1 UNION ALL SELECT n FROM t UNION ALL SELECT 2",
                "only the last branch",
            ),
            ("SELECT 1 UNION ALL SELECT a.n FROM t a, t b", "only once"),
            (
                "SELECT 1 UNION ALL SELECT 2 WHERE 1 IN (SELECT n FROM t)",
                "only in the FROM",
            ),
            (
                "SELECT 1 UNION ALL (SELECT 2 UNION ALL SELECT n FROM t)",
                "only in the FROM",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM u LEFT JOIN t ON a = n",
                "filled with NULLs",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM t RIGHT JOIN u ON a = n",
                "filled with NULLs",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM (u JOIN t ON true) FULL JOIN v ON true",
                "filled with NULLs",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM (SELECT 2 AS n EXCEPT SELECT n FROM t) x",
                "after EXCEPT",
            ),
            (
                "WITH a AS (SELECT 1) SELECT * FROM a UNION ALL SELECT n FROM t",
                "a WITH of its own",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM t LIMIT 5",
                "ORDER BY, LIMIT",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM t ORDER BY 1",
                "ORDER BY, LIMIT",
            ),
        ] {
            let error = recursive(&with(query)).unwrap_err();
            assert!(error.contains("WITH RECURSIVE: `t`"), "{query}: {error}");
            assert!(error.contains(why), "{query}: {error}");
        }
    }

    #[test]
    fn a_long_union_keeps_the_step_apart() {
        // Past 5000 branches a chain of UNION ALL becomes a balanced tree.
        let base = vec!["SELECT 1"; 5001].join(" UNION ALL ");
        let sql = with(&format!("{base} UNION ALL SELECT n FROM t"));
        let Statement::Query { query, .. } = parse(&sql).unwrap() else {
            panic!("not a query");
        };
        let QueryBody::SetOperation { op, right, .. } = &query.ctes[0].query.body else {
            panic!("not a union");
        };
        assert_eq!(*op, SetOperator::UnionAll);
        assert!(matches!(**right, QueryBody::Select(_)));
    }
}
