//! Recursive queries: `WITH RECURSIVE t(n) AS (base UNION [ALL] step)`.
//!
//! As in Trino, the recursion is unrolled while planning: the plan is the
//! union of `base`, `step` over `base`, `step` over that, and so on up to the
//! depth limit, so every operator, pushdown and exchange runs it like any
//! other query. One step more is planned and fails the query on its first
//! row: without it, a recursion that is cut short would return part of its
//! rows. The steps are not shared, so the size of the plan grows with the
//! square of the limit.

use std::sync::{Arc, OnceLock};

use arneb_common::error::PlanError;
use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference};
use arneb_sql_parser::ast;

use super::{check_levels, check_set_operation_depth, rename_columns, PlanSize, QueryPlanner};
use crate::analyzer::type_coercion::align_typed_set_op_columns;
use crate::explain::plan_children_mut;
use crate::plan::{LogicalPlan, PlanExpr};

/// How many steps a recursive query may take. Trino's default.
const DEFAULT_MAX_RECURSION_DEPTH: usize = 10;

/// The function that fails the query on the first row it sees.
const RECURSION_LIMIT: &str = "__recursion_limit";

/// Marks the scan that stands for the previous step while `step` is planned.
const PREVIOUS_STEP: &str = "arneb.recursion.previous_step";

/// How many steps a recursive query may take in a session that does not set
/// `max_recursion_depth`: `ARNEB_MAX_RECURSION_DEPTH`, or 10. Read once per
/// process; the effective value is logged on `arneb::config`.
pub fn default_max_recursion_depth() -> usize {
    static DEPTH: OnceLock<usize> = OnceLock::new();
    *DEPTH.get_or_init(|| {
        let raw = std::env::var("ARNEB_MAX_RECURSION_DEPTH").ok();
        let depth = match raw.as_deref().map(parse_max_recursion_depth) {
            Some(Ok(depth)) => depth,
            Some(Err(why)) => {
                tracing::warn!(
                    target: "arneb::config",
                    "ARNEB_MAX_RECURSION_DEPTH: {why}; using the default"
                );
                DEFAULT_MAX_RECURSION_DEPTH
            }
            None => DEFAULT_MAX_RECURSION_DEPTH,
        };
        tracing::info!(
            target: "arneb::config",
            max_recursion_depth = depth,
            "ARNEB_MAX_RECURSION_DEPTH effective value (default 10)"
        );
        depth
    })
}

/// Reads a `max_recursion_depth`: a whole number of at least 1.
pub fn parse_max_recursion_depth(value: &str) -> Result<usize, String> {
    match value.trim().parse() {
        Ok(depth) if depth >= 1 => Ok(depth),
        _ => Err(format!(
            "`{}` is not a whole number of at least 1",
            value.trim()
        )),
    }
}

impl QueryPlanner<'_> {
    /// Plans `cte`, whose query is `base UNION [ALL] step` where `step` reads
    /// `cte` once (checked by the parser).
    pub(super) async fn plan_recursive_cte(
        &self,
        cte: &ast::CTEDefinition,
    ) -> Result<LogicalPlan, PlanError> {
        let ast::QueryBody::SetOperation { op, left, right } = &cte.query.body else {
            return Err(PlanError::InternalError(format!(
                "recursive query `{}` is not a UNION",
                cte.name
            )));
        };
        check_set_operation_depth(&cte.query.body)?;
        let base = self.plan_query_body(left, &[]).await?;
        let base = name_cte_columns(base, cte)?;
        // A later step can be NULL where the base cannot.
        let schema: Vec<ColumnInfo> = base
            .schema()
            .into_iter()
            .map(|column| ColumnInfo {
                nullable: true,
                ..column
            })
            .collect();
        let base = rename_columns(base, schema.clone());

        let previous = LogicalPlan::TableScan {
            table: TableReference::table(&cte.name),
            schema: schema.clone(),
            alias: None,
            properties: [(PREVIOUS_STEP.to_string(), String::new())].into(),
            dynamic_filters_consumed: Vec::new(),
        };
        self.cte_plans
            .lock()
            .unwrap()
            .insert(cte.name.clone(), Arc::new(previous));
        let step = self.plan_query_body(right, &[]).await?;
        let step = self.fit_step(&base, step, &cte.name)?;
        let step = rename_columns(step, schema);

        let depth = self
            .catalog
            .max_recursion_depth()
            .unwrap_or_else(default_max_recursion_depth);
        let mut steps = vec![base];
        for _ in 0..depth {
            steps.push(self.next_step(&step, &steps[steps.len() - 1], &cte.name)?);
        }
        let beyond = self.next_step(&step, &steps[steps.len() - 1], &cte.name)?;
        steps.push(fail_on_any_row(beyond, depth));

        let all = LogicalPlan::UnionAll { inputs: steps };
        Ok(match op {
            ast::SetOperator::Union => LogicalPlan::Distinct {
                input: Box::new(all),
            },
            _ => all,
        })
    }

    /// `step` with the column types of `base`, which are those of the query:
    /// every step reads what the one before it returned.
    fn fit_step(
        &self,
        base: &LogicalPlan,
        step: LogicalPlan,
        name: &str,
    ) -> Result<LogicalPlan, PlanError> {
        let (base_schema, step_schema) = (base.schema(), step.schema());
        if base_schema.len() != step_schema.len() {
            return Err(PlanError::invalid_expression(format!(
                "WITH RECURSIVE: `{name}`: its base returns {} columns and its step {}",
                base_schema.len(),
                step_schema.len()
            )));
        }
        let mut aligned = align_typed_set_op_columns(vec![base.clone(), step])?;
        let (step, fitted) = (aligned.pop(), aligned.pop());
        let types = fitted.map(|plan| plan.schema()).unwrap_or_default();
        for (i, (base, fitted)) in base_schema.iter().zip(&types).enumerate() {
            if base.data_type != fitted.data_type {
                let hint = match base.data_type {
                    DataType::Null => "give it a type in the base",
                    _ => "cast one of them",
                };
                return Err(PlanError::invalid_expression(format!(
                    "WITH RECURSIVE: `{name}`: column {} is {} in the base and {} in the step: \
                     {hint}",
                    i + 1,
                    base.data_type,
                    step_schema[i].data_type
                )));
            }
        }
        step.ok_or_else(|| PlanError::InternalError("a union lost its branch".to_string()))
    }

    /// A copy of `step` that reads `previous`.
    fn next_step(
        &self,
        step: &LogicalPlan,
        previous: &LogicalPlan,
        name: &str,
    ) -> Result<LogicalPlan, PlanError> {
        let (step_size, previous_size) = (PlanSize::of(step), PlanSize::of(previous));
        check_levels(step_size.levels + previous_size.levels)?;
        let mut next = self.copy_plan(step)?;
        let previous = self.copy_plan(previous)?;
        if !replace_previous_step(&mut next, &previous) {
            return Err(PlanError::UnsupportedExpression {
                message: format!("WITH RECURSIVE: `{name}` cannot be read in this place"),
                location: None,
            });
        }
        Ok(next)
    }
}

/// `plan` with the column names `cte` declares.
pub(super) fn name_cte_columns(
    plan: LogicalPlan,
    cte: &ast::CTEDefinition,
) -> Result<LogicalPlan, PlanError> {
    if cte.column_aliases.is_empty() {
        return Ok(plan);
    }
    let schema = plan.schema();
    if cte.column_aliases.len() != schema.len() {
        return Err(PlanError::invalid_expression(format!(
            "CTE `{}` declares {} column aliases but produces {} columns",
            cte.name,
            cte.column_aliases.len(),
            schema.len()
        )));
    }
    let renamed = schema
        .into_iter()
        .zip(&cte.column_aliases)
        .map(|(column, alias)| ColumnInfo {
            name: alias.clone(),
            ..column
        })
        .collect();
    Ok(rename_columns(plan, renamed))
}

/// Puts `previous` where `plan` reads the previous step.
fn replace_previous_step(plan: &mut LogicalPlan, previous: &LogicalPlan) -> bool {
    if let LogicalPlan::TableScan { properties, .. } = plan {
        if properties.contains_key(PREVIOUS_STEP) {
            *plan = previous.clone();
            return true;
        }
    }
    let mut replaced = false;
    for input in plan_children_mut(plan) {
        replaced |= replace_previous_step(input, previous);
    }
    replaced
}

/// `plan`, failing the query when it returns a row. Filters stay above a
/// LIMIT, so none of the query around it can drop that row first, and one
/// row is all that is read.
fn fail_on_any_row(plan: LogicalPlan, depth: usize) -> LogicalPlan {
    let first_row = |plan| LogicalPlan::Limit {
        input: Box::new(plan),
        limit: Some(1),
        offset: None,
    };
    first_row(LogicalPlan::Filter {
        input: Box::new(first_row(plan)),
        predicate: PlanExpr::Function {
            name: RECURSION_LIMIT.to_string(),
            args: vec![PlanExpr::Literal {
                value: ScalarValue::Int64(depth as i64),
                span: None,
            }],
            distinct: false,
            order_by: None,
            span: None,
        },
    })
}
