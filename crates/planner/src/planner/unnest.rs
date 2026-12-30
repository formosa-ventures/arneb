//! `UNNEST(...)` as a FROM item.
//!
//! It is a [`LogicalPlan::ProjectSet`] over the plan to its left, whose
//! columns its arguments may read, or over one row when they read none:
//!
//! - a map is two functions, over `map_keys(m)` and `map_values(m)`;
//! - an array of structs is one column per field, projected above the node;
//! - `WITH ORDINALITY` is one more function, [`SrfKind::Ordinality`];
//! - `LEFT JOIN UNNEST(...) ON TRUE` uses [`SrfKind::UnnestOuter`].

use arneb_common::error::PlanError;
use arneb_common::types::{struct_field_position, ColumnInfo, DataType, ScalarValue};
use arneb_sql_parser::ast;

use super::{plan_expr_type, select_subquery, PlanningContext, QueryPlanner};
use crate::plan::{LogicalPlan, PlanExpr, SrfKind};

/// Whether `factor` is an UNNEST with a column in an argument, which has to
/// be planned over the FROM items to its left.
pub(super) fn reads_columns(factor: &ast::TableFactor) -> bool {
    let ast::TableFactor::Unnest { arrays, .. } = factor else {
        return false;
    };
    let mut found = false;
    for array in arrays {
        select_subquery::for_each_column(array, &mut |_| found = true);
    }
    found
}

/// `CROSS JOIN factor`, which a comma before it stands for.
pub(super) fn cross_join(factor: &ast::TableFactor) -> ast::Join {
    ast::Join {
        relation: factor.clone(),
        join_type: ast::JoinType::Cross,
        condition: ast::JoinCondition::None,
    }
}

fn unsupported(message: &str) -> PlanError {
    PlanError::UnsupportedExpression {
        message: message.to_string(),
        location: None,
    }
}

fn is_true(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Nested { expr, .. } => is_true(expr),
        ast::Expr::Literal { value, .. } => *value == ScalarValue::Boolean(true),
        _ => false,
    }
}

fn column(index: usize, name: &str) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: name.to_string(),
        span: None,
    }
}

fn map_part(function: &str, map: &PlanExpr) -> PlanExpr {
    PlanExpr::Function {
        name: function.to_string(),
        args: vec![map.clone()],
        distinct: false,
        order_by: None,
        span: map.best_span(),
    }
}

impl QueryPlanner<'_> {
    /// Joins an UNNEST that reads columns of `plan` to it.
    pub(super) async fn plan_unnest_join(
        &self,
        plan: LogicalPlan,
        ctx: PlanningContext,
        join: &ast::Join,
    ) -> Result<(LogicalPlan, PlanningContext), PlanError> {
        let kind =
            match (join.join_type, &join.condition) {
                (_, ast::JoinCondition::Using(_)) => return Err(unsupported(
                    "JOIN UNNEST(...) USING is not supported when UNNEST reads a column of the \
                     other side; write the condition with ON",
                )),
                (ast::JoinType::Cross | ast::JoinType::Inner, _) => SrfKind::Unnest,
                (ast::JoinType::Left, ast::JoinCondition::On(on)) if is_true(on) => {
                    SrfKind::UnnestOuter
                }
                (ast::JoinType::Left, _) => return Err(unsupported(
                    "LEFT JOIN UNNEST(...) takes ON TRUE only when UNNEST reads a column of the \
                     other side",
                )),
                (ast::JoinType::Right | ast::JoinType::Full, _) => {
                    return Err(unsupported(
                        "RIGHT and FULL JOIN UNNEST(...) are not supported when UNNEST reads a \
                     column of the other side",
                    ))
                }
            };
        let (plan, ctx) = self.plan_unnest((plan, ctx), &join.relation, kind).await?;
        let plan = match (&join.condition, kind) {
            (ast::JoinCondition::On(on), SrfKind::Unnest) if !is_true(on) => LogicalPlan::Filter {
                input: Box::new(plan),
                predicate: self.plan_expr(on, &ctx).await?,
            },
            _ => plan,
        };
        Ok((plan, ctx))
    }

    /// Plans the UNNEST `factor` over `input`, whose columns come first in the
    /// result. `kind` is [`SrfKind::Unnest`] or [`SrfKind::UnnestOuter`].
    pub(super) async fn plan_unnest(
        &self,
        (input, mut ctx): (LogicalPlan, PlanningContext),
        factor: &ast::TableFactor,
        kind: SrfKind,
    ) -> Result<(LogicalPlan, PlanningContext), PlanError> {
        let ast::TableFactor::Unnest {
            arrays,
            with_ordinality,
            alias,
            column_aliases,
        } = factor
        else {
            unreachable!("called for UNNEST only");
        };
        let input_schema = input.schema();
        let width = input_schema.len();
        let mut srfs: Vec<(SrfKind, PlanExpr)> = Vec::new();
        // The columns of the ProjectSet behind those of the input, and the
        // columns of UNNEST, computed from them.
        let mut set_columns: Vec<ColumnInfo> = Vec::new();
        let mut columns: Vec<(PlanExpr, ColumnInfo)> = Vec::new();
        let mut has_struct = false;
        let mut add = |array: PlanExpr, name: &str, data_type: &DataType| {
            let index = width + set_columns.len();
            let info = ColumnInfo {
                name: name.to_string(),
                data_type: data_type.clone(),
                nullable: true,
            };
            srfs.push((kind, array));
            set_columns.push(info.clone());
            (column(index, name), info)
        };
        for array in arrays {
            let planned = self.plan_expr(array, &ctx).await?;
            match plan_expr_type(&planned, &input_schema) {
                Some(DataType::List(element)) => {
                    let name = match alias {
                        // `UNNEST(a) AS x` names the only column too, as in
                        // PostgreSQL.
                        Some(alias) if arrays.len() == 1 => alias.as_str(),
                        _ => "unnest",
                    };
                    let whole = add(planned, name, &element);
                    let DataType::Struct(fields) = element.as_ref() else {
                        columns.push(whole);
                        continue;
                    };
                    has_struct = true;
                    let names = || fields.iter().map(|(name, _)| name.as_str());
                    for (position, (field, data_type)) in fields.iter().enumerate() {
                        if struct_field_position(names(), field) != Some(position) {
                            return Err(PlanError::invalid_expression(format!(
                                "UNNEST of structs with two fields named \"{field}\""
                            )));
                        }
                        columns.push((
                            PlanExpr::GetField(Box::new((whole.0.clone(), field.clone()))),
                            ColumnInfo {
                                name: field.clone(),
                                data_type: data_type.clone(),
                                nullable: true,
                            },
                        ));
                    }
                }
                Some(DataType::Map(key, value)) => {
                    columns.push(add(map_part("map_keys", &planned), "key", &key));
                    columns.push(add(map_part("map_values", &planned), "value", &value));
                }
                None | Some(DataType::Null) => {
                    return Err(PlanError::invalid_expression(
                        "could not determine the type of the argument of unnest(); cast it to an \
                         array type, e.g. CAST(NULL AS integer[])"
                            .to_string(),
                    ))
                }
                Some(other) => {
                    return Err(PlanError::invalid_expression(format!(
                        "function unnest({other}) does not exist: unnest takes arrays and maps"
                    )))
                }
            }
        }
        if *with_ordinality {
            let null = PlanExpr::Literal {
                value: ScalarValue::Null,
                span: None,
            };
            columns.push(add(null, "ordinality", &DataType::Int64));
            srfs.last_mut().expect("just added").0 = SrfKind::Ordinality;
        }

        let qualifier = alias.as_deref().unwrap_or("unnest");
        if !column_aliases.is_empty() {
            if column_aliases.len() != columns.len() {
                return Err(PlanError::invalid_expression(format!(
                    "Column alias list has {} entries but '{qualifier}' has {} columns available",
                    column_aliases.len(),
                    columns.len()
                )));
            }
            for (index, ((_, info), alias)) in columns.iter_mut().zip(column_aliases).enumerate() {
                info.name = alias.clone();
                if !has_struct {
                    set_columns[index].name = alias.clone();
                }
            }
        }

        let mut set_schema = input_schema.clone();
        set_schema.extend(set_columns);
        let mut plan = LogicalPlan::ProjectSet {
            input: Box::new(input),
            srfs,
            schema: set_schema,
        };
        let unnested: Vec<ColumnInfo> = columns.iter().map(|(_, info)| info.clone()).collect();
        if has_struct {
            let mut schema = input_schema;
            let mut exprs: Vec<PlanExpr> = schema
                .iter()
                .enumerate()
                .map(|(index, info)| column(index, &info.name))
                .collect();
            exprs.extend(columns.into_iter().map(|(expr, _)| expr));
            schema.extend(unnested.iter().cloned());
            plan = LogicalPlan::Projection {
                input: Box::new(plan),
                exprs,
                schema,
            };
        }
        let mut own = PlanningContext::new();
        own.add_table_columns(Some(qualifier.into()), &unnested);
        ctx.append(own);
        Ok((plan, ctx))
    }
}
