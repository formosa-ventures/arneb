//! Resolve single-table scan paths through filters and column projections.

use std::collections::HashMap;

use arneb_common::types::{ColumnInfo, TableReference};

use crate::{simple_column_projection_indices, LogicalPlan, PlanExpr};

/// Base-table metadata and mappings for a scan eligible for pushdown.
pub struct ScanPath<'a> {
    /// Base table.
    pub table: &'a TableReference,
    /// Base-table schema.
    pub schema: &'a [ColumnInfo],
    /// Connector properties.
    pub properties: &'a HashMap<String, String>,
    /// Output columns in base-table indices.
    pub projection: Vec<usize>,
    // Filters and the number of projections above each filter.
    filters: Vec<(&'a PlanExpr, usize)>,
    projections: Vec<Vec<usize>>,
}

impl ScanPath<'_> {
    /// Resolve predicates that reference at least one of the trailing
    /// partition columns. A mixed predicate can still rule out a partition.
    pub fn partition_filters(&self, first: usize) -> Vec<PlanExpr> {
        let mut filters = self.resolve_filters();

        filters.retain(|filter: &PlanExpr| {
            let mut found = false;
            crate::cost::visit_columns(filter, &mut |_: &str, index: usize| {
                found |= index >= first;
            });

            found
        });

        filters
    }

    /// Resolve filters into base-table indices using the same projection path.
    pub fn resolve_filters(&self) -> Vec<PlanExpr> {
        if self.filters.is_empty() {
            return Vec::new();
        }
        // Compose the projection mappings from the base table upwards.
        let mut mappings = Vec::with_capacity(self.projections.len() + 1);
        let mut mapping = HashMap::new();
        mappings.push(mapping.clone());
        for columns in self.projections.iter().rev() {
            let mut composed = mapping.clone();
            for (index, column) in columns.iter().enumerate() {
                composed.insert(index, *mapping.get(column).unwrap_or(column));
            }
            mapping = composed;
            mappings.push(mapping.clone());
        }
        self.filters
            .iter()
            .map(|(predicate, depth)| {
                rewrite_column_indices(predicate, &mappings[self.projections.len() - depth])
            })
            .collect()
    }
}

/// Match a scan through filters and simple projections without dynamic filters.
pub fn resolve_scan_path(input: &LogicalPlan) -> Option<ScanPath<'_>> {
    scan_path(input, false)
}

/// Resolve static filters while leaving the scan's dynamic filters in place.
pub fn pruning_scan_path(input: &LogicalPlan) -> Option<ScanPath<'_>> {
    scan_path(input, true)
}

fn scan_path(mut input: &LogicalPlan, allow_dynamic: bool) -> Option<ScanPath<'_>> {
    let mut projection: Vec<_> = (0..input.schema().len()).collect();
    let mut filters = Vec::new();
    let mut projections = Vec::new();
    loop {
        match input {
            LogicalPlan::Filter {
                input: child,
                predicate,
            } => {
                filters.push((predicate, projections.len()));
                input = child;
            }
            LogicalPlan::Projection {
                input: child,
                exprs,
                ..
            } => {
                let columns = simple_column_projection_indices(exprs)?;
                for index in &mut projection {
                    *index = *columns.get(*index)?;
                }
                projections.push(columns);
                input = child;
            }
            LogicalPlan::TableScan {
                table,
                schema,
                properties,
                dynamic_filters_consumed,
                ..
            } if allow_dynamic || dynamic_filters_consumed.is_empty() => {
                return Some(ScanPath {
                    table,
                    schema,
                    properties,
                    projection,
                    filters,
                    projections,
                });
            }
            _ => return None,
        }
    }
}

/// Remap column indices without changing unmapped columns or subquery scopes.
pub fn rewrite_column_indices(expr: &PlanExpr, mapping: &HashMap<usize, usize>) -> PlanExpr {
    use PlanExpr as E;
    match expr {
        E::Column { index, name, span } => E::Column {
            index: *mapping.get(index).unwrap_or(index),
            name: name.clone(),
            span: *span,
        },
        E::Literal { .. } | E::Wildcard | E::Parameter { .. } => expr.clone(),
        E::BinaryOp {
            left,
            op,
            right,
            span,
        } => E::BinaryOp {
            left: Box::new(rewrite_column_indices(left, mapping)),
            op: *op,
            right: Box::new(rewrite_column_indices(right, mapping)),
            span: *span,
        },
        E::UnaryOp { op, expr, span } => E::UnaryOp {
            op: *op,
            expr: Box::new(rewrite_column_indices(expr, mapping)),
            span: *span,
        },
        E::Function {
            name,
            args,
            distinct,
            order_by,
            span,
        } => E::Function {
            order_by: crate::SortExpr::map_exprs_ref(order_by, &mut |e| {
                rewrite_column_indices(e, mapping)
            }),
            name: name.clone(),
            args: args
                .iter()
                .map(|a| rewrite_column_indices(a, mapping))
                .collect(),
            distinct: *distinct,
            span: *span,
        },
        E::IsNull { expr, span } => E::IsNull {
            expr: Box::new(rewrite_column_indices(expr, mapping)),
            span: *span,
        },
        E::IsNotNull { expr, span } => E::IsNotNull {
            expr: Box::new(rewrite_column_indices(expr, mapping)),
            span: *span,
        },
        E::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => E::Between {
            expr: Box::new(rewrite_column_indices(expr, mapping)),
            negated: *negated,
            low: Box::new(rewrite_column_indices(low, mapping)),
            high: Box::new(rewrite_column_indices(high, mapping)),
            span: *span,
        },
        E::InList {
            expr,
            list,
            negated,
            span,
        } => E::InList {
            expr: Box::new(rewrite_column_indices(expr, mapping)),
            list: list
                .iter()
                .map(|a| rewrite_column_indices(a, mapping))
                .collect(),
            negated: *negated,
            span: *span,
        },
        E::ArrayContains {
            expr,
            array,
            negated,
            span,
        } => crate::map_array_contains_ref(expr, array, *negated, *span, |e| {
            rewrite_column_indices(e, mapping)
        }),
        E::ArrayElement(pair) => {
            crate::map_array_element_ref(pair, |e| rewrite_column_indices(e, mapping))
        }
        E::GetField(pair) => crate::map_get_field_ref(pair, |e| rewrite_column_indices(e, mapping)),
        E::Array {
            elements,
            element_type,
            span,
        } => E::Array {
            elements: elements
                .iter()
                .map(|a| rewrite_column_indices(a, mapping))
                .collect(),
            element_type: element_type.clone(),
            span: *span,
        },
        E::Cast {
            expr,
            data_type,
            span,
        } => E::Cast {
            expr: Box::new(rewrite_column_indices(expr, mapping)),
            data_type: data_type.clone(),
            span: *span,
        },
        E::ScalarSubquery { subplan, span } => E::ScalarSubquery {
            // Subquery columns belong to their own scope.
            subplan: subplan.clone(),
            span: *span,
        },
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            span,
        } => E::CaseExpr {
            operand: operand
                .as_ref()
                .map(|o| Box::new(rewrite_column_indices(o, mapping))),
            when_clauses: when_clauses
                .iter()
                .map(|(w, r)| {
                    (
                        rewrite_column_indices(w, mapping),
                        rewrite_column_indices(r, mapping),
                    )
                })
                .collect(),
            else_result: else_result
                .as_ref()
                .map(|e| Box::new(rewrite_column_indices(e, mapping))),
            span: *span,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::DataType;

    #[test]
    fn rewrite_column_indices_preserves_unmapped_columns_and_subquery_scope() {
        use arneb_sql_parser::ast::BinaryOp;
        let col = |index| PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        };
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Cast {
                expr: Box::new(col(2)),
                data_type: DataType::Int64,
                span: None,
            }),
            op: BinaryOp::Plus,
            right: Box::new(col(9)),
            span: None,
        };
        let mapping = HashMap::from([(2, 0)]);
        let PlanExpr::BinaryOp {
            left, right, op, ..
        } = rewrite_column_indices(&expr, &mapping)
        else {
            panic!("expected binary op")
        };
        assert_eq!(op, BinaryOp::Plus);
        assert!(matches!(right.as_ref(), PlanExpr::Column { index: 9, .. }));
        let PlanExpr::Cast {
            expr, data_type, ..
        } = left.as_ref()
        else {
            panic!("expected cast")
        };
        assert_eq!(*data_type, DataType::Int64);
        assert!(matches!(expr.as_ref(), PlanExpr::Column { index: 0, name, .. } if name == "c2"));
        let subquery = PlanExpr::ScalarSubquery {
            subplan: Box::new(LogicalPlan::Projection {
                input: Box::new(LogicalPlan::OneRow),
                exprs: vec![col(2)],
                schema: vec![],
            }),
            span: None,
        };
        let PlanExpr::ScalarSubquery { subplan, .. } = rewrite_column_indices(&subquery, &mapping)
        else {
            panic!("expected subquery")
        };
        let LogicalPlan::Projection { exprs, .. } = subplan.as_ref() else {
            panic!("expected projection")
        };
        assert!(matches!(&exprs[0], PlanExpr::Column { index: 2, .. }));
    }

    #[test]
    fn scan_path_rejects_computed_projections_and_dynamic_filters() {
        use arneb_common::{dynamic_filter::DynamicFilterId, types::ScalarValue};
        let schema = vec![ColumnInfo {
            name: "c0".into(),
            data_type: DataType::Int32,
            nullable: false,
        }];
        let mut scan = LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: schema.clone(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        let path = resolve_scan_path(&scan).unwrap();
        assert_eq!(path.projection, [0]);
        assert!(path.resolve_filters().is_empty());
        let computed = LogicalPlan::Projection {
            input: Box::new(scan.clone()),
            exprs: vec![PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None,
            }],
            schema,
        };
        assert!(resolve_scan_path(&computed).is_none());
        assert!(pruning_scan_path(&computed).is_none());

        let LogicalPlan::TableScan {
            dynamic_filters_consumed,
            ..
        } = &mut scan
        else {
            unreachable!()
        };
        dynamic_filters_consumed.push(crate::DynamicFilterConsumer {
            id: DynamicFilterId(1),
            column_index: 0,
            column_name: "c0".into(),
            probe_side: false,
        });
        assert!(resolve_scan_path(&scan).is_none());
        assert!(resolve_scan_path(&LogicalPlan::OneRow).is_none());

        let filtered = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: PlanExpr::IsNull {
                expr: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "c0".into(),
                    span: None,
                }),
                span: None,
            },
        };

        let path = pruning_scan_path(&filtered).unwrap();
        assert_eq!(path.partition_filters(0).len(), 1);
        assert!(resolve_scan_path(&filtered).is_none());
    }

    #[test]
    fn scan_path_composes_projections_and_filters() {
        fn column(index: usize) -> PlanExpr {
            PlanExpr::Column {
                index,
                name: format!("c{index}"),
                span: None,
            }
        }
        fn filter(input: LogicalPlan, index: usize) -> LogicalPlan {
            LogicalPlan::Filter {
                input: Box::new(input),
                predicate: column(index),
            }
        }
        fn project(input: LogicalPlan, indices: &[usize]) -> LogicalPlan {
            let schema = input.schema();
            LogicalPlan::Projection {
                input: Box::new(input),
                exprs: indices.iter().copied().map(column).collect(),
                schema: indices.iter().map(|i| schema[*i].clone()).collect(),
            }
        }
        let scan = LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: (0..3)
                .map(|index| ColumnInfo {
                    name: format!("c{index}"),
                    data_type: DataType::Int64,
                    nullable: false,
                })
                .collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        let plan = filter(
            project(filter(project(filter(scan, 0), &[2, 0, 1]), 1), &[2, 0]),
            0,
        );
        let path = resolve_scan_path(&plan).unwrap();
        assert_eq!(path.projection, [1, 2]);
        let indices: Vec<_> = path
            .resolve_filters()
            .into_iter()
            .map(|expr| {
                let PlanExpr::Column { index, .. } = expr else {
                    panic!("expected column")
                };
                index
            })
            .collect();
        assert_eq!(indices, [1, 0, 0]);

        assert!(matches!(
            path.partition_filters(1).as_slice(),
            [PlanExpr::Column { index: 1, .. }]
        ));
        assert!(path.partition_filters(2).is_empty());
    }
}
