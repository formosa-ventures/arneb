//! Filters over columns that hold one value in a whole file.
//!
//! Every row of a file of a partitioned table has the same partition values.
//! A filter those values cannot pass rules out the file, which then need not
//! be opened. The answer must agree with `FilterExec`, so the filter is
//! evaluated by the same code, on one row.

use std::collections::BTreeMap;
use std::sync::Arc;

use arneb_common::types::ScalarValue;
use arneb_planner::analyzer::is_volatile_function;
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::{Array, ArrayRef, BooleanArray, NullArray, RecordBatch, RecordBatchOptions};
use arrow::datatypes::{Field, Schema};

use arneb_common::stack::with_room;
use arneb_common::Domain;

use crate::expression::evaluate;
use crate::operator::extract_scalar;
use crate::scan_context::ScanContext;

/// The table columns whose value is the same for every row of a file.
#[derive(Debug)]
pub struct ConstantColumns {
    /// One row as wide as the table schema up to the last constant column.
    /// The other columns are placeholders and never read.
    row: RecordBatch,
    /// The constant columns by index in the table schema, each with its
    /// value, `None` for one of a type [`ScalarValue`] cannot carry.
    scalars: BTreeMap<usize, Option<ScalarValue>>,
}

impl ConstantColumns {
    /// `values` are one-row arrays, in the table's types, of the columns that
    /// start at index `first` of the table schema. `None` when an array does
    /// not have exactly one row.
    pub fn new(first: usize, values: &[ArrayRef]) -> Option<Self> {
        Self::at((first..).zip(values.iter().cloned()).collect())
    }

    /// Like [`ConstantColumns::new`], for columns anywhere in the table
    /// schema, by index.
    pub fn at(values: BTreeMap<usize, ArrayRef>) -> Option<Self> {
        let placeholder: ArrayRef = Arc::new(NullArray::new(1));
        let width = values.keys().next_back().map_or(0, |last| last + 1);
        let columns: Vec<ArrayRef> = (0..width)
            .map(|i| values.get(&i).unwrap_or(&placeholder).clone())
            .collect();
        let fields: Vec<Field> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(i.to_string(), c.data_type().clone(), true))
            .collect();
        let row = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .ok()?;
        Some(Self {
            row,
            scalars: values
                .iter()
                .map(|(i, v)| (*i, extract_scalar(v, 0).ok()))
                .collect(),
        })
    }

    /// Whether no row with these values can pass the filters and dynamic
    /// filter domains of `ctx`. `false` when that cannot be told: a filter
    /// that also needs other columns, fails, or may give another answer the
    /// next time it runs leaves the decision to the operators above the scan.
    pub fn rule_out(&self, ctx: &ScanContext) -> bool {
        ctx.filters
            .iter()
            .chain(ctx.skip_filters.iter())
            .any(|f| self.never_true(f))
            || ctx
                .dynamic_filter_domains
                .iter()
                .any(|d| self.outside(d.column_index, &d.domain))
    }

    /// Whether `filter` is false or NULL for every row with these values.
    fn never_true(&self, filter: &PlanExpr) -> bool {
        with_room(|| match filter {
            PlanExpr::BinaryOp {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => self.never_true(left) || self.never_true(right),
            PlanExpr::BinaryOp {
                left,
                op: BinaryOp::Or,
                right,
                ..
            } => self.never_true(left) && self.never_true(right),
            PlanExpr::InList {
                expr,
                list,
                negated: false,
                ..
            } => match self.in_keys(expr, list) {
                Some(found) => !found,
                None => self.evaluates_to_not_true(filter),
            },
            _ => self.evaluates_to_not_true(filter),
        })
    }

    fn evaluates_to_not_true(&self, filter: &PlanExpr) -> bool {
        if !self.can_evaluate(filter) {
            return false;
        }
        let Ok(result) = evaluate(filter, &self.row, None) else {
            return false;
        };
        result
            .as_any()
            .downcast_ref::<BooleanArray>()
            .is_some_and(|b| b.len() == 1 && (b.is_null(0) || !b.value(0)))
    }

    /// Whether the constant column `expr` is one of the keys in `list`,
    /// `None` when this cannot tell. A join's dynamic filter can hold a
    /// million keys and is checked for every file: a plain search spares
    /// building a hash set of them each time.
    fn in_keys(&self, expr: &PlanExpr, list: &[PlanExpr]) -> Option<bool> {
        let PlanExpr::Column { index, .. } = expr else {
            return None;
        };
        let value = self.scalar(*index)?;
        let mut found = false;
        for item in list {
            let PlanExpr::Literal { value: key, .. } = item else {
                return None;
            };
            found |= match (value, key) {
                (_, ScalarValue::Null) => false,
                (ScalarValue::Int32(a), ScalarValue::Int32(b)) => a == b,
                (ScalarValue::Int64(a), ScalarValue::Int64(b)) => a == b,
                (ScalarValue::Date32(a), ScalarValue::Date32(b)) => a == b,
                (ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => a == b,
                (a @ ScalarValue::Decimal128 { .. }, b @ ScalarValue::Decimal128 { .. })
                    if a.data_type() == b.data_type() =>
                {
                    a == b
                }
                _ => return None,
            };
            if found {
                break;
            }
        }
        Some(found)
    }

    /// Whether the constant column at `index` has a value that is not in a
    /// join's bloom filter. The other domains also reach the scan as filters.
    /// The types are those the Parquet scan probes the filter with.
    fn outside(&self, index: usize, domain: &Domain) -> bool {
        let Domain::Bloom(bloom) = domain else {
            return false;
        };
        match self.scalar(index) {
            // NULL matches no join key.
            Some(ScalarValue::Null) => true,
            Some(
                value @ (ScalarValue::Int32(_)
                | ScalarValue::Int64(_)
                | ScalarValue::Date32(_)
                | ScalarValue::Decimal128 { .. }
                | ScalarValue::Utf8(_)),
            ) => !bloom.contains(value),
            _ => false,
        }
    }

    fn scalar(&self, index: usize) -> Option<&ScalarValue> {
        self.scalars.get(&index)?.as_ref()
    }

    /// Whether `expr` reads only constant columns and gives the same answer
    /// each time.
    fn can_evaluate(&self, expr: &PlanExpr) -> bool {
        with_room(|| match expr {
            PlanExpr::Column { index, .. } => self.scalars.contains_key(index),
            PlanExpr::Literal { .. } => true,
            PlanExpr::BinaryOp { left, right, .. } => {
                self.can_evaluate(left) && self.can_evaluate(right)
            }
            PlanExpr::UnaryOp { expr, .. }
            | PlanExpr::IsNull { expr, .. }
            | PlanExpr::IsNotNull { expr, .. }
            | PlanExpr::Cast { expr, .. } => self.can_evaluate(expr),
            PlanExpr::Between {
                expr, low, high, ..
            } => self.can_evaluate(expr) && self.can_evaluate(low) && self.can_evaluate(high),
            PlanExpr::InList { expr, list, .. } => {
                self.can_evaluate(expr) && list.iter().all(|e| self.can_evaluate(e))
            }
            PlanExpr::Function {
                name,
                args,
                order_by: None,
                ..
            } => !is_volatile_function(name) && args.iter().all(|e| self.can_evaluate(e)),
            PlanExpr::CaseExpr {
                operand,
                when_clauses,
                else_result,
                ..
            } => {
                operand.iter().all(|e| self.can_evaluate(e))
                    && when_clauses
                        .iter()
                        .all(|(when, then)| self.can_evaluate(when) && self.can_evaluate(then))
                    && else_result.iter().all(|e| self.can_evaluate(e))
            }
            _ => false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::DataType;
    use arneb_common::BloomFilter;
    use arneb_sql_parser::ast::UnaryOp;
    use arrow::array::{Date32Array, Int32Array, StringArray};

    use crate::scan_context::DynamicFilterDomain;

    /// Table `(id, name, p int, ds varchar, day date)`, of which `p = 2`,
    /// `ds` is NULL and `day = 19000` are constant.
    fn constants() -> ConstantColumns {
        ConstantColumns::new(
            2,
            &[
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(Date32Array::from(vec![19_000])),
            ],
        )
        .unwrap()
    }

    const ID: usize = 0;
    const P: usize = 2;
    const DS: usize = 3;
    const DAY: usize = 4;

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: "c".to_string(),
            span: None,
        }
    }

    fn lit(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    fn int(v: i32) -> PlanExpr {
        lit(ScalarValue::Int32(v))
    }

    fn bin(left: PlanExpr, op: BinaryOp, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        }
    }

    fn eq(index: usize, v: i32) -> PlanExpr {
        bin(col(index), BinaryOp::Eq, int(v))
    }

    fn in_list(index: usize, list: Vec<PlanExpr>, negated: bool) -> PlanExpr {
        PlanExpr::InList {
            expr: Box::new(col(index)),
            list,
            negated,
            span: None,
        }
    }

    fn ruled_out(filter: PlanExpr) -> bool {
        let ruled_out =
            constants().rule_out(&ScanContext::default().with_filters(vec![filter.clone()]));
        let skipped = constants().rule_out(&ScanContext::default().with_skip_filters([filter]));
        assert_eq!(ruled_out, skipped);
        ruled_out
    }

    #[test]
    fn constant_columns_need_not_be_consecutive() {
        let one = |v: i32| Arc::new(Int32Array::from(vec![v])) as ArrayRef;
        let constants = ConstantColumns::at(BTreeMap::from([(1, one(1)), (3, one(3))])).unwrap();
        let rule_out = |f| constants.rule_out(&ScanContext::default().with_filters(vec![f]));
        assert!(rule_out(eq(1, 3)) && rule_out(eq(3, 1)));
        assert!(!rule_out(eq(1, 1)) && !rule_out(eq(3, 3)));
        // Nothing is known of the columns around them.
        for unknown in [0, 2, 4] {
            assert!(!rule_out(eq(unknown, 1)));
            assert!(!rule_out(in_list(unknown, vec![int(1)], false)));
        }
        assert!(!ConstantColumns::at(BTreeMap::new())
            .unwrap()
            .rule_out(&ScanContext::default().with_filters(vec![eq(0, 1)])));
    }

    #[test]
    fn comparisons_of_constant_columns() {
        assert!(!ruled_out(eq(P, 2)));
        assert!(ruled_out(eq(P, 3)));
        assert!(ruled_out(bin(col(P), BinaryOp::Gt, int(2))));
        assert!(!ruled_out(bin(col(P), BinaryOp::GtEq, int(2))));
        assert!(ruled_out(bin(
            col(DAY),
            BinaryOp::Lt,
            lit(ScalarValue::Date32(19_000))
        )));
        let between = |low, high| PlanExpr::Between {
            expr: Box::new(col(P)),
            negated: false,
            low: Box::new(int(low)),
            high: Box::new(int(high)),
            span: None,
        };
        assert!(!ruled_out(between(1, 2)));
        assert!(ruled_out(between(3, 9)));
    }

    #[test]
    fn a_null_value_passes_only_is_null() {
        let is_null = |index| PlanExpr::IsNull {
            expr: Box::new(col(index)),
            span: None,
        };
        assert!(!ruled_out(is_null(DS)));
        assert!(ruled_out(is_null(P)));
        let a = || lit(ScalarValue::Utf8("a".to_string()));
        assert!(ruled_out(bin(col(DS), BinaryOp::Eq, a())));
        assert!(ruled_out(bin(col(DS), BinaryOp::NotEq, a())));
        assert!(ruled_out(in_list(DS, vec![a()], false)));
        assert!(ruled_out(in_list(DS, vec![a()], true)));
        assert!(ruled_out(PlanExpr::UnaryOp {
            op: UnaryOp::Not,
            expr: Box::new(bin(col(DS), BinaryOp::Eq, a())),
            span: None,
        }));
    }

    #[test]
    fn in_lists_of_any_shape() {
        assert!(!ruled_out(in_list(P, vec![int(1), int(2)], false)));
        assert!(ruled_out(in_list(P, vec![int(1), int(3)], false)));
        assert!(ruled_out(in_list(P, vec![], false)));
        let null = || lit(ScalarValue::Null);
        assert!(ruled_out(in_list(P, vec![null(), int(3)], false)));
        assert!(!ruled_out(in_list(P, vec![null(), int(2)], false)));
        assert!(ruled_out(in_list(P, vec![int(2)], true)));
        assert!(!ruled_out(in_list(P, vec![int(3)], true)));
        // Not literals of the column's type: evaluated.
        let sum = |a, b| bin(int(a), BinaryOp::Plus, int(b));
        assert!(!ruled_out(in_list(P, vec![sum(1, 1)], false)));
        assert!(ruled_out(in_list(P, vec![sum(1, 2)], false)));
        // A key of another column decides nothing.
        assert!(!ruled_out(in_list(P, vec![int(3), col(ID)], false)));
    }

    #[test]
    fn other_columns_leave_the_decision_open() {
        use BinaryOp::{And, Or};
        assert!(!ruled_out(eq(ID, 3)));
        assert!(!ruled_out(bin(col(P), BinaryOp::Eq, col(ID))));
        // One side of an AND is enough, an OR needs both.
        assert!(ruled_out(bin(eq(ID, 1), And, eq(P, 3))));
        assert!(!ruled_out(bin(eq(ID, 1), And, eq(P, 2))));
        assert!(!ruled_out(bin(eq(ID, 1), Or, eq(P, 3))));
        assert!(ruled_out(bin(eq(P, 1), Or, eq(P, 3))));
        let branch = |p, id| bin(eq(P, p), And, eq(ID, id));
        assert!(ruled_out(bin(branch(1, 7), Or, branch(3, 8))));
        assert!(!ruled_out(bin(branch(1, 7), Or, branch(2, 8))));
    }

    #[test]
    fn functions_and_casts_are_evaluated() {
        let call = |name: &str, args| PlanExpr::Function {
            name: name.to_string(),
            args,
            distinct: false,
            order_by: None,
            span: None,
        };
        let abs = |v| bin(call("abs", vec![col(P)]), BinaryOp::Eq, int(v));
        assert!(!ruled_out(abs(2)));
        assert!(ruled_out(abs(3)));
        let cast = |v: &str| {
            let text = PlanExpr::Cast {
                expr: Box::new(col(P)),
                data_type: DataType::Utf8,
                span: None,
            };
            bin(text, BinaryOp::Eq, lit(ScalarValue::Utf8(v.to_string())))
        };
        assert!(!ruled_out(cast("2")));
        assert!(ruled_out(cast("02")));
        // RANDOM() < -1 is false every time, but nothing says so here.
        assert!(!ruled_out(bin(
            call("random", vec![]),
            BinaryOp::Lt,
            lit(ScalarValue::Float64(-1.0))
        )));
    }

    #[test]
    fn a_filter_that_fails_is_left_to_the_filter_operator() {
        let division = bin(int(1), BinaryOp::Divide, int(0));
        assert!(!ruled_out(bin(col(P), BinaryOp::Eq, division)));
    }

    #[test]
    fn bloom_domains_rule_out_a_missing_key() {
        let mut bloom = BloomFilter::with_fixed_params();
        bloom.insert(&ScalarValue::Int32(2));
        let ruled_out = |column_index, bloom: &BloomFilter| {
            constants().rule_out(&ScanContext::default().with_dynamic_filter_domains(vec![
                DynamicFilterDomain {
                    column_index,
                    column_name: "c".to_string(),
                    domain: Domain::Bloom(bloom.clone()),
                },
            ]))
        };
        assert!(!ruled_out(P, &bloom));
        assert!(!ruled_out(ID, &bloom));
        // NULL never joins.
        assert!(ruled_out(DS, &bloom));
        assert!(ruled_out(P, &BloomFilter::with_fixed_params()));
    }

    #[test]
    fn no_filter_rules_out_nothing() {
        assert!(!constants().rule_out(&ScanContext::default()));
        let none = ConstantColumns::new(2, &[]).unwrap();
        assert!(!none.rule_out(&ScanContext::default().with_filters(vec![eq(P, 3)])));
    }
}
