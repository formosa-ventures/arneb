//! Plan-time allocation of dynamic filter identifiers.

use std::sync::atomic::{AtomicU32, Ordering};

use arneb_common::types::{ColumnInfo, DataType};
use arneb_common::DynamicFilterId;

use crate::plan::PlanExpr;

/// The column of `schema` whose values a join key compares: the key itself,
/// or what it casts to another integer or decimal type without changing any
/// value. Type coercion adds such a cast when the two sides of a join differ
/// in type, for example `CAST(bigint_col AS DECIMAL(19,0)) = decimal_col`.
pub fn join_key_column(key: &PlanExpr, schema: &[ColumnInfo]) -> Option<usize> {
    let exact = |t: &DataType| {
        matches!(
            t,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Decimal128 { .. }
        )
    };
    match key {
        PlanExpr::Column { index, .. } => Some(*index),
        PlanExpr::Cast {
            expr, data_type, ..
        } => {
            let PlanExpr::Column { index, .. } = expr.as_ref() else {
                return None;
            };
            let from = &schema.get(*index)?.data_type;
            (exact(from)
                && exact(data_type)
                && crate::analyzer::predicate_pushdown::cast_cannot_fail(from, data_type))
            .then_some(*index)
        }
        _ => None,
    }
}

/// Allocates dense `DynamicFilterId` values for one query plan.
///
/// One allocator per `QueryPlanner` invocation. IDs are guaranteed
/// monotonically increasing within a single allocator so that downstream
/// data structures (e.g. coordinator-side `DynamicFilterService`) can use
/// dense Vec indexing keyed by `id.0 as usize`.
#[derive(Debug, Default)]
pub struct DynamicFilterIdAllocator {
    next: AtomicU32,
}

impl DynamicFilterIdAllocator {
    /// Returns a new allocator starting from id 0.
    pub fn new() -> Self {
        Self {
            next: AtomicU32::new(0),
        }
    }

    /// Returns a new allocator starting from `first_id`.
    pub fn new_starting_at(first_id: u32) -> Self {
        Self {
            next: AtomicU32::new(first_id),
        }
    }

    /// Allocates and returns the next `DynamicFilterId`.
    pub fn allocate(&self) -> DynamicFilterId {
        DynamicFilterId(self.next.fetch_add(1, Ordering::Relaxed))
    }

    /// Returns how many IDs have been allocated so far.
    pub fn count(&self) -> u32 {
        self.next.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_join_key_is_traced_through_casts_that_keep_the_value() {
        let decimal = |precision, scale| DataType::Decimal128 { precision, scale };
        let schema = [
            DataType::Int64,
            decimal(10, 2),
            decimal(38, 0),
            DataType::Date32,
        ]
        .map(|data_type| ColumnInfo {
            name: "c".into(),
            data_type,
            nullable: true,
        });
        let column = |index| PlanExpr::Column {
            index,
            name: "c".into(),
            span: None,
        };
        let cast = |index, data_type| PlanExpr::Cast {
            expr: Box::new(column(index)),
            data_type,
            span: None,
        };
        let traced = |key: &PlanExpr| join_key_column(key, &schema);
        assert_eq!(traced(&column(3)), Some(3));
        assert_eq!(traced(&cast(0, decimal(21, 2))), Some(0));
        assert_eq!(traced(&cast(1, decimal(12, 4))), Some(1));
        // Could round, overflow, or compare something else than the value.
        assert_eq!(traced(&cast(1, decimal(10, 0))), None);
        assert_eq!(traced(&cast(2, decimal(38, 10))), None);
        assert_eq!(traced(&cast(0, DataType::Float64)), None);
        assert_eq!(traced(&cast(0, DataType::Utf8)), None);
        assert_eq!(traced(&cast(1, DataType::Int64)), None);
    }

    #[test]
    fn allocate_yields_dense_ids() {
        let alloc = DynamicFilterIdAllocator::new();
        assert_eq!(alloc.allocate(), DynamicFilterId(0));
        assert_eq!(alloc.allocate(), DynamicFilterId(1));
        assert_eq!(alloc.allocate(), DynamicFilterId(2));
        assert_eq!(alloc.count(), 3);
    }

    #[test]
    fn separate_allocators_are_independent() {
        let a = DynamicFilterIdAllocator::new();
        let b = DynamicFilterIdAllocator::new();
        assert_eq!(a.allocate(), DynamicFilterId(0));
        assert_eq!(a.allocate(), DynamicFilterId(1));
        assert_eq!(b.allocate(), DynamicFilterId(0));
        assert_eq!(a.count(), 2);
        assert_eq!(b.count(), 1);
    }
}
