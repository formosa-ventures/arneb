//! Trait + helpers for the worker-side cross-fragment dynamic filter
//! producer path.
//!
//! HashJoinExec / SemiJoinExec build phases call
//! [`DynamicFilterPublisher::publish`] once per
//! [`arneb_planner::DynamicFilterProducer`] annotation after they
//! have finished accumulating the build-side values. The concrete
//! implementation (in `crates/server`) wraps `arneb_rpc::report_dynamic_filters`
//! so the Domain ships to the coordinator's `DynamicFilterService`,
//! where partition Domains are union-merged and pushed to probe-side
//! workers via `notify_dynamic_filter`.
//!
//! A1.5 (2026-05-27): producer side. The publisher is wired into
//! `ExecutionContext` by the worker's `TaskManager`; A1.4's scan-side
//! [`crate::DynamicFilterCollector`] is the consumer.

use std::sync::Arc;

use arneb_common::types::ColumnInfo;
use arneb_common::{bloom_dynamic_filter_enabled, BloomFilter, Domain, DynamicFilterId};
use async_trait::async_trait;
use std::fmt::Debug;

use crate::hash_join::{distinct_scalar_values, dynamic_filter_cap};

/// Worker-side hook for shipping a finalised partition Domain to the
/// coordinator. One implementation lives in `crates/server`
/// (`FlightDynamicFilterPublisher`); tests typically use a
/// `Mutex<Vec<...>>`-backed collector.
///
/// The publisher closes over the task's `(query_id, task_id,
/// partition_idx, coord_address)` at construction time so the build
/// phase only needs to surface `(df_id, domain)`.
#[async_trait]
pub trait DynamicFilterPublisher: Debug + Send + Sync {
    /// Task-scoped partition index captured by the concrete publisher.
    /// Broadcast joins use this as the coordinator report partition because
    /// their build-side bloom is replicated across probe partitions.
    fn task_partition_idx(&self) -> u32 {
        0
    }

    /// Publish one resolved partition Domain. Fire-and-forget — any
    /// transport error is logged but does not fail the build phase
    /// (correctness fallback: coord never sees this DF, probe-side
    /// scan times out and reads everything).
    async fn publish(&self, df_id: DynamicFilterId, domain: Domain);

    /// Publish one partition Domain with an explicit producer partition index.
    /// Most producers report the task partition captured by the concrete
    /// publisher; callers may override this when the producer partition differs.
    async fn publish_partition(&self, df_id: DynamicFilterId, _partition_idx: u32, domain: Domain) {
        self.publish(df_id, domain).await;
    }

    /// Hands `domain` to consumers in the producer's own task right away,
    /// without waiting. A producer calls it just before a [`publish`] it
    /// spawns, so that scans its probe opens next find the filter resolved.
    /// The default does nothing; see [`TaskLocalPublisher`].
    ///
    /// [`publish`]: DynamicFilterPublisher::publish
    fn resolve_in_task(&self, _df_id: DynamicFilterId, _domain: &Domain) {}
}

/// Convenience type alias used in `ExecutionContext` and on
/// `HashJoinExec` / `SemiJoinExec`.
pub type DynamicFilterPublisherRef = Arc<dyn DynamicFilterPublisher>;

/// A hash join's publisher that also resolves each filter in its own task.
///
/// A scan in the producing join's task that consumes one of its filters
/// otherwise waits for every task's build, the coordinator's merge and the
/// push back before it starts (#534 follow-up). That wait buys nothing: the
/// task's own build already bounds which probe rows can join here, and the
/// coordinator's union of every task's build is never tighter. So each
/// Domain goes to the task's [`DynamicFilterCollector`] first and to the
/// coordinator after, for consumers in other fragments.
///
/// Only for [`crate::hash_join::HashJoinExec`]: it publishes the Domain of
/// its whole build (or `All`), never a slice of it, which
/// [`DynamicFilterCollector::resolve_local`] requires. A semi join's
/// probe-side filters are per hash partition and keep the plain publisher.
///
/// [`DynamicFilterCollector`]: crate::DynamicFilterCollector
/// [`DynamicFilterCollector::resolve_local`]: crate::DynamicFilterCollector::resolve_local
#[derive(Debug)]
pub(crate) struct TaskLocalPublisher {
    pub(crate) inner: DynamicFilterPublisherRef,
    pub(crate) collector: crate::DynamicFilterCollector,
}

#[async_trait]
impl DynamicFilterPublisher for TaskLocalPublisher {
    fn task_partition_idx(&self) -> u32 {
        self.inner.task_partition_idx()
    }

    async fn publish(&self, df_id: DynamicFilterId, domain: Domain) {
        if !self.collector.is_local(df_id).await {
            self.collector.resolve_local(df_id, domain.clone()).await;
        }
        self.inner.publish(df_id, domain).await;
    }

    async fn publish_partition(&self, df_id: DynamicFilterId, partition_idx: u32, domain: Domain) {
        if !self.collector.is_local(df_id).await {
            self.collector.resolve_local(df_id, domain.clone()).await;
        }
        self.inner
            .publish_partition(df_id, partition_idx, domain)
            .await;
    }

    fn resolve_in_task(&self, df_id: DynamicFilterId, domain: &Domain) {
        // Usually uncontended: the probe has not opened its scans yet. If
        // the lock is busy, the `publish` that follows resolves it instead.
        self.collector.try_resolve_local(df_id, domain);
    }
}

/// Build a [`Domain`] from one build-side key column for a single
/// partition.
///
/// Uses [`distinct_scalar_values`] up to the per-type cap from
/// [`dynamic_filter_cap`]. Over-cap arrays degrade to [`Domain::All`]
/// unless `ARNEB_BLOOM_DF=1`, in which case a fixed-size
/// [`Domain::Bloom`] is emitted for the probe scan.
pub fn build_partition_domain_for_column(arr: &arrow::array::ArrayRef) -> Domain {
    let cap = match dynamic_filter_cap(arr.data_type()) {
        Some(c) => c,
        // Unsupported type for distinct collection (Utf8 etc.): emit
        // `All` so the scan reads every row, same as today.
        None => return Domain::All,
    };
    match distinct_scalar_values(arr, cap) {
        Some(values) => Domain::DistinctValues(values),
        None if bloom_dynamic_filter_enabled() => build_bloom_domain_for_column(arr),
        None => Domain::All,
    }
}

/// `domain` of a build-side key as a filter on the probe-side column the
/// join compares with it. Each side is a schema and a column of it. The two
/// columns can differ in type when the join casts its keys.
pub(crate) fn domain_for_probe_column(
    domain: Domain,
    (build_schema, build_index): (&[ColumnInfo], usize),
    (probe_schema, probe_index): (&[ColumnInfo], usize),
) -> Domain {
    match (build_schema.get(build_index), probe_schema.get(probe_index)) {
        (Some(build), Some(probe)) => domain.for_column(&build.data_type, &probe.data_type),
        _ => Domain::All,
    }
}

/// Build a [`Domain`] for a probe-side (reverse-direction) filter from one
/// partition's probe keys.
///
/// Small key sets stay [`Domain::DistinctValues`]. Above the coordinator's
/// merge cap ([`arneb_common::DEFAULT_MAX_DISTINCT_VALUES`]) the partition
/// emits a [`Domain::Bloom`] directly, independent of `ARNEB_BLOOM_DF`: the
/// coordinator would otherwise merge the values into a min/max range the
/// scan cannot row-filter by, and `ARNEB_BLOOM_DF` also switches the
/// same-fragment hash-join filters to blooms, which costs more than it
/// prunes on several TPC-H queries.
pub fn build_probe_side_domain_for_column(arr: &arrow::array::ArrayRef) -> Domain {
    let Some(cap) = dynamic_filter_cap(arr.data_type()) else {
        return Domain::All;
    };
    match distinct_scalar_values(arr, cap) {
        Some(values) if values.len() <= arneb_common::DEFAULT_MAX_DISTINCT_VALUES => {
            Domain::DistinctValues(values)
        }
        _ => build_bloom_domain_for_column(arr),
    }
}

fn build_bloom_domain_for_column(arr: &arrow::array::ArrayRef) -> Domain {
    use arneb_common::types::ScalarValue;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::DataType as ArrowDataType;

    let mut bloom = BloomFilter::with_fixed_params();
    match arr.data_type() {
        ArrowDataType::Int32 => {
            let a = arr.as_primitive::<arrow::datatypes::Int32Type>();
            for i in 0..a.len() {
                if !a.is_null(i) {
                    bloom.insert(&ScalarValue::Int32(a.value(i)));
                }
            }
        }
        ArrowDataType::Int64 => {
            let a = arr.as_primitive::<arrow::datatypes::Int64Type>();
            for i in 0..a.len() {
                if !a.is_null(i) {
                    bloom.insert(&ScalarValue::Int64(a.value(i)));
                }
            }
        }
        ArrowDataType::Date32 => {
            let a = arr.as_primitive::<arrow::datatypes::Date32Type>();
            for i in 0..a.len() {
                if !a.is_null(i) {
                    bloom.insert(&ScalarValue::Date32(a.value(i)));
                }
            }
        }
        ArrowDataType::Decimal128(precision, scale) => {
            for value in arr
                .as_primitive::<arrow::datatypes::Decimal128Type>()
                .iter()
                .flatten()
            {
                bloom.insert(&ScalarValue::Decimal128 {
                    value,
                    precision: *precision,
                    scale: *scale,
                });
            }
        }
        _ => return Domain::All,
    }
    Domain::Bloom(bloom)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::ScalarValue;
    use arrow::array::{ArrayRef, Int64Array, StringArray};

    #[test]
    fn build_domain_from_int64_yields_distinct_values() {
        let arr: ArrayRef = Arc::new(Int64Array::from(vec![1i64, 2, 2, 3]));
        match build_partition_domain_for_column(&arr) {
            Domain::DistinctValues(mut v) => {
                v.sort_by_key(|s| match s {
                    ScalarValue::Int64(x) => *x,
                    _ => unreachable!(),
                });
                assert_eq!(
                    v,
                    vec![
                        ScalarValue::Int64(1),
                        ScalarValue::Int64(2),
                        ScalarValue::Int64(3),
                    ]
                );
            }
            other => panic!("expected DistinctValues, got {other:?}"),
        }
    }

    #[test]
    fn build_domain_from_empty_int64_yields_empty_distinct() {
        let arr: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        match build_partition_domain_for_column(&arr) {
            Domain::DistinctValues(v) => assert!(v.is_empty()),
            other => panic!("expected DistinctValues, got {other:?}"),
        }
    }

    #[test]
    fn build_domain_from_unsupported_type_yields_all() {
        // Utf8 is intentionally not handled by `dynamic_filter_cap` —
        // string collection is expensive and rarely useful for arneb's
        // workload. The publisher path degrades to `All`.
        let arr: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        assert!(matches!(
            build_partition_domain_for_column(&arr),
            Domain::All
        ));
    }

    #[test]
    fn over_cap_with_bloom_env_yields_bloom() {
        std::env::set_var("ARNEB_BLOOM_DF", "1");
        let values: Vec<i64> = (0..1_000_001).collect();
        let arr: ArrayRef = Arc::new(Int64Array::from(values));
        match build_partition_domain_for_column(&arr) {
            Domain::Bloom(bloom) => {
                assert!(bloom.contains(&ScalarValue::Int64(0)));
                assert!(bloom.contains(&ScalarValue::Int64(1_000_000)));
            }
            other => panic!("expected Bloom, got {other:?}"),
        }
        std::env::remove_var("ARNEB_BLOOM_DF");
    }

    #[test]
    fn probe_side_domain_is_distinct_values_under_the_merge_cap() {
        let arr: arrow::array::ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![
            Some(3),
            None,
            Some(1),
            Some(3),
        ]));
        let Domain::DistinctValues(mut values) = build_probe_side_domain_for_column(&arr) else {
            panic!("expected DistinctValues");
        };
        values.sort_by_key(|v| match v {
            ScalarValue::Int64(x) => *x,
            other => panic!("unexpected {other:?}"),
        });
        assert_eq!(values, vec![ScalarValue::Int64(1), ScalarValue::Int64(3)]);
    }

    #[test]
    fn probe_side_domain_is_bloom_above_the_merge_cap() {
        // Above the coordinator's 20K cap the partition emits a Bloom itself,
        // whatever ARNEB_BLOOM_DF says.
        let n = arneb_common::DEFAULT_MAX_DISTINCT_VALUES as i64 + 1_000;
        let arr: arrow::array::ArrayRef =
            Arc::new(arrow::array::Int64Array::from_iter_values(0..n));
        let Domain::Bloom(bloom) = build_probe_side_domain_for_column(&arr) else {
            panic!("expected Bloom");
        };
        assert!((0..n).all(|v| bloom.contains_int64(v)));
    }
}
