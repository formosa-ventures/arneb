//! Which offsets each scan partition reads. Planned once on the coordinator
//! and carried in the `TableScan` properties, so every node agrees.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::decode::Schemas;

/// `TableScan.properties` key holding the JSON-encoded [`ReadPlan`].
const READ_PLAN_PROPERTY: &str = "kafka.read_plan";

/// The messages `start <= offset < end` of one Kafka partition. Compaction
/// and transactions leave gaps, so there may be fewer than `end - start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct OffsetRange {
    pub(crate) partition: i32,
    pub(crate) start: i64,
    pub(crate) end: i64,
}

impl OffsetRange {
    pub(crate) fn len(&self) -> u64 {
        self.end.saturating_sub(self.start).max(0) as u64
    }
}

/// What one query reads of a topic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReadPlan {
    pub(crate) topic: String,
    /// Tells a topic from one created later under the same name. Nil on
    /// brokers older than Kafka 2.8, which have no topic IDs.
    pub(crate) topic_id: Uuid,
    /// The schemas its messages are read with, if there is a registry.
    #[serde(default, skip_serializing_if = "Schemas::is_empty")]
    pub(crate) schemas: Schemas,
    /// The ranges of each scan partition; at least one scan partition.
    pub(crate) splits: Vec<Vec<OffsetRange>>,
}

impl ReadPlan {
    /// The number of messages, or more if offsets are missing.
    pub(crate) fn message_count(&self) -> u64 {
        self.splits.iter().flatten().map(OffsetRange::len).sum()
    }

    pub(crate) fn write_properties(&self, properties: &mut HashMap<String, String>) {
        let json = serde_json::to_string(self).expect("ReadPlan serializes");
        properties.insert(READ_PLAN_PROPERTY.to_string(), json);
    }

    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> Result<Self, String> {
        let json = properties
            .get(READ_PLAN_PROPERTY)
            .ok_or_else(|| format!("missing '{READ_PLAN_PROPERTY}' table property"))?;
        let plan: Self = serde_json::from_str(json)
            .map_err(|e| format!("invalid '{READ_PLAN_PROPERTY}': {e}"))?;
        if plan.splits.is_empty() {
            return Err(format!("invalid '{READ_PLAN_PROPERTY}': no splits"));
        }
        Ok(plan)
    }
}

/// Divides `ranges` into at most `max_splits` scan partitions with nearly the
/// same number of messages, on average at least `min_rows` if there are several.
/// A scan partition may read from several Kafka partitions, and a Kafka
/// partition may be read by several.
pub(crate) fn plan_splits(
    ranges: &[OffsetRange],
    min_rows: u64,
    max_splits: usize,
) -> Vec<Vec<OffsetRange>> {
    let total: u64 = ranges.iter().map(OffsetRange::len).sum();
    let count = (total / min_rows.max(1)).clamp(1, max_splits.max(1) as u64);
    let per_split = total.div_ceil(count).max(1);
    let mut splits = vec![Vec::new()];
    let mut room = per_split;
    for range in ranges {
        let mut rest = *range;
        while rest.len() > 0 {
            if room == 0 {
                splits.push(Vec::new());
                room = per_split;
            }
            let take = rest.len().min(room);
            let cut = rest.start + take as i64;
            splits
                .last_mut()
                .expect("starts with one split")
                .push(OffsetRange { end: cut, ..rest });
            rest.start = cut;
            room -= take;
        }
    }
    splits
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(partition: i32, start: i64, end: i64) -> OffsetRange {
        OffsetRange {
            partition,
            start,
            end,
        }
    }

    #[test]
    fn small_topics_are_one_split() {
        let ranges = [range(0, 5, 10), range(1, 0, 0), range(2, 0, 7)];
        assert_eq!(
            plan_splits(&ranges, 100, 8),
            [vec![range(0, 5, 10), range(2, 0, 7)]]
        );
        assert_eq!(plan_splits(&[], 100, 8), [vec![]]);
        assert_eq!(plan_splits(&[range(0, 3, 3)], 0, 0), [vec![]]);
    }

    #[test]
    fn splits_cross_partitions_and_cover_every_offset_once() {
        let ranges = [range(0, 10, 110), range(1, 0, 3), range(2, 0, 47)];
        for max in 1..20 {
            let splits = plan_splits(&ranges, 10, max);
            assert!(splits.len() <= max, "{splits:?}");
            assert!(splits.iter().all(|s| !s.is_empty()));
            let mut offsets: Vec<_> = splits
                .iter()
                .flatten()
                .flat_map(|r| (r.start..r.end).map(|o| (r.partition, o)))
                .collect();
            assert_eq!(offsets.len(), 150);
            offsets.dedup();
            assert_eq!(offsets.len(), 150);
        }
        assert_eq!(plan_splits(&ranges, 50, 16).len(), 3);
    }

    #[test]
    fn properties_round_trip() {
        let plan = ReadPlan {
            topic: "a.b-c".into(),
            topic_id: Uuid::from_u128(7),
            schemas: Schemas::default(),
            splits: vec![vec![range(0, 1, 2)], vec![]],
        };
        let mut props = HashMap::new();
        plan.write_properties(&mut props);
        assert_eq!(ReadPlan::from_properties(&props).unwrap(), plan);
        assert_eq!(plan.message_count(), 1);
        assert!(ReadPlan::from_properties(&HashMap::new()).is_err());
    }
}
