//! Where a task attempt's spool output lives.

use arneb_common::identifiers::{QueryId, StageId};
use object_store::path::Path;

/// File name of an attempt's commit manifest.
pub const MANIFEST_FILE: &str = "_manifest.json";

/// The spool root: the prefix (within one object store) under which every
/// query's spool output lives (`[cluster] exchange_spool_path`, D3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolRoot {
    prefix: Path,
}

impl SpoolRoot {
    /// A root at `prefix` in the store (the empty path for the store root).
    pub fn new(prefix: Path) -> Self {
        Self { prefix }
    }

    /// The root prefix.
    pub fn prefix(&self) -> &Path {
        &self.prefix
    }

    /// `{root}/{query_id}`: everything one query spooled.
    pub fn query_prefix(&self, query_id: QueryId) -> Path {
        self.prefix.clone().join(query_id.to_string())
    }

    /// `{root}/{query_id}/{stage_id}`: every attempt of every task of a stage.
    pub fn stage_prefix(&self, query_id: QueryId, stage_id: StageId) -> Path {
        self.query_prefix(query_id).join(stage_id.0.to_string())
    }

    /// `{root}/{query_id}/{stage_id}/{partition_id}`: every attempt of a task.
    pub fn task_prefix(&self, query_id: QueryId, stage_id: StageId, partition_id: u32) -> Path {
        self.stage_prefix(query_id, stage_id)
            .join(partition_id.to_string())
    }

    /// The location of one attempt of a task.
    pub fn attempt(
        &self,
        query_id: QueryId,
        stage_id: StageId,
        partition_id: u32,
        attempt: u32,
    ) -> AttemptLocation {
        AttemptLocation {
            root: self.clone(),
            query_id,
            stage_id,
            partition_id,
            attempt,
        }
    }
}

/// One attempt of one task: `{root}/{query_id}/{stage_id}/{partition_id}/{attempt}/`.
///
/// Every attempt has its own prefix, so two attempts of the same task (a
/// re-run and a zombie, or two attempts on one worker) never write to the
/// same object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptLocation {
    root: SpoolRoot,
    /// The query.
    pub query_id: QueryId,
    /// The producer stage.
    pub stage_id: StageId,
    /// The producer task's partition within its stage.
    pub partition_id: u32,
    /// The attempt number (0 for the first run).
    pub attempt: u32,
}

impl AttemptLocation {
    /// The spool root this attempt lives under.
    pub fn root(&self) -> &SpoolRoot {
        &self.root
    }

    /// The attempt's prefix.
    pub fn prefix(&self) -> Path {
        self.root
            .task_prefix(self.query_id, self.stage_id, self.partition_id)
            .join(self.attempt.to_string())
    }

    /// The commit manifest's path.
    pub fn manifest_path(&self) -> Path {
        self.prefix().join(MANIFEST_FILE)
    }

    /// `part-{k}/`: the prefix of output partition `k`'s segments.
    pub fn partition_prefix(&self, output_partition: usize) -> Path {
        self.prefix().join(format!("part-{output_partition}"))
    }

    /// `part-{k}/seg-{n}.arrow`.
    pub fn segment_path(&self, output_partition: usize, seq: u32) -> Path {
        self.partition_prefix(output_partition)
            .join(format!("seg-{seq}.arrow"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout() {
        let query_id = QueryId(uuid::Uuid::nil());
        let root = SpoolRoot::new(Path::from("spool/prefix"));
        let loc = root.attempt(query_id, StageId(3), 7, 2);
        let q = "00000000-0000-0000-0000-000000000000";
        assert_eq!(
            loc.segment_path(5, 11).as_ref(),
            format!("spool/prefix/{q}/3/7/2/part-5/seg-11.arrow")
        );
        assert_eq!(
            loc.manifest_path().as_ref(),
            format!("spool/prefix/{q}/3/7/2/_manifest.json")
        );
        assert_eq!(
            root.stage_prefix(query_id, StageId(3)).as_ref(),
            format!("spool/prefix/{q}/3")
        );
        // An empty root puts queries at the store root.
        let bare = SpoolRoot::new(Path::default()).attempt(query_id, StageId(0), 0, 0);
        assert_eq!(bare.prefix().as_ref(), format!("{q}/0/0/0"));
    }

    #[test]
    fn attempts_have_distinct_prefixes() {
        let root = SpoolRoot::new(Path::from("r"));
        let query_id = QueryId::new();
        let a = root.attempt(query_id, StageId(1), 0, 0).prefix();
        let b = root.attempt(query_id, StageId(1), 0, 1).prefix();
        assert_ne!(a, b);
        assert!(!b.prefix_matches(&a));
        // Attempt 1 is not a prefix of attempt 10 (segment-wise matching).
        let ten = root.attempt(query_id, StageId(1), 0, 10).prefix();
        assert!(!ten.prefix_matches(&b));
    }
}
