//! Errors of the exchange spool.

use thiserror::Error;

/// An error writing, reading or cleaning up the exchange spool.
///
/// [`SpoolError::is_retryable`] says whether re-running the task that hit it
/// can succeed (design D7: spool I/O errors and read mismatches are
/// retryable; a spool limit and a schema mismatch are not).
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SpoolError {
    /// The attempt has no manifest: it never committed (or its output was
    /// deleted). Nothing of it may be read.
    #[error("spool attempt not committed: no manifest at {path}")]
    NotCommitted {
        /// The manifest path that was looked up.
        path: String,
    },

    /// The manifest exists but can't be parsed, or contradicts itself or the
    /// attempt it was read for.
    #[error("corrupt spool manifest {path}: {message}")]
    CorruptManifest {
        /// The manifest path.
        path: String,
        /// What is wrong with it.
        message: String,
    },

    /// What was read doesn't match the manifest: a missing, truncated or
    /// undecodable segment, or a row or byte count that differs.
    #[error("spool read mismatch at {path}: {message}")]
    ReadMismatch {
        /// The segment (or manifest) path.
        path: String,
        /// What differed.
        message: String,
    },

    /// The data's schema is not the one expected.
    #[error("spool schema mismatch: expected fingerprint {expected}, found {found}")]
    SchemaMismatch {
        /// Fingerprint of the expected schema.
        expected: String,
        /// Fingerprint of the schema found.
        found: String,
    },

    /// A batch holds nulls in a column the writer's schema declares
    /// non-nullable. Arrow would refuse to decode the segment, so it is
    /// refused at write time instead of failing every read.
    #[error("spool batch has nulls in non-nullable column '{column}'")]
    NullsInNonNullableColumn {
        /// The column's name in the writer's schema.
        column: String,
    },

    /// Writing the next segment would pass the attempt's spool byte budget.
    #[error(
        "exchange spool limit: writing {attempted} bytes would pass the budget of {limit} bytes"
    )]
    BudgetExceeded {
        /// The budget in bytes.
        limit: u64,
        /// The bytes the attempt would have written in total.
        attempted: u64,
    },

    /// A segment was committed to a writer that did not encode it, or was
    /// committed twice.
    #[error("spool segment {path} is not pending in this writer")]
    UnknownSegment {
        /// The segment's path.
        path: String,
    },

    /// `finish` was called while segments returned by the writer were not
    /// yet committed (their upload failed, or was never awaited).
    #[error("spool attempt has {count} segments not committed; refusing to write the manifest")]
    SegmentsPending {
        /// The number of segments encoded and not committed.
        count: usize,
    },

    /// An output partition outside `0..partitions` was written or read.
    #[error("spool partition {partition} out of range (attempt has {partitions})")]
    PartitionOutOfRange {
        /// The partition asked for.
        partition: usize,
        /// The number of output partitions.
        partitions: usize,
    },

    /// A prefix that would cover the whole spool root (or more) was given
    /// to [`crate::delete_prefix`].
    #[error("refusing to delete spool prefix '{0}': it must name a query, stage or attempt")]
    InvalidPrefix(String),

    /// Encoding a batch or the manifest failed.
    #[error("spool encode error: {0}")]
    Encode(String),

    /// The object store failed (timeout, throttling, connection, ...).
    #[error("spool object store error at {path}: {source}")]
    ObjectStore {
        /// The object or prefix being accessed.
        path: String,
        /// The store's error.
        #[source]
        source: object_store::Error,
    },
}

impl SpoolError {
    /// Whether a re-run of the task that hit this error can succeed.
    ///
    /// Object store failures and anything read that disagrees with a
    /// manifest are retryable. A spool budget, a schema mismatch, nulls in a
    /// non-nullable column, an encoding failure and caller errors are
    /// deterministic and are not.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            SpoolError::NotCommitted { .. }
                | SpoolError::CorruptManifest { .. }
                | SpoolError::ReadMismatch { .. }
                | SpoolError::ObjectStore { .. }
        )
    }

    pub(crate) fn store(path: impl ToString, source: object_store::Error) -> Self {
        SpoolError::ObjectStore {
            path: path.to_string(),
            source,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_classes() {
        let mismatch = SpoolError::ReadMismatch {
            path: "p".into(),
            message: "m".into(),
        };
        assert!(mismatch.is_retryable());
        let budget = SpoolError::BudgetExceeded {
            limit: 1,
            attempted: 2,
        };
        assert!(!budget.is_retryable());
        assert!(budget.to_string().contains("exchange spool limit"));
        let schema = SpoolError::SchemaMismatch {
            expected: "a".into(),
            found: "b".into(),
        };
        assert!(!schema.is_retryable());
        let nulls = SpoolError::NullsInNonNullableColumn { column: "c".into() };
        assert!(!nulls.is_retryable());
    }
}
