//! Deleting spool output by prefix (D13).

use std::sync::Arc;

use futures::stream::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::ObjectStore;

use crate::error::SpoolError;

/// What [`delete_prefix`] removed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CleanupStats {
    /// Objects deleted.
    pub objects: u64,
    /// Their total size in bytes.
    pub bytes: u64,
}

/// Deletes every object under `prefix` (list, then delete): a query's,
/// stage's, task's or attempt's spool output.
///
/// Refuses an empty prefix, which would cover the whole store. Prefixes
/// match whole path segments, so deleting attempt `1` leaves attempt `10`
/// alone. An object that is already gone when it is deleted is not an
/// error. On `LocalFileSystem` the emptied directories stay unless the
/// store was built with automatic cleanup.
pub async fn delete_prefix(
    store: &Arc<dyn ObjectStore>,
    prefix: &Path,
) -> Result<CleanupStats, SpoolError> {
    if prefix.as_ref().is_empty() {
        return Err(SpoolError::InvalidPrefix(prefix.to_string()));
    }
    let objects: Vec<_> = store
        .list(Some(prefix))
        .try_collect()
        .await
        .map_err(|e| SpoolError::store(prefix, e))?;
    let stats = CleanupStats {
        objects: objects.len() as u64,
        bytes: objects.iter().map(|meta| meta.size).sum(),
    };
    let locations =
        futures::stream::iter(objects.into_iter().map(|meta| Ok(meta.location))).boxed();
    let mut deleted = store.delete_stream(locations);
    while let Some(result) = deleted.next().await {
        match result {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(SpoolError::store(prefix, e)),
        }
    }
    Ok(stats)
}
