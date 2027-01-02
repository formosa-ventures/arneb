//! Whether a statement that read rows of a snapshot and deletes some of them
//! can still be committed once the table is at another snapshot.
//!
//! Both snapshots name their manifests, and a manifest never changes. So what
//! happened in between is in the manifests that only one of them names,
//! however many commits there were and whether or not their snapshots still
//! exist.

use std::collections::HashSet;

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use futures::{stream, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};

use crate::datasource::read_object;
use crate::manifest::{read_manifest, EntryStatus, ManifestContent};
use crate::manifest_writer::{read_manifest_list_entries, ManifestListEntry, NewDataFile};

/// Manifests read at the same time.
const READING: usize = 8;

/// The snapshot whose rows a statement has read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScannedSnapshot {
    /// Its ID.
    pub snapshot_id: i64,
    /// Its manifest list.
    pub manifest_list: String,
    /// Whether rows that others have added since are a conflict, too: the
    /// statement has not looked at them, and might have changed them.
    pub serializable: bool,
}

/// Live files of some manifests.
#[derive(Default)]
struct Live {
    data: HashSet<String>,
    deletes: HashSet<String>,
}

impl ScannedSnapshot {
    /// Why `files`, which delete rows of this snapshot, cannot be added to a
    /// snapshot with the manifests `now`; `None` if they can.
    pub(crate) async fn conflict(
        &self,
        storage: &StorageRegistry,
        now: &[ManifestListEntry],
        files: &[NewDataFile],
    ) -> Result<Option<String>, ConnectorError> {
        let then = read_manifest_list_entries(&read_object(storage, &self.manifest_list).await?)?;
        let old = live(storage, missing_from(&then, now)).await?;
        let new = live(storage, missing_from(now, &then)).await?;

        let gone = |file: &&String| old.data.contains(*file) && !new.data.contains(*file);
        let changed = files
            .iter()
            .filter_map(|f| Some(&f.deletes.as_ref()?.data_file));
        if let Some(file) = changed.into_iter().find(gone) {
            return Ok(Some(format!(
                "another writer has removed or rewritten the data file '{file}' since it was read"
            )));
        }
        if !self.serializable {
            return Ok(None);
        }
        if new.data.difference(&old.data).next().is_some() {
            return Ok(Some(
                "another writer has added rows since the table was read".to_owned(),
            ));
        }
        // Deleted rows that are back, as after a rollback.
        if old.deletes.difference(&new.deletes).next().is_some() {
            return Ok(Some(
                "another writer has removed delete files since the table was read".to_owned(),
            ));
        }
        Ok(None)
    }
}

/// The manifests of `of` that `other` does not have.
fn missing_from<'a>(
    of: &'a [ManifestListEntry],
    other: &[ManifestListEntry],
) -> Vec<&'a ManifestListEntry> {
    let other: HashSet<&str> = other.iter().map(|m| m.manifest_path.as_str()).collect();
    of.iter()
        .filter(|m| !other.contains(m.manifest_path.as_str()))
        .filter(|m| m.files.added != 0 || m.files.existing != 0)
        .collect()
}

async fn live(
    storage: &StorageRegistry,
    manifests: Vec<&ManifestListEntry>,
) -> Result<Live, ConnectorError> {
    let read = |m: &ManifestListEntry| {
        let (content, path) = (m.content, m.manifest_path.clone());
        async move { Ok((content, read_manifest(&read_object(storage, &path).await?)?)) }
    };
    let reads: Vec<_> = manifests.into_iter().map(read).collect();
    let live = stream::iter(reads).buffer_unordered(READING).try_fold(
        Live::default(),
        |mut live, (content, entries)| async move {
            let files = match content {
                ManifestContent::Data => &mut live.data,
                ManifestContent::Deletes => &mut live.deletes,
            };
            let entries = entries.into_iter();
            let kept = entries.filter(|e| e.status != EntryStatus::Deleted);
            files.extend(kept.map(|e| e.data_file.file_path));
            Ok(live)
        },
    );
    live.await
}
