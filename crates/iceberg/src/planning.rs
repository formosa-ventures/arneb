//! The data files of a snapshot, found one manifest at a time.
//!
//! The manifest list says how many live files each manifest has, which is
//! enough to number the files, and so the scan's partitions, alike on every
//! node. A manifest itself is read when the first of its files is scanned,
//! and not at all when its partition summaries show that no file in it can
//! pass the filters.
//!
//! The exception is a snapshot with few manifests and files
//! ([`SnapshotFiles::splits`]): its manifests are read at once, for the
//! sizes of the files, so that a large file can be cut into more partitions
//! than a small one.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use futures::future::Either;
use futures::lock::Mutex;
use futures::{StreamExt, TryStreamExt};
use tracing::debug;

use arneb_common::error::ConnectorError;
use arneb_connectors::parquet_scan::FileSplits;
use arneb_connectors::storage::StorageRegistry;

use crate::datasource::read_object;
use crate::deletes::{Deletes, LiveFile, ScanFile, ScanPlan};
use crate::manifest::{
    read_manifest, read_manifest_list, DataFileContent, EntryStatus, ManifestContent,
    ManifestEntry, ManifestFile,
};
use crate::metadata::TableMetadata;

/// Manifests fetched at the same time.
const MANIFEST_FETCH_CONCURRENCY: usize = 8;

/// Most data manifests, and most files, of a snapshot whose manifests are
/// all read before its scan for the sizes of the files. The manifests are
/// fetched at once, and with more files than this, one rarely has more than
/// its share of the table.
const MAX_SIZED_MANIFESTS: usize = MANIFEST_FETCH_CONCURRENCY;
const MAX_SIZED_FILES: usize = 1024;

/// The live files of one snapshot.
pub(crate) struct SnapshotFiles {
    storage: Arc<StorageRegistry>,
    metadata: Arc<TableMetadata>,
    table: String,
    data: Vec<DataManifest>,
    deletes: Vec<ManifestFile>,
    /// Held while manifests are read: one for each data manifest, or a
    /// single one when the snapshot has deletes.
    loading: Vec<Mutex<()>>,
    file_count: usize,
}

struct DataManifest {
    manifest: ManifestFile,
    /// Number of its first live file.
    first: usize,
    live_files: usize,
    /// Its entries, if they were read before its files are needed. Loading it
    /// takes them.
    entries: std::sync::Mutex<Option<Vec<ManifestEntry>>>,
    /// The plan its files are in, and the index of the first one there.
    loaded: OnceLock<(Arc<ScanPlan>, usize)>,
    ruled_out: AtomicBool,
}

/// A data file with the deletes of its plan.
pub(crate) struct PlannedFile {
    plan: Arc<ScanPlan>,
    index: usize,
}

impl PlannedFile {
    pub(crate) fn file(&self) -> &ScanFile {
        &self.plan.files[self.index]
    }

    pub(crate) fn deletes(&self) -> &Deletes {
        &self.plan.deletes
    }
}

impl SnapshotFiles {
    /// Reads the manifest list of `snapshot_id`; `None` is a table without
    /// a snapshot, which has no files.
    pub(crate) async fn open(
        storage: Arc<StorageRegistry>,
        metadata: Arc<TableMetadata>,
        snapshot_id: Option<i64>,
        table: String,
    ) -> Result<Self, ConnectorError> {
        let manifests = match snapshot_id {
            Some(id) => manifest_list(&storage, &metadata, id, &table).await?,
            None => Vec::new(),
        };
        let (data, deletes): (Vec<_>, Vec<_>) = manifests
            .into_iter()
            .filter(|m| !m.provably_empty())
            .partition(|m| m.content == ManifestContent::Data);

        // Format v1 may leave the counts out.
        let few_manifests = data.len() <= MAX_SIZED_MANIFESTS;
        let counted: Vec<(ManifestFile, usize, Option<Vec<ManifestEntry>>)> =
            futures::stream::iter(data)
                .map(|m| async {
                    let (live, entries) = match m.live_files() {
                        Some(live) => (live, None),
                        None => {
                            let entries = read_live(&storage, m.manifest_path.clone()).await?;
                            (entries.len(), Some(entries))
                        }
                    };
                    // Kept only if they may be used for the sizes of the files.
                    let entries = entries.filter(|_| few_manifests && live <= MAX_SIZED_FILES);
                    Ok::<_, ConnectorError>((m, live, entries))
                })
                .buffered(MANIFEST_FETCH_CONCURRENCY)
                .try_collect()
                .await?;

        let mut file_count = 0;
        let data: Vec<DataManifest> = counted
            .into_iter()
            .map(|(manifest, live_files, entries)| {
                let first = file_count;
                file_count += live_files;
                DataManifest {
                    manifest,
                    first,
                    live_files,
                    entries: std::sync::Mutex::new(entries),
                    loaded: OnceLock::new(),
                    ruled_out: AtomicBool::new(false),
                }
            })
            .collect();
        debug!(
            table,
            snapshot_id,
            files = file_count,
            manifests = data.len(),
            delete_manifests = deletes.len(),
            "planned Iceberg scan"
        );
        let locks = if deletes.is_empty() { data.len() } else { 1 };
        Ok(Self {
            storage,
            metadata,
            table,
            data,
            deletes,
            loading: (0..locks).map(|_| Mutex::new(())).collect(),
            file_count,
        })
    }

    /// Live data files.
    pub(crate) fn len(&self) -> usize {
        self.file_count
    }

    /// Data manifests with live files.
    pub(crate) fn manifest_count(&self) -> usize {
        self.data.len()
    }

    /// Data manifests that filters ruled out and no scanned file needed.
    pub(crate) fn skipped_manifests(&self) -> usize {
        self.data
            .iter()
            .filter(|m| m.ruled_out.load(Ordering::Relaxed) && m.loaded.get().is_none())
            .count()
    }

    /// The scan partitions of the files, for the scan-parallelism `target`:
    /// by their sizes, if finding those out is cheap.
    ///
    /// Whether it is depends on the manifest list alone, and a manifest that
    /// cannot be read is an error: a node that went on without the sizes
    /// would number the partitions differently from the others (#157).
    pub(crate) async fn splits(&self, target: usize) -> Result<FileSplits, ConnectorError> {
        let sized = (2..=MAX_SIZED_FILES).contains(&self.file_count)
            && self.data.len() <= MAX_SIZED_MANIFESTS;
        if !sized || target <= 1 {
            return Ok(FileSplits::even(self.file_count, target));
        }
        // What the files are is checked when they are needed: filters may
        // rule out the ones that cannot be read.
        let sizes: Vec<Vec<Option<u64>>> = futures::stream::iter(0..self.data.len())
            .map(|at| async move {
                let entries = self.entries(at).await?;
                let sizes = entries.iter().map(|e| e.data_file.file_size_in_bytes);
                let sizes = sizes.collect();
                *self.data[at]
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some(entries);
                Ok::<_, ConnectorError>(sizes)
            })
            .buffered(MANIFEST_FETCH_CONCURRENCY)
            .try_collect()
            .await?;
        let sizes: Option<Vec<u64>> = sizes.into_iter().flatten().collect();
        Ok(match sizes {
            Some(sizes) => FileSplits::by_size(&sizes, target),
            None => FileSplits::even(self.file_count, target),
        })
    }

    /// The entries of data manifest `at`: those read before, which are given
    /// away, or else read now.
    async fn entries(&self, at: usize) -> Result<Vec<ManifestEntry>, ConnectorError> {
        let m = &self.data[at];
        let read = m.entries.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(entries) = read {
            return Ok(entries);
        }
        let entries = read_live(&self.storage, m.manifest.manifest_path.clone()).await?;
        if entries.len() != m.live_files {
            return Err(ConnectorError::ReadError(format!(
                "Iceberg table {}: manifest '{}' has {} live files, but the manifest list says {}",
                self.table,
                m.manifest.manifest_path,
                entries.len(),
                m.live_files
            )));
        }
        Ok(entries)
    }

    /// The data file with this number, or `None` when `rule_out` is true of
    /// its manifest.
    ///
    /// Fails with [`ConnectorError::UnsupportedOperation`] when a manifest
    /// read for it has files Arneb cannot read (deletion vectors, files that
    /// are not Parquet): leaving them out would silently return wrong
    /// results.
    pub(crate) async fn file(
        &self,
        number: usize,
        rule_out: &(dyn Fn(&ManifestFile) -> bool + Sync),
    ) -> Result<Option<PlannedFile>, ConnectorError> {
        // No manifest here is without files, except one that had to be
        // counted; `partition_point` passes over those.
        let at = self.data.partition_point(|m| m.first <= number) - 1;
        let wanted = &self.data[at];
        if rule_out(&wanted.manifest) {
            wanted.ruled_out.store(true, Ordering::Relaxed);
            return Ok(None);
        }
        let planned = |(plan, first): &(Arc<ScanPlan>, usize)| PlannedFile {
            plan: plan.clone(),
            index: first + number - wanted.first,
        };
        if let Some(loaded) = wanted.loaded.get() {
            return Ok(Some(planned(loaded)));
        }
        let lock = if self.deletes.is_empty() { at } else { 0 };
        let _loading = self.loading[lock].lock().await;
        if wanted.loaded.get().is_none() {
            self.load(at, rule_out).await?;
        }
        Ok(wanted.loaded.get().map(planned))
    }

    /// Read data manifest `at`. In a snapshot with deletes, every other one
    /// this scan needs comes with it: a delete file is kept in memory with
    /// the rows that concern the plan's data files, so it should be read for
    /// one plan, not for each manifest.
    async fn load(
        &self,
        at: usize,
        rule_out: &(dyn Fn(&ManifestFile) -> bool + Sync),
    ) -> Result<(), ConnectorError> {
        let chosen: Vec<usize> = if self.deletes.is_empty() {
            vec![at]
        } else {
            let needed = |(i, m): &(usize, &DataManifest)| {
                *i == at || (m.loaded.get().is_none() && !rule_out(&m.manifest))
            };
            let all = self.data.iter().enumerate();
            all.filter(needed).map(|(i, _)| i).collect()
        };
        // Delete manifests are all read: a position delete file may name a
        // data file of another partition.
        let manifests = chosen.iter().map(|&at| Either::Left(at));
        let deletes = self.deletes.iter().map(|m| m.manifest_path.clone());
        let manifests: Vec<_> = manifests.chain(deletes.map(Either::Right)).collect();
        let chosen: Vec<&DataManifest> = chosen.into_iter().map(|at| &self.data[at]).collect();
        let mut entries: Vec<Vec<ManifestEntry>> = futures::stream::iter(manifests)
            .map(|m| async move {
                match m {
                    Either::Left(at) => self.entries(at).await,
                    Either::Right(path) => read_live(&self.storage, path).await,
                }
            })
            .buffered(MANIFEST_FETCH_CONCURRENCY)
            .try_collect()
            .await?;
        let deletes = entries.split_off(chosen.len());
        let deletes = self.live_files(self.deletes.iter().zip(deletes), false)?;
        let data = chosen.iter().map(|m| &m.manifest).zip(entries);
        let data = self.live_files(data, !deletes.is_empty())?;
        debug!(
            table = self.table,
            manifests = chosen.len(),
            files = data.len(),
            delete_files = deletes.len(),
            "read Iceberg manifests"
        );
        let plan = Arc::new(ScanPlan::new(&self.metadata, &self.table, data, deletes)?);
        let mut first = 0;
        for m in chosen {
            // Only set here, under the lock.
            let _ = m.loaded.set((plan.clone(), first));
            first += m.live_files;
        }
        Ok(())
    }

    /// The files of `entries`. Only deletes need their sequence numbers.
    fn live_files<'a>(
        &self,
        manifests: impl Iterator<Item = (&'a ManifestFile, Vec<ManifestEntry>)>,
        has_deletes: bool,
    ) -> Result<Vec<LiveFile>, ConnectorError> {
        let mut files = Vec::new();
        for (manifest, entries) in manifests {
            for entry in entries {
                let sequence_number = entry.sequence_number_in(manifest);
                let file = entry.data_file;
                let is_data = file.content == DataFileContent::Data;
                if is_data != (manifest.content == ManifestContent::Data) {
                    return Err(ConnectorError::ReadError(format!(
                        "Iceberg table {}: manifest '{}' mixes data and delete files",
                        self.table, manifest.manifest_path
                    )));
                }
                if is_data && file.file_format != "PARQUET" {
                    return Err(ConnectorError::UnsupportedOperation(format!(
                        "Iceberg table {}: data file format {} is not supported (only \
                         PARQUET): '{}'",
                        self.table, file.file_format, file.file_path
                    )));
                }
                if sequence_number.is_none() && (has_deletes || !is_data) {
                    return Err(ConnectorError::ReadError(format!(
                        "Iceberg table {}: the manifest gives no sequence number for '{}', so \
                         which delete files apply is unknown",
                        self.table, file.file_path
                    )));
                }
                files.push(LiveFile {
                    spec_id: manifest.partition_spec_id,
                    sequence_number: sequence_number.unwrap_or_default(),
                    file,
                });
            }
        }
        Ok(files)
    }
}

async fn manifest_list(
    storage: &StorageRegistry,
    metadata: &TableMetadata,
    snapshot_id: i64,
    table: &str,
) -> Result<Vec<ManifestFile>, ConnectorError> {
    let snapshot = metadata.snapshot(snapshot_id).ok_or_else(|| {
        ConnectorError::ReadError(format!(
            "Iceberg table {table}: snapshot {snapshot_id} not found in metadata"
        ))
    })?;
    let list = snapshot.manifest_list.as_deref().ok_or_else(|| {
        ConnectorError::UnsupportedOperation(format!(
            "Iceberg table {table}: snapshot {snapshot_id} has no manifest list \
             (legacy v1 inline manifests are not supported)"
        ))
    })?;
    read_manifest_list(&read_object(storage, list).await?)
}

/// The entries of a manifest whose files are part of the snapshot.
async fn read_live(
    storage: &StorageRegistry,
    manifest: String,
) -> Result<Vec<ManifestEntry>, ConnectorError> {
    let mut entries = read_manifest(&read_object(storage, &manifest).await?)?;
    entries.retain(|e| e.status != EntryStatus::Deleted);
    Ok(entries)
}
