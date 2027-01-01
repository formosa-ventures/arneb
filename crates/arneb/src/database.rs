//! A persistent local database: a directory of Parquet files plus a JSON
//! manifest, opened with [`crate::Connection::open`].
//!
//! ```text
//! analytics.arneb/
//!   manifest.json             the committed state: tables, columns, files, views,
//!                             registered files
//!   lock                      held while a connection has the database open
//!   data/<table>-<id>/<n>.parquet
//! ```
//!
//! **Commits.** Every write (`CREATE TABLE`, CTAS, `INSERT`, `DELETE`,
//! `DROP TABLE`, `CREATE VIEW`, `DROP VIEW`, registering a file) first writes its new Parquet
//! file, if any, and syncs it; then writes the next manifest to `manifest.json.tmp`, syncs it, and
//! renames it over `manifest.json`. The rename is the commit: until it, the
//! previous manifest is the database, so a crash leaves either the old
//! state or the new one, never a table without its rows. Files no manifest
//! names (from a write that did not commit, or replaced by a `DELETE` or a
//! `DROP TABLE`) are never read, and are deleted when a writer opens or
//! closes the database. Not sooner: a query of the writer may still be
//! reading them. So a writer kept open for long, rewriting tables again and
//! again (`DELETE ... WHERE` writes the rows that stay as a new file),
//! grows the directory until it is closed or the database is reopened.
//!
//! **Small files.** Every `INSERT` adds a file, so a table filled a few rows
//! at a time would come to have one file per statement. When the last
//! [`SMALL_FILES`] files of a table are all small, the `INSERT` that added
//! the last one also merges files of that run into one, in the same commit
//! and keeping the order of the rows ([`files_to_merge`]). The merged files
//! are then files no manifest names, as above. A merge that fails is logged
//! and left out of the commit: the `INSERT` does not fail because of it.
//!
//! **Concurrency.** One read-write connection at a time, holding an
//! exclusive lock on `lock`; or any number of read-only connections, each
//! holding a shared lock. Opening fails at once, rather than waiting, when
//! the lock is taken. Clones of a connection share its lock. Within the
//! writer, commits are serialized, and each query reads the files of the
//! last committed manifest. `DELETE ... WHERE` reads the rows that stay and
//! then replaces the table's files with them; when another statement (from
//! a clone) changed the table in between, it fails instead of dropping
//! that statement's rows, and can be run again.
//!
//! A read-only connection only reads the lock file. Where there is none
//! and none can be made (a read-only copy of a database that was never
//! opened for writing there), it opens without a lock: nothing can write
//! that database from where it cannot be written.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use arneb_catalog::{TableProvider, TableStatistics, ViewDefinition};
use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::relation_errors::{is_a_table, is_a_view, view_exists, view_not_found};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};

/// The committed state.
const MANIFEST: &str = "manifest.json";
/// The next state, before it is renamed over [`MANIFEST`].
const MANIFEST_TMP: &str = "manifest.json.tmp";
/// Locked while a connection has the database open.
const LOCK: &str = "lock";
/// Where the tables' Parquet files are.
const DATA: &str = "data";
/// What [`Manifest::format`] says.
const FORMAT: &str = "arneb-database";
/// The newest manifest layout this build reads and writes: 2 added views, 3
/// registered files.
const FORMAT_VERSION: u32 = 3;
/// The layout of a database with views and without registered files.
const FORMAT_VERSION_WITHOUT_FILES: u32 = 2;
/// The layout of a database with neither. Builds that only know an older
/// layout would drop what it lacks at their next write, so they must refuse
/// a database that has some; one that has none stays open to them.
const FORMAT_VERSION_WITHOUT_VIEWS: u32 = 1;
/// [`DbTable`]'s property listing the files it was read from (a JSON
/// array of their paths relative to the database): what `DELETE ... WHERE`
/// read, checked when it commits.
const FILES_PROPERTY: &str = "arneb.database.files";

/// How many small files at the end of a table make an `INSERT` merge them.
const SMALL_FILES: usize = 16;
/// A file is small below both of these: a file of either size is worth
/// reading on its own, and rewriting it again would cost more than it saves.
const SMALL_FILE_BYTES: u64 = 8 << 20;
/// As many rows as a row group of the files written here takes.
const SMALL_FILE_ROWS: u64 = 1 << 20;

/// `manifest.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Manifest {
    format: String,
    format_version: u32,
    /// Bumped by every commit.
    version: u64,
    /// The next number for a table directory or a data file.
    next_id: u64,
    tables: BTreeMap<String, TableEntry>,
    /// No name is both here and in `tables`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    views: BTreeMap<String, ViewDefinition>,
    /// Files outside the database registered as tables. No name is both
    /// here and in `tables` or `views`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    files: BTreeMap<String, RegisteredFile>,
}

/// A file registered as a table: where it is, never its rows nor any
/// credentials. Its columns are read from it again in each session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct RegisteredFile {
    /// An absolute path, or an object-store URI.
    pub(crate) path: String,
    pub(crate) format: RegisteredFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum RegisteredFormat {
    Parquet,
    Csv,
}

impl Manifest {
    fn empty() -> Self {
        Self {
            format: FORMAT.to_string(),
            format_version: FORMAT_VERSION_WITHOUT_VIEWS,
            version: 0,
            next_id: 1,
            tables: BTreeMap::new(),
            views: BTreeMap::new(),
            files: BTreeMap::new(),
        }
    }

    /// The table `table`, or why a statement for a table cannot have it.
    fn table(&self, table: &TableReference) -> Result<&TableEntry, ConnectorError> {
        self.tables.get(&table.table).ok_or_else(|| {
            if self.views.contains_key(&table.table) {
                is_a_view(table)
            } else {
                not_found(table)
            }
        })
    }

    /// The layout that holds what this has.
    fn needed_format_version(&self) -> u32 {
        if !self.files.is_empty() {
            FORMAT_VERSION
        } else if !self.views.is_empty() {
            FORMAT_VERSION_WITHOUT_FILES
        } else {
            FORMAT_VERSION_WITHOUT_VIEWS
        }
    }

    /// Fails when a table, a view or a registered file has the name of
    /// `new`.
    fn check_free(&self, new: &TableReference) -> Result<(), ConnectorError> {
        if self.tables.contains_key(&new.table) {
            return Err(exists(new));
        }
        if self.views.contains_key(&new.table) {
            return Err(view_exists(new));
        }
        if self.files.contains_key(&new.table) {
            return Err(exists(new));
        }
        Ok(())
    }

    fn take_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }
}

/// One table in the manifest.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TableEntry {
    /// Its directory under `data/`.
    dir: String,
    columns: Vec<ColumnInfo>,
    /// Its rows, in order.
    files: Vec<DataFile>,
}

impl TableEntry {
    fn rows(&self) -> u64 {
        self.files.iter().map(|f| f.rows).sum()
    }

    /// [`FILES_PROPERTY`]'s value: which files hold the table's rows. A
    /// file's path is never reused, so any change of the rows changes it.
    fn files_token(&self) -> String {
        let paths: Vec<&str> = self.files.iter().map(|f| f.path.as_str()).collect();
        serde_json::to_string(&paths).expect("a list of strings serializes")
    }
}

/// One Parquet file of a table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DataFile {
    /// Relative to the database directory, with `/` separators.
    path: String,
    rows: u64,
    bytes: u64,
}

impl DataFile {
    fn is_small(&self) -> bool {
        self.bytes < SMALL_FILE_BYTES && self.rows < SMALL_FILE_ROWS
    }
}

/// Which files of a table, whose last file is new, to merge into one: a
/// range of adjacent ones, or `None` while fewer than [`SMALL_FILES`] small
/// files end it.
///
/// The range starts at the first file of that run with at most twice the
/// rows of all files after it. So a file that holds most of the run's rows
/// waits until enough rows follow it, and a row is rewritten a number of
/// times that grows with the logarithm of the rows, not with the number of
/// statements. It ends where the merged file would no longer be small, which
/// bounds the work of one statement; the next `INSERT` takes the files after
/// it.
fn files_to_merge(files: &[DataFile]) -> Option<Range<usize>> {
    let run = files.iter().rev().take_while(|f| f.is_small()).count();
    if run < SMALL_FILES {
        return None;
    }
    let mut start = None;
    let mut after = 0;
    for (i, file) in files.iter().enumerate().rev().take(run) {
        if file.rows <= 2 * after {
            start = Some(i);
        }
        after += file.rows;
    }
    // There is one: otherwise each file would have more than twice the rows
    // of all after it, and the first more than a small file can have.
    let start = start?;
    let (mut rows, mut bytes) = (0, 0);
    let count = files[start..]
        .iter()
        .take_while(|file| {
            let room = rows < SMALL_FILE_ROWS && bytes < SMALL_FILE_BYTES;
            rows += file.rows;
            bytes += file.bytes;
            room
        })
        .count();
    Some(start..start + count)
}

/// An open database.
pub(crate) struct Database {
    /// Absolute.
    dir: PathBuf,
    read_only: bool,
    /// Holds the lock while open; `None` for a read-only open where no
    /// lock file is, nor can be made.
    _lock: Option<File>,
    /// The last committed manifest. Writes hold it from start to commit.
    state: Mutex<Manifest>,
    /// Fails the next commit after the new manifest is written and before
    /// it is renamed: a crash at the worst moment.
    #[cfg(test)]
    pub(crate) fail_next_commit: std::sync::atomic::AtomicBool,
    /// Fails the next data file midway through writing it.
    #[cfg(test)]
    pub(crate) fail_next_write_file: std::sync::atomic::AtomicBool,
    /// Runs once at the start of the next `replace_rows`, after the rows
    /// that stay were read: another clone's write landing at that moment.
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    pub(crate) before_next_replace: Mutex<Option<Box<dyn FnOnce(&Database) + Send>>>,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database")
            .field("dir", &self.dir)
            .field("read_only", &self.read_only)
            .finish_non_exhaustive()
    }
}

impl Database {
    /// Opens the database in the directory `path`, creating it (read-write
    /// only) when nothing is there.
    pub(crate) fn open(path: &Path, read_only: bool) -> Result<Self, String> {
        let shown = path.display();
        if let Ok(absolute) = std::path::absolute(path) {
            addressable(&absolute)?;
        }
        match fs::metadata(path) {
            Ok(meta) if !meta.is_dir() => {
                return Err(format!(
                    "{shown} is a file; an Arneb database is a directory"
                ))
            }
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {
                if read_only {
                    return Err(format!("no database at {shown}"));
                }
                fs::create_dir_all(path).map_err(|e| format!("cannot create {shown}: {e}"))?;
            }
            Err(e) => return Err(format!("cannot open {shown}: {e}")),
        }
        let dir = fs::canonicalize(path).map_err(|e| format!("cannot open {shown}: {e}"))?;
        // Again, through any symbolic link.
        addressable(&dir)?;
        let manifest_path = dir.join(MANIFEST);
        // Refuse to take over a directory that holds something else.
        if !manifest_path.exists() {
            let foreign = fs::read_dir(&dir)
                .map_err(|e| format!("cannot open {shown}: {e}"))?
                .filter_map(|entry| entry.ok())
                .any(|entry| {
                    let name = entry.file_name();
                    name != LOCK && name != MANIFEST_TMP
                });
            if foreign {
                return Err(format!(
                    "{shown} is not an Arneb database: it has no {MANIFEST} and is not empty"
                ));
            }
            if read_only {
                return Err(format!("no database at {shown}"));
            }
        }

        let lock = open_lock(&dir.join(LOCK), read_only)
            .map_err(|e| format!("cannot open {shown}: {e}"))?;
        let locked = match &lock {
            None => Ok(()),
            Some(lock) if read_only => lock.try_lock_shared(),
            Some(lock) => lock.try_lock(),
        };
        match locked {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(if read_only {
                    format!(
                        "database {shown} is locked: a read-write connection has it open \
                         (one writer, or any number of read-only connections, at a time)"
                    )
                } else {
                    format!(
                        "database {shown} is locked: another connection or process has it \
                         open (one writer, or any number of read-only connections, at a time)"
                    )
                })
            }
            Err(fs::TryLockError::Error(e)) => {
                return Err(format!("cannot lock database {shown}: {e}"))
            }
        }

        let manifest = match fs::read(&manifest_path) {
            Ok(bytes) => {
                let manifest: Manifest = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("{shown}: {MANIFEST} is not valid: {e}"))?;
                if manifest.format != FORMAT {
                    return Err(format!(
                        "{shown} is not an Arneb database: {MANIFEST} has format {:?}",
                        manifest.format
                    ));
                }
                if manifest.format_version > FORMAT_VERSION {
                    return Err(format!(
                        "{shown} was written by a newer Arneb (database format {}; this \
                         build reads up to {FORMAT_VERSION})",
                        manifest.format_version
                    ));
                }
                if manifest.format_version < FORMAT_VERSION_WITHOUT_VIEWS {
                    return Err(format!(
                        "{shown}: {MANIFEST} has an unknown database format {}",
                        manifest.format_version
                    ));
                }
                manifest
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // A new database (checked above that it may be created).
                let manifest = Manifest::empty();
                write_manifest(&dir, &manifest, false)
                    .map_err(|e| format!("cannot create database {shown}: {e}"))?;
                manifest
            }
            Err(e) => return Err(format!("cannot read {shown}/{MANIFEST}: {e}")),
        };

        let db = Self {
            dir,
            read_only,
            _lock: lock,
            state: Mutex::new(manifest),
            #[cfg(test)]
            fail_next_commit: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_next_write_file: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            before_next_replace: Mutex::new(None),
        };
        if !read_only {
            db.sweep();
        }
        Ok(db)
    }

    fn state(&self) -> MutexGuard<'_, Manifest> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The directory, absolute.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// The last committed manifest's version.
    #[cfg(test)]
    pub(crate) fn version(&self) -> u64 {
        self.state().version
    }

    /// The names of its tables, views and registered files.
    pub(crate) fn table_names(&self) -> Vec<String> {
        let state = self.state();
        state
            .tables
            .keys()
            .chain(state.views.keys())
            .chain(state.files.keys())
            .cloned()
            .collect()
    }

    pub(crate) fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// The file registered as `name`, as last committed.
    pub(crate) fn file(&self, name: &str) -> Option<RegisteredFile> {
        self.state().files.get(name).cloned()
    }

    /// Keeps `file` registered as `name`, in place of any file that was.
    pub(crate) fn register_file(
        &self,
        name: &str,
        file: RegisteredFile,
    ) -> Result<(), ConnectorError> {
        self.write_if_changed(|_, manifest| {
            if manifest.files.get(name) == Some(&file) {
                return Ok(((), false));
            }
            manifest.files.remove(name);
            manifest.check_free(&TableReference::table(name))?;
            manifest.files.insert(name.to_string(), file);
            Ok(((), true))
        })
    }

    /// Forgets the file registered as `name`; the file itself stays.
    pub(crate) fn unregister_file(&self, name: &TableReference) -> Result<(), ConnectorError> {
        self.write(|_, manifest| {
            manifest
                .files
                .remove(&name.table)
                .map(|_| ())
                .ok_or_else(|| not_found(name))
        })
    }

    pub(crate) fn has_view(&self, name: &str) -> bool {
        self.state().views.contains_key(name)
    }

    /// The view `name` as last committed.
    pub(crate) fn view(&self, name: &str) -> Option<Arc<ViewDefinition>> {
        self.state().views.get(name).cloned().map(Arc::new)
    }

    pub(crate) fn views(&self) -> HashMap<String, Arc<ViewDefinition>> {
        self.state()
            .views
            .iter()
            .map(|(name, view)| (name.clone(), Arc::new(view.clone())))
            .collect()
    }

    pub(crate) fn has_table(&self, name: &str) -> bool {
        self.state().tables.contains_key(name)
    }

    /// The table `name` as last committed.
    pub(crate) fn table(&self, name: &str) -> Option<Arc<DbTable>> {
        let state = self.state();
        let entry = state.tables.get(name)?;
        Some(Arc::new(DbTable {
            files: entry.files_token(),
            columns: entry.columns.clone(),
            uris: entry
                .files
                .iter()
                .map(|f| self.dir.join(&f.path).to_string_lossy().into_owned())
                .collect(),
            rows: entry.rows(),
            bytes: entry.files.iter().map(|f| f.bytes).sum(),
        }))
    }

    /// Deletes what no manifest names: a manifest that was never renamed,
    /// and data files and table directories of writes that did not commit
    /// or that later writes replaced. Best effort: what cannot be deleted
    /// now is tried again next time.
    fn sweep(&self) {
        let _ = fs::remove_file(self.dir.join(MANIFEST_TMP));
        let state = self.state();
        let dirs: HashSet<&str> = state.tables.values().map(|t| t.dir.as_str()).collect();
        let files: HashSet<&str> = state
            .tables
            .values()
            .flat_map(|t| t.files.iter().map(|f| f.path.as_str()))
            .collect();
        let Ok(entries) = fs::read_dir(self.dir.join(DATA)) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let path = entry.path();
            if !dirs.contains(name.as_str()) {
                let _ = if path.is_dir() {
                    fs::remove_dir_all(&path)
                } else {
                    fs::remove_file(&path)
                };
                continue;
            }
            let Ok(table_files) = fs::read_dir(&path) else {
                continue;
            };
            for file in table_files.flatten() {
                let relative = format!("{DATA}/{name}/{}", file.file_name().to_string_lossy());
                if !files.contains(relative.as_str()) {
                    let _ = fs::remove_file(file.path());
                }
            }
        }
    }

    /// Runs `change` on a copy of the manifest and commits the copy; the
    /// committed manifest is unchanged when either fails.
    fn write<T>(
        &self,
        change: impl FnOnce(&Self, &mut Manifest) -> Result<T, ConnectorError>,
    ) -> Result<T, ConnectorError> {
        self.write_if_changed(|db, manifest| change(db, manifest).map(|out| (out, true)))
    }

    /// [`Self::write`], committing only when `change` says it changed the
    /// copy.
    fn write_if_changed<T>(
        &self,
        change: impl FnOnce(&Self, &mut Manifest) -> Result<(T, bool), ConnectorError>,
    ) -> Result<T, ConnectorError> {
        if self.read_only {
            return Err(ConnectorError::ReadOnly(format!(
                "database {} is open read-only",
                self.dir.display()
            )));
        }
        let mut state = self.state();
        let mut next = state.clone();
        let (out, changed) = change(self, &mut next)?;
        if !changed {
            return Ok(out);
        }
        next.version += 1;
        next.format_version = next.needed_format_version();
        #[cfg(test)]
        let fail = self
            .fail_next_commit
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        #[cfg(not(test))]
        let fail = false;
        write_manifest(&self.dir, &next, fail)
            .map_err(|e| ConnectorError::WriteError(format!("committing the database: {e}")))?;
        *state = next;
        Ok(out)
    }

    /// Writes `batches` as a new data file of the table in `dir` and
    /// returns it, or `None` when they have no rows.
    fn write_file(
        &self,
        manifest: &mut Manifest,
        table: &str,
        dir: &str,
        columns: &[ColumnInfo],
        batches: Vec<RecordBatch>,
    ) -> Result<Option<DataFile>, ConnectorError> {
        let batches = conform(table, columns, batches)?;
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        if rows == 0 {
            return Ok(None);
        }
        self.write_rows(manifest, dir, columns, batches.into_iter().map(Ok))
            .map(Some)
    }

    /// Writes `batches`, which have the columns' Arrow schema, as a new data
    /// file of the table in `dir`, and syncs it. On failure it leaves no
    /// file.
    fn write_rows(
        &self,
        manifest: &mut Manifest,
        dir: &str,
        columns: &[ColumnInfo],
        batches: impl Iterator<Item = Result<RecordBatch, ConnectorError>>,
    ) -> Result<DataFile, ConnectorError> {
        let relative = format!("{DATA}/{dir}/{}.parquet", manifest.take_id());
        let written = self.write_rows_to(&relative, columns, batches);
        if written.is_err() {
            self.discard(&relative);
        }
        written
    }

    /// Deletes the data file `relative`, which no manifest names. Best
    /// effort: the next [`Self::sweep`] deletes it otherwise.
    fn discard(&self, relative: &str) {
        let _ = fs::remove_file(self.dir.join(relative));
    }

    /// [`Self::write_rows`] to the file `relative`, which a failure leaves
    /// partly written.
    fn write_rows_to(
        &self,
        relative: &str,
        columns: &[ColumnInfo],
        batches: impl Iterator<Item = Result<RecordBatch, ConnectorError>>,
    ) -> Result<DataFile, ConnectorError> {
        let path = self.dir.join(relative);
        let failed = |e: &dyn std::fmt::Display| {
            ConnectorError::WriteError(format!("writing {}: {e}", path.display()))
        };
        let parent = path.parent().expect("a data file is in a directory");
        if !parent.exists() {
            fs::create_dir_all(parent).map_err(|e| failed(&e))?;
            // Make the new table directory's entry in `data/` (and
            // `data/`'s own, when it is new too) durable before the
            // manifest names a file in it.
            let data = self.dir.join(DATA);
            sync_dir(&data);
            sync_dir(&self.dir);
        }
        let file = File::create(&path).map_err(|e| failed(&e))?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let schema = arneb_execution::column_info_to_arrow_schema(columns);
        let mut writer =
            ArrowWriter::try_new(file, schema, Some(properties)).map_err(|e| failed(&e))?;
        let mut rows = 0;
        for batch in batches {
            let batch = batch?;
            rows += batch.num_rows() as u64;
            writer.write(&batch).map_err(|e| failed(&e))?;
        }
        #[cfg(test)]
        if self
            .fail_next_write_file
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            writer.flush().map_err(|e| failed(&e))?;
            return Err(failed(&"simulated failure while writing"));
        }
        let file = writer.into_inner().map_err(|e| failed(&e))?;
        file.sync_all().map_err(|e| failed(&e))?;
        sync_dir(parent);
        let bytes = fs::metadata(&path).map_err(|e| failed(&e))?.len();
        Ok(DataFile {
            path: relative.to_string(),
            rows,
            bytes,
        })
    }

    /// Merges the small files at the end of `table`, if there are enough of
    /// them, in `manifest`. On failure the table keeps its files.
    fn merge_small_files(&self, manifest: &mut Manifest, table: &str) {
        let Some(entry) = manifest.tables.get(table) else {
            return;
        };
        let Some(range) = files_to_merge(&entry.files) else {
            return;
        };
        let (dir, columns) = (entry.dir.clone(), entry.columns.clone());
        let files = entry.files[range.clone()].to_vec();
        let expected: u64 = files.iter().map(|f| f.rows).sum();
        let schema = arneb_execution::column_info_to_arrow_schema(&columns);
        let batches = files
            .iter()
            .flat_map(|file| read_rows(&self.dir.join(&file.path), &schema));
        let merged = self
            .write_rows(manifest, &dir, &columns, batches)
            .and_then(|merged| {
                if merged.rows == expected {
                    return Ok(merged);
                }
                self.discard(&merged.path);
                Err(ConnectorError::ReadError(format!(
                    "the files have {} rows, the manifest says {expected}",
                    merged.rows
                )))
            });
        match merged {
            Ok(merged) => {
                let entry = manifest.tables.get_mut(table).expect("read above");
                entry.files.splice(range, [merged]);
            }
            Err(error) => tracing::warn!(
                database = %self.dir.display(),
                table,
                %error,
                "could not merge the table's small files; it keeps them"
            ),
        }
    }

    /// A new table's entry, with a directory of its own.
    fn new_entry(manifest: &mut Manifest, name: &str, columns: &[ColumnInfo]) -> TableEntry {
        let readable: String = name
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .take(40)
            .collect();
        TableEntry {
            dir: format!("{readable}-{}", manifest.take_id()),
            columns: columns.to_vec(),
            files: Vec::new(),
        }
    }
}

impl Drop for Database {
    /// Deletes the files the session's writes replaced, now that no query
    /// of this connection can still be reading them.
    fn drop(&mut self) {
        if !self.read_only {
            self.sweep();
        }
    }
}

fn exists(table: &TableReference) -> ConnectorError {
    ConnectorError::TableAlreadyExists(format!("table '{}' already exists", table.table))
}

fn not_found(table: &TableReference) -> ConnectorError {
    ConnectorError::TableNotFound(format!("table '{}' not found", table.table))
}

impl Database {
    pub(crate) fn create_table(
        &self,
        table: &TableReference,
        columns: &[ColumnInfo],
    ) -> Result<(), ConnectorError> {
        self.create_table_with_rows(table, columns, Vec::new())
            .map(|_| ())
    }

    pub(crate) fn create_table_with_rows(
        &self,
        table: &TableReference,
        columns: &[ColumnInfo],
        batches: Vec<RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        self.write(|db, manifest| {
            manifest.check_free(table)?;
            let mut entry = Self::new_entry(manifest, &table.table, columns);
            let mut rows = 0;
            if let Some(file) =
                db.write_file(manifest, &table.table, &entry.dir, columns, batches)?
            {
                rows = file.rows;
                entry.files.push(file);
            }
            manifest.tables.insert(table.table.clone(), entry);
            Ok(rows)
        })
    }

    pub(crate) fn drop_table(&self, table: &TableReference) -> Result<(), ConnectorError> {
        self.write(|_, manifest| {
            manifest.table(table)?;
            manifest.tables.remove(&table.table);
            Ok(())
        })
    }

    pub(crate) fn create_view(
        &self,
        name: &TableReference,
        view: ViewDefinition,
        or_replace: bool,
    ) -> Result<(), ConnectorError> {
        self.write(|_, manifest| {
            if !(or_replace && manifest.views.contains_key(&name.table)) {
                manifest.check_free(name)?;
            }
            manifest.views.insert(name.table.clone(), view);
            Ok(())
        })
    }

    pub(crate) fn drop_view(&self, name: &TableReference) -> Result<(), ConnectorError> {
        self.write(|_, manifest| {
            if manifest.tables.contains_key(&name.table) {
                return Err(is_a_table(name));
            }
            manifest
                .views
                .remove(&name.table)
                .map(|_| ())
                .ok_or_else(|| view_not_found(name))
        })
    }

    pub(crate) fn insert_into(
        &self,
        table: &TableReference,
        batches: Vec<RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        self.write(|db, manifest| {
            let entry = manifest.table(table)?;
            let (dir, columns) = (entry.dir.clone(), entry.columns.clone());
            let Some(file) = db.write_file(manifest, &table.table, &dir, &columns, batches)? else {
                return Ok(0);
            };
            let rows = file.rows;
            manifest
                .tables
                .get_mut(&table.table)
                .expect("checked above")
                .files
                .push(file);
            db.merge_small_files(manifest, &table.table);
            Ok(rows)
        })
    }

    /// Deletes every row (the predicate is applied by the engine, which
    /// calls [`Self::replace_rows`] with the rows that stay).
    pub(crate) fn delete_all(&self, table: &TableReference) -> Result<u64, ConnectorError> {
        self.replace(table, None, Vec::new())
    }

    /// Replaces the rows of `table` with `batches`, the rows that stay of
    /// those read by the scan whose planned properties are `read`; returns
    /// how many fewer rows it has. Fails when the table's files are no
    /// longer those the scan read: another write changed it since, and
    /// replacing its rows would lose that write's.
    pub(crate) fn replace_rows(
        &self,
        table: &TableReference,
        read: &HashMap<String, String>,
        batches: Vec<RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        #[cfg(test)]
        if let Some(hook) = self
            .before_next_replace
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            hook(self);
        }
        let read = read.get(FILES_PROPERTY).ok_or_else(|| {
            ConnectorError::WriteError(format!(
                "table {}: cannot tell which rows the statement read",
                table.table
            ))
        })?;
        self.replace(table, Some(read), batches)
    }

    /// Replaces the rows of `table` with `batches`, first checking, with
    /// `read`, that the table still has the files they were read from.
    /// Commits nothing when no row goes.
    fn replace(
        &self,
        table: &TableReference,
        read: Option<&str>,
        batches: Vec<RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        self.write_if_changed(|db, manifest| {
            let entry = manifest.table(table)?;
            if read.is_some_and(|read| read != entry.files_token()) {
                return Err(ConnectorError::WriteError(format!(
                    "table {} changed while the statement was reading it (another \
                     statement on this connection wrote it); nothing was changed, run \
                     the statement again",
                    table.table
                )));
            }
            let before = entry.rows();
            // The rows that stay are some of those read, which are the
            // table's (checked above, or none at all): as many means none
            // goes.
            let kept: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
            if kept == before {
                return Ok((0, false));
            }
            let (dir, columns) = (entry.dir.clone(), entry.columns.clone());
            let file = db.write_file(manifest, &table.table, &dir, &columns, batches)?;
            let kept = file.as_ref().map_or(0, |f| f.rows);
            manifest
                .tables
                .get_mut(&table.table)
                .expect("checked above")
                .files = file.into_iter().collect();
            Ok((before.saturating_sub(kept), true))
        })
    }
}

/// `batches` with the table's Arrow schema, casting a column whose type
/// differs.
fn conform(
    table: &str,
    columns: &[ColumnInfo],
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ConnectorError> {
    let schema = arneb_execution::column_info_to_arrow_schema(columns);
    batches
        .into_iter()
        .map(|batch| {
            if batch.num_columns() != columns.len() {
                return Err(ConnectorError::WriteError(format!(
                    "table {table} has {} columns, the rows {}",
                    columns.len(),
                    batch.num_columns()
                )));
            }
            let arrays = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(array, field)| {
                    if array.data_type() == field.data_type() {
                        Ok(Arc::clone(array))
                    } else {
                        arrow::compute::cast(array, field.data_type())
                    }
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| ConnectorError::WriteError(format!("table {table}: {e}")))?;
            RecordBatch::try_new(Arc::clone(&schema), arrays)
                .map_err(|e| ConnectorError::WriteError(format!("table {table}: {e}")))
        })
        .collect()
}

/// The rows of the data file `path`, which must have the types of `schema`.
fn read_rows(
    path: &Path,
    schema: &SchemaRef,
) -> Box<dyn Iterator<Item = Result<RecordBatch, ConnectorError>>> {
    let shown = path.display().to_string();
    let failed = move |e: String| ConnectorError::ReadError(format!("reading {shown}: {e}"));
    let reader = File::open(path)
        .map_err(|e| e.to_string())
        .and_then(|file| {
            ParquetRecordBatchReaderBuilder::try_new(file)
                .and_then(|builder| builder.build())
                .map_err(|e| e.to_string())
        });
    let reader = match reader {
        Ok(reader) => reader,
        Err(e) => return Box::new(std::iter::once(Err(failed(e)))),
    };
    let schema = Arc::clone(schema);
    Box::new(reader.map(move |batch| {
        batch
            .and_then(|batch| RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec()))
            .map_err(|e| failed(e.to_string()))
    }))
}

/// Writes `manifest` to [`MANIFEST_TMP`], syncs it and renames it over
/// [`MANIFEST`]. With `fail`, stops before the rename, as a crash there
/// would.
fn write_manifest(dir: &Path, manifest: &Manifest, fail: bool) -> std::io::Result<()> {
    let tmp = dir.join(MANIFEST_TMP);
    let mut bytes = serde_json::to_vec_pretty(manifest).map_err(std::io::Error::other)?;
    bytes.push(b'\n');
    let mut file = File::create(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    if fail {
        return Err(std::io::Error::other("simulated crash before the commit"));
    }
    fs::rename(&tmp, dir.join(MANIFEST))?;
    sync_dir(dir);
    Ok(())
}

/// Fails when the tables' files under `dir` could not be read: the file
/// reader (`object_store`) takes no control character (a newline, a tab)
/// in a path, nor a path that is not UTF-8, nor on Windows one without a
/// drive.
fn addressable(dir: &Path) -> Result<(), String> {
    let shown = dir.display();
    let Some(text) = dir.to_str() else {
        return Err(format!(
            "a database path must be valid UTF-8, and {shown} is not"
        ));
    };
    match text.chars().find(char::is_ascii_control) {
        Some(c) => Err(format!(
            "a database path cannot hold {c:?}, and {shown:?} does: its tables' files \
             could not be read. Choose another directory"
        )),
        None if cfg!(windows) => arneb_connectors::StorageUri::parse(text)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        None => Ok(()),
    }
}

/// Opens the lock file: for a writer, creating it; for a reader, only
/// reading it, so a database on a read-only mount or in a directory the
/// user may only read can be opened. A reader that finds no lock file
/// makes one when it can, and otherwise opens without one.
fn open_lock(path: &Path, read_only: bool) -> std::io::Result<Option<File>> {
    let create = || {
        fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)
    };
    if !read_only {
        return create().map(Some);
    }
    match File::open(path) {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(create().ok()),
        Err(e) => Err(e),
    }
}

/// Makes a directory's new entries durable (Unix); best effort.
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(dir) = File::open(dir) {
        let _ = dir.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

/// A database table as last committed: its columns, read from its Parquet
/// files by the files connector.
#[derive(Debug)]
pub(crate) struct DbTable {
    /// [`FILES_PROPERTY`]'s value.
    files: String,
    columns: Vec<ColumnInfo>,
    uris: Vec<String>,
    rows: u64,
    bytes: u64,
}

impl TableProvider for DbTable {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn properties(&self) -> HashMap<String, String> {
        let mut properties = arneb_connectors::files::parquet_files_properties(&self.uris);
        properties.insert(FILES_PROPERTY.to_string(), self.files.clone());
        properties
    }

    fn statistics(&self) -> Option<TableStatistics> {
        Some(TableStatistics {
            row_count: Some(self.rows),
            size_bytes: Some(self.bytes),
            columns: Default::default(),
        })
    }

    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use arneb_common::types::{ColumnInfo, DataType};

    use super::{
        files_to_merge, DataFile, Manifest, SMALL_FILES, SMALL_FILE_BYTES, SMALL_FILE_ROWS,
    };
    use crate::Connection;

    async fn count(conn: &Connection, table: &str) -> Option<i64> {
        let result = conn
            .sql(&format!("SELECT count(*) FROM {table}"))
            .await
            .ok()?;
        let batch = &result.batches()[0];
        Some(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .value(0),
        )
    }

    fn fail_next_commit(conn: &Connection) {
        let db = conn.inner.tables.db.as_ref().unwrap();
        db.fail_next_commit.store(true, Ordering::SeqCst);
    }

    fn version(conn: &Connection) -> u64 {
        conn.inner.tables.db.as_ref().unwrap().version()
    }

    /// A crash after the new data file is written and before the manifest
    /// is renamed: the statement fails, and the database is as before, in
    /// this session and after a reopen.
    #[tokio::test]
    async fn a_failed_commit_leaves_the_previous_state() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        let conn = Connection::open(&path).unwrap();
        conn.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1), (2)) AS v(x)")
            .await
            .unwrap();
        let committed = version(&conn);

        for statement in [
            "INSERT INTO t VALUES (3)",
            "DELETE FROM t WHERE x = 1",
            "DELETE FROM t",
            "DROP TABLE t",
            "CREATE TABLE u AS SELECT 1 AS y",
            "CREATE TABLE v (z INTEGER)",
            "CREATE VIEW v AS SELECT 1 AS z",
        ] {
            fail_next_commit(&conn);
            let err = conn.sql(statement).await.unwrap_err().to_string();
            assert!(err.contains("simulated crash"), "{statement}: {err}");
            assert_eq!(version(&conn), committed, "{statement}");
            assert_eq!(count(&conn, "t").await, Some(2), "{statement}");
            assert_eq!(count(&conn, "u").await, None, "{statement}");
            assert_eq!(count(&conn, "v").await, None, "{statement}");
        }
        // The failed writes left their files and the unrenamed manifest.
        assert!(path.join(super::MANIFEST_TMP).exists());

        // A crash would not run the sweep on close: leave the connection's
        // files where they are by reopening from a copy taken now.
        let crashed = tmp.path().join("crashed");
        copy_dir(&path, &crashed);
        drop(conn);
        for dir in [&path, &crashed] {
            let conn = Connection::open(dir).unwrap();
            assert_eq!(conn.tables().await, vec!["t"]);
            assert_eq!(count(&conn, "t").await, Some(2));
            assert!(!dir.join(super::MANIFEST_TMP).exists());
            // Writes go on from the committed state.
            conn.sql("INSERT INTO t VALUES (3)").await.unwrap();
            assert_eq!(count(&conn, "t").await, Some(3));
        }
    }

    /// A database takes the oldest format version that holds what it has,
    /// so that builds which would drop something refuse it and others do
    /// not. The path kept is absolute, and registering it again is no write.
    #[tokio::test]
    async fn the_format_version_follows_what_the_database_has() {
        let tmp = tempfile::tempdir().unwrap();
        let conn = Connection::open(tmp.path().join("db")).unwrap();
        let on_disk = || -> Manifest {
            let path = tmp.path().join("db").join(super::MANIFEST);
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
        };
        assert_eq!(on_disk().format_version, 1);
        conn.sql("CREATE VIEW v AS SELECT 1 AS x").await.unwrap();
        assert_eq!(on_disk().format_version, 2);
        // Relative to this crate, where tests run.
        conn.sql("COPY (SELECT 1 AS x) TO 'target-registered.csv'")
            .await
            .unwrap();
        let registered = conn.register_csv("t", "target-registered.csv").await;
        let committed = version(&conn);
        let again = conn.register_csv("t", "target-registered.csv").await;
        std::fs::remove_file("target-registered.csv").unwrap();
        registered.unwrap();
        again.unwrap();
        assert_eq!(version(&conn), committed);
        let manifest = on_disk();
        assert_eq!(manifest.format_version, 3);
        let path = std::path::Path::new(&manifest.files["t"].path);
        assert!(path.is_absolute(), "{}", path.display());
        conn.sql("DROP TABLE t").await.unwrap();
        assert_eq!(on_disk().format_version, 2);
    }

    /// A registration that does not reach the disk is not in the session
    /// either.
    #[tokio::test]
    async fn a_registration_that_fails_to_commit_is_undone() {
        let tmp = tempfile::tempdir().unwrap();
        let csv = tmp.path().join("t.csv");
        std::fs::write(&csv, "x\n1\n").unwrap();
        let conn = Connection::open(tmp.path().join("db")).unwrap();
        fail_next_commit(&conn);
        let csv = csv.to_str().unwrap();
        assert!(conn.register_csv("t", csv).await.is_err());
        assert!(conn.tables().await.is_empty());
        conn.register_csv("t", csv).await.unwrap();
        fail_next_commit(&conn);
        assert!(conn.sql("DROP TABLE t").await.is_err());
        assert_eq!(count(&conn, "t").await, Some(1));
    }

    fn file(rows: u64, bytes: u64) -> DataFile {
        DataFile {
            path: String::new(),
            rows,
            bytes,
        }
    }

    /// Inserts of `rows` each into an empty table, merging as `insert_into`
    /// does: the files left, and how many rows were rewritten.
    fn insert_all(rows: impl Iterator<Item = u64>) -> (Vec<DataFile>, u64) {
        let mut files: Vec<DataFile> = Vec::new();
        let mut rewritten = 0;
        for rows in rows {
            files.push(file(rows, rows * 8));
            if let Some(range) = files_to_merge(&files) {
                assert!(range.len() > 1, "{range:?}");
                let rows = files[range.clone()].iter().map(|f| f.rows).sum();
                rewritten += rows;
                files.splice(range, [file(rows, rows * 8)]);
            }
        }
        (files, rewritten)
    }

    #[test]
    fn few_small_files_are_left_alone() {
        assert_eq!(files_to_merge(&vec![file(1, 500); SMALL_FILES - 1]), None);
        assert_eq!(
            files_to_merge(&vec![file(1, 500); SMALL_FILES]),
            Some(0..SMALL_FILES)
        );
        // A large file, by size or by rows, ends the run.
        for large in [file(1, SMALL_FILE_BYTES), file(SMALL_FILE_ROWS, 500)] {
            let mut files = vec![file(1, 500); SMALL_FILES + 5];
            files[6] = large;
            assert_eq!(files_to_merge(&files), None);
            files.push(file(1, 500));
            files.push(file(1, 500));
            assert_eq!(files_to_merge(&files), Some(7..files.len()));
        }
    }

    /// However large the inserts, the files stay few and a row is rewritten
    /// few times.
    #[test]
    fn repeated_inserts_keep_few_files_and_rewrite_little() {
        let growing = (0..20_000).map(|i| i % 97 + 1);
        let shrinking = (0..21).rev().map(|i| (1 << i) - 1).filter(|n| *n > 0);
        for inserts in [
            vec![1; 100_000],
            growing.collect(),
            shrinking.cycle().take(2_000).collect::<Vec<u64>>(),
            vec![SMALL_FILE_ROWS - 1; 100],
        ] {
            let total: u64 = inserts.iter().sum();
            let (files, rewritten) = insert_all(inserts.into_iter());
            assert_eq!(files.iter().map(|f| f.rows).sum::<u64>(), total);
            let large = files.iter().filter(|f| !f.is_small()).count();
            assert!(files.len() - large < SMALL_FILES * (large + 1), "{files:?}");
            assert!(files.iter().all(|f| f.rows < 2 * SMALL_FILE_ROWS));
            assert!(rewritten < total * 12, "{rewritten} of {total}");
        }
    }

    /// A database from before files were merged: each insert merges up to a
    /// file's worth, until the run is short.
    #[test]
    fn a_long_run_is_merged_in_steps() {
        let mut files = vec![file(SMALL_FILE_ROWS / 4, 500); 1_000];
        assert_eq!(files_to_merge(&files), Some(0..4));
        let mut inserts = 0;
        while let Some(range) = files_to_merge(&files) {
            let rows = files[range.clone()].iter().map(|f| f.rows).sum();
            files.splice(range, [file(rows, 500)]);
            files.push(file(1, 500));
            inserts += 1;
        }
        assert!(inserts < 400, "{inserts}");
        assert!(files.len() < 300, "{}", files.len());
    }

    /// A file that cannot be read does not fail the insert that would have
    /// merged it.
    #[tokio::test]
    async fn an_insert_survives_a_merge_that_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        let conn = Connection::open(&path).unwrap();
        conn.sql("CREATE TABLE t (x INTEGER)").await.unwrap();
        for i in 1..SMALL_FILES {
            conn.sql(&format!("INSERT INTO t VALUES ({i})"))
                .await
                .unwrap();
        }
        let files = || {
            let db = conn.inner.tables.db.as_ref().unwrap();
            let files = db.state().tables["t"].files.clone();
            files
        };
        let broken = path.join(&files()[3].path);
        let good = std::fs::read(&broken).unwrap();
        std::fs::write(&broken, b"not parquet").unwrap();
        conn.sql("INSERT INTO t VALUES (100)").await.unwrap();
        assert_eq!(files().len(), SMALL_FILES);
        // The merge wrote the rows of the files before the damaged one; what
        // it wrote is gone.
        let on_disk = || {
            let dir = broken.parent().unwrap();
            std::fs::read_dir(dir).unwrap().count()
        };
        assert_eq!(on_disk(), SMALL_FILES);

        std::fs::write(&broken, good).unwrap();
        assert_eq!(count(&conn, "t").await, Some(SMALL_FILES as i64));
        // The next one merges them.
        conn.sql("INSERT INTO t VALUES (101)").await.unwrap();
        assert_eq!(files().len(), 1);
        assert_eq!(count(&conn, "t").await, Some(SMALL_FILES as i64 + 1));
    }

    /// The columns of `every_type` in `tests/fixtures/manifest-v1.json`:
    /// one of each [`DataType`] variant.
    fn every_type() -> Vec<ColumnInfo> {
        use arneb_common::types::TimeUnit;
        let column = |name: &str, data_type: DataType, nullable: bool| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable,
        };
        vec![
            column("n", DataType::Null, true),
            column("b", DataType::Boolean, true),
            column("i8", DataType::Int8, true),
            column("i16", DataType::Int16, true),
            column("i32", DataType::Int32, false),
            column("i64", DataType::Int64, true),
            column("f32", DataType::Float32, true),
            column("f64", DataType::Float64, true),
            column(
                "d128",
                DataType::Decimal128 {
                    precision: 20,
                    scale: 4,
                },
                true,
            ),
            column(
                "d64",
                DataType::Decimal64 {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            column("s", DataType::Utf8, true),
            column("c", DataType::Char(3), true),
            column("ls", DataType::LargeUtf8, true),
            column("bin", DataType::Binary, true),
            column("d", DataType::Date32, true),
            column(
                "ts",
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: None,
                },
                true,
            ),
            column(
                "tstz",
                DataType::Timestamp {
                    unit: TimeUnit::Nanosecond,
                    timezone: Some("UTC".to_string()),
                },
                true,
            ),
            column("l", DataType::List(Box::new(DataType::Int64)), true),
            column(
                "m",
                DataType::Map(Box::new(DataType::Utf8), Box::new(DataType::Float64)),
                true,
            ),
            column(
                "st",
                DataType::Struct(vec![
                    ("a".to_string(), DataType::Int32),
                    ("b".to_string(), DataType::List(Box::new(DataType::Utf8))),
                ]),
                true,
            ),
        ]
    }

    /// A version-1 manifest as an earlier build wrote it, checked in: the
    /// columns' types are stored through their serde names, so renaming or
    /// reshaping a [`DataType`] variant (or a manifest field) breaks the
    /// databases already on disk, and this test.
    const MANIFEST_V1: &str = include_str!("../tests/fixtures/manifest-v1.json");

    #[test]
    fn the_version_1_manifest_reads_and_writes_unchanged() {
        let manifest: Manifest = serde_json::from_str(MANIFEST_V1).unwrap();
        assert_eq!(manifest.format_version, 1);
        assert_eq!(manifest.version, 3);
        assert_eq!(manifest.next_id, 4);
        let table = &manifest.tables["every_type"];
        assert_eq!(table.dir, "every_type-1");
        assert_eq!(table.columns, every_type());
        assert!(table.files.is_empty());
        let mut written = serde_json::to_string_pretty(&manifest).unwrap();
        written.push('\n');
        assert_eq!(written, MANIFEST_V1);
    }

    /// A database with that manifest opens, and its table can be read and
    /// written.
    #[tokio::test]
    async fn a_version_1_database_opens() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join(super::MANIFEST), MANIFEST_V1).unwrap();
        let conn = Connection::open(&path).unwrap();
        assert_eq!(conn.tables().await, vec!["every_type"]);
        let schema = conn.table_schema("every_type").await.unwrap();
        let expected: Vec<arrow::datatypes::DataType> = every_type()
            .into_iter()
            .map(|c| c.data_type.into())
            .collect();
        let actual: Vec<_> = schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        assert_eq!(actual, expected);
        assert_eq!(count(&conn, "every_type").await, Some(0));
        conn.sql("DELETE FROM every_type WHERE i32 = 1")
            .await
            .unwrap();
        assert_eq!(version(&conn), 3, "a DELETE of no row commits nothing");
    }

    /// Opens `manifest` as a database's manifest.
    fn open_with_manifest(manifest: &[u8]) -> String {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join(super::MANIFEST), manifest).unwrap();
        Connection::open(&path).unwrap_err().to_string()
    }

    #[test]
    fn a_truncated_or_corrupt_manifest_is_refused() {
        let truncated = &MANIFEST_V1.as_bytes()[..MANIFEST_V1.len() / 2];
        let err = open_with_manifest(truncated);
        assert!(err.contains("manifest.json is not valid"), "{err}");
        let err = open_with_manifest(b"\0\0garbage");
        assert!(err.contains("manifest.json is not valid"), "{err}");
        let err = open_with_manifest(b"");
        assert!(err.contains("manifest.json is not valid"), "{err}");
        let err = open_with_manifest(
            br#"{"format": "something-else", "format_version": 1,
            "version": 0, "next_id": 1, "tables": {}}"#,
        );
        assert!(err.contains("is not an Arneb database"), "{err}");
    }

    #[test]
    fn an_unknown_format_version_is_refused() {
        let with = |format_version: u32| {
            MANIFEST_V1.replace(
                "\"format_version\": 1,",
                &format!("\"format_version\": {format_version},"),
            )
        };
        let err = open_with_manifest(with(super::FORMAT_VERSION + 1).as_bytes());
        assert!(err.contains("written by a newer Arneb"), "{err}");
        assert!(err.contains("database format 4"), "{err}");
        let err = open_with_manifest(with(0).as_bytes());
        assert!(err.contains("unknown database format 0"), "{err}");
    }

    fn files_under(dir: &std::path::Path) -> Vec<String> {
        let mut out = Vec::new();
        let Ok(dirs) = std::fs::read_dir(dir.join(super::DATA)) else {
            return out;
        };
        for table in dirs.flatten() {
            for file in std::fs::read_dir(table.path()).unwrap().flatten() {
                out.push(file.path().display().to_string());
            }
        }
        out.sort();
        out
    }

    /// A failure while the new data file is being written: the statement
    /// fails, nothing is committed, and the partial file is deleted.
    #[tokio::test]
    async fn a_failure_writing_a_data_file_leaves_the_previous_state() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        let conn = Connection::open(&path).unwrap();
        conn.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1), (2)) AS v(x)")
            .await
            .unwrap();
        let committed = version(&conn);
        let files = files_under(&path);

        for statement in [
            "INSERT INTO t VALUES (3)",
            "DELETE FROM t WHERE x = 1",
            "CREATE TABLE u AS SELECT 1 AS y",
        ] {
            db(&conn).fail_next_write_file.store(true, Ordering::SeqCst);
            let err = conn.sql(statement).await.unwrap_err().to_string();
            assert!(
                err.contains("simulated failure while writing"),
                "{statement}: {err}"
            );
            assert_eq!(version(&conn), committed, "{statement}");
            assert_eq!(count(&conn, "t").await, Some(2), "{statement}");
            assert_eq!(count(&conn, "u").await, None, "{statement}");
            assert_eq!(files_under(&path), files, "{statement}");
        }
        drop(conn);
        let conn = Connection::open(&path).unwrap();
        assert_eq!(files_under(&path), files);
        assert_eq!(count(&conn, "t").await, Some(2));
    }

    /// A `DELETE` that matches no row commits nothing.
    #[tokio::test]
    async fn a_delete_of_no_row_writes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        let conn = Connection::open(&path).unwrap();
        conn.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1), (2)) AS v(x)")
            .await
            .unwrap();
        conn.sql("CREATE TABLE e (x INTEGER)").await.unwrap();
        let committed = version(&conn);
        let files = files_under(&path);
        for statement in [
            "DELETE FROM t WHERE x > 5",
            "DELETE FROM t WHERE x IS NULL",
            "DELETE FROM e WHERE x = 1",
            "DELETE FROM e",
        ] {
            let result = conn.sql(statement).await.unwrap();
            let rows = result.batches()[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(rows, 0, "{statement}");
            assert_eq!(version(&conn), committed, "{statement}");
            assert_eq!(files_under(&path), files, "{statement}");
        }
        conn.sql("DELETE FROM t WHERE x = 1").await.unwrap();
        assert_eq!(version(&conn), committed + 1);
        assert_eq!(count(&conn, "t").await, Some(1));
    }

    fn db(conn: &Connection) -> &super::Database {
        conn.inner.tables.db.as_ref().unwrap()
    }

    fn one_row(x: i32) -> arrow::record_batch::RecordBatch {
        let schema = std::sync::Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("x", arrow::datatypes::DataType::Int32, true),
        ]));
        arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![std::sync::Arc::new(arrow::array::Int32Array::from(vec![x]))],
        )
        .unwrap()
    }

    /// An `INSERT` that commits after a `DELETE ... WHERE` read the rows
    /// that stay, and before it commits: the `DELETE` fails, and the
    /// inserted row is kept.
    #[tokio::test]
    async fn a_delete_overtaken_by_an_insert_fails_and_loses_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        let conn = Connection::open(&path).unwrap();
        conn.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1), (2)) AS v(x)")
            .await
            .unwrap();
        *db(&conn).before_next_replace.lock().unwrap() = Some(Box::new(|db| {
            let table = arneb_common::types::TableReference::table("t");
            db.insert_into(&table, vec![one_row(3)]).unwrap();
        }));
        let err = conn
            .sql("DELETE FROM t WHERE x = 1")
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("changed while the statement was reading it"),
            "{err}"
        );
        assert_eq!(count(&conn, "t").await, Some(3));
        // Run again, it deletes.
        conn.sql("DELETE FROM t WHERE x = 1").await.unwrap();
        assert_eq!(count(&conn, "t").await, Some(2));
        drop(conn);
        let conn = Connection::open(&path).unwrap();
        assert_eq!(count(&conn, "t").await, Some(2));
    }

    /// Two clones of one connection racing: one inserts rows, the other
    /// inserts and deletes rows of its own. Every row the first inserted is
    /// there at the end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn clones_racing_insert_and_delete_lose_no_row() {
        const ROUNDS: i64 = 40;
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        let conn = Connection::open(&path).unwrap();
        conn.sql("CREATE TABLE t (x BIGINT)").await.unwrap();

        let inserter = conn.clone();
        let inserts = tokio::spawn(async move {
            for i in 1..=ROUNDS {
                inserter
                    .sql(&format!("INSERT INTO t VALUES ({i})"))
                    .await
                    .unwrap();
                tokio::task::yield_now().await;
            }
        });
        let deleter = conn.clone();
        let deletes = tokio::spawn(async move {
            let mut conflicts = 0;
            for i in 1..=ROUNDS {
                deleter
                    .sql(&format!("INSERT INTO t VALUES (-{i})"))
                    .await
                    .unwrap();
                loop {
                    match deleter.sql("DELETE FROM t WHERE x < 0").await {
                        Ok(_) => break,
                        Err(e) if e.to_string().contains("changed while") => conflicts += 1,
                        Err(e) => panic!("{e}"),
                    }
                }
            }
            conflicts
        });
        inserts.await.unwrap();
        let _conflicts = deletes.await.unwrap();

        let result = conn
            .sql("SELECT count(*), sum(x) FROM t WHERE x > 0")
            .await
            .unwrap();
        let batch = &result.batches()[0];
        let column = |i: usize| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .value(0)
        };
        assert_eq!(column(0), ROUNDS);
        assert_eq!(column(1), ROUNDS * (ROUNDS + 1) / 2);
        assert_eq!(count(&conn, "t").await, Some(ROUNDS));
    }

    /// A read-only open of a database in a directory the user may only
    /// read (as on a read-only mount): it needs no write access, to the
    /// lock file or anything else.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_read_only_open_needs_no_write_access() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.sql("CREATE TABLE t AS SELECT 1 AS x").await.unwrap();
        }
        let set = |p: &std::path::Path, mode: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        let read_only = crate::OpenOptions::default().with_read_only(true);
        set(&path.join(super::LOCK), 0o444);
        set(&path, 0o555);
        let opened = Connection::open_with(&path, read_only.clone());
        // With no lock file either (a copy of the database): it opens
        // without one, since none can be made.
        set(&path, 0o755);
        std::fs::remove_file(path.join(super::LOCK)).unwrap();
        set(&path, 0o555);
        let unlocked = Connection::open_with(&path, read_only);
        set(&path, 0o755);

        let conn = opened.unwrap();
        assert_eq!(count(&conn, "t").await, Some(1));
        let conn = unlocked.unwrap();
        assert_eq!(count(&conn, "t").await, Some(1));
    }

    /// A database path holding a character the file reader cannot
    /// address (a control character) is refused when it is opened, not
    /// when its first table is scanned; other unusual characters work.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_path_the_reader_cannot_address_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        for (name, shown) in [("two\nlines.arneb", "'\\n'"), ("tab\tx.arneb", "'\\t'")] {
            let path = tmp.path().join(name);
            let err = Connection::open(&path).unwrap_err().to_string();
            assert!(err.contains("cannot hold"), "{name:?}: {err}");
            assert!(err.contains(shown), "{name:?}: {err}");
            assert!(!path.exists(), "{name:?}: nothing is created");
        }
        for name in ["with space.arneb", "hash#and%41.arneb", "資料庫-ü.arneb"] {
            let path = tmp.path().join(name);
            let conn = Connection::open(&path).unwrap();
            conn.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1), (2)) AS v(x)")
                .await
                .unwrap();
            conn.sql("INSERT INTO t VALUES (3)").await.unwrap();
            conn.sql("DELETE FROM t WHERE x = 2").await.unwrap();
            assert_eq!(count(&conn, "t").await, Some(2), "{name}");
        }
    }

    fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            let target = to.join(entry.file_name());
            if entry.path().is_dir() {
                copy_dir(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }
}
