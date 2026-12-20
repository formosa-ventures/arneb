//! A persistent local database: a directory of Parquet files plus a JSON
//! manifest, opened with [`crate::Connection::open`].
//!
//! ```text
//! analytics.arneb/
//!   manifest.json             the committed state: tables, columns, files
//!   lock                      held while a connection has the database open
//!   data/<table>-<id>/<n>.parquet
//! ```
//!
//! **Commits.** Every write (`CREATE TABLE`, CTAS, `INSERT`, `DELETE`,
//! `DROP TABLE`) first writes its new Parquet file, if any, and syncs it;
//! then writes the next manifest to `manifest.json.tmp`, syncs it, and
//! renames it over `manifest.json`. The rename is the commit: until it, the
//! previous manifest is the database, so a crash leaves either the old
//! state or the new one, never a table without its rows. Files no manifest
//! names (from a write that did not commit, or replaced by a `DELETE` or a
//! `DROP TABLE`) are never read, and are deleted when a writer opens or
//! closes the database.
//!
//! **Concurrency.** One read-write connection at a time, holding an
//! exclusive lock on `lock`; or any number of read-only connections, each
//! holding a shared lock. Opening fails at once, rather than waiting, when
//! the lock is taken. Clones of a connection share its lock. Within the
//! writer, writes are serialized, and each query reads the files of the
//! last committed manifest.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use arneb_catalog::{TableProvider, TableStatistics};
use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, TableReference};
use arrow::record_batch::RecordBatch;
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
/// The manifest layout this build reads and writes.
const FORMAT_VERSION: u32 = 1;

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
}

impl Manifest {
    fn empty() -> Self {
        Self {
            format: FORMAT.to_string(),
            format_version: FORMAT_VERSION,
            version: 0,
            next_id: 1,
            tables: BTreeMap::new(),
        }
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
}

/// One Parquet file of a table.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DataFile {
    /// Relative to the database directory, with `/` separators.
    path: String,
    rows: u64,
    bytes: u64,
}

/// An open database.
pub(crate) struct Database {
    /// Absolute.
    dir: PathBuf,
    read_only: bool,
    /// Holds the lock while open.
    _lock: File,
    /// The last committed manifest. Writes hold it from start to commit.
    state: Mutex<Manifest>,
    /// Fails the next commit after the new manifest is written and before
    /// it is renamed: a crash at the worst moment.
    #[cfg(test)]
    pub(crate) fail_next_commit: std::sync::atomic::AtomicBool,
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

        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(LOCK))
            .map_err(|e| format!("cannot open {shown}: {e}"))?;
        let locked = if read_only {
            lock.try_lock_shared()
        } else {
            lock.try_lock()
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

    pub(crate) fn table_names(&self) -> Vec<String> {
        self.state().tables.keys().cloned().collect()
    }

    pub(crate) fn has_table(&self, name: &str) -> bool {
        self.state().tables.contains_key(name)
    }

    /// The table `name` as last committed.
    pub(crate) fn table(&self, name: &str) -> Option<Arc<DbTable>> {
        let state = self.state();
        let entry = state.tables.get(name)?;
        Some(Arc::new(DbTable {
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
        if self.read_only {
            return Err(ConnectorError::ReadOnly(format!(
                "database {} is open read-only",
                self.dir.display()
            )));
        }
        let mut state = self.state();
        let mut next = state.clone();
        let out = change(self, &mut next)?;
        next.version += 1;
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
        let relative = format!("{DATA}/{dir}/{}.parquet", manifest.take_id());
        let path = self.dir.join(&relative);
        let failed = |e: &dyn std::fmt::Display| {
            ConnectorError::WriteError(format!("writing {}: {e}", path.display()))
        };
        let parent = path.parent().expect("a data file is in a directory");
        fs::create_dir_all(parent).map_err(|e| failed(&e))?;
        let file = File::create(&path).map_err(|e| failed(&e))?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let schema = arneb_execution::column_info_to_arrow_schema(columns);
        let mut writer =
            ArrowWriter::try_new(file, schema, Some(properties)).map_err(|e| failed(&e))?;
        for batch in &batches {
            writer.write(batch).map_err(|e| failed(&e))?;
        }
        let file = writer.into_inner().map_err(|e| failed(&e))?;
        file.sync_all().map_err(|e| failed(&e))?;
        sync_dir(parent);
        let bytes = fs::metadata(&path).map_err(|e| failed(&e))?.len();
        Ok(Some(DataFile {
            path: relative,
            rows,
            bytes,
        }))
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
            if manifest.tables.contains_key(&table.table) {
                return Err(exists(table));
            }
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
            manifest
                .tables
                .remove(&table.table)
                .map(|_| ())
                .ok_or_else(|| not_found(table))
        })
    }

    pub(crate) fn insert_into(
        &self,
        table: &TableReference,
        batches: Vec<RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        self.write(|db, manifest| {
            let entry = manifest
                .tables
                .get(&table.table)
                .ok_or_else(|| not_found(table))?;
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
            Ok(rows)
        })
    }

    /// Deletes every row (the predicate is applied by the engine, which
    /// calls [`Self::replace_rows`] with the rows that stay).
    pub(crate) fn delete_all(&self, table: &TableReference) -> Result<u64, ConnectorError> {
        self.replace_rows(table, Vec::new())
    }

    /// Replaces the rows of `table` with `batches`; returns how many fewer
    /// rows it has.
    pub(crate) fn replace_rows(
        &self,
        table: &TableReference,
        batches: Vec<RecordBatch>,
    ) -> Result<u64, ConnectorError> {
        self.write(|db, manifest| {
            let entry = manifest
                .tables
                .get(&table.table)
                .ok_or_else(|| not_found(table))?;
            let before = entry.rows();
            let (dir, columns) = (entry.dir.clone(), entry.columns.clone());
            let file = db.write_file(manifest, &table.table, &dir, &columns, batches)?;
            let kept = file.as_ref().map_or(0, |f| f.rows);
            manifest
                .tables
                .get_mut(&table.table)
                .expect("checked above")
                .files = file.into_iter().collect();
            Ok(before.saturating_sub(kept))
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
        arneb_connectors::files::parquet_files_properties(&self.uris)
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
