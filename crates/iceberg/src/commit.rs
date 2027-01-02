//! Adding data and delete files to a table, at most once.
//!
//! Every request of a statement adds the same snapshot ID and requires the
//! table's `main` branch to be at the snapshot it was built on. Another base
//! is taken only once `main` has moved, when the requests for the old one can
//! no longer succeed. An answer that leaves the outcome open is settled by
//! looking for the snapshot in the table.
//!
//! Delete files are about rows of the snapshot the statement has read, so each
//! base is compared with that one ([`ScannedSnapshot`]).
//!
//! A new table is staged first and comes into being with its rows, in one
//! commit that requires that no table has its name.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::CommitOutcome;
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{debug, warn};

use crate::conflicts::ScannedSnapshot;
use crate::datasource::{read_object, resolve};
use crate::manifest::ManifestContent;
use crate::manifest_writer::{
    read_manifest_list_entries, write_manifest, write_manifest_list, ManifestInfo,
    ManifestListEntry, ManifestListInfo, NewDataFile,
};
use crate::metadata::IcebergField;
use crate::partition::Partitioning;
use crate::table_catalog::{CommitAnswer, TableCatalog};

/// Requests after the first one.
const RETRIES: u32 = 4;
/// Wait before the first of them, doubled for each one after it.
const RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// Summary key that names the statement, for whoever looks for its files.
const QUERY_ID_KEY: &str = "arneb.query-id";

// ---------------------------------------------------------------------------
// Table state
// ---------------------------------------------------------------------------

/// The part of a table's metadata that a commit is built on.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct TableState {
    pub(crate) format_version: u32,
    pub(crate) table_uuid: String,
    /// Directory of the table.
    pub location: String,
    #[serde(default)]
    last_sequence_number: i64,
    #[serde(default)]
    last_updated_ms: i64,
    /// ID of the current schema.
    pub current_schema_id: i64,
    schemas: Vec<Value>,
    default_spec_id: i64,
    partition_specs: Vec<Value>,
    #[serde(default)]
    default_sort_order_id: i64,
    #[serde(default)]
    sort_orders: Vec<Value>,
    /// Table properties.
    #[serde(default)]
    pub properties: HashMap<String, String>,
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    snapshots: Vec<SnapshotState>,
    /// Branches and tags.
    #[serde(default)]
    refs: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct SnapshotState {
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    manifest_list: Option<String>,
    #[serde(default)]
    summary: HashMap<String, String>,
}

impl TableState {
    /// The updates that make this new table out of nothing.
    fn creation(&self) -> Result<Vec<Value>, ConnectorError> {
        let schema = self.schema().ok_or_else(|| missing("current schema"))?;
        let spec = self
            .partition_spec()
            .ok_or_else(|| missing("default partition spec"))?;
        let order = Some(self.default_sort_order_id);
        let order = self
            .sort_orders
            .iter()
            .find(|o| o["order-id"].as_i64() == order)
            .cloned()
            .unwrap_or_else(|| json!({"order-id": 0, "fields": []}));
        // -1: the one added last.
        Ok(vec![
            json!({"action": "assign-uuid", "uuid": self.table_uuid}),
            json!({"action": "upgrade-format-version", "format-version": self.format_version}),
            json!({"action": "add-schema", "schema": schema}),
            json!({"action": "set-current-schema", "schema-id": -1}),
            json!({"action": "add-spec", "spec": spec}),
            json!({"action": "set-default-spec", "spec-id": -1}),
            json!({"action": "add-sort-order", "sort-order": order}),
            json!({"action": "set-default-sort-order", "sort-order-id": -1}),
            json!({"action": "set-location", "location": self.location}),
            json!({"action": "set-properties", "updates": self.properties}),
        ])
    }

    /// The snapshot `main` is at; `None` for an empty table.
    fn main(&self) -> Option<i64> {
        self.current_snapshot_id.filter(|id| *id != -1)
    }

    fn snapshot(&self, id: i64) -> Option<&SnapshotState> {
        self.snapshots.iter().find(|s| s.snapshot_id == id)
    }

    /// Whether snapshot `id` was ever part of the table, as far as it shows:
    /// one that has expired since is still named by its child.
    fn has_had(&self, id: i64) -> bool {
        self.snapshots
            .iter()
            .any(|s| s.snapshot_id == id || s.parent_snapshot_id == Some(id))
    }

    /// Whether the table's history shows every commit since `base`, up to
    /// the current one.
    fn continues(&self, base: &Self) -> bool {
        let mut at = self.main();
        // Bounded, in case the parents form a circle.
        for _ in 0..=self.snapshots.len() {
            if at == base.main() {
                return true;
            }
            match at.and_then(|id| self.snapshot(id)) {
                Some(snapshot) => at = snapshot.parent_snapshot_id,
                None => return false,
            }
        }
        false
    }

    /// The columns of the current schema.
    pub(crate) fn fields(&self) -> Result<Vec<IcebergField>, ConnectorError> {
        let schema = self.schema().ok_or_else(|| missing("current schema"))?;
        Vec::deserialize(&schema["fields"])
            .map_err(|e| ConnectorError::ReadError(format!("invalid Iceberg schema: {e}")))
    }

    /// The partition spec that rows are written with. The error says why
    /// that is not possible.
    pub(crate) fn partitioning(&self, columns: &[IcebergField]) -> Result<Partitioning, String> {
        let spec = self
            .partition_spec()
            .ok_or("its metadata has no default partition spec")?;
        Partitioning::new(spec, columns)
    }

    /// The state without the snapshots that a commit on it does not need.
    pub(crate) fn without_history(mut self) -> Self {
        let main = self.main();
        self.snapshots.retain(|s| Some(s.snapshot_id) == main);
        self
    }

    fn schema(&self) -> Option<&Value> {
        let current = Some(self.current_schema_id);
        self.schemas
            .iter()
            .find(|s| s["schema-id"].as_i64() == current)
    }

    fn partition_spec(&self) -> Option<&Value> {
        let default = Some(self.default_spec_id);
        self.partition_specs
            .iter()
            .find(|s| s["spec-id"].as_i64() == default)
    }

    /// The partition spec `id`, with a schema that has the columns it is
    /// computed from: the current one may have lost those of an older spec.
    fn spec_with_schema(&self, id: i64) -> Result<(&Value, &Value), ConnectorError> {
        let mut specs = self.partition_specs.iter();
        let spec = specs
            .find(|s| s["spec-id"].as_i64() == Some(id))
            .ok_or_else(|| missing(&format!("partition spec {id}")))?;
        let current = self.schema().ok_or_else(|| missing("current schema"))?;
        let fits = |schema: &&Value| {
            let fields = Vec::deserialize(&schema["fields"]).ok();
            fields.is_some_and(|fields| Partitioning::new(spec, &fields).is_ok())
        };
        let mut schemas = std::iter::once(current).chain(self.schemas.iter().rev());
        // If none does, writing the manifest says why.
        Ok((spec, schemas.find(fits).unwrap_or(current)))
    }

    /// The manifest list of snapshot `id`, if the table still has it.
    pub(crate) fn manifest_list(&self, id: i64) -> Option<&str> {
        self.snapshot(id)?.manifest_list.as_deref()
    }

    /// What has changed since `base` that files written for `base` do not
    /// fit any more.
    fn incompatible_with(&self, base: &Self) -> Option<&'static str> {
        if self.format_version != base.format_version {
            Some("format version")
        } else if self.current_schema_id != base.current_schema_id {
            Some("schema")
        } else if self.default_spec_id != base.default_spec_id {
            Some("partition spec")
        } else {
            None
        }
    }
}

// ---------------------------------------------------------------------------
// Append
// ---------------------------------------------------------------------------

/// The data files of one statement and the table they go to.
#[derive(Debug)]
pub struct Append<'a> {
    /// The catalog.
    pub catalog: &'a dyn TableCatalog,
    /// Where the table's files are.
    pub storage: &'a StorageRegistry,
    /// Namespace of the table.
    pub namespace: &'a str,
    /// Its name.
    pub table: &'a str,
    /// The statement, named in the snapshot's summary.
    pub query_id: &'a str,
    /// The files. Data files are written with the schema and partition spec of
    /// the state that is passed to [`commit`](Self::commit).
    pub files: &'a [NewDataFile],
    /// What the statement has read of the table, if it deletes rows.
    pub scanned: Option<&'a ScannedSnapshot>,
    /// Whether the statement has read the table without a snapshot, and would
    /// have done something else with one.
    pub read_empty: bool,
}

impl Append<'_> {
    /// The files of each manifest: partition spec, kind and files. Alike for
    /// every `base` they can be added to.
    fn groups(&self, base: &TableState) -> Vec<(i64, ManifestContent, Vec<NewDataFile>)> {
        let mut data = Vec::new();
        let mut deletes: BTreeMap<i64, Vec<NewDataFile>> = BTreeMap::new();
        for file in self.files.iter().cloned() {
            match &file.deletes {
                None => data.push(file),
                Some(of) => deletes.entry(of.spec_id.into()).or_default().push(file),
            }
        }
        let data =
            (!data.is_empty()).then_some((base.default_spec_id, ManifestContent::Data, data));
        let deletes = deletes
            .into_iter()
            .map(|(spec, files)| (spec, ManifestContent::Deletes, files));
        data.into_iter().chain(deletes).collect()
    }

    /// Adds the files to the table in one snapshot. Another writer's commit
    /// since `base` is built upon, unless it conflicts with what the statement
    /// has read; a change of the table's schema is not.
    ///
    /// Deletes the metadata files it wrote that no snapshot can name. The
    /// data files are the caller's.
    pub async fn commit(&self, base: TableState) -> CommitOutcome {
        let mut attempt = Attempt::of(self);
        let outcome = attempt.run(base).await;
        let sign = format!(
            "the statement was applied if the table has snapshot {}",
            attempt.snapshot_id
        );
        attempt.end(outcome, &sign).await
    }

    /// Creates the table `staged` with the files as its rows, if no table
    /// has its name.
    pub async fn create(&self, staged: TableState) -> CommitOutcome {
        let mut attempt = Attempt::of(self);
        let outcome = attempt.run_create(&staged).await;
        let sign = format!(
            "the table was created if there is one with the UUID {}",
            staged.table_uuid
        );
        attempt.end(outcome, &sign).await
    }
}

enum Failure {
    NotCommitted(ConnectorError),
    Unknown(String),
}

/// Failures of preparing a request, when none is unresolved.
impl From<ConnectorError> for Failure {
    fn from(e: ConnectorError) -> Self {
        Self::NotCommitted(e)
    }
}

fn missing(what: &str) -> ConnectorError {
    ConnectorError::WriteError(format!("the table metadata has no {what}"))
}

/// The running commit of an [`Append`].
struct Attempt<'a> {
    append: &'a Append<'a>,
    snapshot_id: i64,
    /// Unique part of the metadata files' names.
    name: String,
    /// The manifests written: their URIs and sizes, in the order of
    /// [`Append::groups`].
    manifests: Vec<(String, usize)>,
    /// URIs of the manifest lists written, one per base.
    lists: Vec<String>,
    retries: u32,
}

impl<'a> Attempt<'a> {
    fn of(append: &'a Append<'a>) -> Self {
        // As Iceberg's Java library makes them: random and positive.
        let (a, b) = uuid::Uuid::new_v4().as_u64_pair();
        Self {
            append,
            snapshot_id: ((a ^ b) & i64::MAX as u64) as i64,
            name: uuid::Uuid::new_v4().to_string(),
            manifests: Vec::new(),
            lists: Vec::new(),
            retries: 0,
        }
    }

    /// Cleans up as the outcome allows. `sign`: how to find out about an
    /// unknown one.
    async fn end(&self, outcome: Result<Option<String>, Failure>, sign: &str) -> CommitOutcome {
        match outcome {
            Ok(kept) => {
                self.clean(false, kept.as_deref()).await;
                CommitOutcome::Committed
            }
            Err(Failure::NotCommitted(e)) => {
                self.clean(true, None).await;
                CommitOutcome::NotCommitted(e)
            }
            Err(Failure::Unknown(reason)) => {
                CommitOutcome::Unknown(ConnectorError::WriteError(format!(
                    "the outcome of the commit to Iceberg table '{}.{}' is unknown: {sign}. Its \
                     files are kept{}. Last answer: {reason}",
                    self.append.namespace,
                    self.append.table,
                    self.lists
                        .last()
                        .map(|l| format!(", see '{l}'"))
                        .unwrap_or_default(),
                )))
            }
        }
    }

    /// The manifest list the table's snapshot names, if that is known.
    async fn run(&mut self, mut base: TableState) -> Result<Option<String>, Failure> {
        let Append {
            catalog,
            namespace,
            table,
            ..
        } = *self.append;
        let mut request = self.request(&base).await?;
        // A request that requires the current base may have been applied, or
        // may still be.
        let mut unresolved = false;
        loop {
            let answer = catalog.commit(namespace, table, &request).await;
            debug!(
                table,
                snapshot_id = self.snapshot_id,
                ?answer,
                "Iceberg commit answered"
            );
            // `refused`: this request has failed for good.
            let (reason, refused) = match answer {
                CommitAnswer::Applied => return Ok(self.lists.last().cloned()),
                CommitAnswer::NotProcessed(reason) => {
                    self.wait(unresolved, &reason).await?;
                    continue;
                }
                CommitAnswer::Rejected(reason) if !unresolved => {
                    return Err(self.not_committed(&reason))
                }
                CommitAnswer::Rejected(reason) => (reason, true),
                CommitAnswer::Conflict(reason) => (reason, true),
                CommitAnswer::Unknown(reason) => {
                    unresolved = true;
                    (reason, false)
                }
            };
            // Only the table can tell: a proxy that repeats a request may
            // answer 409 to one that was applied.
            let now = loop {
                match catalog.load(namespace, table).await {
                    Ok(Some(now)) => break now,
                    // Dropped, renamed, or the catalog is confused.
                    Ok(None) => return Err(Failure::Unknown(reason)),
                    Err(e) => self.wait(true, &format!("{reason}; {e}")).await?,
                }
            };
            if now.has_had(self.snapshot_id) {
                let ours = now.snapshot(self.snapshot_id);
                return Ok(ours.and_then(|s| s.manifest_list.clone()));
            }
            if now.table_uuid != base.table_uuid {
                // Ours may have been renamed, with the rows or without.
                return Err(Failure::Unknown(format!(
                    "{reason}; the table was replaced by another one"
                )));
            }
            if now.main() == base.main() {
                if refused {
                    // A new schema, say, does not make a new snapshot.
                    return Err(match now.incompatible_with(&base) {
                        Some(what) if !unresolved => self.changed(what),
                        _ => self.stop(unresolved, &reason),
                    });
                }
                self.wait(unresolved, &reason).await?;
                continue;
            }
            // Gaps in the history may have had our snapshot. Its manifest
            // stays, unless somebody has rewritten the manifests.
            if !now.continues(&base) {
                match self.is_carried_by(&now).await {
                    Ok(true) => return Ok(None),
                    Ok(false) if unresolved => {
                        return Err(Failure::Unknown(format!(
                            "{reason}; the snapshots since then have expired"
                        )))
                    }
                    Ok(false) => {}
                    Err(e) => return Err(Failure::Unknown(format!("{reason}; {e}"))),
                }
            }
            // Every request so far required the old base: none can succeed.
            unresolved = false;
            if let Some(what) = now.incompatible_with(&base) {
                return Err(self.changed(what));
            }
            if self.wait(unresolved, &reason).await.is_err() {
                return Err(self.conflict(&reason));
            }
            request = self.request(&now).await?;
            base = now;
        }
    }

    /// Whether the current snapshot of `now` has the manifest of ours.
    async fn is_carried_by(&self, now: &TableState) -> Result<bool, ConnectorError> {
        let current = now.main().and_then(|id| now.snapshot(id));
        let Some(uri) = current.and_then(|s| s.manifest_list.as_ref()) else {
            return Ok(false);
        };
        let entries = read_manifest_list_entries(&read_object(self.append.storage, uri).await?)?;
        Ok(entries
            .iter()
            .any(|e| e.added_snapshot_id == self.snapshot_id))
    }

    /// [`run`](Self::run) for a new table. There is one request, which can
    /// be applied only once: it requires that the table does not exist.
    async fn run_create(&mut self, staged: &TableState) -> Result<Option<String>, Failure> {
        let Append {
            catalog,
            namespace,
            table,
            ..
        } = *self.append;
        let mut updates = staged.creation()?;
        // A table without rows has no snapshot.
        if !self.append.files.is_empty() {
            let snapshot = self.snapshot(staged).await?;
            updates.extend(self.add_snapshot(staged, snapshot));
        }
        let request = json!({
            "identifier": {"namespace": [namespace], "name": table},
            "requirements": [{"type": "assert-create"}],
            "updates": updates,
        });
        let mut unresolved = false;
        loop {
            let answer = catalog.commit(namespace, table, &request).await;
            debug!(table, ?answer, "Iceberg create answered");
            let (reason, refused) = match answer {
                CommitAnswer::Applied => return Ok(self.lists.last().cloned()),
                CommitAnswer::NotProcessed(reason) => {
                    self.wait(unresolved, &reason).await?;
                    continue;
                }
                CommitAnswer::Rejected(reason) if !unresolved => {
                    return Err(self.not_committed(&reason))
                }
                CommitAnswer::Rejected(reason) | CommitAnswer::Conflict(reason) => (reason, true),
                CommitAnswer::Unknown(reason) => {
                    unresolved = true;
                    (reason, false)
                }
            };
            let now = loop {
                match catalog.load(namespace, table).await {
                    Ok(now) => break now,
                    // As in `run`, also after a 409.
                    Err(e) => self.wait(true, &format!("{reason}; {e}")).await?,
                }
            };
            match now {
                Some(now)
                    if now.table_uuid == staged.table_uuid || now.has_had(self.snapshot_id) =>
                {
                    return Ok(self.lists.last().cloned())
                }
                // While it exists, no request of ours can succeed.
                Some(_) => {
                    let name = format!("{namespace}.{table}");
                    return Err(ConnectorError::TableAlreadyExists(name).into());
                }
                // Created and renamed or dropped since, perhaps.
                None if refused => return Err(Failure::Unknown(reason)),
                None => self.wait(unresolved, &reason).await?,
            }
        }
    }

    fn not_committed(&self, reason: &str) -> Failure {
        Failure::NotCommitted(ConnectorError::WriteError(format!(
            "cannot commit to Iceberg table '{}.{}': {reason}",
            self.append.namespace, self.append.table
        )))
    }

    fn changed(&self, what: &str) -> Failure {
        self.conflict(&format!("the table's {what} has changed"))
    }

    /// Other writers were first, and nothing of ours can be applied.
    fn conflict(&self, reason: &str) -> Failure {
        Failure::NotCommitted(self.write_conflict(reason))
    }

    fn write_conflict(&self, reason: &str) -> ConnectorError {
        ConnectorError::WriteConflict(format!(
            "cannot commit to Iceberg table '{}.{}': {reason}",
            self.append.namespace, self.append.table
        ))
    }

    fn stop(&self, unresolved: bool, reason: &str) -> Failure {
        if unresolved {
            Failure::Unknown(reason.to_owned())
        } else {
            self.not_committed(reason)
        }
    }

    /// Waits before another request, or gives up after enough of them.
    async fn wait(&mut self, unresolved: bool, reason: &str) -> Result<(), Failure> {
        if self.retries == RETRIES {
            return Err(self.stop(unresolved, reason));
        }
        let wait = RETRY_BACKOFF * 2u32.pow(self.retries);
        self.retries += 1;
        // Up to twice as long, so that writers do not meet again.
        let random = uuid::Uuid::new_v4().as_u128() % wait.as_micros().max(1);
        tokio::time::sleep(wait + Duration::from_micros(random as u64)).await;
        Ok(())
    }

    /// The commit that adds the files to `base`.
    async fn request(&mut self, base: &TableState) -> Result<Value, ConnectorError> {
        let snapshot = self.snapshot(base).await?;
        Ok(json!({
            "identifier": {"namespace": [self.append.namespace], "name": self.append.table},
            "requirements": [
                {"type": "assert-table-uuid", "uuid": base.table_uuid},
                {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": base.main()},
                {"type": "assert-current-schema-id", "current-schema-id": base.current_schema_id},
                {"type": "assert-default-spec-id", "default-spec-id": base.default_spec_id},
            ],
            "updates": self.add_snapshot(base, snapshot),
        }))
    }

    /// The updates that make `snapshot` the table's current one.
    fn add_snapshot(&self, base: &TableState, snapshot: Value) -> [Value; 2] {
        // The update replaces all of the branch, with how long to keep its
        // snapshots.
        let mut branch = match base.refs.get("main") {
            Some(main @ Value::Object(_)) => main.clone(),
            _ => json!({"type": "branch"}),
        };
        branch["action"] = "set-snapshot-ref".into();
        branch["ref-name"] = "main".into();
        branch["snapshot-id"] = self.snapshot_id.into();
        [
            json!({"action": "add-snapshot", "snapshot": snapshot}),
            branch,
        ]
    }

    /// Writes the metadata files for a snapshot on `base` and returns the
    /// snapshot.
    async fn snapshot(&mut self, base: &TableState) -> Result<Value, ConnectorError> {
        if base.format_version != 2 {
            return Err(ConnectorError::UnsupportedOperation(format!(
                "writing Iceberg tables of format version {} is not supported",
                base.format_version
            )));
        }
        let directory = match base.properties.get("write.metadata.path") {
            Some(path) => path.trim_end_matches('/').to_owned(),
            None => format!("{}/metadata", base.location.trim_end_matches('/')),
        };

        let parent = base.main();
        let list = ManifestListInfo {
            snapshot_id: self.snapshot_id,
            parent_snapshot_id: parent,
            sequence_number: base.last_sequence_number + 1,
        };
        let mut entries = Vec::new();
        for (i, (spec_id, content, files)) in self.append.groups(base).into_iter().enumerate() {
            let (partition_spec, schema) = base.spec_with_schema(spec_id)?;
            let info = ManifestInfo {
                content,
                snapshot_id: self.snapshot_id,
                schema,
                partition_spec,
            };
            if self.manifests.len() == i {
                let bytes = write_manifest(&info, &files)?;
                let uri = format!("{directory}/{}-m{i}.avro", self.name);
                self.manifests.push((uri.clone(), bytes.len()));
                self.store(&uri, bytes).await?;
            }
            let (uri, length) = self.manifests[i].clone();
            entries.push(ManifestListEntry::of_append(
                uri, length, &info, &files, &list,
            )?);
        }
        let ours = entries.len();
        let mut totals = &HashMap::new();
        if let Some(id) = parent {
            let parent = base
                .snapshot(id)
                .ok_or_else(|| missing("current snapshot"))?;
            // Only tables of format v1 can be without one.
            let uri = parent
                .manifest_list
                .as_ref()
                .ok_or_else(|| missing("manifest list for the current snapshot"))?;
            let bytes = read_object(self.append.storage, uri).await?;
            entries.extend(read_manifest_list_entries(&bytes)?);
            totals = &parent.summary;
        }
        if self.append.read_empty && parent.is_some() {
            return Err(
                self.write_conflict("another writer has added rows since the table was read")
            );
        }
        if let Some(scanned) = self.append.scanned {
            if parent != Some(scanned.snapshot_id) {
                let (storage, files) = (self.append.storage, self.append.files);
                let conflict = scanned.conflict(storage, &entries[ours..], files);
                if let Some(why) = conflict.await? {
                    return Err(self.write_conflict(&why));
                }
            }
        }
        let list_uri = format!(
            "{directory}/snap-{}-{}-{}.avro",
            self.snapshot_id,
            self.lists.len() + 1,
            self.name
        );
        self.lists.push(list_uri.clone());
        self.store(&list_uri, write_manifest_list(&list, &entries)?)
            .await?;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        let mut snapshot = json!({
            "snapshot-id": self.snapshot_id,
            "sequence-number": list.sequence_number,
            // A clock behind the last writer's must not order them wrongly.
            "timestamp-ms": now.max(base.last_updated_ms),
            "manifest-list": list_uri,
            "schema-id": base.current_schema_id,
            "summary": summary(self.append.query_id, self.append.files, parent.is_none(), totals),
        });
        if let Some(parent) = parent {
            snapshot["parent-snapshot-id"] = parent.into();
        }
        Ok(snapshot)
    }

    async fn store(&self, uri: &str, bytes: Vec<u8>) -> Result<(), ConnectorError> {
        let (store, path) = resolve(self.append.storage, uri)?;
        let stored = store.put(&path, bytes.into()).await;
        stored
            .map(|_| ())
            .map_err(|e| ConnectorError::WriteError(format!("cannot write '{uri}': {e}")))
    }

    /// Deletes the metadata files that no snapshot names: every manifest
    /// list but `kept`, and the manifests if nothing was committed. Without a
    /// `kept` after a commit all of them stay.
    async fn clean(&self, failed: bool, kept: Option<&str>) {
        let lists = self
            .lists
            .iter()
            .filter(|l| failed || kept.is_some_and(|kept| kept != l.as_str()));
        let manifests = self.manifests.iter().map(|(uri, _)| uri);
        for uri in lists.chain(manifests.filter(|_| failed)) {
            let deleted = match resolve(self.append.storage, uri) {
                Ok((store, path)) => store.delete(&path).await.map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            if let Err(error) = deleted {
                warn!(uri, error, "cannot delete an unused Iceberg metadata file");
            }
        }
    }
}

/// The snapshot's summary. Totals are left out when the parent has none, as
/// they would be wrong.
fn summary(
    query_id: &str,
    files: &[NewDataFile],
    first: bool,
    parent: &HashMap<String, String>,
) -> BTreeMap<String, String> {
    let (deletes, data): (Vec<_>, Vec<_>) = files.iter().partition(|f| f.deletes.is_some());
    let rows = |of: &[&NewDataFile]| of.iter().map(|f| f.record_count).sum::<i64>();
    // The names are those of Iceberg's Java library.
    let operation = match (data.is_empty(), deletes.is_empty()) {
        (_, true) => "append",
        (true, false) => "delete",
        (false, false) => "overwrite",
    };
    let added: [(&str, i64); 5] = [
        ("data-files", data.len() as i64),
        ("records", rows(&data)),
        ("delete-files", deletes.len() as i64),
        ("position-deletes", rows(&deletes)),
        (
            "files-size",
            files.iter().map(|f| f.file_size_in_bytes).sum(),
        ),
    ];
    let mut summary = BTreeMap::from([
        ("operation".to_owned(), operation.to_owned()),
        (QUERY_ID_KEY.to_owned(), query_id.to_owned()),
    ]);
    let mut add = |name: &str, count: i64| {
        summary.insert(format!("added-{name}"), count.to_string());
    };
    for (name, count) in added {
        let of_deletes = name.contains("delete");
        if (of_deletes && !deletes.is_empty()) || (!of_deletes && !data.is_empty()) {
            add(name, count);
        }
    }
    if !deletes.is_empty() {
        add("position-delete-files", deletes.len() as i64);
        add("files-size", added[4].1);
    }
    let partitions: HashSet<_> = files
        .iter()
        .map(|f| (f.deletes.as_ref().map(|d| d.spec_id), &f.partition))
        .collect();
    summary.insert(
        "changed-partition-count".to_owned(),
        partitions.len().to_string(),
    );
    for (name, count) in added.into_iter().chain([("equality-deletes", 0)]) {
        let key = format!("total-{name}");
        let before = match parent.get(&key) {
            Some(total) => total.parse().ok(),
            None => first.then_some(0),
        };
        if let Some(total) = before.and_then(|b: i64| b.checked_add(count)) {
            summary.insert(key, total.to_string());
        }
    }
    summary
}
