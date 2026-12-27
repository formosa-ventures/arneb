//! Appending data files to a table of a REST catalog, at most once.
//!
//! Every request of a statement adds the same snapshot ID and requires the
//! table's `main` branch to be at the snapshot it was built on. Another base
//! is taken only once `main` has moved, when the requests for the old one can
//! no longer succeed. An answer that leaves the outcome open is settled by
//! looking for the snapshot in the table.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::CommitOutcome;
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{debug, warn};

use crate::datasource::{read_object, resolve};
use crate::manifest_writer::{
    read_manifest_list_entries, write_manifest, write_manifest_list, ManifestInfo,
    ManifestListEntry, ManifestListInfo, NewDataFile,
};
use crate::metadata::IcebergField;
use crate::rest::{CommitAnswer, RestClient};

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
    /// Table properties.
    #[serde(default)]
    pub properties: HashMap<String, String>,
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    snapshots: Vec<SnapshotState>,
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
    /// Loads a table from the catalog; `Ok(None)` when it does not exist.
    pub async fn load(
        client: &RestClient,
        namespace: &str,
        table: &str,
    ) -> Result<Option<Self>, ConnectorError> {
        client.table_metadata(namespace, table).await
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

    pub(crate) fn is_partitioned(&self) -> bool {
        self.partition_spec()
            .and_then(|spec| spec["fields"].as_array())
            .is_some_and(|fields| !fields.is_empty())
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
    pub client: &'a RestClient,
    /// Where the table's files are.
    pub storage: &'a StorageRegistry,
    /// Namespace of the table.
    pub namespace: &'a str,
    /// Its name.
    pub table: &'a str,
    /// The statement, named in the snapshot's summary.
    pub query_id: &'a str,
    /// The files, written with the schema and partition spec of the state
    /// that is passed to [`commit`](Self::commit).
    pub files: &'a [NewDataFile],
}

impl Append<'_> {
    /// Adds the files to the table in one snapshot. Another writer's commit
    /// since `base` is built upon; a change of the table's schema is not.
    ///
    /// Deletes the metadata files it wrote that no snapshot can name. The
    /// data files are the caller's.
    pub async fn commit(&self, base: TableState) -> CommitOutcome {
        // As Iceberg's Java library makes them: random and positive.
        let (a, b) = uuid::Uuid::new_v4().as_u64_pair();
        let snapshot_id = ((a ^ b) & i64::MAX as u64) as i64;
        let mut attempt = Attempt {
            append: self,
            snapshot_id,
            name: uuid::Uuid::new_v4().to_string(),
            manifest: None,
            lists: Vec::new(),
            retries: 0,
        };
        let outcome = attempt.run(base).await;
        match outcome {
            Ok(kept) => {
                attempt.clean(false, kept.as_deref()).await;
                CommitOutcome::Committed
            }
            Err(Failure::NotCommitted(e)) => {
                attempt.clean(true, None).await;
                CommitOutcome::NotCommitted(e)
            }
            Err(Failure::Unknown(reason)) => {
                CommitOutcome::Unknown(ConnectorError::WriteError(format!(
                    "the outcome of the commit to Iceberg table '{}.{}' is unknown: the rows \
                     were added if the table has snapshot {snapshot_id}. Its files are kept{}. \
                     Last answer: {reason}",
                    self.namespace,
                    self.table,
                    attempt
                        .lists
                        .last()
                        .map(|l| format!(", see '{l}'"))
                        .unwrap_or_default(),
                )))
            }
        }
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
    /// The manifest: its URI and size.
    manifest: Option<(String, usize)>,
    /// URIs of the manifest lists written, one per base.
    lists: Vec<String>,
    retries: u32,
}

impl Attempt<'_> {
    /// The manifest list the table's snapshot names, if that is known.
    async fn run(&mut self, mut base: TableState) -> Result<Option<String>, Failure> {
        let Append {
            client,
            namespace,
            table,
            ..
        } = *self.append;
        let mut request = self.request(&base).await?;
        // A request that requires the current base may have been applied, or
        // may still be.
        let mut unresolved = false;
        loop {
            let answer = client.commit_table(namespace, table, &request).await;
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
                match TableState::load(client, namespace, table).await {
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
                    return Err(self.stop(unresolved, &reason));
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
                return Err(self.not_committed(&format!("the table's {what} has changed")));
            }
            self.wait(unresolved, &reason).await?;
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

    fn not_committed(&self, reason: &str) -> Failure {
        Failure::NotCommitted(ConnectorError::WriteError(format!(
            "cannot commit to Iceberg table '{}.{}': {reason}",
            self.append.namespace, self.append.table
        )))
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

    /// Writes the metadata files for a snapshot on `base` and returns the
    /// commit that adds it.
    async fn request(&mut self, base: &TableState) -> Result<Value, ConnectorError> {
        if base.format_version != 2 {
            return Err(ConnectorError::UnsupportedOperation(format!(
                "writing Iceberg tables of format version {} is not supported",
                base.format_version
            )));
        }
        let spec = base
            .partition_spec()
            .ok_or_else(|| missing("default partition spec"))?;
        let files = self.append.files;
        let directory = match base.properties.get("write.metadata.path") {
            Some(path) => path.trim_end_matches('/').to_owned(),
            None => format!("{}/metadata", base.location.trim_end_matches('/')),
        };

        let (manifest, manifest_length) = match &self.manifest {
            Some(written) => written.clone(),
            None => {
                let info = ManifestInfo {
                    snapshot_id: self.snapshot_id,
                    schema: base.schema().ok_or_else(|| missing("current schema"))?,
                    partition_spec: spec,
                };
                let bytes = write_manifest(&info, files)?;
                let written = (format!("{directory}/{}-m0.avro", self.name), bytes.len());
                self.manifest = Some(written.clone());
                self.store(&written.0, bytes).await?;
                written
            }
        };

        let parent = base.main();
        let list = ManifestListInfo {
            snapshot_id: self.snapshot_id,
            parent_snapshot_id: parent,
            sequence_number: base.last_sequence_number + 1,
        };
        let mut entries = vec![ManifestListEntry::of_append(
            manifest,
            manifest_length,
            i32::try_from(base.default_spec_id).map_err(|_| missing("usable partition spec"))?,
            files,
            &list,
        )?];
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
            "summary": summary(self.append.query_id, files, parent.is_none(), totals),
        });
        if let Some(parent) = parent {
            snapshot["parent-snapshot-id"] = parent.into();
        }
        Ok(json!({
            "identifier": {"namespace": [self.append.namespace], "name": self.append.table},
            "requirements": [
                {"type": "assert-table-uuid", "uuid": base.table_uuid},
                {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent},
                {"type": "assert-current-schema-id", "current-schema-id": base.current_schema_id},
                {"type": "assert-default-spec-id", "default-spec-id": base.default_spec_id},
            ],
            "updates": [
                {"action": "add-snapshot", "snapshot": snapshot},
                {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
                 "snapshot-id": self.snapshot_id},
            ],
        }))
    }

    async fn store(&self, uri: &str, bytes: Vec<u8>) -> Result<(), ConnectorError> {
        let (store, path) = resolve(self.append.storage, uri)?;
        let stored = store.put(&path, bytes.into()).await;
        stored
            .map(|_| ())
            .map_err(|e| ConnectorError::WriteError(format!("cannot write '{uri}': {e}")))
    }

    /// Deletes the metadata files that no snapshot names: every manifest
    /// list but `kept`, and the manifest if nothing was committed. Without a
    /// `kept` after a commit all of them stay.
    async fn clean(&self, failed: bool, kept: Option<&str>) {
        let lists = self
            .lists
            .iter()
            .filter(|l| failed || kept.is_some_and(|kept| kept != l.as_str()));
        let manifest = self.manifest.iter().map(|(uri, _)| uri).filter(|_| failed);
        for uri in lists.chain(manifest) {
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
    let records = files.iter().map(|f| f.record_count).sum();
    let bytes = files.iter().map(|f| f.file_size_in_bytes).sum();
    let added: [(&str, i64); 3] = [
        ("data-files", files.len() as i64),
        ("records", records),
        ("files-size", bytes),
    ];
    let mut summary = BTreeMap::from([
        ("operation".to_owned(), "append".to_owned()),
        (QUERY_ID_KEY.to_owned(), query_id.to_owned()),
    ]);
    for (name, count) in added {
        summary.insert(format!("added-{name}"), count.to_string());
    }
    let unchanged = ["delete-files", "position-deletes", "equality-deletes"].map(|n| (n, 0));
    for (name, count) in added.into_iter().chain(unchanged) {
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
