//! The next metadata file of a table whose catalog only keeps the location
//! of the current one, such as a Hive Metastore.
//!
//! The file is changed as JSON, so whatever Arneb does not know in it stays.

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use object_store::ObjectStoreExt;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tracing::warn;

use crate::commit::TableState;
use crate::datasource::{read_object, resolve};
use crate::metadata::gunzipped;
use crate::table_catalog::CommitAnswer;

/// Entries of the metadata log when the table does not say how many.
const PREVIOUS_VERSIONS_MAX: usize = 100;

/// A table's metadata file.
#[derive(Debug)]
pub struct MetadataFile {
    location: String,
    content: Map<String, Value>,
}

/// A file made by [`MetadataFile::next`], which no table names yet.
#[derive(Debug)]
pub struct NextMetadataFile {
    file: MetadataFile,
    /// Older files to delete once the table names this one.
    expired: Vec<String>,
}

impl MetadataFile {
    /// Reads the file at `location`.
    pub async fn read(storage: &StorageRegistry, location: &str) -> Result<Self, ConnectorError> {
        let bytes = read_object(storage, location).await?;
        let invalid = |e: String| {
            ConnectorError::ReadError(format!("invalid Iceberg metadata file '{location}': {e}"))
        };
        let json = gunzipped(&bytes).map_err(|e| invalid(e.to_string()))?;
        Ok(Self {
            location: location.to_owned(),
            content: serde_json::from_slice(&json).map_err(|e| invalid(e.to_string()))?,
        })
    }

    /// The part of the metadata that a commit is built on.
    pub fn state(&self) -> Result<TableState, ConnectorError> {
        TableState::deserialize(&self.content).map_err(|e| {
            ConnectorError::ReadError(format!(
                "invalid Iceberg metadata file '{}': {e}",
                self.location
            ))
        })
    }

    /// Whether the table once was at the metadata file `location`, or still
    /// is, as far as the metadata log goes back.
    pub fn follows(&self, location: &str) -> bool {
        self.location == location
            || self
                .array("metadata-log")
                .iter()
                .any(|e| e["metadata-file"] == location)
    }

    /// The table property `name`.
    pub fn property(&self, name: &str) -> Option<&str> {
        self.content.get("properties")?.get(name)?.as_str()
    }

    fn array(&self, name: &str) -> &[Value] {
        match self.content.get(name) {
            Some(Value::Array(values)) => values,
            _ => &[],
        }
    }

    fn number(&self, name: &str) -> Option<i64> {
        self.content.get(name)?.as_i64()
    }

    fn push(&mut self, name: &str, value: Value) {
        match self.content.get_mut(name) {
            Some(Value::Array(values)) => values.push(value),
            _ => {
                self.content.insert(name.to_owned(), json!([value]));
            }
        }
    }

    /// The metadata after `request`, a commit as the REST specification has
    /// it, with only the requirements and updates that an append has.
    pub fn next(mut self, request: &Value) -> Result<NextMetadataFile, CommitAnswer> {
        let list = |name: &str| request[name].as_array().cloned().unwrap_or_default();
        for requirement in list("requirements") {
            self.require(&requirement)?;
        }
        let before = self.number("last-updated-ms").unwrap_or(0);
        for update in list("updates") {
            self.update(&update)?;
        }

        let replaced = json!({"timestamp-ms": before, "metadata-file": self.location});
        self.push("metadata-log", replaced);
        let keep = self
            .property("write.metadata.previous-versions-max")
            .and_then(|n| n.parse().ok())
            .unwrap_or(PREVIOUS_VERSIONS_MAX)
            .max(1);
        let mut expired = Vec::new();
        if let Some(Value::Array(log)) = self.content.get_mut("metadata-log") {
            let old = log.len().saturating_sub(keep);
            expired.extend(log.drain(..old));
        }
        let delete = self
            .property("write.metadata.delete-after-commit.enabled")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let expired = expired
            .iter()
            .filter(|_| delete)
            .filter_map(|e| Some(e["metadata-file"].as_str()?.to_owned()))
            .collect();

        self.location = format!(
            "{}/{:05}-{}.metadata.json",
            self.directory()?,
            version(&self.location).map_or(0, |v| v + 1),
            uuid::Uuid::new_v4()
        );
        Ok(NextMetadataFile {
            file: self,
            expired,
        })
    }

    fn directory(&self) -> Result<String, CommitAnswer> {
        if let Some(path) = self.property("write.metadata.path") {
            return Ok(path.trim_end_matches('/').to_owned());
        }
        let location = self.content.get("location").and_then(Value::as_str);
        location
            .map(|l| format!("{}/metadata", l.trim_end_matches('/')))
            .ok_or_else(|| CommitAnswer::Rejected("the table metadata has no location".to_owned()))
    }

    /// The snapshot `main` is at; -1 stands for none in old files.
    fn main(&self) -> Option<i64> {
        self.number("current-snapshot-id").filter(|id| *id != -1)
    }

    fn require(&self, requirement: &Value) -> Result<(), CommitAnswer> {
        let kind = requirement["type"].as_str().unwrap_or_default();
        let holds = match kind {
            "assert-table-uuid" => {
                self.content.get("table-uuid").and_then(Value::as_str)
                    == requirement["uuid"].as_str()
            }
            "assert-ref-snapshot-id" if requirement["ref"] == "main" => {
                self.main() == requirement["snapshot-id"].as_i64()
            }
            "assert-current-schema-id" => {
                self.number("current-schema-id") == requirement["current-schema-id"].as_i64()
            }
            "assert-default-spec-id" => {
                self.number("default-spec-id") == requirement["default-spec-id"].as_i64()
            }
            _ => return Err(unsupported(requirement)),
        };
        if holds {
            return Ok(());
        }
        Err(CommitAnswer::Conflict(format!(
            "the table has changed ({kind} does not hold)"
        )))
    }

    fn update(&mut self, update: &Value) -> Result<(), CommitAnswer> {
        match update["action"].as_str() {
            Some("add-snapshot") => {
                let snapshot = &update["snapshot"];
                let last = self.number("last-sequence-number").unwrap_or(0);
                let sequence = snapshot["sequence-number"].as_i64().unwrap_or(0);
                // A commit to another branch takes one, too.
                if sequence <= last {
                    return Err(CommitAnswer::Conflict(format!(
                        "sequence number {sequence} is taken, the table is at {last}"
                    )));
                }
                self.content
                    .insert("last-sequence-number".to_owned(), sequence.into());
                self.push("snapshots", snapshot.clone());
            }
            Some("set-snapshot-ref") if update["ref-name"] == "main" => {
                let id = &update["snapshot-id"];
                let snapshot = self
                    .array("snapshots")
                    .iter()
                    .find(|s| s["snapshot-id"] == *id);
                let at = snapshot
                    .and_then(|s| s["timestamp-ms"].as_i64())
                    .ok_or_else(|| unsupported(update))?;
                let mut reference = update.clone();
                if let Some(fields) = reference.as_object_mut() {
                    fields.retain(|k, _| k != "action" && k != "ref-name");
                }
                match self.content.get_mut("refs") {
                    Some(Value::Object(refs)) => {
                        refs.insert("main".to_owned(), reference);
                    }
                    _ => {
                        self.content
                            .insert("refs".to_owned(), json!({"main": reference}));
                    }
                }
                self.content
                    .insert("current-snapshot-id".to_owned(), id.clone());
                self.push(
                    "snapshot-log",
                    json!({"timestamp-ms": at, "snapshot-id": id}),
                );
                let updated = self.number("last-updated-ms").unwrap_or(0).max(at);
                self.content
                    .insert("last-updated-ms".to_owned(), updated.into());
            }
            _ => return Err(unsupported(update)),
        }
        Ok(())
    }
}

impl NextMetadataFile {
    /// Where the file goes.
    pub fn location(&self) -> &str {
        &self.file.location
    }

    /// Parameters that a Hive Metastore keeps about the table for others to
    /// look at, as Iceberg's Java library sets them.
    pub fn parameters(&self) -> Vec<(&'static str, String)> {
        let file = &self.file;
        let snapshots = file.array("snapshots");
        let mut parameters = vec![("snapshot-count", snapshots.len().to_string())];
        let current = file
            .main()
            .and_then(|id| snapshots.iter().find(|s| s["snapshot-id"] == id));
        let Some(current) = current else {
            return parameters;
        };
        parameters.push(("current-snapshot-id", current["snapshot-id"].to_string()));
        parameters.push((
            "current-snapshot-timestamp-ms",
            current["timestamp-ms"].to_string(),
        ));
        let summary = &current["summary"];
        parameters.push(("current-snapshot-summary", summary.to_string()));
        for (parameter, total) in [
            ("numFiles", "total-data-files"),
            ("numRows", "total-records"),
            ("totalSize", "total-files-size"),
        ] {
            if let Some(total) = summary[total].as_str() {
                parameters.push((parameter, total.to_owned()));
            }
        }
        parameters
    }

    /// Writes the file.
    pub async fn write(&self, storage: &StorageRegistry) -> Result<(), ConnectorError> {
        let uri = &self.file.location;
        let failed = |e: String| ConnectorError::WriteError(format!("cannot write '{uri}': {e}"));
        let bytes = serde_json::to_vec(&self.file.content).map_err(|e| failed(e.to_string()))?;
        let (store, path) = resolve(storage, uri)?;
        store
            .put(&path, bytes.into())
            .await
            .map_err(|e| failed(e.to_string()))?;
        Ok(())
    }

    /// Deletes the file, which no table names.
    pub async fn discard(&self, storage: &StorageRegistry) {
        delete(storage, &self.file.location).await;
    }

    /// Deletes the older files that the table does not want to keep.
    pub async fn delete_expired(&self, storage: &StorageRegistry) {
        for uri in &self.expired {
            delete(storage, uri).await;
        }
    }
}

async fn delete(storage: &StorageRegistry, uri: &str) {
    let deleted = match resolve(storage, uri) {
        Ok((store, path)) => store.delete(&path).await.map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    if let Err(error) = deleted {
        warn!(uri, error, "cannot delete an unused Iceberg metadata file");
    }
}

fn unsupported(part: &Value) -> CommitAnswer {
    CommitAnswer::Rejected(format!("unsupported part of a commit: {part}"))
}

/// The number that the name of a metadata file begins with.
fn version(location: &str) -> Option<u64> {
    let name = location.rsplit('/').next()?;
    name.split_once('-')?.0.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "s3://b/t/metadata/00041-aa.metadata.json";

    fn file(change: impl FnOnce(&mut Value)) -> MetadataFile {
        let mut content = json!({
            "format-version": 2, "table-uuid": "u", "location": "s3://b/t/",
            "last-sequence-number": 4, "last-updated-ms": 1000,
            "current-schema-id": 1, "schemas": [], "default-spec-id": 0, "partition-specs": [],
            "current-snapshot-id": 7,
            "snapshots": [{"snapshot-id": 7, "timestamp-ms": 900, "future": [1.5]}],
            "snapshot-log": [{"snapshot-id": 7, "timestamp-ms": 900}],
            "refs": {"main": {"snapshot-id": 7, "type": "branch"},
                     "audit": {"snapshot-id": 7, "type": "tag"}},
            "statistics": [{"snapshot-id": 7, "blob-metadata": []}],
            "unknown-to-arneb": {"a": [null, 9007199254740993i64]},
        });
        change(&mut content);
        let Value::Object(content) = content else {
            unreachable!()
        };
        MetadataFile {
            location: BASE.to_owned(),
            content,
        }
    }

    fn append() -> Value {
        json!({
            "requirements": [
                {"type": "assert-table-uuid", "uuid": "u"},
                {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 7},
                {"type": "assert-current-schema-id", "current-schema-id": 1},
                {"type": "assert-default-spec-id", "default-spec-id": 0},
            ],
            "updates": [
                {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": 8, "parent-snapshot-id": 7, "sequence-number": 5,
                    "timestamp-ms": 2000, "summary": {"total-records": "3"}}},
                {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
                 "snapshot-id": 8, "max-ref-age-ms": 5},
            ],
        })
    }

    #[test]
    fn an_append_keeps_what_it_does_not_know() {
        let before = Value::Object(file(|_| {}).content);
        let next = file(|_| {}).next(&append()).unwrap();
        let name = next.location().strip_prefix("s3://b/t/metadata/00042-");
        assert!(name.unwrap().ends_with(".metadata.json"));
        let after = &next.file.content;
        for same in ["statistics", "unknown-to-arneb", "location", "table-uuid"] {
            assert_eq!(after[same], before[same], "{same}");
        }
        assert_eq!(after["snapshots"][0], before["snapshots"][0]);
        assert_eq!(after["snapshots"][1]["snapshot-id"], 8);
        assert_eq!(after["current-snapshot-id"], 8);
        assert_eq!(after["last-sequence-number"], 5);
        assert_eq!(after["last-updated-ms"], 2000);
        assert_eq!(after["refs"]["audit"], before["refs"]["audit"]);
        assert_eq!(
            after["refs"]["main"],
            json!({"type": "branch", "snapshot-id": 8, "max-ref-age-ms": 5})
        );
        assert_eq!(
            after["snapshot-log"][1],
            json!({"timestamp-ms": 2000, "snapshot-id": 8})
        );
        assert_eq!(
            after["metadata-log"],
            json!([{"timestamp-ms": 1000, "metadata-file": BASE}])
        );
        assert!(next.file.follows(BASE) && next.file.follows(next.location()));
        assert!(next.parameters().contains(&("numRows", "3".to_owned())));
    }

    #[test]
    fn a_table_that_has_changed_is_a_conflict() {
        let changes: [(&str, Value); 5] = [
            ("table-uuid", "other".into()),
            ("current-snapshot-id", 9.into()),
            ("current-schema-id", 2.into()),
            ("default-spec-id", 1.into()),
            // By a commit to another branch.
            ("last-sequence-number", 5.into()),
        ];
        for (name, value) in changes {
            let answer = file(|c| c[name] = value).next(&append()).unwrap_err();
            assert!(matches!(answer, CommitAnswer::Conflict(_)), "{name}");
        }
    }

    #[test]
    fn what_it_cannot_apply_is_refused() {
        for (part, content) in [
            ("requirements", json!({"type": "assert-create"})),
            ("updates", json!({"action": "add-schema", "schema": {}})),
        ] {
            let mut request = append();
            request[part].as_array_mut().unwrap().push(content);
            let answer = file(|_| {}).next(&request).unwrap_err();
            assert!(matches!(answer, CommitAnswer::Rejected(_)), "{part}");
        }
    }

    #[test]
    fn the_metadata_log_is_as_long_as_the_table_wants() {
        let log = |delete: &str| {
            let next = file(|c| {
                c["metadata-log"] = json!([
                    {"timestamp-ms": 1, "metadata-file": "a"},
                    {"timestamp-ms": 2, "metadata-file": "b"},
                ]);
                c["properties"] = json!({
                    "write.metadata.previous-versions-max": "2",
                    "write.metadata.delete-after-commit.enabled": delete,
                });
            });
            next.next(&append()).unwrap()
        };
        let next = log("true");
        let files: Vec<_> = next.file.array("metadata-log").iter().collect();
        assert_eq!(files.len(), 2);
        assert_eq!(files[0]["metadata-file"], "b");
        assert_eq!(files[1]["metadata-file"], BASE);
        assert_eq!(next.expired, ["a"]);
        assert!(log("false").expired.is_empty());
    }

    #[test]
    fn a_name_without_a_number_begins_at_zero() {
        assert_eq!(version("s3://b/00007-x.metadata.json"), Some(7));
        assert_eq!(version("s3://b/v3.metadata.json"), None);
        let mut first = file(|c| {
            c["properties"] = json!({"write.metadata.path": "s3://b/elsewhere/"});
        });
        first.location = "s3://b/t/metadata/v3.metadata.json".to_owned();
        let next = first.next(&append()).unwrap();
        assert!(next.location().starts_with("s3://b/elsewhere/00000-"));
    }
}
