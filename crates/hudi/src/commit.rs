//! What a completed commit says about itself.

use std::collections::HashMap;

use apache_avro::Reader;
use serde::Deserialize;

/// The metadata of a commit: JSON in timeline layout 1, Avro in layout 2.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct CommitMetadata {
    partition_to_write_stats: Option<HashMap<String, Vec<WriteStat>>>,
    extra_metadata: Option<HashMap<String, Option<String>>>,
    /// The file groups, by partition, that a `replacecommit` takes out.
    partition_to_replace_file_ids: Option<HashMap<String, Vec<String>>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct WriteStat {
    path: Option<String>,
    num_writes: Option<i64>,
}

/// What is used of it.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Commit {
    /// The table's schema, in Avro's JSON.
    pub schema: Option<String>,
    /// The commit is from a writer that keeps the history of the schema, so
    /// columns may have been renamed.
    pub keeps_schema_history: bool,
    /// The partitions and IDs of the file groups it takes out.
    pub replaced: Vec<(String, String)>,
    /// Rows in each file it wrote, by the file's path in the table.
    pub rows: HashMap<String, u64>,
}

impl Commit {
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, String> {
        let metadata: CommitMetadata = if bytes.starts_with(b"Obj\x01") {
            let mut records = Reader::new(bytes).map_err(|e| e.to_string())?;
            let record = records.next().ok_or("it has no record")?;
            let record = record.map_err(|e| e.to_string())?;
            // By way of JSON, whose strings may be optional or not.
            serde_json::Value::try_from(record)
                .map_err(|e| e.to_string())
                .and_then(|json| serde_json::from_value(json).map_err(|e| e.to_string()))?
        } else if bytes.is_empty() {
            // Hudi takes one for a commit that wrote nothing.
            CommitMetadata::default()
        } else {
            serde_json::from_slice(bytes).map_err(|e| e.to_string())?
        };
        let mut extra = metadata.extra_metadata.unwrap_or_default();
        let mut text = |key: &str| extra.remove(key).flatten().filter(|v| !v.is_empty());
        let stats = metadata.partition_to_write_stats.unwrap_or_default();
        let replaced = metadata.partition_to_replace_file_ids.unwrap_or_default();
        Ok(Self {
            schema: text("schema"),
            keeps_schema_history: text("latest_schema").is_some(),
            replaced: replaced
                .into_iter()
                .flat_map(|(partition, ids)| ids.into_iter().map(move |id| (partition.clone(), id)))
                .collect(),
            rows: stats
                .into_values()
                .flatten()
                .filter_map(|s| Some((s.path?, s.num_writes?.try_into().ok()?)))
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_with_nulls_and_unknown_fields() {
        let commit = Commit::parse(
            br#"{"partitionToWriteStats": {"p": [{"path": "p/f", "numWrites": 3, "x": {}},
                 {"path": null}]}, "compacted": false,
                 "extraMetadata": {"schema": "{}", "latest_schema": "", "k": null},
                 "partitionToReplaceFileIds": {"q": ["a", "b"]}}"#,
        )
        .unwrap();
        assert_eq!(commit.schema.as_deref(), Some("{}"));
        assert!(!commit.keeps_schema_history);
        assert_eq!(commit.rows, HashMap::from([("p/f".to_string(), 3)]));
        assert_eq!(commit.replaced.len(), 2);

        let nothing = br#"{"partitionToWriteStats": null, "extraMetadata": null}"#;
        assert_eq!(Commit::parse(nothing).unwrap(), Commit::default());
        assert_eq!(Commit::parse(b"").unwrap(), Commit::default());
        assert!(Commit::parse(b"{\"extra").is_err());
    }
}
