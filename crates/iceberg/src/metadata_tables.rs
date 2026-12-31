//! `"orders$snapshots"`, `"orders$history"` and `"orders$refs"`: what the
//! table metadata of `orders` says about its snapshots, as tables. Names,
//! columns and contents are Trino's.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Int32Array, Int64Array, MapBuilder, MapFieldNames, StringArray,
    StringBuilder, TimestampMillisecondArray,
};
use arrow::record_batch::RecordBatch;

use arneb_catalog::{TableProvider, TableStatistics};
use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, DataType, TimeUnit};
use arneb_execution::{column_info_to_arrow_schema, InMemoryDataSource};

use crate::metadata::{Snapshot, TableMetadata};

/// Table property that says which metadata table a scan reads.
pub(crate) const METADATA_TABLE_PROP: &str = "metadata_table";

/// A metadata table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataTable {
    /// Every snapshot that is still there.
    Snapshots,
    /// Which snapshot was current from when on.
    History,
    /// The branches and tags.
    Refs,
}

impl MetadataTable {
    /// The table and the metadata table `name` stands for, `None` if it is
    /// the name of no metadata table.
    pub fn split(name: &str) -> Option<(&str, Self)> {
        let (table, kind) = name.rsplit_once('$')?;
        (!table.is_empty()).then_some((table, Self::from_name(kind)?))
    }

    fn from_name(name: &str) -> Option<Self> {
        match name {
            "snapshots" => Some(Self::Snapshots),
            "history" => Some(Self::History),
            "refs" => Some(Self::Refs),
            _ => None,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Snapshots => "snapshots",
            Self::History => "history",
            Self::Refs => "refs",
        }
    }

    pub(crate) fn columns(self) -> Vec<ColumnInfo> {
        let time = DataType::Timestamp {
            unit: TimeUnit::Millisecond,
            timezone: Some("UTC".to_string()),
        };
        let columns = match self {
            Self::Snapshots => vec![
                ("committed_at", time),
                ("snapshot_id", DataType::Int64),
                ("parent_id", DataType::Int64),
                ("operation", DataType::Utf8),
                ("manifest_list", DataType::Utf8),
                (
                    "summary",
                    DataType::Map(Box::new(DataType::Utf8), Box::new(DataType::Utf8)),
                ),
            ],
            Self::History => vec![
                ("made_current_at", time),
                ("snapshot_id", DataType::Int64),
                ("parent_id", DataType::Int64),
                ("is_current_ancestor", DataType::Boolean),
            ],
            Self::Refs => vec![
                ("name", DataType::Utf8),
                ("type", DataType::Utf8),
                ("snapshot_id", DataType::Int64),
                ("max_reference_age_in_ms", DataType::Int64),
                ("min_snapshots_to_keep", DataType::Int32),
                ("max_snapshot_age_in_ms", DataType::Int64),
            ],
        };
        let column = |(name, data_type): (&str, DataType)| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
        };
        columns.into_iter().map(column).collect()
    }

    /// The data source of the metadata table that `name`, the value of
    /// [`METADATA_TABLE_PROP`], stands for.
    pub(crate) fn data_source(
        name: &str,
        md: &TableMetadata,
    ) -> Result<InMemoryDataSource, ConnectorError> {
        let table = Self::from_name(name).ok_or_else(|| {
            ConnectorError::ReadError(format!("invalid {METADATA_TABLE_PROP} property '{name}'"))
        })?;
        let columns = table.columns();
        let schema = column_info_to_arrow_schema(&columns);
        let batch = RecordBatch::try_new(schema, table.arrays(md))
            .map_err(|e| ConnectorError::ReadError(format!("metadata table '{name}': {e}")))?;
        Ok(InMemoryDataSource::new(columns, vec![batch]))
    }

    fn arrays(self, md: &TableMetadata) -> Vec<ArrayRef> {
        match self {
            Self::Snapshots => {
                let all = &md.snapshots;
                vec![
                    times(all.iter().map(|s| s.timestamp_ms)),
                    longs(all.iter().map(|s| Some(s.snapshot_id))),
                    longs(all.iter().map(|s| s.parent_snapshot_id)),
                    texts(all.iter().map(|s| s.summary.get("operation").cloned())),
                    texts(all.iter().map(|s| s.manifest_list.clone())),
                    summaries(all),
                ]
            }
            Self::History => {
                let log = &md.snapshot_log;
                let parent = |id| md.snapshot(id).and_then(|s| s.parent_snapshot_id);
                let current = current_ancestors(md);
                let is_current = log.iter().map(|e| Some(current.contains(&e.snapshot_id)));
                vec![
                    times(log.iter().map(|e| Some(e.timestamp_ms))),
                    longs(log.iter().map(|e| Some(e.snapshot_id))),
                    longs(log.iter().map(|e| parent(e.snapshot_id))),
                    Arc::new(is_current.collect::<BooleanArray>()),
                ]
            }
            Self::Refs => {
                let refs = md.refs();
                let min_kept = refs.iter().map(|(_, r)| r.min_snapshots_to_keep);
                vec![
                    texts(refs.iter().map(|(name, _)| Some(name.clone()))),
                    texts(refs.iter().map(|(_, r)| Some(r.kind.to_uppercase()))),
                    longs(refs.iter().map(|(_, r)| Some(r.snapshot_id))),
                    longs(refs.iter().map(|(_, r)| r.max_ref_age_ms)),
                    Arc::new(min_kept.collect::<Int32Array>()),
                    longs(refs.iter().map(|(_, r)| r.max_snapshot_age_ms)),
                ]
            }
        }
    }
}

fn times(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    let values: TimestampMillisecondArray = values.collect();
    Arc::new(values.with_timezone("UTC"))
}

fn longs(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(values.collect::<Int64Array>())
}

fn texts(values: impl Iterator<Item = Option<String>>) -> ArrayRef {
    Arc::new(values.collect::<StringArray>())
}

/// The summaries, by key, without `operation`, which has a column.
fn summaries(snapshots: &[Snapshot]) -> ArrayRef {
    let names = MapFieldNames {
        entry: "entries".to_string(),
        key: "key".to_string(),
        value: "value".to_string(),
    };
    let text = StringBuilder::new;
    let mut maps = MapBuilder::new(Some(names), text(), text());
    for snapshot in snapshots {
        let mut entries: Vec<_> = snapshot.summary.iter().collect();
        entries.sort();
        for (key, value) in entries.into_iter().filter(|(key, _)| *key != "operation") {
            maps.keys().append_value(key);
            maps.values().append_value(value);
        }
        // As many keys as values were added.
        maps.append(true).expect("a value for every key");
    }
    Arc::new(maps.finish())
}

/// The current snapshot and those it came from.
fn current_ancestors(md: &TableMetadata) -> HashSet<i64> {
    let mut found = HashSet::new();
    let mut next = md.current_snapshot_id;
    // A snapshot seen before would be a circle.
    while let Some(id) = next.filter(|id| found.insert(*id)) {
        next = md.snapshot(id).and_then(|s| s.parent_snapshot_id);
    }
    found
}

/// A metadata table of one table.
#[derive(Debug)]
pub(crate) struct MetadataTableProvider {
    pub(crate) table: MetadataTable,
    pub(crate) properties: HashMap<String, String>,
    pub(crate) metadata: Arc<TableMetadata>,
    /// The name of the table it is about: who may not read that may not
    /// read this either.
    pub(crate) canonical_name: Option<(String, String)>,
}

impl TableProvider for MetadataTableProvider {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.table.columns()
    }

    fn properties(&self) -> HashMap<String, String> {
        self.properties.clone()
    }

    fn statistics(&self) -> Option<TableStatistics> {
        let rows = match self.table {
            MetadataTable::Snapshots => self.metadata.snapshots.len(),
            MetadataTable::History => self.metadata.snapshot_log.len(),
            MetadataTable::Refs => self.metadata.refs().len(),
        };
        Some(TableStatistics {
            row_count: Some(rows as u64),
            ..Default::default()
        })
    }

    fn canonical_name(&self) -> Option<(String, String)> {
        self.canonical_name.clone()
    }
}
