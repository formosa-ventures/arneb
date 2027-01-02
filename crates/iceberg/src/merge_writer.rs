//! What a `MERGE` writes: new rows to data files, and the positions of the
//! rows they replace, and of those it only deletes, to delete files.

use std::collections::HashMap;

use arneb_common::error::{ConnectorError, DataErrorKind};
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{TableWriter, WrittenFile};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::{and, filter_record_batch, is_not_null, not};
use arrow::datatypes::Int64Type;
use arrow::error::ArrowError;
use async_trait::async_trait;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use roaring::RoaringTreemap;

use crate::datasource::read_object;
use crate::delete_writer::PositionDeleteWriter;
use crate::manifest_writer::NewDataFile;

/// Takes rows as `begin_merge` describes them.
pub(crate) struct MergeWriter {
    pub(crate) table: String,
    /// The names of the table's columns, and whether they take `NULL`.
    pub(crate) columns: Vec<(String, bool)>,
    pub(crate) rows: Box<dyn TableWriter>,
    pub(crate) deletes: Box<PositionDeleteWriter>,
    /// Rows deleted and not replaced.
    pub(crate) only_deleted: u64,
}

impl MergeWriter {
    /// The new rows of `batch`, and the IDs of the old ones.
    fn split(&mut self, batch: &RecordBatch) -> Result<[RecordBatch; 2], ArrowError> {
        let width = self.columns.len();
        let invalid = || ArrowError::SchemaError("they have other columns".to_owned());
        if batch.num_columns() < width + 2 {
            return Err(invalid());
        }
        let last = batch.num_columns() - 1;
        let written = batch.column(last).as_boolean_opt().ok_or_else(invalid)?;
        let replaces = is_not_null(batch.column(width))?;
        let replaces = and(&replaces, &is_not_null(written)?)?;
        // Without a value for a row it is neither.
        let deleted = and(&replaces, &not(written)?)?;
        self.only_deleted += deleted.true_count() as u64;
        let new = batch.project(&(0..width).collect::<Vec<_>>())?;
        let old = batch.project(&(width..last).collect::<Vec<_>>())?;
        Ok([
            filter_record_batch(&new, written)?,
            filter_record_batch(&old, &replaces)?,
        ])
    }

    fn check_nulls(&self, new: &RecordBatch) -> Result<(), ConnectorError> {
        for ((name, nullable), column) in self.columns.iter().zip(new.columns()) {
            if !nullable && column.null_count() > 0 {
                return Err(ConnectorError::Data {
                    kind: DataErrorKind::NotNullViolation,
                    message: format!(
                        "null value in column \"{name}\" of relation \"{}\" violates not-null \
                         constraint",
                        self.table
                    ),
                });
            }
        }
        Ok(())
    }
}

#[async_trait]
impl TableWriter for MergeWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        let split = self.split(&batch);
        let [new, old] = split
            .map_err(|e| ConnectorError::WriteError(format!("invalid rows of a MERGE: {e}")))?;
        self.check_nulls(&new)?;
        if old.num_rows() > 0 {
            self.deletes.write(old).await?;
            if self.deletes.repeated() {
                return Err(several_matches());
            }
        }
        if new.num_rows() > 0 {
            self.rows.write(new).await?;
        }
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<Vec<WrittenFile>, ConnectorError> {
        let mut files = self.rows.finish().await?;
        // Those that are replaced count with the new rows. Which of the delete
        // files has the others does not matter.
        let mut rows = self.only_deleted;
        for file in self.deletes.finish().await? {
            files.push(WrittenFile {
                rows: std::mem::take(&mut rows),
                ..file
            });
        }
        Ok(files)
    }

    async fn abort(self: Box<Self>) {
        self.rows.abort().await;
        self.deletes.abort().await;
    }
}

fn several_matches() -> ConnectorError {
    ConnectorError::Data {
        kind: DataErrorKind::MultipleMatches,
        message: "MERGE: several rows of the source change the same row of the table; \
                  aggregate the source, or match on more columns"
            .to_owned(),
    }
}

/// Fails if two of `files` delete the same row. Each writer has checked its
/// own rows, but those of one data file can be with several.
pub(crate) async fn check_matched_once(
    storage: &StorageRegistry,
    files: &[NewDataFile],
) -> Result<(), ConnectorError> {
    let mut by_data_file: HashMap<&str, Vec<&str>> = HashMap::new();
    for file in files {
        if let Some(deletes) = &file.deletes {
            let of = by_data_file.entry(&deletes.data_file).or_default();
            of.push(&file.file_path);
        }
    }
    let failed =
        |uri: &str, why: String| ConnectorError::ReadError(format!("delete file '{uri}': {why}"));
    for of in by_data_file.into_values().filter(|of| of.len() > 1) {
        let mut seen = RoaringTreemap::new();
        for uri in of {
            let bytes = read_object(storage, uri).await?;
            let batches = ParquetRecordBatchReaderBuilder::try_new(bytes);
            let batches = batches.and_then(|b| b.build());
            for batch in batches.map_err(|e| failed(uri, e.to_string()))? {
                let batch = batch.map_err(|e| failed(uri, e.to_string()))?;
                let positions = batch.column(1).as_primitive_opt::<Int64Type>();
                let positions =
                    positions.ok_or_else(|| failed(uri, "it has no positions".to_owned()))?;
                for position in positions.values() {
                    if !seen.insert(*position as u64) {
                        return Err(several_matches());
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}
