//! An open data or delete file, in any of Iceberg's three formats.
//!
//! Parquet files are read by the scan the connectors share
//! ([`arneb_connectors::parquet_scan`]), with filters pushed into it. For ORC
//! and Avro files the filters run above the scan, and the rows position
//! deletes take are dropped after they are decoded ([`RowFile::read_split`]).

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType as ArrowDataType, Field, Fields, TimeUnit};
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use orc_rust::schema::{DataType as OrcType, NamedColumn};
use orc_rust::{ArrowSchemaOptions, TimestampPrecision};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_pool::MemoryReservation;
use arneb_connectors::orc_scan::{is_positional_name, OrcFile};
use arneb_connectors::parquet_scan;
use arneb_connectors::storage::StorageRegistry;

use crate::avro::AvroFile;
use crate::datasource::{resolve, FileColumnMap};
use crate::manifest::FileFormat;
use crate::metadata::{field_id, with_field_id, MappedField};

/// Attribute of an ORC type with its field ID.
const ORC_ID_ATTRIBUTE: &str = "iceberg.id";

pub(crate) enum OpenFile {
    Parquet(parquet_scan::ParquetBuilder),
    Other(RowFile),
}

/// An open file that is not Parquet.
pub(crate) enum RowFile {
    Orc {
        file: Box<OrcFile>,
        /// The file's columns, with their field IDs.
        fields: Fields,
        precision: TimestampPrecision,
    },
    Avro(AvroFile),
}

/// The rows of a file that its position deletes or deletion vector take.
pub(crate) struct DeletedRows {
    /// Ascending, without repeats.
    pub positions: Vec<u64>,
    pub memory: MemoryReservation,
}

impl OpenFile {
    /// Opens a file to read columns of the types `wanted` from it.
    pub(crate) async fn open<'a>(
        storage: &StorageRegistry,
        uri: &str,
        format: FileFormat,
        wanted: impl IntoIterator<Item = &'a ArrowDataType>,
    ) -> Result<Self, ExecutionError> {
        let (store, path) =
            resolve(storage, uri).map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
        Ok(match format {
            FileFormat::Parquet => {
                Self::Parquet(parquet_scan::open_parquet_builder(&store, &path).await?)
            }
            FileFormat::Orc => {
                // An ORC file does not say how precise its timestamps are.
                let precision = if wanted.into_iter().any(has_nanoseconds) {
                    TimestampPrecision::Nanosecond
                } else {
                    TimestampPrecision::Microsecond
                };
                let file = Box::new(OrcFile::open(&store, &path).await?);
                let ids = file.type_attributes(ORC_ID_ATTRIBUTE);
                let fields = orc_fields(file.columns(), &ids, precision);
                let fields = fields
                    .map_err(|e| ExecutionError::InvalidOperation(format!("'{uri}': {e}")))?;
                // Of an old Hive version: the names of its columns are lost.
                if !fields.is_empty()
                    && fields
                        .iter()
                        .all(|f| field_id(f).is_none() && is_positional_name(f.name()))
                {
                    return Err(ExecutionError::InvalidOperation(format!(
                        "ORC file '{uri}' has neither field IDs nor the names of its columns"
                    )));
                }
                Self::Other(RowFile::Orc {
                    file,
                    fields,
                    precision,
                })
            }
            FileFormat::Avro => Self::Other(RowFile::Avro(AvroFile::open(&store, &path).await?)),
        })
    }

    /// Where the table's columns are in the file.
    pub(crate) fn columns(
        &self,
        name_mapping: &[MappedField],
    ) -> Result<FileColumnMap, ExecutionError> {
        Ok(match self {
            Self::Parquet(builder) => FileColumnMap::build(builder.parquet_schema(), name_mapping)?,
            Self::Other(RowFile::Orc { fields, .. }) => FileColumnMap::new(fields, name_mapping),
            Self::Other(RowFile::Avro(file)) => FileColumnMap::new(file.fields(), name_mapping),
        })
    }
}

impl RowFile {
    /// The rows of split `split` of `splits` that are not in `deleted`, with
    /// the file's columns at `roots` in ascending order, and about how many
    /// bytes of the file are held while they are read.
    pub(crate) fn read_split(
        self,
        roots: &[usize],
        batch_size: Option<usize>,
        (split, splits): (usize, usize),
        deleted: Option<DeletedRows>,
    ) -> (BoxStream<'static, Result<RecordBatch, ArnebError>>, usize) {
        let batch_size = batch_size.unwrap_or_else(arneb_connectors::file::scan_default_batch_size);
        let deleted = deleted.filter(|d| !d.positions.is_empty());
        match self {
            Self::Orc {
                file, precision, ..
            } => {
                let bytes = file.stripe_buffer_bytes(roots);
                let batches = file.read_split(roots, precision, batch_size, split, splits);
                let first_row = batches.first_row();
                (without_rows(batches, first_row, deleted), bytes)
            }
            Self::Avro(file) => {
                // How many rows are before a block is only known once all the
                // blocks before it are read.
                let (split, splits) = match (&deleted, split) {
                    (None, _) => (split, splits),
                    (Some(_), 0) => (0, 1),
                    (Some(_), _) => return (futures::stream::empty().boxed(), 0),
                };
                let bytes = file.buffer_bytes(splits);
                let batches = file.read_split(roots, batch_size, split, splits);
                (without_rows(batches, 0, deleted), bytes)
            }
        }
    }
}

/// `batches`, whose first row has the number `next_row` in its file, without
/// the rows of `deleted`.
fn without_rows(
    batches: impl Stream<Item = Result<RecordBatch, ArnebError>> + Send + 'static,
    mut next_row: u64,
    deleted: Option<DeletedRows>,
) -> BoxStream<'static, Result<RecordBatch, ArnebError>> {
    let Some(deleted) = deleted else {
        return batches.boxed();
    };
    batches
        .map(move |batch| {
            let batch = batch?;
            // Held as long as the positions are.
            let DeletedRows {
                positions,
                memory: _memory,
            } = &deleted;
            let first_row = next_row;
            next_row += batch.num_rows() as u64;
            let from = positions.partition_point(|row| *row < first_row);
            let to = positions.partition_point(|row| *row < next_row);
            if from == to {
                return Ok(batch);
            }
            let mut live = vec![true; batch.num_rows()];
            for row in &positions[from..to] {
                live[(row - first_row) as usize] = false;
            }
            let live = BooleanArray::from(live);
            Ok(filter_record_batch(&batch, &live).map_err(ExecutionError::from)?)
        })
        .boxed()
}

fn has_nanoseconds(data_type: &ArrowDataType) -> bool {
    match data_type {
        ArrowDataType::Timestamp(unit, _) => *unit == TimeUnit::Nanosecond,
        ArrowDataType::Struct(fields) => fields.iter().any(|f| has_nanoseconds(f.data_type())),
        ArrowDataType::List(part) | ArrowDataType::Map(part, _) => {
            has_nanoseconds(part.data_type())
        }
        _ => false,
    }
}

/// The columns or struct fields of an ORC file as orc-rust reads them, with
/// the field IDs in `ids` (by column index).
fn orc_fields(
    columns: &[NamedColumn],
    ids: &HashMap<usize, String>,
    precision: TimestampPrecision,
) -> Result<Fields, String> {
    let fields = columns.iter().map(|column| {
        let data_type = orc_type(column.data_type(), ids, precision)?;
        let field = Field::new(column.name(), data_type, true);
        Ok(match ids.get(&column.data_type().column_index()) {
            Some(id) => {
                let parsed = id.parse();
                let id = parsed.map_err(|_| {
                    format!("column '{}' has the invalid field ID '{id}'", column.name())
                })?;
                with_field_id(field, id)
            }
            None => field,
        })
    });
    fields.collect()
}

fn orc_type(
    data_type: &OrcType,
    ids: &HashMap<usize, String>,
    precision: TimestampPrecision,
) -> Result<ArrowDataType, String> {
    let options = ArrowSchemaOptions::new().with_timestamp_precision(precision);
    let plain = data_type.to_arrow_data_type_with_options(options);
    Ok(match (data_type, plain) {
        (OrcType::Struct { children, .. }, ArrowDataType::Struct(_)) => {
            ArrowDataType::Struct(orc_fields(children, ids, precision)?)
        }
        (OrcType::List { child, .. }, ArrowDataType::List(element)) => {
            let item = orc_type(child, ids, precision)?;
            ArrowDataType::List(Arc::new(element.as_ref().clone().with_data_type(item)))
        }
        (OrcType::Map { key, value, .. }, ArrowDataType::Map(entries, sorted)) => {
            let ArrowDataType::Struct(entry) = entries.data_type() else {
                return Err("a map without entries".to_string());
            };
            let parts = [(&entry[0], key), (&entry[1], value)];
            let entry = parts.into_iter().map(|(field, part)| {
                let part = orc_type(part, ids, precision)?;
                Ok(field.as_ref().clone().with_data_type(part))
            });
            let entry = ArrowDataType::Struct(entry.collect::<Result<_, String>>()?);
            let entries = entries.as_ref().clone().with_data_type(entry);
            ArrowDataType::Map(Arc::new(entries), sorted)
        }
        (_, plain) => plain,
    })
}
