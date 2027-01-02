//! Data and delete files in ORC and Avro.

use std::collections::HashMap;
use std::sync::Arc;

use apache_avro::types::Value;
use apache_avro::{Codec, DeflateSettings, Schema as AvroSchema, Writer};
use arrow::array::{Array, AsArray, RecordBatch, RecordBatchReader};
use arrow::datatypes::{DataType, Int32Type, Int64Type};
use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt};
use orc_rust::proto::{Footer, PostScript, StringPair};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prost::Message;

use arneb_common::types::{ScalarValue, TableReference};
use arneb_connectors::storage::StorageRegistry;
use arneb_execution::ScanContext;

use crate::catalog::METADATA_LOCATION_PARAM;
use crate::datasource::create_data_source;
use crate::metadata::field_id;
use crate::scan_tests::{eq, scan_rows};
use crate::scan_tests_deletes::{data, positions, File, Table, ABC};

/// The rows of a Parquet file as a file of `format`, with its field IDs.
pub(crate) fn rewritten(parquet: &[u8], format: &str) -> Vec<u8> {
    let bytes = bytes::Bytes::copy_from_slice(parquet);
    if format == "PARQUET" {
        return parquet.to_vec();
    }
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    // Several stripes, or blocks.
    let reader = reader.with_batch_size(7).build().unwrap();
    let schema = reader.schema();
    let batches: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
    let batches = if batches.is_empty() {
        vec![RecordBatch::new_empty(schema)]
    } else {
        batches
    };
    match format {
        "ORC" => orc(&batches, true),
        "AVRO" => avro(&batches, true),
        other => panic!("{other}"),
    }
}

/// An ORC file with a stripe for each batch.
fn orc(batches: &[RecordBatch], with_ids: bool) -> Vec<u8> {
    let mut bytes = Vec::new();
    let schema = batches[0].schema();
    let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, schema.clone())
        .try_build()
        .unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
        writer.flush_stripe().unwrap();
    }
    writer.close().unwrap();
    if !with_ids {
        return bytes;
    }
    // orc-rust does not write attributes: put them in the footer, which it
    // does not compress.
    let length = usize::from(bytes.pop().unwrap());
    let mut postscript = PostScript::decode(&bytes[bytes.len() - length..]).unwrap();
    bytes.truncate(bytes.len() - length);
    let start = bytes.len() - postscript.footer_length() as usize;
    let mut footer = Footer::decode(&bytes[start..]).unwrap();
    bytes.truncate(start);
    let columns = footer.types[0].subtypes.clone();
    for (column, field) in columns.into_iter().zip(schema.fields()) {
        footer.types[column as usize].attributes = vec![StringPair {
            key: Some("iceberg.id".to_string()),
            value: Some(field_id(field).unwrap().to_string()),
        }];
    }
    let footer = footer.encode_to_vec();
    postscript.footer_length = Some(footer.len() as u64);
    let postscript = postscript.encode_to_vec();
    bytes.extend(footer);
    bytes.extend(&postscript);
    bytes.push(postscript.len() as u8);
    bytes
}

/// An Avro file with a block for each batch.
pub(crate) fn avro(batches: &[RecordBatch], with_ids: bool) -> Vec<u8> {
    let fields = batches[0].schema();
    let fields = fields.fields().iter().map(|f| {
        let data_type = match f.data_type() {
            DataType::Int32 => "int",
            DataType::Int64 => "long",
            DataType::Utf8 => "string",
            other => panic!("{other}"),
        };
        let mut field = serde_json::json!({"name": f.name(), "type": ["null", data_type]});
        if with_ids {
            field["field-id"] = field_id(f).unwrap().into();
        }
        field
    });
    let fields: Vec<_> = fields.collect();
    let schema = serde_json::json!({"type": "record", "name": "table", "fields": fields});
    let schema = AvroSchema::parse_str(&schema.to_string()).unwrap();
    let mut writer = Writer::builder()
        .schema(&schema)
        .writer(Vec::new())
        .codec(Codec::Deflate(DeflateSettings::default()))
        .build()
        .unwrap();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let fields = batch.schema();
            let values = batch.columns().iter().zip(fields.fields()).map(|(c, f)| {
                let value = match c.data_type() {
                    _ if c.is_null(row) => return (f.name().clone(), null()),
                    DataType::Int32 => Value::Int(c.as_primitive::<Int32Type>().value(row)),
                    DataType::Int64 => Value::Long(c.as_primitive::<Int64Type>().value(row)),
                    _ => Value::String(c.as_string::<i32>().value(row).to_string()),
                };
                (f.name().clone(), Value::Union(1, Box::new(value)))
            });
            writer
                .append_value(Value::Record(values.collect()))
                .unwrap();
        }
        writer.flush().unwrap();
    }
    writer.into_inner().unwrap()
}

fn null() -> Value {
    Value::Union(0, Box::new(Value::Null))
}

fn numbered(rows: i64) -> Vec<(i64, Option<&'static str>)> {
    (0..rows).map(|id| (id, Some("x"))).collect()
}

#[tokio::test]
async fn columns_are_read_by_field_id() {
    for format in ["ORC", "AVRO"] {
        let files = [data("a", 1, &ABC).in_format(format)];
        let source = Table::new(&files).await.source(1).await.unwrap();
        // `name` is `old_name` in the file, which has neither of the others.
        let scan = ScanContext::default().with_projection(vec![1, 3, 4, 0]);
        let expected = ["a|NULL|42|1", "b|NULL|42|2", "c|NULL|42|3"];
        assert_eq!(scan_rows(&source, scan).await, expected, "{format}");
    }
}

#[tokio::test]
async fn every_split_reads_its_own_rows() {
    let rows = numbered(100);
    // Deletes of every kind of row: the first and last of stripes and blocks,
    // and a whole one.
    let deleted: Vec<(&str, i64)> = [0, 6, 7, 20, 99]
        .into_iter()
        .chain(35..42)
        .map(|row| ("a", row))
        .collect();
    for format in ["ORC", "AVRO"] {
        let data = data("a", 1, &rows).in_format(format);
        let deletes = positions("p", 2, &deleted).in_format(format);
        for (files, deleted) in [
            (vec![data.clone()], 0),
            (vec![data, deletes], deleted.len()),
        ] {
            let table = Table::new(&files).await;
            for parallelism in [1, 2, 3, 15, 16, 40, 150] {
                let source = table.source(parallelism).await.unwrap();
                assert_eq!(source.partition_count(), parallelism);
                for batch_size in [3, 1000] {
                    // Also without any column.
                    for columns in [vec![0], vec![3], vec![]] {
                        let mut scan = ScanContext::default().with_projection(columns.clone());
                        scan.batch_size = Some(batch_size);
                        let found = scan_rows(&source, scan).await;
                        let what = format!("{format} {parallelism} {batch_size} {columns:?}");
                        assert_eq!(found.len(), 100 - deleted, "{what}");
                        if columns == [0] {
                            let mut found: Vec<i64> =
                                found.iter().map(|id| id.parse().unwrap()).collect();
                            found.sort_unstable();
                            found.dedup();
                            assert_eq!(found.len(), 100 - deleted, "{what}");
                            assert!(deleted == 0 || !found.contains(&20), "{what}");
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn filters_are_left_to_the_filter_operator() {
    for format in ["ORC", "AVRO"] {
        let files = [data("a", 1, &ABC).in_format(format)];
        let source = Table::new(&files).await.source(1).await.unwrap();
        let mut scan = ScanContext::default().with_projection(vec![0]);
        scan.filters = vec![eq(0, ScalarValue::Int64(2))];
        assert_eq!(scan_rows(&source, scan).await, ["1", "2", "3"], "{format}");
    }
}

/// Files of a table that was not Iceberg's before.
#[tokio::test]
async fn files_without_field_ids_are_read_by_name() {
    let batches = |names: [&str; 2]| {
        let id = arrow::array::Int64Array::from(vec![1]);
        let name = arrow::array::StringArray::from(vec!["a"]);
        let id: arrow::array::ArrayRef = Arc::new(id);
        let name: arrow::array::ArrayRef = Arc::new(name);
        vec![RecordBatch::try_from_iter([(names[0], id), (names[1], name)]).unwrap()]
    };
    let table = |format, bytes| async move {
        let file = File {
            name: "a",
            sequence_number: 1,
            format: Some(format),
            bytes: Some(bytes),
            ..Default::default()
        };
        Table::new(&[file]).await.source(1).await.unwrap()
    };
    let scan = || ScanContext::default().with_projection(vec![1, 0]);
    let names = batches(["id", "name"]);
    for (format, bytes) in [("ORC", orc(&names, false)), ("AVRO", avro(&names, false))] {
        let source = table(format, bytes).await;
        assert_eq!(scan_rows(&source, scan()).await, ["a|1"], "{format}");
    }
    let lost = orc(&batches(["_col0", "_col1"]), false);
    let error = table("ORC", lost).await.scan(&scan(), 0).await.err();
    let error = error.unwrap().to_string();
    assert!(error.contains("nor the names of its columns"), "{error}");
}

#[tokio::test]
async fn a_damaged_file_is_an_error() {
    let rows = numbered(50);
    for format in ["ORC", "AVRO"] {
        let good = data("a", 1, &rows).in_format(format);
        let bytes = good.bytes.clone().unwrap();
        for damaged in [
            vec![],
            b"PAR1 is another format".to_vec(),
            bytes[..bytes.len() - 20].to_vec(),
            bytes[..30].to_vec(),
        ] {
            let length = damaged.len();
            let file = File {
                bytes: Some(damaged),
                ..good.clone()
            };
            let source = Table::new(&[file]).await.source(1).await.unwrap();
            let scan = ScanContext::default().with_projection(vec![0]);
            let result = match source.scan(&scan, 0).await {
                Ok(stream) => arneb_common::stream::collect_stream(stream).await.err(),
                Err(e) => Some(e.into()),
            };
            assert!(result.is_some(), "{format}, {length} bytes");
        }
    }
}

/// Tables written by Spark 4.0 with Iceberg 1.10: a file from before several
/// schema changes, one from after them, and a position delete file.
#[tokio::test]
async fn tables_that_spark_wrote() {
    for format in ["orc", "avro"] {
        let directory = format!("{}/testdata/spark_{format}", env!("CARGO_MANIFEST_DIR"));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for part in ["metadata", "data"] {
            for file in std::fs::read_dir(format!("{directory}/{part}")).unwrap() {
                let file = file.unwrap();
                let name = file.file_name().into_string().unwrap();
                let path = format!("rest/f/fixture_{format}/{part}/{name}");
                let bytes = std::fs::read(file.path()).unwrap();
                store.put(&path.into(), bytes.into()).await.unwrap();
            }
        }
        let storage = Arc::new(StorageRegistry::new());
        storage.register_store("s3://warehouse", store);
        let location = format!("s3://warehouse/rest/f/fixture_{format}/metadata/v10.metadata.json");
        let properties = HashMap::from([(METADATA_LOCATION_PARAM.to_string(), location)]);
        let table = TableReference::table("t");
        let source = create_data_source(&storage, &table, &properties);
        let source = source.await.unwrap();
        // a, bb, c, m, l, d, bin, tz, drp
        assert_eq!(
            scan_rows(&source, ScanContext::default()).await,
            [
                "1|one|1.5|{7: {x: 70, y: 1905-01-01T23:59:59.999999, z: }, 8: }|\
                 [{pp: 1, q: 1.25}, ]|1905-01-01|00ff|2024-02-29T01:02:03.123456Z|NULL",
                "30000000000|four|4.5|{-1: {x: 1, y: , z: 9}}|\
                 [{pp: 5, q: -0.01}]|2024-01-01|NULL|NULL|new",
                "3|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL",
            ],
            "{format}"
        );
    }
}
