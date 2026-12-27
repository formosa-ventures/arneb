//! An INT96 timestamp is read as microseconds, at any depth, and every other
//! column of the file keeps the type it had.

use std::sync::Arc;

use arneb_connectors::parquet_scan::{build_split_stream, open_parquet_builder};
use arrow::datatypes::Schema;
use arrow::util::display::array_value_to_string;
use futures::StreamExt;
use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::{ByteArray, Int96};
use parquet::file::{properties::WriterProperties, writer::SerializedFileWriter};
use parquet::schema::parser::parse_message_type;

/// INT96 columns next to INT64 nanoseconds, alone and inside each nested type.
const COLUMNS: &str = "message m {
    optional int64 nanos (TIMESTAMP(NANOS,false));
    optional int96 ts;
    optional int64 millis (TIMESTAMP(MILLIS,false));
    optional binary s (STRING);
    optional group st {
        optional int64 n (TIMESTAMP(NANOS,false));
        optional int96 t;
        optional group inner { required int96 t2; optional binary b (STRING); }
    }
    optional group map (MAP) {
        repeated group key_value {
            required int64 key (TIMESTAMP(NANOS,false));
            optional group value {
                optional int96 a;
                optional int64 b (TIMESTAMP(NANOS,false));
            }
        }
    }
    optional group list (LIST) { repeated group list { optional int96 day; } }
    optional group rows (LIST) {
        repeated group element {
            optional int64 n (TIMESTAMP(NANOS,false));
            optional int96 x;
        }
    }
    repeated int64 r (TIMESTAMP(NANOS,false));
    required int64 last (TIMESTAMP(NANOS,false));
    required int96 last96;
}";

/// One row of [`COLUMNS`]: 9999-12-31 in every INT96 column, 1234567891 in
/// every INT64 column.
fn write_file(path: &std::path::Path) {
    let schema = Arc::new(parse_message_type(COLUMNS).unwrap());
    let file = std::fs::File::create(path).unwrap();
    let mut writer =
        SerializedFileWriter::new(file, schema, Arc::new(WriterProperties::new())).unwrap();
    let mut row_group = writer.next_row_group().unwrap();
    while let Some(mut column) = row_group.next_column().unwrap() {
        macro_rules! write {
            ($column:expr, $value:expr) => {{
                let defined = $column.get_descriptor().max_def_level();
                $column
                    .write_batch(&[$value], Some(&[defined]), Some(&[0]))
                    .unwrap();
            }};
        }
        match column.untyped() {
            ColumnWriter::Int64ColumnWriter(c) => write!(c, 1_234_567_891),
            ColumnWriter::Int96ColumnWriter(c) => {
                let mut day = Int96::new();
                day.set_data(0, 0, 5_373_484);
                write!(c, day)
            }
            ColumnWriter::ByteArrayColumnWriter(c) => write!(c, ByteArray::from("a")),
            _ => unreachable!(),
        }
        column.close().unwrap();
    }
    row_group.close().unwrap();
    writer.close().unwrap();
}

/// The names of the fields, nested ones too, that differ between the schemas,
/// in the order of the file. Each may only go from nanoseconds to
/// microseconds.
fn changed(before: &Schema, after: &Schema) -> Vec<String> {
    let (before, after) = (format!("{before:#?}"), format!("{after:#?}"));
    assert_eq!(before.lines().count(), after.lines().count());
    let mut name = "";
    let mut names = Vec::new();
    for (old, new) in before.lines().zip(after.lines()) {
        if let Some(field) = old.trim().strip_prefix("name: ") {
            name = field.trim_matches([',', '"']);
        }
        if old != new {
            assert_eq!((old.trim(), new.trim()), ("Nanosecond,", "Microsecond,"));
            names.push(name.to_string());
        }
    }
    names
}

#[tokio::test]
async fn only_int96_columns_change_their_type() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("t.parquet");
    write_file(&file);
    let before = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&file).unwrap())
        .unwrap()
        .schema()
        .clone();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("t.parquet");
    store
        .put(&path, PutPayload::from(std::fs::read(&file).unwrap()))
        .await
        .unwrap();
    let builder = open_parquet_builder(&store, &path).await.unwrap();
    let after = builder.schema().clone();
    assert_eq!(
        changed(&before, &after),
        ["ts", "t", "t2", "a", "day", "x", "last96"]
    );

    let mut stream = build_split_stream(builder, &path, &[], &[], None, None, 0, 1).unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.schema().fields(), after.fields());
    let shown = |name: &str| array_value_to_string(batch.column_by_name(name).unwrap(), 0).unwrap();
    for name in ["ts", "st", "map", "list", "rows", "last96"] {
        let value = shown(name);
        assert!(value.contains("9999-12-31T00:00:00"), "{name}: {value}");
    }
    for name in ["nanos", "st", "map", "rows", "r", "last"] {
        let value = shown(name);
        assert!(
            value.contains("1970-01-01T00:00:01.234567891"),
            "{name}: {value}"
        );
    }
}
