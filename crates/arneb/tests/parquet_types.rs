//! Parquet files with columns of Arrow types that SQL has no counterpart of,
//! as pandas and pyarrow write them (#708): unsigned integers, dictionaries,
//! the large and view layouts of text and bytes, and more.

use std::path::Path;
use std::sync::Arc;

use arneb::Connection;
use arrow::array::{
    ArrayRef, BinaryViewArray, Date64Array, Decimal256Array, Decimal32Array, Decimal64Array,
    DictionaryArray, DurationSecondArray, FixedSizeBinaryArray, FixedSizeListArray, Float32Array,
    Int32Array, LargeBinaryArray, LargeListArray, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, StructArray, Time64MicrosecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow::datatypes::{i256, DataType, Field, Float32Type, Int32Type, TimeUnit, UInt32Type};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

/// `id` 0 to 3 and `k`, two rows to a row group, so that a filter meets
/// statistics.
fn write(path: &Path, k: ArrayRef) {
    let ids: ArrayRef = Arc::new(Int32Array::from(vec![0, 1, 2, 3]));
    let batch = RecordBatch::try_from_iter_with_nullable([("id", ids, true), ("k", k, true)]);
    write_batch(path, batch.unwrap());
}

fn write_batch(path: &Path, batch: RecordBatch) {
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// The rows of `sql`, their columns joined with `|`, or the error.
async fn rows(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let result = conn.sql(sql).await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for batch in result.batches() {
        for i in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| match c.is_null(i) {
                    true => "NULL".to_string(),
                    false => arrow::util::display::array_value_to_string(c, i).unwrap(),
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    Ok(out)
}

/// A column of four values, the type it is read as, and the values as text.
fn columns() -> Vec<(&'static str, ArrayRef, DataType, [&'static str; 4])> {
    let text = [Some("b"), Some("a"), None, Some("é")];
    let texts = ["b", "a", "NULL", "é"];
    let bytes: Vec<Option<&[u8]>> = vec![Some(b"ab"), Some(b"aa"), None, Some(b"\x00\xff")];
    let hex = ["6162", "6161", "NULL", "00ff"];
    let decimals = ["1.25", "-1.00", "NULL", "9.99"];
    let list = |element| DataType::List(Arc::new(Field::new("item", element, true)));
    vec![
        (
            "uint8",
            Arc::new(UInt8Array::from(vec![Some(0), Some(200), None, Some(255)])),
            DataType::Int16,
            ["0", "200", "NULL", "255"],
        ),
        (
            "uint16",
            Arc::new(UInt16Array::from(vec![
                Some(0),
                Some(40000),
                None,
                Some(65535),
            ])),
            DataType::Int32,
            ["0", "40000", "NULL", "65535"],
        ),
        (
            "uint32",
            Arc::new(UInt32Array::from(vec![
                Some(1),
                Some(3_000_000_000),
                None,
                Some(u32::MAX),
            ])),
            DataType::Int64,
            ["1", "3000000000", "NULL", "4294967295"],
        ),
        (
            "uint64",
            Arc::new(UInt64Array::from(vec![
                Some(1),
                Some(1 << 63),
                None,
                Some(u64::MAX),
            ])),
            DataType::Decimal128(20, 0),
            ["1", "9223372036854775808", "NULL", "18446744073709551615"],
        ),
        (
            "float16",
            arrow::compute::cast(
                &Float32Array::from(vec![Some(0.5), Some(-2.0), None, Some(1.0)]),
                &DataType::Float16,
            )
            .unwrap(),
            DataType::Float32,
            ["0.5", "-2.0", "NULL", "1.0"],
        ),
        (
            "large_string",
            Arc::new(LargeStringArray::from(text.to_vec())),
            DataType::Utf8,
            texts,
        ),
        (
            "string_view",
            Arc::new(StringViewArray::from(text.to_vec())),
            DataType::Utf8,
            texts,
        ),
        (
            "dictionary",
            Arc::new(DictionaryArray::<Int32Type>::from_iter(text)),
            DataType::Utf8,
            texts,
        ),
        (
            "large_binary",
            Arc::new(LargeBinaryArray::from(bytes.clone())),
            DataType::Binary,
            hex,
        ),
        (
            "binary_view",
            Arc::new(BinaryViewArray::from(bytes.clone())),
            DataType::Binary,
            hex,
        ),
        (
            "fixed_size_binary",
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes.into_iter(), 2).unwrap(),
            ),
            DataType::Binary,
            hex,
        ),
        (
            "decimal32",
            Arc::new(
                Decimal32Array::from(vec![Some(125), Some(-100), None, Some(999)])
                    .with_precision_and_scale(5, 2)
                    .unwrap(),
            ),
            DataType::Decimal128(5, 2),
            decimals,
        ),
        (
            "decimal64",
            Arc::new(
                Decimal64Array::from(vec![Some(125), Some(-100), None, Some(999)])
                    .with_precision_and_scale(12, 2)
                    .unwrap(),
            ),
            DataType::Decimal128(12, 2),
            decimals,
        ),
        (
            "decimal256",
            Arc::new(
                Decimal256Array::from(
                    [Some(125), Some(-100), None, Some(999)]
                        .map(|v| v.map(i256::from_i128))
                        .to_vec(),
                )
                .with_precision_and_scale(20, 2)
                .unwrap(),
            ),
            DataType::Decimal128(20, 2),
            decimals,
        ),
        (
            "date64",
            Arc::new(Date64Array::from(vec![
                Some(0),
                Some(-86_400_000),
                None,
                Some(86_400_000),
            ])),
            DataType::Date32,
            ["1970-01-01", "1969-12-31", "NULL", "1970-01-02"],
        ),
        (
            "large_list",
            Arc::new(LargeListArray::from_iter_primitive::<UInt32Type, _, _>([
                Some(vec![Some(1), Some(u32::MAX)]),
                Some(vec![]),
                None,
                Some(vec![None]),
            ])),
            list(DataType::Int64),
            ["[1, 4294967295]", "[]", "NULL", "[]"],
        ),
        (
            "fixed_size_list",
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                    [
                        Some(vec![Some(1.0), Some(2.0)]),
                        Some(vec![Some(3.0), None]),
                        None,
                        Some(vec![Some(5.0), Some(6.0)]),
                    ],
                    2,
                ),
            ),
            list(DataType::Float32),
            ["[1.0, 2.0]", "[3.0, ]", "NULL", "[5.0, 6.0]"],
        ),
    ]
}

#[tokio::test]
async fn every_type_is_read_as_its_sql_counterpart() {
    let dir = tempfile::tempdir().unwrap();
    let conn = Connection::open_in_memory().unwrap();
    for (name, array, expected_type, expected) in columns() {
        let path = dir.path().join(format!("{name}.parquet"));
        write(&path, array);
        let path = path.display().to_string();
        conn.register_parquet(name, &path).await.unwrap();
        for table in [format!("'{path}'"), name.to_string()] {
            // The projection keeps the file's order, then changes it.
            let sql = format!("SELECT k FROM {table} ORDER BY id");
            assert_eq!(rows(&conn, &sql).await.unwrap(), expected, "{sql}");
            let expected: Vec<String> = (0..4).map(|i| format!("{}|{i}", expected[i])).collect();
            let sql = format!("SELECT k, id FROM {table} ORDER BY id");
            assert_eq!(rows(&conn, &sql).await.unwrap(), expected, "{sql}");
            let sql = format!("SELECT count(*) FROM {table}");
            assert_eq!(rows(&conn, &sql).await.unwrap(), ["4"], "{sql}");
        }
        let schema = conn.table_schema(name).await.unwrap();
        assert_eq!(schema.field(1).data_type(), &expected_type, "{name}");
    }
}

/// The statistics of an unsigned column are unsigned, so a filter must not
/// compare them as signed: `3000000000` is stored as a negative `INT32`.
#[tokio::test]
async fn filters_joins_and_aggregates_work_on_the_read_types() {
    let dir = tempfile::tempdir().unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let mut wrong = Vec::new();
    for (name, array, _, _) in columns() {
        let (one, max) = match name {
            "uint8" => ("200", "255"),
            "uint16" => ("40000", "65535"),
            "uint32" => ("3000000000", "4294967295"),
            "uint64" => ("DECIMAL '9223372036854775808'", "18446744073709551615"),
            "large_string" | "string_view" | "dictionary" => ("'a'", "é"),
            _ => continue,
        };
        let path = dir.path().join(format!("{name}.parquet"));
        write(&path, array);
        let t = format!("'{}'", path.display());
        let (below, above): (&[&str], &[&str]) = match name.starts_with("uint") {
            true => (&["0"], &["3"]),
            false => (&[], &["0", "3"]),
        };
        for (sql, expected) in [
            (format!("SELECT id FROM {t} WHERE k = {one}"), &["1"][..]),
            (format!("SELECT id FROM {t} WHERE k IN ({one})"), &["1"]),
            (
                format!("SELECT id FROM {t} WHERE k < {one} ORDER BY id"),
                below,
            ),
            (
                format!("SELECT id FROM {t} WHERE k > {one} ORDER BY id"),
                above,
            ),
            (format!("SELECT max(k) FROM {t}"), &[max]),
            (format!("SELECT count(DISTINCT k) FROM {t}"), &["3"]),
            (
                format!("SELECT a.id FROM {t} a JOIN {t} b ON a.k = b.k ORDER BY 1"),
                &["0", "1", "3"],
            ),
            (
                format!("SELECT id FROM {t} WHERE k IN (SELECT k FROM {t} WHERE id = 1)"),
                &["1"],
            ),
        ] {
            let got = rows(&conn, &sql).await;
            if got.as_deref().ok()
                != Some(&expected.iter().map(|s| s.to_string()).collect::<Vec<_>>())
            {
                wrong.push(format!("{name}: {sql}\n   {got:?}, expected {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Files of one table may hold the same text in different layouts, and a
/// field of a struct is converted like a column.
#[tokio::test]
async fn layouts_mix_and_nested_fields_are_converted() {
    let dir = tempfile::tempdir().unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let files = dir.path().join("mix");
    std::fs::create_dir(&files).unwrap();
    let text = vec![Some("x"), None, Some("y"), Some("x")];
    write(
        &files.join("a.parquet"),
        Arc::new(StringArray::from(text.clone())),
    );
    write(
        &files.join("b.parquet"),
        Arc::new(LargeStringArray::from(text.clone())),
    );
    write(
        &files.join("c.parquet"),
        Arc::new(DictionaryArray::<Int32Type>::from_iter(text)),
    );
    for by_name in ["", ", union_by_name => true"] {
        let sql = format!(
            "SELECT k, count(*) FROM read_parquet('{}/*.parquet'{by_name}) \
             WHERE k = 'x' GROUP BY k",
            files.display()
        );
        assert_eq!(rows(&conn, &sql).await.unwrap(), ["x|6"], "{sql}");
    }

    let fields = StructArray::from(vec![
        (
            Arc::new(Field::new("n", DataType::UInt32, true)),
            Arc::new(UInt32Array::from(vec![1, u32::MAX, 3, 4])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("s", DataType::LargeUtf8, true)),
            Arc::new(LargeStringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ),
    ]);
    let path = dir.path().join("struct.parquet");
    write(&path, Arc::new(fields));
    let sql = format!("SELECT k FROM '{}' WHERE id = 1", path.display());
    assert_eq!(rows(&conn, &sql).await.unwrap(), ["{n: 4294967295, s: b}"]);
}

/// A table of a database on disk keeps the types it was created with, also
/// `LargeUtf8`, which an earlier version gave a table made from such a file.
#[tokio::test]
async fn a_database_table_keeps_its_large_text_columns() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db");
    let text: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("b"), Some("a"), None]));
    let batch = RecordBatch::try_from_iter_with_nullable([("k", text, true)]).unwrap();
    {
        let conn = Connection::open(&db).unwrap();
        conn.register_batches("m", vec![batch]).await.unwrap();
        conn.sql("CREATE TABLE t AS SELECT k FROM m").await.unwrap();
    }
    let conn = Connection::open(&db).unwrap();
    let result = conn.sql("SELECT k FROM t ORDER BY k").await.unwrap();
    for batch in result.batches() {
        assert_eq!(batch.column(0).data_type(), &DataType::LargeUtf8);
    }
    conn.sql("INSERT INTO t VALUES ('c')").await.unwrap();
    assert_eq!(
        rows(&conn, "SELECT k FROM t ORDER BY k").await.unwrap(),
        ["a", "b", "c", "NULL"]
    );
}

/// A column of a type without a counterpart fails only a query that reads it.
#[tokio::test]
async fn a_type_without_a_counterpart_fails_only_a_query_that_reads_it() {
    let dir = tempfile::tempdir().unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let wide = Decimal256Array::from(vec![Some(i256::from_i128(5)); 4])
        .with_precision_and_scale(50, 0)
        .unwrap();
    let nested = StructArray::from(vec![(
        Arc::new(Field::new("t", DataType::Duration(TimeUnit::Second), true)),
        Arc::new(DurationSecondArray::from(vec![1, 2, 3, 4])) as ArrayRef,
    )]);
    let columns: Vec<(&str, ArrayRef, &str)> = vec![
        (
            "duration",
            Arc::new(DurationSecondArray::from(vec![1, 2, 3, 4])),
            "Duration",
        ),
        (
            "time64",
            Arc::new(Time64MicrosecondArray::from(vec![1, 2, 3, 4])),
            "Time64",
        ),
        ("decimal256", Arc::new(wide), "Decimal256"),
        ("struct", Arc::new(nested), "Duration"),
    ];
    for (name, array, type_name) in columns {
        let path = dir.path().join(format!("{name}.parquet"));
        // `k` comes first, where a scan that needs no column could pick it.
        let ids: ArrayRef = Arc::new(Int32Array::from(vec![0, 1, 2, 3]));
        write_batch(
            &path,
            RecordBatch::try_from_iter_with_nullable([("k", array, true), ("id", ids, true)])
                .unwrap(),
        );
        let path = path.display().to_string();
        conn.register_parquet(name, &path).await.unwrap();
        for t in [
            format!("'{path}'"),
            format!("read_parquet('{path}', union_by_name => true)"),
            format!("\"{name}\""),
        ] {
            for (sql, expected) in [
                (format!("SELECT count(*) FROM {t}"), "4"),
                (format!("SELECT count(*) FROM {t} WHERE id > 1"), "2"),
                (format!("SELECT id FROM {t} WHERE id = 2"), "2"),
                (
                    format!("SELECT max(a.id) FROM {t} a JOIN {t} b ON a.id = b.id"),
                    "3",
                ),
            ] {
                assert_eq!(rows(&conn, &sql).await.unwrap(), [expected], "{sql}");
            }
            for sql in [
                format!("SELECT * FROM {t}"),
                format!("SELECT k FROM {t}"),
                format!("SELECT count(k) FROM {t}"),
                format!("SELECT id FROM {t} WHERE k IS NULL"),
                format!("SELECT id FROM {t} WHERE k = 'a'"),
                format!("SELECT count(*) FROM {t} WHERE k = 'a'"),
                format!("SELECT a.id FROM {t} a JOIN {t} b ON a.k = b.k"),
            ] {
                let error = rows(&conn, &sql).await.expect_err(&sql);
                assert!(
                    error.contains("column 'k' of") && error.contains(type_name),
                    "{sql}: {error}"
                );
            }
        }
    }
}
