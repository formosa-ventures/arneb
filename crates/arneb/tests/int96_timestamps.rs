//! Timestamps stored as INT96, the way Hive, Spark and Trino write them to
//! Parquet. An INT96 holds a day number and the nanoseconds of that day, so it
//! reaches from year 1 to year 9999 and beyond, far more than 64 bits of
//! nanoseconds do (1677 to 2262). Such a file says nothing about the unit; it
//! is written here without the Arrow schema that Arrow's own writer adds.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arneb::Connection;
use arrow::array::{Array, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::data_type::{Int32Type, Int96, Int96Type};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

/// `(id, ts as text, nanoseconds that the text leaves out)`.
type Row = (i32, Option<&'static str>, i64);

/// One value on each side of what 64-bit nanoseconds can hold, and one in the
/// middle. In 0.3.5 the outer ones came back as other dates.
const ROWS: [Row; 8] = [
    (0, Some("0001-01-01T00:00:00"), 0),
    (1, Some("1582-10-14T23:59:59.999"), 0),
    (2, Some("1677-09-21T00:12:43.145224"), 0),
    (3, Some("1969-12-31T23:59:59.999999"), 0),
    (4, Some("2020-01-03T06:00:00"), 0),
    (5, Some("2262-04-11T23:47:16.854776"), 0),
    (6, Some("9999-12-31T23:59:59.999999"), 0),
    (7, None, 0),
];

const DAY: i64 = 86_400_000_000;

fn micros(text: &str) -> i64 {
    let to = DataType::Timestamp(TimeUnit::Microsecond, None);
    let value = arrow::compute::cast(&StringArray::from(vec![text]), &to).unwrap();
    value
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap()
        .value(0)
}

fn int96(micros: i64, nanos: i64) -> Int96 {
    let nanos_of_day = micros.rem_euclid(DAY) * 1_000 + nanos;
    let julian_day = micros.div_euclid(DAY) + 2_440_588;
    let mut value = Int96::new();
    value.set_data(
        nanos_of_day as u32,
        (nanos_of_day >> 32) as u32,
        julian_day as u32,
    );
    value
}

/// `(id INT32, ts INT96)`, `per_group` rows a row group.
fn write_int96(path: &Path, rows: &[Row], per_group: usize) {
    let schema =
        parse_message_type("message spark_schema { OPTIONAL INT32 id; OPTIONAL INT96 ts; }")
            .unwrap();
    let mut file = SerializedFileWriter::new(
        File::create(path).unwrap(),
        Arc::new(schema),
        Arc::new(WriterProperties::builder().build()),
    )
    .unwrap();
    for group in rows.chunks(per_group) {
        let mut writer = file.next_row_group().unwrap();

        let ids: Vec<i32> = group.iter().map(|r| r.0).collect();
        let mut column = writer.next_column().unwrap().unwrap();
        column
            .typed::<Int32Type>()
            .write_batch(&ids, Some(&vec![1; ids.len()]), None)
            .unwrap();
        column.close().unwrap();

        let present: Vec<i16> = group.iter().map(|r| r.1.is_some() as i16).collect();
        let values: Vec<Int96> = group
            .iter()
            .filter_map(|r| r.1.map(|text| int96(micros(text), r.2)))
            .collect();
        let mut column = writer.next_column().unwrap().unwrap();
        column
            .typed::<Int96Type>()
            .write_batch(&values, Some(&present), None)
            .unwrap();
        column.close().unwrap();
        writer.close().unwrap();
    }
    file.close().unwrap();
}

/// The same table with 64-bit microseconds, written by Arrow.
fn write_int64(path: &Path, rows: &[Row]) {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ])),
        vec![
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(TimestampMicrosecondArray::from_iter(
                rows.iter().map(|r| r.1.map(micros)),
            )),
        ],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// Every row, cells as text, `NULL` for nulls.
async fn rows(conn: &Connection, sql: &str) -> Vec<String> {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for batch in result.batches() {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| match c.is_null(row) {
                    true => "NULL".to_string(),
                    false => arrow::util::display::array_value_to_string(c, row).unwrap(),
                })
                .collect();
            out.push(cells.join("|"));
        }
    }
    out
}

fn expected(rows: &[Row]) -> Vec<String> {
    rows.iter()
        .map(|(id, ts, _)| format!("{id}|{}", ts.unwrap_or("NULL")))
        .collect()
}

#[tokio::test]
async fn every_date_reads_as_it_was_written() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    write_int96(&path, &ROWS, ROWS.len());
    let path = path.to_str().unwrap();

    let conn = Connection::open_in_memory().unwrap();
    conn.register_parquet("t", path).await.unwrap();
    for from in [
        "t".to_string(),
        format!("'{path}'"),
        format!("read_parquet('{path}')"),
        format!("read_parquet('{}/*.parquet')", dir.path().display()),
    ] {
        let sql = format!("SELECT id, ts FROM {from} ORDER BY id");
        assert_eq!(rows(&conn, &sql).await, expected(&ROWS), "{sql}");
        let result = conn.sql(&sql).await.unwrap();
        assert_eq!(
            result.schema().field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            "{sql}"
        );
    }
}

/// One row a row group, so that a condition can skip whole row groups.
#[tokio::test]
async fn conditions_see_the_dates_that_were_written() {
    let dir = tempfile::tempdir().unwrap();
    for (name, per_group) in [("one_group", ROWS.len()), ("many_groups", 1)] {
        let path = dir.path().join(format!("{name}.parquet"));
        write_int96(&path, &ROWS, per_group);
        let conn = Connection::open_in_memory().unwrap();
        conn.register_parquet("t", path.to_str().unwrap())
            .await
            .unwrap();
        for (condition, ids) in [
            ("ts > TIMESTAMP '9000-01-01 00:00:00'", vec!["6"]),
            ("ts >= TIMESTAMP '9999-12-31 23:59:59.999999'", vec!["6"]),
            ("ts < TIMESTAMP '1600-01-01 00:00:00'", vec!["0", "1"]),
            ("ts = TIMESTAMP '0001-01-01 00:00:00'", vec!["0"]),
            ("ts = TIMESTAMP '2020-01-03 06:00:00'", vec!["4"]),
            (
                "ts <> TIMESTAMP '2020-01-03 06:00:00'",
                vec!["0", "1", "2", "3", "5", "6"],
            ),
            (
                "ts BETWEEN TIMESTAMP '1677-01-01 00:00:00' AND TIMESTAMP '1970-01-01 00:00:00'",
                vec!["2", "3"],
            ),
            (
                "ts IN (TIMESTAMP '1582-10-14 23:59:59.999', TIMESTAMP '9999-12-31 23:59:59.999999')",
                vec!["1", "6"],
            ),
            ("ts >= DATE '2100-01-01'", vec!["5", "6"]),
            ("year(ts) = 9999", vec!["6"]),
            ("ts IS NULL", vec!["7"]),
        ] {
            let sql = format!("SELECT id FROM t WHERE {condition} ORDER BY id");
            assert_eq!(rows(&conn, &sql).await, ids, "{name}: {condition}");
        }
    }
}

#[tokio::test]
async fn aggregates_joins_and_order_use_the_dates_that_were_written() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    write_int96(&path, &ROWS, 3);
    let conn = Connection::open_in_memory().unwrap();
    conn.register_parquet("t", path.to_str().unwrap())
        .await
        .unwrap();
    for (sql, expected) in [
        (
            "SELECT min(ts), max(ts), count(ts) FROM t",
            vec!["0001-01-01T00:00:00|9999-12-31T23:59:59.999999|7"],
        ),
        (
            "SELECT id FROM t ORDER BY ts DESC NULLS LAST",
            vec!["6", "5", "4", "3", "2", "1", "0", "7"],
        ),
        (
            "SELECT t.id FROM t JOIN (VALUES (TIMESTAMP '9999-12-31 23:59:59.999999'), \
             (TIMESTAMP '1816-03-30 05:56:08.066277')) AS v(ts) ON t.ts = v.ts",
            vec!["6"],
        ),
        (
            "SELECT count(*) FROM (SELECT ts FROM t GROUP BY ts) AS g",
            vec!["8"],
        ),
    ] {
        assert_eq!(rows(&conn, sql).await, expected, "{sql}");
    }
}

/// `TIMESTAMP` has microseconds: the digits below are cut off, towards the
/// past also before 1970, and do not take part in a comparison.
#[tokio::test]
async fn nanoseconds_are_cut_to_microseconds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    write_int96(
        &path,
        &[
            (0, Some("2020-01-03T06:00:00.123456"), 789),
            (1, Some("1969-12-31T23:59:59.999999"), 999),
            (2, Some("9999-12-31T23:59:59.999999"), 999),
        ],
        1,
    );
    let conn = Connection::open_in_memory().unwrap();
    conn.register_parquet("t", path.to_str().unwrap())
        .await
        .unwrap();
    assert_eq!(
        rows(&conn, "SELECT id, ts FROM t ORDER BY id").await,
        [
            "0|2020-01-03T06:00:00.123456",
            "1|1969-12-31T23:59:59.999999",
            "2|9999-12-31T23:59:59.999999",
        ]
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT id FROM t WHERE ts = TIMESTAMP '2020-01-03 06:00:00.123456' \
             OR ts = TIMESTAMP '1969-12-31 23:59:59.999999' ORDER BY id"
        )
        .await,
        ["0", "1"]
    );
}

/// A directory in which one tool wrote INT96 and another 64-bit microseconds
/// is one table, whichever file comes first.
#[tokio::test]
async fn files_of_both_kinds_are_one_table() {
    let (old, new) = ROWS.split_at(4);
    for int96_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let [first, second] = ["a.parquet", "b.parquet"].map(|f| dir.path().join(f));
        let (int96_file, int64_file) = match int96_first {
            true => (first, second),
            false => (second, first),
        };
        write_int96(&int96_file, old, 2);
        write_int64(&int64_file, new);
        let conn = Connection::open_in_memory().unwrap();
        let from = format!("read_parquet('{}/*.parquet')", dir.path().display());
        assert_eq!(
            rows(&conn, &format!("SELECT id, ts FROM {from} ORDER BY id")).await,
            expected(&ROWS),
            "int96_first={int96_first}"
        );
        assert_eq!(
            rows(
                &conn,
                &format!(
                    "SELECT id FROM {from} WHERE ts < TIMESTAMP '1600-01-01 00:00:00' \
                     OR ts > TIMESTAMP '9000-01-01 00:00:00' ORDER BY id"
                )
            )
            .await,
            ["0", "1", "6"],
            "int96_first={int96_first}"
        );
    }
}

/// INT96 values inside a list.
#[tokio::test]
async fn timestamps_in_a_list_read_as_they_were_written() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let schema = parse_message_type(
        "message spark_schema { OPTIONAL INT32 id; \
         OPTIONAL GROUP l (LIST) { REPEATED GROUP list { OPTIONAL INT96 element; } } }",
    )
    .unwrap();
    let mut file = SerializedFileWriter::new(
        File::create(&path).unwrap(),
        Arc::new(schema),
        Arc::new(WriterProperties::builder().build()),
    )
    .unwrap();
    let mut group = file.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int32Type>()
        .write_batch(&[1], Some(&[1]), None)
        .unwrap();
    column.close().unwrap();
    // One list: 9999-12-31, NULL, 0001-01-01.
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<Int96Type>()
        .write_batch(
            &[
                int96(micros("9999-12-31T00:00:00"), 0),
                int96(micros("0001-01-01T00:00:00"), 0),
            ],
            Some(&[3, 2, 3]),
            Some(&[0, 1, 1]),
        )
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    file.close().unwrap();

    let conn = Connection::open_in_memory().unwrap();
    conn.register_parquet("t", path.to_str().unwrap())
        .await
        .unwrap();
    assert_eq!(
        rows(&conn, "SELECT l FROM t").await,
        ["[9999-12-31T00:00:00, , 0001-01-01T00:00:00]"]
    );
}
