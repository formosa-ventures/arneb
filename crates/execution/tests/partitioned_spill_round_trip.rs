//! What a partitioned spill writer writes is what each partition reads back,
//! whatever order the partitions were written in (#317: the partitions share
//! one encoder, so one partition's state must never reach another's file).

use std::sync::Arc;

use arneb_execution::spill::{PartitionedSpillFile, PartitionedSpillWriter};
use arrow::array::{ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};

fn plain_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]))
}

/// `rows` rows that no other `(partition, round)` produces.
fn plain_batch(partition: usize, round: usize, rows: usize) -> RecordBatch {
    let base = (partition * 1_000_000 + round * 10_000) as i64;
    let keys: Vec<Option<i64>> = (0..rows as i64)
        .map(|i| if i % 7 == 3 { None } else { Some(base + i) })
        .collect();
    let strings: Vec<Option<String>> = (0..rows)
        .map(|i| {
            if i % 5 == 4 {
                None
            } else {
                Some(format!("p{partition}-r{round}-{i}"))
            }
        })
        .collect();
    RecordBatch::try_new(
        plain_schema(),
        vec![
            Arc::new(Int64Array::from(keys)) as ArrayRef,
            Arc::new(StringArray::from(strings)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn read(files: &PartitionedSpillFile, partition: usize) -> Vec<RecordBatch> {
    files
        .partition(partition)
        .unwrap_or_else(|| panic!("partition {partition} was written"))
        .open_reader()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[test]
fn partitions_written_in_turn_each_read_back_their_own_batches_in_order() {
    const PARTITIONS: usize = 8;
    let mut writer = PartitionedSpillWriter::new(plain_schema(), PARTITIONS, "round_trip");
    let mut expected: Vec<Vec<RecordBatch>> = vec![Vec::new(); PARTITIONS];
    for round in 0..4 {
        // Forwards on even rounds, backwards on odd ones.
        let order: Vec<usize> = if round % 2 == 0 {
            (0..PARTITIONS).collect()
        } else {
            (0..PARTITIONS).rev().collect()
        };
        for p in order {
            // Sizes on both sides of the encoder's block size.
            let rows = [1, 300, 40_000, 7][(p + round) % 4];
            let batch = plain_batch(p, round, rows);
            writer.write_partition(p, &batch).unwrap();
            expected[p].push(batch);
        }
    }
    let files = writer.finish().unwrap();
    for (p, want) in expected.iter().enumerate() {
        assert_eq!(&read(&files, p), want, "partition {p}");
    }
}

#[test]
fn a_partition_never_written_has_no_file_and_its_neighbours_are_intact() {
    let mut writer = PartitionedSpillWriter::new(plain_schema(), 4, "round_trip_gap");
    let first = plain_batch(0, 0, 50);
    let third = plain_batch(2, 0, 50);
    writer.write_partition(0, &first).unwrap();
    writer.write_partition(2, &third).unwrap();
    // An empty batch opens nothing.
    writer.write_partition(1, &plain_batch(1, 0, 0)).unwrap();
    let files = writer.finish().unwrap();
    assert!(!files.has_partition(1));
    assert!(!files.has_partition(3));
    assert_eq!(read(&files, 0), vec![first]);
    assert_eq!(read(&files, 2), vec![third]);
}

fn dictionary_batch(schema: &SchemaRef, words: &[&str], picks: &[i32]) -> RecordBatch {
    let values = Arc::new(StringArray::from(words.to_vec()));
    let keys = Int32Array::from(picks.to_vec());
    let column = DictionaryArray::<Int32Type>::try_new(keys, values).unwrap();
    RecordBatch::try_new(schema.clone(), vec![Arc::new(column) as ArrayRef]).unwrap()
}

/// Rendered values of the single column, dictionary or not.
fn strings(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        let column = arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        out.extend(column.iter().map(|v| v.unwrap_or("NULL").to_string()));
    }
    out
}

/// Each partition's file carries its own dictionaries: a dictionary first
/// seen in one partition is still written to the next partition that uses
/// it, and a partition whose dictionary changes reads back the new values.
#[test]
fn dictionary_columns_read_back_per_partition() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
        "d",
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        true,
    )]));
    let mut writer = PartitionedSpillWriter::new(schema.clone(), 2, "round_trip_dict");
    let shared = dictionary_batch(&schema, &["red", "green"], &[0, 1, 1]);
    // The same dictionary goes to both partitions, one after the other.
    writer.write_partition(0, &shared).unwrap();
    writer.write_partition(1, &shared).unwrap();
    // Then partition 0 alone gets a different one.
    let other = dictionary_batch(&schema, &["blue", "red", "black"], &[2, 0, 1]);
    writer.write_partition(0, &other).unwrap();
    let files = writer.finish().unwrap();
    assert_eq!(
        strings(&read(&files, 0)),
        ["red", "green", "green", "black", "blue", "red"]
    );
    assert_eq!(strings(&read(&files, 1)), ["red", "green", "green"]);
}
