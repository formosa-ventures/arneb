//! Kafka's record batches, and the columns a message is read as.

use std::collections::HashSet;
use std::sync::Arc;

use arneb_common::types::{ColumnInfo, DataType, TimeUnit};
use arrow::array::{
    ArrayRef, BooleanBuilder, Int64Builder, RecordBatch, RecordBatchOptions, StringBuilder,
    TimestampMillisecondBuilder,
};
use arrow::datatypes::SchemaRef;
use bytes::{Buf, Bytes};
use kafka_protocol::messages::fetch_response::AbortedTransaction;
use kafka_protocol::records::{Record, RecordBatchDecoder};

pub(crate) const PARTITION_COLUMN: usize = 0;
pub(crate) const OFFSET_COLUMN: usize = 1;
pub(crate) const TIMESTAMP_COLUMN: usize = 2;

/// The columns of every topic, named as in Trino.
pub(crate) fn columns() -> Vec<ColumnInfo> {
    let timestamp = DataType::Timestamp {
        unit: TimeUnit::Millisecond,
        timezone: None,
    };
    [
        ("_partition_id", DataType::Int64, false),
        ("_partition_offset", DataType::Int64, false),
        ("_timestamp", timestamp, true),
        ("_key", DataType::Utf8, true),
        ("_key_corrupt", DataType::Boolean, false),
        ("_key_length", DataType::Int64, true),
        ("_message", DataType::Utf8, true),
        ("_message_corrupt", DataType::Boolean, false),
        ("_message_length", DataType::Int64, true),
    ]
    .into_iter()
    .map(|(name, data_type, nullable)| ColumnInfo {
        name: name.into(),
        data_type,
        nullable,
    })
    .collect()
}

/// Bytes of a batch header before the records.
const HEADER_LEN: usize = 61;

/// The fields of a record batch's header that the decoder does not give.
struct Header {
    last_offset: i64,
    max_timestamp: i64,
    producer_id: i64,
    log_append_time: bool,
    transactional: bool,
    control: bool,
}

/// The record batches of one fetch response, without the messages of aborted
/// transactions and without control records.
pub(crate) struct Batches {
    bytes: Bytes,
    /// Aborted transactions not reached yet, the next one last.
    aborted: Vec<AbortedTransaction>,
    /// Producers whose transaction at this point of the log was aborted.
    aborting: HashSet<i64>,
}

/// The messages of one record batch.
pub(crate) struct Batch {
    pub(crate) records: Vec<Record>,
    /// The offset after the batch. The batch may hold no message at all: a
    /// compacted one keeps its place.
    pub(crate) next_offset: i64,
}

impl Batches {
    pub(crate) fn new(bytes: Bytes, mut aborted: Vec<AbortedTransaction>) -> Self {
        aborted.sort_by_key(|t| std::cmp::Reverse(t.first_offset));
        Self {
            bytes,
            aborted,
            aborting: HashSet::new(),
        }
    }

    /// The next whole batch. A response may end in the middle of one, which
    /// the next fetch then returns.
    pub(crate) fn next(&mut self) -> Result<Option<Batch>, String> {
        let Some(magic) = self.bytes.get(16) else {
            return Ok(None);
        };
        if *magic != 2 {
            return Err(format!(
                "the topic has messages in format version {magic}, from before Kafka 0.11, \
                 which Arneb does not read"
            ));
        }
        let mut length = self.bytes.slice(8..12);
        let length = usize::try_from(length.get_i32())
            .ok()
            .filter(|l| l + 12 >= HEADER_LEN)
            .ok_or("invalid record batch length")?
            + 12;
        if self.bytes.len() < length {
            return Ok(None);
        }
        let mut batch = self.bytes.split_to(length);
        let header = Header::read(&batch);
        let mut records = RecordBatchDecoder::decode(&mut batch)
            .map_err(|e| format!("cannot decode a record batch: {e:#}"))?
            .records;

        while let Some(t) = self
            .aborted
            .pop_if(|t| t.first_offset <= header.last_offset)
        {
            self.aborting.insert(t.producer_id.0);
        }
        if header.control {
            // The marker that ends a transaction: version, then 0 for abort.
            let aborts = |r: &Record| r.key.as_ref().is_some_and(|k| k.get(2..4) == Some(&[0, 0]));
            if records.iter().any(aborts) {
                self.aborting.remove(&header.producer_id);
            }
            records.clear();
        } else if header.transactional && self.aborting.contains(&header.producer_id) {
            records.clear();
        }
        if header.log_append_time {
            for record in &mut records {
                record.timestamp = header.max_timestamp;
            }
        }
        Ok(Some(Batch {
            records,
            next_offset: header.last_offset.saturating_add(1),
        }))
    }
}

impl Header {
    /// `batch` holds at least [`HEADER_LEN`] bytes.
    fn read(batch: &Bytes) -> Self {
        let mut h = batch.slice(..HEADER_LEN);
        let base_offset = h.get_i64();
        h.advance(4 + 4 + 1 + 4);
        let attributes = h.get_i16();
        let last_offset_delta = h.get_i32();
        h.advance(8);
        let max_timestamp = h.get_i64();
        let producer_id = h.get_i64();
        Self {
            last_offset: base_offset.saturating_add(last_offset_delta.into()),
            max_timestamp,
            producer_id,
            log_append_time: attributes & (1 << 3) != 0,
            transactional: attributes & (1 << 4) != 0,
            control: attributes & (1 << 5) != 0,
        }
    }
}

/// Collects messages into Arrow batches with the projected columns.
pub(crate) struct BatchBuilder {
    schema: SchemaRef,
    columns: Vec<Column>,
    rows: usize,
    /// Bytes of text collected.
    text_bytes: usize,
}

enum Column {
    Partition(Int64Builder),
    Offset(Int64Builder),
    Timestamp(TimestampMillisecondBuilder),
    Text(Source, StringBuilder),
    Corrupt(Source, BooleanBuilder),
    Length(Source, Int64Builder),
}

#[derive(Clone, Copy)]
enum Source {
    Key,
    Message,
}

impl Source {
    fn of(self, record: &Record) -> Option<&Bytes> {
        match self {
            Self::Key => record.key.as_ref(),
            Self::Message => record.value.as_ref(),
        }
    }
}

impl BatchBuilder {
    /// `projection` holds indices into [`columns`], `schema` their fields.
    pub(crate) fn new(schema: SchemaRef, projection: &[usize]) -> Self {
        let columns = projection
            .iter()
            .map(|i| match i {
                0 => Column::Partition(Default::default()),
                1 => Column::Offset(Default::default()),
                2 => Column::Timestamp(Default::default()),
                3 => Column::Text(Source::Key, Default::default()),
                4 => Column::Corrupt(Source::Key, Default::default()),
                5 => Column::Length(Source::Key, Default::default()),
                6 => Column::Text(Source::Message, Default::default()),
                7 => Column::Corrupt(Source::Message, Default::default()),
                8 => Column::Length(Source::Message, Default::default()),
                _ => unreachable!("the projection was checked against the schema"),
            })
            .collect();
        Self {
            schema,
            columns,
            rows: 0,
            text_bytes: 0,
        }
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn text_bytes(&self) -> usize {
        self.text_bytes
    }

    pub(crate) fn push(&mut self, partition: i32, record: &Record) {
        for column in &mut self.columns {
            match column {
                Column::Partition(b) => b.append_value(partition.into()),
                Column::Offset(b) => b.append_value(record.offset),
                // -1: the producer gave none.
                Column::Timestamp(b) => {
                    b.append_option((record.timestamp >= 0).then_some(record.timestamp))
                }
                Column::Text(source, b) => {
                    let text = source
                        .of(record)
                        .and_then(|bytes| std::str::from_utf8(bytes).ok());
                    self.text_bytes += text.map_or(0, str::len);
                    b.append_option(text);
                }
                Column::Corrupt(source, b) => b.append_value(
                    source
                        .of(record)
                        .is_some_and(|bytes| std::str::from_utf8(bytes).is_err()),
                ),
                Column::Length(source, b) => {
                    b.append_option(source.of(record).map(|bytes| bytes.len() as i64))
                }
            }
        }
        self.rows += 1;
    }

    /// The messages collected since the last call.
    pub(crate) fn finish(&mut self) -> Result<RecordBatch, String> {
        let arrays: Vec<ArrayRef> = self
            .columns
            .iter_mut()
            .map(|column| -> ArrayRef {
                match column {
                    Column::Partition(b) | Column::Offset(b) | Column::Length(_, b) => {
                        Arc::new(b.finish())
                    }
                    Column::Timestamp(b) => Arc::new(b.finish()),
                    Column::Text(_, b) => Arc::new(b.finish()),
                    Column::Corrupt(_, b) => Arc::new(b.finish()),
                }
            })
            .collect();
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        self.rows = 0;
        self.text_bytes = 0;
        RecordBatch::try_new_with_options(self.schema.clone(), arrays, &options)
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use arneb_execution::column_info_to_arrow_schema;
    use arrow::array::AsArray;
    use arrow::datatypes::{Int64Type, TimestampMillisecondType};
    use bytes::BytesMut;
    use kafka_protocol::records::{
        Compression, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };

    use super::*;

    fn record(offset: i64, producer: i64, value: &'static str) -> Record {
        Record {
            transactional: producer >= 0,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: producer,
            producer_epoch: 0,
            timestamp_type: TimestampType::Creation,
            offset,
            sequence: offset as i32,
            timestamp: 1_000 + offset,
            key: None,
            value: Some(Bytes::from_static(value.as_bytes())),
            headers: Default::default(),
        }
    }

    fn marker(offset: i64, producer: i64, commit: bool) -> Record {
        Record {
            control: true,
            key: Some(Bytes::from(vec![0, 0, 0, commit.into()])),
            value: None,
            ..record(offset, producer, "")
        }
    }

    fn encode(records: &[Record], compression: Compression) -> BytesMut {
        let mut out = BytesMut::new();
        let options = RecordEncodeOptions {
            version: 2,
            compression,
        };
        RecordBatchEncoder::encode(&mut out, records, &options).unwrap();
        out
    }

    fn aborted(producer: i64, first_offset: i64) -> AbortedTransaction {
        AbortedTransaction::default()
            .with_producer_id(producer.into())
            .with_first_offset(first_offset)
    }

    /// The offsets read from `log`, and the offset after it.
    fn read(log: BytesMut, aborted: Vec<AbortedTransaction>) -> (Vec<i64>, i64) {
        let mut batches = Batches::new(log.freeze(), aborted);
        let (mut offsets, mut next) = (Vec::new(), 0);
        while let Some(batch) = batches.next().unwrap() {
            offsets.extend(batch.records.iter().map(|r| r.offset));
            next = batch.next_offset;
        }
        (offsets, next)
    }

    #[test]
    fn aborted_transactions_and_markers_are_left_out() {
        // Producer 1 aborts 0 and 3, then commits 6; producer 2 commits 1
        // and 4 in between; 7 belongs to no transaction.
        let mut log = BytesMut::new();
        for r in [
            record(0, 1, "a"),
            record(1, 2, "b"),
            record(3, 1, "c"),
            record(4, 2, "d"),
            marker(5, 1, false),
            record(6, 1, "e"),
            record(7, -1, "f"),
            marker(8, 2, true),
            marker(9, 1, true),
        ] {
            log.extend_from_slice(&encode(&[r], Compression::None));
        }
        assert_eq!(
            read(log.clone(), vec![aborted(1, 0)]),
            (vec![1, 4, 6, 7], 10)
        );
        assert_eq!(read(log, vec![]).0, [0, 1, 3, 4, 6, 7]);
    }

    #[test]
    fn a_partial_last_batch_is_left_for_the_next_fetch() {
        let mut log = encode(&[record(0, -1, "a"), record(1, -1, "b")], Compression::Zstd);
        let second = encode(&[record(2, -1, "c")], Compression::None);
        for cut in [0, 5, 16, 30, second.len() - 1] {
            let mut log = log.clone();
            log.extend_from_slice(&second[..cut]);
            assert_eq!(read(log, vec![]), (vec![0, 1], 2), "cut at {cut}");
        }
        log.extend_from_slice(&second);
        assert_eq!(read(log, vec![]), (vec![0, 1, 2], 3));
    }

    #[test]
    fn damaged_batches_are_errors() {
        let good = encode(&[record(0, -1, "abc")], Compression::None);
        let error = |change: &dyn Fn(&mut BytesMut)| {
            let mut log = good.clone();
            change(&mut log);
            Batches::new(log.freeze(), vec![])
                .next()
                .err()
                .expect("an error")
        };
        assert!(error(&|b| b[16] = 1).contains("format version 1"));
        assert!(error(&|b| b[8] = 0xff).contains("length"));
        let last = good.len() - 1;
        assert!(error(&|b| b[last - 1] ^= 1).contains("redundancy"));
    }

    #[test]
    fn log_append_time_is_the_batch_time() {
        let mut log = encode(&[record(0, -1, "a"), record(1, -1, "b")], Compression::None);
        // Sets the attribute, which the encoder cannot, and the checksum.
        log[22] |= 1 << 3;
        let crc = crc32c(&log[21..]);
        log[17..21].copy_from_slice(&crc.to_be_bytes());
        let batch = Batches::new(log.freeze(), vec![]).next().unwrap().unwrap();
        let times: Vec<_> = batch.records.iter().map(|r| r.timestamp).collect();
        assert_eq!(times, [1_001, 1_001]);
    }

    fn crc32c(data: &[u8]) -> u32 {
        !data.iter().fold(!0u32, |mut crc, byte| {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0x82f6_3b78 & (crc & 1).wrapping_neg());
            }
            crc
        })
    }

    #[test]
    fn messages_become_columns() {
        let all = columns();
        let schema = column_info_to_arrow_schema(&all);
        let mut b = BatchBuilder::new(schema, &(0..all.len()).collect::<Vec<_>>());
        b.push(3, &record(7, -1, "naïve"));
        let mut binary = record(8, -1, "");
        binary.key = Some(Bytes::from_static(b"k"));
        binary.value = Some(Bytes::from_static(&[0xff, 0xfe]));
        binary.timestamp = -1;
        b.push(3, &binary);
        let mut tombstone = record(9, -1, "");
        tombstone.value = None;
        b.push(3, &tombstone);
        assert_eq!((b.rows(), b.text_bytes()), (3, 7));
        let batch = b.finish().unwrap();
        assert_eq!(b.rows(), 0);
        let int = |c: usize| batch.column(c).as_primitive::<Int64Type>().clone();
        let text = |c: usize| {
            batch
                .column(c)
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>()
        };
        let flag = |c: usize| {
            let flags = batch.column(c).as_boolean();
            flags.iter().map(|f| f.unwrap()).collect::<Vec<_>>()
        };
        assert_eq!(int(0).values(), &[3, 3, 3]);
        assert_eq!(int(1).values(), &[7, 8, 9]);
        let times = batch.column(2).as_primitive::<TimestampMillisecondType>();
        assert_eq!(
            times.iter().collect::<Vec<_>>(),
            [Some(1_007), None, Some(1_009)]
        );
        assert_eq!(text(3), [None, Some("k"), None]);
        assert_eq!(flag(4), [false; 3]);
        assert_eq!(int(5).iter().collect::<Vec<_>>(), [None, Some(1), None]);
        assert_eq!(text(6), [Some("naïve"), None, None]);
        assert_eq!(flag(7), [false, true, false]);
        assert_eq!(int(8).iter().collect::<Vec<_>>(), [Some(6), Some(2), None]);
    }

    #[test]
    fn no_columns_still_count_rows() {
        let mut b = BatchBuilder::new(column_info_to_arrow_schema(&[]), &[]);
        b.push(0, &record(0, -1, "a"));
        b.push(0, &record(1, -1, "b"));
        assert_eq!(b.finish().unwrap().num_rows(), 2);
    }
}
