## Decisions

### D1: `kafka-protocol` with a client of our own

A bounded read needs `Metadata`, `ListOffsets`, `Fetch` and the login. No
consumer group, so none of the parts of a Kafka client that are hard to get
right. Considered:

- `rdkafka` has everything, but links librdkafka (C) and OpenSSL, where every
  other connection of Arneb uses rustls.
- `rskafka` 0.6 asks for committed messages but ignores the list of aborted
  transactions in the answer, so it returns their messages. Its last release was
  in March 2025.
- `krafka` needs Rust 1.95; `rust-version` is 1.89.

`kafka-protocol` generates the encodings from Kafka's own schemas. Its decoder
does not show the last offset and the largest timestamp of a record batch, so
`records.rs` reads those from the header.

### D2: Offsets are fixed at planning

The coordinator asks for the last stable offset and the first offset of every
partition and stores the ranges in the `TableScan` properties, like the splits of
the database connectors. Every node then reads the same messages. The ranges
are cut into scan partitions of nearly equal size, which may cross Kafka
partitions: a topic with 200 small partitions does not become 200 streams.

### D3: Missing messages are an error, gaps are not

`OFFSET_OUT_OF_RANGE` means that retention removed planned messages: the query
fails. The plan carries the topic ID (Kafka 2.8), so a topic created again under
the same name fails too. A partition without a leader is an error, not an empty
partition.

A range can end in a gap that compaction left, and then the broker answers with
nothing. After three such answers the range is done, provided that the answer's
last stable offset is at or past the end of the range. A new leader can be
behind for a while and answers in the same way; it is asked again like a
partition without a leader, and then the query fails. The lookup of a time
waits for the same, because such a leader finds no message at that time.

The range is also not done when the broker says it is
over its quota (then Arneb waits as asked) or the offset is in remote storage,
where an empty answer can mean that reading takes long.

### D4: Which filters narrow the read

Partition and offset are exact. For `_timestamp >= t`, `ListOffsets` gives the
first message not older than `t`; all before it are older, whoever set the times.
An upper bound has no such answer: with `CreateTime`, the default, a late message
can be older than one before it.

Every filter still runs above the scan.

### D5: Text columns

`_key` and `_message` are VARCHAR, as in Trino. Bytes that are not UTF-8 give
NULL and set the `_corrupt` column. ClickHouse's connector fails the query
instead, but there a view can convert the column; a message in a topic cannot be
changed, and one bad message would make the topic unreadable.

### D6: A connection for a request, not for a scan

A connection is taken from the pool for one request and returned. Scans that
wait for each other, such as the two sides of a join, cannot hold all
connections between them.
