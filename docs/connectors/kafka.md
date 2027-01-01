# Kafka

Arneb mounts a Kafka cluster as a **read-only** catalog. Each topic is a table
and each message a row, so one SQL statement can look at events that have not
reached the lake yet and join them with lake or database tables:

```sql
SELECT c.c_mktsegment, count(*) AS clicks
FROM events."default"."web.clicks" e
JOIN datalake.tpch.customer c
  ON CAST(json_extract_scalar(e._message, '$.customer_id') AS BIGINT) = c.c_custkey
WHERE e._timestamp >= TIMESTAMP '2026-12-01 08:00:00'
GROUP BY c.c_mktsegment;
```

A query reads the messages that are in the topic when it is planned, and then
ends. It is not a streaming query. Arneb joins no consumer group and commits no
offsets, so it does not affect the topic's consumers.

Tested with Apache Kafka 3.9 and 4.4. Arneb needs Kafka 1.0 or later.

## Configuration

```toml
[[catalogs]]
name = "events"
type = "kafka"
connection_url = "kafka://kafka-1.internal:9093,kafka-2.internal:9093"
user = "arneb"
password = "..."                    # or ARNEB_CATALOG_EVENTS_PASSWORD
sasl_mechanism = "SCRAM-SHA-512"
ssl_mode = "verify-full"
# ssl_root_cert = "/etc/arneb/kafka-ca.pem"
# schema_registry_url = "https://registry.internal"
# schema_registry_user = "arneb"
# schema_registry_password = "..."  # or ARNEB_CATALOG_EVENTS_SCHEMA_REGISTRY_PASSWORD
# schema_registry_ssl_root_cert = "/etc/arneb/registry-ca.pem"
# split_min_rows = 500000
# max_splits = 16
# max_connections = 16
# connect_timeout_secs = 10
# pool_wait_timeout_secs = 60
```

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `kafka://host[:port][,host[:port]...]`: the bootstrap servers, port 9092 if none is given. It must **not carry credentials**: a URL with a user or password is refused (and never echoed). |
| `user`, `password`, `sasl_mechanism` | no login | SASL credentials, set together. The mechanism is `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`. `PLAIN` sends the password to the broker, so use it with TLS only; without TLS, Arneb logs a warning. |
| `ssl_mode` | `disable` | `require` encrypts without checking the certificate, `verify-ca` checks who issued it, and `verify-full` also checks the host name. A Kafka listener either uses TLS or does not, so there is no `prefer`. |
| `ssl_root_cert` | the system's CAs | PEM file with the CA certificates that `verify-ca` and `verify-full` trust. Every node reads its own copy. |
| `schema_registry_url` | none | `http[s]://host[:port][/path]`, several separated by commas: a schema registry with Confluent's API. The fields of [Avro and Protobuf messages](#avro-protobuf-and-the-schema-registry) become columns. Like `connection_url`, it must not carry credentials. |
| `schema_registry_user`, `schema_registry_password` | no login | HTTP basic authentication, set together. |
| `schema_registry_ssl_root_cert` | the system's CAs | PEM file with the CA certificates trusted for an `https://` registry. Every node reads its own copy. |
| `split_min_rows` | `500000` | Fewest messages, on average, for each parallel read of a topic. |
| `max_splits` | `16` | Most parallel reads of one topic. |
| `max_connections` | `16` | Concurrent requests to the cluster, per catalog **per node**. |
| `connect_timeout_secs` | `10` | How long opening one connection may take before it fails. |
| `pool_wait_timeout_secs` | `60` | How long a request waits when all `max_connections` are busy, before the query fails. |

The other databases' pushdown options (`aggregation_pushdown_enabled`,
`topn_pushdown_enabled`, `join_pushdown_enabled`, `domain_compaction_threshold`,
`unconstrained_numeric_scale`) are an error on a `kafka` catalog.

The catalog is registered on the coordinator **and on every worker**. Every node
connects to the bootstrap servers first and then to the addresses the brokers
advertise (`advertised.listeners`), so it needs network access to both. A
cluster that cannot be reached at startup is logged and skipped.

With ACLs, the user needs `Describe` and `Read` on the topics.

## Topics and columns

All topics are in the schema `default`. A topic name with a dot, a dash or upper
case letters has to be quoted. An exact name match is tried first, then a unique
case-insensitive one. Kafka's own topics, such as `__consumer_offsets`, are
not listed. Looking for a topic that does not exist never creates it.

Every topic has these columns, named as in Trino:

| Column | Type | |
|---|---|---|
| `_partition_id` | BIGINT | |
| `_partition_offset` | BIGINT | |
| `_timestamp` | TIMESTAMP(3) | in UTC; NULL if the message has none |
| `_key` | VARCHAR | NULL if the message has none |
| `_key_corrupt` | BOOLEAN | whether the key is not UTF-8 text; `_key` is NULL then |
| `_key_length` | BIGINT | in bytes |
| `_message` | VARCHAR | NULL if the message has no value (a tombstone) |
| `_message_corrupt` | BOOLEAN | whether the value is not UTF-8 text; `_message` is NULL then |
| `_message_length` | BIGINT | in bytes |

`SELECT *` returns them all, unlike in Trino, which hides them by default.

Messages are text to Arneb. Take fields out of JSON with the
[JSON functions](/sql/functions):

```sql
SELECT json_extract_scalar(_message, '$.user.id') AS user_id, count(*)
FROM events."default".clicks
GROUP BY 1;
```

Avro and Protobuf are decoded only with a schema registry. Without one, such
messages show as `_message_corrupt`, or as text with the format's own bytes in it.

## Avro, Protobuf and the schema registry

With `schema_registry_url` set, Arneb looks up the latest schema of the subjects
`<topic>-value` and `<topic>-key` when it plans a query. If it is an Avro
or Protobuf schema, its fields are columns, after the nine above:

```sql
SELECT o.region, sum(o.amount) AS amount
FROM events."default".orders o
WHERE o.status = 'paid' AND o._timestamp >= TIMESTAMP '2026-12-01 08:00:00'
GROUP BY o.region;
```

- The message's fields have their own names, and so have the key's. A key field
  that has the name of another column is called `_key_<name>`, and a message
  field `_message_<name>`.
- An Avro schema that is not a record gives one column, `_message_value` or
  `_key_value`.
- `_message` and `_key` still hold the raw text, if the bytes are text.

A message is read with the schema it was written with, whose ID is in its first
bytes, and converted to the latest one.

### Avro

Messages are converted by Avro's rules: fields are matched by
name or alias, new ones have their default, removed ones are not shown, and
`int` widens to `long` and so on.

| Avro | SQL |
|---|---|
| `boolean`, `int`, `long`, `float`, `double` | BOOLEAN, INTEGER, BIGINT, REAL, DOUBLE |
| `string`, `enum`, `uuid` | VARCHAR |
| `bytes`, `fixed` | VARBINARY |
| `decimal` with up to 38 digits | DECIMAL |
| `date` | DATE |
| `time-millis`, `time-micros` | VARCHAR, such as `08:30:00.000` |
| `timestamp-millis`, `-micros`, `-nanos` | TIMESTAMP WITH TIME ZONE, in UTC |
| `local-timestamp-millis`, `-micros`, `-nanos` | TIMESTAMP |
| `array`, `map`, `record` | ARRAY, MAP, ROW |
| union of one type and `null` | that type |
| union of `int` and `long`, or of `float` and `double` | BIGINT, DOUBLE |

Any other union, a type that contains itself and a field that is always `null`
have no column. The log of the coordinator names them once.

### Protobuf

The columns are the fields of the **first message** in the latest schema. Fields
are matched by number, so one with a new name is read from older messages too.

| Protobuf | SQL |
|---|---|
| `bool`, `float`, `double` | BOOLEAN, REAL, DOUBLE |
| `int32`, `sint32`, `sfixed32` | INTEGER |
| `int64`, `sint64`, `sfixed64`, `uint32`, `fixed32` | BIGINT |
| `uint64`, `fixed64` | DECIMAL(20,0) |
| `string` | VARCHAR |
| `bytes` | VARBINARY |
| enum | VARCHAR, the value's name, or its number if the latest schema does not name it |
| `google.protobuf.Timestamp` | TIMESTAMP(6) WITH TIME ZONE, in UTC |
| `repeated`, `map`, message | ARRAY, MAP, ROW |

A field that was not set is NULL if Protobuf can tell: messages, `optional`
fields and the members of a `oneof`, each of which is a column. For any other
field "not set" and the default are the same bytes, so it is `0`, `false`, an
empty text or an empty array. A message type that contains itself, or has no
fields, has no column.

If a field has another number type in the latest schema, older messages are read
as long as their numbers fit it. One that does not, such as 5000000000 written as
`int64` and read as `int32`, is an error.

Schemas with `syntax = "proto2"` or `"proto3"` are read. One with an `edition` is
an error.

### Messages that cannot be decoded

With an Avro or Protobuf schema, `_message_corrupt` says whether
the message could not be decoded with it. Its columns are NULL then, and the
query goes on. A tombstone has NULL columns too but is not corrupt.

A query that uses these columns **fails**, and names the offset, when

- the registry does not know the ID in a message, or does not answer,
- the message has a schema that cannot be read as the latest one, such as that
  of another record or message type. A topic with several types of messages can only be
  read without these columns, or
- a number in the message does not fit the type that the latest schema gives its
  field.

Every node asks the registry for the schemas that it finds in the messages, and
keeps them, since the schema of an ID never changes. As the coordinator needs the
registry for a topic's columns, every query of the catalog fails while no server
of it answers.

### JSON with a schema

A topic whose latest schema is a JSON Schema gets no
columns for it. The schema's ID, which its serializers write before the text, is
left out of `_message` and `_key`, so the JSON functions work on them.

Tested with Confluent Schema Registry 8.2. Registry clients that name subjects
in another way than by topic (`RecordNameStrategy`), and those that write the
schema's ID to a message header, are not supported.

## What a query reads

The coordinator looks up where each partition starts and ends and puts these
offsets in the plan, so all nodes read the same messages, however many arrive in
the meantime. Two references to a topic in one statement are looked up
separately, so the later one can see a few more messages.

- **Only committed messages.** Messages of aborted transactions are left out.
  While a transaction is open, nothing in that partition from its first message
  on is read, as for a consumer with `isolation.level=read_committed`.
- **Offsets have gaps** after compaction and transactions. The row count in
  `EXPLAIN` is the number of offsets, which can be higher than the number of rows.

These filters narrow the range of offsets, so Arneb reads less:

| Filter | Effect |
|---|---|
| `_partition_id` with `=`, `<`, `>`, `BETWEEN` or `IN` | other partitions are not read |
| `_partition_offset`, the same | only that range is read |
| `_timestamp` with `=`, `>`, `>=`, `BETWEEN` or `IN` | reading starts at the first message that is not older |

**An upper bound on `_timestamp` does not make a query read less.** Producers
usually set the time, so an older message can follow a newer one, and Arneb
reads to the end of the topic to find it. Add a bound on `_partition_offset`
if that is too much.

There is no index on anything else: a filter on `_key` or `_message` reads every
message in the range. Set `RUST_LOG=arneb::kafka=debug` to see the ranges of
each scan.

## Failures

A query fails, rather than returning part of the topic, when:

- the topic's retention removes messages it was about to read, or
- the topic is deleted, or deleted and created again, while it runs (Kafka
  before 2.8 has no topic IDs, so there a new topic is not told from the old
  one).

Run it again to read what is there now. When a partition moves to another
broker, the read continues there. A partition without a leader is tried for
about 6 seconds before the query fails, and so is a new leader that does not know
yet how far the committed messages go.

A client quota (`consumer_byte_rate`) makes queries wait, not fail.

## Limitations

- **Read-only**: `INSERT`, `DELETE` and DDL against a Kafka catalog fail.
- No declared fields. Avro and Protobuf need a schema registry.
- Message headers are not available.
- Messages written in the format from before Kafka 0.11 are an error.
- Kerberos, OAuth and client certificates are not supported.
- Listing all columns (`information_schema.columns`) looks up the offsets of
  every topic, and its schemas, which takes a while on a cluster with thousands of them.

## Local environment

`docker compose up -d --wait kafka` starts Kafka 4.4 with one broker: plaintext
on `127.0.0.1:9094`, SASL on 9095 and SASL with TLS on 9096 (user and password
`arneb`). Nothing is kept when the container is removed.

```bash
echo '{"user": 7, "kind": "click"}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic clicks
```

```toml
[[catalogs]]
name = "events"
type = "kafka"
connection_url = "kafka://127.0.0.1:9094"
```

`docker compose up -d --wait schema-registry` adds a schema registry on
`http://127.0.0.1:8085`. To write Avro messages:

```bash
echo '{"id": 1, "status": "paid"}' | docker compose exec -T schema-registry \
  kafka-avro-console-producer --bootstrap-server kafka:9092 --topic orders \
  --property schema.registry.url=http://localhost:8081 --property value.schema='
    {"type": "record", "name": "Order", "fields": [
      {"name": "id", "type": "long"}, {"name": "status", "type": "string"}]}'
```
