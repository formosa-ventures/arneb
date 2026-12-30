## ADDED Requirements

### Requirement: Kafka catalog configuration
A `[[catalogs]]` entry with `type = "kafka"` SHALL mount a Kafka cluster as a
read-only catalog. It SHALL require `connection_url` of the form
`kafka://host[:port][,host[:port]...]` and accept `user`, `password`,
`sasl_mechanism`, `ssl_mode` (default `disable`), `ssl_root_cert`,
`split_min_rows`, `max_splits`, `max_connections`, `connect_timeout_secs` and
`pool_wait_timeout_secs`. A `connection_url` carrying credentials SHALL be
refused with an error that does not echo the URL.

#### Scenario: A user without a mechanism
- **WHEN** a `kafka` catalog sets `user` and `password` but no `sasl_mechanism`
- **THEN** the catalog is refused with an error naming `sasl_mechanism`

### Requirement: Topics as tables
Every topic except Kafka's internal ones SHALL be a table of the schema
`default`, with the columns `_partition_id`, `_partition_offset`, `_timestamp`,
`_key`, `_key_corrupt`, `_key_length`, `_message`, `_message_corrupt` and
`_message_length`. Looking up a topic SHALL never create it.

#### Scenario: Unknown topic
- **WHEN** a query names a topic that does not exist and the brokers create topics automatically
- **THEN** the query fails and the topic still does not exist

#### Scenario: Bytes that are not text
- **WHEN** a message is not valid UTF-8
- **THEN** its `_message` is NULL and its `_message_corrupt` is true

### Requirement: Bounded, committed reads
A query SHALL read the committed messages between the offsets found when it was
planned, on every node, each exactly once.

#### Scenario: Aborted transaction
- **WHEN** a topic holds messages of an aborted transaction
- **THEN** no query returns them

#### Scenario: Messages removed by retention
- **WHEN** retention removes planned messages before they are read
- **THEN** the query fails

#### Scenario: A new leader that is behind

- **WHEN** a partition gets a new leader that does not know yet that the planned messages are committed
- **THEN** the query waits for it, and fails if it does not catch up

#### Scenario: Topic created again
- **WHEN** a planned topic is deleted and created again before it is read
- **THEN** the query fails

### Requirement: Reading less
Filters on `_partition_id` and `_partition_offset` and lower bounds on
`_timestamp` SHALL narrow the offsets that are read. An upper bound on
`_timestamp` SHALL NOT end a read early.

#### Scenario: Late message
- **WHEN** a message with an old time follows newer ones and a query asks for messages before a time between them
- **THEN** the query returns the late message
