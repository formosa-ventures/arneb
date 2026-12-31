# Design

## Columns are fixed at planning and travel in the plan

The latest schemas are looked up once, with the offsets, and go into the read
plan of the scan. Every node derives the columns from them with the same function
and refuses a plan whose columns differ. A worker that asked the registry itself
could see a newer schema.

The writer's schema of each message is looked up by ID on the node that reads
it, and cached for good: the registry never changes the schema of an ID.

The nine existing columns keep their places, so partition, offset and time
bounds are found as before.

## A decoder of our own for Avro

`apache-avro` decodes into owned values and resolves them against the reader's
schema for each message. `arrow-avro` reads to Arrow directly, but handles a
message that is damaged halfway as an error of the whole batch. Here the work of
matching two schemas is done once for each writer schema, and a message is
decoded to borrowed values before any of them is added to a column, so a damaged
one leaves nothing behind.

`apache-avro` is a dev dependency: it writes what the tests read.

Schemas and messages come from outside. A schema has a limit of types (types that
use each other twice grow exponentially) and of nesting, a message cannot
allocate more than its bytes allow, and items without bytes are counted.

## Errors and NULL

Trino's semantics: a message that is not what its schema says is `_corrupt` with
NULL columns. What says nothing about the message is an error: a registry that
does not answer, an ID it does not know, a schema that does not fit the latest.
Reading those as NULL would give wrong results that look right.

## The registry's password

It is a secret like the catalog's `password`: redacted in every answer, kept only
if the registry's URL, user and CA stay the same. The client follows no
redirects, which could send it elsewhere. The registry has its own CA setting,
as a private Kafka cluster is often used with a public registry and the
other way around.

## Not in this change

- Subjects by record name: the topic does not say which record it holds.
- Schema GUIDs in message headers.
- Declared fields for JSON topics.
