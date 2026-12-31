## ADDED Requirements

### Requirement: Avro fields as columns
With `schema_registry_url` set, the fields of the latest Avro schemas of the
subjects `<topic>-value` and `<topic>-key` SHALL be nullable columns after those
every topic has. Messages SHALL be decoded with the schema they name and
resolved to the latest one by Avro's rules. All nodes SHALL use the schemas found
when the query was planned.

#### Scenario: A field was added
- **WHEN** a message was written before a field with a default was added
- **THEN** the field's column has the default

#### Scenario: The key and the message have a field of the same name
- **WHEN** both schemas have a field `id`
- **THEN** the message's is the column `id` and the key's `_key_id`

### Requirement: Protobuf fields as columns
If the latest schema of a subject is a Protobuf schema, the fields of its first
message SHALL be columns in the same way. Fields SHALL be matched by number. A
field that is not set SHALL be NULL if its type has presence, and its default
otherwise.

#### Scenario: A renamed field
- **WHEN** a field has another name in the latest schema, with the same number
- **THEN** older messages have their value in the column of the new name

#### Scenario: Another message type
- **WHEN** a message is of another type than the schema's first
- **THEN** a query of the decoded columns fails with an error that names both types

#### Scenario: A number that does not fit the latest type
- **WHEN** a field was `int64` and is `int32` in the latest schema
- **THEN** older messages whose number fits have it in the column
- **AND** a query that reads a number that does not fit fails with an error that names the offset and the field

### Requirement: Messages that cannot be decoded
A message that is not what its schema says SHALL have NULL in these columns and
true in `_message_corrupt` (`_key_corrupt` for the key). A query that uses them
SHALL fail if the registry does not give the schema of a message or that schema
cannot be read as the latest one.

#### Scenario: Text in an Avro topic
- **WHEN** a message has no schema ID
- **THEN** the query succeeds and the message's `_message_corrupt` is true

#### Scenario: Unknown schema ID
- **WHEN** the registry does not know the ID of a message
- **THEN** a query of the decoded columns fails with an error that names the offset and the ID
- **AND** a query of `count(*)` succeeds

### Requirement: JSON after a schema ID
For a topic whose latest schema is a JSON Schema, `_message` and `_key` SHALL be the
JSON text without the schema ID before it.

#### Scenario: Both kinds of messages
- **WHEN** one message has a schema ID before its JSON and another has none
- **THEN** `_message` is the JSON text for both
