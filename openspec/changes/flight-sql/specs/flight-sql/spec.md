## ADDED Requirements

### Requirement: Isolated Flight SQL compatibility tests

The protocol test suite SHALL bind the client listener on an OS-assigned
IPv4 loopback port and SHALL leave other listeners unchanged.

#### Scenario: Schema discovery

- **WHEN** the native Flight client requests the schema of `SELECT 1 AS n`
- **THEN** GetSchema and GetFlightInfo agree on the schema, and DoGet yields one Int64 value named `n` equal to 1

#### Scenario: External driver compatibility

- **WHEN** the explicit Python ADBC or Java JDBC test runs
- **THEN** both ordinary and explicitly prepared execution return exactly one row with `n = 1`
- **AND** catalog discovery returns only `arneb` and the driver closes its prepared statement

### Requirement: Read-only local queries

The engine SHALL plan one query with session access checks and expose its
Arrow schema without starting execution. It SHALL stream all rows subject to
the SQL query's own limit.

#### Scenario: Empty or multi-batch result

- **WHEN** the client fetches an empty or multi-batch local result
- **THEN** the stream advertises the planned schema and all batches conform to it

#### Scenario: Unsupported query

- **WHEN** the client submits multiple statements, DDL, DML, COPY or an unauthorized read
- **THEN** planning rejects the request before execution

### Requirement: Distributed result delivery

The coordinator SHALL wait for downstream capacity between batches and SHALL
disable whole-query retries for non-replayable output.

#### Scenario: Slow receiver

- **WHEN** the client stops polling and later resumes
- **THEN** the root stops advancing and the stream resumes without duplicate or missing rows

#### Scenario: Worker loss during a non-replayable read

- **WHEN** a worker fails before or after the first streamed batch and another worker remains available
- **THEN** the engine returns a terminal worker error and releases the admission permit
- **AND** it does not replay the query even when query retries are enabled

#### Scenario: Worker loss with a resettable sink

- **WHEN** a worker fails before the first batch of a replayable read and a retry is available
- **THEN** the coordinator resets the sink and retries on the remaining worker

#### Scenario: Output size limit

- **WHEN** a result cannot fit in a single Flight frame
- **THEN** the encoder splits at row boundaries or sends a larger row in a frame of its own, or returns RESOURCE_EXHAUSTED if that row exceeds the configured row limit

#### Scenario: List values span multiple frames

- **WHEN** a list column spans multiple frames but each row fits individually and the statement has enough memory
- **THEN** the encoder sizes each slice using the referenced child values
- **AND** the decoded frames reconstruct the original rows in order

#### Scenario: Consumer cancellation

- **WHEN** the caller drops an active stream
- **THEN** the producer is dropped and its admission permit and output memory are released

### Requirement: Statement ownership and lifetime

The service SHALL register each accepted execution once with source
`flight_sql` and SHALL issue an opaque, single-use ticket owned by the
submitting session. Before planning, the service SHALL enforce a listener limit
and a shared limit per authenticated user or per anonymous connection.

#### Scenario: Quotas across connections

- **WHEN** an anonymous connection fills its query quota
- **THEN** another connection can submit while the listener has capacity
- **AND** authenticated sessions and API tokens for the same user share query and prepared handle limits

#### Scenario: Clients that close without ending their session

- **WHEN** a user at the session limit logs in again and some of the user's sessions have no open connection
- **THEN** the login replaces the least recently used of those sessions
- **AND** sessions with an open connection and other users' sessions stay valid

#### Scenario: Idle TLS peers

- **WHEN** all pending handshake slots are occupied by idle peers
- **THEN** a new connection can complete TLS before those peers time out

#### Scenario: Admission and planning

- **WHEN** a statement times out in the queue or fails during planning
- **THEN** the tracker records a terminal state and the service releases the slot without issuing a ticket

#### Scenario: Concurrent claims

- **WHEN** two requests by the owner race to claim the same ticket
- **THEN** exactly one receives the stream and the other receives `NOT_FOUND`

#### Scenario: Unauthorized request

- **WHEN** another session tries to claim or cancel the result
- **THEN** the service returns `PERMISSION_DENIED` and the owner's ticket remains usable

#### Scenario: Outstanding query limit

- **WHEN** the submitting user or the service reaches its limit
- **THEN** the service refuses another submission with `RESOURCE_EXHAUSTED` until capacity is released

#### Scenario: Cancellation and expiry

- **WHEN** the owner cancels, a tracker kill succeeds, the claim or idle deadline expires, or the service shuts down
- **THEN** the task stops, the tracker records one terminal state and the service releases resources and quota

#### Scenario: Result completion

- **WHEN** a client reads a query to EOF
- **THEN** the tracker records the total number of rows and marks the query finished
- **AND** a stream error before EOF produces a failed query without a successful row count

### Requirement: Metadata and prepared reads

The service SHALL restrict discovery and execution to the caller's current
permissions and SHALL bind each prepared handle to its owner.

#### Scenario: Access changes after planning

- **WHEN** access to a table is revoked after preparation or metadata discovery
- **THEN** the next execution is denied and metadata fetches omit the table

#### Scenario: Parameter binding

- **WHEN** a client sends one matching parameter row through DoPut
- **THEN** the next execution uses the values and query history retains the template
- **AND** a rejected replacement row clears the old binding

#### Scenario: Rebinding provisional input types

- **WHEN** the client binds integers 2 and 10 to `SELECT ? < ?`
- **THEN** the comparison returns true
- **AND** rebinding strings "2" and "10" on the same handle returns false
- **AND** GetFlightInfo and DoGet agree on the schema for each execution

#### Scenario: ROUND precision shared with a direct cast

- **WHEN** the same parameter supplies the precision of `ROUND` and the input to `CAST(... AS VARCHAR)`
- **THEN** the input is an integer in either projection order
- **AND** the cast converts that integer to text

#### Scenario: Handle lifetime

- **WHEN** a client uses a closed, expired or foreign handle
- **THEN** the service returns `NOT_FOUND`

### Requirement: Client listener

The listener SHALL be disabled by default and SHALL require a dedicated port
on standalone or coordinator nodes. Workers SHALL parse the configuration
and environment overrides, skip listener port checks and leave the Flight SQL
listener disabled.

#### Scenario: Password authentication

- **WHEN** password authentication is enabled without client TLS
- **THEN** configuration validation rejects the enabled listener

#### Scenario: Session revocation

- **WHEN** the caller logs out, the password changes, the account is removed or the session expires
- **THEN** the next request with the old bearer token returns `UNAUTHENTICATED`
