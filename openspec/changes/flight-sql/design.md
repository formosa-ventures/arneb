## Context

Arneb already uses Flight RPC to exchange partitions between workers and
the coordinator. A Flight SQL client submits a statement and fetches its
result with a ticket. The two services have different commands and callers.

The [fixture](../../../crates/protocol/tests/protocol/flight_sql.rs) serves
queries over an in-memory catalog on `127.0.0.1:0` per test. The OS assigns
the port. The listener uses the same implementation as the server. Both the
anonymous user and the authenticated reader can select from `numbers`.
Neither can discover `secret`. Each external driver run has a 60 second timeout.

## Goals / Non-Goals

**Goals**

- Check the calls made by Python ADBC and Flight SQL JDBC for a read.
- Describe the result before execution and stream every row allowed by SQL.
- Stop producing batches when a client pauses and propagate worker loss
  without repeating rows.
- Track each accepted submission until the reader finishes, cancels or times out.
- Offer metadata and reusable handles on a dedicated, optional client port.

**Non-goals**

- Writes, transactions and direct reads from workers.

## Decisions

**D1. Plan once per execution.** The service can describe a query without
running it. Each execution of a prepared statement checks access again.

[Engine::plan_read_query](../../../crates/engine/src/local_query.rs) uses the
session catalogs and pinned connector registry. The loopback fixture supplies
a local engine. `GetSchema` returns the planned schema without evaluating
scalar subqueries. `GetFlightInfo` registers one execution before admission.
The statement deadline includes queueing, planning and delivery. The service
returns the schema and ticket after planning. Cancelling a pending submission
stops the task and releases its slot.
`DoGet` claims the stream and requests frames from that same task.

**D2. Use the planned Arrow schema.** The engine pads CHAR values, decodes
dictionaries, converts between string or binary representations and assigns
the planned type to untyped nulls.
Other type mismatches, including numeric narrowing and changes to timestamp
units, fail the stream. SQL casts belong to the plan. The stream has no implicit LIMIT. Tests cover
12,000 rows, LIMIT 7, an empty result, and denial of access through a CTE.

**D3. Let the reader drive execution.**

`Engine::plan_read_query` allows worker execution when workers are available
at planning and dispatch. `plan_local_query` stays local. The caller owns the
stream and drives the producer by polling. The root waits for each batch to
be taken before producing more. Dropping the stream drops the producer and
the coordinator's cancellation guard. The admission permit lives until EOF,
error or drop. Callers must drop a timed-out stream.

**D4. Retry only when the consumer can discard previous output.**
The [coordinator](../../../crates/server/src/coordinator.rs) checks
`BatchSink::can_replay` before applying query retries. Streaming reads,
including their scalar subqueries, disable replay. Resettable consumers keep
the configured retry policy. Scalar subqueries retain any smaller SQL limit
and request at most two rows so the engine can detect a cardinality error.
The service maps worker loss to `UNAVAILABLE` and memory exhaustion to
`RESOURCE_EXHAUSTED` both at execution startup and while reading batches.

**D5. Bound the size of each Flight frame.**
The [encoder](../../../crates/protocol/src/flight_sql/output.rs)
holds one source batch and emits one frame at a time. The listener uses a
2 MiB frame limit. Slices retain the source buffers, which are charged to the
statement pool alongside the encoded data. A frame limit does not cap total
process memory or transport buffers. For List and LargeList slices, the
encoder follows the first and last offsets recursively to size only the
referenced child values. It checks the encoded Flight message size before
sending and halves the row count when a frame is too large. A single row
that cannot fit fails the stream with `RESOURCE_EXHAUSTED`.

**D6. One ticket per execution.** A listener shares one
[FlightQueries](../../../crates/protocol/src/flight_sql/mod.rs) across
connections. The caller supplies the authenticated engine session. Each
accepted execution gets one `flight_sql` entry in the shared query tracker
and a random UUID in a `TicketStatementQuery`. The endpoint has no
`expiration_time`. The listener checks both user and session before
atomically taking the claim. Closing the session cancels its outstanding reads.

The [statement module](../../../crates/protocol/src/statement.rs) registers
pgwire and Flight SQL executions, installs their cancellation callbacks and
records each terminal outcome once. The protocols use the same admission
controller and query pool construction. pgwire holds its permit through
buffered execution. Flight SQL holds its permit and any virtual catalog
reservation until delivery ends. Queue labels and history use the original
Flight SQL template so bound values stay out of both.

| Library limit | Default | Scope |
|---|---:|---|
| `max_queries` | 128 | Outstanding queries across the service |
| `per_user` | 16 | Outstanding queries for one user |
| `claim_timeout` | 30 s | From ticket creation to the first claim |
| `idle_timeout` | 60 s | Waiting for the first or next poll of the claimed stream |
| `frame_bytes` | 2 MiB | One encoded Flight message |

Both quotas include queued, unclaimed and active reads. The engine's
statement timeout, when set, also applies while the task waits for admission
or the client. These are library defaults. The server exposes only the
listener switch and port in `[flight_sql]`.

**D7. Finish the query once.** Each reader requests one frame at a time.
The task waits for demand before polling the encoder. `CancelFlightInfo`,
tracker kills, disconnects and shutdown stop the task and drop its stream.
Shutdown rejects new submissions and waits for outstanding tasks to finish.
EOF records the row count. A failed stream records an error and never
reports a partial result as a successful query.

| Condition | gRPC status |
|---|---|
| Missing identity or wrong owner | `UNAUTHENTICATED` or `PERMISSION_DENIED` |
| Unknown, expired or already claimed result | `NOT_FOUND` |
| Invalid cancellation request | `INVALID_ARGUMENT` |
| Outstanding query limit or memory limit | `RESOURCE_EXHAUSTED` |
| Statement or idle timeout on a claimed stream | `DEADLINE_EXCEEDED` |
| Cancelled read or lost worker | `CANCELLED` or `UNAVAILABLE` |

**D8. Check access at fetch and execute time.** The
[metadata handlers](../../../crates/protocol/src/flight_sql/metadata.rs)
use the current session catalogs and Arrow's builders for catalog, schema,
table, table type and SQL information results. Metadata tickets carry the
command. Fetching a ticket repeats the access check after a rules reload.
Apply catalog, type and name filters before resolving individual tables.
A grant such as INSERT can make a table name visible. When the client
requests column schemas, omit tables that the caller cannot SELECT.
Propagate other connector failures.
Prepared statements store SQL under a random handle for 15 minutes.
Each execution plans it again and issues an independent ticket.
`DoPut` binds one Arrow row to `?` or numbered placeholders. An upload that
acquires the handle's upload lock clears the old values before decoding the
new row. An overlapping upload returns `ABORTED` and leaves the first upload
in progress. Preparation caches placeholder offsets so each binding can
reserve the exact rendered SQL length. Query history retains the template.

The upload and retained SQL use separate reservations in the statement pool.
Each submitted execution holds a reference to its binding. Rebinding, closing
or expiring the handle drops the handle's reference. The reservation remains
until the last execution using that binding also releases its reference.

Flight SQL and pgwire share numbered placeholder detection and the planner's
one-based parameter type hints. Both cache placeholder positions and the
highest index at preparation time. Only Flight SQL normalizes `?` placeholders.
The highest index determines the slot count. Flight SQL limits it to 1,024.
pgwire rejects counts above 65,535 with SQLSTATE `54000` before building a
ParameterDescription. PG portal description and execution decode values
through the same path. Both Describe and Bind prefer explicit client OIDs.
The expected count includes slots declared by Parse, even unused ones.
Bind rejects a count mismatch with `08P01` before creating a portal.
When pgwire infers binary input types, it reuses the unbound
description for result columns within that request. Direct parameter
projections keep their declared OIDs through sorting, grouping and limits.

The [shared NUMERIC decoder](../../../crates/common/src/pg_numeric.rs)
converts PostgreSQL base-10,000 digits to an unscaled integer. pgwire Bind
keeps the wire scale. The PostgreSQL COPY reader supplies the mapped column's
precision and scale and rejects conversions that require rounding. Text
NUMERIC parameters use the same integer and scale representation. The pgwire
handler maps conversion failures to SQLSTATEs. Flight SQL receives Arrow
`Decimal128` arrays directly and has its own parameter conversion path.

The planner collects direct cast hints separately. After resolving arithmetic
and comparison constraints it fills any missing parameter types with those
hints, then defaults unresolved positions to text. Conflicting constraints
return SQLSTATE `42804` and Flight SQL `INVALID_ARGUMENT`.

Flight SQL builds local snapshots of `information_schema` and
`system.runtime.queries` from the session's filtered catalogs and tracker.

**D9. Separate client and cluster authentication.** The
[listener](../../../crates/protocol/src/flight_sql/service.rs) shares client
TLS with Trino and pgwire. Web, Trino and Flight SQL use the same
[password checker](../../../crates/protocol/src/auth/basic.rs) with a shared
success cache and PBKDF2 limiter. Each listener queues distinct credentials
independently. Requests for the same credentials share a pending check
until it finishes or its last participant cancels. Account changes detach
the user's pending checks across all listeners and prevent stale results
from repopulating the cache.

Login exchanges HTTP Basic
credentials for a bearer session valid for one hour. The next RPC checks
the verifier against the current account. Logout, removal, password changes
and expiry invalidate the session. Anonymous clients run as `anonymous`.
Direct bearer API tokens use the existing credential source on every RPC.
Anonymous and direct token sessions are scoped to the connection. Dropping the connection
removes its prepared handles even when the client never sent a close action.
The registry groups handles by owner for lookup, quota checks and cleanup.
The [session registry](../../../crates/protocol/src/flight_sql/sessions.rs)
limits live logins to 1,024 and prepared statements to 64 per session and
4,096 across the listener. Shutdown stops accepting connections, allows
up to five seconds for draining and cancels outstanding reads.

## Memory and tracing

Metadata requests use `Engine::statement_memory_pool()`. The
`flight-sql-metadata` consumer estimates the builder and sort workspace
and accounts for the finished Arrow buffers until the encoder takes them.
The estimates exclude connector-internal allocations during discovery.
The `flight-sql-catalog` consumer estimates the space for visible schema,
table and column names and overlapping builder buffers. For runtime queries,
it reserves space before copying visible history and adjusts the reservation
to the resulting Arrow batch. The reservation lasts through delivery.

The encoder uses the statement pool returned by `ReadQuery::memory_pool()`.
The `flight-sql-output` consumer reserves space before encoding the schema
and each data frame, then adjusts the reservation to the encoded length
plus any retained input buffers. Dropping the stream releases the reservation.

With `ARNEB_MEM_PROFILE=1`, the engine also tracks three diagnostic peaks.
These labels do not reserve the buffers a second time.

| Label | What it measures |
|---|---|
| `read-stream-pending` | Buffers held between the distributed root and the reader |
| `result-char-padding` | New arrays allocated while padding CHAR columns |
| `read-stream-normalize` | New buffers allocated to match the planned Arrow schema |

After planning succeeds, `FlightSqlPlan` reports `queue_ms` and `planning_ms`.
The plan and completion events use the same queue duration, measured from
submission before registration to the first planning transition.
The matching `FlightSqlQuery` event shares its completion fields with
`PgwireQuery`. Both include `protocol`, `query_id`, `queue_ms`, `elapsed_ms`,
`query_peak_bytes` and a common outcome. Completed reads include their row
count. Flight SQL also records `grpc_code`. The tracker updates global and
per-protocol metrics on the same state transitions. Only logs and profiles
carry query IDs. See [query metrics](../../../docs/guide/observability.md).
Phase histograms separate queueing, planning, startup, fetching, encoding
and waiting for demand.

The encoder emits one `arneb::profile` event with
`op="FlightSqlOutput"` on completion, error or cancellation. It reports
rows, input batches, frames (including the schema), additional frames from
splitting, encoded bytes and peak reserved bytes. Elapsed time starts when
the encoder is created. First-batch time ends at the first data frame.
`backpressure_wait_ms` measures time from handing off a frame to the next
poll or drop, including time the caller spends processing that frame.

## Verification on 2026-12-18

The PR 3 focused run passed 26 tests across three targets. The server tests use
a real coordinator with two in-process Flight workers. They mark one worker
dead in the node registry while leaving a healthy worker available for retry.
The Python and Java clients run separately against the local fixture.

| Test scope | Verified behavior |
|---|---|
| Coordinator, before first batch | A streaming read ends with `WorkerLost`. With retries enabled, the resettable sink reruns the query on the remaining worker and returns all 1,000 rows. |
| Coordinator, after first batch | With retries enabled, the next read returns `WorkerLost` and the stream ends without replaying rows. |
| Coordinator, slow reader and scalar queries | After a pause, all 131,072 values arrive exactly once. A multi-row scalar subquery fails and an explicit `LIMIT 1` succeeds. |
| Engine | Scripted failures before and after output terminate the stream and release admission. Dropping a paused or timed-out stream also releases admission. |
| Protocol | A 4,096-row `List<Int32>` batch splits into frames of at most 1,024 bytes. Decoding and concatenating them reproduces the input. Separate tests cover oversized rows, dropped streams and gRPC status mapping. |

The PR 4 run passed 29 Flight SQL tests, including both external drivers.
The [lifecycle tests](../../../crates/protocol/tests/protocol/flight_sql/lifecycle.rs)
exercise concurrent claims, ownership, quota reuse, cancellation while queued,
unclaimed and idle expiry, deadlines, disconnects and shutdown. A native Flight
client sends `CancelFlightInfo` over gRPC. A scripted executor fails before
and after the first batch to verify that the client receives `UNAVAILABLE`
and the tracker records one failed query.

The PR 5 and PR 6 driver tests run both anonymously and over TLS with
password authentication. They discover columns and reuse a prepared read.
In a separate debug build smoke test, the standalone server and a coordinator
with two worker processes each served a 12,000-row Parquet scan over ADBC.
JDBC executed the same count and sum twice. The query API reported source
`flight_sql` and the metrics endpoint reported 12,002 completed rows, zero
pending tickets and zero active streams. The disabled configuration opened
no Flight SQL port.

## Risks / Trade-offs

- The default [DistributedExecutor::execute_into](../../../crates/engine/src/pipeline.rs)
  calls `execute` and collects the result first. An executor serving streaming
  reads must override it to wait for `ready()` between batches and honor
  `can_replay()`. The current coordinator does so.
- The encoder reserves a conservative IPC overhead before encoding, then
  adjusts the reservation to the actual frame length. In a separate probe,
  one row of 20 Int32 columns retained 80 bytes and produced a 2,335-byte
  data frame. The initial reservation reached 5,536 bytes, so a 4,980-byte
  pool rejected the row. This can affect wide results under small limits.
- Worker loss is injected through the registry. The driver smoke test does
  not kill a worker process while reading.

## Client calls

Tested on 2026-12-17 with `arrow-flight 60.2.0`, Python 3.12.3 and OpenJDK 21.
PR 1 used a fixed Int32 batch. With the engine in PR 2, `SELECT 1 AS n`
returns the engine's native Int64 literal. The numbers table has an Int32 column.

| Client | Operation | Observed RPC sequence |
|---|---|---|
| Rust FlightSqlServiceClient | Describe and execute | GetSchema, GetFlightInfo(StatementQuery), DoGet(TicketStatementQuery) |
| Python ADBC 1.8.0 | execute, adbc_prepare and execute again on the same cursor | CreatePreparedStatement, two pairs of GetFlightInfo(PreparedStatementQuery) and DoGet(TicketStatementQuery), ClosePreparedStatement |
| Flight SQL JDBC 18.3.0 | createStatement, then prepareStatement | Each issued CreatePreparedStatement, GetFlightInfo(PreparedStatementQuery), DoGet(TicketStatementQuery), ClosePreparedStatement |
| Both external clients | Catalog discovery | GetFlightInfo(GetCatalogs), DoGet(GetCatalogs) |

Both drivers used prepared execution even for an ordinary query. These
initial traces used anonymous connections. The TLS tests also exercise
Handshake. Neither driver required parameter binding for these queries.

For these queries without placeholders, the create response contains a
handle, an IPC dataset schema and an empty IPC parameter schema. Parameterized
reads return a parameter schema with one field per parameter position.
Clients bind values with `DoPut` before execution.
GetFlightInfo returns the dataset schema, descriptor
and one endpoint with a packed TicketStatementQuery. Catalog discovery uses
the standard catalog builder and a packed CommandGetCatalogs ticket.
Each execution receives a separate result ticket.

The blanket FlightService implementation in arrow-flight 60.2.0 returns
UNIMPLEMENTED for GetSchema. Arneb implements FlightService directly to
handle schema discovery, authenticate each call and advertise supported actions.

## Reproduce

The native tests use Cargo and cover schema discovery, execution, prepared
statement reuse, catalog discovery and gRPC error codes. Run from the workspace root.

The [cross-protocol tests](../../../crates/protocol/tests/protocol/flight_sql/cross_protocol.rs)
connect pgwire and Flight SQL clients to the same engine. They compare ordered
rows, nulls and empty result schemas, then check how live sessions handle
permission changes, SQL errors and memory limits. The memory test checks
query history and verifies that both protocols release their shared resources.
Run this subset with `cargo test --locked -p arneb-protocol --test protocol flight_sql::cross_protocol`.

```sh
cargo test --locked -p arneb-protocol --test protocol flight_sql::
cargo test --locked -p arneb-engine --lib local_query::
cargo test --locked -p arneb-server --bin arneb -- \
  worker_loss_before_first_batch streaming_worker_loss streaming_scalar_subquery read_stream_resumes
```

Linux CI runs both external tests with Python 3.12 and JDK 21. Each driver
checks result values and column discovery with anonymous and authenticated
connections. Per connection the tracker records two empty reads and four
one-row reads for JDBC or nine for ADBC. The additional ADBC cases cover
timestamp and decimal text, untyped nulls and repeated parameters in both
projection orders. For `WHERE false` and `LIMIT 0`, the native client checks that
the planned schema matches preparation, GetSchema, GetFlightInfo and the
single schema frame returned by DoGet. Flight SQL JDBC 18.3.0 reported
duplicate columns for these empty results. CI uses 20.0.0 and checks column
counts, labels and types before and after advancing the cursor.
Separate tests cover handle cleanup on close and disconnect.

Run the same checks locally from the workspace root with Python, pip and
a JDK on PATH.

```sh
scripts/flight-sql-smoke/run.sh
```

The script installs the pinned Python packages in a temporary directory
and downloads the JDBC driver. Set `ARNEB_FLIGHT_SQL_TEST_PYTHON` to reuse
an interpreter with the requirements already installed, or set
`ARNEB_FLIGHT_SQL_TEST_JDBC_JAR` to reuse a local jar by absolute path. The script checks the jar's SHA-256
digest in both cases.
