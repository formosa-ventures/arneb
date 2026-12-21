## 1. Protocol compatibility

- [x] 1.1 Bind the test service on an ephemeral loopback port.
- [x] 1.2 Verify GetSchema, GetFlightInfo and DoGet with a native Flight client.
- [x] 1.3 Exercise ordinary and prepared reads, close and GetCatalogs with both pinned drivers.
- [x] 1.4 Record the RPC sequences, reproduction steps and limits in design.md.

## 2. Local read-only execution

- [x] 2.1 Share statement memory, execution context and partition merging with existing clients.
- [x] 2.2 Plan under session permissions and describe the result before executing subqueries.
- [x] 2.3 Stream local results with a stable schema and SQL-defined row limits.
- [x] 2.4 Verify the engine through the loopback service, including empty results, data types and access controls.
- [x] 2.5 Verify the schema on an empty stream, file allowlists, storage conversions and successful result claims.

## 3. Distributed streaming

- [x] 3.1 Wait for capacity between root batches and disable replay for streaming reads.
- [x] 3.2 Split oversized output, account for retained source buffers and verify cleanup.
- [x] 3.3 Test slow reads on two workers and inject worker loss before and after output.
- [x] 3.4 Verify stream drop, timeout cancellation and admission permit cleanup.
- [x] 3.5 Compare streaming and replayable reads on a two-worker coordinator after registry-injected worker loss.
- [x] 3.6 Check scalar cardinality, list frame reconstruction and gRPC status mapping.

The [verification record and known limits](design.md#verification-on-2026-12-18)
cover the focused test run, conservative IPC reservations and the default
executor's collecting behavior.

## 4. Query lifecycle and cancellation

- [x] 4.1 Move result delivery into the protocol library and register one tracker entry per accepted statement.
- [x] 4.2 Enforce owner checks, single-use tickets and per-user and global quotas.
- [x] 4.3 Cancel queued submissions through the tracker and issued tickets through CancelFlightInfo.
- [x] 4.4 Release claims, memory and permits on expiry, idle timeout, disconnect or shutdown.
- [x] 4.5 Test concurrent claims, driver compatibility and gRPC delivery of failures before and after the first batch.

## 5. Metadata and prepared statements

- [x] 5.1 Use Flight SQL builders for SQL info, catalogs, schemas, table types and tables.
- [x] 5.2 Test discovery filters, serialized schemas, hidden tables and changes to access rules.
- [x] 5.3 Bind handles to their owners, enforce limits and expiry, and test repeated execution and close.
- [x] 5.4 Check mixed privileges, filter before schema lookup and reserve memory for discovery.
- [x] 5.5 Verify advertised SQL capability values and reclaim anonymous handles on disconnect.

## 6. Listener and authentication

- [x] 6.1 Add opt-in listener configuration, environment overrides and startup checks.
- [x] 6.2 Reuse client TLS and password checks, verify session revocation and exercise both drivers over TLS.
- [x] 6.3 Drain the listener on shutdown and expose aggregate Flight SQL metrics.
- [x] 6.4 Check standalone and two-worker deployments and document connection and rollback steps.
- [x] 6.5 Check Prometheus gauges and counters on claim, completion, cancellation and expiry.

## 7. Flight SQL follow-up

- [x] Track queueing, planning, statement deadlines and peak reservations.
- [x] Enforce session ownership for result tickets and support direct bearer tokens.
- [x] Expose filtered runtime queries and information schema views.
- [x] Exercise single-row DoPut binding with ADBC and JDBC.
