## Why

Arneb uses Arrow Flight for data exchange between nodes. Flight SQL lets ADBC
and JDBC clients query the same engine and read Arrow batches directly.
Both drivers prepare even a simple query, and a client cannot discard rows
it has already read if a worker fails.

## What Changes

- Add a loopback fixture to the existing protocol integration test binary.
- Exercise a constant query, prepared statements and catalog discovery from
  Python ADBC and Java JDBC. Check GetSchema separately with a Rust client.
- Plan read-only queries against the shared engine and stream local or distributed Arrow batches.
- Bound Flight output and propagate worker loss without replaying delivered results.
- Register each accepted read in the shared query tracker. Bind a single-use
  result ticket to the submitting session and cancel work on expiry, disconnect
  or shutdown.
- Serve schema and table discovery under current access rules. Bind prepared
  handles to a session and check permissions again on execution.
- Bind a single row of parameters through `DoPut` for prepared reads.
- Expose `information_schema` and `system.runtime.queries` under the caller's
  access rules.
- Add an opt-in client listener with TLS, password login, bearer API tokens
  and Prometheus metrics.

## Capabilities

### New Capabilities

- [`flight-sql`](specs/flight-sql/spec.md) covers the listener, authentication,
  metadata, prepared reads, Arrow results, distributed delivery and cancellation.

### Modified Capabilities

None. Existing clients keep their row limits and retry policies.

## Impact

`arneb-engine` exposes read-only query APIs without protocol dependencies.
`arneb-server` waits for the result consumer between batches. The query
service and encoder live in `arneb-protocol`, which now depends on
`arrow-flight`, `tonic`, `prost` and `tokio-stream`. Standalone and coordinator nodes can
enable the [client listener](../../../docs/guide/configuration.md#arrow-flight-sql).
Workers keep their existing internal Flight RPC service.
