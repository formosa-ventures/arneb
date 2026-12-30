# Observability

## Metrics

The coordinator, or a standalone server, serves Prometheus metrics at
`GET /metrics` on the Web UI port (the pgwire port + 1000, e.g. `6432`):

```bash
curl -s http://127.0.0.1:6432/metrics
```

`/metrics` is unauthenticated unless
[`[web] metrics_auth`](/guide/configuration#web-ui) is set. It sits outside
the [observe layer](/guide/access-control#privilege-layers): a
`system_information` section does not hide the admission gauges, worker ids
or heartbeat ages it serves.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `arneb_queries_total` | counter | `outcome` | Statements that ended as `finished`, `failed` or `cancelled` |
| `arneb_query_duration_seconds` | histogram | `outcome` | Wall time from entering `RUNNING` to the terminal state, or from submission if the query never ran |
| `arneb_queries_running` | gauge | | Statements executing now, whether or not admission control is on |
| `arneb_protocol_queries_running` | gauge | `protocol` | Running statements by protocol |
| `arneb_protocol_queries_total` | counter | `protocol`, `outcome` | Terminal statements by protocol and outcome |
| `arneb_protocol_query_duration_seconds` | histogram | `protocol`, `outcome` | Same timing and buckets as `arneb_query_duration_seconds` |
| `arneb_protocol_rows_total` | counter | `protocol` | Rows recorded for successfully completed statements |
| `arneb_admission_running` / `arneb_admission_queued` | gauge | | Admission slots in use and the queue length, when admission control is on |
| `arneb_memory_pool_reserved_bytes` / `_peak_bytes` / `_limit_bytes` | gauge | | This node's memory pool (the limit only appears when the pool is bounded) |
| `arneb_workers` | gauge | `state` | Registered workers, `alive` or `dead` |
| `arneb_worker_up` | gauge | `worker_id` | `1` while the worker heartbeats within the timeout |
| `arneb_worker_heartbeat_age_seconds` | gauge | `worker_id` | Seconds since the worker's last heartbeat |
| `arneb_uptime_seconds`, `arneb_build_info` | gauge | `version` | Process uptime and version |
| `arneb_exchange_stream_breaks_total` | counter | `outcome` | Exchange streams this node read that broke mid-stream on a transport error: `resumed` (broadcast or [shared](/guide/distributed#shared-stages) output, read again from the first missing row) or `failed` |
| `arneb_exchange_streams_dropped_total` | counter | | Exchange streams this node served that were dropped before their end |
| `arneb_query_retries_total` | counter | | Distributed queries re-run after one of their workers was lost ([query retry](/guide/distributed#query-retry)) |
| `arneb_pg_catalog_fallbacks_total` | counter | | pgwire `pg_catalog` statements the engine could not run, answered with a fixed result that may not match the query; each one is also logged at `warn` on `arneb::protocol` with its SQL ([catalog introspection](/guide/clients#not-supported-yet)) |

Query metrics count statements recorded in [query history](/guide/configuration#query-history)
across pgwire, Trino, Flight SQL and the agent API. pgwire metadata queries answered
by the protocol layer (`pg_catalog`, `SET`, `SHOW`) do not count. A statement
refused by admission or timed out in the queue counts as `failed`. Workers have no HTTP listener, so their memory
pools are not exported. The coordinator reports their liveness.

The `protocol` label is limited to `pgwire`, `flight_sql`, `trino`, `api` and
`other`. The aggregate and protocol series count the same transitions.
Use one set per calculation to avoid counting a query twice. For example,
to compare failure rates in queries per second over five minutes, use

```text
sum by (protocol) (rate(arneb_protocol_queries_total{outcome="failed"}[5m]))
```

`arneb_queries_running` and `arneb_admission_running` measure different
things. The first counts every statement the engine is executing and exists
even with `max_running_queries = 0`. The second counts admission slots in use
(with `max_running_queries = 0` every query holds one). For "how busy is the
coordinator", use `arneb_queries_running`; for "how close are we to the
admission cap", use the admission pair.

### Statement memory

With `--profile`, `PgwireQuery` and `FlightSqlQuery` report `protocol`,
`query_id`, `outcome`, `queue_ms`, `elapsed_ms` and `query_peak_bytes`.
The outcome matches the Prometheus labels. Successful executions include
`rows`. Errors include `sqlstate` when available. Flight SQL records its
gRPC status in `grpc_code` (previously reported in `outcome`).

`elapsed_ms` starts at submission and includes `queue_ms`, the time until
planning starts on Flight SQL or execution starts on pgwire. When a statement
ends before admission, the entire elapsed time counts toward `queue_ms`.
For Flight SQL, the statement deadline, first-batch latency and profile
share a submission timestamp taken before registration and quota checks.

The memory peak measures the statement's reservations on the local node,
even without a per-query cap. It excludes
other queries and unreserved allocations. A read of `system.runtime.queries`
charges its snapshot of visible queries to the same budget as its operators.

pgwire releases its admission slot once execution has produced the result.
Flight SQL retains the slot through delivery, including the wait for a reader.

### Flight SQL

Queries appear in the shared query history with source `flight_sql`.
Admission and planning failures appear in history. Successful schema checks
and preparation do not count as executions. Failed schema checks and
preparations appear in history and failure counters without a
`FlightSqlQuery` execution profile. History shows placeholders for bound
reads. Engine errors include SQLSTATE in the gRPC message and
`x-arneb-sqlstate` metadata.

| Metric | Meaning |
|---|---|
| `arneb_flight_sql_pending_tickets` | Unclaimed result tickets |
| `arneb_flight_sql_active_streams` | Claimed streams still being delivered |
| `arneb_flight_sql_rows_total` | Rows in successfully completed reads |
| `arneb_flight_sql_bytes_total` | Encoded bytes delivered to readers, including schema frames |
| `arneb_flight_sql_first_batch_seconds` | Histogram from submission to the first data frame, including the wait for the reader |
| `arneb_flight_sql_phase_seconds` | Histogram by `phase` for admission (`queue`), planning (`plan`), execution startup (`start`), reading a batch (`fetch`), IPC encoding (`encode`) and waiting for the client (`demand`) |
| `arneb_flight_sql_cancellations_total` | Cancelled reads, including disconnects |
| `arneb_flight_sql_timeouts_total` | Expired claims, idle streams and statement deadlines |

Use `--profile` to match `FlightSqlPlan` and `FlightSqlQuery` events to
the `query_id` in history. After successful planning, `FlightSqlPlan`
reports the time from submission through admission in `queue_ms` and the
time spent planning in `planning_ms`. At completion, `FlightSqlQuery`
reports the outcome, total `elapsed_ms` and peak statement pool reservations
in `query_peak_bytes`. `FlightSqlOutput` reports the encoder's own peak and
frame counts. Enable `ARNEB_MEM_PROFILE=1` for additional buffer diagnostics.

### Exchange events

Workers exchange data over Arrow Flight. Both ends of an exchange stream log
on the `arneb::exchange` target, so worker-to-worker exchanges, which no
`/metrics` endpoint covers, still show up in the logs:

- `exchange stream broke, reopening` (warn, reading side): the stream broke
  on a transport error. Broadcast and [shared](/guide/distributed#shared-stages)
  output is reopened; other partitioned output can't be, and the query fails.
- `exchange response dropped before its end` (info, sending side): with the
  ticket, buffer kind, peer address, messages and bytes sent, and the
  stream's age. A consumer that stops reading on purpose (a cancelled query)
  also causes it.

To see why a connection failed, add
`tonic::transport::server=debug,tonic::transport::channel::service::connection=debug`
to `RUST_LOG`. Each logs one line per failed connection, so they are cheap
to leave on, unlike `h2=debug`.

## Slow-query log

Statements that take at least `[observability] slow_query_threshold_ms`
milliseconds (`ARNEB_SLOW_QUERY_THRESHOLD_MS`; default `10000`; `0` turns the
log off) are logged at `warn` on the
`arneb::slow_query` target. Use `protocol` and `query_id` to match an entry
to its profile and query history. The duration follows the query histogram.
For bound pgwire and Flight SQL reads, the tracker keeps the SQL template
and an error text without bound values. An error that quotes none, such as
`Division by zero` or `column not found: nme`, is recorded as the client sees
it. For any other, only its kind and SQLSTATE are recorded, such as `invalid
text for the target type (SQLSTATE 22P02, details withheld: bound
parameters)`. The client still gets the full message. The log includes up to
2000 characters of SQL. When a bound pgwire catalog query falls back to a
fixed result, the warning logs the template and the error in the same way.

```text
WARN arneb::slow_query: slow query protocol="pgwire" query_id=... duration_ms=12731 outcome="finished" rows=175 sql="SELECT ..."
```

To keep only these events, set `RUST_LOG=warn,arneb::slow_query=warn` or use a
log pipeline filter on the target.

## Prometheus and Grafana

`docker/observability/` scrapes the local bench cluster and ships a
provisioned dashboard:

```bash
docker compose -f docker-compose.yml -f docker/arneb-bench/docker-compose.bench.yml \
  -f docker/observability/docker-compose.observability.yml up -d prometheus grafana
```

- Prometheus: `http://localhost:9091`
- Grafana: `http://localhost:3000`, dashboard **Arneb**. It shows running and
  queued queries, queries per second by outcome, p50/p95/p99 latency, the
  memory pool, and worker liveness.

For your own Prometheus, scrape `<coordinator>:<web port>/metrics`. The
dashboard JSON is `docker/observability/grafana/dashboards/arneb.json`.
