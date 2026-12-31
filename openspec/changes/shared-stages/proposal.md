## Why

A `WITH` query that is read twice is planned twice: the planner puts a copy
of it at every place that reads it, and each copy scans, joins and
aggregates on its own. 49 of the 103 TPC-DS queries and one of the 22 TPC-H
queries have stages that compute the same rows as another stage of the same
query (two workers). For example, q14a runs a part of 17 stages three
times, and q47 runs its fact scan and aggregate three times.

Measured at SF30, the shared part alone against the whole query:

| Query | Shared part | Read | Whole query |
|---|---|---|---|
| q47 | 17.2 s | 3 times | 50.2 s |
| q57 | 8.2 s | 3 times | 17.9 s |
| q14a / q14b | 18.3 s | 3 / 2 times | 56.4 / 42.4 s |
| q23a / q23b | 21.1 s | 2 times | 103 / 112 s |
| q39a / q39b | 6.7 s | 2 times | 11.0 s |

An experiment that shared the stages of 30 TPC-DS queries whose plans are
equal as text took 535 s instead of 772 s at SF30 (two runs each, the same
rows). Time was 0.77 and memory 0.84 of main (geometric means), and no query
was slower by more than 2 %. Sharing only the stages above an aggregate took
572 s.

## What Changes

- **Coordinator**: stages that compute the same rows run once. The other
  copies, with everything below them, are not submitted, and their readers
  read the output of the stage that runs.
- **Worker**: the output of such a stage is kept until every reader has read
  it, so each reader starts at the first row whenever it comes. It is
  reserved on the memory pool and goes to disk when the pool is full.

No SQL, configuration or plan output changes, and there is no switch.

## Capabilities

### New Capabilities

- `shared-stages`: which stages are shared, and how their output is kept.

## Impact

- `crates/server`: `coordinator.rs` (finding the copies, submission,
  exchange tickets, dynamic filter registration), `task_manager.rs`.
- `crates/rpc`: one field in `TaskDescriptor`, one output buffer kind.
