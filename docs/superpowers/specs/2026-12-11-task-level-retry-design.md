# Task-level retry with exchange spooling (fault tolerance stage 3)

**Date:** 2026-12-11
**Issue:** #248
**Status:** Design accepted with the changes from the #510 review; the
questions it left open were decided there (see "Review decisions" at the
end). Next it becomes an OpenSpec change, and each step of the
implementation plan lands as its own PR.

## Problem

Query retry (`retry_policy = "query"`, P4 stage 2, #184) re-runs a whole
query when one of its workers is lost. On long SF30 queries a single failed
task, from a lost worker or a worker OOM-kill, throws away all the work the
other tasks finished. During SF30 TPC-DS validation, heartbeat loss and
worker OOM each cost a full re-run.

Stage 3 keeps finished work: every exchange is written to durable storage
(spooled), so a failed task is re-run alone, on another worker, reading the
same inputs. This is Trino's `retry-policy=TASK` with an exchange manager
(`exchange.base-directories`).

## Current state (verified on `origin/main`, 61821bc)

Everything below is what the design changes or relies on.

**Scheduling is all-at-once and pipelined.**
`QueryCoordinator::execute_once` (`crates/server/src/coordinator.rs`)
fragments the plan with `PlanFragmenter` (`crates/planner/src/fragment.rs`),
then `execute_child_on_worker` walks the fragment tree bottom-up and submits
every task of every stage before the root plan runs. A task's worker is
`(stage_id * 31 + consumer_k) % workers.len()`. Consumers start reading at
once: `ExchangeClient::fetch_partition` (`crates/rpc/src/exchange_client.rs`)
retries `Unavailable` / `NotFound` until the producer registers its buffer.
Producer and consumer stages therefore overlap. The coordinator does not know
when a task finishes; it only learns about failures (#279/#281:
`TaskFailures`, `first_task_failure`). `TaskStateMachine` and
`StageStateMachine` exist in `crates/scheduler/src/state.rs` but nothing
uses them.

**Exchange output lives only in the producer's memory.**
- Partitioned output is an `OutputBuffer` (`crates/rpc/src/output_buffer.rs`)
  of bounded `mpsc` channels, one per output partition. `do_get`
  (`crates/rpc/src/flight_service.rs`) hands a partition's receiver out once
  (`take_receiver`); a second read gets `AlreadyExists`, and a resume ticket
  (`task:partition:from_row`) on a partitioned buffer is refused ("can't be
  resumed"). A partition can be read exactly once.
- Broadcast output is a `BroadcastOutputBuffer` that keeps every batch in
  memory, so consumers can join late and resume after a broken connection
  (#139). Since #498 the worker frees it once every expected consumer
  (`TaskDescriptor::broadcast_consumers`) has read it to the end
  (`fully_consumed`).
- When a consumer is slow, the producer spills the overflow to a local Arrow
  IPC file and drains it back through the channel (`execute_task` in
  `crates/server/src/task_manager.rs`, `SpillWriter` in
  `crates/execution/src/spill.rs`).
- The worker drops a task's buffer once it is consumed, on `release_query`,
  or after a 600 s ceiling (`handle_task`).

So when a worker dies, the output of every task it ran is gone, finished or
not, and a consumer that read part of a partition can't read it again.

**Failure detection** (P4 stage 1, #171; typed in #500).
`execute_once` races the run against `watch_workers` (it polls
`NodeRegistry::lost_worker` every 500 ms) and against `first_task_failure`.
`attribute_worker_failure` turns a transport error into
`ExecutionError::WorkerLost` and marks the worker dead. A failed
`submit_task` with a transport error is also `WorkerLost`.
`with_query_retry` re-runs the query only on `WorkerLost`, up to
`QueryRetry::max_retries`, with a 1 s doubling delay capped at 10 s, and only
for plans where `LogicalPlan::writes_data()` is false.
`ClusterConfig::query_retry` (`crates/server/src/config.rs`) refuses
`retry_policy = "task"` today ("it needs exchange spooling").

**Storage.** `StorageRegistry` (`crates/connectors/src/storage.rs`) gives an
`Arc<dyn ObjectStore>` for local paths and S3 (`get_store`). GCS and Azure
are refused by `build_store` ("not yet implemented"). Spill files use
`std::env::temp_dir()`, LZ4-compressed Arrow IPC by default
(`ARNEB_SPILL_COMPRESSION`), and are bounded by `ARNEB_SPILL_MIN_FREE_BYTES`
(default 1 GiB) and `ARNEB_SPILL_MAX_BYTES`.

**Dynamic filters.** A join's build side reports its partition's `Domain`
to the coordinator's `DynamicFilterService`
(`crates/scheduler/src/dynamic_filter.rs`). `report_partition` unions
repeated reports of the same partition and ignores reports after the filter
resolved; the merged `Domain` is kept in `resolved`. The coordinator pushes it
to the consumer stage's tasks with `notify_dynamic_filter`; the push targets
are computed once from `stage_results`. `TaskDescriptor::pending_dynamic_filters`
is always sent empty.

**Source determinism.** Iceberg pins its snapshot at planning
(`SNAPSHOT_ID_PROP`, carried in the plan; `crates/iceberg/src/catalog.rs`).
The Hive connector lists a table's files when a task builds its data source
on the worker (`create_data_source` → `list_data_files`,
`crates/hive/src/datasource.rs`). A striped scan task reads every M-th
partition of that listing (`scan_task_count`). PostgreSQL and MySQL splits
read the live table.

## Goals

1. With `retry_policy = "task"`, a read-only distributed query that loses a
   worker (crash, OOM kill, missed heartbeat, broken connection) completes
   by re-running only the tasks that had not finished, on the remaining
   workers, with the same rows as a run without a fault.
2. Work a task finished is never redone because another task failed.
3. Every row of every task output is consumed exactly once, from exactly one
   attempt.
4. `retry_policy = "none"` and `"query"` behave and perform exactly as
   today: spooling is off unless the policy is `task`.
5. The cost of spooling with no failure is measured and reported per tier,
   and spool storage is bounded and cleaned up.

## Non-goals

- Writes. `INSERT`, CTAS, `DELETE` and DDL are never retried (as in #184).
- Coordinator failover. A coordinator crash still fails its queries; the
  spool is not a recovery log.
- Speculative execution (running a second attempt of a slow task).
- Retrying a task that failed deterministically: SQL and data errors, and a
  task refused by the memory pool (`ResourceExhausted`, Q5). A worker that
  is OOM-killed is a different case: it is a `WorkerLost` and is retried.
- A per-session `retry_policy`.
- GCS and Azure spool storage (follows `StorageRegistry`).
- Standalone mode.

## Overview

```
          ┌──────────── coordinator ─────────────┐
          │ task table: (stage, partition) →      │
          │   attempt, worker, state, manifest    │
          └──┬──────────▲──────────────┬──────────┘
   submit    │  commit  │ notify_source_committed
  (attempt)  │  report  │ (winning attempts)
             ▼          │              ▼
   producer task ── writes ──► spool ◄── reads ── consumer task
   (stage 0, p=1,                │                (stage 1, p=0)
    attempt 2)     s3://bucket/prefix/{query}/{stage}/{partition}/{attempt}/
                                 part-{k}/seg-{n}.arrow + _manifest.json
```

1. Each spooled exchange edge is a barrier per input: a consumer reads a
   producer stage's output only after every task of that stage committed.
2. A producer task attempt writes its output partitions as Arrow IPC
   segments under its own attempt prefix, then a manifest, then reports the
   commit to the coordinator.
3. The coordinator accepts the first commit of the task's current attempt
   and tells the consumers which attempt to read. Superseded attempts are
   never read.
4. When a task fails or its worker is lost before it commits, the
   coordinator submits attempt `n+1` on another worker. Committed outputs
   stay in storage, so nothing upstream re-runs.

## Decisions

### D1. The retry unit is a task attempt; spooled edges cut the plan

Every exchange edge is **spooled** unless its consumer may stop reading
early (D11). Spooled edges cut the fragment tree into retry units. In the
common case every edge is spooled and every task is its own unit.

An edge that is not spooled is **streaming**, exactly as today. The stages
joined by streaming edges form a **streaming group**, which is retried as a
whole: any failure inside it re-runs all its tasks, with new attempt numbers,
and the group's consumer starts over (for the coordinator root,
`BatchSink::reset`, as query retry does now).

*Why not stage-level retry* (re-run a whole stage when one task fails): it
is simpler, but the issue's SF30 case is one lost worker among several. With
hash fan-out sized to the cluster, that re-runs work every other worker
already finished. The task table costs little more than a stage table.

### D2. Eligibility

| Case | Behaviour under `task` |
|---|---|
| `plan.writes_data()` | Run once, no retry (as today under `query`). |
| Read-only distributed query | Eligible. All edges spooled except D11's. |
| Edge whose consumer `may_stop_input_early()` (a finite `LIMIT` over a non-blocking chain) | Streaming; producer and consumer stages form a streaming group (D11). |
| Standalone, or a plan with no worker stage | No retry (nothing to retry). |
| Scalar subqueries | Each runs through the same executor, so each is its own run with its own spool prefix, as under `query`. |

**Volatile functions are fine.** `random()` (`is_volatile_function`) makes a
re-run produce other values, but consumers read one attempt whole and never
mix attempts (D5), and no consumer has read an attempt that is later
replaced (D6). So a re-run is just another valid execution of that task.

**Sources must be repeatable per task.** A re-run task must read the rows
the failed attempt would have read. Otherwise rows can be read twice or not
at all across the tasks of a stage. Per connector:

- Registered files, memory tables: repeatable unless the file is replaced
  during the query.
- Iceberg: repeatable; the snapshot travels in the plan.
- Hive: **not repeatable as is.** Each task lists the files itself, and a
  striped task reads every M-th file of its own listing. A file added between
  the listings of two tasks shifts the stride, so a file is read twice or
  skipped. That happens between a failed attempt and its re-run, and also
  between two attempt-0 tasks of the same stage, which all start at once and
  list on their own (a skew that exists today under every policy). The fix
  (step 6) is a **source fingerprint**: a scan task records a digest of its
  data source's partition list (paths, sizes, modification times) in its
  manifest. The **coordinator** compares the fingerprint in every committed
  manifest of a scan stage with the first one it accepted for that stage. On
  a difference it fails the query with a non-retryable "table changed during
  the query" error. One check covers both the attempt-0 skew and re-runs, and
  workers need no fingerprint of their own to compare. Consumers are told a
  stage's winners only after its last task commits (D6), so every manifest
  of the stage has been compared before any row of it is read. The check
  applies under `task` only, and only to spooled scan stages, since only
  they write manifests; a scan stage feeding a streaming edge (D11) is
  re-run as a whole group and is not checked in v1. Pinning the listing in the
  plan, as Iceberg pins its snapshot, is left for later (Q4).
- PostgreSQL and MySQL: each split reads the live table on its own
  connection, so there is no snapshot across splits even today. A re-run
  widens the time window but adds no new kind of anomaly. They stay eligible
  (Q4); the user guide says so.

### D3. Spool location and storage

- One spool root per cluster, set on the coordinator:
  `[cluster] exchange_spool_path` (D14), a URI `StorageUri::parse` accepts:
  `s3://bucket/prefix` or an absolute local path.
- **Every node must be able to read what every other node wrote.** S3 (or
  MinIO/RustFS) meets this. A local path is valid only on a filesystem shared
  by all nodes (NFS, a single-host test cluster). A spool on a worker's own
  disk would die with the worker, which defeats goal 1 (see Alternatives).
- Credentials come from each node's existing `[storage.s3]`; nothing new on
  the wire. The coordinator sends the full attempt prefix in the task
  descriptor, so workers need no spool setting of their own.
- At startup, with `task`, the coordinator writes and deletes a probe object
  under the root and refuses to start if it can't. Each worker checks that it
  can read and write its first task's prefix. A worker that can't fails that
  task with a non-retryable error naming `exchange_spool_path` and
  `[storage.s3]`.
- Crate layout: a new crate `crates/spool` (`arneb-spool`) that depends only
  on `arneb-common`, `arrow` and `object_store`. `arneb-execution` (under its
  `distributed` feature) and `arneb-server` use it. It takes an
  `Arc<dyn ObjectStore>`, which `arneb-server` builds with
  `StorageRegistry::get_store`, because `arneb-connectors` already depends on
  `arneb-execution` and the reader can't depend back on it.

### D4. Spool format

Layout, under the root:

```
{query_id}/{stage_id}/{partition_id}/{attempt}/
    part-{k}/seg-{n}.arrow     one self-contained Arrow IPC stream per segment
    _manifest.json             written last; its presence is the commit
```

- **Segments, not one file per partition.** A task with `P` output
  partitions keeps one write buffer per partition. When a buffer reaches
  `exchange_spool_segment_bytes` (default 8 MiB) it is encoded and written as
  one object with a single `put`, which is atomic on both `LocalFileSystem`
  and S3. There are no multipart uploads and no partial objects. With
  `max_hash_partitions` partitions and 8 MiB each, a task's write buffers can
  get large. They are reserved against the query pool (D12), and under
  pressure the largest buffer is flushed early as a smaller segment.
- **Encoding and upload are separate steps.** Several pumpers share one
  writer, so the writer never awaits a `put` while the caller holds it.
  `write` buffers a batch and, when the buffer is full, encodes it and hands
  back a pending segment; the budget is checked at that point, so a segment
  over budget is never uploaded. The pumper uploads the segment without the
  writer, then records it with `commit_segment`. One partition's slow upload
  therefore holds up no other partition. `finish` refuses to write the
  manifest while a segment is pending, and uploads the last segments a few
  at a time. Simple callers use `write_and_upload`, which does all three
  inline.
- Compression: LZ4 IPC body compression, as for spill. Not a knob in v1.
- Empty partitions write no segment; the manifest lists them with zero rows.
- Manifest: query, stage, partition, attempt, the output schema fingerprint,
  and per output partition the ordered segment list with each segment's
  rows, bytes and CRC-32C. It also carries the source fingerprint (D2) and
  the totals. The checksum is optional in the JSON, so it needs no format
  version bump; the writer always sets it.
- Readers trust only the manifest. They never list prefixes, so stray
  segments from a dead attempt are invisible. Each segment's bytes,
  checksum and rows are checked as it is read, and the partition's rows at
  the end. A mismatch (a truncated, missing or corrupt segment) is a
  retryable failure of the reading task.

### D5. Attempt IDs, commit and exactly-once

- `TaskDescriptor` gets `attempt: u32` (`#[serde(default)]`, 0) and
  `spool: Option<SpoolTarget>` (attempt prefix, segment size, byte budget).
  The worker's buffer key becomes `{query_id}.{task_id}.{attempt}` for
  attempts after the first, so two attempts on one worker never collide.
  `TaskFailureReport` carries the attempt.
- A new Flight action, `report_task_committed`, goes from worker to
  coordinator after the manifest is written. It carries the task, the
  attempt, the manifest path and its totals. It is sent the way
  `report_task_failure` is (#279), but it is not best-effort: the worker
  retries it until the coordinator answers or the query is cancelled.
- The coordinator keeps a **task table** per run: for each
  `(stage, partition)` the current attempt, its worker, its state
  (`TaskStateMachine`: Planned → Running → Finished/Failed), the attempts
  used, and the winning manifest. This finally uses the state machines in
  `crates/scheduler/src/state.rs`; the table lives in `arneb-scheduler`, next
  to them.
- **Exactly-once rule:** a commit is accepted only if it names the task's
  *current* attempt and the task has no winner yet. The coordinator answers
  any other commit with `superseded`, and that attempt's files are garbage.
  For a scan stage, accepting a commit also runs the source fingerprint
  check (D2), which can fail the query instead.
  Consumers are only ever told the winning attempt (D6), and read only the
  files its manifest lists. v1 runs one live attempt per task, so only a
  zombie races a winner: an attempt whose worker was declared lost but is
  still running (a network partition).
- A consumer that read part of a winning attempt and then failed re-reads
  it from the start in its own next attempt. That is safe because its own
  output is per attempt too.

### D6. How consumers read: spool versus live buffers

- **Spooled edges read only from the spool.** A spooled producer does not
  create an `OutputBuffer` or `BroadcastOutputBuffer`; its pumpers write to
  the spool writer. The physical planner
  (`crates/execution/src/planner.rs`, the `ExchangeNode` arm that builds
  `ExchangeExec`) builds a new `SpooledExchangeExec` for a spooled source. It
  reads `(stage, producer partition, output partition)` from the producer's
  winning manifest, one segment at a time, with one segment prefetched.
  Reads go to the object store, not to the producer worker, so a producer
  that died after committing costs nothing.
- **Barrier per input, not per stage.** Stages are still all submitted up
  front, as today. Each `SpooledExchangeExec` waits until its source stage
  commits. The coordinator pushes `notify_source_committed` (query, stage,
  the winning `(partition, attempt, manifest)` list) to the consumer stage's
  tasks when the last task of the source stage commits. This mirrors
  `notify_dynamic_filter`, routed on the worker to a per-task collector (as
  `TaskManager::route_notify` does for filters). A task submitted after its
  sources committed, such as a re-run, gets the list inline in its
  descriptor. A hash join therefore waits only for its build-side stage
  before building, and only for its probe-side stage before probing.
- **The coordinator root** reads spooled edges the same way (the
  coordinator has the same `[storage]`).
- **Streaming edges** (D11) keep `ExchangeExec` and the live buffers
  unchanged.

*Trade-off: barrier versus pipelining.* Today a consumer starts processing
the first batch a producer emits. Under the barrier it starts only after the
whole producer stage has committed. That loses the overlap between stages,
and the cost grows with the number of stages on the critical path. Keeping
pipelining would mean consumers read uncommitted output. Then a failed
producer would also force a re-run of every consumer that had read from it
(and of their consumers in turn), which brings back the whole-query re-runs
this design exists to avoid, plus row-level dedup across attempts. Trino's
fault-tolerant execution takes the same barrier for the same reason. The
per-input barrier keeps the one overlap that matters most, a join building
while its probe side is still scanning. The cost is measured in the
Performance section; Q2 accepts it for an opt-in policy, measured in step 9
first.

### D7. Coordinator scheduling changes

- `QueryCoordinator::execute` and `execute_into` pick the path from the
  policy. `task` runs a new `execute_with_task_retry`, which does **not**
  wrap `with_query_retry`: one retry layer per query, so attempts don't
  multiply. There is no fallback from `task` to `query`: when a task runs out
  of attempts the query fails (Q6).
- Dispatch is as today (all stages, bottom-up, `execute_child_on_worker`).
  Each descriptor carries `attempt = 0` and its `SpoolTarget`, and every task
  starts as Running in the task table.
- The run's `select!` changes. A lost worker or a task failure no longer
  ends the run. Instead:
  1. **Lost worker** (`watch_workers` → `LostWorker`; `attribute_worker_failure`;
     a transport-failed `submit_task`): every task of this run on that worker
     that has not committed is marked Failed. Committed tasks on it keep their
     winners.
  2. **Task failure report** (`first_task_failure`, generalised to a stream of
     reports for this run): retryable if its class is retryable (below).
     Otherwise the query fails as today.
  3. For each failed task: if it has attempts left
     (`task_retry_attempts`), submit attempt `n+1` after the backoff, else
     fail the query with the last error and log `failing query: task
     retries used up`.
- **Placement of a re-run.** Choose the active, schedulable worker
  (`NodeRegistry::schedule_workers`, so cordoned, draining and suspect
  workers are excluded) that holds the fewest running tasks of this query,
  excluding every worker an earlier attempt of this task failed on. If that
  excludes all of them, use the least-loaded worker anyway. A re-run gets its
  descriptor rebuilt: committed sources inline (D6), resolved dynamic filters
  inline (D9), and a fresh attempt prefix.
- **Backoff** reuses `QueryRetry`'s shape: 1 s, doubling, 10 s cap,
  counted per task. A worker loss usually fails several tasks at once, and
  they are re-submitted together after one delay.
- **What counts as retryable:** `WorkerLost` (always); a new
  `FailureClass::Retryable` in `crates/rpc/src/task_error.rs` for spool I/O
  errors (object store timeouts, throttling, a manifest/row-count mismatch)
  and for a transport break on a streaming edge. Data errors, SQL errors,
  `ResourceExhausted`, cancels and timeouts are not (Q5). A source
  fingerprint mismatch (D2) is not either.
- **When the query ends** (success, failure, cancel, timeout or drop),
  `CancelGuard` still cancels or releases on every worker that had a task.
  It now also covers re-run workers, because the guard's worker list grows as
  tasks are placed. The spool is then cleaned up (D13).
- `statement_timeout` still bounds the whole query, all attempts included.
- **Drain (G4) gets cheaper.** A draining worker's tasks no longer need
  their consumers to finish, only to commit, because the data is in the
  spool. If `drain_timeout_secs` passes first, the tasks still running fail
  as for a lost worker and are re-run elsewhere instead of failing the query.
  The drain bookkeeping (`InFlightGuard`) is unchanged in v1. Exiting at
  commit rather than at query end is a follow-up.

### D8. Failure detection is reused, not rebuilt

No new detector. `watch_workers`, the heartbeat-timeout-then-probe path
(#293), `attribute_worker_failure` and `ExecutionError::WorkerLost` (#500)
already say which worker was lost and why; under `task` they feed the task
table instead of ending the run. A worker OOM kill shows up as a crash or a
broken connection, so it is a `WorkerLost` like any other. One consequence:
a hung worker is still detected only after `heartbeat_timeout_secs` plus the
probe (about 15 s with the defaults). Its tasks are re-run from that point,
not from the hang.

### D9. Dynamic filters

- **Producers re-run.** A re-run join build reports again. `report_partition`
  unions it and ignores reports after the filter resolved. A deterministic
  build reports the same `Domain`, and a volatile one reports a domain that
  is still correct for the attempt whose rows the join will read. No service
  change.
- **Consumers re-run.** A re-run probe-side scan must not wait for a filter
  that resolved long ago. The coordinator seeds `pending_dynamic_filters`
  (sent empty today) from the service's `resolved` domains. The push targets
  for unresolved filters are looked up in the task table when the push
  happens, not frozen from `stage_results`, so a consumer that moved to
  another worker still gets the push.
- **Mixed attempts are safe.** A probe attempt that ran without the filter
  (it timed out waiting) and one that ran with it give different rows, but
  only rows the join would drop. Consumers read one attempt whole (D5), so
  either is correct.
- **Timing changes.** A filter now resolves only after the build-side
  *stage commits*, which is later than today's first-streamed-batch overlap.
  More probe scans may hit their filter wait timeout and run unfiltered, and
  then spool more bytes. This is the biggest performance risk on TPC-DS star
  joins. It is measured specifically (Performance, Tier 2/3). Scheduling
  build-side stages first is a follow-up if it hurts.

### D10. Broadcast

A spooled broadcast producer writes one output partition. Every consumer
task reads the whole manifest, so no `BroadcastOutputBuffer` is allocated:
the build stays out of worker memory, and #498's consumer counting and the
600 s ceiling don't apply to it. The spool is **not** freed when every
consumer has read it once. A consumer re-run may need it again, so it lives
until its consumer stages commit (D13). The cost moves to storage reads:
`N` consumer tasks read the build `N` times from the object store. That is
fine at the broadcast threshold (`broadcast_max_build_bytes`). A
worker-local read cache is a later optimisation.

### D11. TopN, LIMIT and early termination

- `TopN` (`Limit` over `Sort`) and a `Limit` over any blocking operator read
  their input to the end (`LogicalPlan::drains_input_to_eof`), so their
  edges are spooled like any other.
- An edge whose consumer root `may_stop_input_early()` (the same check that
  sets `must_drain` today) is **streaming**. Spooling it would make the
  producer write its whole output before a `LIMIT 10` could read a row. In
  practice this is almost always the coordinator root of `SELECT … LIMIT n`
  over a scan or filter chain. The producer stage and the root form a
  streaming group (D1): a failure re-runs that stage, and the root resets its
  sink. Its own inputs, if any, are spooled, so the re-run reads them from
  storage.
- Cancelling producers once a `LIMIT` is satisfied (`release_query`) is
  unchanged.

### D12. Memory accounting and spill

- **Write side.** The spool writer's per-partition buffers are reserved
  against the task's `query_pool` (`TaskManager::query_pool`, which also
  enforces `query_max_memory_per_node`). They replace the `OutputBuffer`
  channel reservations (`OutputReservationGuard`) and the in-flight budget
  for spooled edges. The writer keeps its buffered bytes as a running total,
  so the pumper can check it after every `write` for free. An encoded
  segment stays reserved until its upload is committed. If a reservation is
  refused, the writer flushes its largest buffer as a smaller segment. It
  fails with `ResourceExhausted` only if a single batch can't be reserved.
- **Read side.** A `SpooledExchangeExec` holds at most the segment being
  decoded plus one prefetched segment. A consumer reading `M` producers
  through `UnionAllExec` shares a per-task fetch semaphore, so its read
  memory stays bounded as `M` grows. The bytes are reserved against the query
  pool, as `ExchangeExec`'s output is today. `coalesce_stream` still applies.
- **Exchange spill goes away on spooled edges.** The producer never blocks
  on a slow consumer, so the overflow `SpillWriter` path in `execute_task`
  runs only for streaming edges.
- **Operator spill is unchanged.** A local spool root shares the disk with
  spill. The spool writer applies the same free-space floor
  (`ARNEB_SPILL_MIN_FREE_BYTES`) when the root is a local path, so the spool
  can't fill the disk operators need to spill to.

### D13. Lifecycle, cleanup and quotas

- **End of query.** After the run ends, however it ended, the coordinator
  deletes the `{query_id}/` prefix in the background (list + delete). A
  failure is logged and counted, never returned to the client.
- **Early release.** Once every consumer stage of a stage has committed, no
  re-run can need that stage's output, so its prefix is deleted then. This
  bounds a long query's peak spool to about two stage layers instead of
  everything it wrote.
- **Losing attempts.** A superseded attempt's prefix is deleted when it is
  superseded, best-effort. A zombie may still write afterwards, which is
  covered by the end-of-query delete and the sweep.
- **Orphans.** A coordinator crash leaves prefixes behind. At startup, and
  then hourly, the coordinator sweeps the spool root: it deletes each
  `{query_id}/` prefix whose newest object is older than
  `exchange_spool_orphan_ttl_secs` (default 24 h) and that is not a running
  query. On S3, the docs also recommend a lifecycle rule on the prefix as a
  backstop.
- **Quota.** `exchange_spool_max_query_bytes` caps a query's live spool
  bytes (default none, like `ARNEB_SPILL_MAX_BYTES`). Each `SpoolTarget`
  carries the query's remaining budget when the task is dispatched, and the
  worker fails the task with a non-retryable `ResourceExhausted`
  (`exchange spool limit`) if it would pass it. The coordinator re-checks the
  total at each commit. Tasks running at the same time can together pass the
  limit by at most their in-flight writes, so the docs call it a soft limit.
  A cluster-wide byte cap is left to the storage (bucket quota, filesystem
  size).

### D14. Configuration

Following `docs/guide/configuration.md`: each knob is an `ARNEB_*` variable
and a `[cluster]` field (env > file > default), read on the coordinator,
validated at startup (a bad value is an error, not a silent default), and
logged with its effective value on `arneb::config`.

| Field | Env | Default | Meaning |
|---|---|---|---|
| `retry_policy` | `ARNEB_RETRY_POLICY` | `none` | Gains `task`. `task` requires `exchange_spool_path`; without it, startup fails naming both. |
| `task_retry_attempts` | `ARNEB_TASK_RETRY_ATTEMPTS` | `4` | Most re-runs of one task (Trino's `task-retry-attempts-per-task` default). At least 1. |
| `exchange_spool_path` | `ARNEB_EXCHANGE_SPOOL_PATH` | — | Spool root, `s3://bucket/prefix` or a shared absolute path (D3). |
| `exchange_spool_segment_bytes` | `ARNEB_EXCHANGE_SPOOL_SEGMENT_BYTES` | `8388608` | Target segment size (D4). At least 1 MiB. |
| `exchange_spool_max_query_bytes` | `ARNEB_EXCHANGE_SPOOL_MAX_QUERY_BYTES` | none | Soft per-query cap on live spool bytes (D13). `0` means none. |
| `exchange_spool_orphan_ttl_secs` | `ARNEB_EXCHANGE_SPOOL_ORPHAN_TTL_SECS` | `86400` | Age after which the sweep deletes a leftover query prefix. |

`query_retry_attempts` keeps applying to `query` only. Workers need no new
setting beyond the `[storage.s3]` they already have for Hive. The Helm chart
gains the spool path and docs on the S3 credentials every pod needs. The
fields live in `[cluster]`, next to `retry_policy`, not in a new table (Q6).
`exchange_spool_path` has no default, not even for single-host clusters:
with `task` and no path, startup fails (Q7).

### D15. Observability

Metrics on `/metrics` (`crates/common/src/metrics.rs`). The worker-side
counters are reported to the coordinator in the commit and failure reports,
since workers have no `/metrics`:

- `arneb_task_retries_total{reason="worker_lost"|"task_failed"}`. The
  existing `arneb_query_retries_total` keeps counting `query`-policy re-runs
  only.
- `arneb_exchange_spool_bytes_written_total`,
  `arneb_exchange_spool_bytes_read_total`.
- `arneb_exchange_spool_live_bytes` (gauge: committed bytes of running
  queries not yet deleted).
- `arneb_exchange_spool_cleanup_failures_total`.
- `arneb_exchange_spool_commit_wait_seconds` (histogram: dispatch to commit
  per stage, to see the barrier's cost).

Per query: the query history and `system.runtime.queries` gain
`task_retries` and `spooled_bytes`. `EXPLAIN` marks each edge `[spooled]`
or `[streaming]`.

Log events:
- On `arneb::cluster`:
  - `retrying task after worker loss` and `retrying task after failure`
    (warn: query, task, attempt, worker, error, delay).
  - `failing query: task retries used up` (warn).
  - `failing query: table changed during the query` (warn: query, stage,
    task, both fingerprints).
  - `ignoring commit from a superseded attempt` (info).
  - `task attempt committed` (debug: rows, bytes, segments, write ms).
- On `arneb::exchange`:
  - `spool read mismatch` (warn).
  - `spool cleanup failed` (warn) and `orphaned spool swept` (info, with
    prefixes and bytes).

Per the `CLAUDE.md` rule for new instrumentation, all of these are checked
to emit *and be captured* on the Tier 2 stack before any Tier 3 run.

## Alternatives considered

- **Pipelined spooling** (write to the spool and stream live at the same
  time). Rejected for v1: consumers would read uncommitted data, so a
  producer failure cascades to its consumers (D6).
- **Spool on the producer worker's disk, served over Flight, with
  lineage re-runs** (Spark-style: re-run a lost committed producer when a
  consumer needs it). It needs no shared storage and keeps reads local. But
  a worker loss then re-runs every committed task on that worker plus their
  inputs' lineage. That is close to a stage re-run in the SF30 case the issue
  describes, and it makes the scheduler recursive. Worth revisiting as a
  "no S3" mode if a deployment needs one (Q1).
- **Stage-level retry.** Simpler, but it redoes the finished tasks of the
  failed stage (D1).
- **Keep `query` retry and only make it cheaper.** It doesn't address the
  issue: the work lost is the whole query.

## Performance cost and how to measure it

Spooling adds, on every spooled edge with no failure:
1. encoding, LZ4 and the `put` of every intermediate byte;
2. the `get`, decompression and decoding on the reading side;
3. the lost overlap between stages (D6), plus later dynamic filters (D9).

Cross-fragment column pruning (`prune_fragment_tree`) already keeps
inter-stage bytes small, so (1) and (2) scale with exchange volume, not
input volume. (3) is the unknown, so each tier reports it separately.

**Tier 1 (local `cargo`): correctness and gates.**
- Spool round-trip, manifest, superseded-attempt and quota tests in
  `arneb-spool`.
- `retry_policy = "task"` with no fault returns byte-identical results to
  `none` on the in-process cluster harness (`Cluster` in
  `coordinator.rs` tests), with a `LocalFileSystem` spool in a temp dir.
- Fault tests that kill or fail a task mid-stage and check that the
  results are identical, that the number of task submissions is exactly the
  original plus the failed tasks' re-runs, and that the root is never re-run
  unless it is in a streaming group.

**Tier 2 (local distributed SF1/SF10, RustFS from `docker compose` as the
spool): plumbing and correctness.**
- TPC-H 22/22 and TPC-DS 103/103 cell-identical at SF1 with `task`.
  TPC-H mixed-layout 22/22 at SF1 (PostgreSQL scans stay eligible).
- `fault_injection.sh` gains `RETRY=task`. It kills, then pauses, a worker
  during SF10 q09 and checks that the query completes with the no-fault
  rows, that `retrying task after worker loss` was logged once per lost
  task, that `arneb_task_retries_total` matches, and that the spool prefix is
  gone afterwards.
- `concurrency_soak.sh` with `task`: zero failures, and no live spool bytes
  left after the rounds.
- Every metric and log event of D15 is emitted and captured, with the
  `RUST_LOG` target and field names the Tier 3 harness will grep for.
- Plumbing-only overhead numbers: latency, spooled bytes and filter
  arrival per query, `task` vs `none`. Not used as final numbers.

**Tier 3 (remote SF30): final numbers only.**
- No-fault overhead: all 22 TPC-H and all 103 TPC-DS queries, `task` vs
  `none`. The barrier cost grows with the number of stages on the critical
  path, so the deep multi-stage TPC-DS queries are where it shows, and they
  are also the queries compared against Trino. Report the latency ratio,
  peak worker memory, spooled bytes and filter arrival per query, with the
  spool on S3-compatible storage near the cluster.
- Fault recovery: kill one worker at about 70% of a long query's runtime.
  Compare time-to-result under `task`, `query`, and a no-fault run.
- The full-22 TPC-H cell-diff under `task`.
- The bar for recommending `task` in the production checklist (Q3): median
  no-fault ratio ≤ 1.3×, worst query ≤ 2×, and recovery from a worker lost
  at 70% faster than under `query`. Below the bar, `task` stays documented
  as opt-in only.

## Implementation plan

Each step is one PR with its own tests. Steps 1–4 change no behaviour, and
`task` stays refused by config until step 7.

1. **`arneb-spool` crate.** `SpoolWriter` (per-partition buffers, segments,
   LZ4 IPC, byte accounting, budget, encoding separate from upload),
   `SpoolReader` (manifest-driven, prefetch of one, row-count and CRC-32C
   checks) and `Manifest`.
   *Tests:* round-trip on `InMemory` and `LocalFileSystem`; many partitions,
   with some empty; segment rollover; a missing manifest reads as "not
   committed"; segments not in the manifest are ignored; a truncated segment
   is a retryable mismatch; a segment with other content fails its
   checksum; the budget is refused past the limit; schema fingerprint
   mismatch; uploads of several partitions sharing one writer run
   concurrently.
2. **Attempts on the wire.** `TaskDescriptor::attempt` and `spool`
   (serde defaults), `TaskFailureReport` attempt, the
   `report_task_committed` action, `FailureClass::Retryable`, and the buffer
   key with the attempt.
   *Tests:* an old descriptor decodes to attempt 0 with no spool; the key
   format; the class survives the Flight round trip (as the existing
   `task_error` tests do for memory limits).
3. **Worker writes spooled output.** `execute_task` sends pumpers to a
   shared `SpoolWriter` when `descriptor.spool` is set (each pumper uploads
   the segments its writes return, outside the writer's lock), writes the
   manifest, then
   reports the commit; reservations go against `query_pool`; the local-root
   free-space floor applies.
   *Tests:* a `TaskManager` unit test with an `InMemory` store sees the
   manifest and the commit report; a failing pumper leaves no manifest; a
   cancel stops writing; reservations return to zero.
4. **Spooled reads.** `SpooledExchangeExec` in `arneb-execution`; the
   per-task source collector and the `notify_source_committed` action;
   physical planning picks the operator for spooled `stage_results` entries.
   *Tests:* the reader waits until notified and reads only the winning
   attempt; an inline source list needs no notify; the fetch semaphore bounds
   memory with many producers; the coordinator root reads a spooled edge.
5. **Coordinator spooled execution, no retry yet.** The task table in
   `arneb-scheduler` (using `TaskStateMachine`), spooled dispatch, commit
   handling, the source-committed push, streaming groups for D11 edges,
   end-of-query delete, and `[spooled]` in `EXPLAIN`. Selected by a
   constructor the tests use (`QueryCoordinator::with_task_retry`); config
   still refuses `task`.
   *Tests:* no-fault byte-identical results on the in-process cluster,
   including broadcast, M×N hash, `LIMIT` over a scan (streaming), TopN
   (spooled) and a scalar subquery; the prefix is deleted at the end and on
   cancel.
6. **Source fingerprint.** Scans record their partition-list digest in the
   manifest; the coordinator compares every committed manifest of a scan
   stage with the first one it accepted for that stage (D2).
   *Tests:* a Hive table on `InMemory` storage gains a file between two
   attempt-0 tasks of one stage → non-retryable "table changed during the
   query"; the same between an attempt and its re-run → the same error; an
   unchanged table re-runs cleanly; Iceberg, PostgreSQL and MySQL scans are
   unaffected.
7. **Task re-runs.** Failure handling in the run loop (D7), placement,
   backoff, superseded commits, filter seeding and push re-targeting (D9),
   streaming-group re-runs with `BatchSink::reset`, and the config accepting
   `task` with the D14 knobs. Docs: `distributed.md` (a "Task retry"
   section), `configuration.md`, and the production checklist (`task` listed
   as opt-in until step 9 shows it meets the Q3 bar).
   *Tests:* the in-process cluster kills one worker mid-stage. Only its
   uncommitted tasks re-run, results are identical, and committed tasks on the
   dead worker are not re-run. Also: a zombie commit is ignored; retries run
   out → the last error, with no `query`-level re-run; a data error and a
   `ResourceExhausted` task are not retried; a re-run probe gets the
   resolved filter inline; config parsing tests mirroring the existing
   `retry_policy` ones, including `task` without `exchange_spool_path`
   failing startup and the knobs read from `[cluster]`. Tier 2 `fault_injection.sh RETRY=task`.
8. **Lifecycle, quota and observability.** Early release per stage, the
   superseded-attempt delete, the orphan sweep, the per-query quota, D15
   metrics, log events, query-history columns, and `observability.md`.
   *Tests:* the sweep deletes only old, non-running prefixes; the quota fails
   with the spool-limit error; metrics render. Tier 2 capture check.
9. **Measurement.** Tier 2 plumbing numbers, then the Tier 3 runs (all of
   TPC-H and TPC-DS). Results go into this document's progress notes and are
   checked against the Q3 bar, which decides whether the production
   checklist recommends `task`. Any follow-up (build-first scheduling, a
   broadcast read cache, the per-query policy under Q2) becomes its own
   issue.

## Risks

- **No-fault slowdown from the barrier and from later dynamic filters**
  (D6, D9). This is why the policy is opt-in, and why Tier 3 measures it
  against the Q3 bar before the checklist recommends `task`.
- **Object-store request volume.** Small segments times many partitions
  times many tasks can mean many requests. The segment size and early
  release bound it; Tier 2 counts requests.
- **Zombie attempts writing after the query ends.** The prefix may come
  back after the end-of-query delete. The sweep and the S3 lifecycle rule
  catch it.
- **Hive tables changing mid-query** now fail a `task` query that would have
  silently read an inconsistent set before. That is arguably a fix, but it
  is a visible change (D2).
- **A retried task that OOM-kills its new worker too** costs one worker per
  attempt. Placement prefers the least-loaded worker and attempts are
  capped (`task_retry_attempts`); an OOM kill is a `WorkerLost`, so it is
  retried (Q5).

## Review decisions

These were the open questions of the first draft. They were decided in the
#510 review (bochengyang). The sections above refer to them as Q1–Q7 and
follow them.

- **Q1. Shared storage only.** Yes for v1. The kind acceptance run in CI and
  the SF30 host both have RustFS, and a Helm deployment that reads from S3
  already has a bucket to point at. A worker-local spool with lineage
  re-runs can come later if a deployment needs it (Alternatives).
- **Q2. Barrier cost.** Acceptable for an opt-in policy. Step 9 measures it
  first; build-first stage scheduling follows only if the numbers call for
  it.
  *Future direction, not part of this design:* since `task` costs time on
  every run and pays off only on long queries, the policy could be chosen
  per query. `estimated_bytes` in `crates/planner/src/cost.rs` already
  drives the fragmenter's broadcast decision; summing the estimated scan
  and exchange bytes and using `task` above a threshold (set from the step 9
  numbers) would leave short queries on `query`, with no spool cost. A
  cheaper complement is to run a query that failed under `query` again under
  `task`, so a worker that keeps getting OOM-killed does not cost a second
  full run. Each run would still have one retry layer, chosen before it
  starts (D7); the complement goes from `query` to `task` between runs and
  is not a fallback inside a `task` run.
- **Q3. Acceptance threshold.** The bar for recommending `task` in the
  production checklist: at SF30, median no-fault ratio ≤ 1.3×, worst query
  ≤ 2× (`task` vs `none`), and recovery from a worker lost at 70% of the
  runtime faster than under `query` (Performance, Tier 3).
- **Q4. Mutable sources.** Fail with "table changed during the query" in v1,
  using the coordinator's fingerprint check over every committed manifest
  of a scan stage (D2), which also catches skew between attempt-0 tasks.
  Pinning the listing in the plan can come later. PostgreSQL and MySQL
  scans stay eligible.
- **Q5. Memory-limit failures.** `ResourceExhausted` is not retried in v1. A
  pool refusal means an operator that does not spill asked for more than
  the limit, and the same task on another worker hits the same limit (#513
  lists such cases at SF30). An OOM-killed worker is still a `WorkerLost`
  and is retried (D7, D8).
- **Q6. Config home and fallback.** The knobs go in `[cluster]`, next to
  `retry_policy` (D14). No fallback to `query` when task retries run out
  (D7).
- **Q7. Default spool path.** None. With `task`, startup fails without
  `exchange_spool_path` (D14).

## References

- `docs/superpowers/specs/2026-10-16-phase3-roadmap-design.md`: P4 stages 1
  and 2; task retry listed out of scope for Phase 3.
- `openspec/changes/archive/2026-10-22-fault-tolerance-fail-clean`, and
  `openspec/changes/archive/2026-10-26-query-retry` (D1–D4 of query retry).
- `docs/guide/distributed.md`: "When a worker fails", "Query retry".
- #139 (exchange stream resume), #181/#498 (broadcast buffer release),
  #279/#281 (task failure reports), #293 (liveness probe), #500 (typed
  `WorkerLost`).
- Trino: `retry-policy=TASK`, `task-retry-attempts-per-task`, exchange
  manager `exchange.base-directories`.
