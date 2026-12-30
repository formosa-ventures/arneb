## Context

The coordinator turns an optimized plan into a tree of stages
(`PlanFragment`), prunes the columns between them, and submits the stages
bottom-up. A stage's tasks register their output on their worker. A
partitioned output is read once per partition. A broadcast output replays
from its first row to any number of consumers.

A `WITH` query leaves no node in the plan: the planner inlines it.

## Decisions

### D1. Compare stages, not `WITH` queries

The copies are found in the pruned stage tree. Two stages are the same when
their type, output partitioning and plan are equal, where a child stage
counts as equal when it is the same stage in this sense, and a dynamic
filter made inside the part counts by its position.

Alternative: keep a `WITH` node through the optimizer. It would have to stop
filters and column pruning at the node, which the copies profit from: q04,
q11 and q74 filter each copy by year, and their shared form is slower (q04:
82 s against 55 s). Comparing stages after the optimizer keeps every such
gain and shares only what is still equal. It also finds equal subqueries
that no `WITH` names.

What has no meaning for the rows does not make stages differ: the numbers of
stages and dynamic filters, the alias of a table, the order of a scan's
properties (a hash map), the place of an expression in the SQL text, and,
with distributed dynamic filters off, the marks of the filters. A first
prototype compared the printed plans and missed these: 33 of the 125
benchmark queries shared stages, against 52 without them (199 and 317 of
1,896 stages not run).

Pruning does not make copies differ: over all 125 benchmark queries the
equal stages before and after it are the same.

### D2. What is not shared

- With distributed dynamic filters on (`ARNEB_DISTRIBUTED_DF`), a stage that
  waits for a filter made outside of it. With them off, as by default, the
  filters named in a plan have no effect and do not count. The copies
  usually wait for different ones (q64: another year per copy), and where the
  filter is the same, the join that makes it may itself read the shared
  stage, which would then wait for its own reader.
- A stage with a volatile function (`random()`, `uuid()`): today each copy
  gives its own values, and a prototype that shared it changed the result of
  a self join on them.

A reader that stops early (`LIMIT`) changes nothing: its stage runs to the
end for the others, and the query does not fail.

### D3. The output is kept, and the producer never waits

Two readers can depend on each other: a join that builds from one copy and
probes with the other reads the second only after the first has ended. A
producer that waits for its slowest reader would hang there. So the producer
never waits for a reader. A batch stays until every reader has read it.

The kept batches are reserved on the query's memory pool. When the pool has
no room, the rest of the partition goes to a spill file, and each reader
reads the file on its own once it is complete.

`arneb-rpc` holds the buffer and cannot use the spill files of
`arneb-execution`, which depends on it. The task that fills the buffer
writes the file and hands the buffer a way to open it, once per reader.

The buffer is freed as a whole, when every reader is done, as a broadcast
output is today. Freeing batch by batch would save memory only when all
readers run side by side.

### D4. Tickets

A stage with `n` output partitions and `r` readers serves the tickets
`reader * n + partition`. For a broadcast output the ticket stays the number
of the consumer task, counted over the consumers of all readers. The plans
of the readers keep their own stage numbers, so two copies read by one stage
stay two inputs.

### D5. Dynamic filters

Filters made and used inside a copy that does not run are not registered:
nobody would report them and nobody waits for them.

### D6. Every equal stage is shared

Not only those above an aggregate. A shared scan or join keeps its output,
where a second scan keeps nothing, so this was measured: 30 TPC-DS queries at
SF30 on two workers, one run each.

| | time | geomean time | geomean memory |
|---|---|---|---|
| off | 776 s | 1 | 1 |
| stages above an aggregate | 576 s | 0.81 | 0.85 |
| all equal stages | 534 s | 0.76 | 0.83 |

All answers were the same. q75 (65 s, 66 s, 38 s), q39, q45 and q95 gain only
in the last form, and no query was slower than 1.06.
