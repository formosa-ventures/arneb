# Hive partition pruning before source registration

Implementation for [#638](https://github.com/formosa-ventures/arneb/issues/638)
based on `ec6b526`.

## Where the cost occurs

1. [Hive catalog](../../../crates/hive/src/catalog.rs) fetches partition
   values and locations from HMS. The table provider encodes them in
   `props::PARTITIONS` on the logical scan.
2. The [engine](../../../crates/engine/src/pipeline.rs) registers sources
   after logical optimization. [Workers](../../../crates/server/src/task_manager.rs)
   also create sources from the properties in their fragments.
3. [HiveDataSource::open_partitions](../../../crates/hive/src/datasource.rs)
   lists each registered location before building the split list. By the
   time `scan` sees `ScanContext::skip_filters`, the listing cost is sunk.

Pruning inside `scan` cannot shrink the serialized plan. Filtering only
inside the factory leaves every worker to repeat the decision. Make the
decision once in the optimized logical plan before registration.

## Plan rewrite

Both [ordinary execution](../../../crates/engine/src/pipeline.rs) and
[streaming reads](../../../crates/engine/src/read_query.rs) build an
`execution_context` from an optimized plan. At the start of
`register_data_sources`, the engine prunes that execution's plan in place.
Registration, physical planning and fragment serialization then see the
same properties. Catalog metadata remains unchanged.

1. Count scan occurrences by the exact registration key (`table.to_string()`)
   across the whole plan, including expression subqueries and both sides of
   joins and set operations. Counting and registration both use
   `table_scans`. Expression subplans participate in the count but keep
   scan-time filtering.
2. Only prune a key occurring once. Two scans of the same table share a
   source today. With `ds = 'A'` on one side and `ds = 'B'` on the other,
   the last registration could otherwise hide rows from the first. Keep
   both full arrays in this case. Each scan still applies its own filters.
3. Collect filters above a scan through column-only projections. Reuse
   [ScanPath](../../../crates/planner/src/pushdown.rs) to resolve filter
   column indices against the table schema. Dynamic filter annotations
   remain on the scan.
   Stop at computed projections, limits, joins and other operators. Visit
   their children independently without carrying predicates across them.
4. Call [ConnectorFactory::prune_scan](../../../crates/connectors/src/traits.rs)
   with the scan path. The default implementation returns no changes.
   Hive returns just the updated partition property when entries were
   removed. The engine merges that property into the original scan.

## Hive decision

Registered Hive partitions carry both the partition column count and
the partition array. Directory discovery and redirects lack this pair.
Format and transactional checks stay in source creation. An explicit
empty array means zero registered partitions and prevents discovery.

Decode once. For each entry, use the trailing partition columns and
`typed_partition_values` with the same Hive NULL marker and conversions
as `open_partitions`. Build [ConstantColumns](../../../crates/execution/src/constant_columns.rs)
at the first partition index. Pass the mapped predicates in `skip_filters`
with empty dynamic domains. Drop the entry only when `rule_out` proves
that no row can pass. A false or SQL NULL predicate excludes the entry.
An unknown evaluation keeps it. For AND one impossible conjunct suffices.
For OR both sides must be impossible.

Preserve entry order, raw values, custom locations, duplicate entries and
all unrelated properties. On malformed metadata or conversion failure,
abandon the rewrite for that scan and let the existing source path handle
it. This preserves the current behavior for empty directories where type
conversion is skipped. A successfully excluded directory will no longer
be contacted, so its listing failures will no longer fail the query.
Errors for retained locations must still surface.

Encode an all-pruned result as `[]`. Keep the existing single empty scan
partition and projected schema. Retain each FilterExec and the scan-time
check for late join domains. Workers consume the array verbatim. With
unchanged storage, the existing sorted listing and split assignment apply
to the same retained locations on every node.

## Cost and observability

For N registered partitions and K retained, each source registration
lists K prefixes. The coordinator still fetches and decodes N entries.
The optimization adds evaluation per entry. Avoid decoding when there
is no usable partition predicate, and avoid re-encoding when K equals N.
Keep table statistics unchanged. Uneven partition sizes make K/N an
unreliable estimate of the surviving row fraction.

Both events use the `arneb::profile` target at info level.
`HivePartitionPruning` identifies the table. `HiveScan` includes the
execution partition index. Neither event includes object paths or SQL.

| Event | Fields | Counting rule |
| --- | --- | --- |
| Hive planning | `partitions_total`, `partitions_kept`, `partitions_pruned` | Once per evaluated scan on the planning node, including zero removals |
| Hive scan | `splits_skipped=1` | Once per actual split rejected by the existing scan check, before file access |

Sum split events within an execution attempt. Multiple splits may refer
to one file. Never count a partition removed during planning as a skipped
split or sum planning counts across workers.
