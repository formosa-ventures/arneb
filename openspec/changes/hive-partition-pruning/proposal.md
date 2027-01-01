# Prune registered Hive partitions before listing files

## Why

[Issue #638](https://github.com/formosa-ventures/arneb/issues/638) tracks
partition pruning for Hive Parquet and ORC tables.
[PR #641](https://github.com/formosa-ventures/arneb/pull/641) skips opening
files at scan time. A query for one day still carries every registered
partition in the plan and lists every partition directory during source
registration. The only evidence of a skipped split is a debug log.

## What changes

1. Report skipped scan splits through the existing operator profile.
2. Apply static predicates to registered partition values before source
   registration. Pass the retained entries to local execution and workers
   through the existing scan properties. Report the planning decision once.

For a table with 365 daily partitions and a predicate selecting one day,
the target is one partition prefix listed per source registration and one
entry in the serialized partition array. This is an acceptance target.
Actual request counts depend on pagination and the number of registrations.

## Scope

Keep the full metastore lookup, existing row filters, runtime dynamic filters
and file splitting. Leave directory discovery, Iceberg and Delta redirects,
metastore predicate pushdown and changes to cardinality estimation outside
this change. No new configuration or wire format is required.

See the [design](design.md), [behavioral requirements](specs/hive-data-source/spec.md)
and [implementation tasks](tasks.md).
