## 1. Profile scan-time pruning

- [x] Emit a split event on the existing rejection path in `HiveDataSource::scan`.
- [x] Verify planning counts and scan events on a local standalone server
      and a coordinator with two workers, including a dynamic join filter.
- [ ] Capture events with profiling disabled and test multiple rejected
      splits from the same file.

## 2. Prune before source registration

- [x] Share scan discovery for registration and duplicate key detection.
- [x] Reuse the planner's projection mapping and test computed projections,
      reordered columns and scans carrying dynamic filter annotations.
- [x] Merge changed properties from the connector while retaining row filters.
- [x] Exercise ordinary execution and streaming reads with a
      [recording object store](../../../crates/hive/src/scan_tests/pruning.rs).
      Check selective filters, Hive NULLs, no matches, mixed predicates,
      shared sources in unions and scalar subqueries.
- [ ] Add dedicated regression cases for self-joins, LIMIT boundaries,
      repeated parameter bindings and malformed partition metadata.
- [ ] Check retained entry order directly after fragment serialization.

## 3. Verify results and cost

- [x] Run focused library tests, formatting and Clippy for changed crates
      with `--no-deps`.
- [ ] Pass strict workspace Clippy. The baseline triggers
      `clippy::nonminimal_bool` in the execution planner.
- [x] Verify result rows and LIST counts for 365 registered partitions
      per format on local HMS and RustFS. Exercise Parquet and ORC in
      both modes with equality, IN, ranges, IS NULL, OR, casts and joins.
- [x] Update the [Hive guide](../../../docs/connectors/hive.md).
- [ ] Measure serialized plan bytes, planning time and unfiltered overhead
      under comparable cache conditions before claiming a latency improvement.
