## Decisions

### D1: `delta_kernel` plans, Arneb scans

The spike in #634 asked about dependency size, object store sharing and splits.

| Question | Answer |
|---|---|
| Versions | 0.30.1 uses the workspace's Arrow 60 and `object_store` 0.14, and supports Rust 1.88. From 0.31 it needs 1.95; the workspace promises 1.89. So 0.30.1 is pinned |
| Size | About a dozen crates that were not linked before; Arrow, Parquet, `object_store`, `reqwest` are shared |
| Object stores | The engine takes an `ObjectStore`, so it gets the one from `StorageRegistry`, with its credentials and settings |
| Splits | The kernel names files; `parquet_scan` splits them as for Hive and Iceberg |

The kernel can also read the data files. It is not used for that: Arneb's scan
has the splits, filter pushdown, back-pressure and memory accounting.

The kernel's `internal-api` feature is used for the column mapping mode, the
partition columns and the table ID. It is allowed to change between versions,
which the exact pin makes visible.

### D2: The kernel blocks, so it runs on blocking threads

Its calls wait for their reads. They run in `spawn_blocking`, and the requests
on the caller's runtime: a store's pooled connections belong to it, and would
break if a runtime of the engine's own ended.

### D3: The plan carries version and table ID

A worker loads exactly the version the coordinator planned. The ID is compared
too, so a table that was deleted and created again at the same path is an error,
not a mix of both.

The kernel gives the files in log order, which changes when a checkpoint is
written. They are sorted by path, so partition *n* is the same file on every
node.

### D4: One version is remembered per table

Planning finds the latest version (a listing and the last commits). The list of
its files needs the whole checkpoint, so it is kept for as long as the version
and the table ID stay the same.

### D5: What a table cannot do is an error that names it

The kernel refuses unknown reader features. A table that fails to load is
`TableUnreadable`, not missing, so the message reaches the client. It is
registered even if it cannot be read at startup, since each query reads the log
anyway.

### D6: Paths in the log

A path may be absolute (shallow clones). It may name another bucket, but not
another kind of storage: whoever can write a table in a bucket must not be able
to have local files of the server read.

The planner used to report any table that exists but cannot be read as `table
not found`. It now keeps the reason (`PlanError::TableUnreadable`, SQLSTATE
58030), which also helps Iceberg REST tables.
