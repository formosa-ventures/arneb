## 1. Evidence

- [x] 1.1 Count the equal stages of the 125 benchmark queries, before and after column pruning
- [x] 1.2 Measure the shared parts alone at SF30
- [x] 1.3 Measure the 30 queries at SF30 with sharing off, above an aggregate, and for all equal stages; decide the open point

## 2. Worker

- [x] 2.1 Output buffer that several readers replay, reserved on the pool, with spill
- [x] 2.2 Task descriptor field and tickets
- [x] 2.3 Free the output once all readers are done; failure and cancel reach every reader

## 3. Coordinator

- [x] 3.1 Find equal stages (D1, D2)
- [x] 3.2 Submit one of them; point the readers to it (D4); dynamic filters (D5)

## 4. Acceptance

- [x] 4.1 Distributed tests for the scenarios
- [x] 4.2 SF30: TPC-DS and TPC-H, cell-diff against Trino, time and memory against main
