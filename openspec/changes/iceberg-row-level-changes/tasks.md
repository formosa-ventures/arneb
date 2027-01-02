## 1. DELETE

- [x] 1.1 Scans with row IDs (D2): trait, Parquet row numbers, Iceberg columns
- [x] 1.2 Planner and engine: `DELETE` as a write of row IDs; privileges
- [x] 1.3 Position delete files and their manifests (D3)
- [x] 1.4 Conflicts (D4)
- [x] 1.5 Tests: conditions, conflicts, partitions, short memory
- [x] 1.6 Smoke script: the same statements in Arneb and Trino, a cluster, turns and races with Trino and Spark, lost answers
- [x] 1.7 Docs

## 2. UPDATE

- [x] 2.1 Parser and planner: `UPDATE t SET ... [WHERE ...]`
- [x] 2.2 One write of deleted and new rows; the additional conflict of D4
- [x] 2.3 Tests, smoke script, docs

## 3. MERGE

- [ ] 3.1 Parser and planner: `MERGE INTO t USING s ON ... WHEN [NOT] MATCHED ...`
- [ ] 3.2 An error when several source rows match one target row
- [ ] 3.3 Tests, smoke script, docs

## 4. Follow-ups

- [ ] 4.1 New files checked against the condition (Q1)
- [ ] 4.2 Whole files dropped (Q2)
