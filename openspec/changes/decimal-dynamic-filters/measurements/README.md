# decimal-dynamic-filters — measurements (2027-01-01)

Mixed TPC-H layout at **SF1**: dimensions in Oracle 23.26.4, `orders` and
`lineitem` in Hive on RustFS. Queries: `benchmarks/tpch/queries-mixed-oracle`.

**Host:** 4-core x86-64 Linux container that also runs Oracle, Trino and the
metastore. **Tier:** 2 (local), so the times only compare the two builds.

## Results against Trino 484

`blast_radius_oracle.py --layout mixed-oracle --arneb-host-run --runs 2`

| Mode | Result | Remote queries | With a dynamic filter | Log |
|---|---|---|---|---|
| Standalone | 22/22 | 106 | 42 (0 before) | [gate-sf1.txt](gate-sf1.txt) |
| Coordinator + 2 workers | 22/22 | 104 | 34 (0 before) | [gate-sf1-distributed.txt](gate-sf1-distributed.txt) |

The Oracle connector is #810; these numbers come from that branch with this change.

## Times

Best of 4 runs after a warm-up, in ms. "Before" is the Oracle connector without this
change. Standalone "before" is the lower of two rounds, one on each side of "after".
For two workers both are the lower of two alternating rounds.

| Query | Standalone before | after | 2 workers before | after |
|---|---|---|---|---|
| q02 | 847 | 505 | 448 | 422 |
| q05 | 590 | 599 | 1094 | 1108 |
| q07 | 533 | 520 | 676 | 666 |
| q08 | 1221 | 1368 | | |
| q09 | 3350 | 3315 | 1355 | 1073 |
| q10 | 557 | 541 | | |
| q11 | 764 | 581 | 776 | 467 |
| q15 | 245 | 222 | 251 | 240 |
| q18 | 834 | 819 | 476 | 458 |
| q20 | 768 | 752 | 558 | 559 |
| q21 | 1063 | 979 | 785 | 758 |

q02 and q11 gain: they join a few suppliers with `partsupp` in Oracle. q09 gains
with two workers. The others are within the spread of repeated runs (q08's
median: 1540 and 1358 before, 1544
after). The other queries send few or no filters and were not timed again.
