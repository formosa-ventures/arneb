# Aggregate and TopN pushdown per mixed-mysql query — SF1 standalone

| Query | Pushed | Statement |
|---|---|---|
| q01 | — | |
| q02 | — | |
| q03 | — | |
| q04 | — | |
| q05 | — | |
| q06 | — | |
| q07 | — | |
| q08 | — | |
| q09 | — | |
| q10 | — | |
| q11 | remote aggregate on `tpch_mixed.supplier` | `` SELECT COUNT(*) FROM `tpch_mixed`.`supplier` `` |
| q12 | — | |
| q13 | — | |
| q14 | — | |
| q15 | — | |
| q16 | — | |
| q17 | — | |
| q18 | — | |
| q19 | — | |
| q20 | remote aggregate on `tpch_mixed.part` | `` SELECT `p_partkey` FROM `tpch_mixed`.`part` WHERE (`p_name` LIKE 'forest%') GROUP BY `p_partkey` `` |
| q21 | — | |
| q22 | — | |
