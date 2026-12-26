# q02: the pushed five-table join and MySQL's plan for it

The statement Arneb sent for q02's `region ⋈ nation ⋈ supplier ⋈ partsupp ⋈
part` (standalone, `tpch_mixed`), and `EXPLAIN FORMAT=TREE` of it on MySQL
8.4.13. The derived table is merged: the outer filters (`r_name`, `p_size`,
`p_type`, and the dynamic-filter range on `p_partkey`) are applied to the base
tables, and the joins use primary-key lookups.

```sql
SELECT `c1`, `c4`, `c8`, `c9`, `c11`, `c12`, `c17`, `c19`, `c21`, `c23`, `c24` FROM (SELECT `t0`.`r_regionkey` AS `c0`, `t0`.`r_name` AS `c1`, `t0`.`r_comment` AS `c2`, `t1`.`n_nationkey` AS `c3`, `t1`.`n_name` AS `c4`, `t1`.`n_regionkey` AS `c5`, `t1`.`n_comment` AS `c6`, `t2`.`s_suppkey` AS `c7`, `t2`.`s_name` AS `c8`, `t2`.`s_address` AS `c9`, `t2`.`s_nationkey` AS `c10`, `t2`.`s_phone` AS `c11`, `t2`.`s_acctbal` AS `c12`, `t2`.`s_comment` AS `c13`, `t3`.`ps_partkey` AS `c14`, `t3`.`ps_suppkey` AS `c15`, `t3`.`ps_availqty` AS `c16`, `t3`.`ps_supplycost` AS `c17`, `t3`.`ps_comment` AS `c18`, `t4`.`p_partkey` AS `c19`, `t4`.`p_name` AS `c20`, `t4`.`p_mfgr` AS `c21`, `t4`.`p_brand` AS `c22`, `t4`.`p_type` AS `c23`, `t4`.`p_size` AS `c24`, `t4`.`p_container` AS `c25`, `t4`.`p_retailprice` AS `c26`, `t4`.`p_comment` AS `c27` FROM `tpch_mixed`.`region` AS `t0` INNER JOIN `tpch_mixed`.`nation` AS `t1` ON `t0`.`r_regionkey` = `t1`.`n_regionkey` INNER JOIN `tpch_mixed`.`supplier` AS `t2` ON `t1`.`n_nationkey` = `t2`.`s_nationkey` INNER JOIN `tpch_mixed`.`partsupp` AS `t3` ON `t2`.`s_suppkey` = `t3`.`ps_suppkey` INNER JOIN `tpch_mixed`.`part` AS `t4` ON `t3`.`ps_partkey` = `t4`.`p_partkey`) AS `j` WHERE (`c1` = 'EUROPE') AND (`c24` = 15) AND (`c23` LIKE '%BRASS') AND (`c19` BETWEEN 2 AND 199999)
```

```text
-> Nested loop inner join  (cost=29953 rows=4.91)
    -> Nested loop inner join  (cost=25530 rows=49.1)
        -> Nested loop inner join  (cost=21108 rows=49.1)
            -> Inner hash join (no condition)  (cost=19994 rows=12.2)
                -> Filter: ((t4.p_size = 15) and (t4.p_type like '%BRASS') and (t4.p_partkey between 2 and 199999))  (cost=19992 rows=1102)
                    -> Index range scan on t4 using PRIMARY over (2 <= p_partkey <= 199999)  (cost=19992 rows=99175)
                -> Hash
                    -> Filter: (t0.r_name = 'EUROPE')  (cost=1.5 rows=1)
                        -> Table scan on t0  (cost=1.5 rows=5)
            -> Index lookup on t3 using PRIMARY (ps_partkey=t4.p_partkey)  (cost=1.01 rows=4.01)
        -> Filter: (t2.s_nationkey is not null)  (cost=1 rows=1)
            -> Single-row index lookup on t2 using PRIMARY (s_suppkey=t3.ps_suppkey)  (cost=1 rows=1)
    -> Filter: (t1.n_regionkey = t0.r_regionkey)  (cost=1 rows=0.1)
        -> Single-row index lookup on t1 using PRIMARY (n_nationkey=t2.s_nationkey)  (cost=1 rows=1)
```
