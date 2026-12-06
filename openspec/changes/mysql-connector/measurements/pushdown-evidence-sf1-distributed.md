# MySQL pushdown evidence — SF1 distributed (2 workers)

Source logs: w1.log, w2.log.

| Schema | Remote queries | With a string predicate in WHERE |
|---|---|---|
| `tpch_mixed` | 108 | 38 |

Remote queries carrying a dynamic filter (pushed or compacted): 36.

## Distinct statements

- `tpch_mixed.customer` ×4: `` SELECT `c_custkey` FROM `tpch_mixed`.`customer` ``
- `tpch_mixed.customer` ×2: `` SELECT `c_custkey`, `c_mktsegment` FROM `tpch_mixed`.`customer` WHERE (`c_mktsegment` = 'BUILDING') ``
- `tpch_mixed.customer` ×2: `` SELECT `c_custkey`, `c_name` FROM `tpch_mixed`.`customer` ``
- `tpch_mixed.customer` ×2: `` SELECT `c_custkey`, `c_name`, `c_address`, `c_nationkey`, `c_phone`, `c_acctbal` FROM `tpch_mixed`.`customer` ``
- `tpch_mixed.customer` ×2: `` SELECT `c_custkey`, `c_nationkey` FROM `tpch_mixed`.`customer` ``
- `tpch_mixed.customer` ×1: `` SELECT `c_custkey`, `c_nationkey` FROM `tpch_mixed`.`customer` WHERE (`c_nationkey` IN (1, 2, 3, 17, 24)) AND (`c_nationkey` IN (3, 2, 17, 1, 24)) ``
- `tpch_mixed.customer` ×1: `` SELECT `c_custkey`, `c_nationkey` FROM `tpch_mixed`.`customer` WHERE (`c_nationkey` IN (3, 2, 17, 24, 1)) AND (`c_nationkey` IN (17, 2, 1, 3, 24)) ``
- `tpch_mixed.customer` ×2: `` SELECT `c_custkey`, `c_phone`, `c_acctbal` FROM `tpch_mixed`.`customer` ``
- `tpch_mixed.customer` ×2: `` SELECT `c_phone`, `c_acctbal` FROM `tpch_mixed`.`customer` ``
- `tpch_mixed.nation` ×6: `` SELECT `n_nationkey`, `n_name` FROM `tpch_mixed`.`nation` ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_name` FROM `tpch_mixed`.`nation` WHERE ((`n_name` = 'FRANCE') OR (`n_name` = 'GERMANY')) ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_name` FROM `tpch_mixed`.`nation` WHERE ((`n_name` = 'GERMANY') OR (`n_name` = 'FRANCE')) ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_name` FROM `tpch_mixed`.`nation` WHERE (`n_name` = 'CANADA') ``
- `tpch_mixed.nation` ×4: `` SELECT `n_nationkey`, `n_name` FROM `tpch_mixed`.`nation` WHERE (`n_name` = 'GERMANY') ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_name` FROM `tpch_mixed`.`nation` WHERE (`n_name` = 'SAUDI ARABIA') ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_name`, `n_regionkey` FROM `tpch_mixed`.`nation` WHERE (`n_regionkey` IN (2)) AND (`n_regionkey` IN (2)) ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_name`, `n_regionkey` FROM `tpch_mixed`.`nation` WHERE (`n_regionkey` IN (3)) AND (`n_regionkey` IN (3)) ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_regionkey` FROM `tpch_mixed`.`nation` WHERE (`n_regionkey` IN (1)) AND (`n_regionkey` IN (1)) ``
- `tpch_mixed.nation` ×2: `` SELECT `n_nationkey`, `n_regionkey` FROM `tpch_mixed`.`nation` WHERE (`n_regionkey` IN (3)) AND (`n_regionkey` IN (3)) ``
- `tpch_mixed.part` ×2: `` SELECT `p_partkey`, `p_brand`, `p_container` FROM `tpch_mixed`.`part` WHERE (`p_brand` = 'Brand#23') AND (`p_container` = 'MED BOX') ``
- `tpch_mixed.part` ×2: `` SELECT `p_partkey`, `p_brand`, `p_size`, `p_container` FROM `tpch_mixed`.`part` WHERE (`p_size` >= 1) AND (((`p_brand` = 'Brand#12') OR (`p_brand` = 'Brand#23')) OR (`p_brand` = 'Brand#34')) AND (((`p_container` IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')) OR (`p_container` IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK'))) OR (`p_container` IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG'))) AND (( … ``
- `tpch_mixed.part` ×2: `` SELECT `p_partkey`, `p_brand`, `p_type`, `p_size` FROM `tpch_mixed`.`part` WHERE (`p_brand` <> 'Brand#45') AND (`p_type` NOT LIKE 'MEDIUM POLISHED%') AND (`p_size` IN (49, 14, 23, 45, 19, 3, 36, 9)) ``
- `tpch_mixed.part` ×2: `` SELECT `p_partkey`, `p_mfgr`, `p_type`, `p_size` FROM `tpch_mixed`.`part` WHERE (`p_size` = 15) AND (`p_type` LIKE '%BRASS') ``
- `tpch_mixed.part` ×2: `` SELECT `p_partkey`, `p_name` FROM `tpch_mixed`.`part` WHERE (`p_name` LIKE '%green%') ``
- `tpch_mixed.part` ×4: `` SELECT `p_partkey`, `p_name` FROM `tpch_mixed`.`part` WHERE (`p_name` LIKE 'forest%') ``
- `tpch_mixed.part` ×2: `` SELECT `p_partkey`, `p_type` FROM `tpch_mixed`.`part` ``
- `tpch_mixed.part` ×2: `` SELECT `p_partkey`, `p_type` FROM `tpch_mixed`.`part` WHERE (`p_type` = 'ECONOMY ANODIZED STEEL') ``
- `tpch_mixed.partsupp` ×2: `` SELECT `ps_partkey`, `ps_suppkey` FROM `tpch_mixed`.`partsupp` WHERE (`ps_partkey` BETWEEN 4 AND 199998) AND (`ps_partkey` BETWEEN 4 AND 199998) ``
- `tpch_mixed.partsupp` ×2: `` SELECT `ps_partkey`, `ps_suppkey`, `ps_availqty` FROM `tpch_mixed`.`partsupp` ``
- `tpch_mixed.partsupp` ×1: `` SELECT `ps_partkey`, `ps_suppkey`, `ps_availqty`, `ps_supplycost` FROM `tpch_mixed`.`partsupp` WHERE (`ps_suppkey` IN (120, 5973, 9990, 158, 959, 3596, 1276, 4221, 6282, 8634, 4500, 8808, 9040, 7636, 4748, 9338, 3108, 4564, 1108, 7301, 5589, 1153, 7673, 9307, 1323, 1658, 6794, 2525, 2725, 3329, 212, 6776, 9785, 649, 5191, 5272, 4445, 5307, 2937, 2181, 8845, 7828, 3021, 9009, 4358, 623, 2194, 3092, … ``
- `tpch_mixed.partsupp` ×1: `` SELECT `ps_partkey`, `ps_suppkey`, `ps_availqty`, `ps_supplycost` FROM `tpch_mixed`.`partsupp` WHERE (`ps_suppkey` IN (1563, 741, 212, 7224, 1094, 4021, 7244, 5687, 7241, 4529, 1333, 4200, 6317, 8537, 8831, 350, 756, 815, 2324, 5272, 6575, 7297, 7910, 5476, 5810, 8809, 4748, 3343, 3021, 437, 2307, 4064, 7723, 8520, 5973, 6224, 7636, 8823, 8845, 8933, 2159, 1428, 6227, 9422, 9513, 5616, 9694, 2194, … ``
- `tpch_mixed.partsupp` ×2: `` SELECT `ps_partkey`, `ps_suppkey`, `ps_supplycost` FROM `tpch_mixed`.`partsupp` ``
- `tpch_mixed.partsupp` ×1: `` SELECT `ps_partkey`, `ps_suppkey`, `ps_supplycost` FROM `tpch_mixed`.`partsupp` WHERE (`ps_partkey` IN (119667, 26006, 70284, 115497, 33758, 152664, 73205, 32401, 43275, 165887, 106206, 171606, 25655, 150264, 58199, 96210, 128173, 7655, 8607, 4637, 5679, 92985, 57014, 159133, 38744, 177287, 12238, 73322, 191951, 20392, 126164, 17242, 85557, 38692, 59433, 129002, 189250, 11400, 191125, 198189, 1732 … ``
- `tpch_mixed.partsupp` ×1: `` SELECT `ps_partkey`, `ps_suppkey`, `ps_supplycost` FROM `tpch_mixed`.`partsupp` WHERE (`ps_partkey` IN (74590, 73058, 63671, 47193, 70083, 152595, 170003, 123466, 26460, 4191, 32186, 126869, 144871, 165887, 71540, 100605, 182418, 43275, 38744, 81519, 175767, 194834, 102794, 142207, 8363, 171260, 73585, 81285, 35516, 9430, 64902, 76602, 19455, 85098, 96032, 89768, 115285, 108632, 15495, 119076, 141 … ``
- `tpch_mixed.partsupp` ×2: `` SELECT `ps_partkey`, `ps_suppkey`, `ps_supplycost` FROM `tpch_mixed`.`partsupp` WHERE (`ps_suppkey` BETWEEN 7 AND 10000) AND (`ps_suppkey` BETWEEN 7 AND 10000) ``
- `tpch_mixed.partsupp` ×2: `` SELECT `ps_suppkey`, `ps_availqty`, `ps_supplycost` FROM `tpch_mixed`.`partsupp` WHERE (`ps_suppkey` BETWEEN 1 AND 10000) AND (`ps_suppkey` BETWEEN 1 AND 10000) ``
- `tpch_mixed.region` ×2: `` SELECT `r_regionkey`, `r_name` FROM `tpch_mixed`.`region` WHERE (`r_name` = 'AMERICA') ``
- `tpch_mixed.region` ×2: `` SELECT `r_regionkey`, `r_name` FROM `tpch_mixed`.`region` WHERE (`r_name` = 'ASIA') ``
- `tpch_mixed.region` ×4: `` SELECT `r_regionkey`, `r_name` FROM `tpch_mixed`.`region` WHERE (`r_name` = 'EUROPE') ``
- `tpch_mixed.supplier` ×2: `` SELECT `s_suppkey` FROM `tpch_mixed`.`supplier` ``
- `tpch_mixed.supplier` ×2: `` SELECT `s_suppkey`, `s_name`, `s_address`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (3)) AND (`s_nationkey` IN (3)) ``
- `tpch_mixed.supplier` ×1: `` SELECT `s_suppkey`, `s_name`, `s_address`, `s_nationkey`, `s_phone`, `s_acctbal` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (19, 7, 22, 6, 23)) AND (`s_nationkey` IN (6, 19, 22, 23, 7)) ``
- `tpch_mixed.supplier` ×1: `` SELECT `s_suppkey`, `s_name`, `s_address`, `s_nationkey`, `s_phone`, `s_acctbal` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (22, 23, 19, 7, 6)) AND (`s_nationkey` IN (23, 7, 19, 6, 22)) ``
- `tpch_mixed.supplier` ×2: `` SELECT `s_suppkey`, `s_name`, `s_address`, `s_phone` FROM `tpch_mixed`.`supplier` WHERE (`s_suppkey` IN (8449)) AND (`s_suppkey` IN (8449)) ``
- `tpch_mixed.supplier` ×2: `` SELECT `s_suppkey`, `s_name`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (20)) AND (`s_nationkey` IN (20)) ``
- `tpch_mixed.supplier` ×6: `` SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier` ``
- `tpch_mixed.supplier` ×1: `` SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (19, 6, 22, 23, 7)) AND (`s_nationkey` IN (22, 6, 23, 19, 7)) ``
- `tpch_mixed.supplier` ×2: `` SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (7)) AND (`s_nationkey` IN (7)) ``
- `tpch_mixed.supplier` ×1: `` SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (7, 19, 23, 6, 22)) AND (`s_nationkey` IN (6, 23, 19, 22, 7)) ``
- `tpch_mixed.supplier` ×2: `` SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (7, 6)) AND (`s_nationkey` IN (7, 6)) ``
- `tpch_mixed.supplier` ×1: `` SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (8, 9, 21, 12, 18)) AND (`s_nationkey` IN (8, 21, 9, 12, 18)) ``
- `tpch_mixed.supplier` ×1: `` SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier` WHERE (`s_nationkey` IN (9, 8, 18, 21, 12)) AND (`s_nationkey` IN (12, 8, 9, 21, 18)) ``
