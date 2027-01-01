# Design

**A filter is written in the type of the column it filters.** The join compares
`CAST(l AS T) = CAST(r AS T)`. When neither cast can change a value, `l` and `r`
are equal as numbers exactly when the casts are, so the keys of `r` can be
rewritten as values of `l`'s type (`key_values_for_column`) and compared with the
bare column, which every connector can push. A key `l`'s type cannot hold equals
none of its values and is left out. `join_key_column` decides which casts qualify;
one that can overflow or round does not, because the filter could then hide the
error the cast would raise.

**The producer converts.** It knows both columns. The coordinator only merges
values of one type, and the scan gets values of its own type.

**20,000 DECIMAL values at most**, the limit at which the coordinator stops
merging. With 200,000, as for INTEGER, TPC-H q05, q07 and q18 over Oracle at SF1
became slower: looking up each row in a large set cost more than it saved.

**A join on an exchange is not partitioned a second time.** With a cast key, the
projection that adds the key column made an exchange look like a table scan, so the
join was split again inside the task, and a split join sends no filter. Joins on
plain columns never did that. Joins of two tables in one task are still split.
