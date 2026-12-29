# Elasticsearch: aggregate and TopN pushdown

## Why

A `GROUP BY` over an index reads every matching document through a scroll: about
4 seconds per million documents, for an answer of a few rows. Dashboards and
agents ask mostly such questions, and "the latest 10 errors". The servers answer
both from their index in well under a second.

## What changes

- An aggregate over one table runs in the cluster when it is computed exactly:
  `COUNT`, `SUM` and `AVG` of integers, `MIN` and `MAX`, grouped by fields or by
  `date_trunc` of a date.
- `ORDER BY ... LIMIT` over one table is sorted by the cluster.
- `aggregation_pushdown_enabled` and `topn_pushdown_enabled`, both on by default,
  are accepted for these catalogs.

Results do not change. Refs #748.
