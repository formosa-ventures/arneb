# ClickHouse: TopN pushdown

## Why

"The latest 10 events" over a ClickHouse table reads every row into Arneb, which
keeps ten of them. ClickHouse answers it from the sorted end of the table, or at
least sends ten rows instead of all.

## What changes

- `ORDER BY ... LIMIT` over one table runs in ClickHouse when its keys are
  columns and every filter runs there.
- `topn_pushdown_enabled`, on by default, is accepted for `clickhouse` catalogs.

Results do not change.
