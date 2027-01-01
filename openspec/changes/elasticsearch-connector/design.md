# Design

## D1: Not on `arneb-rdbms`

That framework writes SQL and pushes a filter only when the remote answer is
exact. There is no SQL here, and exactness is not needed: the query only has to
match every row Arneb keeps. `query.rs` translates each filter twice over, "rows
where it is true" and "rows where it is false", so `NOT` never turns too many
rows into too few. A conjunct that cannot be sent is left out, and an `AND` with
one side left out is still sent.

## D2: Values from `fields`, not `_source`

`_source` is the text the client sent: `"42"` in a `long`, dates in any format.
The `fields` option returns values as the mapping reads them. It also leaves
some out without saying so, found by testing both servers:

| Case | Server | What is done |
|---|---|---|
| string longer than `ignore_above` | both | read that field from `_source` |
| `_source` disabled | Elasticsearch | the table is refused |
| field excluded from `_source` | both | hidden |
| `constant_keyword` | OpenSearch | the value in the mapping |
| `copy_to` target | OpenSearch | hidden on both |

`ignore_above` can also come from the index settings or the `logsdb` mode.

## D3: What a search does not find

- A value longer than `ignore_above` is not in the index. Elasticsearch lists the
  field in `_ignored`; OpenSearch does not. So `IS NOT NULL` stays local on such
  a field.
- `text` is matched by words. A `keyword` subfield without normalizer stands in.
  Documents from before the subfield was added have nothing in it, so a filter
  on it also asks for documents that have the text and not the subfield.
- A field that one index of an alias lacks can still be in that index's
  documents, if it ignores fields it does not know. Read from `_source`, it is
  not searched.
- A field mapped after its documents were written, and a string longer than an
  earlier `ignore_above`, cannot be told from a field that is not there. Asking
  for "or not in the index" on every filter would read most of a sparse index,
  so this is documented instead. `_update_by_query` repairs the index.
- A normalizer or a second spelling of an address makes `<>` too narrow.
- `-0.0 >= 0` is false in the index and true in SQL.
- An integer outside the field's range is an error 400.
- `bool` nesting (20 on OpenSearch) and clauses (1024) are limited, so chains of
  `OR` are flattened and larger queries are not sent.

## D4: Scroll

Point in time with `search_after` is the newer API, but its endpoints differ
between the two servers and it needs a page's last sort values. Scroll is the
same on both and works with slices. One partition is one slice, at most one per
shard. A document does not change its shard, so slices opened at different moments
neither repeat nor miss one that existed throughout.

An answer can be partial with status 200. Every page is checked for failed
shards and timeouts, and the documents read are compared with the total.

Only the first answer names the scroll. If the scan is dropped while waiting for
it (a `LIMIT` met by another partition), the search still finishes and what it
opened is freed. Without this, each such query left scrolls open for 10 minutes,
out of 500.

## D5: Several values

A mapping does not say whether a field is an array. Guessing from a sample would
make the schema depend on the data. A field is one value unless `_meta.trino`
declares it an array, and a second value is an error, never dropped.

## D6: Objects as dotted columns

Trino reads an object as a `ROW`. Dotted columns let each field be projected and
filtered on its own, and match how both servers name fields.
