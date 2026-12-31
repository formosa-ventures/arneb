# Design

## D1: Decide twice

Whether the server's answer is exact depends partly on the documents: a mapping
does not say whether a field holds several values or long strings. So the search
carries checks, evaluated on the same view of the index:

| Danger | Check |
|---|---|
| several values in a field | values of the field = documents that have it |
| a `text` whose subfield lacks the value: longer than `ignore_above`, or older than the subfield | documents with the `text` field but not its subfield |
| a `keyword` longer than its own `ignore_above` | `_ignored` (Elasticsearch); not pushed on OpenSearch |
| an integer a double cannot hold | largest value × count < 2^53, from `stats` |
| more groups than one answer has | fewer than 10,000 groups |

When one fails, or the server refuses the search, the source plans the same
operation over its own plain scan and runs that. The cost is one search. An
error for a condition Arneb can handle would be worse: the query worked before.

Duplicates of one string in a document count as one value.

## D2: One `composite` search, no paging

`terms` is approximate across shards; `composite` is not. It can be paged, but
each page goes through all documents again, and pages see different states of the
index. Above 10,000 groups Arneb's own aggregation is the better choice.

## D3: Exact filters

A scan's query may match too much. Nothing filters after an aggregate or a limit,
so `translate_exact` gives up where `translate` widens. `NOT` also has to require
that the field exists, because SQL's `NULL <> 1` is not true.

One widening stays: a condition on a `text` field also matches the texts without
the subfield. The check above then sees them, and Arneb computes the operation. A
sorted search carries the same check when it filters or sorts by such a field.

## D4: Distributed

The search APIs used here cannot be split like a scroll. The first partition asks
for the whole answer and the others return nothing (or a zero count). If it has to
be computed in Arneb, one worker reads all slices. That is slower than a
distributed scan for a query with many groups, and correct.

## D5: What TopN leaves out

- `date_nanos` on OpenSearch. With `track_total_hits` off, a sort over several
  shards missed some of the first rows on 2.19 and 3.4, without an error.
  On 3.4 such a search also hung. Elasticsearch 7.17, 8.19 and 9.2 passed 320
  random sorts each, as every other type did on all five servers.
- Fields with `ignore_above`, whose long strings would sort as NULL.
- A missing integer or `date` sorts as the largest or smallest one, and a missing
  `date_nanos` as 1970-01-01 or its last nanosecond. When such a key is in the
  answer, a second search asks for the value closest to it. If a document holds
  that very value, Arneb sorts.
- Several values in a sort field are not checked for: that needs all documents,
  and the point of the sort is not to read them. The docs say so.
