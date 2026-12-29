# Elasticsearch and OpenSearch

Arneb mounts an Elasticsearch or OpenSearch cluster as a **read-only** catalog,
so one SQL statement can join logs and events with Hive, Iceberg, PostgreSQL or
file tables:

```sql
SELECT c.c_mktsegment, count(*) AS errors
FROM logs.default."app-logs" l
JOIN datalake.tpch.customer c ON l.customer_id = c.c_custkey
WHERE l."@timestamp" >= TIMESTAMP '2026-12-01 00:00:00' AND l.level = 'error'
GROUP BY c.c_mktsegment;
```

The column list and filters are sent to the cluster. So are aggregates and
`ORDER BY ... LIMIT` over one table, when the cluster computes exactly what
Arneb would. Joins run in Arneb.

Tested with Elasticsearch 7.17, 8.19 and 9.2, and OpenSearch 2.19 and 3.4.
Elasticsearch before 7.10 is refused.

## Configuration

```toml
[[catalogs]]
name = "logs"
type = "elasticsearch"        # or "opensearch"
connection_url = "https://es.internal:9200"
user = "arneb"
password = "..."              # or ARNEB_CATALOG_LOGS_PASSWORD
# ssl_root_cert = "/etc/arneb/es-ca.pem"
# split_min_rows = 100000
# max_splits = 16
# max_connections = 8
# connect_timeout_secs = 10
# pool_wait_timeout_secs = 60
# domain_compaction_threshold = 1000
# aggregation_pushdown_enabled = true
# topn_pushdown_enabled = true
```

Both types use the same connector, which asks the server what it is.

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `http://host:9200` or `https://host:9200`. It must **not carry credentials**: a URL with a user or password is refused (and never echoed). |
| `user`, `password` | none | Basic authentication. |
| `password` without `user` | none | An Elasticsearch API key, in its encoded form. |
| `ssl_root_cert` | the system's CAs | PEM file with the CA certificates to trust for an `https://` URL. Elasticsearch creates its own CA on first start (`config/certs/http_ca.crt`). Every node reads its own copy. |
| `split_min_rows` | `100000` | Documents per scan partition below which an index is not split further. |
| `max_splits` | `16` | Scan partitions per table at most. Never more than the table has shards. |
| `max_connections` | `8` | Concurrent requests to the cluster, per catalog **per node**. |
| `connect_timeout_secs` | `10` | How long opening one connection may take before it fails. |
| `pool_wait_timeout_secs` | `60` | How long a request waits when all `max_connections` are busy, before the query fails. |
| `domain_compaction_threshold` | `1000` | An `IN` list or dynamic filter with more values than this is sent as the range of its values, or not at all for strings. |
| `aggregation_pushdown_enabled` | `true` | Run eligible aggregates in the cluster. See [Aggregate pushdown](#aggregate-pushdown). |
| `topn_pushdown_enabled` | `true` | Let the cluster sort for `ORDER BY ... LIMIT`. See [TopN pushdown](#topn-pushdown). |

The other options of database catalogs (`join_pushdown_enabled`,
`unconstrained_numeric_scale`, `ssl_mode`) are an error here. The certificate of
an `https://` URL is always checked.

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`. `<NAME>` is the catalog
name in upper case, with every non-alphanumeric character replaced by `_`.

The catalog is registered on the coordinator **and on every worker**, so every
node needs network access to the cluster.

### Privileges

The user or API key needs the cluster privilege `monitor`, and `read` and
`view_index_metadata` on the indices to query. Arneb lists only what they may
see:

```json
POST /_security/api_key
{
  "name": "arneb",
  "role_descriptors": {
    "arneb": {
      "cluster": ["monitor"],
      "indices": [{ "names": ["app-*"], "privileges": ["read", "view_index_metadata"] }]
    }
  }
}
```

## Tables

All tables are in one schema, `default`. Each open index, alias and data stream
is a table; names that start with a dot are left out. Put names with a dash in
double quotes. To read several indices as one table, create an alias: patterns
such as `"app-*"` are not table names.

A table over several indices has the columns of all of them. A field missing
from an index is NULL there, and a field whose type differs between them is
hidden.

## Columns

Columns come from the index mapping. A field inside an object is a column with
a dotted name in double quotes, such as `"host.name"`. `_id` is the last column.

| Mapping type | Arneb |
|---|---|
| `boolean` | BOOLEAN |
| `byte`, `short`, `integer`, `long` | TINYINT, SMALLINT, INTEGER, BIGINT |
| `unsigned_long` | DECIMAL(20,0) |
| `half_float`, `float` | REAL |
| `double`, `scaled_float` | DOUBLE |
| `keyword`, `constant_keyword`, `wildcard`, `text`, `match_only_text` | VARCHAR |
| `ip` | VARCHAR |
| `date` | TIMESTAMP(6), in UTC |
| `date_nanos` | TIMESTAMP(9), in UTC |
| `alias` | the type of its target |

Values are what the mapping makes of a document, not what was sent: `"42"` in a
`long` field is 42, `1.9` is 1, and a value skipped by `ignore_malformed` is
NULL. Strings longer than `ignore_above` are returned in full.

**Other fields are hidden**, and the server logs a warning that names them the
first time the table is used:

- `nested`, `flattened`, `geo_point`, `binary`, ranges, vectors and other types
  not in the table;
- fields that are not in the stored documents: `copy_to` targets, fields
  computed by a script, and fields left out by the mapping's `_source`;
- runtime fields.

An index with `_source` disabled cannot be read. A query on it fails.

### Arrays

A mapping does not tell whether a field holds one value or several. Arneb reads
a field as one value, and a query that meets a document with more fails and
names the field and the document. Declare such a field in the mapping, in the
same way as for Trino, and it becomes an [array](/sql/advanced#arrays) column:

```json
PUT /app-logs/_mapping
{
  "_meta": {
    "trino": {
      "tags": { "isArray": true },
      "http": { "headers": { "isArray": true } }
    }
  }
}
```

An empty array reads as NULL. A filter that runs in the cluster can leave out
the document with several values before Arneb sees it, and then the query does not
fail.

## Pushdown

- **Projection**: only the referenced fields are requested.
- **Filters**: `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`,
  `IS [NOT] NULL`, and `AND` / `OR` / `NOT` over them, between a column and a
  literal. The cluster narrows the documents down and Arneb filters them again.
  Documents from before a mapping change can be missed, see
  [below](#documents-older-than-the-mapping).
- **Dynamic filters** from hash joins are sent in the same way, but only when
  the table is read as one partition and the join compares columns of the same
  type. For a join that keeps few documents of a large index, `max_splits = 1`
  can be much faster than reading all of it in parallel.

Not sent, which costs transfer but never changes a result:

- anything on a `text` field without a `keyword` subfield. With one, as in
  Elasticsearch's default mapping, `=` and `IN` use it. Documents from before
  the subfield was added are sent too, and Arneb filters them;
- `<`, `>` and `LIKE` on strings;
- strings longer than the field's `ignore_above`, and `IS NOT NULL` on a field
  that has one;
- `<>` and `NOT IN` on a `keyword` with a normalizer and on `ip`;
- anything on `half_float`, `float` and `scaled_float`, on arrays, on fields
  with `"index": false` or a `null_value`, and comparisons of a `double` with 0;
- a string with `ignore_above` in an alias or data stream, if one of its indices
  lacks the field and ignores fields it does not know (such as `dynamic: false`);
- function calls and arithmetic, and more than 500 conditions.

To see each search, set `RUST_LOG=arneb::elasticsearch=debug`.

Full-text search (`match`, scores) is not available from SQL. Define an alias
with a filter in the cluster and query that instead.

### Documents older than the mapping

A mapping change does not index the documents already there. Arneb shows their
values, which come from the document itself, but a filter that the cluster runs
does not find them, and an aggregate or a sort that it runs takes them for NULL:

- a field that was mapped after documents with it were written, as in an index
  with `dynamic: false`;
- a string that was longer than `ignore_above` when it was written, after the
  limit was raised or removed.

A search in Elasticsearch misses them in the same way, and the mapping does not
tell that such documents exist. Index them once after the change:

```
POST /my-index/_update_by_query?conflicts=proceed
```

## Aggregate pushdown

An aggregate over one table runs in the cluster when every part of it is in this
table. One search returns the result, instead of all matching documents.

| Arneb | Fields |
|---|---|
| `COUNT(*)`, `COUNT(field)` | every type but arrays |
| `SUM`, `AVG` | `byte`, `short`, `integer`, `long` |
| `MIN`, `MAX` | the same, `double` and `date` |
| `GROUP BY`, `SELECT DISTINCT` | integers, `boolean`, `keyword`, `text` with a `keyword` subfield, `ip`, `date` |
| `GROUP BY date_trunc('day', field)` | `date`, from `'minute'` to `'year'` |

The filters must be ones the cluster applies exactly. Besides those that are not
sent at all, these keep the aggregate in Arneb: any on `ip`, on a `keyword` with a
normalizer, `<>`, `NOT IN` and `IS NULL` on a field with `ignore_above`, and a list
longer than `domain_compaction_threshold`.

Whether the cluster's answer is exact can also depend on the documents, so the
same search checks them. Arneb reads the documents and aggregates them itself when

- a field used in the query holds several values in a matching document;
- a matching document has a string longer than the field's `ignore_above`. (On
  OpenSearch this can only be told for a subfield of `text`. Other fields with
  `ignore_above` are always aggregated in Arneb.);
- a `text` field is used and a document has it from before its `keyword` subfield
  was added, or it is too long for the subfield;
- a sum could pass 2^53, or a `MIN` or `MAX` does. The cluster computes them as
  doubles;
- there are 10,000 groups or more;
- the cluster refuses the search.

The query then costs that one search more than without pushdown.

`SUM` and `AVG` of floating-point fields always run in Arneb, because their last
digits depend on the order of the documents. So do other functions, `DISTINCT`
aggregates and expressions as arguments.

## TopN pushdown

`ORDER BY ... LIMIT n` over one table, without `OFFSET` and with `n` up to 10,000,
is sorted by the cluster when

- the sort keys are integers, `boolean`, `keyword` without `ignore_above` or
  normalizer, `date`, a `double` as the last key, or `date_nanos` on
  Elasticsearch;
- the cluster applies all filters exactly, as for an aggregate. Texts that the
  `keyword` subfield lacks are looked for in the same way.

`text` fields of Elasticsearch's default mapping are sorted in Arneb: their
`keyword` subfield leaves out strings longer than 256. So is `date_nanos` on
OpenSearch, which can miss some of the first rows or not answer at all (seen on
2.19 and 3.4).

A document with several values in a sort field is placed by its smallest or
largest one. If it is among the rows returned, the query fails as described in
[Arrays](#arrays). Otherwise it does not, while sorting in Arneb would.

With `RUST_LOG=arneb::elasticsearch=debug`, `computed in Arneb instead` gives the
reason when a search's answer was not used.

## Reading

A table is read with sliced scrolls: up to one partition per shard, which
workers read in parallel, 1000 documents per page. Each partition sees its slice
as it was when its scroll opened. Documents written while a query starts can be
in one partition's view and not in another's.

A page with failed shards or a timeout fails the query, and so does reading
fewer documents than the cluster counted. Scrolls are freed when a query ends,
is cancelled or needs no more rows. A scroll left unread for 10 minutes ends, and
the query fails. Each partition holds one scroll per shard it reads. The cluster
allows 500 at a time by default (`search.max_open_scroll_context`).

## Limitations

- **Read-only**: `INSERT`, `DELETE` and DDL fail, and nothing is sent to the
  cluster.
- Joins, also between tables of the catalog, run in Arneb.
- One URL per catalog. For several nodes, use a load balancer.
- No AWS request signing (SigV4), so an Amazon OpenSearch domain needs basic
  authentication.
- Metadata is read on each query that references a table, with no cache.

## Local environment

```bash
docker compose up -d --wait elasticsearch opensearch
```

starts Elasticsearch 9.2 on `127.0.0.1:9200` (user `elastic`, password
`arneb-dev`) and OpenSearch 3.4 on `127.0.0.1:9201` (no authentication), both
empty.

```toml
[[catalogs]]
name = "es"
type = "elasticsearch"
connection_url = "http://127.0.0.1:9200"
user = "elastic"
password = "arneb-dev"
```

The connector's integration tests write the indices they need:

```bash
ARNEB_TEST_ELASTICSEARCH_URL=http://127.0.0.1:9200 \
ARNEB_TEST_OPENSEARCH_URL=http://127.0.0.1:9201 \
  cargo test -p arneb-elasticsearch --test live
```
