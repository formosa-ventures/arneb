# MongoDB

Arneb mounts a MongoDB deployment as a **read-only** catalog, so one SQL
statement can join application data with Hive, Iceberg, PostgreSQL or file
tables:

```sql
SELECT c.c_mktsegment, count(*) AS orders
FROM app.shop.orders o
JOIN datalake.tpch.customer c ON o.customer_id = c.c_custkey
WHERE o.created_at >= TIMESTAMP '2026-12-01 00:00:00' AND o.address.city = 'Taipei'
GROUP BY c.c_mktsegment;
```

A database is a schema, and a collection or view is a table. The column list and
filters are sent to the server. Joins, sorts and all aggregates but a plain
`COUNT(*)` run in Arneb.

Tested with MongoDB 6.0, 7.0, 8.0 and 8.2, each as a single server, and with a
replica set of one member over TLS. Larger replica sets, sharded clusters and
MongoDB Atlas have not been tested.

## Configuration

```toml
[[catalogs]]
name = "app"
type = "mongodb"
connection_url = "mongodb://mongo-1.internal:27017,mongo-2.internal:27017/?replicaSet=rs0&tls=true"
user = "arneb"
password = "..."              # or ARNEB_CATALOG_APP_PASSWORD
default_schema = "shop"
# ssl_root_cert = "/etc/arneb/mongo-ca.pem"
# schema_sample_size = 1000
# split_min_rows = 100000
# max_splits = 16
# max_connections = 8
# connect_timeout_secs = 10
# domain_compaction_threshold = 1000
```

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `mongodb://host[:port][,host[:port]...][/?options]` or `mongodb+srv://name[/?options]`. It must **not carry credentials**: a URL with a user or password is refused (and never echoed). |
| `user`, `password` | none | The login, set together. |
| `ssl_root_cert` | Mozilla's CA list | PEM file with the CA certificates to trust when TLS is on. Every node reads its own copy. |
| `schema_sample_size` | `1000` | Documents read to find out a collection's columns, see [Columns](#columns). |
| `split_min_rows` | `100000` | Fewest documents, on average, for each parallel read of a collection. |
| `max_splits` | `16` | Most parallel reads of one collection. |
| `max_connections` | `8` | Connections to each server of the deployment, per catalog **per node**. |
| `connect_timeout_secs` | `10` | How long opening a connection, or finding a server that answers, may take before it fails. |
| `domain_compaction_threshold` | `1000` | An `IN` list or dynamic filter with more values than this is sent as the range of its values. |

These options of the URL are accepted: `appName`, `authMechanism`, `authSource`,
`directConnection`, `heartbeatFrequencyMS`, `loadBalanced`, `localThresholdMS`,
`maxIdleTimeMS`, `maxStalenessSeconds`, `minPoolSize`, `readConcernLevel`,
`readPreference`, `readPreferenceTags`, `replicaSet`, `retryReads`,
`retryWrites`, `serverSelectionTimeoutMS`, `srvMaxHosts`, `srvServiceName`,
`tls` (or `ssl`) and `w`. Any other is an error, in particular those that carry a
secret or turn certificate checks off.

- **TLS** is on with `tls=true`, and always with `mongodb+srv://` unless the URL
  has `tls=false`. The certificate is always checked. `ssl_mode` is an error here.
- **Login**: `authSource` names the database that holds the user, `admin` if it
  is not set. The mechanisms are SCRAM (the default) and `PLAIN`. `PLAIN` sends the
  password to the server; without TLS, Arneb logs a warning.
- To keep load off the primary, add `readPreference=secondaryPreferred`.

The other options of database catalogs (`aggregation_pushdown_enabled`,
`topn_pushdown_enabled`, `join_pushdown_enabled`, `unconstrained_numeric_scale`,
`pool_wait_timeout_secs`) are an error on a `mongodb` catalog.

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`. `<NAME>` is the catalog
name in upper case, with every non-alphanumeric character replaced by `_`.

The catalog is registered on the coordinator **and on every worker**, so every
node needs network access to the deployment. One that cannot be reached at
startup is logged and skipped.

### Privileges

The role `read` on the databases to query is enough:

```js
db.getSiblingDB("admin").createUser({
  user: "arneb", pwd: passwordPrompt(), roles: [{ role: "read", db: "shop" }]
})
```

A user with only the `find` privilege on some collections sees those. Such a
collection is read in one piece, because Arneb cannot ask what kind it is.

## Tables

The databases `admin`, `config` and `local` and the `system.*` collections are
left out. An exact name match is tried first, then a unique case-insensitive one.
A name with characters other than letters, digits and `_` goes in double quotes.

An empty collection has no columns, so a query on it fails, unless they are
[declared](#declaring-columns).

## Columns

A collection does not declare its fields. When a query is planned, Arneb reads
`schema_sample_size` documents, half of them the first by `_id` and half the last,
and makes a column of every field it finds. From a view or a time series
collection it reads the first documents the server returns.

::: warning
A field that is in no document of the sample is not a column, and nothing
tells you so. For collections whose documents differ a lot, raise
`schema_sample_size` or [declare the columns](#declaring-columns).
:::

| BSON type | Arneb |
|---|---|
| Boolean | BOOLEAN |
| Int32, Int64 | BIGINT |
| Double | DOUBLE |
| Decimal128 | DECIMAL(38, *s*), where *s* is the largest number of decimals in the sample |
| String | VARCHAR |
| Binary data (UUIDs too) | VARBINARY |
| Date | TIMESTAMP, in UTC |
| ObjectId | VARCHAR, its 24 lower case hexadecimal digits |
| Object | ROW; `address.city` reads a field of it |
| Array | [ARRAY](/sql/advanced#arrays) |
| anything else | JSON |

**A field whose values have different types is a JSON column.** Nothing is lost,
and the query decides what to do with it:

```sql
SELECT json_extract_scalar(payload, '$.id') FROM app.shop.events;
SELECT CAST(price AS DOUBLE) FROM app.shop.items;
```

The JSON is MongoDB's [relaxed extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/):
plain values are plain JSON, others are objects such as `{"$oid": "65a1..."}` or
`{"$date": "2026-01-01T00:00:00Z"}`.

The exception is numbers. Int32 and Int64 together are BIGINT, integers and
doubles are DOUBLE, and integers and Decimal128 are DECIMAL, as long as every
value stays exact. Doubles and Decimal128 together are JSON.

These are JSON columns too:

- fields that are null, an empty object or missing in the whole sample, and the
  elements of arrays that are always empty;
- objects with more than 256 different fields, whose names are likely data;
- objects and arrays nested more than 16 levels deep.

A missing field is NULL, like one that is null.

### Values that do not fit

A document outside the sample can have a value of another type than its column.
**A query that reads such a value fails** and names the field and the type it
found. It is never turned into NULL or converted with a loss:

```
field 'zip' is read as BIGINT, but a document has a value of type string. Raise
schema_sample_size so that such documents are seen, or declare the field in the
collection _schema (type json holds any value)
```

To find the documents: `db.customers.find({ zip: { $type: "string" } })`.

A whole number stored as a double, as the shell writes `5`, does fit a BIGINT
column. A document that the server leaves out because of a filter is not read, so
the query does not fail on it.

### Declaring columns

Arneb reads the collection `_schema` of a database, in the format that Trino
uses, and never writes it. A collection described there is not sampled:

```js
db._schema.insertOne({
  table: "orders",
  fields: [
    { name: "_id", type: "ObjectId", hidden: true },
    { name: "total", type: "decimal(12,2)" },
    { name: "address", type: "row(city varchar, zip json)" },
    { name: "tags", type: "array(varchar)" }
  ]
})
```

The types are `boolean`, `tinyint`, `smallint`, `integer`, `bigint`, `real`,
`double`, `decimal(p,s)`, `varchar`, `varbinary`, `date`, `timestamp`,
`ObjectId`, `json`, `array(...)` and `row(...)`. Another type is an error. Fields
with `hidden: true` are left out, except `_id`.

Trino writes an entry for every collection it reads, made from one
document. If Trino is or was connected to the same database, Arneb uses these
entries. Delete an entry to have the collection sampled.

## Pushdown

- **Projection**: only the referenced fields are requested. A field whose name
  has a dot or starts with `$` cannot be requested by name, so a query that uses
  one reads whole documents.
- **`COUNT(*)`** over a whole collection is counted by the server. With a
  `WHERE`, Arneb reads the matching documents and counts them.
- **Filters**: `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`,
  `IS [NOT] NULL`, and `AND` / `OR` / `NOT` over them, between a column, or a
  field of a ROW column, and a literal. The server can use its indexes for them.
  Arneb filters the documents again.
- **`LIMIT`** without a filter.
- **Dynamic filters** from hash joins on numbers and dates are sent as filters.
  Joins on text, which includes ObjectIds, have none.

Filters on VARBINARY, JSON and ARRAY columns run in Arneb, except
`IS [NOT] NULL`. So do filters on VARCHAR columns of a collection with a
collation, because the server would compare the strings differently.

To see what is sent, start Arneb with `RUST_LOG=arneb::mongodb=debug`.

## Parallel reads

A collection with at least twice `split_min_rows` documents is read in several
ranges of `_id` at the same time, on all workers. The ranges come from a
random sample of `_id`s, taken when the query is planned. Views, time series
collections and collections with a collation are read in one piece.

## Consistency

A query is not a snapshot. Documents written while it runs may or may not be in
the result, and each parallel read sees its own moment. If the document moves in
the index that the server uses for a filter, it can also be read twice or missed,
as with any MongoDB query.

A cursor that Arneb does not read from for 10 minutes is closed by the server,
and the query fails.

## Limitations

- Read-only: no `INSERT`, `CREATE TABLE` or `DROP TABLE`.
- Two fields of a collection whose names differ only in case cannot be used by
  name: the reference is ambiguous.
- No pushdown of aggregates with `GROUP BY`, of `ORDER BY ... LIMIT` or of
  `LIKE`.
- No login with X.509 certificates, AWS IAM, OIDC or Kerberos.
