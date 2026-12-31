## ADDED Requirements

### Requirement: MongoDB catalog configuration
A `[[catalogs]]` entry with `type = "mongodb"` SHALL mount a MongoDB deployment as a
read-only catalog. It SHALL require `connection_url` with the scheme `mongodb://`
or `mongodb+srv://` and accept `user`, `password`, `ssl_root_cert`,
`schema_sample_size`, `split_min_rows`, `max_splits`, `max_connections`,
`connect_timeout_secs` and `domain_compaction_threshold`. A `connection_url`
carrying credentials, or an option that is not on the list of allowed ones, SHALL
be refused with an error that does not echo the URL.

#### Scenario: Certificate checks turned off
- **WHEN** the URL has `tlsInsecure=true`
- **THEN** the catalog is refused with an error naming the option

### Requirement: Columns of a collection
The columns SHALL come from the entry of the collection in `_schema` if there is
one, else from a sample of its documents. A field whose sampled values have
types that no column type holds exactly SHALL be a JSON column. All nodes SHALL
use the columns found at planning. The connector SHALL never write.

#### Scenario: Mixed types
- **WHEN** a field is a number in one sampled document and a string in another
- **THEN** its column is JSON and both values are returned

#### Scenario: A value outside the sample
- **WHEN** a query reads a value that does not fit its column
- **THEN** the query fails with an error naming the field and the type found, and no NULL is returned in its place

### Requirement: Pushdown does not change results
Projection, filters, limits and `COUNT(*)` SHALL be sent to the server only
where the result equals that of reading all documents.

#### Scenario: Missing fields and NaN
- **WHEN** a filter with `NOT`, `<>` or `IS NULL` runs over documents with missing fields, nulls and NaN
- **THEN** the rows equal those without pushdown

#### Scenario: A collation
- **WHEN** a collection has a case-insensitive collation and a filter compares a string
- **THEN** only the rows that are equal byte by byte are returned

### Requirement: Parallel reads
A collection of at least twice `split_min_rows` documents SHALL be read in up to
`max_splits` ranges of `_id`, which together hold every document, also when `_id`
has values of several types.

#### Scenario: Ids of several types
- **WHEN** a collection has ObjectId and string ids and is read in ranges
- **THEN** every document is returned once
