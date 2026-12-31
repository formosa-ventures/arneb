## Why

Application data often lives in MongoDB, and Arneb could not read it (#743, part
of #629).

## What Changes

- **New crate `crates/mongodb`** (`arneb-mongodb`): `[[catalogs]] type = "mongodb"`,
  read-only. A database is a schema and a collection or view is a table, with
  columns found in a sample of its documents or declared in Trino's `_schema`
  collection. Projection, filters, `LIMIT` and a plain `COUNT(*)` are pushed down,
  and large collections are read in ranges of `_id`.
- **Server**: config, catalog build, validation and redaction for the new type,
  and the field `schema_sample_size`.
- **Local environment and CI**: a `mongodb` compose service, and live tests in the
  CI test job.

Not in this change: writes, pushdown of other aggregates, of
`ORDER BY ... LIMIT` and of `LIKE`, projection of single fields of an object,
and logins other than SCRAM and PLAIN.

## Impact

- New dependency `mongodb`, the official driver in pure Rust with rustls, pinned
  to 3.10: from 3.11 it needs a newer Rust than `rust-version`.
- No change for existing catalogs. The embedded crate does not link the
  connector.
