## ADDED Requirements

### Requirement: MongoDB catalog entries
`[[catalogs]]` entries SHALL accept `type = "mongodb"` with the fields listed by the
`mongodb-connector` capability. The password SHALL be read from `password` or,
overriding it, `ARNEB_CATALOG_<NAME>_PASSWORD`. The effective non-secret settings
of each mounted catalog SHALL be logged. The manage API SHALL validate and
redact `mongodb` catalog specs as it does `mysql` ones.

#### Scenario: `schema_sample_size` on another type
- **WHEN** a `mysql` entry sets `schema_sample_size`
- **THEN** the catalog is refused with an error naming the catalog and the field
