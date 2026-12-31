## ADDED Requirements

### Requirement: Kafka catalog entries
`[[catalogs]]` entries SHALL accept `type = "kafka"` with the fields listed by the
`kafka-connector` capability. The password SHALL be read from `password` or,
overriding it, `ARNEB_CATALOG_<NAME>_PASSWORD`. The effective non-secret settings
of each mounted catalog SHALL be logged. The manage API SHALL validate and
redact `kafka` catalog specs as it does `mysql` ones, and SHALL treat a change of
`sasl_mechanism` as a change of destination: a stored password is not reused.

#### Scenario: `sasl_mechanism` on another type
- **WHEN** a `mysql` entry sets `sasl_mechanism`
- **THEN** the catalog is refused with an error naming the catalog and the field
