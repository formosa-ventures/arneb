## ADDED Requirements

### Requirement: Elasticsearch catalog entries
`[[catalogs]]` entries SHALL accept `type = "elasticsearch"` and `type =
"opensearch"`. A `password` without a `user` SHALL be sent as an API key.
`ARNEB_CATALOG_<NAME>_PASSWORD` SHALL override `password`. The manage API SHALL
validate and redact these specs as it does `clickhouse` ones.

#### Scenario: Private CA
- **WHEN** `ssl_root_cert` names a PEM file and the URL is `https://`
- **THEN** only certificates issued by its CAs are accepted

#### Scenario: Unsupported option
- **WHEN** an entry sets `ssl_mode`
- **THEN** the catalog is refused with an error naming the catalog and the field
