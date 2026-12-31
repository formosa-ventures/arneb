## ADDED Requirements

### Requirement: Schema registry settings
`kafka` catalogs SHALL accept `schema_registry_url`, `schema_registry_user`,
`schema_registry_password` (overridden by
`ARNEB_CATALOG_<NAME>_SCHEMA_REGISTRY_PASSWORD`) and
`schema_registry_ssl_root_cert`; other types SHALL refuse them. The manage API
SHALL redact the password, and SHALL treat a change of the URL, user or
certificate as a change of destination: a stored password is not reused.

#### Scenario: Credentials in the URL
- **WHEN** `schema_registry_url` carries a user or password
- **THEN** the catalog is refused with an error that does not echo the URL
