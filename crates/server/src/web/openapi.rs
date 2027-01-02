//! The OpenAPI 3.1 description of `/api/v2`, served at
//! `GET /api/v2/openapi.json` and checked in at `docs/public/openapi.json`.
//!
//! The document is written here by hand rather than derived from the
//! handlers: most `/api/v2` handlers read their body as raw bytes (so every
//! malformed body gets the error envelope) and many results are assembled
//! from several types or with `serde_json::json!`, so there are few route
//! types to derive from. Drift is caught by the tests below instead:
//!
//! - every route the `/api/v2` router registers (read from the route
//!   functions' source) is in the document, and every operation in the
//!   document is answered by the real router (not its fallback, not `405`);
//! - a session against the real router covers every operation, and each
//!   JSON body it gets back validates against the document's schema for
//!   that operation and status. Response objects are closed
//!   (`additionalProperties: false`), so a new field fails until it is
//!   described here;
//! - the query parameters are those of the handlers' structs, and the
//!   handlers keep to the documented defaults, minimums and maximums;
//! - `docs/public/openapi.json` is this document (regenerate it with
//!   `ARNEB_BLESS_OPENAPI=1 cargo test -p arneb-server openapi`).

use std::sync::OnceLock;

use arneb_protocol::agent::discovery;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use serde_json::{json, Map, Value};

use super::{audit, catalogs, manage, users, workers};

/// `GET /api/v2/openapi.json`: the document, with this server's version.
pub(super) async fn openapi_json() -> Response {
    static BODY: OnceLock<String> = OnceLock::new();
    let body = BODY.get_or_init(|| {
        serde_json::to_string_pretty(&spec()).expect("the OpenAPI document serializes")
    });
    ([(header::CONTENT_TYPE, "application/json")], body.as_str()).into_response()
}

fn schema_ref(name: &str) -> Value {
    json!({ "$ref": format!("#/components/schemas/{name}") })
}

fn string() -> Value {
    json!({"type": "string"})
}

fn int() -> Value {
    json!({"type": "integer", "minimum": 0})
}

fn boolean() -> Value {
    json!({"type": "boolean"})
}

fn array(items: Value) -> Value {
    json!({"type": "array", "items": items})
}

fn strings() -> Value {
    array(string())
}

/// `schema` or `null`.
fn nullable(schema: Value) -> Value {
    match schema.get("type") {
        Some(Value::String(t)) if schema.get("$ref").is_none() => {
            let mut schema = schema.clone();
            schema["type"] = json!([t, "null"]);
            schema
        }
        _ => json!({"anyOf": [schema, {"type": "null"}]}),
    }
}

/// `schema` with a description.
fn doc(mut schema: Value, description: &str) -> Value {
    schema["description"] = json!(description);
    schema
}

fn enumeration(values: &[&str]) -> Value {
    json!({"type": "string", "enum": values})
}

/// A closed object: every property in `required`, unless listed in
/// `optional`.
fn object(properties: Value, optional: &[&str]) -> Value {
    let required: Vec<&String> = properties
        .as_object()
        .expect("properties is an object")
        .keys()
        .filter(|k| !optional.contains(&k.as_str()))
        .collect();
    json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    })
}

/// A request body object: unknown fields are ignored unless `closed`.
fn request(properties: Value, required: &[&str], closed: bool) -> Value {
    let mut schema = json!({
        "type": "object",
        "properties": properties,
        "required": required,
    });
    if closed {
        schema["additionalProperties"] = json!(false);
    }
    schema
}

/// The manage envelope with `result` of schema `result`.
fn manage_outcome(result: &str) -> Value {
    let mut schema = object(
        json!({
            "dry_run": boolean(),
            "action": doc(string(), "The action name, such as `query.cancel`."),
            "target": doc(string(), "What the action acts on."),
            "summary": doc(string(), "What the call does (dry run) or did, in one sentence."),
            "changed": doc(boolean(), "False for a no-op."),
            "warning": doc(nullable(string()), "A side effect worth knowing, or null."),
            "result": doc(schema_ref(result), "The action's result; absent on a dry run."),
        }),
        &["result"],
    );
    schema["description"] = json!(format!(
        "The manage envelope (`200` on dry and real runs); `result` is a `{result}`."
    ));
    schema
}

/// The union of `groups`' properties (one `json!` would hit the macro
/// recursion limit).
fn merge<const N: usize>(groups: [Value; N]) -> Value {
    let mut all = Map::new();
    for group in groups {
        let Value::Object(group) = group else {
            unreachable!("schema groups are objects")
        };
        all.extend(group);
    }
    Value::Object(all)
}

fn schemas() -> Value {
    let error_codes = [
        "unauthenticated",
        "forbidden",
        "not_found",
        "invalid_argument",
        "auth_disabled",
        "overloaded",
        "internal",
        "syntax_error",
        "catalog_not_found",
        "schema_not_found",
        "table_not_found",
        "column_not_found",
        "function_not_found",
        "type_mismatch",
        "not_supported",
        "query_failed",
        "exceeded_memory",
        "exceeded_time",
        "exceeded_scan_budget",
        "cancelled",
        "manage_requires_auth",
        "audit_unavailable",
        "auth_provider_unavailable",
        "conflict",
    ];
    let statement_error_codes = [
        "syntax_error",
        "catalog_not_found",
        "schema_not_found",
        "table_not_found",
        "column_not_found",
        "function_not_found",
        "type_mismatch",
        "not_supported",
        "query_failed",
        "exceeded_memory",
        "exceeded_time",
        "exceeded_scan_budget",
        "cancelled",
        "forbidden",
        "audit_unavailable",
        "overloaded",
        "invalid_argument",
        "not_found",
        "internal",
    ];
    let query_states = [
        "Queued",
        "Planning",
        "Starting",
        "Running",
        "Finishing",
        "Finished",
        "Failed",
        "Cancelled",
    ];
    let catalog_spec = json!({
        "type": "object",
        "description": "A `[[catalogs]]` entry as JSON. A field that is not a `[[catalogs]]` \
            field, at any depth, is `invalid_argument`. Secrets read `\"<redacted>\"` in \
            every answer; in a `PUT`, a field left as `\"<redacted>\"` keeps the stored secret.",
        "properties": {
            "name": doc(string(), "1-63 characters of `a-z 0-9 _`, starting with a letter (create)."),
            "type": doc(string(), "`hive` (HMS or Glue), `iceberg` (needs `uri`), `postgresql`, `mysql`, `clickhouse`, `sqlserver`, `oracle`, `kafka`, `mongodb`, `elasticsearch` or `opensearch` (need `connection_url`)."),
            "metastore": doc(string(), "hms (default, needs metastore_uri) or glue (needs region)"),
            "region": string(),
            "catalog_id": string(),
            "endpoint": doc(string(), "Glue API endpoint override"),
            "metastore_uri": string(),
            "uri": doc(string(), "`iceberg`: base URL of the REST catalog, without `/v1`."),
            "warehouse": string(),
            "oauth2_server_uri": string(),
            "oauth2_scope": string(),
            "writes_enabled": doc(boolean(), "`iceberg` and HMS-backed `hive`: allow writes to the catalog's Iceberg tables (default `false`)."),
            "default_schema": string(),
            "storage": {"type": "object"},
            "connection_url": string(),
            "user": string(),
            "password": string(),
            "max_connections": int(),
            "split_min_rows": int(),
            "max_splits": int(),
            "aggregation_pushdown_enabled": boolean(),
            "topn_pushdown_enabled": boolean(),
            "ssl_mode": doc(string(), "`postgresql`, `mysql`, `sqlserver`, `kafka`: `disable` (default for `kafka`), `prefer` (default for the others, not for `kafka`), `require`, `verify-ca` (`postgresql` and `kafka` only) or `verify-full`. `oracle`: `disable` (default) or `verify-full`."),
            "ssl_root_cert": doc(string(), "`postgresql`, `mysql`, `sqlserver`, `oracle`, `kafka`: PEM file, on every node, with the CA certificates that `verify-ca` and `verify-full` trust instead of the system's (`sqlserver` and `oracle`: besides them)."),
            "schema_sample_size": doc(int(), "`mongodb`: documents read to find out a collection's columns (default 1000)."),
            "sasl_mechanism": doc(string(), "`kafka`: how `user` authenticates: `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`."),
            "schema_registry_url": doc(string(), "`kafka`: base URLs of the schema registry, separated by commas; the fields of Avro and Protobuf messages become columns."),
            "schema_registry_user": doc(string(), "`kafka`: user for the schema registry."),
            "schema_registry_password": doc(string(), "`kafka`: password for the schema registry. Responses show `\"<redacted>\"`."),
            "schema_registry_ssl_root_cert": doc(string(), "`kafka`: PEM file, on every node, with the CA certificates trusted for the schema registry instead of the system's."),
            "snapshot_isolation_enabled": doc(boolean(), "`sqlserver`: read under `SNAPSHOT` isolation when the database allows it (default `true`)."),
        },
        "required": ["name", "type"],
    });

    merge([
        json!({
            "Error": object(json!({
                "code": schema_ref("ErrorCode"),
                "message": string(),
                "hint": doc(nullable(string()), "What to do next; null when there is nothing to add."),
                "location": schema_ref("SqlLocation"),
                "candidates": doc(strings(), "The nearest existing names."),
            }), &["location", "candidates"]),
            "ErrorEnvelope": object(json!({"error": schema_ref("Error")}), &[]),
            "ErrorCode": doc(enumeration(&error_codes),
                "unauthenticated 401; forbidden and manage_requires_auth 403; not_found and \
                 catalog/schema/table_not_found 404; invalid_argument 400 (405 for a wrong method); \
                 auth_disabled, conflict and cancelled 409; overloaded (Retry-After: 1), \
                 audit_unavailable and auth_provider_unavailable (Retry-After: 5) 503; internal 500; \
                 the other querying codes 400."),
            "SqlLocation": object(json!({"line": int(), "column": int()}), &[]),

            "Health": object(json!({
                "status": enumeration(&["ok"]),
                "version": string(),
                "auth": enumeration(&["none", "password"]),
            }), &[]),
            "Info": object(json!({"version": string(), "uptime_secs": int(), "role": string()}), &[]),
            "LoginRequest": request(json!({"user": string(), "password": string()}), &["user", "password"], false),
            "Session": object(json!({
                "token": doc(string(), "A session token, `arneb_s_…`."),
                "expires_ms": doc(int(), "Milliseconds since the Unix epoch."),
            }), &[]),
            "WhoAmI": object(json!({
                "user": string(),
                "via": enumeration(&["token", "session", "basic", "oauth", "unauthenticated"]),
                "privileges": object(json!({"observe": boolean(), "manage": boolean()}), &[]),
            }), &[]),
            "IssueTokenRequest": request(json!({
                "name": doc(nullable(json!({"type": "string", "maxLength": 128})), "At most 128 characters."),
                "expires_in_days": nullable(json!({"type": "integer", "minimum": 1, "maximum": 3650})),
                "read_only": doc(boolean(), "The token may read what its user may, and change nothing, on every protocol (default false)."),
            }), &[], false),
            "IssuedToken": object(json!({
                "token": doc(string(), "The plaintext token, shown once."),
                "id": doc(string(), "16 lowercase hex characters."),
                "name": nullable(string()),
                "created_ms": int(),
                "expires_ms": nullable(int()),
                "read_only": boolean(),
                "persistent": doc(boolean(), "Present (false) only when the state is in memory."),
                "hint": string(),
            }), &["persistent", "hint"]),
            "Token": object(json!({
                "id": string(),
                "name": nullable(string()),
                "created_ms": int(),
                "expires_ms": nullable(int()),
                "read_only": boolean(),
            }), &[]),
            "TokenList": object(json!({"tokens": array(schema_ref("Token"))}), &[]),
        }),
        json!({
            "Query": object(json!({
                "query_id": string(),
                "state": enumeration(&query_states),
                "sql": string(),
                "error": nullable(string()),
                "source": doc(string(), "The protocol that submitted it: `pgwire`, `trino`, `api`, ..."),
                "user": nullable(string()),
                "created_ms": int(),
                "elapsed_ms": int(),
                "rows": nullable(int()),
                "tags": doc(schema_ref("QueryTags"), "The client's query tags; absent when it sent none."),
            }), &["tags"]),
            "QueryList": object(json!({"queries": array(schema_ref("Query"))}), &[]),
            "KillResult": object(json!({
                "query_id": string(),
                "owner": nullable(string()),
                "state_before": doc(string(), "Lowercase query state."),
                "state": doc(string(), "Lowercase query state, or `ended` when it left the history."),
            }), &[]),
            "QueryCancelOutcome": manage_outcome("KillResult"),
            "Cluster": object(json!({
                "worker_count": int(),
                "role": string(),
                "running_queries": int(),
                "queued_queries": int(),
                "max_running_queries": doc(int(), "0 means unlimited."),
                "max_queued_queries": int(),
            }), &[]),
            "ClusterWorker": object(json!({
                "worker_id": string(),
                "address": string(),
                "alive": boolean(),
                "max_splits": int(),
                "last_heartbeat_secs_ago": int(),
                "version": string(),
                "state": enumeration(&["active", "draining"]),
                "scheduling": enumeration(&["schedulable", "cordoned", "draining", "drained"]),
            }), &[]),
            "Worker": object(json!({
                "worker_id": string(),
                "address": nullable(string()),
                "registered": boolean(),
                "alive": boolean(),
                "suspect": boolean(),
                "version": nullable(string()),
                "state": enumeration(&["active", "draining", "unknown"]),
                "scheduling": enumeration(&["schedulable", "cordoned", "draining", "drained"]),
                "running_queries": int(),
                "cordoned_since_ms": nullable(int()),
                "cordoned_by": nullable(string()),
                "last_heartbeat_secs_ago": nullable(int()),
            }), &[]),
            "WorkerList": object(json!({"workers": array(schema_ref("Worker")), "truncated": boolean()}), &[]),
            "WorkerOutcome": manage_outcome("Worker"),
        }),
        json!({
            "Admission": object(json!({
                "max_running_queries": doc(int(), "0 means unlimited."),
                "max_queued_queries": int(),
                "running_queries": int(),
                "queued_queries": int(),
                "source": enumeration(&["config", "state"]),
            }), &[]),
            "AdmissionUpdate": {
                "type": "object",
                "properties": {"max_running_queries": int(), "max_queued_queries": int()},
                "minProperties": 1,
                "additionalProperties": false,
            },
            "AdmissionOutcome": manage_outcome("Admission"),

            "AuditOutcome": {
                "anyOf": [
                    enumeration(&["ok", "pending", "interrupted"]),
                    object(json!({"error": doc(string(), "The error code the call returned.")}), &[]),
                ],
            },
            "AuditEntry": object(json!({
                "seq": int(),
                "time_ms": int(),
                "intent_seq": doc(int(), "On a completion entry: the seq of its intent."),
                "user": string(),
                "via": string(),
                "action": string(),
                "target": string(),
                "parameters": {},
                "outcome": schema_ref("AuditOutcome"),
            }), &["intent_seq"]),
            "AuditPage": object(json!({
                "entries": array(schema_ref("AuditEntry")),
                "next_cursor": nullable(int()),
                "truncated": boolean(),
                "persistent": boolean(),
                "writable": boolean(),
                "scope": enumeration(&["all", "own"]),
            }), &[]),
        }),
        json!({
            "AccessRules": object(json!({
                "rules": doc(nullable(json!({"type": "object"})), "The rules file as JSON, or null when there are none."),
                "from_config": boolean(),
            }), &[]),
            "AccessRulesFile": doc(json!({"type": "object"}), "A whole access rules file as JSON."),
            "AccessRulesOutcome": manage_outcome("AccessRules"),

            "User": object(json!({"name": string(), "from_config": boolean(), "tokens": int()}), &[]),
            "UserList": object(json!({"users": array(schema_ref("User")), "truncated": boolean()}), &[]),
            "CreateUserRequest": request(json!({
                "name": json!({"type": "string", "pattern": "^[A-Za-z0-9_.@-]{1,64}$"}),
                "password": json!({"type": "string", "minLength": 8, "maxLength": 1024}),
            }), &["name", "password"], true),
            "PasswordRequest": request(json!({
                "password": json!({"type": "string", "minLength": 8, "maxLength": 1024}),
            }), &["password"], true),
            "PasswordChanged": object(json!({
                "user": schema_ref("User"),
                "revoked_tokens": int(),
                "detached": boolean(),
                "sessions_ended": int(),
            }), &[]),
            "UserDeleted": object(json!({
                "name": string(),
                "revoked_tokens": int(),
                "tombstoned": boolean(),
                "sessions_ended": int(),
            }), &[]),
            "UserTokens": object(json!({
                "user": string(),
                "tokens": array(schema_ref("Token")),
                "truncated": boolean(),
            }), &[]),
            "RevokedToken": object(json!({"user": string(), "id": string()}), &[]),
            "UserOutcome": manage_outcome("User"),
            "PasswordChangedOutcome": manage_outcome("PasswordChanged"),
            "UserDeletedOutcome": manage_outcome("UserDeleted"),
            "IssuedTokenOutcome": manage_outcome("IssuedToken"),
            "RevokedTokenOutcome": manage_outcome("RevokedToken"),
        }),
        json!({
            "CatalogSpec": catalog_spec,
            "CatalogConfig": object(json!({
                "name": string(),
                "from_config": boolean(),
                "default": doc(boolean(), "Whether this is the default catalog."),
                "generation": int(),
                "spec": doc(json!({"type": "object"}), "The `[[catalogs]]` fields, secrets redacted."),
            }), &[]),
            "CatalogConfigList": object(json!({
                "generation": int(),
                "catalogs": array(schema_ref("CatalogConfig")),
                "truncated": boolean(),
            }), &[]),
            "WorkerSync": object(json!({
                "worker_id": string(),
                "synced": boolean(),
                "error": string(),
                "failed_catalogs": strings(),
            }), &["error", "failed_catalogs"]),
            "CatalogChange": object(json!({
                "name": string(),
                "generation": int(),
                "workers": array(schema_ref("WorkerSync")),
            }), &[]),
            "CatalogChangeOutcome": manage_outcome("CatalogChange"),

            "Settings": object(json!({
                "slow_query_threshold_ms": doc(int(), "0 turns the slow-query log off."),
                "source": enumeration(&["config", "state"]),
            }), &[]),
            "SettingsUpdate": request(json!({"slow_query_threshold_ms": int()}), &["slow_query_threshold_ms"], true),
            "SettingsOutcome": manage_outcome("Settings"),

            "ReseedReport": object(json!({
                "catalogs": object(json!({"added": strings(), "changed": strings(), "removed": strings()}), &[]),
                "rules_changed": boolean(),
                "settings_reset": strings(),
                "users": object(json!({
                    "added": strings(),
                    "updated": strings(),
                    "removed": strings(),
                    "tombstones_cleared": strings(),
                }), &[]),
                "warnings": strings(),
                "generation": doc(int(), "The catalog generation after the re-seed; absent on a no-op."),
                "workers": doc(array(schema_ref("WorkerSync")), "Every live worker the new catalog set was pushed to."),
            }), &["generation"]),
            "ReseedOutcome": manage_outcome("ReseedReport"),
        }),
        json!({
            "Listing": object(json!({
                "items": array(object(json!({"name": string()}), &[])),
                "total": int(),
                "truncated": boolean(),
            }), &[]),
            "TableDescription": object(json!({
                "catalog": string(),
                "schema": string(),
                "table": string(),
                "columns": array(object(json!({
                    "name": string(),
                    "type": doc(string(), "The SQL type, as Trino spells it."),
                    "nullable": boolean(),
                }), &[])),
                "truncated": boolean(),
                "statistics": object(json!({"row_count": nullable(int()), "size_bytes": nullable(int())}), &[]),
            }), &[]),
            "TableProfile": object(json!({
                "catalog": string(),
                "schema": string(),
                "table": string(),
                "rows": doc(int(), "Rows profiled."),
                "whole_table": boolean(),
                "columns": array(object(json!({
                    "name": string(),
                    "type": string(),
                    "nulls": int(),
                    "distinct": nullable(int()),
                    "min": {},
                    "max": {},
                }), &[])),
                "truncated": boolean(),
            }), &[]),
            "ExplainRequest": request(json!({
                "sql": string(),
                "catalog": nullable(string()),
                "schema": nullable(string()),
            }), &["sql"], false),
            "Explanation": object(json!({
                "plan": string(),
                "plan_truncated": boolean(),
                "scans": array(object(json!({
                    "table": doc(string(), "`catalog.schema.table`."),
                    "row_count": nullable(int()),
                    "size_bytes": nullable(int()),
                }), &[])),
                "estimated_scan_bytes": nullable(int()),
            }), &[]),
            "QueryTags": {
                "type": "object",
                "description": "Client query tags such as `{\"agent\": \"claude-code\"}`: at most 16; \
                    keys of 1 to 64 ASCII letters, digits, `_`, `-` or `.`; values are trimmed, then \
                    must be 1 to 256 bytes (UTF-8) with no `,` or control character.",
                "maxProperties": 16,
                "propertyNames": {"type": "string", "pattern": "^[A-Za-z0-9_.-]{1,64}$"},
                "additionalProperties": {
                    "type": "string",
                    "pattern": "^[^,\\u0000-\\u001f\\u007f-\\u009f]*[^\\s,\\u0000-\\u001f\\u007f-\\u009f][^,\\u0000-\\u001f\\u007f-\\u009f]*$",
                },
            },
            "SubmitRequest": request(json!({
                "sql": string(),
                "catalog": nullable(string()),
                "schema": nullable(string()),
                "max_rows": nullable(int()),
                "max_scan_bytes": doc(nullable(json!({"type": "integer", "minimum": 1})),
                    "Scan-byte budget: the statement fails with `exceeded_scan_budget`, without \
                     running, when its planned table scans are estimated (as `POST /api/v2/explain` \
                     reports them; unknown sizes count as 0) to read more. Defaults to the server's \
                     `[agent_api] max_scan_bytes`; above it, or 0, is `invalid_argument`."),
                "read_only": doc(boolean(),
                    "Refuse writes (`CREATE`, `DROP`, `INSERT`, `DELETE`, `COPY ... TO`) with \
                     `forbidden` (default false; a server with `[agent_api] read_only` always does)."),
                "tags": doc(schema_ref("QueryTags"),
                    "Tags listed with the query in `GET /api/v2/queries`, `system.runtime.queries` \
                     and the `query.cancel` audit entry; a tag that breaks the rules is \
                     `invalid_argument`."),
            }), &["sql"], false),
            "StatementState": enumeration(&["queued", "running", "finished", "failed", "cancelled"]),
            "TruncatedBy": enumeration(&["max_rows", "max_retained_bytes", "user_budget", "server_budget"]),
            "StatementError": object(json!({
                "code": enumeration(&statement_error_codes),
                "message": string(),
                "hint": string(),
                "location": schema_ref("SqlLocation"),
                "candidates": strings(),
            }), &["hint", "location", "candidates"]),
            "ResultColumn": object(json!({"name": string(), "type": string()}), &[]),
            "ResultPage": object(json!({
                "rows": doc(array(array(json!({}))), "Rows as Trino-encoded JSON values."),
                "next_cursor": doc(nullable(int()), "The `cursor` of the next page; null at the end."),
                "truncated_cells": int(),
            }), &[]),
            "ResultSummary": object(json!({
                "rows": int(),
                "complete": boolean(),
                "columns": array(object(json!({
                    "name": string(),
                    "nulls": int(),
                    "min": {},
                    "max": {},
                }), &[])),
            }), &[]),
            "StatementStatus": object(json!({
                "id": string(),
                "state": schema_ref("StatementState"),
                "queue_position": nullable(int()),
                "elapsed_ms": int(),
                "update_type": nullable(string()),
                "columns": nullable(array(schema_ref("ResultColumn"))),
                "total_rows": nullable(int()),
                "truncated": boolean(),
                "truncated_by": nullable(schema_ref("TruncatedBy")),
                "truncated_hint": nullable(string()),
                "truncated_summary": nullable(schema_ref("ResultSummary")),
                "max_rows": int(),
                "first_page": nullable(schema_ref("ResultPage")),
                "error": nullable(schema_ref("StatementError")),
            }), &[]),
        }),
    ])
}

/// One operation, before the common parts are added.
struct Op {
    method: &'static str,
    path: &'static str,
    id: &'static str,
    tag: &'static str,
    summary: &'static str,
    public: bool,
    query: Vec<Value>,
    body: Option<Value>,
    /// `(status, schema)`; `None` for an empty body.
    ok: Vec<(u16, Option<Value>)>,
}

impl Op {
    fn new(method: &'static str, path: &'static str, id: &'static str, tag: &'static str) -> Self {
        Self {
            method,
            path,
            id,
            tag,
            summary: "",
            public: false,
            query: Vec::new(),
            body: None,
            ok: Vec::new(),
        }
    }

    fn summary(mut self, summary: &'static str) -> Self {
        self.summary = summary;
        self
    }

    fn public(mut self) -> Self {
        self.public = true;
        self
    }

    fn query(mut self, name: &str, schema: Value, description: &str) -> Self {
        self.query.push(json!({
            "name": name,
            "in": "query",
            "required": false,
            "description": description,
            "schema": schema,
        }));
        self
    }

    fn dry_run(mut self) -> Self {
        self.query
            .push(json!({"$ref": "#/components/parameters/dry_run"}));
        self
    }

    fn limit(self, default: usize, max: usize) -> Self {
        self.query(
            "limit",
            json!({"type": "integer", "minimum": 1, "maximum": max, "default": default}),
            "Most items to return.",
        )
    }

    fn body(mut self, schema: Value) -> Self {
        self.body = Some(schema);
        self
    }

    fn ok(mut self, status: u16, schema: &str) -> Self {
        self.ok.push((status, Some(schema_ref(schema))));
        self
    }

    fn ok_schema(mut self, status: u16, schema: Value) -> Self {
        self.ok.push((status, Some(schema)));
        self
    }

    fn no_content(mut self) -> Self {
        self.ok.push((204, None));
        self
    }
}

fn path_param(name: &str) -> Value {
    let description = match name {
        "id" => "The query, statement, token or worker id.",
        "name" => "The user or catalog name.",
        "catalog" => "Catalog name, used literally (percent-decoded).",
        "schema" => "Schema name, used literally (percent-decoded).",
        "table" => "Table name, used literally (percent-decoded).",
        _ => "",
    };
    json!({
        "name": name,
        "in": "path",
        "required": true,
        "description": description,
        "schema": {"type": "string"},
    })
}

fn operations() -> Vec<Op> {
    const AUTH: &str = "Sessions and tokens";
    const SERVER: &str = "Server";
    const QUERYING: &str = "Querying";
    const MANAGE: &str = "Managing";
    let listing = |op: Op| {
        op.query(
            "prefix",
            string(),
            "Keep names starting with this (case-insensitive).",
        )
        .query(
            "limit",
            json!({"type": "integer", "minimum": 1}),
            "Most items to return (default `default_max_rows`, at most `max_rows`).",
        )
        .ok(200, "Listing")
    };
    let wait_ms = json!({"type": "integer", "minimum": 0});
    vec![
        Op::new("get", "/api/v2/health", "health", SERVER)
            .summary("Health, version and auth mode")
            .public()
            .ok(200, "Health"),
        Op::new("get", "/api/v2/openapi.json", "openapi", SERVER)
            .summary("This OpenAPI document")
            .public()
            .ok_schema(200, json!({"type": "object"})),
        Op::new("get", "/api/v2/info", "info", SERVER)
            .summary("Server version and role")
            .ok(200, "Info"),
        Op::new("post", "/api/v2/sessions", "createSession", AUTH)
            .summary("Exchange a user and password for a session token")
            .public()
            .body(schema_ref("LoginRequest"))
            .ok(201, "Session"),
        Op::new("delete", "/api/v2/sessions/current", "endSession", AUTH)
            .summary("End the session whose token made the request")
            .no_content(),
        Op::new("get", "/api/v2/whoami", "whoami", AUTH)
            .summary("The caller and its privileges")
            .ok(200, "WhoAmI"),
        Op::new("post", "/api/v2/tokens", "issueToken", AUTH)
            .summary("Mint an API token for the caller")
            .body(schema_ref("IssueTokenRequest"))
            .ok(201, "IssuedToken"),
        Op::new("get", "/api/v2/tokens", "listTokens", AUTH)
            .summary("The caller's live tokens")
            .ok(200, "TokenList"),
        Op::new("delete", "/api/v2/tokens/{id}", "revokeToken", AUTH)
            .summary("Revoke one of the caller's tokens")
            .no_content(),
        Op::new("get", "/api/v2/queries", "listQueries", SERVER)
            .summary("Queries the caller may view")
            .query(
                "state",
                string(),
                "Keep the queries in exactly this state (any case).",
            )
            .ok(200, "QueryList"),
        Op::new("get", "/api/v2/queries/{id}", "getQuery", SERVER)
            .summary("One query")
            .ok(200, "Query"),
        Op::new("delete", "/api/v2/queries/{id}", "cancelQuery", MANAGE)
            .summary("Cancel any query (action `query.cancel`)")
            .dry_run()
            .ok(200, "QueryCancelOutcome"),
        Op::new("get", "/api/v2/cluster", "cluster", SERVER)
            .summary("Cluster overview")
            .ok(200, "Cluster"),
        Op::new("get", "/api/v2/cluster/workers", "clusterWorkers", SERVER)
            .summary("The alive workers")
            .ok_schema(200, array(schema_ref("ClusterWorker"))),
        listing(
            Op::new("get", "/api/v2/catalogs", "listCatalogs", QUERYING).summary("List catalogs"),
        ),
        listing(
            Op::new(
                "get",
                "/api/v2/catalogs/{catalog}/schemas",
                "listSchemas",
                QUERYING,
            )
            .summary("List schemas"),
        ),
        listing(
            Op::new(
                "get",
                "/api/v2/catalogs/{catalog}/schemas/{schema}/tables",
                "listTables",
                QUERYING,
            )
            .summary("List tables"),
        ),
        Op::new(
            "get",
            "/api/v2/catalogs/{catalog}/schemas/{schema}/tables/{table}",
            "describeTable",
            QUERYING,
        )
        .summary("Columns (with Trino types) and statistics")
        .query(
            "limit",
            json!({"type": "integer", "minimum": 1}),
            "Most columns to return.",
        )
        .ok(200, "TableDescription"),
        Op::new(
            "get",
            "/api/v2/catalogs/{catalog}/schemas/{schema}/tables/{table}/sample",
            "sampleTable",
            QUERYING,
        )
        .summary("Sample rows, as a statement status")
        .query(
            "rows",
            json!({"type": "integer", "minimum": 1, "maximum": discovery::MAX_SAMPLE_ROWS, "default": discovery::DEFAULT_SAMPLE_ROWS}),
            "Rows to sample (lowered to the server's `max_rows`).",
        )
        .ok(200, "StatementStatus"),
        Op::new(
            "get",
            "/api/v2/catalogs/{catalog}/schemas/{schema}/tables/{table}/profile",
            "profileTable",
            QUERYING,
        )
        .summary("Per column: NULLs, distinct values, min and max")
        .query(
            "rows",
            json!({"type": "integer", "minimum": 1, "maximum": discovery::MAX_PROFILE_ROWS, "default": discovery::DEFAULT_PROFILE_ROWS}),
            "Rows to profile.",
        )
        .query(
            "limit",
            json!({"type": "integer", "minimum": 1}),
            "Most columns to profile.",
        )
        .ok(200, "TableProfile"),
        Op::new("post", "/api/v2/explain", "explain", QUERYING)
            .summary("Plan a query without running it")
            .body(schema_ref("ExplainRequest"))
            .ok(200, "Explanation"),
        Op::new("post", "/api/v2/statements", "submitStatement", QUERYING)
            .summary("Submit a statement (201 with a `Location` header)")
            .query(
                "wait_ms",
                wait_ms.clone(),
                "Wait up to this long for the first page (at most `max_wait_ms`).",
            )
            .body(schema_ref("SubmitRequest"))
            .ok(201, "StatementStatus"),
        Op::new("get", "/api/v2/statements/{id}", "getStatement", QUERYING)
            .summary("Poll a statement")
            .query(
                "wait_ms",
                wait_ms,
                "Long-poll up to this long (at most `max_wait_ms`).",
            )
            .ok(200, "StatementStatus"),
        Op::new(
            "delete",
            "/api/v2/statements/{id}",
            "cancelStatement",
            QUERYING,
        )
        .summary("Cancel a queued or running statement, or release one that has ended")
        .ok(200, "StatementStatus"),
        Op::new(
            "get",
            "/api/v2/statements/{id}/results",
            "getStatementResults",
            QUERYING,
        )
        .summary("Fetch a page of rows")
        .query(
            "cursor",
            json!({"type": "integer", "minimum": 0, "default": 0}),
            "Row offset.",
        )
        .query(
            "max_bytes",
            json!({"type": "integer", "minimum": 1}),
            "Page size in bytes (at most `max_page_bytes`).",
        )
        .ok(200, "ResultPage"),
        Op::new("get", "/api/v2/audit", "audit", MANAGE)
            .summary("The audit log, newest first")
            .limit(audit::DEFAULT_AUDIT_LIMIT, audit::MAX_AUDIT_LIMIT)
            .query("cursor", int(), "The previous page's `next_cursor`.")
            .query("user", string(), "Only this user's entries.")
            .query("action", string(), "Only this action's entries.")
            .ok(200, "AuditPage"),
        Op::new("get", "/api/v2/workers", "listWorkers", MANAGE)
            .summary("Every registered or cordoned worker, by id")
            .limit(workers::DEFAULT_WORKER_LIMIT, workers::MAX_WORKER_LIMIT)
            .ok(200, "WorkerList"),
        Op::new("get", "/api/v2/workers/{id}", "getWorker", MANAGE)
            .summary("One worker")
            .ok(200, "Worker"),
        Op::new(
            "post",
            "/api/v2/workers/{id}/cordon",
            "cordonWorker",
            MANAGE,
        )
        .summary("Cordon a worker (action `worker.cordon`)")
        .dry_run()
        .ok(200, "WorkerOutcome"),
        Op::new("post", "/api/v2/workers/{id}/drain", "drainWorker", MANAGE)
            .summary("Drain a worker (action `worker.drain`)")
            .dry_run()
            .ok(200, "WorkerOutcome"),
        Op::new(
            "post",
            "/api/v2/workers/{id}/uncordon",
            "uncordonWorker",
            MANAGE,
        )
        .summary("Uncordon a worker (action `worker.uncordon`)")
        .dry_run()
        .ok(200, "WorkerOutcome"),
        Op::new("get", "/api/v2/admission", "getAdmission", MANAGE)
            .summary("The admission limits and counters")
            .ok(200, "Admission"),
        Op::new("put", "/api/v2/admission", "setAdmission", MANAGE)
            .summary("Change the admission limits (action `admission.set`)")
            .dry_run()
            .body(schema_ref("AdmissionUpdate"))
            .ok(200, "AdmissionOutcome"),
        Op::new("delete", "/api/v2/admission", "resetAdmission", MANAGE)
            .summary("Clear the stored limits (action `admission.reset`)")
            .dry_run()
            .ok(200, "AdmissionOutcome"),
        Op::new("get", "/api/v2/access-rules", "getAccessRules", MANAGE)
            .summary("The access rules in force")
            .ok(200, "AccessRules"),
        Op::new("put", "/api/v2/access-rules", "setAccessRules", MANAGE)
            .summary("Replace the access rules (action `access_rules.set`)")
            .dry_run()
            .body(schema_ref("AccessRulesFile"))
            .ok(200, "AccessRulesOutcome"),
        Op::new("delete", "/api/v2/access-rules", "clearAccessRules", MANAGE)
            .summary("Remove every rule (action `access_rules.clear`)")
            .dry_run()
            .ok(200, "AccessRulesOutcome"),
        Op::new("get", "/api/v2/users", "listUsers", MANAGE)
            .summary("The users, with their live token counts")
            .limit(users::DEFAULT_USER_LIMIT, manage::MAX_LIST_LIMIT)
            .ok(200, "UserList"),
        Op::new("post", "/api/v2/users", "createUser", MANAGE)
            .summary("Create a user (action `user.create`)")
            .dry_run()
            .body(schema_ref("CreateUserRequest"))
            .ok(200, "UserOutcome"),
        Op::new("patch", "/api/v2/users/{name}", "setUserPassword", MANAGE)
            .summary("Change a user's password (action `user.set_password`)")
            .dry_run()
            .body(schema_ref("PasswordRequest"))
            .ok(200, "PasswordChangedOutcome"),
        Op::new("delete", "/api/v2/users/{name}", "deleteUser", MANAGE)
            .summary("Delete a user (action `user.delete`)")
            .dry_run()
            .ok(200, "UserDeletedOutcome"),
        Op::new(
            "get",
            "/api/v2/users/{name}/tokens",
            "listUserTokens",
            MANAGE,
        )
        .summary("Another user's tokens")
        .limit(users::DEFAULT_TOKEN_LIMIT, manage::MAX_LIST_LIMIT)
        .ok(200, "UserTokens"),
        Op::new(
            "post",
            "/api/v2/users/{name}/tokens",
            "issueUserToken",
            MANAGE,
        )
        .summary("Issue a token for another user (action `token.issue`)")
        .dry_run()
        .body(schema_ref("IssueTokenRequest"))
        .ok(200, "IssuedTokenOutcome"),
        Op::new(
            "delete",
            "/api/v2/users/{name}/tokens/{id}",
            "revokeUserToken",
            MANAGE,
        )
        .summary("Revoke another user's token (action `token.revoke`)")
        .dry_run()
        .ok(200, "RevokedTokenOutcome"),
        Op::new(
            "get",
            "/api/v2/catalog-configs",
            "listCatalogConfigs",
            MANAGE,
        )
        .summary("The catalog definitions, secrets redacted")
        .limit(catalogs::DEFAULT_LIMIT, manage::MAX_LIST_LIMIT)
        .ok(200, "CatalogConfigList"),
        Op::new("post", "/api/v2/catalog-configs", "createCatalog", MANAGE)
            .summary("Add a catalog (action `catalog.create`)")
            .dry_run()
            .body(schema_ref("CatalogSpec"))
            .ok(200, "CatalogChangeOutcome"),
        Op::new(
            "get",
            "/api/v2/catalog-configs/{name}",
            "getCatalogConfig",
            MANAGE,
        )
        .summary("One catalog definition")
        .ok(200, "CatalogConfig"),
        Op::new(
            "put",
            "/api/v2/catalog-configs/{name}",
            "updateCatalog",
            MANAGE,
        )
        .summary("Replace a catalog's definition (action `catalog.update`)")
        .dry_run()
        .body(schema_ref("CatalogSpec"))
        .ok(200, "CatalogChangeOutcome"),
        Op::new(
            "delete",
            "/api/v2/catalog-configs/{name}",
            "dropCatalog",
            MANAGE,
        )
        .summary("Drop a catalog (action `catalog.drop`)")
        .dry_run()
        .ok(200, "CatalogChangeOutcome"),
        Op::new("get", "/api/v2/settings", "getSettings", MANAGE)
            .summary("The runtime settings")
            .ok(200, "Settings"),
        Op::new("patch", "/api/v2/settings", "updateSettings", MANAGE)
            .summary("Change the runtime settings (action `settings.update`)")
            .dry_run()
            .body(schema_ref("SettingsUpdate"))
            .ok(200, "SettingsOutcome"),
        Op::new("post", "/api/v2/state/reseed", "reseedState", MANAGE)
            .summary("Re-seed the state from the config file (action `state.reseed`)")
            .dry_run()
            .ok(200, "ReseedOutcome"),
    ]
}

/// The OpenAPI 3.1 document for `/api/v2`.
pub(crate) fn spec() -> Value {
    let mut paths = Map::new();
    for op in operations() {
        let mut operation = json!({
            "operationId": op.id,
            "tags": [op.tag],
            "summary": op.summary,
        });
        let mut parameters: Vec<Value> = op
            .path
            .split('/')
            .filter_map(|seg| seg.strip_prefix('{')?.strip_suffix('}'))
            .map(path_param)
            .collect();
        parameters.extend(op.query);
        if !parameters.is_empty() {
            operation["parameters"] = json!(parameters);
        }
        if let Some(body) = op.body {
            operation["requestBody"] = json!({
                "required": true,
                "content": {"application/json": {"schema": body}},
            });
        }
        let mut responses = Map::new();
        for (status, schema) in op.ok {
            let mut response = json!({"description": match status {
                201 => "Created",
                204 => "No content",
                _ => "OK",
            }});
            if let Some(schema) = schema {
                response["content"] = json!({"application/json": {"schema": schema}});
            }
            if op.id == "submitStatement" {
                response["headers"] = json!({"Location": {
                    "description": "`/api/v2/statements/{id}`",
                    "schema": {"type": "string"},
                }});
            }
            responses.insert(status.to_string(), response);
        }
        responses.insert(
            "4XX".into(),
            json!({"$ref": "#/components/responses/Error"}),
        );
        responses.insert(
            "5XX".into(),
            json!({"$ref": "#/components/responses/Error"}),
        );
        operation["responses"] = Value::Object(responses);
        if op.public {
            operation["security"] = json!([]);
        }
        let item = paths
            .entry(op.path)
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .expect("a path item is an object");
        let previous = item.insert(op.method.to_owned(), operation);
        assert!(previous.is_none(), "{} {} listed twice", op.method, op.path);
    }

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Arneb HTTP API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "The headless `/api/v2` API on the Web port (pgwire port + 1000). \
                Every error uses the `ErrorEnvelope`. A statement that fails after \
                submission is still a 200/201 status with `state: \"failed\"`. \
                See https://arneb.io/guide/http-api for the full reference.",
            "license": {"name": "Apache-2.0", "identifier": "Apache-2.0"},
        },
        "tags": [
            {"name": "Server", "description": "Health, server info, queries and cluster state."},
            {"name": "Sessions and tokens", "description": "Sign in and manage your own API tokens."},
            {"name": "Querying", "description": "Discovery, explain and asynchronous statements."},
            {"name": "Managing", "description": "Manage actions: `?dry_run=` and the manage envelope."},
        ],
        "security": [
            {"bearerAuth": []},
            {"basicAuth": []},
            {"claimedUser": []},
        ],
        "paths": paths,
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": "An API token (`arneb_…`) or a session token (`arneb_s_…`).",
                },
                "basicAuth": {
                    "type": "http",
                    "scheme": "basic",
                    "description": "A user and password; the password may be an API token.",
                },
                "claimedUser": {
                    "type": "apiKey",
                    "in": "header",
                    "name": "X-Arneb-User",
                    "description": "Only under `[auth] type = \"none\"`: the user to run as \
                        (default `anonymous`). Ignored under password auth.",
                },
            },
            "parameters": {
                "dry_run": {
                    "name": "dry_run",
                    "in": "query",
                    "required": false,
                    "description": "Authorize and validate without changing anything.",
                    "schema": {"type": "boolean", "default": false},
                },
            },
            "responses": {
                "Error": {
                    "description": "The error envelope. `401` carries \
                        `WWW-Authenticate: Bearer realm=\"arneb\"`; `503` carries `Retry-After`.",
                    "content": {"application/json": {"schema": schema_ref("ErrorEnvelope")}},
                },
            },
            "schemas": schemas(),
        },
    })
}

#[cfg(test)]
mod tests;
