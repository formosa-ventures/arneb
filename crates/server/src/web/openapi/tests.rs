//! Keeps the OpenAPI document in step with the `/api/v2` router: route
//! coverage both ways, and real responses validated against the schemas.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::agent::{AgentLimits, AgentQueryService};
use arneb_protocol::ScramVerifier;
use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use axum::http::{Method, StatusCode};
use serde_json::{json, Value};

use super::spec;
use crate::catalogs::{BuiltCatalog, LiveCatalogs};
use crate::web::auth::requires_auth;
use crate::web::v2::tests::{basic, call, web_state, with_authz};
use crate::web::WebState;

mod query_limits;
mod query_params;

const METHODS: [&str; 5] = ["get", "post", "put", "patch", "delete"];

/// The keywords the validator below understands, plus annotations it may
/// ignore. A schema using anything else fails [`document_is_well_formed`],
/// so no constraint is silently skipped.
const KEYWORDS: [&str; 19] = [
    "$ref",
    "type",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "enum",
    "anyOf",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "minProperties",
    "maxProperties",
    "propertyNames",
    "pattern",
    // Annotations.
    "description",
    "default",
    "title",
];

fn resolve<'a>(spec: &'a Value, reference: &str) -> &'a Value {
    let pointer = reference
        .strip_prefix('#')
        .unwrap_or_else(|| panic!("non-local $ref {reference}"));
    spec.pointer(pointer)
        .unwrap_or_else(|| panic!("dangling $ref {reference}"))
}

fn type_matches(t: &str, v: &Value) -> bool {
    match t {
        "null" => v.is_null(),
        "boolean" => v.is_boolean(),
        "string" => v.is_string(),
        "integer" => v.is_i64() || v.is_u64(),
        "number" => v.is_number(),
        "array" => v.is_array(),
        "object" => v.is_object(),
        other => panic!("unknown type {other}"),
    }
}

/// A hand-written matcher for one `pattern`.
type Matcher = fn(&str) -> bool;

/// The `pattern`s the document uses, each matched by hand: the `regex`
/// crate is not a dependency, and a general matcher for one pattern would
/// be more code than the pattern. A pattern missing here fails
/// [`document_is_well_formed`] (and panics in [`validate`]), so a new one
/// cannot be silently skipped.
const PATTERNS: [(&str, Matcher); 3] = [
    ("^[A-Za-z0-9_.@-]{1,64}$", |s| {
        (1..=64).contains(&s.chars().count())
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '@' | '-'))
    }),
    // A query tag key.
    ("^[A-Za-z0-9_.-]{1,64}$", |s| {
        (1..=64).contains(&s.chars().count())
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
    }),
    // A query tag value: not blank, no `,` or control character (`Cc`).
    (
        "^[^,\\u0000-\\u001f\\u007f-\\u009f]*[^\\s,\\u0000-\\u001f\\u007f-\\u009f][^,\\u0000-\\u001f\\u007f-\\u009f]*$",
        |s| !s.chars().any(|c| c == ',' || c.is_control()) && !s.trim().is_empty(),
    ),
];

fn pattern_matches(pattern: &str, text: &str) -> bool {
    let (_, matches) = PATTERNS
        .iter()
        .find(|(p, _)| *p == pattern)
        .unwrap_or_else(|| panic!("pattern {pattern} has no matcher in PATTERNS"));
    matches(text)
}

/// Validates `v` against `schema` (the subset of JSON Schema 2020-12 in
/// [`KEYWORDS`]), pushing one message per violation.
fn validate(spec: &Value, schema: &Value, v: &Value, at: &str, errors: &mut Vec<String>) {
    if let Some(Value::String(r)) = schema.get("$ref") {
        return validate(spec, resolve(spec, r), v, at, errors);
    }
    if let Some(t) = schema.get("type") {
        let ok = match t {
            Value::String(t) => type_matches(t, v),
            Value::Array(ts) => ts.iter().any(|t| type_matches(t.as_str().unwrap(), v)),
            _ => panic!("bad type at {at}"),
        };
        if !ok {
            errors.push(format!("{at}: {v} is not of type {t}"));
            return;
        }
    }
    if let Some(Value::Array(values)) = schema.get("enum") {
        if !values.contains(v) {
            errors.push(format!("{at}: {v} is not one of {values:?}"));
        }
    }
    if let Some(Value::Array(options)) = schema.get("anyOf") {
        let fits = options.iter().any(|o| {
            let mut e = Vec::new();
            validate(spec, o, v, at, &mut e);
            e.is_empty()
        });
        if !fits {
            errors.push(format!("{at}: {v} matches no anyOf option"));
        }
    }
    if let Some(n) = v.as_f64() {
        if let Some(min) = schema.get("minimum").and_then(Value::as_f64) {
            if n < min {
                errors.push(format!("{at}: {n} < minimum {min}"));
            }
        }
        if let Some(max) = schema.get("maximum").and_then(Value::as_f64) {
            if n > max {
                errors.push(format!("{at}: {n} > maximum {max}"));
            }
        }
    }
    if let Value::String(text) = v {
        let chars = text.chars().count() as u64;
        if let Some(min) = schema.get("minLength").and_then(Value::as_u64) {
            if chars < min {
                errors.push(format!("{at}: {v} is shorter than minLength {min}"));
            }
        }
        if let Some(max) = schema.get("maxLength").and_then(Value::as_u64) {
            if chars > max {
                errors.push(format!("{at}: {v} is longer than maxLength {max}"));
            }
        }
        if let Some(Value::String(pattern)) = schema.get("pattern") {
            if !pattern_matches(pattern, text) {
                errors.push(format!("{at}: {v} does not match {pattern}"));
            }
        }
    }
    if let Value::Array(items) = v {
        if let Some(item_schema) = schema.get("items") {
            for (i, item) in items.iter().enumerate() {
                validate(spec, item_schema, item, &format!("{at}/{i}"), errors);
            }
        }
    }
    if let Value::Object(map) = v {
        if let Some(min) = schema.get("minProperties").and_then(Value::as_u64) {
            if (map.len() as u64) < min {
                errors.push(format!("{at}: fewer than minProperties {min}"));
            }
        }
        if let Some(max) = schema.get("maxProperties").and_then(Value::as_u64) {
            if (map.len() as u64) > max {
                errors.push(format!("{at}: more than maxProperties {max}"));
            }
        }
        if let Some(names) = schema.get("propertyNames") {
            for k in map.keys() {
                validate(spec, names, &json!(k), &format!("{at} name {k:?}"), errors);
            }
        }
        let properties = schema.get("properties").and_then(Value::as_object);
        if let Some(Value::Array(required)) = schema.get("required") {
            for r in required {
                if !map.contains_key(r.as_str().unwrap()) {
                    errors.push(format!("{at}: missing required {r}"));
                }
            }
        }
        for (k, child) in map {
            match properties.and_then(|p| p.get(k)) {
                Some(s) => validate(spec, s, child, &format!("{at}/{k}"), errors),
                None => match schema.get("additionalProperties") {
                    Some(Value::Bool(false)) => {
                        errors.push(format!("{at}: unexpected property {k:?}"))
                    }
                    Some(s @ Value::Object(_)) => {
                        validate(spec, s, child, &format!("{at}/{k}"), errors)
                    }
                    _ => {}
                },
            }
        }
    }
}

#[test]
fn validator_catches_drift() {
    let spec = spec();
    let health = schema_ref_to("Health");
    let check = |v: Value| {
        let mut errors = Vec::new();
        validate(&spec, &health, &v, "", &mut errors);
        errors
    };
    assert!(check(json!({"status": "ok", "version": "1", "auth": "none"})).is_empty());
    for drifted in [
        json!({"status": "ok", "version": "1", "auth": "none", "new": 1}),
        json!({"status": "ok", "version": "1"}),
        json!({"status": "ok", "version": 1, "auth": "none"}),
        json!({"status": "ok", "version": "1", "auth": "oauth"}),
    ] {
        assert!(!check(drifted.clone()).is_empty(), "{drifted} validated");
    }
}

#[test]
fn validator_checks_lengths_patterns_and_property_counts() {
    let spec = spec();
    let check = |schema: &str, v: Value| {
        let mut errors = Vec::new();
        validate(&spec, &schema_ref_to(schema), &v, "", &mut errors);
        errors
    };
    let long = "x".repeat(1025);
    let ok = [
        (
            "CreateUserRequest",
            json!({"name": "a.b@c-d_1", "password": "12345678"}),
        ),
        ("PasswordRequest", json!({"password": "x".repeat(1024)})),
        ("IssueTokenRequest", json!({"name": "x".repeat(128)})),
        ("AdmissionUpdate", json!({"max_queued_queries": 1})),
    ];
    for (schema, v) in ok {
        assert_eq!(
            check(schema, v.clone()),
            Vec::<String>::new(),
            "{schema} {v}"
        );
    }
    let bad = [
        // minLength
        ("PasswordRequest", json!({"password": "1234567"})),
        // maxLength
        ("PasswordRequest", json!({"password": long})),
        ("IssueTokenRequest", json!({"name": "x".repeat(129)})),
        // pattern
        (
            "CreateUserRequest",
            json!({"name": "a b", "password": "12345678"}),
        ),
        (
            "CreateUserRequest",
            json!({"name": "", "password": "12345678"}),
        ),
        (
            "CreateUserRequest",
            json!({"name": "x".repeat(65), "password": "12345678"}),
        ),
        // minProperties
        ("AdmissionUpdate", json!({})),
    ];
    for (schema, v) in bad {
        assert!(
            !check(schema, v.clone()).is_empty(),
            "{schema} {v} validated"
        );
    }
}

/// The hand matcher for the user-name pattern agrees with the server's own
/// check.
/// `QueryTags` accepts a tag set exactly when the server's
/// `validate_tags` does, except for a value over 256 bytes, which JSON
/// Schema cannot measure (the description says so).
#[test]
fn query_tags_schema_matches_the_server() {
    use arneb_protocol::agent::{validate_tags, MAX_TAGS, MAX_TAG_KEY_BYTES};

    let spec = spec();
    let schema = schema_ref_to("QueryTags");
    assert_eq!(schema_max_properties(&spec), MAX_TAGS);
    let fits = |tags: &BTreeMap<String, String>| {
        let mut errors = Vec::new();
        validate(&spec, &schema, &json!(tags), "", &mut errors);
        errors.is_empty()
    };
    let one = |k: &str, v: &str| BTreeMap::from([(k.to_owned(), v.to_owned())]);
    let long_key = "k".repeat(MAX_TAG_KEY_BYTES);
    let longer_key = "k".repeat(MAX_TAG_KEY_BYTES + 1);
    let mut samples = vec![
        BTreeMap::new(),
        one("agent", "claude-code"),
        one("team.x_y-z", "a=b c"),
        one(&long_key, "v"),
        one(&longer_key, "v"),
        one("", "v"),
        one("a b", "v"),
        one("k=", "v"),
        one("é", "v"),
        one("k", ""),
        one("k", "   "),
        one("k", " \t "),
        one("k", " padded "),
        one("k", "a,b"),
        one("k", "a\nb"),
        one("k", "a\u{7}b"),
        one("k", "a\u{85}b"),
        one("k", "\u{3000}"),
        one("k", "測試"),
    ];
    for n in [MAX_TAGS, MAX_TAGS + 1] {
        samples.push((0..n).map(|i| (format!("k{i}"), "v".to_owned())).collect());
    }
    for tags in samples {
        assert_eq!(
            fits(&tags),
            validate_tags(&mut tags.clone()).is_ok(),
            "{tags:?}"
        );
    }
}

fn schema_max_properties(spec: &Value) -> usize {
    resolve(spec, "#/components/schemas/QueryTags")["maxProperties"]
        .as_u64()
        .unwrap() as usize
}

#[test]
fn user_name_pattern_matches_the_server() {
    let (pattern, matches) = PATTERNS[0];
    assert_eq!(pattern, "^[A-Za-z0-9_.@-]{1,64}$");
    let samples = [
        String::new(),
        "a".into(),
        "A.b@c-d_9".into(),
        "x".repeat(64),
        "x".repeat(65),
        "a b".into(),
        "a/b".into(),
        "é".into(),
        "a+b".into(),
    ];
    for name in samples {
        assert_eq!(
            matches(&name),
            crate::web::users::is_valid_user_name(&name),
            "{name:?}"
        );
    }
}

/// The `enum` of the named component schema, or of the schema at `pointer`
/// inside it.
fn documented_enum(spec: &Value, schema: &str, pointer: &str) -> BTreeSet<String> {
    spec["components"]["schemas"][schema]
        .pointer(pointer)
        .and_then(|s| s["enum"].as_array())
        .unwrap_or_else(|| panic!("{schema}{pointer} has no enum"))
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect()
}

/// `ErrorCode` and `StatementError.code` list exactly the Rust enums'
/// variants, both ways. Rust cannot iterate an enum, so the variants are
/// listed here; the exhaustive matches stop a new variant from compiling
/// until it is added to them, next to the list it also belongs in.
#[test]
fn error_codes_match_the_rust_enums() {
    use crate::web::error::ErrorCode as E;
    use arneb_protocol::agent::AgentErrorCode as A;

    let api = [
        E::Unauthenticated,
        E::Forbidden,
        E::NotFound,
        E::InvalidArgument,
        E::AuthDisabled,
        E::Overloaded,
        E::Internal,
        E::SyntaxError,
        E::CatalogNotFound,
        E::SchemaNotFound,
        E::TableNotFound,
        E::ColumnNotFound,
        E::FunctionNotFound,
        E::TypeMismatch,
        E::NotSupported,
        E::QueryFailed,
        E::ExceededMemory,
        E::ExceededTime,
        E::ExceededScanBudget,
        E::Cancelled,
        E::ManageRequiresAuth,
        E::AuditUnavailable,
        E::AuthProviderUnavailable,
        E::Conflict,
    ];
    // A new variant: add an arm here and the variant to `api` above.
    let _exhaustive = |c: E| match c {
        E::Unauthenticated
        | E::Forbidden
        | E::NotFound
        | E::InvalidArgument
        | E::AuthDisabled
        | E::Overloaded
        | E::Internal
        | E::SyntaxError
        | E::CatalogNotFound
        | E::SchemaNotFound
        | E::TableNotFound
        | E::ColumnNotFound
        | E::FunctionNotFound
        | E::TypeMismatch
        | E::NotSupported
        | E::QueryFailed
        | E::ExceededMemory
        | E::ExceededTime
        | E::ExceededScanBudget
        | E::Cancelled
        | E::ManageRequiresAuth
        | E::AuditUnavailable
        | E::AuthProviderUnavailable
        | E::Conflict => (),
    };

    let statement = [
        A::SyntaxError,
        A::CatalogNotFound,
        A::SchemaNotFound,
        A::TableNotFound,
        A::ColumnNotFound,
        A::FunctionNotFound,
        A::TypeMismatch,
        A::NotSupported,
        A::QueryFailed,
        A::ExceededMemory,
        A::ExceededTime,
        A::ExceededScanBudget,
        A::Cancelled,
        A::Forbidden,
        A::AuditUnavailable,
        A::Overloaded,
        A::InvalidArgument,
        A::NotFound,
        A::Internal,
    ];
    // A new variant: add an arm here and the variant to `statement` above.
    let _exhaustive = |c: A| match c {
        A::SyntaxError
        | A::CatalogNotFound
        | A::SchemaNotFound
        | A::TableNotFound
        | A::ColumnNotFound
        | A::FunctionNotFound
        | A::TypeMismatch
        | A::NotSupported
        | A::QueryFailed
        | A::ExceededMemory
        | A::ExceededTime
        | A::ExceededScanBudget
        | A::Cancelled
        | A::Forbidden
        | A::AuditUnavailable
        | A::Overloaded
        | A::InvalidArgument
        | A::NotFound
        | A::Internal => (),
    };

    let spec = spec();
    let names = |codes: Vec<Value>| -> BTreeSet<String> {
        codes
            .into_iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect()
    };
    let api_names = names(api.iter().map(|c| json!(c)).collect());
    assert_eq!(api_names.len(), api.len());
    assert_eq!(documented_enum(&spec, "ErrorCode", ""), api_names);
    let statement_names = names(statement.iter().map(|c| json!(c)).collect());
    assert_eq!(statement_names.len(), statement.len());
    assert_eq!(
        documented_enum(&spec, "StatementError", "/properties/code"),
        statement_names
    );
}

/// Every schema in the document, with where it is.
fn walk_schemas<'a>(v: &'a Value, at: String, out: &mut Vec<(String, &'a Value)>) {
    out.push((at.clone(), v));
    for key in ["items", "additionalProperties", "propertyNames"] {
        if let Some(s @ Value::Object(_)) = v.get(key) {
            walk_schemas(s, format!("{at}/{key}"), out);
        }
    }
    if let Some(Value::Object(props)) = v.get("properties") {
        for (k, s) in props {
            walk_schemas(s, format!("{at}/properties/{k}"), out);
        }
    }
    if let Some(Value::Array(options)) = v.get("anyOf") {
        for (i, s) in options.iter().enumerate() {
            walk_schemas(s, format!("{at}/anyOf/{i}"), out);
        }
    }
}

/// `(method, path template)` of every operation in the document.
fn spec_operations(spec: &Value) -> BTreeSet<(String, String)> {
    let mut ops = BTreeSet::new();
    for (path, item) in spec["paths"].as_object().unwrap() {
        for method in item.as_object().unwrap().keys() {
            ops.insert((method.clone(), path.clone()));
        }
    }
    ops
}

#[test]
fn document_is_well_formed() {
    let spec = spec();
    assert_eq!(spec["openapi"], "3.1.0");
    let mut schemas = Vec::new();
    for (name, s) in spec["components"]["schemas"].as_object().unwrap() {
        walk_schemas(s, format!("#/components/schemas/{name}"), &mut schemas);
    }
    let mut ids = BTreeSet::new();
    for (path, item) in spec["paths"].as_object().unwrap() {
        let declared: BTreeSet<&str> = path
            .split('/')
            .filter_map(|s| s.strip_prefix('{')?.strip_suffix('}'))
            .collect();
        for (method, op) in item.as_object().unwrap() {
            assert!(METHODS.contains(&method.as_str()), "{method} {path}");
            let id = op["operationId"].as_str().unwrap();
            assert!(ids.insert(id.to_owned()), "operationId {id} is used twice");
            let mut in_path = BTreeSet::new();
            for p in op["parameters"].as_array().into_iter().flatten() {
                let p = match p.get("$ref") {
                    Some(Value::String(r)) => resolve(&spec, r),
                    _ => p,
                };
                if p["in"] == "path" {
                    in_path.insert(p["name"].as_str().unwrap());
                }
                walk_schemas(
                    &p["schema"],
                    format!("{method} {path} parameter"),
                    &mut schemas,
                );
            }
            assert_eq!(in_path, declared, "{method} {path}: path parameters");
            let responses = op["responses"].as_object().unwrap();
            assert!(
                responses.keys().any(|s| s.starts_with('2')),
                "{method} {path} has no success response"
            );
            for r in responses.values() {
                let r = match r.get("$ref") {
                    Some(Value::String(rf)) => resolve(&spec, rf),
                    _ => r,
                };
                if let Some(s) = r.pointer("/content/application~1json/schema") {
                    walk_schemas(s, format!("{method} {path} response"), &mut schemas);
                }
            }
            if let Some(s) = op.pointer("/requestBody/content/application~1json/schema") {
                walk_schemas(s, format!("{method} {path} body"), &mut schemas);
            }
        }
    }
    for (at, schema) in schemas {
        for key in schema.as_object().unwrap().keys() {
            assert!(
                KEYWORDS.contains(&key.as_str()),
                "{at}: unsupported keyword {key}"
            );
        }
        if let Some(Value::String(r)) = schema.get("$ref") {
            resolve(&spec, r);
        }
        if let Some(pattern) = schema.get("pattern") {
            let pattern = pattern.as_str().unwrap();
            assert!(
                PATTERNS.iter().any(|(p, _)| *p == pattern),
                "{at}: pattern {pattern} has no matcher in PATTERNS"
            );
        }
        if let Some(Value::Array(required)) = schema.get("required") {
            let props = schema["properties"].as_object().unwrap();
            for r in required {
                assert!(
                    props.contains_key(r.as_str().unwrap()),
                    "{at}: required {r} undefined"
                );
            }
        }
    }
}

/// The body of `fn routes()` in `source`.
fn routes_fn(source: &str) -> &str {
    let start = source.find("fn routes()").expect("a routes() function");
    let end = source[start..].find("\n}\n").expect("the end of routes()");
    &source[start..start + end]
}

/// `(method, path)` of every `.route("path", get(…).post(…))` in `body`.
fn routes_in(body: &str) -> Vec<(String, String)> {
    handlers_in(body)
        .into_iter()
        .map(|(method, path, _)| (method, path))
        .collect()
}

/// `(method, path, handler)` of every `.route("path", get(handler)…)` in
/// `body`; the handler as written (`list`, `super::openapi::openapi_json`).
fn handlers_in(body: &str) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(i) = rest.find(".route(") {
        rest = &rest[i + ".route(".len()..];
        let open = rest.find('"').unwrap();
        let close = open + 1 + rest[open + 1..].find('"').unwrap();
        let path = &rest[open + 1..close];
        // The `.route(` call's arguments, up to its closing parenthesis.
        let mut depth = 1;
        let mut end = 0;
        for (j, c) in rest.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                end = j;
                break;
            }
        }
        let args = &rest[close..end];
        for method in METHODS {
            let call = format!("{method}(");
            let found = args.match_indices(&call).find(|(k, _)| {
                *k == 0
                    || !args[..*k]
                        .chars()
                        .next_back()
                        .is_some_and(|c| c.is_alphanumeric() || c == '_')
            });
            if let Some((k, _)) = found {
                let handler = &args[k + call.len()..];
                let handler = handler[..handler.find(')').unwrap()].trim();
                out.push((
                    method.to_owned(),
                    format!("/api/v2{path}"),
                    handler.to_owned(),
                ));
            }
        }
        rest = &rest[end..];
    }
    out
}

/// Modules that hold a routed handler but no `routes()` of their own.
const HANDLER_SOURCES: [(&str, &str); 1] = [("openapi", include_str!("../openapi.rs"))];

/// The route functions merged into `/api/v2`, by module.
const ROUTE_SOURCES: [(&str, &str); 10] = [
    ("v2", include_str!("../v2.rs")),
    ("agent", include_str!("../agent.rs")),
    ("audit", include_str!("../audit.rs")),
    ("workers", include_str!("../workers.rs")),
    ("admission", include_str!("../admission.rs")),
    ("rules", include_str!("../rules.rs")),
    ("users", include_str!("../users.rs")),
    ("catalogs", include_str!("../catalogs.rs")),
    ("settings", include_str!("../settings.rs")),
    ("reseed", include_str!("../reseed.rs")),
];

/// The scanned module each `.merge(…)` in `body` merges. Fails on a merge
/// that is not `super::<module>::routes()` (a `crate::` path, a helper
/// function, a router in a variable) and on a nested router, since the scan
/// could not follow those.
fn merged_modules(body: &str) -> Vec<&str> {
    for call in [".nest(", ".nest_service(", ".route_service("] {
        assert!(
            !body.contains(call),
            "the route scan cannot follow `{call}…)`: extend it and ROUTE_SOURCES"
        );
    }
    body.match_indices(".merge(")
        .map(|(i, m)| {
            let arg = &body[i + m.len()..];
            let arg = &arg[..arg.find(')').map_or(arg.len(), |j| j + 1)];
            let module = arg
                .trim()
                .strip_prefix("super::")
                .and_then(|a| a.strip_suffix("::routes()"))
                .filter(|m| ROUTE_SOURCES.iter().any(|(known, _)| known == m));
            module.unwrap_or_else(|| {
                panic!(
                    "the route scan cannot follow `.merge({arg}`: merge \
                     `super::<module>::routes()` with the module in ROUTE_SOURCES"
                )
            })
        })
        .collect()
}

#[test]
fn route_scan_rejects_merges_it_cannot_follow() {
    assert_eq!(
        merged_modules("Router::new()\n.merge(super::agent::routes())"),
        ["agent"]
    );
    for body in [
        ".merge(crate::web::agent::routes())",
        ".merge(agent::routes())",
        ".merge(helper())",
        ".merge(super::unknown::routes())",
        ".merge(router)",
        ".nest(\"/x\", super::agent::routes())",
    ] {
        let caught = std::panic::catch_unwind(|| merged_modules(body)).is_err();
        assert!(caught, "{body} passed the route scan");
    }
}

#[test]
fn every_router_route_is_documented_and_back() {
    let mut merged = BTreeSet::new();
    for (module, source) in ROUTE_SOURCES {
        for m in merged_modules(routes_fn(source)) {
            assert!(merged.insert(m), "{m} is merged twice ({module})");
        }
    }
    let known: BTreeSet<&str> = ROUTE_SOURCES[1..].iter().map(|(m, _)| *m).collect();
    assert_eq!(
        merged, known,
        "the modules merged into /api/v2 changed: update ROUTE_SOURCES and the OpenAPI document"
    );
    let mut routed = BTreeSet::new();
    for (module, source) in ROUTE_SOURCES {
        for route in routes_in(routes_fn(source)) {
            assert!(
                routed.insert(route.clone()),
                "{route:?} routed twice ({module})"
            );
        }
    }
    assert!(routed.len() > 40, "the route scan found only {routed:?}");
    let documented = spec_operations(&spec());
    let undocumented: Vec<_> = routed.difference(&documented).collect();
    let unrouted: Vec<_> = documented.difference(&routed).collect();
    assert!(
        undocumented.is_empty(),
        "routes missing from the OpenAPI document (crates/server/src/web/openapi.rs): {undocumented:?}"
    );
    assert!(
        unrouted.is_empty(),
        "documented operations with no route: {unrouted:?}"
    );
}

/// `memory.default.lineitem(l_orderkey, l_comment)`, three rows.
fn engine() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("l_orderkey", ArrowDataType::Int64, false),
        Field::new("l_comment", ArrowDataType::Utf8, true),
    ]));
    let infos = schema
        .fields()
        .iter()
        .map(|f| ColumnInfo {
            name: f.name().clone(),
            data_type: DataType::try_from(f.data_type().clone()).unwrap(),
            nullable: f.is_nullable(),
        })
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2, 3])),
        Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
    ];
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    let default_schema = Arc::new(MemorySchema::new());
    default_schema.register_table("lineitem", Arc::new(MemoryTable::new(infos, vec![batch])));
    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", default_schema);
    let cm = CatalogManager::new("memory", "default");
    cm.register_catalog("memory", memory.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory, "default")),
    );
    (Arc::new(cm), Arc::new(registry))
}

/// Every route served: the agent API, live catalogs (whose builds always
/// succeed), admission control and a heartbeating worker.
fn full_state(password: bool) -> WebState {
    let mut state = with_authz(web_state(password, None), None, &["root"]);
    let (cm, registry) = engine();
    state.agent = Some(AgentQueryService::new(
        cm,
        registry,
        state.query_tracker.clone(),
        AgentLimits::default(),
    ));
    state.catalogs = Some(LiveCatalogs::with_test_builder(
        Arc::new(CatalogManager::new("lake", "default")),
        Arc::new(ConnectorRegistry::new()),
        Box::new(|_| {
            let catalog = Arc::new(MemoryCatalog::new());
            Ok(BuiltCatalog {
                provider: catalog.clone(),
                connector: Arc::new(MemoryConnectorFactory::new(catalog, "default")),
            })
        }),
    ));
    state.admission = Some(arneb_scheduler::AdmissionController::new(8, 256));
    state
        .node_registry
        .heartbeat("w1".into(), "http://127.0.0.1:1".into(), 256);
    state
}

fn concrete(template: &str) -> String {
    template
        .replace("{id}", "0123456789abcdef")
        .replace("{name}", "alice")
        .replace("{catalog}", "memory")
        .replace("{schema}", "default")
        .replace("{table}", "lineitem")
}

fn is_fallback(status: StatusCode, body: &Value) -> bool {
    status == StatusCode::NOT_FOUND && body["error"]["message"] == "no such endpoint"
}

#[tokio::test]
async fn router_answers_every_documented_operation() {
    let state = full_state(false);
    let spec = spec();
    for (path, item) in spec["paths"].as_object().unwrap() {
        let uri = concrete(path);
        for method in METHODS {
            let m = Method::from_bytes(method.to_uppercase().as_bytes()).unwrap();
            let (status, body) = call(&state, m, &uri, None, None).await;
            if item.get(method).is_some() {
                assert!(
                    status != StatusCode::METHOD_NOT_ALLOWED && !is_fallback(status, &body),
                    "{method} {path} is documented but not routed: {status} {body}"
                );
            } else {
                assert_eq!(
                    status,
                    StatusCode::METHOD_NOT_ALLOWED,
                    "{method} {path} is routed but not documented: {body}"
                );
            }
        }
    }
    // Only health, the document and logging in are open.
    for (method, path) in spec_operations(&spec) {
        let op = &spec["paths"][&path][&method];
        let open = op.get("security") == Some(&json!([]));
        let m = Method::from_bytes(method.to_uppercase().as_bytes()).unwrap();
        assert_eq!(
            !open,
            requires_auth(&m, &concrete(&path), false, false),
            "{method} {path}: the document's security disagrees with the auth layer"
        );
    }
}

/// A client of the real router that validates every response against the
/// document and records which operations answered with a success.
struct Session {
    state: WebState,
    spec: Value,
    succeeded: BTreeSet<(String, String)>,
    answered: BTreeMap<(String, String), BTreeSet<u16>>,
}

impl Session {
    async fn call(
        &mut self,
        method: Method,
        template: &str,
        params: &[&str],
        query: &str,
        auth: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut uri = template.to_owned();
        for p in params {
            let open = uri.find('{').expect("a path parameter to fill");
            let close = open + uri[open..].find('}').unwrap();
            uri.replace_range(open..=close, p);
        }
        assert!(!uri.contains('{'), "{template}: unfilled parameters");
        uri.push_str(query);
        let (status, value) = call(&self.state, method.clone(), &uri, auth, body).await;
        let key = (method.as_str().to_lowercase(), template.to_owned());
        let op = self
            .spec
            .pointer(&format!(
                "/paths/{}/{}",
                template.replace('~', "~0").replace('/', "~1"),
                key.0
            ))
            .unwrap_or_else(|| panic!("{key:?} is not in the document"))
            .clone();
        let code = status.as_u16();
        let responses = &op["responses"];
        let response = responses
            .get(code.to_string())
            .or_else(|| responses.get(format!("{}XX", code / 100)))
            .unwrap_or_else(|| panic!("{key:?} answered {code}, which is not documented: {value}"));
        let response = match response.get("$ref") {
            Some(Value::String(r)) => resolve(&self.spec, r).clone(),
            _ => response.clone(),
        };
        match response.pointer("/content/application~1json/schema") {
            Some(schema) => {
                let mut errors = Vec::new();
                validate(&self.spec, schema, &value, "", &mut errors);
                assert!(
                    errors.is_empty(),
                    "{key:?} {code}: the body does not fit the document:\n{}\n{value:#}",
                    errors.join("\n")
                );
            }
            None => assert!(
                value.is_null(),
                "{key:?} {code}: expected no body, got {value}"
            ),
        }
        if status.is_success() {
            self.succeeded.insert(key.clone());
        }
        self.answered.entry(key).or_default().insert(code);
        (status, value)
    }
}

fn schema_ref_to(name: &str) -> Value {
    json!({"$ref": format!("#/components/schemas/{name}")})
}

fn config_file(dir: &std::path::Path) -> std::path::PathBuf {
    let mut text = String::from("[auth]\ntype = \"password\"\n");
    for (name, pw) in [
        ("alice", "secret"),
        ("bob", "hunter2"),
        ("root", "rootpw"),
        ("ops", "opspw"),
        ("carol", "carolpw"),
    ] {
        let verifier = ScramVerifier::from_password(pw, b"0123456789abcdef", 4096);
        text.push_str(&format!(
            "[[auth.users]]\nname = \"{name}\"\npassword_hash = \"{verifier}\"\n"
        ));
    }
    let path = dir.join("arneb.toml");
    std::fs::write(&path, text).unwrap();
    path
}

/// The worked session of `docs/guide/http-api.md`, then every manage route,
/// each response validated against the document; every operation must
/// answer with a success at least once.
#[tokio::test]
async fn responses_match_the_document() {
    // A settings change and the re-seed move the global slow-query threshold.
    let _threshold = crate::web::settings::THRESHOLD_TEST_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut state = full_state(true);
    state.config_path = Some(config_file(dir.path()));
    let mut s = Session {
        state,
        spec: spec(),
        succeeded: BTreeSet::new(),
        answered: BTreeMap::new(),
    };
    let root = basic("root", "rootpw");
    let root = Some(root.as_str());
    let (get, post, put, patch, delete) = (
        Method::GET,
        Method::POST,
        Method::PUT,
        Method::PATCH,
        Method::DELETE,
    );

    // Server and sessions.
    s.call(get.clone(), "/api/v2/health", &[], "", None, None)
        .await;
    s.call(get.clone(), "/api/v2/openapi.json", &[], "", None, None)
        .await;
    s.call(get.clone(), "/api/v2/info", &[], "", root, None)
        .await;
    s.call(get.clone(), "/api/v2/whoami", &[], "", None, None)
        .await;
    let (_, session) = s
        .call(
            post.clone(),
            "/api/v2/sessions",
            &[],
            "",
            None,
            Some(json!({"user": "root", "password": "rootpw"})),
        )
        .await;
    let bearer = format!("Bearer {}", session["token"].as_str().unwrap());
    s.call(get.clone(), "/api/v2/whoami", &[], "", Some(&bearer), None)
        .await;
    s.call(
        delete.clone(),
        "/api/v2/sessions/current",
        &[],
        "",
        Some(&bearer),
        None,
    )
    .await;
    s.call(
        post.clone(),
        "/api/v2/sessions",
        &[],
        "",
        None,
        Some(json!({"user": "root", "password": "wrong"})),
    )
    .await;

    // Own tokens.
    let (_, token) = s
        .call(
            post.clone(),
            "/api/v2/tokens",
            &[],
            "",
            root,
            Some(json!({"name": "ci", "expires_in_days": 30})),
        )
        .await;
    let token_id = token["id"].as_str().unwrap().to_owned();
    s.call(get.clone(), "/api/v2/tokens", &[], "", root, None)
        .await;
    s.call(
        delete.clone(),
        "/api/v2/tokens/{id}",
        &[&token_id],
        "",
        root,
        None,
    )
    .await;
    s.call(
        delete.clone(),
        "/api/v2/tokens/{id}",
        &["nothex"],
        "",
        root,
        None,
    )
    .await;

    // Discovery.
    s.call(get.clone(), "/api/v2/catalogs", &[], "", root, None)
        .await;
    s.call(
        get.clone(),
        "/api/v2/catalogs/{catalog}/schemas",
        &["memory"],
        "",
        root,
        None,
    )
    .await;
    s.call(
        get.clone(),
        "/api/v2/catalogs/{catalog}/schemas",
        &["nope"],
        "",
        root,
        None,
    )
    .await;
    s.call(
        get.clone(),
        "/api/v2/catalogs/{catalog}/schemas/{schema}/tables",
        &["memory", "default"],
        "?prefix=line&limit=5",
        root,
        None,
    )
    .await;
    let table = ["memory", "default", "lineitem"];
    s.call(
        get.clone(),
        "/api/v2/catalogs/{catalog}/schemas/{schema}/tables/{table}",
        &table,
        "",
        root,
        None,
    )
    .await;
    s.call(
        get.clone(),
        "/api/v2/catalogs/{catalog}/schemas/{schema}/tables/{table}/sample",
        &table,
        "?rows=2",
        root,
        None,
    )
    .await;
    s.call(
        get.clone(),
        "/api/v2/catalogs/{catalog}/schemas/{schema}/tables/{table}/profile",
        &table,
        "",
        root,
        None,
    )
    .await;
    s.call(post.clone(), "/api/v2/explain", &[], "", root,
        Some(json!({"sql": "SELECT count(*) FROM lineitem", "catalog": "memory", "schema": "default"})))
        .await;

    // Statements: a full result, a truncated one, and errors.
    let (status, submitted) = s
        .call(
            post.clone(),
            "/api/v2/statements",
            &[],
            "?wait_ms=5000",
            root,
            Some(json!({
                "sql": "SELECT l_orderkey, l_comment FROM memory.default.lineitem",
                "read_only": true,
                "max_scan_bytes": 1u64 << 40,
                "tags": {"agent": "openapi-test", "task": "coverage"},
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{submitted}");
    let id = submitted["id"].as_str().unwrap().to_owned();
    s.call(
        get.clone(),
        "/api/v2/statements/{id}",
        &[&id],
        "?wait_ms=1000",
        root,
        None,
    )
    .await;
    s.call(
        get.clone(),
        "/api/v2/statements/{id}/results",
        &[&id],
        "?cursor=1&max_bytes=65536",
        root,
        None,
    )
    .await;
    s.call(get.clone(), "/api/v2/queries", &[], "", root, None)
        .await;
    s.call(get.clone(), "/api/v2/queries/{id}", &[&id], "", root, None)
        .await;
    s.call(
        delete.clone(),
        "/api/v2/queries/{id}",
        &[&id],
        "?dry_run=true",
        root,
        None,
    )
    .await;
    s.call(
        delete.clone(),
        "/api/v2/queries/{id}",
        &[&id],
        "",
        root,
        None,
    )
    .await;
    s.call(
        delete.clone(),
        "/api/v2/statements/{id}",
        &[&id],
        "",
        root,
        None,
    )
    .await;
    s.call(
        get.clone(),
        "/api/v2/statements/{id}",
        &[&id],
        "",
        root,
        None,
    )
    .await;
    let (_, truncated) = s
        .call(
            post.clone(),
            "/api/v2/statements",
            &[],
            "?wait_ms=5000",
            root,
            Some(json!({"sql": "SELECT * FROM memory.default.lineitem", "max_rows": 1})),
        )
        .await;
    assert_eq!(truncated["truncated_by"], "max_rows", "{truncated}");
    s.call(
        post.clone(),
        "/api/v2/statements",
        &[],
        "?wait_ms=5000",
        root,
        Some(json!({"sql": "SELECT l_ordrkey FROM memory.default.lineitem"})),
    )
    .await;
    let (_, failed) = s
        .call(
            post.clone(),
            "/api/v2/statements",
            &[],
            "?wait_ms=5000",
            root,
            Some(json!({"sql": "SELECT 1 / 0"})),
        )
        .await;
    assert_eq!(failed["state"], "failed", "{failed}");
    s.call(
        post.clone(),
        "/api/v2/statements",
        &[],
        "",
        root,
        Some(json!({"sql": "SELEC"})),
    )
    .await;
    s.call(
        post.clone(),
        "/api/v2/statements",
        &[],
        "",
        root,
        Some(json!({})),
    )
    .await;

    // Cluster and workers.
    s.call(get.clone(), "/api/v2/cluster", &[], "", root, None)
        .await;
    s.call(get.clone(), "/api/v2/cluster/workers", &[], "", root, None)
        .await;
    s.call(get.clone(), "/api/v2/workers", &[], "?limit=10", root, None)
        .await;
    s.call(get.clone(), "/api/v2/workers/{id}", &["w1"], "", root, None)
        .await;
    s.call(get.clone(), "/api/v2/workers/{id}", &["w9"], "", root, None)
        .await;
    for op in ["cordon", "drain", "uncordon"] {
        let path = format!("/api/v2/workers/{{id}}/{op}");
        s.call(post.clone(), &path, &["w1"], "?dry_run=true", root, None)
            .await;
        s.call(post.clone(), &path, &["w1"], "", root, None).await;
    }

    // Admission.
    s.call(get.clone(), "/api/v2/admission", &[], "", root, None)
        .await;
    s.call(
        put.clone(),
        "/api/v2/admission",
        &[],
        "",
        root,
        Some(json!({"max_running_queries": 4})),
    )
    .await;
    s.call(
        put.clone(),
        "/api/v2/admission",
        &[],
        "",
        root,
        Some(json!({"bogus": 1})),
    )
    .await;
    s.call(delete.clone(), "/api/v2/admission", &[], "", root, None)
        .await;

    // Access rules.
    s.call(get.clone(), "/api/v2/access-rules", &[], "", root, None)
        .await;
    let rules = json!({"system_information": [{"user": "root", "allow": ["read", "write"]}, {"allow": ["read"]}]});
    s.call(
        put.clone(),
        "/api/v2/access-rules",
        &[],
        "?dry_run=true",
        root,
        Some(rules.clone()),
    )
    .await;
    s.call(
        put.clone(),
        "/api/v2/access-rules",
        &[],
        "",
        root,
        Some(rules),
    )
    .await;
    s.call(delete.clone(), "/api/v2/access-rules", &[], "", root, None)
        .await;

    // Users and their tokens.
    s.call(get.clone(), "/api/v2/users", &[], "", root, None)
        .await;
    s.call(
        post.clone(),
        "/api/v2/users",
        &[],
        "",
        root,
        Some(json!({"name": "dave", "password": "davepass1"})),
    )
    .await;
    s.call(
        post.clone(),
        "/api/v2/users",
        &[],
        "",
        root,
        Some(json!({"name": "dave", "password": "davepass1"})),
    )
    .await;
    let (_, issued) = s
        .call(
            post.clone(),
            "/api/v2/users/{name}/tokens",
            &["dave"],
            "",
            root,
            Some(json!({"name": "etl"})),
        )
        .await;
    let dave_token = issued["result"]["id"].as_str().unwrap().to_owned();
    s.call(
        get.clone(),
        "/api/v2/users/{name}/tokens",
        &["dave"],
        "",
        root,
        None,
    )
    .await;
    s.call(
        delete.clone(),
        "/api/v2/users/{name}/tokens/{id}",
        &["dave", &dave_token],
        "",
        root,
        None,
    )
    .await;
    s.call(
        patch.clone(),
        "/api/v2/users/{name}",
        &["dave"],
        "",
        root,
        Some(json!({"password": "davepass2"})),
    )
    .await;
    s.call(
        delete.clone(),
        "/api/v2/users/{name}",
        &["dave"],
        "",
        root,
        None,
    )
    .await;

    // Catalog definitions.
    let spec = json!({"name": "pg2", "type": "postgresql",
        "connection_url": "postgresql://arneb:pw@127.0.0.1:1/arneb"});
    s.call(
        post.clone(),
        "/api/v2/catalog-configs",
        &[],
        "?dry_run=true",
        root,
        Some(spec.clone()),
    )
    .await;
    s.call(
        post.clone(),
        "/api/v2/catalog-configs",
        &[],
        "",
        root,
        Some(spec.clone()),
    )
    .await;
    s.call(get.clone(), "/api/v2/catalog-configs", &[], "", root, None)
        .await;
    let (_, one) = s
        .call(
            get.clone(),
            "/api/v2/catalog-configs/{name}",
            &["pg2"],
            "",
            root,
            None,
        )
        .await;
    s.call(
        put.clone(),
        "/api/v2/catalog-configs/{name}",
        &["pg2"],
        "",
        root,
        Some(one["spec"].clone()),
    )
    .await;
    s.call(
        delete.clone(),
        "/api/v2/catalog-configs/{name}",
        &["pg2"],
        "",
        root,
        None,
    )
    .await;

    // Settings and re-seed.
    let (_, settings) = s
        .call(get.clone(), "/api/v2/settings", &[], "", root, None)
        .await;
    s.call(
        patch.clone(),
        "/api/v2/settings",
        &[],
        "",
        root,
        Some(json!({"slow_query_threshold_ms": settings["slow_query_threshold_ms"]})),
    )
    .await;
    s.call(
        post.clone(),
        "/api/v2/state/reseed",
        &[],
        "?dry_run=true",
        root,
        None,
    )
    .await;
    s.call(post.clone(), "/api/v2/state/reseed", &[], "", root, None)
        .await;

    // The audit log saw all of it.
    s.call(get.clone(), "/api/v2/audit", &[], "?limit=500", root, None)
        .await;
    s.call(get.clone(), "/api/v2/audit", &[], "?limit=0", root, None)
        .await;

    // Errors from the router itself.
    s.call(get.clone(), "/api/v2/info", &[], "", None, None)
        .await;
    // Not operations of the document, but still the error envelope.
    for (method, path, expected) in [
        (
            patch.clone(),
            "/api/v2/health",
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (get.clone(), "/api/v2/nope", StatusCode::NOT_FOUND),
    ] {
        let (status, body) = call(&s.state, method, path, root, None).await;
        assert_eq!(status, expected);
        let mut errors = Vec::new();
        validate(
            &s.spec,
            &schema_ref_to("ErrorEnvelope"),
            &body,
            "",
            &mut errors,
        );
        assert!(errors.is_empty(), "{path}: {errors:?} {body}");
    }

    let missing: Vec<_> = spec_operations(&s.spec)
        .difference(&s.succeeded)
        .cloned()
        .collect();
    assert!(
        missing.is_empty(),
        "operations never answered with a success here (statuses seen: {:?}): {missing:?}",
        missing
            .iter()
            .map(|k| s.answered.get(k))
            .collect::<Vec<_>>()
    );
}

/// `docs/public/openapi.json` is the served document, with `info.version`
/// `2` (the API's) instead of the server's, so a release does not make it
/// stale. `ARNEB_BLESS_OPENAPI=1` rewrites it.
#[test]
fn checked_in_copy_is_current() {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/public/openapi.json");
    let mut current = spec();
    current["info"]["version"] = json!("2");
    let text = serde_json::to_string_pretty(&current).unwrap() + "\n";
    if std::env::var_os("ARNEB_BLESS_OPENAPI").is_some() {
        std::fs::write(&path, &text).unwrap();
        return;
    }
    // Compared as JSON, so the key order of the file does not matter.
    let on_disk: Option<Value> = std::fs::read_to_string(&path)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok());
    assert!(
        on_disk.as_ref() == Some(&current),
        "docs/public/openapi.json is stale: run `ARNEB_BLESS_OPENAPI=1 cargo test -p arneb-server openapi` and commit it"
    );
}
