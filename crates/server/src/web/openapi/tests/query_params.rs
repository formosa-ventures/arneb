//! The documented query parameters against the structs the handlers read
//! them into (`Query<T>`): the same names, types and required-ness.
//!
//! Each routed handler's signature is read from its source file, like the
//! route scan does, so a handler that starts taking a `Query<T>` (or stops)
//! is checked without anyone listing it. The struct's field names come from
//! what `#[derive(Deserialize)]` hands to `deserialize_struct`; its types and
//! required-ness are probed by parsing query strings with axum's own
//! `Query` extractor, as the handler does.

use std::collections::{BTreeMap, BTreeSet};

use axum::extract::Query;
use axum::http::Uri;
use serde::de::{self, DeserializeOwned, Visitor};
use serde_json::Value;

use super::{handlers_in, resolve, routes_fn, HANDLER_SOURCES, ROUTE_SOURCES};
use crate::web::openapi::spec;

/// A deserializer that only records the field names a derived struct asks
/// for, then fails.
struct FieldProbe<'a>(&'a mut Option<&'static [&'static str]>);

impl<'de> de::Deserializer<'de> for FieldProbe<'_> {
    type Error = de::value::Error;

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
        Err(de::Error::custom("not a struct"))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        _: V,
    ) -> Result<V::Value, Self::Error> {
        *self.0 = Some(fields);
        Err(de::Error::custom("probed"))
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map enum identifier ignored_any
    }
}

/// A handler's query struct: its field names, and whether a query string
/// parses into it.
struct Params {
    fields: BTreeSet<&'static str>,
    parses: fn(&str) -> bool,
}

fn parses<T: DeserializeOwned>(query: &str) -> bool {
    let uri: Uri = format!("/probe?{query}").parse().unwrap();
    Query::<T>::try_from_uri(&uri).is_ok()
}

fn params<T: DeserializeOwned>() -> Params {
    let mut fields = None;
    let _ = T::deserialize(FieldProbe(&mut fields));
    let fields = fields.expect(
        "the query struct is not a plain derived struct (`#[serde(flatten)]`?): \
         the probe cannot read its fields",
    );
    Params {
        fields: fields.iter().copied().collect(),
        parses: parses::<T>,
    }
}

/// The struct behind `Query<ty>` in a handler of `module`. A new query
/// struct needs a line here.
fn handler_params(module: &str, ty: &str) -> Params {
    use crate::web::{agent, api, audit, catalogs, manage, users, workers};
    match (module, ty) {
        (_, "DryRun") => params::<manage::DryRun>(),
        ("v2", "ListQueryParams") => params::<api::ListQueryParams>(),
        ("agent", "ListRequest") => params::<arneb_protocol::agent::discovery::ListRequest>(),
        ("agent", "DescribeParams") => params::<agent::DescribeParams>(),
        ("agent", "SampleParams") => params::<agent::SampleParams>(),
        ("agent", "ProfileParams") => params::<agent::ProfileParams>(),
        ("agent", "WaitParams") => params::<agent::WaitParams>(),
        ("agent", "ResultsParams") => params::<agent::ResultsParams>(),
        ("audit", "AuditParams") => params::<audit::AuditParams>(),
        ("workers", "ListParams") => params::<workers::ListParams>(),
        ("users", "ListParams") => params::<users::ListParams>(),
        ("catalogs", "ListParams") => params::<catalogs::ListParams>(),
        _ => panic!("no probe for Query<{ty}> in {module}.rs: add it to handler_params"),
    }
}

fn source_of(module: &str) -> &'static str {
    ROUTE_SOURCES
        .iter()
        .chain(HANDLER_SOURCES.iter())
        .find(|(m, _)| *m == module)
        .unwrap_or_else(|| panic!("no source for module {module}: add it to HANDLER_SOURCES"))
        .1
}

/// The module and type of the `Query<…>` the handler takes, if any.
fn query_type(module: &str, handler: &str) -> Option<(String, String)> {
    let (module, name) = match handler.strip_prefix("super::") {
        Some(path) => path
            .split_once("::")
            .unwrap_or_else(|| panic!("cannot follow handler {handler}")),
        None => (module, handler),
    };
    assert!(
        name.chars().all(|c| c.is_alphanumeric() || c == '_'),
        "cannot follow handler {handler}: route a named function"
    );
    let source = source_of(module);
    // Not the test module's helpers of the same name.
    let source = source
        .find("\n#[cfg(test)]\nmod tests")
        .map_or(source, |end| &source[..end]);
    let needle = format!("fn {name}(");
    let starts: Vec<usize> = source
        .match_indices(&needle)
        .filter(|(i, _)| *i == 0 || source[..*i].ends_with(' '))
        .map(|(i, _)| i + needle.len())
        .collect();
    assert_eq!(starts.len(), 1, "fn {name} in {module}.rs: {starts:?}");
    let rest = &source[starts[0]..];
    let mut depth = 1;
    let end = rest
        .char_indices()
        .find(|&(_, c)| {
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                _ => {}
            }
            depth == 0
        })
        .expect("the end of the signature")
        .0;
    let signature = &rest[..end];
    for opaque in ["RawQuery", "Uri", "Request<", "Request,"] {
        assert!(
            !signature.contains(opaque),
            "{module}::{name} reads the query through {opaque}: the parameter check cannot follow it"
        );
    }
    let types: Vec<&str> = signature
        .match_indices("Query<")
        .map(|(i, m)| {
            let ty = &signature[i + m.len()..];
            ty[..ty.find('>').unwrap()].trim()
        })
        .collect();
    assert!(types.len() <= 1, "{module}::{name} takes {types:?}");
    types
        .first()
        .map(|ty| (module.to_owned(), (*ty).to_owned()))
}

/// A value of the documented schema: its default, else its minimum.
fn sample(schema: &Value) -> String {
    match schema["type"].as_str() {
        Some("integer") => schema
            .get("default")
            .or_else(|| schema.get("minimum"))
            .map_or_else(|| "1".to_owned(), Value::to_string),
        Some("boolean") => "true".to_owned(),
        Some("string") => "text".to_owned(),
        other => panic!("no sample for a query parameter of type {other:?}"),
    }
}

fn query_string(pairs: &[(&str, String)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Checks the documented parameters (name → parameter object) against the
/// struct; `at` names the operation in the messages.
fn check(at: &str, params: &Params, documented: &BTreeMap<String, Value>) {
    let names: BTreeSet<&str> = documented.keys().map(String::as_str).collect();
    assert_eq!(
        names, params.fields,
        "{at}: documented query parameters (left) and the handler's struct fields (right) differ"
    );
    let samples: Vec<(&str, String)> = documented
        .iter()
        .map(|(name, p)| (name.as_str(), sample(&p["schema"])))
        .collect();
    let all = query_string(&samples);
    assert!((params.parses)(&all), "{at}: ?{all} is refused");
    for (name, p) in documented {
        let schema = &p["schema"];
        let others: Vec<(&str, String)> =
            samples.iter().filter(|(k, _)| k != name).cloned().collect();
        let required = p["required"].as_bool().unwrap_or(false);
        let without = query_string(&others);
        assert_eq!(
            (params.parses)(&without),
            !required,
            "{at}: `{name}` is documented {}, but the handler {} a query without it",
            if required { "required" } else { "optional" },
            if required { "accepts" } else { "refuses" },
        );
        let mut bad = Vec::new();
        match schema["type"].as_str() {
            Some("integer") => {
                bad.push("x".to_owned());
                bad.push("1.5".to_owned());
                if schema["minimum"].as_i64().is_some_and(|m| m >= 0) {
                    bad.push("-1".to_owned());
                }
            }
            Some("boolean") => bad.push("maybe".to_owned()),
            _ => {}
        }
        for value in bad {
            let mut pairs = others.clone();
            pairs.push((name, value.clone()));
            let query = query_string(&pairs);
            assert!(
                !(params.parses)(&query),
                "{at}: `{name}` is documented as {schema}, but the handler accepts {name}={value}"
            );
        }
    }
}

/// Every routed operation's documented query parameters, by name.
pub(super) fn documented_query(spec: &Value, method: &str, path: &str) -> BTreeMap<String, Value> {
    let op = &spec["paths"][path][method];
    assert!(op.is_object(), "{method} {path} is not documented");
    op["parameters"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| match p.get("$ref").and_then(Value::as_str) {
            Some(r) => resolve(spec, r).clone(),
            None => p.clone(),
        })
        .filter(|p| p["in"] == "query")
        .map(|p| (p["name"].as_str().unwrap().to_owned(), p))
        .collect()
}

#[test]
fn query_parameters_match_the_handlers() {
    let spec = spec();
    let mut with_query = 0;
    for (module, source) in ROUTE_SOURCES {
        for (method, path, handler) in handlers_in(routes_fn(source)) {
            let documented = documented_query(&spec, &method, &path);
            let at = format!("{} {path} ({module}::{handler})", method.to_uppercase());
            match query_type(module, &handler) {
                None => assert!(
                    documented.is_empty(),
                    "{at} takes no query parameters, but the document lists {:?}",
                    documented.keys().collect::<Vec<_>>()
                ),
                Some((m, ty)) => {
                    check(&at, &handler_params(&m, &ty), &documented);
                    with_query += 1;
                }
            }
        }
    }
    // Every manage action, the listings and the statement routes.
    assert!(
        with_query > 30,
        "only {with_query} handlers take query parameters"
    );
}

#[test]
fn query_check_catches_drift() {
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Unsigned {
        limit: Option<usize>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Signed {
        limit: Option<i64>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Text {
        limit: Option<String>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Required {
        limit: usize,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Renamed {
        #[serde(rename = "max")]
        limit: Option<usize>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Extra {
        limit: Option<usize>,
        offset: Option<usize>,
    }
    let limit = serde_json::json!({
        "name": "limit", "in": "query", "required": false,
        "schema": {"type": "integer", "minimum": 1},
    });
    let documented = BTreeMap::from([("limit".to_owned(), limit)]);
    check("ok", &params::<Unsigned>(), &documented);
    for (name, p) in [
        ("signed", params::<Signed>()),
        ("text", params::<Text>()),
        ("required", params::<Required>()),
        ("renamed", params::<Renamed>()),
        ("extra", params::<Extra>()),
    ] {
        let caught = std::panic::catch_unwind(|| check(name, &p, &documented)).is_err();
        assert!(caught, "{name} passed the query check");
    }
}
