//! MCP resources: the catalog as browsable `arneb://` URIs.
//!
//! - `arneb://{catalog}`: the catalog's schemas.
//! - `arneb://{catalog}/{schema}`: the schema's tables.
//! - `arneb://{catalog}/{schema}/{table}`: the table's columns, types and
//!   statistics (row count and size where the connector knows them).
//!
//! Each name is one path segment, percent-encoded where it holds anything
//! but letters, digits and `-._~`. Every read and listing runs as the
//! caller through the same [`AgentQueryService`] calls as the discovery
//! tools and `/api/v2` routes, so the access rules apply unchanged. No
//! table data is read.
//!
//! `resources/list` walks catalogs, then each catalog's schemas, then each
//! schema's tables, in name order, a page at a time ([`PAGE_SIZE`]); the
//! cursor is the last URI's names, so a page only lists what it needs. The
//! virtual `information_schema` schemas and the `system` catalog are left
//! out of the listing (they stay readable). The three URI templates cover
//! everything else, such as tables past a listing's `max_rows` ceiling.

use arneb_protocol::agent::discovery::{ListRequest, Listing};
use arneb_protocol::agent::AgentQueryService;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use rmcp::model::{
    ListResourceTemplatesResult, ListResourcesResult, ReadResourceResult, Resource,
    ResourceContents, ResourceTemplate,
};
use rmcp::ErrorData;
use serde::Serialize;

use crate::web::error::{ApiError, ErrorCode};

/// URI scheme of every resource.
pub(super) const SCHEME: &str = "arneb://";

/// Most resources one `resources/list` page holds.
pub(super) const PAGE_SIZE: usize = 100;

const MIME: &str = "application/json";

/// The names a resource URI addresses: a catalog, a schema or a table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Path(Vec<String>);

impl Path {
    /// `arneb://` and the names, each percent-encoded.
    pub(super) fn uri(&self) -> String {
        let segments: Vec<String> = self.0.iter().map(|s| encode(s)).collect();
        format!("{SCHEME}{}", segments.join("/"))
    }

    /// Parses an `arneb://` URI of one to three non-empty names.
    pub(super) fn parse(uri: &str) -> Result<Self, ErrorData> {
        let bad = |why: &str| {
            ErrorData::invalid_params(
                format!("{why}: {uri}"),
                Some(serde_json::json!({
                    "hint": "use arneb://{catalog}, arneb://{catalog}/{schema} \
                             or arneb://{catalog}/{schema}/{table}"
                })),
            )
        };
        let rest = uri
            .strip_prefix(SCHEME)
            .ok_or_else(|| bad("not an arneb:// URI"))?;
        let rest = rest.strip_suffix('/').unwrap_or(rest);
        let names = rest
            .split('/')
            .map(|s| decode(s).ok_or_else(|| bad("bad percent-encoding")))
            .collect::<Result<Vec<_>, _>>()?;
        if names.is_empty() || names.len() > 3 || names.iter().any(String::is_empty) {
            return Err(bad("expected one to three names"));
        }
        Ok(Path(names))
    }
}

/// Percent-encodes everything but RFC 3986 unreserved characters.
fn encode(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Decodes `%XX` escapes; `None` for a malformed escape or non-UTF-8 result.
fn decode(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = segment.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The resource templates: one per level.
pub(super) fn templates() -> ListResourceTemplatesResult {
    let t = |template: &str, name: &str, title: &str, description: &str| {
        ResourceTemplate::new(template, name)
            .with_title(title)
            .with_description(description)
            .with_mime_type(MIME)
    };
    ListResourceTemplatesResult::with_all_items(vec![
        t(
            "arneb://{catalog}/{schema}/{table}",
            "table",
            "Table",
            "A table's columns with types and nullability, and its row count and size \
             when known. No rows are read.",
        ),
        t(
            "arneb://{catalog}/{schema}",
            "schema",
            "Schema",
            "The tables of a schema, sorted.",
        ),
        t(
            "arneb://{catalog}",
            "catalog",
            "Catalog",
            "The schemas of a catalog, sorted.",
        ),
    ])
}

/// A cursor: the names of the last resource of the previous page.
fn encode_cursor(path: &Path) -> String {
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(&path.0).unwrap_or_default())
}

fn decode_cursor(cursor: &str) -> Result<Path, ErrorData> {
    URL_SAFE_NO_PAD
        .decode(cursor)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).ok())
        .filter(|names| (1..=3).contains(&names.len()))
        .map(Path)
        .ok_or_else(|| ErrorData::invalid_params("invalid cursor", None))
}

/// Left out of the listing: the virtual metadata catalog and schemas.
fn is_virtual(catalog: &str, schema: Option<&str>) -> bool {
    catalog == "system" || schema == Some("information_schema")
}

fn resource(path: &Path) -> Resource {
    let (title, description) = match path.0.as_slice() {
        [c] => (format!("Catalog {c}"), "Its schemas."),
        [c, s] => (format!("Schema {c}.{s}"), "Its tables."),
        _ => (
            format!("Table {}", path.0.join(".")),
            "Columns, types, row count and size.",
        ),
    };
    Resource::new(path.uri(), path.0.join("."))
        .with_title(title)
        .with_description(description)
        .with_mime_type(MIME)
}

/// One page of `resources/list` for `user`, after `cursor`.
pub(super) async fn list(
    svc: &AgentQueryService,
    user: &str,
    cursor: Option<&str>,
    page_size: usize,
) -> Result<ListResourcesResult, ErrorData> {
    let after = cursor.map(decode_cursor).transpose()?;
    // Every listing asks for the ceiling, so a page skips names it already
    // sent without another round trip; past the ceiling, the templates
    // still reach a table.
    let all = ListRequest {
        prefix: None,
        limit: Some(svc.limits().max_rows),
    };
    let names = |listing: Listing| listing.items.into_iter().map(|n| n.name);
    // Whether a descendant of `p` can still follow the cursor.
    let open = |p: &Path| match &after {
        None => true,
        Some(a) => p >= &Path(a.0[..p.0.len().min(a.0.len())].to_vec()),
    };
    let fresh = |p: &Path| after.as_ref().is_none_or(|a| p > a);

    let mut out: Vec<Path> = Vec::new();
    let full = |out: &Vec<Path>| out.len() > page_size;
    let catalogs = svc
        .list_catalogs(user, &all)
        .await
        .map_err(|e| to_error(e.into()))?;
    'walk: for c in names(catalogs) {
        let cp = Path(vec![c.clone()]);
        if is_virtual(&c, None) || !open(&cp) {
            continue;
        }
        if fresh(&cp) {
            out.push(cp);
            if full(&out) {
                break 'walk;
            }
        }
        // A catalog whose schemas cannot be listed (its metastore is down,
        // say) still lists, without children, rather than failing the page.
        let schemas = match svc.list_schemas(user, &c, &all).await {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!(catalog = %c, error = %e.message, "MCP resources: cannot list schemas");
                continue;
            }
        };
        for s in names(schemas) {
            let sp = Path(vec![c.clone(), s.clone()]);
            if is_virtual(&c, Some(&s)) || !open(&sp) {
                continue;
            }
            if fresh(&sp) {
                out.push(sp);
                if full(&out) {
                    break 'walk;
                }
            }
            let tables = match svc.list_tables(user, &c, &s, &all).await {
                Ok(l) => l,
                Err(e) => {
                    tracing::warn!(catalog = %c, schema = %s, error = %e.message,
                                   "MCP resources: cannot list tables");
                    continue;
                }
            };
            for t in names(tables) {
                let tp = Path(vec![c.clone(), s.clone(), t]);
                if fresh(&tp) {
                    out.push(tp);
                    if full(&out) {
                        break 'walk;
                    }
                }
            }
        }
    }
    // One past the page says another page follows.
    let next = (out.len() > page_size).then(|| {
        out.truncate(page_size);
        encode_cursor(out.last().expect("a full page"))
    });
    let mut result = ListResourcesResult::with_all_items(out.iter().map(resource).collect());
    result.next_cursor = next;
    Ok(result)
}

/// A schema's or catalog's children, as a resource body.
#[derive(Serialize)]
struct Children<'a> {
    catalog: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schemas: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tables: Option<Vec<String>>,
    total: usize,
    truncated: bool,
}

/// `resources/read` for `user`: compact JSON of the addressed object.
pub(super) async fn read(
    svc: &AgentQueryService,
    user: &str,
    uri: &str,
) -> Result<ReadResourceResult, ErrorData> {
    let path = Path::parse(uri)?;
    let all = ListRequest::default();
    let body = match path.0.as_slice() {
        [c] => {
            let l = svc.list_schemas(user, c, &all).await;
            let l = l.map_err(|e| to_error(e.into()))?;
            serde_json::to_string(&Children {
                catalog: c,
                schema: None,
                total: l.total,
                truncated: l.truncated,
                schemas: Some(l.items.into_iter().map(|n| n.name).collect()),
                tables: None,
            })
        }
        [c, s] => {
            let l = svc.list_tables(user, c, s, &all).await;
            let l = l.map_err(|e| to_error(e.into()))?;
            serde_json::to_string(&Children {
                catalog: c,
                schema: Some(s),
                total: l.total,
                truncated: l.truncated,
                schemas: None,
                tables: Some(l.items.into_iter().map(|n| n.name).collect()),
            })
        }
        [c, s, t] => {
            let d = svc.describe_table(user, c, s, t, None).await;
            serde_json::to_string(&d.map_err(|e| to_error(e.into()))?)
        }
        _ => unreachable!("Path::parse keeps one to three names"),
    }
    .map_err(|e| ErrorData::internal_error(format!("resource is not serializable: {e}"), None))?;
    // The URI as the client sent it, so it matches the request.
    Ok(ReadResourceResult::new(vec![ResourceContents::text(
        body, uri,
    )
    .with_mime_type(MIME)]))
}

/// A JSON-RPC error for a failed read or listing: `resource_not_found`
/// (-32002) for a missing or hidden object, `invalid_params` for a bad
/// argument, else internal. `data` is the `/api/v2` error body (code, hint,
/// candidates).
pub(super) fn to_error(e: ApiError) -> ErrorData {
    let data = serde_json::to_value(&e).ok();
    match e.code {
        ErrorCode::NotFound
        | ErrorCode::CatalogNotFound
        | ErrorCode::SchemaNotFound
        | ErrorCode::TableNotFound
        | ErrorCode::Forbidden => ErrorData::resource_not_found(e.message, data),
        ErrorCode::InvalidArgument => ErrorData::invalid_params(e.message, data),
        _ => ErrorData::internal_error(e.message, data),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uris_round_trip_with_odd_names() {
        for names in [
            vec!["memory"],
            vec!["memory", "default"],
            vec!["memory", "default", "my table/2024 %ü\""],
        ] {
            let p = Path(names.iter().map(|s| s.to_string()).collect());
            let uri = p.uri();
            assert!(uri.starts_with("arneb://"), "{uri}");
            assert_eq!(uri.matches('/').count(), 1 + names.len(), "{uri}");
            assert_eq!(Path::parse(&uri).unwrap(), p, "{uri}");
        }
        assert_eq!(
            Path(vec!["a".into(), "b c".into()]).uri(),
            "arneb://a/b%20c"
        );
    }

    #[test]
    fn bad_uris_are_invalid_params() {
        for uri in [
            "file:///x",
            "arneb://",
            "arneb://a//t",
            "arneb://a/b/c/d",
            "arneb://a/%zz",
            "arneb://a/%ff",
        ] {
            let e = Path::parse(uri).unwrap_err();
            assert_eq!(e.code, rmcp::model::ErrorCode::INVALID_PARAMS, "{uri}");
        }
        // A trailing slash is tolerated.
        assert_eq!(Path::parse("arneb://a/").unwrap(), Path(vec!["a".into()]));
    }

    #[test]
    fn cursors_round_trip_and_bad_ones_are_refused() {
        let p = Path(vec!["c".into(), "s".into(), "t".into()]);
        assert_eq!(decode_cursor(&encode_cursor(&p)).unwrap(), p);
        assert!(decode_cursor("not base64!").is_err());
        assert!(decode_cursor(&URL_SAFE_NO_PAD.encode("[]")).is_err());
    }

    #[test]
    fn errors_map_to_json_rpc_codes() {
        let e = to_error(ApiError::new(ErrorCode::TableNotFound, "no").with_hint("h"));
        assert_eq!(e.code, rmcp::model::ErrorCode::RESOURCE_NOT_FOUND);
        assert_eq!(e.data.unwrap()["code"], "table_not_found");
        let e = to_error(ApiError::new(ErrorCode::InvalidArgument, "bad"));
        assert_eq!(e.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    }
}
