//! Index mappings → table columns.
//!
//! A mapping is a tree: an object holds further fields, which become columns
//! with a dotted name. A table can stand for several indices (an alias, a
//! data stream), whose mappings are merged.

use std::collections::{BTreeMap, HashMap, HashSet};

use arneb_common::types::{ColumnInfo, DataType, TimeUnit};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// The column holding the document's id.
pub(crate) const ID_COLUMN: &str = "_id";
/// `ignore_above` of every keyword field in an index of mode `logsdb`.
const LOGSDB_IGNORE_ABOVE: u64 = 8191;
/// `TableScan.properties` key holding the JSON-encoded [`Table`].
const TABLE_PROPERTY: &str = "elasticsearch.table";

/// What a field's values are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    /// The document's id.
    Id,
    Bool,
    Byte,
    Short,
    Int,
    Long,
    UnsignedLong,
    Float,
    Double,
    Keyword,
    Text,
    Ip,
    /// Milliseconds.
    Date,
    DateNanos,
}

impl Kind {
    fn data_type(self) -> DataType {
        match self {
            Kind::Bool => DataType::Boolean,
            Kind::Byte => DataType::Int8,
            Kind::Short => DataType::Int16,
            Kind::Int => DataType::Int32,
            Kind::Long => DataType::Int64,
            Kind::UnsignedLong => DataType::Decimal128 {
                precision: 20,
                scale: 0,
            },
            Kind::Float => DataType::Float32,
            Kind::Double => DataType::Float64,
            Kind::Id | Kind::Keyword | Kind::Text | Kind::Ip => DataType::Utf8,
            Kind::Date => DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None,
            },
            Kind::DateNanos => DataType::Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: None,
            },
        }
    }
}

/// Where a column's values are read from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Read {
    /// The search API's `fields`: values as the mapping reads them.
    Fields,
    /// The document as it was sent. For strings that `fields` would leave
    /// out for being longer than `ignore_above`.
    Source,
    /// The same value in every document.
    Constant(String),
}

/// How a column can be filtered on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Search {
    /// The indexed field: the column's own, or a `keyword` subfield.
    pub(crate) field: String,
    /// Strings longer than this (in UTF-16 units) are not in the index.
    pub(crate) ignore_above: Option<u64>,
    /// The index holds a changed value, such as one in lower case.
    pub(crate) normalized: bool,
    /// The index also holds the values by document, which sorts and
    /// aggregations read.
    pub(crate) doc_values: bool,
}

/// One column of a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub(crate) name: String,
    /// The field that holds the values: the column's own, or an alias's
    /// target.
    pub(crate) path: String,
    pub(crate) kind: Kind,
    /// Declared as an array in the mapping's `_meta`.
    pub(crate) array: bool,
    pub(crate) read: Read,
    pub(crate) search: Option<Search>,
}

impl Column {
    pub(crate) fn info(&self) -> ColumnInfo {
        let data_type = self.kind.data_type();
        ColumnInfo {
            name: self.name.clone(),
            data_type: match self.array {
                true => DataType::List(Box::new(data_type)),
                false => data_type,
            },
            nullable: self.kind != Kind::Id,
        }
    }
}

/// A table as the coordinator found it. It travels in the plan, so that
/// every node reads the same columns and the same slices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub(crate) name: String,
    pub(crate) columns: Vec<Column>,
    /// Scan partitions.
    pub(crate) slices: usize,
    /// Documents per page.
    pub(crate) page_size: usize,
}

impl Table {
    pub(crate) fn write_properties(&self, properties: &mut HashMap<String, String>) {
        let json = serde_json::to_string(self).expect("a table serializes");
        properties.insert(TABLE_PROPERTY.to_string(), json);
    }

    pub(crate) fn from_properties(properties: &HashMap<String, String>) -> Result<Self, String> {
        let json = properties
            .get(TABLE_PROPERTY)
            .ok_or_else(|| format!("missing '{TABLE_PROPERTY}' table property"))?;
        serde_json::from_str(json).map_err(|e| format!("invalid '{TABLE_PROPERTY}': {e}"))
    }
}

/// The columns of a table and the fields it hides, with the reason.
#[derive(Debug, Default)]
pub(crate) struct Columns {
    pub(crate) columns: Vec<Column>,
    pub(crate) hidden: Vec<String>,
}

/// One index's part of the answer to `GET /<name>`.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct Index {
    #[serde(default)]
    mappings: Map<String, Value>,
    #[serde(default)]
    settings: Map<String, Value>,
}

impl Index {
    /// A setting, given `flat_settings=true`.
    fn setting(&self, name: &str) -> Option<&str> {
        self.settings.get(name)?.as_str()
    }

    pub(crate) fn shards(&self) -> usize {
        self.setting("index.number_of_shards")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1)
    }

    pub(crate) fn max_result_window(&self) -> Option<usize> {
        self.setting("index.max_result_window")?.parse().ok()
    }

    /// Whether documents are stored without what the client sent, in which
    /// case the server answers searches without any values.
    fn has_no_source(&self) -> bool {
        let source = self.mappings.get("_source");
        source.and_then(|s| s.get("enabled")).is_some_and(is_false)
            || source.and_then(|s| s.get("mode")) == Some(&"disabled".into())
            || self.setting("index.mapping.source.mode") == Some("disabled")
    }

    /// Whether documents can hold values at `path` that this index does not
    /// know as a field. `_source` has them, a search does not find them. An
    /// index that adds or refuses fields it does not know holds none.
    fn may_hide(&self, path: &str) -> bool {
        let as_text = |v: &Value| v.as_str().map_or_else(|| v.to_string(), String::from);
        if self.setting("index.mapping.total_fields.ignore_dynamic_beyond_limit") == Some("true")
            || self
                .mappings
                .get("runtime")
                .is_some_and(|fields| fields.get(path).is_some())
        {
            return true;
        }
        let mut dynamic = "true".to_string();
        let mut parent = &self.mappings;
        let mut rest = path;
        loop {
            if let Some(value) = parent.get("dynamic") {
                dynamic = as_text(value);
            }
            // A name can itself have dots (`subobjects: false`).
            let found = properties(parent).and_then(|fields| {
                fields.iter().find_map(|(name, field)| {
                    let after = rest.strip_prefix(name.as_str())?;
                    let after = match after {
                        "" => after,
                        _ => after.strip_prefix('.')?,
                    };
                    Some((field.as_object()?, after))
                })
            });
            match found {
                None => {
                    return !matches!(
                        dynamic.as_str(),
                        "true" | "strict" | "strict_allow_templates"
                    )
                }
                Some((_, "")) => return false,
                Some((field, after)) => {
                    let object = matches!(
                        field.get("type").and_then(Value::as_str),
                        None | Some("object" | "passthrough")
                    );
                    if !object || field.get("enabled").is_some_and(is_false) {
                        return true;
                    }
                    parent = field;
                    rest = after;
                }
            }
        }
    }

    /// `ignore_above` of a field that does not set its own.
    fn default_ignore_above(&self) -> Option<u64> {
        self.setting("index.mapping.ignore_above")
            .and_then(|v| v.parse().ok())
            .or_else(|| {
                (self.setting("index.mode") == Some("logsdb")).then_some(LOGSDB_IGNORE_ABOVE)
            })
    }
}

/// Reads the mappings of a table's indices, by index name.
pub(crate) fn columns(
    indices: &BTreeMap<String, Index>,
    opensearch: bool,
) -> Result<Columns, String> {
    if let Some((name, _)) = indices.iter().find(|(_, index)| index.has_no_source()) {
        return Err(format!(
            "index '{name}' does not store its documents (_source is disabled), so they cannot \
             be read"
        ));
    }
    let mut merged: BTreeMap<String, Result<Column, String>> = BTreeMap::new();
    let mut seen_in: HashMap<String, usize> = HashMap::new();
    for index in indices.values() {
        for (name, found) in index_fields(index, opensearch) {
            *seen_in.entry(name.clone()).or_default() += 1;
            let both = match (merged.remove(&name), found) {
                (None, found) => found,
                (Some(Ok(a)), Ok(b)) => merge(a, b),
                (Some(Err(e)), _) | (_, Err(e)) => Err(e),
            };
            merged.insert(name, both);
        }
    }
    let mut out = Columns::default();
    for (name, column) in merged {
        let column = column.and_then(|c| match c.read {
            Read::Constant(_) if seen_in[&name] < indices.len() => {
                Err("a constant_keyword that some of the indices lack".into())
            }
            // Read from the documents, also where an index has no such field.
            Read::Source if indices.values().any(|i| i.may_hide(&c.path)) => {
                Ok(Column { search: None, ..c })
            }
            _ => Ok(c),
        });
        match column {
            Ok(column) => out.columns.push(column),
            Err(reason) => out.hidden.push(format!("{name} ({reason})")),
        }
    }
    out.columns.push(Column {
        name: ID_COLUMN.into(),
        path: ID_COLUMN.into(),
        kind: Kind::Id,
        array: false,
        read: Read::Fields,
        search: Some(Search {
            field: ID_COLUMN.into(),
            ignore_above: None,
            normalized: false,
            doc_values: false,
        }),
    });
    Ok(out)
}

/// The same field of two indices as one column.
fn merge(a: Column, b: Column) -> Result<Column, String> {
    let text = |kind| matches!(kind, Kind::Keyword | Kind::Text);
    if a.kind != b.kind && !(text(a.kind) && text(b.kind)) {
        return Err(format!(
            "{:?} in one index, {:?} in another",
            a.kind, b.kind
        ));
    }
    if a.array != b.array {
        return Err("an array in one index only".into());
    }
    if a.path != b.path {
        return Err("an alias of different fields".into());
    }
    let read = match (a.read, b.read) {
        (x, y) if x == y => x,
        (Read::Constant(_), _) | (_, Read::Constant(_)) => {
            return Err("a constant_keyword with different values".into())
        }
        _ => Read::Source,
    };
    let search = match (a.search, b.search) {
        (Some(x), Some(y)) if x.field == y.field => Some(Search {
            field: x.field,
            ignore_above: x.ignore_above.into_iter().chain(y.ignore_above).min(),
            normalized: x.normalized || y.normalized,
            doc_values: x.doc_values && y.doc_values,
        }),
        _ => None,
    };
    Ok(Column { read, search, ..a })
}

/// The fields of one index by dotted name, or why one is hidden.
fn index_fields(index: &Index, opensearch: bool) -> Vec<(String, Result<Column, String>)> {
    let mut leaves = Vec::new();
    let mut hidden = Vec::new();
    if let Some(properties) = properties(&index.mappings) {
        walk(properties, "", &mut leaves, &mut hidden);
    }
    let copies: HashSet<&str> = leaves
        .iter()
        .flat_map(|(_, field)| match field.get("copy_to") {
            Some(Value::Array(targets)) => targets.iter().collect(),
            Some(target) => vec![target],
            None => Vec::new(),
        })
        .filter_map(Value::as_str)
        .collect();
    let by_name: HashMap<&str, &Map<String, Value>> =
        leaves.iter().map(|(n, f)| (n.as_str(), *f)).collect();
    let reader = Reader {
        index,
        opensearch,
        copies,
        arrays: index
            .mappings
            .get("_meta")
            .and_then(|meta| meta.get("trino")),
    };
    leaves
        .iter()
        .map(|(name, field)| {
            // An alias shows another field under its own name.
            let column = if field.get("type") == Some(&"alias".into()) {
                match field.get("path").and_then(Value::as_str) {
                    Some(path) => match by_name.get(path) {
                        Some(target) => reader.column(name, path, target),
                        None => Err("an alias of a field that is not a column".into()),
                    },
                    None => Err("an alias without a path".into()),
                }
            } else {
                reader.column(name, name, field)
            };
            (name.clone(), column)
        })
        .chain(hidden.into_iter().map(|(n, why)| (n, Err(why))))
        .collect()
}

fn properties(parent: &Map<String, Value>) -> Option<&Map<String, Value>> {
    parent.get("properties")?.as_object()
}

/// Collects the fields that hold values under `prefix`.
fn walk<'a>(
    fields: &'a Map<String, Value>,
    prefix: &str,
    leaves: &mut Vec<(String, &'a Map<String, Value>)>,
    hidden: &mut Vec<(String, String)>,
) {
    for (name, field) in fields {
        let name = format!("{prefix}{name}");
        let Some(field) = field.as_object() else {
            continue;
        };
        match field.get("type").and_then(Value::as_str) {
            Some("nested") => hidden.push((name, "nested".into())),
            None | Some("object" | "passthrough") => {
                if let Some(inner) = properties(field) {
                    walk(inner, &format!("{name}."), leaves, hidden);
                }
            }
            Some(_) => leaves.push((name, field)),
        }
    }
}

struct Reader<'a> {
    index: &'a Index,
    opensearch: bool,
    /// Fields other fields are copied to.
    copies: HashSet<&'a str>,
    /// Trino's array declarations.
    arrays: Option<&'a Value>,
}

impl Reader<'_> {
    /// The column `name` for the field at `path`, or why it is hidden.
    fn column(&self, name: &str, path: &str, field: &Map<String, Value>) -> Result<Column, String> {
        let remote_type = field
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let kind = match remote_type {
            "boolean" => Kind::Bool,
            "byte" => Kind::Byte,
            "short" => Kind::Short,
            "integer" => Kind::Int,
            "long" => Kind::Long,
            "unsigned_long" => Kind::UnsignedLong,
            "half_float" | "float" => Kind::Float,
            "double" | "scaled_float" => Kind::Double,
            "keyword" | "constant_keyword" | "wildcard" => Kind::Keyword,
            "text" | "match_only_text" => Kind::Text,
            "ip" => Kind::Ip,
            "date" => Kind::Date,
            "date_nanos" => Kind::DateNanos,
            other => return Err(other.to_string()),
        };
        // The search API would take a `*` as a pattern.
        if path.contains('*') {
            return Err("a name with *".into());
        }
        // Neither is in the documents.
        if self.copies.contains(path) {
            return Err("the target of a copy_to".into());
        }
        if field.contains_key("script") {
            return Err("computed by a script".into());
        }
        if self.excluded_from_source(path) {
            return Err("excluded from _source".into());
        }
        let ignore_above = match remote_type {
            "keyword" | "wildcard" => self.ignore_above(field),
            _ => None,
        };
        let read = match (remote_type, field.get("value").and_then(Value::as_str)) {
            // OpenSearch leaves these out of an answer.
            ("constant_keyword", Some(value)) if self.opensearch => {
                Read::Constant(value.to_string())
            }
            ("constant_keyword", None) if self.opensearch => {
                return Err("a constant_keyword without a value".into())
            }
            _ if ignore_above.is_some() => Read::Source,
            _ => Read::Fields,
        };
        Ok(Column {
            name: name.to_string(),
            path: path.to_string(),
            kind,
            array: self.declared_array(path),
            read,
            search: self.search(path, remote_type, field),
        })
    }

    fn ignore_above(&self, field: &Map<String, Value>) -> Option<u64> {
        match field.get("ignore_above") {
            Some(limit) => limit.as_u64(),
            None => self.index.default_ignore_above(),
        }
    }

    fn search(&self, path: &str, remote_type: &str, field: &Map<String, Value>) -> Option<Search> {
        match remote_type {
            // Matched by its words; a keyword subfield holds the whole text.
            // The text itself must be indexed too, to tell which documents
            // are older than the subfield.
            "text" | "match_only_text" if !self.indexed(field) => None,
            "text" | "match_only_text" => field
                .get("fields")?
                .as_object()?
                .iter()
                .filter_map(|(name, sub)| {
                    let sub = sub.as_object()?;
                    let usable = sub.get("type") == Some(&"keyword".into())
                        && !sub.contains_key("normalizer")
                        && self.indexed(sub);
                    usable.then(|| Search {
                        field: format!("{path}.{name}"),
                        ignore_above: self.ignore_above(sub),
                        normalized: false,
                        doc_values: has_doc_values(sub),
                    })
                })
                .max_by_key(|s| s.ignore_above.unwrap_or(u64::MAX)),
            // The index holds a value rounded to the scaling factor.
            "scaled_float" => None,
            _ => self.indexed(field).then(|| Search {
                field: path.to_string(),
                ignore_above: match remote_type {
                    "keyword" | "wildcard" => self.ignore_above(field),
                    _ => None,
                },
                normalized: field.contains_key("normalizer"),
                doc_values: has_doc_values(field),
            }),
        }
    }

    /// Whether a search finds what a scan reads. With a `null_value`, the
    /// index has a value where the document has NULL.
    fn indexed(&self, field: &Map<String, Value>) -> bool {
        !field.get("index").is_some_and(is_false) && !field.contains_key("null_value")
    }

    /// The mapping's `_source` can leave fields out of what is stored.
    fn excluded_from_source(&self, path: &str) -> bool {
        let patterns = |key: &str| -> Vec<&str> {
            self.index
                .mappings
                .get("_source")
                .and_then(|source| source.get(key))
                .map(|v| match v {
                    Value::Array(items) => items.iter().filter_map(Value::as_str).collect(),
                    other => other.as_str().into_iter().collect(),
                })
                .unwrap_or_default()
        };
        // A pattern for an object covers its fields.
        let covers = |pattern: &&str| {
            matches(pattern, path)
                || path
                    .match_indices('.')
                    .any(|(i, _)| matches(pattern, &path[..i]))
        };
        let includes = patterns("includes");
        patterns("excludes").iter().any(covers)
            || !includes.is_empty() && !includes.iter().any(covers)
    }

    /// Whether `_meta` declares the field an array the way Trino reads it:
    /// `{"trino": {"tags": {"isArray": true}}}`, nested like the fields.
    fn declared_array(&self, path: &str) -> bool {
        self.arrays
            .and_then(|arrays| path.split('.').try_fold(arrays, |at, name| at.get(name)))
            .is_some_and(|at| at.get("isArray") == Some(&Value::Bool(true)))
    }
}

fn has_doc_values(field: &Map<String, Value>) -> bool {
    !field.get("doc_values").is_some_and(is_false)
}

fn is_false(value: &Value) -> bool {
    value == &Value::Bool(false) || value.as_str() == Some("false")
}

/// Whether `text` matches `pattern`, where `*` stands for any text.
fn matches(pattern: &str, text: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == text,
        Some((start, rest)) => text.strip_prefix(start).is_some_and(|text| {
            (0..=text.len())
                .filter(|&i| text.is_char_boundary(i))
                .any(|i| matches(rest, &text[i..]))
        }),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn index(mappings: Value) -> Index {
        with_settings(mappings, json!({}))
    }

    fn with_settings(mappings: Value, settings: Value) -> Index {
        serde_json::from_value(json!({"mappings": mappings, "settings": settings})).unwrap()
    }

    fn table(indices: Vec<Index>, opensearch: bool) -> Columns {
        let named = indices
            .into_iter()
            .enumerate()
            .map(|(i, index)| (format!("i{i}"), index))
            .collect();
        columns(&named, opensearch).unwrap()
    }

    fn fields(properties: Value) -> Columns {
        table(vec![index(json!({"properties": properties}))], false)
    }

    fn get<'a>(columns: &'a Columns, name: &str) -> &'a Column {
        columns
            .columns
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("{name} in {columns:?}"))
    }

    #[test]
    fn objects_become_dotted_columns() {
        let c = fields(json!({
            "host": {"properties": {
                "name": {"type": "keyword"},
                "os": {"type": "object", "properties": {"cores": {"type": "integer"}}},
            }},
            "raw": {"type": "object", "enabled": false},
            "lines": {"type": "nested", "properties": {"n": {"type": "long"}}},
            "place": {"type": "geo_point"},
        }));
        let names: Vec<&str> = c.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["host.name", "host.os.cores", "_id"]);
        assert_eq!(c.hidden, ["lines (nested)", "place (geo_point)"]);
        assert_eq!(get(&c, "host.os.cores").info().data_type, DataType::Int32);
        assert!(!get(&c, "_id").info().nullable);
    }

    #[test]
    fn long_strings_are_read_from_the_document() {
        let c = fields(json!({
            "a": {"type": "keyword"},
            "b": {"type": "keyword", "ignore_above": 256},
        }));
        assert_eq!(get(&c, "a").read, Read::Fields);
        assert_eq!(get(&c, "b").read, Read::Source);
        assert_eq!(
            get(&c, "b").search.as_ref().unwrap().ignore_above,
            Some(256)
        );

        // Also when the limit comes from the index.
        for (settings, limit) in [
            (json!({"index.mode": "logsdb"}), 8191),
            (json!({"index.mapping.ignore_above": "100"}), 100),
        ] {
            let mappings = json!({"properties": {"a": {"type": "keyword"}}});
            let c = table(vec![with_settings(mappings, settings)], false);
            assert_eq!(get(&c, "a").read, Read::Source);
            assert_eq!(
                get(&c, "a").search.as_ref().unwrap().ignore_above,
                Some(limit)
            );
        }
    }

    #[test]
    fn text_is_searched_through_a_keyword_subfield() {
        let sub = |extra: Value| {
            let mut keyword = json!({"type": "keyword"});
            keyword
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            json!({"type": "text", "fields": {"raw": keyword, "en": {"type": "text"}}})
        };
        let c = fields(json!({
            "plain": {"type": "text"},
            "dynamic": sub(json!({"ignore_above": 256})),
            "lower": sub(json!({"normalizer": "lowercase"})),
            "unindexed": sub(json!({"index": false})),
            "hidden": {
                "type": "text", "index": false, "fields": {"raw": {"type": "keyword"}},
            },
        }));
        assert_eq!(
            get(&c, "dynamic").search,
            Some(Search {
                field: "dynamic.raw".into(),
                ignore_above: Some(256),
                normalized: false,
                doc_values: true,
            })
        );
        for name in ["plain", "lower", "unindexed", "hidden"] {
            assert_eq!(get(&c, name).search, None, "{name}");
            assert_eq!(get(&c, name).read, Read::Fields, "{name}");
        }
    }

    #[test]
    fn fields_a_search_would_get_wrong_are_not_searched() {
        let c = fields(json!({
            "a": {"type": "long", "index": false},
            "b": {"type": "keyword", "null_value": "none"},
            "c": {"type": "scaled_float", "scaling_factor": 100},
            "d": {"type": "keyword", "normalizer": "lowercase"},
        }));
        for name in ["a", "b", "c"] {
            assert_eq!(get(&c, name).search, None, "{name}");
        }
        assert!(get(&c, "d").search.as_ref().unwrap().normalized);
    }

    #[test]
    fn fields_the_documents_lack_are_hidden() {
        let c = fields(json!({
            "a": {"type": "keyword", "copy_to": ["all", "o.b"]},
            "all": {"type": "text"},
            "o": {"properties": {"b": {"type": "text"}}},
            "s": {"type": "long", "script": {"source": "emit(1)"}},
            "x": {"type": "alias", "path": "a"},
            "y": {"type": "alias", "path": "all"},
        }));
        let names: Vec<&str> = c.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["a", "x", "_id"]);
        assert_eq!(get(&c, "x").path, "a");
        assert_eq!(c.hidden.len(), 4, "{:?}", c.hidden);

        let c = table(
            vec![index(json!({
                "_source": {"excludes": ["secret", "big.*"]},
                "properties": {
                    "secret": {"properties": {"key": {"type": "keyword"}}},
                    "big": {"properties": {"blob": {"type": "text"}}},
                    "bigger": {"type": "text"},
                },
            }))],
            false,
        );
        let names: Vec<&str> = c.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["bigger", "_id"]);
    }

    #[test]
    fn an_index_without_documents_is_refused() {
        for (mappings, settings) in [
            (json!({"_source": {"enabled": false}}), json!({})),
            (json!({}), json!({"index.mapping.source.mode": "disabled"})),
        ] {
            let named = BTreeMap::from([("logs".to_string(), with_settings(mappings, settings))]);
            let e = columns(&named, false).unwrap_err();
            assert!(e.contains("'logs'") && e.contains("_source"), "{e}");
        }
    }

    #[test]
    fn constants_are_read_from_the_mapping_on_opensearch() {
        let of = |value: Value| {
            let mut field = json!({"type": "constant_keyword"});
            if !value.is_null() {
                field["value"] = value;
            }
            index(json!({"properties": {"env": field}}))
        };
        let c = table(vec![of(json!("prod")), of(json!("prod"))], true);
        assert_eq!(get(&c, "env").read, Read::Constant("prod".into()));
        for others in [
            vec![of(json!("prod")), of(json!("test"))],
            vec![of(json!("prod")), index(json!({}))],
            vec![of(Value::Null)],
        ] {
            let c = table(others, true);
            assert_eq!(c.columns.len(), 1);
            assert_eq!(c.hidden.len(), 1);
        }
        let c = table(vec![of(json!("prod")), of(json!("test"))], false);
        assert_eq!(get(&c, "env").read, Read::Fields);
    }

    #[test]
    fn indices_are_merged() {
        let c = table(
            vec![
                index(json!({"properties": {
                    "same": {"type": "keyword", "ignore_above": 10},
                    "string": {"type": "keyword"},
                    "number": {"type": "long"},
                    "first": {"type": "date"},
                }})),
                index(json!({"properties": {
                    "same": {"type": "keyword"},
                    "string": {"type": "text"},
                    "number": {"type": "double"},
                }})),
            ],
            false,
        );
        let same = get(&c, "same");
        assert_eq!(same.read, Read::Source);
        assert_eq!(same.search.as_ref().unwrap().ignore_above, Some(10));
        assert_eq!(get(&c, "string").search, None);
        assert_eq!(get(&c, "first").kind, Kind::Date);
        assert_eq!(c.hidden, ["number (Long in one index, Double in another)"]);
    }

    /// A field that one index maps and another may hold without saying so.
    #[test]
    fn values_an_index_does_not_know_are_not_searched() {
        let with = |other: Value| {
            let field = json!({"type": "keyword", "ignore_above": 10});
            let c = table(
                vec![
                    index(json!({"properties": {
                        "name": field, "host": {"properties": {"name": field}},
                    }})),
                    index(other),
                ],
                false,
            );
            let searched = |name: &str| get(&c, name).search.is_some();
            (searched("name"), searched("host.name"))
        };
        assert_eq!(with(json!({})), (true, true));
        assert_eq!(with(json!({"dynamic": "strict"})), (true, true));
        assert_eq!(with(json!({"dynamic": "true"})), (true, true));
        assert_eq!(with(json!({"dynamic": false})), (false, false));
        assert_eq!(with(json!({"dynamic": "runtime"})), (false, false));
        assert_eq!(
            with(json!({"runtime": {"name": {"type": "keyword"}}})),
            (false, true)
        );
        let host = |host: Value| with(json!({"properties": {"host": host}}));
        assert_eq!(
            host(json!({"dynamic": "false", "properties": {}})),
            (true, false)
        );
        assert_eq!(
            host(json!({"type": "object", "enabled": false})),
            (true, false)
        );
        assert_eq!(host(json!({"type": "flattened"})), (true, false));
        assert_eq!(host(json!({"properties": {}})), (true, true));
    }

    #[test]
    fn arrays_are_declared_as_for_trino() {
        let c = table(
            vec![index(json!({
                "_meta": {"trino": {
                    "tags": {"isArray": true},
                    "o": {"n": {"isArray": true}},
                    "one": {"isArray": false},
                }},
                "properties": {
                    "tags": {"type": "keyword"},
                    "o": {"properties": {"n": {"type": "long"}}},
                    "one": {"type": "long"},
                },
            }))],
            false,
        );
        let list = |t| DataType::List(Box::new(t));
        assert_eq!(get(&c, "tags").info().data_type, list(DataType::Utf8));
        assert_eq!(get(&c, "o.n").info().data_type, list(DataType::Int64));
        assert_eq!(get(&c, "one").info().data_type, DataType::Int64);
    }

    #[test]
    fn patterns() {
        for (pattern, text, expected) in [
            ("a", "a", true),
            ("a", "ab", false),
            ("a*", "ab", true),
            ("*.b", "a.b", true),
            ("a*c", "abbc", true),
            ("a*c", "abbcd", false),
            ("*", "", true),
        ] {
            assert_eq!(matches(pattern, text), expected, "{pattern} {text}");
        }
    }

    #[test]
    fn tables_travel_in_properties() {
        let table = Table {
            name: "logs".into(),
            columns: fields(json!({"a": {"type": "ip"}})).columns,
            slices: 3,
            page_size: 1000,
        };
        let mut props = HashMap::new();
        table.write_properties(&mut props);
        assert_eq!(Table::from_properties(&props).unwrap(), table);
        assert!(Table::from_properties(&HashMap::new()).is_err());
    }
}
