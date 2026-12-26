//! Human-readable tables for `arneb admin` reads, from the server's JSON.
//! `--output json` skips all of this and writes the JSON as it is.

use serde_json::Value;

/// A table to print, and notes for stderr (a truncated listing, a cursor).
pub(super) struct Rendered {
    pub(super) columns: Vec<&'static str>,
    pub(super) rows: Vec<Vec<String>>,
    pub(super) notes: Vec<String>,
}

impl Rendered {
    /// The table and notes with control characters escaped: cells carry
    /// text other users chose (query text, user names, audit targets),
    /// which must not drive the admin's terminal.
    pub(super) fn escaped(self) -> Self {
        Self {
            columns: self.columns,
            rows: self
                .rows
                .into_iter()
                .map(|row| row.iter().map(|c| escape_controls(c)).collect())
                .collect(),
            notes: self.notes.iter().map(|n| escape_controls(n)).collect(),
        }
    }
}

/// `s` with control characters (C0, DEL, C1) and bidirectional overrides
/// written as escapes (`\n`, `\t`, `\r`, `\u{1b}`), so printing it cannot
/// move the cursor, recolour or retitle a terminal, or reorder the text
/// around it.
pub(super) fn escape_controls(s: &str) -> String {
    if !s.chars().any(needs_escape) {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 8);
    for c in s.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if needs_escape(c) => out.push_str(&format!("\\u{{{:x}}}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn needs_escape(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

/// A cell: a string as it is, `null` as empty, anything else as JSON.
fn cell(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
    }
}

/// `items[*]` as rows of `keys`, each cell made by `cell_of`.
fn rows(
    items: Option<&Value>,
    keys: &[&str],
    cell_of: impl Fn(&str, Option<&Value>) -> String,
) -> Vec<Vec<String>> {
    items
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|item| keys.iter().map(|k| cell_of(k, item.get(*k))).collect())
                .collect()
        })
        .unwrap_or_default()
}

fn truncated_note(value: &Value, what: &str) -> Vec<String> {
    if value.get("truncated") == Some(&Value::Bool(true)) {
        vec![format!(
            "(more {what} than listed: raise --limit to see them)"
        )]
    } else {
        Vec::new()
    }
}

/// An object's fields, one row each: `field`, `value`.
pub(super) fn fields(value: &Value) -> Rendered {
    let rows = match value.as_object() {
        Some(object) => object
            .iter()
            .map(|(key, v)| {
                let shown =
                    if key.ends_with("_ms") && key != "elapsed_ms" && !key.contains("threshold") {
                        time(Some(v))
                    } else {
                        cell(Some(v))
                    };
                vec![key.clone(), shown]
            })
            .collect(),
        None => vec![vec!["value".to_string(), cell(Some(value))]],
    };
    Rendered {
        columns: vec!["field", "value"],
        rows,
        notes: Vec::new(),
    }
}

pub(super) fn queries(value: &Value) -> Rendered {
    let keys = [
        "query_id",
        "state",
        "user",
        "source",
        "elapsed_ms",
        "rows",
        "sql",
    ];
    Rendered {
        columns: vec![
            "query_id", "state", "user", "source", "elapsed", "rows", "sql",
        ],
        rows: rows(value.get("queries"), &keys, |key, v| match key {
            "elapsed_ms" => v.and_then(Value::as_u64).map(duration).unwrap_or_default(),
            "sql" => one_line(&cell(v), 60),
            _ => cell(v),
        }),
        notes: Vec::new(),
    }
}

pub(super) fn workers(value: &Value) -> Rendered {
    let keys = [
        "worker_id",
        "address",
        "alive",
        "state",
        "scheduling",
        "running_queries",
        "last_heartbeat_secs_ago",
        "cordoned_by",
    ];
    let mut notes = truncated_note(value, "workers");
    if value
        .get("workers")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
    {
        notes.push("(no workers: a standalone server runs queries itself)".to_string());
    }
    Rendered {
        columns: vec![
            "worker_id",
            "address",
            "alive",
            "state",
            "scheduling",
            "running",
            "heartbeat",
            "cordoned_by",
        ],
        rows: rows(value.get("workers"), &keys, |key, v| match key {
            "last_heartbeat_secs_ago" => v
                .and_then(Value::as_u64)
                .map(|s| format!("{s}s ago"))
                .unwrap_or_default(),
            _ => cell(v),
        }),
        notes,
    }
}

pub(super) fn users(value: &Value) -> Rendered {
    Rendered {
        columns: vec!["name", "from_config", "tokens"],
        rows: rows(
            value.get("users"),
            &["name", "from_config", "tokens"],
            |_, v| cell(v),
        ),
        notes: truncated_note(value, "users"),
    }
}

/// Token ids and metadata; the server never returns the tokens here.
pub(super) fn tokens(value: &Value) -> Rendered {
    let mut notes = truncated_note(value, "tokens");
    if let Some(user) = value.get("user").and_then(Value::as_str) {
        notes.insert(0, format!("(tokens of {user})"));
    }
    Rendered {
        columns: vec!["id", "name", "created", "expires", "read only"],
        rows: rows(
            value.get("tokens"),
            &["id", "name", "created_ms", "expires_ms", "read_only"],
            |key, v| match key {
                "created_ms" => time(v),
                "expires_ms" if v.is_none_or(Value::is_null) => "never".to_string(),
                "expires_ms" => time(v),
                _ => cell(v),
            },
        ),
        notes,
    }
}

pub(super) fn catalogs(value: &Value) -> Rendered {
    let rows = value
        .get("catalogs")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|c| {
                    let spec = c.get("spec");
                    let at = |k: &str| cell(spec.and_then(|s| s.get(k)));
                    let location = [at("connection_url"), at("metastore_uri"), at("uri")]
                        .into_iter()
                        .find(|s| !s.is_empty())
                        .unwrap_or_default();
                    vec![
                        cell(c.get("name")),
                        at("type"),
                        location,
                        cell(c.get("default")),
                        cell(c.get("from_config")),
                        cell(c.get("generation")),
                    ]
                })
                .collect()
        })
        .unwrap_or_default();
    let mut notes = truncated_note(value, "catalogs");
    if let Some(generation) = value.get("generation") {
        notes.push(format!("(catalog generation {generation})"));
    }
    Rendered {
        columns: vec![
            "name",
            "type",
            "location",
            "default",
            "from_config",
            "generation",
        ],
        rows,
        notes,
    }
}

pub(super) fn audit(value: &Value) -> Rendered {
    let keys = [
        "seq", "time_ms", "user", "via", "action", "target", "outcome",
    ];
    let mut notes = Vec::new();
    if value.get("truncated") == Some(&Value::Bool(true)) {
        if let Some(cursor) = value.get("next_cursor").filter(|c| !c.is_null()) {
            notes.push(format!("(more entries: continue with --cursor {cursor})"));
        }
    }
    if value.get("scope").and_then(Value::as_str) == Some("own") {
        notes.push("(only your own actions: reading the whole log needs manage)".to_string());
    }
    if value.get("writable") == Some(&Value::Bool(false)) {
        notes.push(
            "Warning: the audit log cannot be written; audited actions are refused".to_string(),
        );
    }
    Rendered {
        columns: vec!["seq", "time", "user", "via", "action", "target", "outcome"],
        rows: rows(value.get("entries"), &keys, |key, v| match key {
            "time_ms" => time(v),
            "outcome" => match v {
                Some(Value::Object(o)) => o
                    .get("error")
                    .map(|e| format!("error: {}", cell(Some(e))))
                    .unwrap_or_else(|| cell(v)),
                _ => cell(v),
            },
            _ => cell(v),
        }),
        notes,
    }
}

/// `s` on one line, cut to `max` characters.
fn one_line(s: &str, max: usize) -> String {
    let flat: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max {
        flat
    } else {
        let cut: String = flat.chars().take(max.saturating_sub(1)).collect();
        format!("{cut}…")
    }
}

fn duration(ms: u64) -> String {
    match ms {
        0..1_000 => format!("{ms}ms"),
        1_000..60_000 => format!("{:.1}s", ms as f64 / 1000.0),
        _ => format!("{}m{:02}s", ms / 60_000, (ms % 60_000) / 1000),
    }
}

/// Milliseconds since the Unix epoch as a UTC time, e.g.
/// `2026-12-15 08:30:00Z`; anything else as it is.
pub(super) fn time(value: Option<&Value>) -> String {
    let Some(ms) = value.and_then(Value::as_i64) else {
        return cell(value);
    };
    let secs = ms.div_euclid(1000);
    let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60
    )
}

/// The proleptic Gregorian date `days` after 1970-01-01 (H. Hinnant's
/// algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn times_are_utc_dates() {
        assert_eq!(time(Some(&json!(0))), "1970-01-01 00:00:00Z");
        assert_eq!(
            time(Some(&json!(1767000000000_i64))),
            "2025-12-29 09:20:00Z"
        );
        assert_eq!(
            time(Some(&json!(951_782_400_000_i64))),
            "2000-02-29 00:00:00Z"
        );
        assert_eq!(time(None), "");
    }

    #[test]
    fn listings_become_rows() {
        let t = tokens(&json!({"tokens": [
            {"id": "0123456789abcdef", "name": "ci", "created_ms": 0, "expires_ms": null,
             "read_only": true}
        ]}));
        assert_eq!(
            t.rows[0],
            vec![
                "0123456789abcdef",
                "ci",
                "1970-01-01 00:00:00Z",
                "never",
                "true"
            ]
        );
        let q = queries(&json!({"queries": [
            {"query_id": "q", "state": "running", "user": "bob", "source": "pgwire",
             "elapsed_ms": 61_500, "rows": null, "sql": "SELECT\n  1"}
        ]}));
        assert_eq!(
            q.rows[0],
            vec!["q", "running", "bob", "pgwire", "1m01s", "", "SELECT 1"]
        );
        let a = audit(&json!({"entries": [
            {"seq": 1, "time_ms": 0, "user": "a", "via": "token", "action": "x",
             "target": "", "outcome": {"error": "forbidden"}}
        ], "truncated": true, "next_cursor": 1}));
        assert_eq!(a.rows[0][6], "error: forbidden");
        assert!(a.notes[0].contains("--cursor 1"));
    }

    #[test]
    fn control_characters_are_escaped() {
        assert_eq!(escape_controls("plain ü"), "plain ü");
        assert_eq!(
            escape_controls("a\u{1b}]0;pwned\u{7}b\n\t\u{9b}\u{202e}"),
            "a\\u{1b}]0;pwned\\u{7}b\\n\\t\\u{9b}\\u{202e}"
        );
        // Query text, user names and audit targets in the tables.
        let q = queries(&json!({"queries": [
            {"query_id": "q", "user": "e\u{1b}[2Jve", "sql": "SELECT '\u{1b}[31m'"}
        ]}))
        .escaped();
        assert_eq!(q.rows[0][2], "e\\u{1b}[2Jve");
        assert_eq!(q.rows[0][6], "SELECT '\\u{1b}[31m'");
        let a = audit(&json!({"entries": [
            {"seq": 1, "user": "u", "target": "t\u{1b}[1A", "outcome": "ok"}
        ]}))
        .escaped();
        assert_eq!(a.rows[0][5], "t\\u{1b}[1A");
        let f = fields(&json!({"sql": "SELECT\n\u{1b}c"})).escaped();
        assert_eq!(f.rows[0][1], "SELECT\\n\\u{1b}c");
        let t = tokens(&json!({"user": "b\u{1b}ob", "tokens": []})).escaped();
        assert_eq!(t.notes[0], "(tokens of b\\u{1b}ob)");
    }

    #[test]
    fn long_sql_is_cut() {
        assert_eq!(one_line("a  b\nc", 10), "a b c");
        assert_eq!(one_line("abcdefghijk", 5), "abcd…");
    }
}
