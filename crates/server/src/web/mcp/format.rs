//! Rows as CSV or a markdown table instead of JSON arrays, for the tools
//! that return them (`format` on sample_table, submit_query,
//! get_query_status and fetch_results). JSON rows are already arrays of
//! values, so CSV saves only the brackets and quotes (about 4% of the
//! tokens on a TPC-H SF1 transcript, `benchmarks/mcp-tokens`); markdown is
//! for showing rows to a person and is larger.
//!
//! The JSON body is the same as with `format: json`, except that the page's
//! `rows` becomes `text`, the rows in the requested format, and the body
//! says `format`. The text content block is that body without `text`,
//! on one line, then the rows as they are, so they are not escaped twice.

use rmcp::model::{CallToolResult, ContentBlock};
use rmcp::ErrorData;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// How rows come back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub(super) enum RowFormat {
    /// Arrays of JSON values (the default).
    #[default]
    Json,
    /// CSV with a header line; NULL is an empty field.
    Csv,
    /// A markdown table; NULL is `NULL`.
    Markdown,
}

impl RowFormat {
    fn name(self) -> &'static str {
        match self {
            RowFormat::Json => "json",
            RowFormat::Csv => "csv",
            RowFormat::Markdown => "markdown",
        }
    }
}

/// `body` as a tool result, its rows in `format`. The page is `body`
/// itself (a result page) or its `first_page` (a statement status);
/// `columns` names them when `body` has no `columns` of its own.
pub(super) fn rows_result<T: Serialize>(
    body: &T,
    format: RowFormat,
    columns: Option<Vec<String>>,
) -> Result<CallToolResult, ErrorData> {
    let mut value = serde_json::to_value(body)
        .map_err(|e| ErrorData::internal_error(format!("result is not serializable: {e}"), None))?;
    if format == RowFormat::Json {
        return Ok(CallToolResult::structured(value));
    }
    let names: Vec<String> = match value.get("columns").and_then(Value::as_array) {
        Some(columns) => columns
            .iter()
            .filter_map(|c| c.get("name").and_then(Value::as_str))
            .map(str::to_string)
            .collect(),
        None => columns.unwrap_or_default(),
    };
    let page = if value.get("first_page").is_some_and(Value::is_object) {
        value.get_mut("first_page")
    } else if value.get("rows").is_some_and(Value::is_array) {
        Some(&mut value)
    } else {
        None
    };
    let text = match page.and_then(Value::as_object_mut) {
        Some(page) => {
            let rows = match page.remove("rows") {
                Some(Value::Array(rows)) => rows,
                _ => Vec::new(),
            };
            let text = render(format, &names, &rows);
            page.insert("text".to_string(), Value::String(text.clone()));
            Some(text)
        }
        None => None,
    };
    if let Value::Object(map) = &mut value {
        map.insert("format".to_string(), Value::String(format.name().into()));
    }
    let mut result = CallToolResult::structured(value.clone());
    if let Some(text) = text {
        // The text block: the body without the rows on one line, then the
        // rows as they are.
        let mut head = value;
        match head.get_mut("first_page").and_then(Value::as_object_mut) {
            Some(page) => {
                page.remove("text");
            }
            None => {
                if let Value::Object(map) = &mut head {
                    map.remove("text");
                }
            }
        }
        result.content = vec![ContentBlock::text(format!("{head}\n{text}"))];
    }
    Ok(result)
}

/// `rows` under a header of `names`.
fn render(format: RowFormat, names: &[String], rows: &[Value]) -> String {
    let mut out = String::new();
    match format {
        RowFormat::Json => {}
        RowFormat::Csv => {
            let line = |cells: Vec<String>| cells.join(",") + "\n";
            out.push_str(&line(names.iter().map(|n| csv_field(n)).collect()));
            for row in rows {
                let cells = row.as_array().map(Vec::as_slice).unwrap_or_default();
                out.push_str(&line(
                    cells
                        .iter()
                        .map(|cell| match cell {
                            Value::Null => String::new(),
                            other => csv_field(&plain(other)),
                        })
                        .collect(),
                ));
            }
        }
        RowFormat::Markdown => {
            let line = |cells: Vec<String>| format!("| {} |\n", cells.join(" | "));
            out.push_str(&line(names.iter().map(|n| markdown_cell(n)).collect()));
            out.push_str(&line(names.iter().map(|_| "---".to_string()).collect()));
            for row in rows {
                let cells = row.as_array().map(Vec::as_slice).unwrap_or_default();
                out.push_str(&line(
                    cells
                        .iter()
                        .map(|cell| match cell {
                            Value::Null => "NULL".to_string(),
                            other => markdown_cell(&plain(other)),
                        })
                        .collect(),
                ));
            }
        }
    }
    out
}

/// A cell as text: a string as itself, anything else as its JSON.
fn plain(cell: &Value) -> String {
    match cell {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn csv_field(text: &str) -> String {
    if text.contains([',', '"', '\n', '\r']) || text.is_empty() {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_string()
    }
}

fn markdown_cell(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace("\r\n", "<br>")
        .replace('\n', "<br>")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn text(result: &CallToolResult) -> String {
        result.content[0]
            .as_text()
            .expect("a text block")
            .text
            .clone()
    }

    #[test]
    fn a_status_page_becomes_csv_or_markdown() {
        let status = json!({
            "id": "q1",
            "state": "finished",
            "columns": [{"name": "id", "type": "bigint"}, {"name": "note", "type": "varchar"}],
            "first_page": {"rows": [[1, "a, \"b\""], [2, null], [3, "x|y\nz"]],
                           "next_cursor": null, "truncated_cells": 0}
        });
        let csv = rows_result(&status, RowFormat::Csv, None).unwrap();
        let body = csv.structured_content.clone().unwrap();
        assert_eq!(body["format"], "csv");
        assert!(body["first_page"].get("rows").is_none());
        assert_eq!(
            body["first_page"]["text"],
            "id,note\n1,\"a, \"\"b\"\"\"\n2,\n3,\"x|y\nz\"\n"
        );
        let shown = text(&csv);
        assert!(shown.ends_with("\nid,note\n1,\"a, \"\"b\"\"\"\n2,\n3,\"x|y\nz\"\n"));
        assert!(!shown.lines().next().unwrap().contains("\"text\""));

        let md = rows_result(&status, RowFormat::Markdown, None).unwrap();
        assert_eq!(
            md.structured_content.unwrap()["first_page"]["text"],
            "| id | note |\n| --- | --- |\n| 1 | a, \"b\" |\n| 2 | NULL |\n| 3 | x\\|y<br>z |\n"
        );
    }

    #[test]
    fn a_result_page_takes_the_columns_it_is_given() {
        let page = json!({"rows": [[1, [1, 2]], [2, {"k": "v"}]], "next_cursor": 2,
                          "truncated_cells": 0});
        let csv = rows_result(&page, RowFormat::Csv, Some(vec!["n".into(), "v".into()])).unwrap();
        let body = csv.structured_content.unwrap();
        assert_eq!(
            body["text"],
            "n,v\n1,\"[1,2]\"\n2,\"{\"\"k\"\":\"\"v\"\"}\"\n"
        );
        assert_eq!(body["next_cursor"], 2);
    }

    #[test]
    fn json_is_unchanged_and_csv_is_smaller() {
        let rows: Vec<Value> = (0..200)
            .map(|i| json!([i, format!("name {i}"), i as f64 * 1.5, i % 2 == 0]))
            .collect();
        let status = json!({
            "id": "q1",
            "columns": [{"name": "id", "type": "bigint"}, {"name": "name", "type": "varchar"},
                        {"name": "price", "type": "double"}, {"name": "even", "type": "boolean"}],
            "first_page": {"rows": rows, "next_cursor": null, "truncated_cells": 0}
        });
        let json_text = text(&rows_result(&status, RowFormat::Json, None).unwrap());
        assert_eq!(json_text, status.to_string());
        let csv_text = text(&rows_result(&status, RowFormat::Csv, None).unwrap());
        let md_text = text(&rows_result(&status, RowFormat::Markdown, None).unwrap());
        eprintln!(
            "bytes: json {} csv {} markdown {}",
            json_text.len(),
            csv_text.len(),
            md_text.len()
        );
        assert!(csv_text.len() < json_text.len());
    }
}
