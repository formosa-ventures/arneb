//! MCP prompts: guided workflows over the tools, for clients that offer
//! prompts as commands (Claude Code's `/mcp__arneb__explore_dataset`).
//!
//! A prompt only returns text that steers the agent through existing
//! tools; it reads nothing and runs nothing itself.

use rmcp::model::{
    GetPromptResult, JsonObject, ListPromptsResult, Prompt, PromptArgument, PromptMessage, Role,
};
use rmcp::ErrorData;

/// `explore_dataset`.
const EXPLORE: &str = "explore_dataset";
/// `explain_slow_query`.
const EXPLAIN: &str = "explain_slow_query";

/// The longest argument a prompt embeds (characters); SQL past it is cut.
const MAX_ARGUMENT_CHARS: usize = 20_000;

/// The prompts, as `prompts/list` returns them.
pub(super) fn list() -> ListPromptsResult {
    ListPromptsResult::with_all_items(vec![
        Prompt::new(
            EXPLORE,
            Some(
                "Explore a dataset: find the tables, learn their columns and values, and \
                 summarize them with a few aggregate queries.",
            ),
            Some(vec![PromptArgument::new("table")
                .with_title("Table")
                .with_description(
                    "The table to start from, as catalog.schema.table or a bare table \
                     name. Omit to survey everything you can see.",
                )
                .with_required(false)]),
        )
        .with_title("Explore this dataset"),
        Prompt::new(
            EXPLAIN,
            Some(
                "Find out why a query is slow: plan it, run EXPLAIN ANALYZE, and suggest \
                 changes to the SQL.",
            ),
            Some(vec![PromptArgument::new("sql")
                .with_title("SQL")
                .with_description("The slow query.")
                .with_required(true)]),
        )
        .with_title("Explain this slow query"),
    ])
}

/// `prompts/get`.
pub(super) fn get(
    name: &str,
    arguments: Option<&JsonObject>,
) -> Result<GetPromptResult, ErrorData> {
    let arg = |key: &str| -> Result<Option<String>, ErrorData> {
        match arguments.and_then(|a| a.get(key)) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(s)) if s.trim().is_empty() => Ok(None),
            Some(serde_json::Value::String(s)) => Ok(Some(cut(s.trim()))),
            Some(_) => Err(ErrorData::invalid_params(
                format!("argument {key} must be a string"),
                None,
            )),
        }
    };
    let (description, text) = match name {
        EXPLORE => ("Explore this dataset", explore(arg("table")?.as_deref())),
        EXPLAIN => {
            let sql = arg("sql")?.ok_or_else(|| {
                ErrorData::invalid_params("explain_slow_query needs the sql argument", None)
            })?;
            ("Explain this slow query", explain(&sql))
        }
        other => {
            return Err(ErrorData::invalid_params(
                format!("no prompt named {other}"),
                Some(serde_json::json!({"prompts": [EXPLORE, EXPLAIN]})),
            ))
        }
    };
    Ok(
        GetPromptResult::new(vec![PromptMessage::new_text(Role::User, text)])
            .with_description(description),
    )
}

fn cut(s: &str) -> String {
    match s.char_indices().nth(MAX_ARGUMENT_CHARS) {
        Some((at, _)) => format!("{}…", &s[..at]),
        None => s.to_string(),
    }
}

fn explore(table: Option<&str>) -> String {
    let start = match table {
        Some(t) => format!(
            "Explore the table {t}. If it is not catalog.schema.table, find it first with \
             list_catalogs, list_schemas and list_tables (or read the arneb:// resources)."
        ),
        None => "Explore the data I can see. Start with list_catalogs, then list_schemas and \
                 list_tables (or read the arneb:// resources), and pick the tables that look \
                 central: facts with many rows, and the dimensions they join to."
            .to_string(),
    };
    format!(
        "{start}

For each table, using the arneb tools:
1. describe_table: columns, types, and the row count when known.
2. profile_table: NULLs, distinct values and min/max per column. Lower `rows` or `limit` on a very large table.
3. sample_table with format csv: a few real rows.
4. submit_query (wait_ms 10000, format csv) a few aggregates, never SELECT * on a large table: COUNT(*); GROUP BY a low-cardinality column with COUNT(*) ORDER BY 2 DESC LIMIT 20; MIN/MAX of date and numeric columns; COUNT(DISTINCT key) to check a key is unique.
5. For likely join keys, check how many rows match with a COUNT(*) over the join.

The SQL is Trino's dialect: names are catalog.schema.table, double-quote odd identifiers, and DESCRIBE / SHOW STATS are not supported (use the tools above). If a result is truncated, aggregate instead of paging.

Finish with a short summary: what each table holds, its grain (what one row is), its keys and how the tables join, data quality issues (NULLs, odd values), and three questions the data can answer, each with a query."
    )
}

fn explain(sql: &str) -> String {
    format!(
        "This query is slow. Find out why and suggest a faster version that returns the same result.

```sql
{sql}
```

Using the arneb tools:
1. explain_query with the SQL: read the plan and `scans` (estimated rows and bytes per table). Look for large scans with no Filter close to the TableScan, a cross join or a join with no equality keys, joins in a bad order, and sorts or aggregates over many rows.
2. submit_query with `EXPLAIN ANALYZE ` before the SQL (wait_ms 10000). This runs the query: its first line has the actual rows, batches and wall time (wall_ms). If it is still running when the wait ends, poll get_query_status, or cancel_query it and work from the plan.
3. To split a slow plan, time its parts: EXPLAIN ANALYZE of a COUNT(*) over each large table with its filters, then each join on its own.
4. Per-operator times (rows, elapsed ms, bytes per operator) need the server started with --profile: it logs one arneb::profile event per operator. Ask whoever runs the server for those lines if the steps above do not settle it.

Then suggest changes: filter early on columns the source can prune (partition columns, Parquet min/max), select only needed columns, pre-aggregate before a join, replace correlated subqueries with joins, and add LIMIT to exploratory queries. Check a rewrite returns the same rows with a COUNT(*) or a small EXCEPT before recommending it."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: serde_json::Value) -> JsonObject {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn explore_works_with_and_without_a_table() {
        let r = get(EXPLORE, None).unwrap();
        let text = serde_json::to_value(&r.messages[0]).unwrap()["content"]["text"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(text.contains("list_catalogs") && text.contains("profile_table"));
        let r = get(
            EXPLORE,
            Some(&args(serde_json::json!({"table": "memory.default.orders"}))),
        )
        .unwrap();
        let text = serde_json::to_value(&r.messages[0]).unwrap()["content"]["text"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(text.starts_with("Explore the table memory.default.orders."));
    }

    #[test]
    fn explain_needs_sql_and_embeds_it() {
        assert!(get(EXPLAIN, None).is_err());
        assert!(get(EXPLAIN, Some(&args(serde_json::json!({"sql": "  "})))).is_err());
        assert!(get(EXPLAIN, Some(&args(serde_json::json!({"sql": 1})))).is_err());
        let r = get(EXPLAIN, Some(&args(serde_json::json!({"sql": "SELECT 1"})))).unwrap();
        let text = serde_json::to_value(&r.messages[0]).unwrap()["content"]["text"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(text.contains("```sql\nSELECT 1\n```"));
        assert!(text.contains("EXPLAIN ANALYZE") && text.contains("--profile"));
    }

    #[test]
    fn unknown_prompt_is_invalid_params() {
        let e = get("nope", None).unwrap_err();
        assert_eq!(e.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    }

    #[test]
    fn long_sql_is_cut() {
        let long = "x".repeat(MAX_ARGUMENT_CHARS + 10);
        assert_eq!(cut(&long).chars().count(), MAX_ARGUMENT_CHARS + 1);
    }
}
