//! Clauses that sqlparser accepts and Arneb does not run.
//!
//! sqlparser parses the syntax of many dialects. A clause that is dropped
//! during conversion gives a wrong answer without a message (`DELETE FROM t
//! LIMIT 1` would delete every row), so each function here names every field
//! of the node it checks, without `..`: a field that a new sqlparser version
//! adds fails to compile until someone decides what to do with it. Fields
//! bound to `_` are converted by [`crate::convert`] or do not change the
//! result (hints, optional keywords).

use arneb_common::error::ParseError;
use sqlparser::ast as sp;

/// Fails with the first clause that is present.
fn refuse<const N: usize>(clauses: [(bool, &str); N]) -> Result<(), ParseError> {
    match clauses.into_iter().find(|(present, _)| *present) {
        Some((_, clause)) => Err(ParseError::UnsupportedFeature(clause.to_string())),
        None => Ok(()),
    }
}

pub(crate) fn check_query(query: &sp::Query) -> Result<(), ParseError> {
    let sp::Query {
        with: _,
        body: _,
        order_by,
        limit_clause,
        fetch: _,
        locks,
        for_clause,
        settings,
        format_clause,
        pipe_operators,
    } = query;
    refuse([
        (
            matches!(limit_clause, Some(sp::LimitClause::OffsetCommaLimit { .. })),
            "LIMIT offset, count (use LIMIT count OFFSET offset)",
        ),
        (
            matches!(
                limit_clause,
                Some(sp::LimitClause::LimitOffset { limit_by, .. }) if !limit_by.is_empty()
            ),
            "LIMIT ... BY",
        ),
        (
            order_by.as_ref().is_some_and(|o| o.interpolate.is_some()),
            "ORDER BY ... INTERPOLATE",
        ),
        (
            !locks.is_empty(),
            "FOR UPDATE / FOR SHARE (Arneb does not lock rows)",
        ),
        (for_clause.is_some(), "FOR XML / JSON / BROWSE"),
        (settings.is_some(), "SETTINGS"),
        (format_clause.is_some(), "FORMAT"),
        (!pipe_operators.is_empty(), "pipe operators (|>)"),
    ])
}

/// `FETCH FIRST [n] ROW[S] ONLY` as the expression of a `LIMIT`; the count
/// is 1 when it is left out.
pub(crate) fn fetch_limit(fetch: sp::Fetch) -> Result<sp::Expr, ParseError> {
    let sp::Fetch {
        with_ties,
        percent,
        quantity,
    } = fetch;
    refuse([
        (with_ties, "FETCH FIRST ... WITH TIES"),
        (percent, "FETCH FIRST ... PERCENT"),
    ])?;
    Ok(quantity
        .unwrap_or_else(|| sp::Expr::Value(sp::Value::Number("1".to_string(), false).into())))
}

pub(crate) fn check_cte(cte: &sp::Cte) -> Result<(), ParseError> {
    let sp::Cte {
        alias: _,
        query: _,
        from,
        // Whether the rows are kept or computed again does not change them.
        materialized: _,
        closing_paren_token: _,
    } = cte;
    refuse([(from.is_some(), "WITH ... AS (...) FROM")])
}

pub(crate) fn check_select(select: &sp::Select) -> Result<(), ParseError> {
    let sp::Select {
        select_token: _,
        optimizer_hints: _,
        distinct: _,
        select_modifiers,
        top,
        top_before_distinct: _,
        projection: _,
        exclude,
        into,
        from: _,
        lateral_views,
        prewhere,
        selection: _,
        connect_by,
        group_by: _,
        cluster_by,
        distribute_by,
        sort_by,
        having: _,
        named_window: _,
        qualify,
        window_before_qualify: _,
        value_table_mode,
        flavor: _,
    } = select;
    refuse([
        (select_modifiers.is_some(), "MySQL SELECT modifiers"),
        (top.is_some(), "SELECT TOP (use LIMIT)"),
        (exclude.is_some(), "SELECT ... EXCLUDE"),
        (into.is_some(), "SELECT INTO (use CREATE TABLE AS SELECT)"),
        (!lateral_views.is_empty(), "LATERAL VIEW"),
        (prewhere.is_some(), "PREWHERE (use WHERE)"),
        (!connect_by.is_empty(), "START WITH / CONNECT BY"),
        (!cluster_by.is_empty(), "CLUSTER BY"),
        (!distribute_by.is_empty(), "DISTRIBUTE BY"),
        (!sort_by.is_empty(), "SORT BY (use ORDER BY)"),
        (
            qualify.is_some(),
            "QUALIFY (filter the window function in an outer query's WHERE)",
        ),
        (
            value_table_mode.is_some(),
            "SELECT AS STRUCT / SELECT AS VALUE",
        ),
    ])
}

pub(crate) fn check_wildcard(options: &sp::WildcardAdditionalOptions) -> Result<(), ParseError> {
    let sp::WildcardAdditionalOptions {
        wildcard_token: _,
        opt_ilike,
        opt_exclude,
        opt_except,
        opt_replace,
        opt_rename,
        opt_alias,
    } = options;
    refuse([
        (opt_ilike.is_some(), "SELECT * ILIKE"),
        (
            opt_exclude.is_some(),
            "SELECT * EXCLUDE (list the columns to select)",
        ),
        (
            opt_except.is_some(),
            "SELECT * EXCEPT (list the columns to select)",
        ),
        (opt_replace.is_some(), "SELECT * REPLACE"),
        (opt_rename.is_some(), "SELECT * RENAME"),
        (opt_alias.is_some(), "an alias for SELECT *"),
    ])
}

pub(crate) fn check_table_factor(factor: &sp::TableFactor) -> Result<(), ParseError> {
    const SAMPLE: &str = "TABLESAMPLE";
    match factor {
        sp::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            // Hints on how to read the table.
            index_directives: _,
            // `ONLY t` and `t *`: no table here has descendants.
            inheritance: _,
        } => {
            check_table_alias(alias.as_ref())?;
            refuse([
                (!with_hints.is_empty(), "table hints (WITH (...))"),
                (
                    version.is_some() && (args.is_some() || crate::convert::is_quoted_path(name)),
                    "FOR VERSION / TIMESTAMP AS OF on files",
                ),
                (
                    !matches!(
                        version,
                        None | Some(
                            sp::TableVersion::VersionAsOf(_) | sp::TableVersion::TimestampAsOf(_)
                        )
                    ),
                    "reading a table as of a version or time in this syntax",
                ),
                (*with_ordinality, "WITH ORDINALITY"),
                (!partitions.is_empty(), "PARTITION (...) in FROM"),
                (json_path.is_some(), "a JSON path in FROM"),
                (sample.is_some(), SAMPLE),
            ])
        }
        sp::TableFactor::Derived {
            // A subquery that reads its siblings' columns is refused by the
            // planner; without that LATERAL changes nothing.
            lateral: _,
            subquery: _,
            alias,
            sample,
        } => {
            check_table_alias(alias.as_ref())?;
            refuse([(sample.is_some(), SAMPLE)])
        }
        sp::TableFactor::NestedJoin {
            table_with_joins: _,
            alias,
        } => check_table_alias(alias.as_ref()),
        sp::TableFactor::UNNEST {
            alias,
            array_exprs: _,
            with_offset,
            with_offset_alias,
            with_ordinality: _,
        } => {
            check_table_alias(alias.as_ref())?;
            refuse([(
                *with_offset || with_offset_alias.is_some(),
                "UNNEST ... WITH OFFSET (use WITH ORDINALITY, which counts from 1)",
            )])
        }
        sp::TableFactor::Function {
            lateral: _,
            name: _,
            args: _,
            with_ordinality: _,
            alias,
        } => check_table_alias(alias.as_ref()),
        // The conversion refuses the others.
        _ => Ok(()),
    }
}

fn check_table_alias(alias: Option<&sp::TableAlias>) -> Result<(), ParseError> {
    let Some(sp::TableAlias {
        explicit: _,
        name: _,
        columns: _,
        at,
    }) = alias
    else {
        return Ok(());
    };
    refuse([(at.is_some(), "AT in a table alias")])
}

pub(crate) fn check_function(name: &str, func: &sp::Function) -> Result<(), ParseError> {
    let sp::Function {
        name: _,
        // `{fn f(x)}` is `f(x)`.
        uses_odbc_syntax: _,
        parameters,
        args,
        within_group: _,
        filter: _,
        null_treatment,
        over,
    } = func;
    refuse([(
        !matches!(parameters, sp::FunctionArguments::None),
        "a function call with two argument lists",
    )])?;
    // These become a CASE, or an aggregate that has no such clause.
    let desugared = ["COALESCE", "NULLIF", "PERCENTILE_CONT", "PERCENTILE_DISC"]
        .iter()
        .any(|f| name.eq_ignore_ascii_case(f));
    if desugared && over.is_some() {
        return Err(ParseError::UnsupportedFeature(format!(
            "{name}(...) as a window function"
        )));
    }
    if desugared && null_treatment.is_some() {
        return Err(ParseError::UnsupportedFeature(format!(
            "IGNORE NULLS / RESPECT NULLS on {name}(...)"
        )));
    }
    if let sp::FunctionArguments::List(list) = args {
        check_function_arguments(name, list)?;
    }
    Ok(())
}

fn check_function_arguments(name: &str, list: &sp::FunctionArgumentList) -> Result<(), ParseError> {
    let sp::FunctionArgumentList {
        duplicate_treatment,
        args,
        clauses,
    } = list;
    let is = |names: &[&str]| names.iter().any(|f| name.eq_ignore_ascii_case(f));
    if duplicate_treatment.is_some() && is(&["COALESCE", "NULLIF", "IF"]) {
        return Err(ParseError::UnsupportedFeature(format!(
            "DISTINCT / ALL in {name}(...)"
        )));
    }
    if let (true, Some(clause)) = (is(&["COALESCE", "NULLIF", "IF"]), clauses.first()) {
        return Err(ParseError::UnsupportedFeature(format!(
            "{clause} inside {name}(...)"
        )));
    }
    let wildcard = matches!(
        args.first(),
        Some(sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Wildcard))
    );
    if wildcard && *duplicate_treatment == Some(sp::DuplicateTreatment::Distinct) {
        return Err(ParseError::UnsupportedFeature(format!(
            "{name}(DISTINCT *)"
        )));
    }
    // The aggregate reads its first argument only. Trino's `max(x, n)` and
    // `min(x, n)` return the n best values, another function altogether.
    if args.len() > 1
        && is(&[
            "COUNT",
            "SUM",
            "AVG",
            "MIN",
            "MAX",
            "BOOL_AND",
            "BOOL_OR",
            "STDDEV",
            "STDDEV_SAMP",
            "STDDEV_POP",
            "VARIANCE",
            "VAR_SAMP",
            "VAR_POP",
        ])
    {
        return Err(ParseError::InvalidSyntax(format!(
            "{name} takes one argument"
        )));
    }
    Ok(())
}

pub(crate) fn check_order_by(order_by: &sp::OrderByExpr) -> Result<(), ParseError> {
    let sp::OrderByExpr {
        expr: _,
        options: sp::OrderByOptions {
            sort: _,
            nulls_first: _,
        },
        with_fill,
    } = order_by;
    refuse([(with_fill.is_some(), "ORDER BY ... WITH FILL")])
}

pub(crate) fn check_insert(insert: &sp::Insert) -> Result<(), ParseError> {
    let sp::Insert {
        insert_token: _,
        optimizer_hints: _,
        or,
        ignore,
        into: _,
        table: _,
        // Nothing that could read the alias is accepted.
        table_alias: _,
        columns: _,
        by_name,
        overwrite,
        source: _,
        assignments,
        partitioned,
        after_columns,
        overriding,
        has_table_keyword: _,
        on,
        returning,
        output,
        replace_into,
        priority: _,
        insert_alias,
        settings,
        format_clause,
        multi_table_insert_type,
        multi_table_into_clauses,
        multi_table_when_clauses,
        multi_table_else_clause,
    } = insert;
    refuse([
        (or.is_some(), "INSERT OR REPLACE / IGNORE / ..."),
        (*ignore, "INSERT IGNORE"),
        (*by_name, "INSERT ... BY NAME (list the columns)"),
        (
            *overwrite,
            "INSERT OVERWRITE (DELETE the rows first, then INSERT)",
        ),
        (!assignments.is_empty(), "INSERT ... SET"),
        (
            partitioned.is_some() || !after_columns.is_empty(),
            "INSERT ... PARTITION (...)",
        ),
        (overriding.is_some(), "INSERT ... OVERRIDING"),
        (
            on.is_some(),
            "INSERT ... ON CONFLICT / ON DUPLICATE KEY UPDATE",
        ),
        (
            returning.is_some() || output.is_some(),
            "INSERT ... RETURNING",
        ),
        (*replace_into, "REPLACE INTO"),
        (insert_alias.is_some(), "an alias for the rows of an INSERT"),
        (
            settings.is_some() || format_clause.is_some(),
            "INSERT ... SETTINGS / FORMAT",
        ),
        (
            multi_table_insert_type.is_some()
                || !multi_table_into_clauses.is_empty()
                || !multi_table_when_clauses.is_empty()
                || multi_table_else_clause.is_some(),
            "INSERT into several tables",
        ),
    ])
}

pub(crate) fn check_delete(delete: &sp::Delete) -> Result<(), ParseError> {
    let sp::Delete {
        delete_token: _,
        optimizer_hints: _,
        tables,
        from,
        on_cluster,
        using,
        selection: _,
        returning,
        output,
        order_by,
        limit,
        settings,
    } = delete;
    let (sp::FromTable::WithFromKeyword(from) | sp::FromTable::WithoutKeyword(from)) = from;
    refuse([
        (
            !tables.is_empty()
                || using.is_some()
                || from.len() > 1
                || from.iter().any(|t| !t.joins.is_empty()),
            "DELETE over several tables (use WHERE ... IN (SELECT ...))",
        ),
        (on_cluster.is_some(), "DELETE ... ON CLUSTER"),
        (
            returning.is_some() || output.is_some(),
            "DELETE ... RETURNING",
        ),
        (!order_by.is_empty(), "DELETE ... ORDER BY"),
        (limit.is_some(), "DELETE ... LIMIT"),
        (settings.is_some(), "DELETE ... SETTINGS"),
    ])?;
    from.iter()
        .try_for_each(|table| check_table_factor(&table.relation))
}

pub(crate) fn check_update(update: &sp::Update) -> Result<(), ParseError> {
    let sp::Update {
        update_token: _,
        optimizer_hints: _,
        table,
        on_cluster,
        assignments: _,
        from,
        selection: _,
        returning,
        output,
        or,
        order_by,
        limit,
        settings,
    } = update;
    refuse([
        (
            from.is_some() || !table.joins.is_empty(),
            "UPDATE over several tables (use SET x = (SELECT ...) or WHERE ... IN (SELECT ...))",
        ),
        (on_cluster.is_some(), "UPDATE ... ON CLUSTER"),
        (
            returning.is_some() || output.is_some(),
            "UPDATE ... RETURNING",
        ),
        (or.is_some(), "UPDATE OR ..."),
        (!order_by.is_empty(), "UPDATE ... ORDER BY"),
        (limit.is_some(), "UPDATE ... LIMIT"),
        (settings.is_some(), "UPDATE ... SETTINGS"),
    ])?;
    check_table_factor(&table.relation)
}

pub(crate) fn check_merge(merge: &sp::Merge) -> Result<(), ParseError> {
    use sp::{MergeAction, MergeClauseKind};
    let sp::Merge {
        merge_token: _,
        optimizer_hints: _,
        into: _,
        table: _,
        source: _,
        on: _,
        clauses,
        output,
    } = merge;
    let any = |refused: fn(&sp::MergeClause) -> bool| clauses.iter().any(refused);
    refuse([
        (output.is_some(), "MERGE ... OUTPUT / RETURNING"),
        (
            any(|c| c.clause_kind == MergeClauseKind::NotMatchedBySource),
            "MERGE ... WHEN NOT MATCHED BY SOURCE",
        ),
        (
            any(|c| match &c.action {
                MergeAction::Insert(insert) => insert.insert_predicate.is_some(),
                MergeAction::Update(update) => {
                    update.update_predicate.is_some() || update.delete_predicate.is_some()
                }
                _ => false,
            }),
            "MERGE ... WHERE (use WHEN ... AND condition)",
        ),
    ])
}

/// Whether the statement is an `EXPLAIN ANALYZE`, written either as a
/// keyword or as PostgreSQL's `EXPLAIN (ANALYZE)`. The plan is always
/// printed as text, so other formats are refused.
pub(crate) fn explain_analyze(
    analyze: bool,
    query_plan: bool,
    estimate: bool,
    format: Option<&sp::AnalyzeFormatKind>,
    options: Option<&[sp::UtilityOption]>,
) -> Result<bool, ParseError> {
    refuse([
        (query_plan, "EXPLAIN QUERY PLAN (use EXPLAIN)"),
        (estimate, "EXPLAIN ESTIMATE"),
    ])?;
    if let Some(
        sp::AnalyzeFormatKind::Keyword(format) | sp::AnalyzeFormatKind::Assignment(format),
    ) = format
    {
        if *format != sp::AnalyzeFormat::TEXT {
            return Err(ParseError::UnsupportedFeature(format!(
                "EXPLAIN FORMAT {format}: the plan is printed as TEXT"
            )));
        }
    }
    let mut analyze = analyze;
    for option in options.unwrap_or_default() {
        let name = option.name.value.to_ascii_uppercase();
        let arg = option
            .arg
            .as_ref()
            .map(|a| a.to_string().trim_matches('\'').to_ascii_uppercase());
        match (name.as_str(), arg.as_deref()) {
            ("ANALYZE", None | Some("TRUE" | "ON" | "1")) => analyze = true,
            ("ANALYZE", Some("FALSE" | "OFF" | "0")) => analyze = false,
            // `VERBOSE` only asks for more detail.
            ("VERBOSE", _) | ("FORMAT", Some("TEXT")) | ("TYPE", Some("LOGICAL")) => {}
            _ => {
                return Err(ParseError::UnsupportedFeature(format!(
                    "EXPLAIN option {option}: EXPLAIN takes ANALYZE, VERBOSE, FORMAT TEXT and \
                     TYPE LOGICAL"
                )))
            }
        }
    }
    Ok(analyze)
}

#[cfg(test)]
mod tests {
    use crate::parse;
    use arneb_common::error::ParseError;

    #[test]
    fn clauses_arneb_does_not_run_are_refused() {
        for sql in [
            "SELECT x FROM t FETCH FIRST 1 ROW WITH TIES",
            "SELECT x FROM t FETCH FIRST 10 PERCENT ROWS ONLY",
            "SELECT x FROM t LIMIT 1, 2",
            "SELECT x FROM t LIMIT 1 BY x",
            "SELECT TOP 1 x FROM t",
            "SELECT DISTINCT TOP 1 x FROM t",
            "SELECT x FROM t QUALIFY row_number() OVER (ORDER BY x) = 1",
            "SELECT x FROM t TABLESAMPLE BERNOULLI (1)",
            "SELECT x FROM t FOR UPDATE",
            "SELECT x FROM t FOR SHARE",
            "SELECT * EXCEPT (x) FROM t",
            "SELECT * EXCLUDE (x) FROM t",
            "SELECT * REPLACE (1 AS x) FROM t",
            "SELECT * RENAME (x AS y) FROM t",
            "SELECT t.* EXCEPT (x) FROM t",
            "SELECT x INTO z FROM t",
            "SELECT x FROM t PREWHERE x = 1",
            "SELECT x FROM t SORT BY x",
            "SELECT x FROM t CLUSTER BY x",
            "SELECT x FROM t DISTRIBUTE BY x",
            "SELECT x FROM t START WITH x = 1 CONNECT BY PRIOR x = k",
            "SELECT x FROM t LATERAL VIEW explode(x) y AS z",
            "SELECT x FROM t SETTINGS max_threads = 1",
            "SELECT x FROM t FORMAT JSON",
            "SELECT x FROM t |> LIMIT 1",
            "SELECT x FROM t WITH (NOLOCK)",
            "SELECT x FROM t PARTITION (p0)",
            "SELECT x FROM t WITH ORDINALITY",
            "SELECT x FROM t ORDER BY x WITH FILL",
            "SELECT sum(1)(x) FROM t",
            "SELECT count(DISTINCT *) FROM t",
            "SELECT nullif(x, 1) OVER () FROM t",
            "SELECT coalesce(DISTINCT x, 1) FROM t",
            "SELECT CAST(x AS DATE FORMAT 'YYYY') FROM t",
            "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
            "INSERT INTO t VALUES (1) RETURNING x",
            "INSERT OVERWRITE t VALUES (1)",
            "INSERT IGNORE INTO t VALUES (1)",
            "INSERT OR REPLACE INTO t VALUES (1)",
            "REPLACE INTO t VALUES (1)",
            "INSERT INTO t BY NAME SELECT 1 AS x",
            "INSERT INTO t PARTITION (k = 1) SELECT 1",
            "INSERT INTO t OVERRIDING SYSTEM VALUE VALUES (1)",
            "DELETE FROM t LIMIT 1",
            "DELETE FROM t ORDER BY x LIMIT 1",
            "DELETE FROM t WHERE x = 1 RETURNING x",
            "DELETE FROM t USING u WHERE t.x = u.x",
            "DELETE FROM t, u",
            "UPDATE t SET x = 1 LIMIT 1",
            "UPDATE t SET x = 1 RETURNING x",
            "UPDATE t SET x = u.x FROM u WHERE t.y = u.y",
            "UPDATE t JOIN u ON t.y = u.y SET x = 1",
            "UPDATE OR IGNORE t SET x = 1",
            "UPDATE t SET (x, y) = (1, 2)",
            "UPDATE t SET t.x = 1",
            "UPDATE (SELECT 1 AS x) AS t SET x = 1",
            "MERGE INTO t USING u ON t.x = u.x WHEN NOT MATCHED BY SOURCE THEN DELETE",
            "MERGE INTO t USING u ON t.x = u.x WHEN MATCHED THEN DO NOTHING",
            "MERGE INTO t USING u ON t.x = u.x WHEN MATCHED THEN DELETE RETURNING x",
            "DROP TABLE t PURGE",
            "DROP TEMPORARY TABLE t",
            "EXPLAIN (FORMAT JSON) SELECT 1",
            "EXPLAIN (TYPE VALIDATE) SELECT 1",
            "EXPLAIN FORMAT JSON SELECT 1",
            "EXPLAIN ESTIMATE SELECT 1",
        ] {
            assert!(
                matches!(parse(sql), Err(ParseError::UnsupportedFeature(_))),
                "{sql}: {:?}",
                parse(sql)
            );
        }
        for sql in [
            "SELECT x FROM t LIMIT 1 FETCH FIRST 1 ROW ONLY",
            "SELECT max(x, 2) FROM t",
            "SELECT count(x, y) FROM t",
        ] {
            assert!(
                matches!(parse(sql), Err(ParseError::InvalidSyntax(_))),
                "{sql}"
            );
        }
    }

    /// Syntax that asks for nothing more than the plain statement.
    #[test]
    fn clauses_without_an_effect_are_accepted() {
        for (sql, plain) in [
            ("SELECT x FROM ONLY t", "SELECT x FROM t"),
            ("SELECT x FROM t LIMIT ALL", "SELECT x FROM t"),
            (
                "SELECT x FROM t FETCH NEXT 2 ROWS ONLY",
                "SELECT x FROM t LIMIT 2",
            ),
            (
                "SELECT x FROM t FETCH FIRST ROW ONLY",
                "SELECT x FROM t LIMIT 1",
            ),
            ("FROM t", "SELECT * FROM t"),
            ("FROM t SELECT x", "SELECT x FROM t"),
            ("INSERT INTO TABLE t SELECT 1", "INSERT INTO t SELECT 1"),
            ("DROP TABLE t CASCADE", "DROP TABLE t"),
            ("EXPLAIN (ANALYZE) SELECT 1", "EXPLAIN ANALYZE SELECT 1"),
            (
                "EXPLAIN (ANALYZE false, VERBOSE, FORMAT TEXT) SELECT 1",
                "EXPLAIN SELECT 1",
            ),
        ] {
            assert_eq!(shape(sql), shape(plain), "{sql}");
        }
    }

    /// The parsed statement without its spans.
    fn shape(sql: &str) -> String {
        let statement = format!("{:?}", parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
        regex::Regex::new(r"Span\(Location\([^)]*\)\.\.Location\([^)]*\)\)")
            .unwrap()
            .replace_all(&statement, "_")
            .into_owned()
    }
}
