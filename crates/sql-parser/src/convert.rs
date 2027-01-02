//! Conversion from `sqlparser-rs` AST to arneb AST.
//!
//! This module provides functions to convert `sqlparser::ast` types into
//! the arneb-specific AST types defined in [`crate::ast`]. Unsupported
//! SQL constructs are rejected with [`ParseError::UnsupportedFeature`].
//!
//! Spans are harvested from sqlparser-rs's `Spanned::span()` at every
//! conversion site so downstream diagnostics can point at source. Review
//! any new call that drops a span — losing span information silently
//! degrades error quality, even if the compiler does not catch it.

use arneb_common::error::ParseError;
use arneb_common::stack::{chain_depth, join_chain};
use arneb_common::types::{DataType, ScalarValue, TableReference, TimeUnit, CHAR_MAX_LENGTH};
use sqlparser::ast as sp;
use sqlparser::ast::Spanned;
use sqlparser::tokenizer::Span;
use std::cell::RefCell;

use crate::ast;
use crate::clauses;
use crate::nesting::{
    check_depth, check_links, copy_nodes, count_nodes, Level, MAX_EXPRESSION_DEPTH,
};
use crate::recursion;

/// Convert a `sqlparser` [`sp::Statement`] into a arneb [`ast::Statement`].
pub(crate) fn convert_statement(stmt: sp::Statement) -> Result<ast::Statement, ParseError> {
    let span = stmt.span();
    match stmt {
        sp::Statement::Query(query) => {
            let q = convert_query(*query)?;
            Ok(ast::Statement::Query {
                query: Box::new(q),
                span,
            })
        }
        sp::Statement::Copy {
            source,
            to,
            target,
            options,
            legacy_options,
            payload: _,
        } => {
            if !to {
                return Err(ParseError::UnsupportedFeature(
                    "COPY ... FROM: load a file with INSERT INTO ... SELECT * FROM \
                     read_parquet('path') (or read_csv / read_json)"
                        .to_string(),
                ));
            }
            let sp::CopyTarget::File { filename: path } = target else {
                return Err(ParseError::UnsupportedFeature(
                    "COPY ... TO STDOUT or PROGRAM: COPY writes to a file path".to_string(),
                ));
            };
            if !legacy_options.is_empty() {
                return Err(ParseError::UnsupportedFeature(
                    "COPY options without parentheses: write them as (FORMAT csv, HEADER)"
                        .to_string(),
                ));
            }
            let query = match source {
                sp::CopySource::Query(query) => *query,
                sp::CopySource::Table {
                    table_name,
                    columns,
                } => copy_table_query(&table_name, &columns)?,
            };
            let mut copy = ast::CopyOptions::default();
            for option in options {
                match option {
                    sp::CopyOption::Format(name) => {
                        copy.format = Some(name.value.to_ascii_lowercase())
                    }
                    sp::CopyOption::Header(on) => copy.header = Some(on),
                    sp::CopyOption::Delimiter(c) => copy.delimiter = Some(c),
                    other => {
                        return Err(ParseError::UnsupportedFeature(format!(
                            "COPY option {other}: COPY TO takes FORMAT, HEADER and DELIMITER"
                        )))
                    }
                }
            }
            Ok(ast::Statement::CopyTo {
                query: Box::new(convert_query(query)?),
                path,
                options: copy,
                span,
            })
        }
        sp::Statement::Explain {
            // EXPLAIN and DESCRIBE.
            describe_alias: _,
            analyze,
            // Only asks for more detail.
            verbose: _,
            query_plan,
            estimate,
            statement,
            format,
            options,
        } => {
            let analyze = clauses::explain_analyze(
                analyze,
                query_plan,
                estimate,
                format.as_ref(),
                options.as_deref(),
            )?;
            let inner = convert_statement(*statement)?;
            Ok(ast::Statement::Explain {
                stmt: Box::new(inner),
                analyze,
                span,
            })
        }
        sp::Statement::CreateTable(mut ct) => {
            let columns = std::mem::take(&mut ct.columns);
            let query = ct.query.take();
            check_table_options(&ct, query.is_some())?;
            let name = object_name_to_table_reference(&ct.name)?;
            if let Some(query) = query {
                if !columns.is_empty() {
                    return Err(ParseError::UnsupportedFeature(
                        "column list in CREATE TABLE AS SELECT".to_string(),
                    ));
                }
                let q = convert_query(*query)?;
                return Ok(ast::Statement::CreateTableAsSelect {
                    name,
                    query: Box::new(q),
                    span,
                });
            }

            Ok(ast::Statement::CreateTable {
                name,
                columns: columns
                    .into_iter()
                    .map(convert_table_column)
                    .collect::<Result<_, _>>()?,
                if_not_exists: ct.if_not_exists,
                span,
            })
        }
        sp::Statement::Drop {
            object_type,
            if_exists,
            names,
            // Arneb does not track what depends on a table: a view that
            // read it stays and fails when it is read.
            cascade: _,
            restrict: _,
            purge,
            temporary,
            table,
        } => {
            if purge || temporary || table.is_some() {
                return Err(ParseError::UnsupportedFeature(
                    "DROP with PURGE, TEMPORARY or ON".to_string(),
                ));
            }
            if names.len() != 1 {
                return Err(ParseError::UnsupportedFeature(
                    "DROP with multiple names".to_string(),
                ));
            }
            let name = object_name_to_table_reference(&names[0])?;
            match object_type {
                sp::ObjectType::Table => Ok(ast::Statement::DropTable {
                    name,
                    if_exists,
                    span,
                }),
                sp::ObjectType::View => Ok(ast::Statement::DropView {
                    name,
                    if_exists,
                    span,
                }),
                _ => Err(ParseError::UnsupportedFeature(format!(
                    "DROP {object_type}"
                ))),
            }
        }
        sp::Statement::Insert(insert) => {
            clauses::check_insert(&insert)?;
            let table = match insert.table {
                sp::TableObject::TableName(name) => object_name_to_table_reference(&name)?,
                _ => {
                    return Err(ParseError::UnsupportedFeature(
                        "table function insert".to_string(),
                    ))
                }
            };
            let columns = insert
                .columns
                .iter()
                .map(insert_column_name)
                .collect::<Result<Vec<String>, ParseError>>()?;
            let source = if let Some(src) = insert.source {
                // VALUES too becomes a query (a UNION ALL of one-row
                // SELECTs), planned like any INSERT ... SELECT.
                ast::InsertSource::Query(Box::new(convert_query(*src)?))
            } else {
                return Err(ParseError::InvalidSyntax(
                    "INSERT requires a source".to_string(),
                ));
            };
            Ok(ast::Statement::InsertInto {
                table,
                columns,
                source,
                span,
            })
        }
        sp::Statement::Delete(delete) => {
            clauses::check_delete(&delete)?;
            let from_tables = match delete.from {
                sp::FromTable::WithFromKeyword(t) | sp::FromTable::WithoutKeyword(t) => t,
            };
            let table_ref = match from_tables.into_iter().next() {
                Some(twj) => match twj.relation {
                    sp::TableFactor::Table {
                        version: Some(_), ..
                    } => {
                        return Err(ParseError::InvalidSyntax(
                            "DELETE takes no FOR VERSION / TIMESTAMP AS OF".to_string(),
                        ))
                    }
                    sp::TableFactor::Table { name, .. } => object_name_to_table_reference(&name)?,
                    _ => {
                        return Err(ParseError::UnsupportedFeature(
                            "DELETE from non-table".to_string(),
                        ))
                    }
                },
                None => {
                    return Err(ParseError::InvalidSyntax(
                        "DELETE requires a table".to_string(),
                    ))
                }
            };
            let predicate = match delete.selection {
                Some(expr) => Some(Box::new(convert_expr(expr)?)),
                None => None,
            };
            Ok(ast::Statement::DeleteFrom {
                table: table_ref,
                predicate,
                span,
            })
        }
        sp::Statement::CreateView(cv) => {
            check_view_options(&cv)?;
            let view_name = object_name_to_table_reference(&cv.name)?;
            let sql = crate::table_version::to_sql((*cv.query).clone());
            let q = convert_query(*cv.query)?;
            Ok(ast::Statement::CreateView {
                name: view_name,
                columns: cv.columns.into_iter().map(|c| c.name.value).collect(),
                sql,
                query: Box::new(q),
                or_replace: cv.or_replace,
                span,
            })
        }
        other => Err(ParseError::UnsupportedFeature(
            statement_name(&other).to_string(),
        )),
    }
}

/// With columns and query moved out, compare all remaining options against
/// a plain table so new sqlparser fields are rejected by default.
fn check_table_options(table: &sp::CreateTable, as_select: bool) -> Result<(), ParseError> {
    let unsupported = [
        (table.temporary, "CREATE TEMPORARY TABLE"),
        (table.unlogged, "CREATE UNLOGGED TABLE"),
        (table.external, "CREATE EXTERNAL TABLE"),
        (table.like.is_some(), "CREATE TABLE LIKE"),
        (table.clone.is_some(), "CREATE TABLE CLONE"),
    ];
    if let Some((_, clause)) = unsupported.into_iter().find(|(asked, _)| *asked) {
        return Err(ParseError::UnsupportedFeature(clause.to_string()));
    }
    if let Some(constraint) = table.constraints.first() {
        return Err(ParseError::UnsupportedFeature(format!(
            "CREATE TABLE constraint: {constraint}"
        )));
    }
    match table.with_data {
        None => {}
        Some(sp::WithData {
            data: true,
            statistics: None,
        }) if as_select => {}
        Some(clause) => return Err(ParseError::UnsupportedFeature(clause.to_string())),
    }

    let supported = sp::helpers::stmt_create_table::CreateTableBuilder::new(table.name.clone())
        .if_not_exists(table.if_not_exists)
        .or_replace(table.or_replace)
        .with_data(table.with_data)
        .build();
    if *table != supported {
        return Err(ParseError::UnsupportedFeature(
            "CREATE TABLE options".to_string(),
        ));
    }
    Ok(())
}

fn convert_table_column(column: sp::ColumnDef) -> Result<ast::ColumnDef, ParseError> {
    let sp::ColumnDef {
        name,
        data_type,
        options,
    } = column;
    let mut nullable = None;
    for sp::ColumnOptionDef { name: _, option } in options {
        match option {
            sp::ColumnOption::Null if nullable.is_none() => nullable = Some(true),
            sp::ColumnOption::NotNull if nullable.is_none() => nullable = Some(false),
            other => {
                return Err(ParseError::UnsupportedFeature(format!(
                    "CREATE TABLE column {name}: {other}"
                )))
            }
        }
    }
    // CHAR semantics apply to catalog-provided columns only. A CHAR column
    // in DDL is stored as varchar.
    let data_type = match convert_data_type(data_type)? {
        DataType::Char(_) => DataType::Utf8,
        dt => dt,
    };
    Ok(ast::ColumnDef {
        name: name.value,
        data_type,
        nullable: nullable.unwrap_or(true),
    })
}

/// Fails when a `CREATE VIEW` asks for something that would be ignored.
fn check_view_options(view: &sp::CreateView) -> Result<(), ParseError> {
    let unsupported = [
        (view.or_alter, "CREATE OR ALTER VIEW"),
        (view.materialized, "CREATE MATERIALIZED VIEW"),
        (view.temporary, "CREATE TEMPORARY VIEW"),
        (view.secure, "CREATE SECURE VIEW"),
        (
            view.if_not_exists,
            "CREATE VIEW IF NOT EXISTS (use CREATE OR REPLACE VIEW)",
        ),
        (
            !matches!(view.options, sp::CreateTableOptions::None)
                || view.comment.is_some()
                || view.with_no_schema_binding
                || view.copy_grants
                || view.to.is_some()
                || view.params.is_some()
                || !view.cluster_by.is_empty(),
            "CREATE VIEW with options",
        ),
        (
            view.columns
                .iter()
                .any(|c| c.data_type.is_some() || c.options.is_some()),
            "types and options in the column list of CREATE VIEW",
        ),
    ];
    match unsupported.into_iter().find(|(asked, _)| *asked) {
        Some((_, what)) => Err(ParseError::UnsupportedFeature(what.to_string())),
        None => Ok(()),
    }
}

/// Convert a `sqlparser` [`sp::Query`] into a arneb [`ast::Query`].
pub(crate) fn convert_query(query: sp::Query) -> Result<ast::Query, ParseError> {
    clauses::check_query(&query)?;

    // Convert CTEs
    let ctes = if let Some(with) = query.with {
        let recursive = with.recursive;
        with.cte_tables
            .into_iter()
            .map(|cte| {
                clauses::check_cte(&cte)?;
                let column_aliases = convert_table_alias_columns(&cte.alias)?;
                let name = cte.alias.name.value;
                let recursive = recursive && recursion::reads_itself(&name, &cte.query)?;
                let q = if recursive {
                    convert_recursive_query(*cte.query)?
                } else {
                    convert_query(*cte.query)?
                };
                Ok(ast::CTEDefinition {
                    name,
                    column_aliases,
                    query: Box::new(q),
                    recursive,
                })
            })
            .collect::<Result<Vec<_>, ParseError>>()?
    } else {
        vec![]
    };

    // The ORDER BY of a SELECT may use the windows it defines.
    let windows = match (&query.order_by, query.body.as_ref()) {
        (Some(_), sp::SetExpr::Select(select)) => select.named_window.clone(),
        _ => vec![],
    };

    // Convert body (may be a set operation)
    let body = convert_set_expr(*query.body)?;

    // Convert ORDER BY
    let window_scope = WindowScope::enter(windows)?;
    let order_by = match query.order_by {
        Some(ob) => convert_order_by_clause(ob)?,
        None => vec![],
    };

    drop(window_scope);

    // `check_query` refused the clause's other form.
    let (limit, offset) = match query.limit_clause {
        Some(sp::LimitClause::LimitOffset { limit, offset, .. }) => (limit, offset),
        _ => (None, None),
    };
    // FETCH FIRST n ROWS ONLY is the standard's LIMIT n.
    let limit = match (limit, query.fetch) {
        (Some(_), Some(_)) => {
            return Err(ParseError::InvalidSyntax(
                "a query takes LIMIT or FETCH FIRST, not both".to_string(),
            ))
        }
        (None, Some(fetch)) => Some(clauses::fetch_limit(fetch)?),
        (limit, None) => limit,
    };
    let limit = limit.map(convert_expr).transpose()?.map(Box::new);
    let offset = offset
        .map(|offset| convert_expr(offset.value))
        .transpose()?
        .map(Box::new);

    Ok(ast::Query {
        ctes,
        body,
        order_by,
        limit,
        offset,
    })
}

/// Convert a set expression (SELECT, UNION, INTERSECT, EXCEPT).
///
/// sqlparser returns a chain of set operations as a left-deep tree, one
/// level per operator, so the left spine is walked in a loop: a query with
/// thousands of `UNION ALL` branches must not recurse once per branch.
fn convert_set_expr(expr: sp::SetExpr) -> Result<ast::QueryBody, ParseError> {
    // The operators and right operands on the left spine, top first.
    let mut spine = Vec::new();
    let mut expr = expr;
    while let sp::SetExpr::SetOperation {
        op,
        set_quantifier,
        left,
        right,
    } = expr
    {
        spine.push((convert_set_operator(op, set_quantifier)?, right));
        expr = *left;
    }
    let nested = spine
        .iter()
        .filter(|(op, _)| *op != ast::SetOperator::UnionAll)
        .count();
    let _levels = Level::enter_set_operations(nested)?;
    // The branches of the UNION ALL chain that ends here.
    let mut branches = vec![convert_set_operand(expr)?];
    for (op, right) in spine.into_iter().rev() {
        let right = convert_set_expr(*right)?;
        if op != ast::SetOperator::UnionAll {
            let left = union_all(branches);
            branches = vec![set_operation(op, left, right)];
        } else {
            branches.push(right);
        }
    }
    Ok(union_all(branches))
}

/// Converts `base UNION [ALL] step`, a query that reads itself. The two stay
/// the operands of the top set operation, however many branches `base` has.
fn convert_recursive_query(mut query: sp::Query) -> Result<ast::Query, ParseError> {
    let values = Box::new(sp::SetExpr::Values(sp::Values {
        explicit_row: false,
        value_keyword: false,
        rows: vec![],
    }));
    match *std::mem::replace(&mut query.body, values) {
        sp::SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            let op = convert_set_operator(op, set_quantifier)?;
            query.body = left;
            let mut query = convert_query(query)?;
            let step = convert_set_expr(*right)?;
            query.body = set_operation(op, query.body, step);
            Ok(query)
        }
        body => {
            query.body = Box::new(body);
            convert_query(query)
        }
    }
}

fn set_operation(
    op: ast::SetOperator,
    left: ast::QueryBody,
    right: ast::QueryBody,
) -> ast::QueryBody {
    ast::QueryBody::SetOperation {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

/// How many branches a chain of `UNION ALL` may have as a left-deep tree,
/// the one its text means. Dropping one level takes about 200 bytes of
/// stack, so a longer chain becomes a balanced tree.
const LEFT_DEEP_BRANCHES: usize = 5000;

/// A chain of `UNION ALL` over at least one branch.
fn union_all(branches: Vec<ast::QueryBody>) -> ast::QueryBody {
    if branches.len() > LEFT_DEEP_BRANCHES {
        return union_all_balanced(branches);
    }
    branches
        .into_iter()
        .reduce(|left, right| set_operation(ast::SetOperator::UnionAll, left, right))
        .expect("a branch")
}

/// A set operation's operator, or the error for one Arneb does not run.
fn convert_set_operator(
    op: sp::SetOperator,
    set_quantifier: sp::SetQuantifier,
) -> Result<ast::SetOperator, ParseError> {
    Ok(match (op, set_quantifier) {
        (
            _,
            sp::SetQuantifier::ByName
            | sp::SetQuantifier::AllByName
            | sp::SetQuantifier::DistinctByName,
        ) => {
            return Err(ParseError::UnsupportedFeature(format!(
                "{op} {set_quantifier}"
            )));
        }
        (sp::SetOperator::Union, sp::SetQuantifier::All) => ast::SetOperator::UnionAll,
        (sp::SetOperator::Union, _) => ast::SetOperator::Union,
        (
            op @ (sp::SetOperator::Intersect | sp::SetOperator::Except | sp::SetOperator::Minus),
            sp::SetQuantifier::All,
        ) => {
            return Err(ParseError::UnsupportedFeature(format!("{op} ALL")));
        }
        (sp::SetOperator::Intersect, _) => ast::SetOperator::Intersect,
        (sp::SetOperator::Except, _) => ast::SetOperator::Except,
        (sp::SetOperator::Minus, _) => ast::SetOperator::Except,
    })
}

/// A set expression that is not itself a set operation.
fn convert_set_operand(expr: sp::SetExpr) -> Result<ast::QueryBody, ParseError> {
    match expr {
        sp::SetExpr::Select(select) => {
            let body = convert_select(*select)?;
            Ok(ast::QueryBody::Select(body))
        }
        sp::SetExpr::Query(query) => Ok(ast::QueryBody::Query(Box::new(convert_query(*query)?))),
        sp::SetExpr::SetOperation { .. } => convert_set_expr(expr),
        sp::SetExpr::Values(values) => convert_values(values),
        other => Err(ParseError::UnsupportedFeature(format!(
            "query body: {other}"
        ))),
    }
}

/// `VALUES (a, b), (c, d)` as a query body: a `UNION ALL` of one-row
/// `SELECT`s whose columns are named `_col0`, `_col1`, ... as in Trino
/// (rename them with a table alias, `AS v(x, y)`). The `UNION ALL` gives
/// the rows a common type the way the set operation does. It is built as a
/// balanced tree so a long `VALUES` list does not nest deeply.
fn convert_values(values: sp::Values) -> Result<ast::QueryBody, ParseError> {
    let width = values.rows.first().map_or(0, |row| row.content.len());
    if width == 0 {
        return Err(ParseError::InvalidSyntax(
            "VALUES needs at least one row with at least one column".to_string(),
        ));
    }
    let rows = values
        .rows
        .into_iter()
        .enumerate()
        .map(|(i, row)| {
            if row.content.len() != width {
                return Err(ParseError::InvalidSyntax(format!(
                    "VALUES row {} has {} columns, expected {width}",
                    i + 1,
                    row.content.len()
                )));
            }
            let projection = row
                .content
                .into_iter()
                .enumerate()
                .map(|(c, expr)| {
                    Ok(ast::SelectItem::ExprWithAlias {
                        expr: convert_expr(expr)?,
                        alias: format!("_col{c}"),
                    })
                })
                .collect::<Result<Vec<_>, ParseError>>()?;
            Ok(ast::QueryBody::Select(ast::SelectBody {
                distinct: false,
                projection,
                from: Vec::new(),
                selection: None,
                group_by: Vec::new(),
                having: None,
            }))
        })
        .collect::<Result<Vec<_>, ParseError>>()?;
    Ok(union_all_balanced(rows))
}

fn union_all_balanced(mut rows: Vec<ast::QueryBody>) -> ast::QueryBody {
    if rows.len() == 1 {
        return rows.pop().expect("one row");
    }
    let right = rows.split_off(rows.len() / 2);
    set_operation(
        ast::SetOperator::UnionAll,
        union_all_balanced(rows),
        union_all_balanced(right),
    )
}

/// Convert a `sqlparser` [`sp::Select`] into a arneb [`ast::SelectBody`].
fn convert_select(mut select: sp::Select) -> Result<ast::SelectBody, ParseError> {
    clauses::check_select(&select)?;
    let _windows = WindowScope::enter(std::mem::take(&mut select.named_window))?;
    let distinct = match &select.distinct {
        Some(sp::Distinct::Distinct) => true,
        Some(sp::Distinct::On(_)) => {
            return Err(ParseError::UnsupportedFeature("DISTINCT ON".to_string()));
        }
        Some(sp::Distinct::All) => {
            return Err(ParseError::UnsupportedFeature("DISTINCT ALL".to_string()));
        }
        None => false,
    };

    let projection = match select.flavor {
        // `FROM t` alone reads every column.
        sp::SelectFlavor::FromFirstNoSelect => vec![ast::SelectItem::Wildcard],
        sp::SelectFlavor::Standard | sp::SelectFlavor::FromFirst => select
            .projection
            .into_iter()
            .map(convert_select_item)
            .collect::<Result<Vec<_>, _>>()?,
    };

    let from = select
        .from
        .into_iter()
        .map(convert_table_with_joins)
        .collect::<Result<Vec<_>, _>>()?;

    let selection = match select.selection {
        Some(mut expr) => {
            simplify_truth_tests(&mut expr);
            Some(Box::new(convert_expr(expr)?))
        }
        None => None,
    };

    let group_by = match select.group_by {
        sp::GroupByExpr::Expressions(_, modifiers) if !modifiers.is_empty() => {
            return Err(ParseError::UnsupportedFeature(format!(
                "GROUP BY ... {}",
                modifiers[0]
            )));
        }
        sp::GroupByExpr::Expressions(exprs, _) => exprs
            .into_iter()
            .map(convert_grouping_element)
            .collect::<Result<Vec<_>, _>>()?,
        sp::GroupByExpr::All(_) => {
            return Err(ParseError::UnsupportedFeature("GROUP BY ALL".to_string()));
        }
    };

    let having = match select.having {
        Some(expr) => Some(Box::new(convert_expr(expr)?)),
        None => None,
    };

    Ok(ast::SelectBody {
        distinct,
        projection,
        from,
        selection,
        group_by,
        having,
    })
}

fn convert_grouping_element(expr: sp::Expr) -> Result<ast::GroupingElement, ParseError> {
    let lists = |lists: Vec<Vec<sp::Expr>>| {
        lists
            .into_iter()
            .map(|list| list.into_iter().map(convert_expr).collect())
            .collect::<Result<Vec<Vec<_>>, _>>()
    };
    Ok(match expr {
        sp::Expr::Rollup(elements) => ast::GroupingElement::Rollup(lists(elements)?),
        sp::Expr::Cube(elements) => ast::GroupingElement::Cube(lists(elements)?),
        sp::Expr::GroupingSets(sets) => ast::GroupingElement::GroupingSets(lists(sets)?),
        // `GROUP BY (a, b)` and `GROUP BY ()`: one grouping set.
        sp::Expr::Tuple(exprs) => ast::GroupingElement::GroupingSets(lists(vec![exprs])?),
        expr => ast::GroupingElement::Expr(convert_expr(expr)?),
    })
}

/// Column name from an `INSERT INTO t (col, ...)` column list. sqlparser
/// models each entry as an [`sp::ObjectName`]; only a bare identifier is a
/// valid target column.
fn insert_column_name(name: &sp::ObjectName) -> Result<String, ParseError> {
    match name.0.as_slice() {
        [part] => part
            .as_ident()
            .map(|ident| ident.value.clone())
            .ok_or_else(|| ParseError::UnsupportedFeature(format!("INSERT target column {name}"))),
        _ => Err(ParseError::UnsupportedFeature(format!(
            "qualified INSERT target column {name}"
        ))),
    }
}

/// Convert a `sqlparser` [`sp::SelectItem`] into a arneb [`ast::SelectItem`].
fn convert_select_item(item: sp::SelectItem) -> Result<ast::SelectItem, ParseError> {
    match item {
        sp::SelectItem::UnnamedExpr(expr) => {
            let e = convert_expr(expr)?;
            Ok(ast::SelectItem::UnnamedExpr(e))
        }
        sp::SelectItem::ExprWithAlias { expr, alias } => {
            let e = convert_expr(expr)?;
            Ok(ast::SelectItem::ExprWithAlias {
                expr: e,
                alias: alias.value,
            })
        }
        sp::SelectItem::ExprWithAliases { .. } => Err(ParseError::UnsupportedFeature(
            "multiple column aliases for one select item".to_string(),
        )),
        sp::SelectItem::Wildcard(options) => {
            clauses::check_wildcard(&options)?;
            Ok(ast::SelectItem::Wildcard)
        }
        sp::SelectItem::QualifiedWildcard(kind, options) => {
            clauses::check_wildcard(&options)?;
            let table_ref = qualified_wildcard_to_table_reference(kind)?;
            Ok(ast::SelectItem::QualifiedWildcard(table_ref))
        }
    }
}

/// Convert a qualified wildcard kind to a table reference.
fn qualified_wildcard_to_table_reference(
    kind: sp::SelectItemQualifiedWildcardKind,
) -> Result<TableReference, ParseError> {
    match kind {
        sp::SelectItemQualifiedWildcardKind::ObjectName(name) => {
            object_name_to_table_reference(&name)
        }
        sp::SelectItemQualifiedWildcardKind::Expr(_) => Err(ParseError::UnsupportedFeature(
            "expression qualified wildcard".to_string(),
        )),
    }
}

/// A bare (unquoted) `current_schema` or `current_role`: PostgreSQL's and
/// Trino's niladic session functions, read as a call with no arguments, as
/// sqlparser already reads `current_catalog`, `current_user` and
/// `session_user`. The keyword is the function even when a column of that
/// name is in scope; a quoted `"current_schema"` stays an identifier.
fn niladic_session_function(ident: &sp::Ident, span: Span) -> Option<ast::Expr> {
    let niladic = ident.quote_style.is_none()
        && ["current_schema", "current_role"]
            .iter()
            .any(|n| ident.value.eq_ignore_ascii_case(n));
    niladic.then(|| ast::Expr::Function {
        name: ident.value.clone(),
        args: vec![],
        distinct: false,
        order_by: vec![],
        span,
    })
}

/// Converts a chain of `AND` or of `OR`. sqlparser returns `a AND b AND c`
/// as a left-deep tree, one level per operator, so the operands are taken
/// off it in a loop: a filter with thousands of terms must not recurse once
/// per term. For the same reason [`join_chain`] builds the converted tree.
fn convert_condition(
    left: sp::Expr,
    op: sp::BinaryOperator,
    right: sp::Expr,
) -> Result<ast::Expr, ParseError> {
    // The operands, last first.
    let mut operands = vec![right];
    let mut expr = left;
    loop {
        match expr {
            sp::Expr::BinaryOp {
                left,
                op: inner,
                right,
            } if inner == op => {
                operands.push(*right);
                expr = *left;
            }
            first => {
                operands.push(first);
                break;
            }
        }
    }
    check_links(operands.len() - 1)?;
    let op = convert_binary_op(op)?;
    let _levels = Level::enter(chain_depth(operands.len()))?;
    let operands = operands
        .into_iter()
        .rev()
        .map(convert_expr)
        .collect::<Result<Vec<_>, _>>()?;
    let chain = join_chain(operands, |left, right| {
        let span = left.span().union(&right.span());
        ast::Expr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span,
        }
    });
    Ok(chain.expect("two operands or more"))
}

/// How many operators nest on the left of `expr`, as in `a + b + c` or
/// `a::int::text`, counted up to one past the limit.
fn operators_on_the_left(mut expr: &sp::Expr) -> usize {
    let mut operators = 0;
    while operators <= MAX_EXPRESSION_DEPTH {
        expr = match expr {
            sp::Expr::BinaryOp { left, .. } => left,
            sp::Expr::Cast { expr, .. }
            | sp::Expr::IsNull(expr)
            | sp::Expr::IsNotNull(expr)
            | sp::Expr::IsTrue(expr)
            | sp::Expr::IsFalse(expr)
            | sp::Expr::In { expr, .. }
            | sp::Expr::Between { expr, .. }
            | sp::Expr::Like { expr, .. } => expr,
            _ => break,
        };
        operators += 1;
    }
    operators
}

/// Convert a `sqlparser` [`sp::Expr`] into a arneb [`ast::Expr`].
pub(crate) fn convert_expr(expr: sp::Expr) -> Result<ast::Expr, ParseError> {
    let expr = match expr {
        sp::Expr::BinaryOp {
            left,
            op: op @ (sp::BinaryOperator::And | sp::BinaryOperator::Or),
            right,
        } => return convert_condition(*left, op, *right),
        expr => expr,
    };
    let _level = Level::enter(1)?;
    // Before `span`, which walks all of the chain, at every level of it.
    check_depth(operators_on_the_left(&expr))?;
    let span = expr.span();
    match expr {
        sp::Expr::Identifier(ident) => {
            if let Some(call) = niladic_session_function(&ident, span) {
                return Ok(call);
            }
            let ident_span = ident.span;
            Ok(ast::Expr::Column {
                col_ref: ast::ColumnRef::unqualified(ident.value, ident_span),
                span,
            })
        }
        sp::Expr::CompoundIdentifier(idents) => match idents.len() {
            // `[catalog.][schema.]table.column`: the planner matches the
            // qualifier against the end of a table's full name, as Trino
            // does, so `a.t.col` and `b.t.col` tell apart two tables `t`.
            n @ 2..=4 => {
                let column = &idents[n - 1];
                let col_span = idents[0].span.union(&column.span);
                // The parts before the column, innermost (the table) first.
                let mut qualifier = idents[..n - 1].iter().rev().map(|i| i.value.clone());
                Ok(ast::Expr::Column {
                    col_ref: ast::ColumnRef {
                        table: qualifier.next(),
                        schema: qualifier.next(),
                        catalog: qualifier.next(),
                        ..ast::ColumnRef::unqualified(column.value.clone(), col_span)
                    },
                    span,
                })
            }
            1 => {
                if let Some(call) = niladic_session_function(&idents[0], span) {
                    return Ok(call);
                }
                let ident_span = idents[0].span;
                Ok(ast::Expr::Column {
                    col_ref: ast::ColumnRef::unqualified(idents[0].value.clone(), ident_span),
                    span,
                })
            }
            // More parts than a table's full name and a column: the others
            // are fields of a struct column.
            _ => {
                let mut idents = idents;
                let fields = idents.split_off(idents.len().min(4));
                let _levels = Level::enter(fields.len())?;
                let mut expr = convert_expr(sp::Expr::CompoundIdentifier(idents))?;
                for field in fields {
                    expr = ast::Expr::FieldAccess {
                        expr: Box::new(expr),
                        field: field.value,
                        span,
                    };
                }
                Ok(expr)
            }
        },
        sp::Expr::Value(val_with_span) => {
            // Recognise extended-query protocol placeholders
            // (`$1`, `$2`, …) before falling through to scalar
            // value conversion.
            if let sp::Value::Placeholder(s) = &val_with_span.value {
                if let Some(idx) = parse_param_index(s) {
                    return Ok(ast::Expr::Parameter { index: idx, span });
                }
                return Err(ParseError::UnsupportedFeature(format!(
                    "unrecognised placeholder: {s}"
                )));
            }
            let scalar = convert_value(val_with_span.value)?;
            Ok(ast::Expr::Literal {
                value: scalar,
                span,
            })
        }
        sp::Expr::BinaryOp { left, op, right } => {
            // Constant-fold `DATE 'YYYY-MM-DD' ± INTERVAL 'N' UNIT`.
            // TPC-H queries (Q12 etc.) commonly write
            // `DATE '1994-01-01' + INTERVAL '1' YEAR` as the upper
            // bound of a date range — for YEAR / MONTH intervals
            // there's no clean runtime translation (calendar
            // arithmetic depends on month/leap-year boundaries), so
            // we evaluate the entire literal expression here using
            // chrono and emit a single `Literal(Date32)`.
            if matches!(op, sp::BinaryOperator::Plus | sp::BinaryOperator::Minus) {
                let folded = match (left.as_ref(), right.as_ref()) {
                    (sp::Expr::TypedString(ts), sp::Expr::Interval(iv)) => {
                        try_fold_date_interval(ts, &op, iv, span)?
                    }
                    (sp::Expr::Interval(iv), sp::Expr::TypedString(ts))
                        if matches!(op, sp::BinaryOperator::Plus) =>
                    {
                        try_fold_date_interval(ts, &op, iv, span)?
                    }
                    _ => None,
                };
                if let Some(folded) = folded {
                    return Ok(folded);
                }
            }
            let l = convert_expr(*left)?;
            let r = convert_expr(*right)?;
            // `a || b` is Trino/ANSI string concatenation. Lower it to
            // the 2-arg `CONCAT(a, b)` scalar function, which already
            // has the SQL NULL-propagating semantics `||` requires.
            if matches!(op, sp::BinaryOperator::StringConcat) {
                return Ok(ast::Expr::Function {
                    order_by: vec![],
                    name: "CONCAT".to_string(),
                    args: vec![ast::FunctionArg::Unnamed(l), ast::FunctionArg::Unnamed(r)],
                    distinct: false,
                    span,
                });
            }
            // PostgreSQL regex match operators lower to `regexp_like`;
            // `~*` / `!~*` prefix the pattern with the `(?i)` flag and
            // `!~` / `!~*` negate the result.
            if let Some((negated, insensitive, symbol)) = match op {
                sp::BinaryOperator::PGRegexMatch => Some((false, false, "~")),
                sp::BinaryOperator::PGRegexIMatch => Some((false, true, "~*")),
                sp::BinaryOperator::PGRegexNotMatch => Some((true, false, "!~")),
                sp::BinaryOperator::PGRegexNotIMatch => Some((true, true, "!~*")),
                _ => None,
            } {
                return lower_regex_operator(l, r, negated, insensitive, symbol, span);
            }
            let bin_op = convert_binary_op(op)?;
            Ok(ast::Expr::BinaryOp {
                left: Box::new(l),
                op: bin_op,
                right: Box::new(r),
                span,
            })
        }
        sp::Expr::UnaryOp { op, expr } => {
            // `-9223372036854775808` (i64::MIN) is lexed as a minus applied
            // to `9223372036854775808`, which alone overflows BIGINT. Trino
            // accepts the negated form as a BIGINT literal (and rejects the
            // bare or parenthesised magnitude), so fold exactly this case.
            if op == sp::UnaryOperator::Minus {
                if let sp::Expr::Value(v) = expr.as_ref() {
                    if let sp::Value::Number(s, _) = &v.value {
                        if s.parse::<u64>() == Ok(i64::MIN.unsigned_abs()) {
                            return Ok(ast::Expr::Literal {
                                value: ScalarValue::Int64(i64::MIN),
                                span,
                            });
                        }
                    }
                }
            }
            let e = convert_expr(*expr)?;
            let un_op = convert_unary_op(op)?;
            Ok(ast::Expr::UnaryOp {
                op: un_op,
                expr: Box::new(e),
                span,
            })
        }
        sp::Expr::Like {
            negated,
            expr,
            pattern,
            escape_char,
            any,
        } => {
            if any {
                return Err(ParseError::UnsupportedFeature("LIKE ANY".to_string()));
            }
            let l = convert_expr(*expr)?;
            let mut r = convert_expr(*pattern)?;
            // The LIKE kernel escapes with `\`; any other ESCAPE character
            // is rewritten into that form by `like_escape`.
            if let Some(escape) = escape_char {
                let escape = convert_expr(*escape)?;
                let backslash = matches!(
                    &escape,
                    ast::Expr::Literal { value: ScalarValue::Utf8(c), .. } if c == "\\"
                );
                if !backslash {
                    let pattern_span = r.span();
                    r = ast::Expr::Function {
                        order_by: vec![],
                        name: "like_escape".to_string(),
                        args: vec![
                            ast::FunctionArg::Unnamed(r),
                            ast::FunctionArg::Unnamed(escape),
                        ],
                        distinct: false,
                        span: pattern_span,
                    };
                }
            }
            let op = if negated {
                ast::BinaryOp::NotLike
            } else {
                ast::BinaryOp::Like
            };
            Ok(ast::Expr::BinaryOp {
                left: Box::new(l),
                op,
                right: Box::new(r),
                span,
            })
        }
        sp::Expr::IsNull(expr) => {
            let e = convert_expr(*expr)?;
            Ok(ast::Expr::IsNull {
                expr: Box::new(e),
                span,
            })
        }
        sp::Expr::IsNotNull(expr) => {
            let e = convert_expr(*expr)?;
            Ok(ast::Expr::IsNotNull {
                expr: Box::new(e),
                span,
            })
        }
        sp::Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let e = convert_expr(*expr)?;
            let lo = convert_expr(*low)?;
            let hi = convert_expr(*high)?;
            Ok(ast::Expr::Between {
                expr: Box::new(e),
                negated,
                low: Box::new(lo),
                high: Box::new(hi),
                span,
            })
        }
        sp::Expr::In {
            expr,
            target,
            negated,
            global: false,
        } => match target {
            sp::InTarget::List(list) => {
                let e = convert_expr(*expr)?;
                let items = list
                    .into_iter()
                    .map(convert_expr)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ast::Expr::InList {
                    expr: Box::new(e),
                    list: items,
                    negated,
                    span,
                })
            }
            sp::InTarget::Subquery(subquery) => {
                let e = convert_expr(*expr)?;
                let q = convert_query(*subquery)?;
                Ok(ast::Expr::InSubquery {
                    expr: Box::new(e),
                    subquery: Box::new(q),
                    negated,
                    span,
                })
            }
            // IN UNNEST(...) and IN <table> are other dialects' forms.
            other => Err(ParseError::UnsupportedFeature(format!(
                "expression: IN {other}"
            ))),
        },
        // `x = ANY (ARRAY[...])` / `x <> ALL (ARRAY[...])` over an `ARRAY[...]`
        // literal are IN lists; any other array operand is `Expr::AnyAll`.
        sp::Expr::AnyOp {
            left,
            compare_op: sp::BinaryOperator::Eq,
            right,
            ..
        } => array_in_list(*left, *right, false, span),
        sp::Expr::AllOp {
            left,
            compare_op: sp::BinaryOperator::NotEq,
            right,
        } => array_in_list(*left, *right, true, span),
        sp::Expr::Cast {
            kind,
            expr,
            data_type,
            format,
        } => {
            if format.is_some() {
                return Err(ParseError::UnsupportedFeature(
                    "CAST(... FORMAT ...)".to_string(),
                ));
            }
            let mut e = convert_expr(*expr)?;
            if matches!(data_type, sp::DataType::Bytea) {
                e = bytea_operand(e)?;
            } else if is_bytea_array(&data_type) {
                e = bytea_array_operand(e)?;
            }
            // `'name'::regclass` / `::regtype` are resolved by the planner
            // (pg-catalog-tables).
            let cast = if let Some(reg) = ["regclass", "regtype"]
                .into_iter()
                .find(|reg| is_custom_type(&data_type, reg))
            {
                ast::Expr::Function {
                    order_by: vec![],
                    name: reg.to_string(),
                    args: vec![ast::FunctionArg::Unnamed(e)],
                    distinct: false,
                    span,
                }
            } else {
                ast::Expr::Cast {
                    expr: Box::new(e),
                    length: varchar_length(&data_type),
                    data_type: match data_type {
                        // Only here: no table can be created with JSON
                        // columns.
                        sp::DataType::JSON => DataType::Json,
                        // Only here too: `bytea_operand` has read the text.
                        sp::DataType::Bytea => DataType::Binary,
                        data_type if is_bytea_array(&data_type) => {
                            DataType::List(Box::new(DataType::Binary))
                        }
                        data_type => convert_data_type(data_type)?,
                    },
                    span,
                }
            };
            // `TRY_CAST(x AS t)` (and BigQuery's `SAFE_CAST`) is Trino's
            // `TRY(CAST(x AS t))`: a value the target cannot hold is NULL.
            // The same holds for `TRY_CAST(x AS regclass)`.
            match kind {
                sp::CastKind::TryCast | sp::CastKind::SafeCast => Ok(ast::Expr::Function {
                    name: "TRY".to_string(),
                    args: vec![ast::FunctionArg::Unnamed(cast)],
                    distinct: false,
                    order_by: Vec::new(),
                    span,
                }),
                sp::CastKind::Cast | sp::CastKind::DoubleColon => Ok(cast),
            }
        }
        // Typed string literals (`DATE '...'`, `TIMESTAMP '...'`, `TIME '...'`)
        // parse as Expr::TypedString in sqlparser-rs. Lower them to casts,
        // except bare DECIMAL literals, whose precision and scale come from
        // their text rather than the default DECIMAL(38,0) cast type.
        sp::Expr::TypedString(ts) => {
            if ts.uses_odbc_syntax {
                return Err(ParseError::UnsupportedFeature(
                    "ODBC-style typed-string literal ({d '...'})".to_string(),
                ));
            }
            let text = match sp::Value::from(ts.value) {
                sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => s,
                other => {
                    return Err(ParseError::InvalidSyntax(format!(
                        "typed-string literal expects a string value, got: {other}"
                    )))
                }
            };
            if matches!(
                ts.data_type,
                sp::DataType::Decimal(sp::ExactNumberInfo::None)
            ) {
                let (negative, unsigned) = match text.strip_prefix('-') {
                    Some(unsigned) => (true, unsigned),
                    None => (false, text.as_str()),
                };
                let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
                if !unsigned.bytes().any(|b| b.is_ascii_digit()) {
                    return Err(ParseError::InvalidSyntax(format!(
                        "invalid decimal literal: {text}"
                    )));
                }
                let mut value = decimal_literal(unsigned, int_part, frac_part)?;
                if negative {
                    match &mut value {
                        ScalarValue::Decimal128 { value, .. } => *value = -*value,
                        ScalarValue::Float64(value) => *value = -*value,
                        _ => unreachable!(),
                    }
                }
                return Ok(ast::Expr::Literal { value, span });
            }
            if matches!(ts.data_type, sp::DataType::JSON) {
                let text = ast::Expr::Literal {
                    value: ScalarValue::Utf8(text),
                    span,
                };
                return Ok(ast::Expr::Function {
                    name: "JSON_PARSE".to_string(),
                    args: vec![ast::FunctionArg::Unnamed(text)],
                    distinct: false,
                    order_by: vec![],
                    span,
                });
            }
            let length = varchar_length(&ts.data_type);
            let mut dt = match ts.data_type {
                // As long as its text, unlike `CAST(x AS CHAR)`.
                sp::DataType::Char(None) | sp::DataType::Character(None) => {
                    let characters = text.chars().count();
                    if characters > CHAR_MAX_LENGTH as usize {
                        return Err(ParseError::UnsupportedFeature(format!(
                            "CHAR length: {characters}"
                        )));
                    }
                    DataType::Char(characters as u32)
                }
                data_type => convert_data_type(data_type)?,
            };
            if let DataType::Timestamp { timezone, .. } = &mut dt {
                if timezone.is_none() && names_time_zone(&text) {
                    *timezone = Some("UTC".to_string());
                }
            }
            Ok(ast::Expr::Cast {
                expr: Box::new(ast::Expr::Literal {
                    value: ScalarValue::Utf8(text),
                    span,
                }),
                data_type: dt,
                length,
                span,
            })
        }
        sp::Expr::Nested(expr) => {
            let e = convert_expr(*expr)?;
            Ok(ast::Expr::Nested {
                expr: Box::new(e),
                span,
            })
        }
        sp::Expr::Subquery(query) => {
            let q = convert_query(*query)?;
            Ok(ast::Expr::Subquery {
                query: Box::new(q),
                span,
            })
        }
        sp::Expr::Function(func) => convert_function(func, span),
        sp::Expr::Exists { subquery, negated } => {
            let q = convert_query(*subquery)?;
            Ok(ast::Expr::Exists {
                subquery: Box::new(q),
                negated,
                span,
            })
        }
        sp::Expr::Array(arr) => {
            let elements = arr
                .elem
                .into_iter()
                .map(convert_expr)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(ast::Expr::Array { elements, span })
        }
        sp::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op = match operand {
                Some(expr) => Some(Box::new(convert_expr(*expr)?)),
                None => None,
            };
            let mut conds = Vec::with_capacity(conditions.len());
            let mut results = Vec::with_capacity(conditions.len());
            for cw in conditions {
                conds.push(convert_expr(cw.condition)?);
                results.push(convert_expr(cw.result)?);
            }
            let el = match else_result {
                Some(expr) => Some(Box::new(convert_expr(*expr)?)),
                None => None,
            };
            Ok(ast::Expr::Case {
                operand: op,
                conditions: conds,
                results,
                else_result: el,
                span,
            })
        }
        sp::Expr::IsTrue(expr) => truth_test(*expr, false, true, span),
        sp::Expr::IsNotTrue(expr) => truth_test(*expr, false, false, span),
        sp::Expr::IsFalse(expr) => truth_test(*expr, true, true, span),
        sp::Expr::IsNotFalse(expr) => truth_test(*expr, true, false, span),
        sp::Expr::IsDistinctFrom(left, right) => distinct_from(*left, *right, false, span),
        sp::Expr::IsNotDistinctFrom(left, right) => distinct_from(*left, *right, true, span),
        sp::Expr::IsUnknown(expr) => Ok(ast::Expr::IsNull {
            expr: Box::new(convert_expr(*expr)?),
            span,
        }),
        sp::Expr::IsNotUnknown(expr) => Ok(ast::Expr::IsNotNull {
            expr: Box::new(convert_expr(*expr)?),
            span,
        }),
        sp::Expr::Interval(interval) => convert_interval(interval, span),
        sp::Expr::Substring {
            expr,
            substring_from,
            substring_for,
            special: _,
            shorthand: _,
        } => {
            // SQL's `SUBSTRING(s FROM <start> FOR <len>)` lowers to the
            // 3-arg comma form `SUBSTRING(s, <start>, <len>)` which the
            // executor's scalar function already implements. The 2-arg
            // `SUBSTRING(s FROM <start>)` form keeps the start argument
            // only. Without a FROM (just `SUBSTRING(s)`) we fall through
            // to a parse error — that shape isn't useful.
            let src = convert_expr(*expr)?;
            let from_e = substring_from
                .ok_or_else(|| {
                    ParseError::UnsupportedFeature("SUBSTRING without FROM clause".to_string())
                })
                .and_then(|e| convert_expr(*e))?;
            let mut args = vec![
                ast::FunctionArg::Unnamed(src),
                ast::FunctionArg::Unnamed(from_e),
            ];
            if let Some(for_e) = substring_for {
                args.push(ast::FunctionArg::Unnamed(convert_expr(*for_e)?));
            }
            Ok(ast::Expr::Function {
                order_by: vec![],
                name: "SUBSTRING".to_string(),
                args,
                distinct: false,
                span,
            })
        }
        sp::Expr::Extract {
            field,
            syntax: _,
            expr,
        } => {
            // SQL's `EXTRACT(YEAR FROM ts)` lowers to a 2-arg call
            // `EXTRACT('YEAR', ts)` which arneb's date function
            // registry already implements. We pass the field name as
            // an uppercase string literal so the executor can branch
            // on it without case-folding per row.
            let field_name = format!("{:?}", field).to_uppercase();
            let field_literal = ast::Expr::Literal {
                value: arneb_common::types::ScalarValue::Utf8(field_name),
                span,
            };
            let arg = convert_expr(*expr)?;
            Ok(ast::Expr::Function {
                order_by: vec![],
                name: "EXTRACT".to_string(),
                args: vec![
                    ast::FunctionArg::Unnamed(field_literal),
                    ast::FunctionArg::Unnamed(arg),
                ],
                distinct: false,
                span,
            })
        }
        // `CEIL(x)` / `FLOOR(x)` parse to dedicated sqlparser nodes
        // rather than generic function calls. Lower the plain forms to
        // the registry's CEIL / FLOOR scalar functions. The
        // `CEIL(x TO <unit>)` datetime form and the `CEIL(x, scale)`
        // form are not Trino syntax and stay unsupported.
        sp::Expr::Ceil { expr, field } if is_plain_ceil_floor(&field) => {
            unary_function_call("CEIL", *expr, span)
        }
        sp::Expr::Floor { expr, field } if is_plain_ceil_floor(&field) => {
            unary_function_call("FLOOR", *expr, span)
        }
        // `POSITION(sub IN s)` → `POSITION(sub, s)`.
        sp::Expr::Position { expr, r#in } => Ok(ast::Expr::Function {
            order_by: vec![],
            name: "POSITION".to_string(),
            args: vec![
                ast::FunctionArg::Unnamed(convert_expr(*expr)?),
                ast::FunctionArg::Unnamed(convert_expr(*r#in)?),
            ],
            distinct: false,
            span,
        }),
        // `TRIM([BOTH|LEADING|TRAILING] [chars FROM] s)` and
        // `TRIM(s, chars)` → `TRIM` / `LTRIM` / `RTRIM(s [, chars])`.
        sp::Expr::Trim {
            expr,
            trim_where,
            trim_what,
            trim_characters,
        } => {
            let name = match trim_where {
                Some(sp::TrimWhereField::Leading) => "LTRIM",
                Some(sp::TrimWhereField::Trailing) => "RTRIM",
                Some(sp::TrimWhereField::Both) | None => "TRIM",
            };
            let mut args = vec![ast::FunctionArg::Unnamed(convert_expr(*expr)?)];
            if let Some(what) = trim_what {
                args.push(ast::FunctionArg::Unnamed(convert_expr(*what)?));
            } else if let Some(mut chars) = trim_characters {
                if chars.len() != 1 {
                    return Err(ParseError::UnsupportedFeature(
                        "TRIM with more than one character-set argument".to_string(),
                    ));
                }
                args.push(ast::FunctionArg::Unnamed(convert_expr(chars.remove(0))?));
            }
            Ok(ast::Expr::Function {
                order_by: vec![],
                name: name.to_string(),
                args,
                distinct: false,
                span,
            })
        }
        sp::Expr::CompoundFieldAccess { root, access_chain } => {
            convert_compound_access(*root, access_chain, span)
        }
        other => Err(ParseError::UnsupportedFeature(format!(
            "expression: {other}"
        ))),
    }
}

/// `left IS [NOT] DISTINCT FROM right`, a comparison that is never NULL:
/// a call of `__is_distinct_from`, or a NULL test against a literal NULL.
#[inline(never)]
fn distinct_from(
    left: sp::Expr,
    right: sp::Expr,
    negated: bool,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    let left = convert_expr(left)?;
    let right = convert_expr(right)?;
    let is_null = |expr: &ast::Expr| {
        matches!(
            expr,
            ast::Expr::Literal {
                value: ScalarValue::Null,
                ..
            }
        )
    };
    let tested = match (is_null(&left), is_null(&right)) {
        (_, true) => Some(left.clone()),
        (true, false) => Some(right.clone()),
        (false, false) => None,
    };
    if let Some(expr) = tested {
        let expr = Box::new(expr);
        return Ok(if negated {
            ast::Expr::IsNull { expr, span }
        } else {
            ast::Expr::IsNotNull { expr, span }
        });
    }
    let distinct = ast::Expr::Function {
        order_by: vec![],
        name: ast::IS_DISTINCT_FROM.to_string(),
        args: vec![
            ast::FunctionArg::Unnamed(left),
            ast::FunctionArg::Unnamed(right),
        ],
        distinct: false,
        span,
    };
    Ok(if negated {
        ast::Expr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr: Box::new(distinct),
            span,
        }
    } else {
        distinct
    })
}

/// `expr IS [NOT] TRUE` and `expr IS [NOT] FALSE`, which are never NULL:
/// `CASE WHEN expr THEN matches ELSE NOT matches END`, over `NOT expr` for
/// the tests against FALSE.
#[inline(never)]
fn truth_test(
    expr: sp::Expr,
    negate: bool,
    matches: bool,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    let mut condition = convert_expr(expr)?;
    if negate {
        condition = ast::Expr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr: Box::new(condition),
            span,
        };
    }
    let literal = |value: bool| ast::Expr::Literal {
        value: ScalarValue::Boolean(value),
        span,
    };
    Ok(ast::Expr::Case {
        operand: None,
        conditions: vec![condition],
        results: vec![literal(matches)],
        else_result: Some(Box::new(literal(!matches))),
        span,
    })
}

/// In a WHERE clause NULL and false are the same, so the terms `x IS TRUE`
/// and `x IS FALSE` of its top-level AND are `x` and `NOT x`, which the
/// optimizer can push into a scan.
fn simplify_truth_tests(filter: &mut sp::Expr) {
    let mut expr = filter;
    loop {
        match expr {
            sp::Expr::BinaryOp {
                left,
                op: sp::BinaryOperator::And,
                right,
            } => {
                simplify_truth_test(right);
                expr = left;
            }
            last => return simplify_truth_test(last),
        }
    }
}

fn simplify_truth_test(term: &mut sp::Expr) {
    match term {
        sp::Expr::IsTrue(inner) => {
            let inner = std::mem::replace(inner.as_mut(), sp::Expr::value(sp::Value::Null));
            *term = inner;
        }
        sp::Expr::IsFalse(inner) => {
            let inner = std::mem::replace(inner.as_mut(), sp::Expr::value(sp::Value::Null));
            *term = sp::Expr::UnaryOp {
                op: sp::UnaryOperator::Not,
                expr: Box::new(sp::Expr::Nested(Box::new(inner))),
            };
        }
        _ => {}
    }
}

/// `root[i]...` and `(root).field...`: array subscripts and composite field
/// accesses, applied left to right. Slices (`[a:b]`) are refused.
///
/// The names before the first subscript of `t.tags[1]` are one dotted name,
/// as in `t.tags`: the planner tells tables, columns and fields apart.
#[inline(never)]
fn convert_compound_access(
    mut root: sp::Expr,
    mut access_chain: Vec<sp::AccessExpr>,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    // The caller has counted one of them.
    let _levels = Level::enter(access_chain.len().saturating_sub(1))?;
    if let sp::Expr::Identifier(first) = &root {
        let mut name = vec![first.clone()];
        name.extend(access_chain.iter().map_while(|access| match access {
            sp::AccessExpr::Dot(sp::Expr::Identifier(ident)) => Some(ident.clone()),
            _ => None,
        }));
        if name.len() > 1 {
            access_chain.drain(..name.len() - 1);
            root = sp::Expr::CompoundIdentifier(name);
        }
    }
    let mut expr = convert_expr(root)?;
    for access in access_chain {
        expr = match access {
            sp::AccessExpr::Subscript(sp::Subscript::Index { index }) => ast::Expr::Subscript {
                expr: Box::new(expr),
                index: Box::new(convert_expr(index)?),
                span,
            },
            sp::AccessExpr::Subscript(sp::Subscript::Slice { .. }) => {
                return Err(ParseError::UnsupportedFeature(
                    "array slice (expr[lower:upper])".to_string(),
                ))
            }
            sp::AccessExpr::Dot(sp::Expr::Identifier(ident)) => ast::Expr::FieldAccess {
                expr: Box::new(expr),
                field: ident.value,
                span,
            },
            sp::AccessExpr::Dot(other) => {
                return Err(ParseError::UnsupportedFeature(format!(
                    "field access .{other}"
                )))
            }
        };
    }
    Ok(expr)
}

/// True for the plain `CEIL(x)` / `FLOOR(x)` form (no `TO <unit>`, no scale).
fn is_plain_ceil_floor(field: &sp::CeilFloorKind) -> bool {
    matches!(
        field,
        sp::CeilFloorKind::DateTimeField(sp::DateTimeField::NoDateTime)
    )
}

/// Build a single-argument scalar function call `name(expr)`.
fn unary_function_call(name: &str, expr: sp::Expr, span: Span) -> Result<ast::Expr, ParseError> {
    Ok(ast::Expr::Function {
        order_by: vec![],
        name: name.to_string(),
        args: vec![ast::FunctionArg::Unnamed(convert_expr(expr)?)],
        distinct: false,
        span,
    })
}

/// Lowers `l ~ r` (and the `~*`, `!~`, `!~*` variants) to `regexp_like`.
/// A constant pattern is validated here so the error names the operator.
fn lower_regex_operator(
    l: ast::Expr,
    r: ast::Expr,
    negated: bool,
    insensitive: bool,
    symbol: &str,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    let literal = |text: String| ast::Expr::Literal {
        value: ScalarValue::Utf8(text),
        span,
    };
    let pattern = match r {
        ast::Expr::Literal {
            value: ScalarValue::Utf8(p),
            ..
        } => {
            let p = if insensitive { format!("(?i){p}") } else { p };
            if let Err(e) = regex::Regex::new(&p) {
                return Err(ParseError::UnsupportedFeature(format!(
                    "invalid regular expression in {symbol}: {e}"
                )));
            }
            literal(p)
        }
        other if insensitive => ast::Expr::Function {
            order_by: vec![],
            name: "CONCAT".to_string(),
            args: vec![
                ast::FunctionArg::Unnamed(literal("(?i)".to_string())),
                ast::FunctionArg::Unnamed(other),
            ],
            distinct: false,
            span,
        },
        other => other,
    };
    let call = ast::Expr::Function {
        order_by: vec![],
        name: "regexp_like".to_string(),
        args: vec![
            ast::FunctionArg::Unnamed(l),
            ast::FunctionArg::Unnamed(pattern),
        ],
        distinct: false,
        span,
    };
    Ok(if negated {
        ast::Expr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr: Box::new(call),
            span,
        }
    } else {
        call
    })
}

/// The signed count and unit of a single-unit interval literal:
/// `INTERVAL 'n' UNIT` or PostgreSQL's `INTERVAL 'n unit'` /
/// `INTERVAL '-n units'`. Anything else (multi-part strings such as
/// `'1 day 2 hours'`, `DAY TO HOUR`, fractions) is refused.
fn interval_parts(iv: &sp::Interval) -> Result<(i64, ast::IntervalUnit), ParseError> {
    use ast::IntervalUnit;
    use sp::DateTimeField;

    let unsupported = |what: String| ParseError::UnsupportedFeature(format!("interval {what}"));
    // The standard's place for the sign: `INTERVAL -'1' DAY`.
    if let sp::Expr::UnaryOp {
        op: sp::UnaryOperator::Minus,
        expr,
    } = iv.value.as_ref()
    {
        let (count, unit) = interval_parts(&sp::Interval {
            value: expr.clone(),
            ..iv.clone()
        })?;
        return match count.checked_neg() {
            Some(count) => Ok((count, unit)),
            None => Err(unsupported(format!("out of range: {iv}"))),
        };
    }
    let text = match iv.value.as_ref() {
        sp::Expr::Value(v) => match &v.value {
            sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => s.clone(),
            sp::Value::Number(n, _) => n.clone(),
            other => return Err(unsupported(format!("value: {other:?}"))),
        },
        other => return Err(unsupported(format!("value expression: {other}"))),
    };
    if let Some(last) = &iv.last_field {
        return range_interval(&text, iv.leading_field.as_ref(), last)
            .ok_or_else(|| unsupported(format!("with a range qualifier: {iv}")));
    }
    let (count, unit) = match &iv.leading_field {
        Some(field) => {
            let unit = match field {
                DateTimeField::Year | DateTimeField::Years => IntervalUnit::Year,
                DateTimeField::Quarter => IntervalUnit::Quarter,
                DateTimeField::Month | DateTimeField::Months => IntervalUnit::Month,
                DateTimeField::Week(None) | DateTimeField::Weeks => IntervalUnit::Week,
                DateTimeField::Day | DateTimeField::Days => IntervalUnit::Day,
                DateTimeField::Hour | DateTimeField::Hours => IntervalUnit::Hour,
                DateTimeField::Minute | DateTimeField::Minutes => IntervalUnit::Minute,
                DateTimeField::Second | DateTimeField::Seconds => IntervalUnit::Second,
                other => return Err(unsupported(format!("unit: {other}"))),
            };
            (text.trim(), unit)
        }
        None => {
            let mut words = text.split_whitespace();
            let (Some(count), Some(unit), None) = (words.next(), words.next(), words.next()) else {
                return Err(unsupported(format!(
                    "'{text}': only a single 'n unit' interval is supported"
                )));
            };
            let unit = IntervalUnit::from_name(unit)
                .ok_or_else(|| unsupported(format!("unit: '{unit}' in '{text}'")))?;
            (count, unit)
        }
    };
    let value = count
        .parse::<i64>()
        .map_err(|_| unsupported(format!("value not an integer: '{text}'")))?;
    Ok((value, unit))
}

/// The value of `INTERVAL 'text' FIRST TO LAST` in the smallest unit that it
/// has: `'1-2' YEAR TO MONTH` is 14 months, `'1 02:03:04' DAY TO SECOND` a
/// number of seconds, and `'1 00:00:00'` one day. Parts from the end can be
/// left out, as in Trino.
fn range_interval(
    text: &str,
    first: Option<&sp::DateTimeField>,
    last: &sp::DateTimeField,
) -> Option<(i64, ast::IntervalUnit)> {
    use ast::IntervalUnit as Unit;
    use sp::DateTimeField as Field;
    let text = text.trim();
    let (sign, text) = match text.strip_prefix('-') {
        Some(text) => (-1, text),
        None => (1, text.strip_prefix('+').unwrap_or(text)),
    };
    let number = |text: &str| {
        let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
        digits.then(|| text.parse::<i64>().ok()).flatten()
    };
    if let (Some(Field::Year), Field::Month) = (first, last) {
        let (years, months) = text.split_once('-').unwrap_or((text, "0"));
        let months = number(years)?
            .checked_mul(12)?
            .checked_add(number(months)?)?;
        return Some((sign * months, Unit::Month));
    }
    // Each unit, its seconds and what stands between it and the one before.
    const UNITS: [(Unit, i64, char); 4] = [
        (Unit::Day, 86_400, ' '),
        (Unit::Hour, 3_600, ' '),
        (Unit::Minute, 60, ':'),
        (Unit::Second, 1, ':'),
    ];
    let place = |field: &Field| match field {
        Field::Day => Some(0),
        Field::Hour => Some(1),
        Field::Minute => Some(2),
        Field::Second => Some(3),
        _ => None,
    };
    let (first, last) = (place(first?)?, place(last)?);
    if first >= last {
        return None;
    }
    let mut rest = Some(text);
    let mut seconds = 0i64;
    for (i, (_, size, _)) in UNITS.iter().enumerate().take(last + 1).skip(first) {
        let Some(text) = rest else { break };
        let next = UNITS.get(i + 1).filter(|_| i < last);
        let (part, after) = match next.and_then(|(.., separator)| text.split_once(*separator)) {
            Some((part, after)) => (part, Some(after)),
            None => (text, None),
        };
        seconds = number(part)?.checked_mul(*size)?.checked_add(seconds)?;
        rest = after;
    }
    let days = seconds % 86_400 == 0;
    let (count, unit) = if days {
        (seconds / 86_400, Unit::Day)
    } else {
        (seconds, Unit::Second)
    };
    Some((sign * count, unit))
}

/// Convert an interval literal into [`ast::Expr::Interval`]. The
/// planner lowers it as an operand of `+`/`-` on a date or timestamp
/// (a DATE ± DAY interval stays plain integer-day arithmetic, the form
/// the TPC-H queries plan with) and rejects it anywhere else.
fn convert_interval(interval: sp::Interval, span: Span) -> Result<ast::Expr, ParseError> {
    let (value, unit) = interval_parts(&interval)?;
    Ok(ast::Expr::Interval { value, unit, span })
}

/// Whether the text of a `TIMESTAMP '...'` literal ends in a time zone or an
/// offset (`2026-01-01 00:00:00 UTC`, `...+08:00`), which makes it a
/// `TIMESTAMP WITH TIME ZONE`, as in Trino.
fn names_time_zone(text: &str) -> bool {
    // The time follows the date after a blank or a `T`.
    text.trim()
        .split_once([' ', 'T', 't'])
        .is_some_and(|(_, time)| {
            time.contains(|c: char| c == '+' || c == '-' || c.is_ascii_alphabetic())
        })
}

/// Constant-fold `DATE 'YYYY-MM-DD' ± INTERVAL 'N' UNIT` to a single
/// `Literal(Date32)`. Returns `None` if the typed string is not a
/// parseable DATE literal or the unit is finer than a day — caller
/// falls back to normal `BinaryOp` conversion, which the planner lowers.
///
/// Calendar arithmetic via `chrono`:
/// - DAY / WEEK: `NaiveDate ± Duration::days`
/// - MONTH: `NaiveDate::checked_add/sub_months` (handles month-end
///   clipping per ISO/SQL semantics).
/// - QUARTER / YEAR: same as MONTH × 3 / × 12.
fn try_fold_date_interval(
    ts: &sp::TypedString,
    op: &sp::BinaryOperator,
    iv: &sp::Interval,
    span: Span,
) -> Result<Option<ast::Expr>, ParseError> {
    use ast::IntervalUnit;
    use chrono::{Months, NaiveDate};

    // Only fold when the typed-string is a DATE literal.
    if !matches!(ts.data_type, sp::DataType::Date) {
        return Ok(None);
    }
    let date_str = match &ts.value.value {
        sp::Value::SingleQuotedString(s) | sp::Value::DoubleQuotedString(s) => s.clone(),
        _ => return Ok(None),
    };
    let date = match NaiveDate::parse_from_str(&date_str, "%Y-%m-%d") {
        Ok(d) => d,
        Err(_) => return Ok(None),
    };

    let (n, unit) = interval_parts(iv)?;
    let n = match op {
        sp::BinaryOperator::Plus => Some(n),
        sp::BinaryOperator::Minus => n.checked_neg(),
        _ => return Ok(None),
    };
    let shift_months = |months: i64| -> Option<NaiveDate> {
        let magnitude = Months::new(u32::try_from(months.unsigned_abs()).ok()?);
        if months >= 0 {
            date.checked_add_months(magnitude)
        } else {
            date.checked_sub_months(magnitude)
        }
    };
    let shift_days = |days: i64| -> Option<NaiveDate> {
        date.checked_add_signed(chrono::Duration::try_days(days)?)
    };
    let new_date = match unit {
        IntervalUnit::Day => n.and_then(shift_days),
        IntervalUnit::Week => n.and_then(|n| n.checked_mul(7)).and_then(shift_days),
        IntervalUnit::Month => n.and_then(shift_months),
        IntervalUnit::Quarter => n.and_then(|n| n.checked_mul(3)).and_then(shift_months),
        IntervalUnit::Year => n.and_then(|n| n.checked_mul(12)).and_then(shift_months),
        IntervalUnit::Hour | IntervalUnit::Minute | IntervalUnit::Second => return Ok(None),
    };
    let new_date = new_date.ok_or_else(|| {
        ParseError::UnsupportedFeature(format!(
            "date interval arithmetic overflow: {date} {op:?} {unit:?}"
        ))
    })?;

    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch date");
    let days = new_date.signed_duration_since(epoch).num_days() as i32;
    Ok(Some(ast::Expr::Literal {
        value: arneb_common::types::ScalarValue::Date32(days),
        span,
    }))
}

/// Convert a `sqlparser` [`sp::Function`] into a arneb [`ast::Expr::Function`].
fn convert_function(mut func: sp::Function, span: Span) -> Result<ast::Expr, ParseError> {
    // Identifier quotes are dropped (`"sum"(x)` is `sum(x)`), and so is a
    // `pg_catalog.` qualifier: PostgreSQL's search path always holds
    // pg_catalog, so clients qualify its functions freely.
    let parts: Vec<_> = func.name.0.iter().map(|p| p.as_ident()).collect();
    let mut name = match parts.as_slice() {
        [Some(f)] => f.value.clone(),
        [Some(schema), Some(f)] if schema.value.eq_ignore_ascii_case("pg_catalog") => {
            f.value.clone()
        }
        _ => func.name.to_string(),
    };
    let name_upper = name.to_uppercase();
    clauses::check_function(&name, &func)?;

    let filter = func.filter.take();
    if filter.is_some() && !takes_filter(&name_upper) {
        return Err(ParseError::UnsupportedFeature(format!(
            "FILTER (WHERE ...) on {name}(...)"
        )));
    }
    // Ordered-set aggregates: `percentile_cont(f) WITHIN GROUP (ORDER BY x)`
    // becomes `percentile_cont(f, x)` with `x` (and its direction) also as
    // the aggregate's ORDER BY. Every other function refuses WITHIN GROUP.
    let is_ordered_set = matches!(name_upper.as_str(), "PERCENTILE_CONT" | "PERCENTILE_DISC");
    let within_group = std::mem::take(&mut func.within_group);
    let is_listagg = name_upper == "LISTAGG";
    if !within_group.is_empty() && !is_ordered_set && !is_listagg {
        return Err(ParseError::UnsupportedFeature(format!(
            "WITHIN GROUP on {name}(...)"
        )));
    }
    if is_ordered_set {
        return convert_ordered_set_aggregate(func, name, within_group, span);
    }
    if is_listagg {
        return convert_listagg(func, within_group, filter, span);
    }

    // Desugar COALESCE(a, b, ...) → CASE WHEN a IS NOT NULL THEN a WHEN b IS NOT NULL THEN b ... ELSE last END
    if name_upper == "COALESCE" {
        let raw_args = match func.args {
            sp::FunctionArguments::List(arg_list) => arg_list
                .args
                .into_iter()
                .map(|a| match a {
                    sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e)) => {
                        count_nodes(|| convert_expr(e))
                    }
                    _ => Err(ParseError::UnsupportedFeature(
                        "non-expression COALESCE argument".to_string(),
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => {
                return Err(ParseError::InvalidSyntax(
                    "COALESCE requires arguments".to_string(),
                ))
            }
        };
        if raw_args.is_empty() {
            return Err(ParseError::InvalidSyntax(
                "COALESCE requires at least one argument".to_string(),
            ));
        }
        if raw_args.len() == 1 {
            return Ok(raw_args.into_iter().next().unwrap().0);
        }
        let last = raw_args.len() - 1;
        let mut conditions = Vec::new();
        let mut results = Vec::new();
        for (arg, nodes) in &raw_args[..last] {
            copy_nodes(*nodes)?;
            let arg_span = arg.span();
            conditions.push(ast::Expr::IsNotNull {
                expr: Box::new(arg.clone()),
                span: arg_span,
            });
            results.push(arg.clone());
        }
        return Ok(ast::Expr::Case {
            operand: None,
            conditions,
            results,
            else_result: Some(Box::new(raw_args.into_iter().last().unwrap().0)),
            span,
        });
    }

    // Desugar Trino's IF(cond, a [, b]) → CASE WHEN cond THEN a [ELSE b] END.
    // Lowering to CASE keeps Trino's lazy evaluation (only the selected
    // branch matters per row) and reuses CASE's branch type unification.
    // A NULL condition selects the ELSE branch (or NULL), as in Trino.
    if name_upper == "IF" && func.over.is_none() {
        let raw_args = match func.args {
            sp::FunctionArguments::List(arg_list) => arg_list
                .args
                .into_iter()
                .map(|a| match a {
                    sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e)) => convert_expr(e),
                    _ => Err(ParseError::UnsupportedFeature(
                        "non-expression IF argument".to_string(),
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => {
                return Err(ParseError::InvalidSyntax(
                    "IF requires arguments".to_string(),
                ))
            }
        };
        if !(2..=3).contains(&raw_args.len()) {
            return Err(ParseError::InvalidSyntax(
                "IF requires two or three arguments: IF(condition, true_value [, false_value])"
                    .to_string(),
            ));
        }
        let mut args_iter = raw_args.into_iter();
        let cond = args_iter.next().unwrap();
        let then = args_iter.next().unwrap();
        let else_result = args_iter.next().map(Box::new);
        return Ok(ast::Expr::Case {
            operand: None,
            conditions: vec![cond],
            results: vec![then],
            else_result,
            span,
        });
    }

    // Desugar NULLIF(a, b) → CASE WHEN a = b THEN NULL ELSE a END
    if name_upper == "NULLIF" {
        let raw_args = match func.args {
            sp::FunctionArguments::List(arg_list) => arg_list
                .args
                .into_iter()
                .map(|a| match a {
                    sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e)) => {
                        count_nodes(|| convert_expr(e))
                    }
                    _ => Err(ParseError::UnsupportedFeature(
                        "non-expression NULLIF argument".to_string(),
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => {
                return Err(ParseError::InvalidSyntax(
                    "NULLIF requires arguments".to_string(),
                ))
            }
        };
        if raw_args.len() != 2 {
            return Err(ParseError::InvalidSyntax(
                "NULLIF requires exactly two arguments".to_string(),
            ));
        }
        let mut args_iter = raw_args.into_iter();
        let (a, nodes) = args_iter.next().unwrap();
        let (b, _) = args_iter.next().unwrap();
        copy_nodes(nodes)?;
        let a_span = a.span();
        let cmp_span = a_span.union(&b.span());
        return Ok(ast::Expr::Case {
            operand: None,
            conditions: vec![ast::Expr::BinaryOp {
                left: Box::new(a.clone()),
                op: ast::BinaryOp::Eq,
                right: Box::new(b),
                span: cmp_span,
            }],
            results: vec![ast::Expr::Literal {
                value: ScalarValue::Null,
                span,
            }],
            else_result: Some(Box::new(a)),
            span,
        });
    }

    if matches!(name_upper.as_str(), "CURRENT_TIMESTAMP" | "LOCALTIMESTAMP") {
        if let sp::FunctionArguments::List(list) = &func.args {
            if let [sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(digits))] =
                list.args.as_slice()
            {
                return timestamp_with_digits(name, digits, span);
            }
        }
    }

    let (mut args, is_distinct, agg_order_by) = match func.args {
        sp::FunctionArguments::None => (vec![], false, vec![]),
        sp::FunctionArguments::Subquery(_) => {
            return Err(ParseError::UnsupportedFeature(
                "subquery as function argument".to_string(),
            ));
        }
        sp::FunctionArguments::List(arg_list) => {
            let distinct_flag =
                arg_list.duplicate_treatment == Some(sp::DuplicateTreatment::Distinct);
            let args = arg_list
                .args
                .into_iter()
                .map(convert_function_arg)
                .collect::<Result<Vec<_>, _>>()?;
            let mut agg_order_by = Vec::new();
            for clause in arg_list.clauses {
                match clause {
                    sp::FunctionArgumentClause::OrderBy(items) => {
                        agg_order_by = items
                            .into_iter()
                            .map(convert_order_by_expr)
                            .collect::<Result<Vec<_>, _>>()?;
                    }
                    other => {
                        return Err(ParseError::UnsupportedFeature(format!(
                            "{other} inside {name}(...)"
                        )));
                    }
                }
            }
            (args, distinct_flag, agg_order_by)
        }
    };

    // `f(x) IGNORE NULLS`; `f(x IGNORE NULLS)` is rejected with the other
    // argument clauses above.
    let ignore_nulls = match func.null_treatment {
        None => false,
        Some(_) if func.over.is_none() => {
            return Err(ParseError::UnsupportedFeature(format!(
                "IGNORE NULLS / RESPECT NULLS on {name}(...) without an OVER clause"
            )));
        }
        Some(treatment) => treatment == sp::NullTreatment::IgnoreNulls,
    };

    if name_upper == "ARRAY_AGG" && args.len() != 1 {
        return Err(ParseError::InvalidSyntax(
            "array_agg takes one argument".to_string(),
        ));
    }
    // `count_if(b)` is `count(CASE WHEN b THEN 1 END)`.
    if name_upper == "COUNT_IF" {
        let condition = match (args.pop(), args.is_empty()) {
            (Some(ast::FunctionArg::Unnamed(condition)), true) => condition,
            _ => {
                return Err(ParseError::InvalidSyntax(
                    "count_if takes one argument".to_string(),
                ))
            }
        };
        args = vec![ast::FunctionArg::Unnamed(ast::Expr::Case {
            operand: None,
            conditions: vec![condition],
            results: vec![ast::Expr::Literal {
                value: ScalarValue::Int64(1),
                span,
            }],
            else_result: None,
            span,
        })];
        name = "COUNT".to_string();
    }
    if let Some(condition) = filter {
        args = filtered_aggregate_args(&name, args, convert_expr(*condition)?, span)?;
    }

    // Check for window function (OVER clause)
    if let Some(over) = func.over {
        if !agg_order_by.is_empty() {
            return Err(ParseError::UnsupportedFeature(format!(
                "ORDER BY inside {name}(...) in a window function"
            )));
        }
        let spec = match over {
            sp::WindowType::WindowSpec(spec) => resolve_window_spec(spec)?,
            sp::WindowType::NamedWindow(name) => named_window(&name)?,
        };
        let frame = spec.window_frame.map(convert_window_frame).transpose()?;
        if is_distinct {
            return Err(ParseError::UnsupportedFeature(
                "DISTINCT in window function arguments".to_string(),
            ));
        }
        let partition_by = spec
            .partition_by
            .into_iter()
            .map(convert_expr)
            .collect::<Result<Vec<_>, _>>()?;
        let order_by = spec
            .order_by
            .into_iter()
            .map(convert_order_by_expr)
            .collect::<Result<Vec<_>, _>>()?;
        let plain_args = args
            .into_iter()
            .filter_map(|a| match a {
                ast::FunctionArg::Unnamed(e) => Some(e),
                ast::FunctionArg::Wildcard => None,
            })
            .collect();
        return Ok(ast::Expr::WindowFunction {
            name,
            args: plain_args,
            partition_by,
            order_by,
            ignore_nulls,
            frame,
            span,
        });
    }

    Ok(ast::Expr::Function {
        name,
        args,
        distinct: is_distinct,
        order_by: agg_order_by,
        span,
    })
}

/// `current_timestamp(digits)`: the time with this many digits after the
/// second.
fn timestamp_with_digits(
    name: String,
    digits: &sp::Expr,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    let call = |name: &str, args: Vec<ast::Expr>| ast::Expr::Function {
        name: name.to_string(),
        args: args.into_iter().map(ast::FunctionArg::Unnamed).collect(),
        distinct: false,
        order_by: vec![],
        span,
    };
    let now = call(&name, vec![]);
    let digits = digits.to_string();
    let unit = match digits.parse::<u8>() {
        Ok(0) => "second",
        Ok(3) => "millisecond",
        Ok(6..=12) => return Ok(now),
        _ => {
            return Err(ParseError::UnsupportedFeature(format!(
                "{name}({digits}): the precision must be 0, 3 or from 6 to 12"
            )))
        }
    };
    let unit = ast::Expr::Literal {
        value: ScalarValue::Utf8(unit.to_string()),
        span,
    };
    Ok(call("DATE_TRUNC", vec![unit, now]))
}

/// Whether `FILTER (WHERE ...)` is supported on the function `name_upper`.
fn takes_filter(name_upper: &str) -> bool {
    matches!(
        name_upper,
        "COUNT"
            | "SUM"
            | "AVG"
            | "MIN"
            | "MAX"
            | "BOOL_AND"
            | "BOOL_OR"
            | "ARRAY_AGG"
            | "APPROX_DISTINCT"
            | "APPROX_PERCENTILE"
            | "ARBITRARY"
            | "ANY_VALUE"
            | "COUNT_IF"
            | "LISTAGG"
            | "MAX_BY"
            | "MIN_BY"
            | "STDDEV"
            | "STDDEV_SAMP"
            | "STDDEV_POP"
            | "VARIANCE"
            | "VAR_SAMP"
            | "VAR_POP"
    )
}

/// The arguments of `name(args) FILTER (WHERE condition)` as a call without
/// FILTER. The aggregates skip NULL, so `sum(x)` becomes
/// `sum(CASE WHEN condition THEN x END)`, and `count(*)` counts a constant.
/// `array_agg` keeps NULL: it gets the condition, never NULL itself, as a
/// second argument. `approx_distinct` keeps its maximum error as it is.
fn filtered_aggregate_args(
    name: &str,
    args: Vec<ast::FunctionArg>,
    condition: ast::Expr,
    span: Span,
) -> Result<Vec<ast::FunctionArg>, ParseError> {
    let case = |then: ast::Expr, else_result: Option<ast::Expr>| {
        ast::FunctionArg::Unnamed(ast::Expr::Case {
            operand: None,
            conditions: vec![condition.clone()],
            results: vec![then],
            else_result: else_result.map(Box::new),
            span,
        })
    };
    let literal = |value: ScalarValue| ast::Expr::Literal { value, span };
    let mut args = args.into_iter();
    let filtered = match (args.next(), args.next()) {
        (Some(value), None) if name.eq_ignore_ascii_case("ARRAY_AGG") => {
            let keep = case(
                literal(ScalarValue::Boolean(true)),
                Some(literal(ScalarValue::Boolean(false))),
            );
            vec![value, keep]
        }
        (Some(ast::FunctionArg::Unnamed(value)), error)
            if ["APPROX_DISTINCT", "APPROX_PERCENTILE"]
                .iter()
                .any(|f| name.eq_ignore_ascii_case(f)) =>
        {
            // The planner checks the second argument and refuses more.
            let mut filtered = vec![case(value, None)];
            filtered.extend(error);
            filtered.extend(args);
            filtered
        }
        // A row with a NULL key is skipped.
        (Some(value), Some(ast::FunctionArg::Unnamed(key)))
            if name.eq_ignore_ascii_case("MAX_BY") || name.eq_ignore_ascii_case("MIN_BY") =>
        {
            let mut filtered = vec![value, case(key, None)];
            filtered.extend(args);
            filtered
        }
        (Some(ast::FunctionArg::Unnamed(value)), None) => vec![case(value, None)],
        (Some(ast::FunctionArg::Wildcard) | None, None) if name.eq_ignore_ascii_case("COUNT") => {
            vec![case(literal(ScalarValue::Int64(1)), None)]
        }
        _ => {
            return Err(ParseError::InvalidSyntax(format!(
                "{name} takes one argument"
            )))
        }
    };
    Ok(filtered)
}

/// The frames of `ROWS`, with ends any constant number of rows from the
/// current one, and those of `RANGE` and `GROUPS` that Arneb runs.
fn convert_window_frame(frame: sp::WindowFrame) -> Result<ast::WindowFrame, ParseError> {
    use sp::{WindowFrameBound as Bound, WindowFrameUnits as Units};
    let sp::WindowFrame {
        units,
        start_bound,
        end_bound,
    } = frame;
    let end_bound = end_bound.unwrap_or(Bound::CurrentRow);
    let invalid = |what: &str| Err(ParseError::InvalidSyntax(format!("window frame: {what}")));
    match (&start_bound, &end_bound) {
        (Bound::Following(None), _) => return invalid("it cannot start at UNBOUNDED FOLLOWING"),
        (_, Bound::Preceding(None)) => return invalid("it cannot end at UNBOUNDED PRECEDING"),
        (Bound::CurrentRow, Bound::Preceding(_))
        | (Bound::Following(_), Bound::Preceding(_) | Bound::CurrentRow) => {
            return invalid("it cannot end before it starts")
        }
        _ => {}
    }
    match (units, start_bound, end_bound) {
        (_, Bound::Preceding(None), Bound::Following(None)) => Ok(ast::WindowFrame::Partition),
        (Units::Range, Bound::Preceding(None), Bound::CurrentRow) => Ok(ast::WindowFrame::Range),
        (Units::Rows, start, end) => match (frame_offset(start)?, frame_offset(end)?) {
            (None, Some(0)) => Ok(ast::WindowFrame::Rows),
            (start, end) => Ok(ast::WindowFrame::RowsBetween { start, end }),
        },
        _ => Err(ParseError::UnsupportedFeature(
            "this window frame clause: RANGE frames start at UNBOUNDED PRECEDING and end at \
             CURRENT ROW or UNBOUNDED FOLLOWING, and GROUPS frames are the whole partition; ROWS \
             frames may start and end at any row"
                .to_string(),
        )),
    }
}

/// The end of a `ROWS` frame, counted from the current row; `None` if it is
/// unbounded.
fn frame_offset(bound: sp::WindowFrameBound) -> Result<Option<i64>, ParseError> {
    let (rows, sign) = match bound {
        sp::WindowFrameBound::CurrentRow => return Ok(Some(0)),
        sp::WindowFrameBound::Preceding(None) | sp::WindowFrameBound::Following(None) => {
            return Ok(None)
        }
        sp::WindowFrameBound::Preceding(Some(rows)) => (rows, -1),
        sp::WindowFrameBound::Following(Some(rows)) => (rows, 1),
    };
    if let sp::Expr::Value(value) = rows.as_ref() {
        if let ScalarValue::Int64(rows) = convert_value(value.value.clone())? {
            return Ok(Some(sign * rows));
        }
    }
    Err(ParseError::UnsupportedFeature(format!(
        "window frame offset {rows}: it must be an integer literal of at least 0"
    )))
}

thread_local! {
    /// The `WINDOW` clause of the `SELECT` being converted.
    static WINDOWS: RefCell<Vec<(sp::Ident, sp::WindowSpec)>> = const { RefCell::new(Vec::new()) };
}

/// Makes the windows of a `WINDOW` clause known to the functions converted
/// while it lives. A subquery does not see those of the query around it.
struct WindowScope {
    outer: Vec<(sp::Ident, sp::WindowSpec)>,
}

impl WindowScope {
    fn enter(clause: Vec<sp::NamedWindowDefinition>) -> Result<Self, ParseError> {
        let scope = Self {
            outer: WINDOWS.take(),
        };
        for sp::NamedWindowDefinition(name, window) in clause {
            if named_window(&name).is_ok() {
                return Err(ParseError::InvalidSyntax(format!(
                    "window {name} is defined twice"
                )));
            }
            // A window may build on the ones before it.
            let spec = match window {
                sp::NamedWindowExpr::NamedWindow(base) => named_window(&base)?,
                sp::NamedWindowExpr::WindowSpec(spec) => resolve_window_spec(spec)?,
            };
            WINDOWS.with_borrow_mut(|windows| windows.push((name, spec)));
        }
        Ok(scope)
    }
}

impl Drop for WindowScope {
    fn drop(&mut self) {
        WINDOWS.set(std::mem::take(&mut self.outer));
    }
}

fn named_window(name: &sp::Ident) -> Result<sp::WindowSpec, ParseError> {
    WINDOWS.with_borrow(|windows| {
        windows
            .iter()
            .find(|(known, _)| known.value.eq_ignore_ascii_case(&name.value))
            .map(|(_, spec)| spec.clone())
            .ok_or_else(|| ParseError::InvalidSyntax(format!("window {name} is not defined")))
    })
}

/// `spec` without a reference to a named window: `(w ORDER BY x)` has the
/// PARTITION BY of `w`, and may add the ORDER BY and the frame `w` has not.
fn resolve_window_spec(spec: sp::WindowSpec) -> Result<sp::WindowSpec, ParseError> {
    let Some(name) = spec.window_name else {
        return Ok(spec);
    };
    let base = named_window(&name)?;
    let invalid = |what: &str| {
        Err(ParseError::InvalidSyntax(format!(
            "OVER ({name} ...) {what} window {name}"
        )))
    };
    if !spec.partition_by.is_empty() {
        return invalid("cannot change the PARTITION BY of");
    }
    if !spec.order_by.is_empty() && !base.order_by.is_empty() {
        return invalid("cannot change the ORDER BY of");
    }
    if base.window_frame.is_some() {
        return invalid("cannot build on the frame of");
    }
    Ok(sp::WindowSpec {
        window_name: None,
        partition_by: base.partition_by,
        order_by: if spec.order_by.is_empty() {
            base.order_by
        } else {
            spec.order_by
        },
        window_frame: spec.window_frame,
    })
}

/// `percentile_cont`/`percentile_disc(f) WITHIN GROUP (ORDER BY x)` as
/// `name(f, x)` with ORDER BY `x`: one fraction, one sort key, and no
/// DISTINCT, in-argument ORDER BY or OVER.
fn convert_ordered_set_aggregate(
    func: sp::Function,
    name: String,
    within_group: Vec<sp::OrderByExpr>,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    if func.over.is_some() {
        return Err(ParseError::UnsupportedFeature(format!(
            "{name}(...) as a window function"
        )));
    }
    let fraction = match func.args {
        sp::FunctionArguments::List(arg_list)
            if arg_list.duplicate_treatment.is_none()
                && arg_list.clauses.is_empty()
                && arg_list.args.len() == 1 =>
        {
            match convert_function_arg(arg_list.args.into_iter().next().unwrap())? {
                ast::FunctionArg::Unnamed(e) => e,
                ast::FunctionArg::Wildcard => {
                    return Err(ParseError::InvalidSyntax(format!(
                        "{name} requires a fraction argument"
                    )))
                }
            }
        }
        _ => {
            return Err(ParseError::InvalidSyntax(format!(
                "{name} takes one fraction argument: {name}(f) WITHIN GROUP (ORDER BY x)"
            )))
        }
    };
    if within_group.len() != 1 {
        return Err(ParseError::InvalidSyntax(format!(
            "{name} requires WITHIN GROUP (ORDER BY x) with exactly one sort key"
        )));
    }
    let (key, nodes) =
        count_nodes(|| convert_order_by_expr(within_group.into_iter().next().unwrap()))?;
    copy_nodes(nodes)?;
    Ok(ast::Expr::Function {
        name,
        args: vec![
            ast::FunctionArg::Unnamed(fraction),
            ast::FunctionArg::Unnamed(key.expr.clone()),
        ],
        distinct: false,
        order_by: vec![key],
        span,
    })
}

/// `listagg(x [, sep]) WITHIN GROUP (ORDER BY ...)` is
/// `array_join(array_agg(x ORDER BY ...) FILTER (WHERE x IS NOT NULL), sep)`.
/// `DISTINCT` goes to the `array_agg`.
fn convert_listagg(
    func: sp::Function,
    within_group: Vec<sp::OrderByExpr>,
    filter: Option<Box<sp::Expr>>,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    if func.over.is_some() {
        return Err(ParseError::UnsupportedFeature(
            "listagg(...) as a window function".to_string(),
        ));
    }
    if within_group.is_empty() {
        return Err(ParseError::InvalidSyntax(
            "listagg requires WITHIN GROUP (ORDER BY ...)".to_string(),
        ));
    }
    let sp::FunctionArguments::List(list) = func.args else {
        return Err(ParseError::InvalidSyntax(
            "listagg takes a value and an optional separator".to_string(),
        ));
    };
    let distinct = list.duplicate_treatment == Some(sp::DuplicateTreatment::Distinct);
    if let Some(clause) = list.clauses.first() {
        return Err(ParseError::UnsupportedFeature(format!(
            "{clause} inside listagg(...)"
        )));
    }
    let mut args = list.args.into_iter();
    let (value, nodes) = match args.next() {
        Some(arg) => match count_nodes(|| convert_function_arg(arg))? {
            (ast::FunctionArg::Unnamed(value), nodes) => (value, nodes),
            (ast::FunctionArg::Wildcard, _) => {
                return Err(ParseError::InvalidSyntax("listagg(*)".to_string()))
            }
        },
        None => {
            return Err(ParseError::InvalidSyntax(
                "listagg takes a value and an optional separator".to_string(),
            ))
        }
    };
    let separator = match args.next().map(convert_function_arg).transpose()? {
        None => ast::Expr::Literal {
            value: ScalarValue::Utf8(String::new()),
            span,
        },
        Some(ast::FunctionArg::Unnamed(
            literal @ ast::Expr::Literal {
                value: ScalarValue::Utf8(_),
                ..
            },
        )) => literal,
        Some(_) => {
            return Err(ParseError::InvalidSyntax(
                "the separator of listagg must be a string literal".to_string(),
            ))
        }
    };
    if args.next().is_some() {
        return Err(ParseError::InvalidSyntax(
            "listagg takes a value and an optional separator".to_string(),
        ));
    }
    copy_nodes(nodes)?;
    let mut keep = ast::Expr::IsNotNull {
        expr: Box::new(value.clone()),
        span: value.span(),
    };
    if let Some(condition) = filter {
        keep = ast::Expr::BinaryOp {
            left: Box::new(convert_expr(*condition)?),
            op: ast::BinaryOp::And,
            right: Box::new(keep),
            span,
        };
    }
    let order_by = within_group
        .into_iter()
        .map(convert_order_by_expr)
        .collect::<Result<Vec<_>, _>>()?;
    let values = ast::Expr::Function {
        name: "ARRAY_AGG".to_string(),
        args: filtered_aggregate_args(
            "ARRAY_AGG",
            vec![ast::FunctionArg::Unnamed(value)],
            keep,
            span,
        )?,
        distinct,
        order_by,
        span,
    };
    Ok(ast::Expr::Function {
        name: "ARRAY_JOIN".to_string(),
        args: vec![
            ast::FunctionArg::Unnamed(values),
            ast::FunctionArg::Unnamed(separator),
        ],
        distinct: false,
        order_by: vec![],
        span,
    })
}

/// Convert a `sqlparser` [`sp::FunctionArg`] into a arneb [`ast::FunctionArg`].
fn convert_function_arg(arg: sp::FunctionArg) -> Result<ast::FunctionArg, ParseError> {
    match arg {
        sp::FunctionArg::Unnamed(arg_expr) => match arg_expr {
            sp::FunctionArgExpr::Expr(expr) => {
                let e = convert_expr(expr)?;
                Ok(ast::FunctionArg::Unnamed(e))
            }
            sp::FunctionArgExpr::Wildcard => Ok(ast::FunctionArg::Wildcard),
            sp::FunctionArgExpr::QualifiedWildcard(_) => Err(ParseError::UnsupportedFeature(
                "qualified wildcard in function argument".to_string(),
            )),
            sp::FunctionArgExpr::WildcardWithOptions(_) => Err(ParseError::UnsupportedFeature(
                "wildcard options in function argument".to_string(),
            )),
        },
        sp::FunctionArg::Named { .. } | sp::FunctionArg::ExprNamed { .. } => Err(
            ParseError::UnsupportedFeature("named function arguments".to_string()),
        ),
    }
}

/// Convert a `sqlparser` [`sp::TableWithJoins`] into a arneb [`ast::TableWithJoins`].
fn convert_table_with_joins(twj: sp::TableWithJoins) -> Result<ast::TableWithJoins, ParseError> {
    let relation = convert_table_factor(twj.relation)?;
    let joins = twj
        .joins
        .into_iter()
        .map(convert_join)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ast::TableWithJoins { relation, joins })
}

fn convert_table_alias_columns(alias: &sp::TableAlias) -> Result<Vec<String>, ParseError> {
    alias
        .columns
        .iter()
        .map(|column| {
            if column.data_type.is_some() {
                return Err(ParseError::UnsupportedFeature(
                    "typed column alias in FROM".to_string(),
                ));
            }
            Ok(column.name.value.clone())
        })
        .collect()
}

/// `t TABLESAMPLE BERNOULLI (p)` as
/// `(SELECT * FROM t WHERE random() * 100 < p) t`. `SYSTEM` may take any part
/// of the table that is about as large, so this one.
#[inline(never)]
fn convert_table_sample(
    mut factor: sp::TableFactor,
    sample: sp::TableSample,
) -> Result<ast::TableFactor, ParseError> {
    let percent = sample.quantity.expect("checked").value;
    let span = percent.span();
    let value = convert_expr(percent)?;
    let share = match &value {
        ast::Expr::Literal { value, .. } => match value {
            ScalarValue::Int64(v) => Some(*v as f64),
            ScalarValue::Float64(v) => Some(*v),
            ScalarValue::Decimal128 { value, scale, .. } => {
                Some(*value as f64 / 10f64.powi(i32::from(*scale)))
            }
            _ => None,
        },
        _ => None,
    };
    let Some(share) = share.filter(|share| (0.0..=100.0).contains(share)) else {
        return Err(ParseError::InvalidSyntax(format!(
            "TABLESAMPLE takes a number between 0 and 100, not {value}"
        )));
    };
    let (sp::TableFactor::Table { alias, .. } | sp::TableFactor::Derived { alias, .. }) =
        &mut factor
    else {
        unreachable!("only these have a sample");
    };
    let outer = alias.take();
    let table_name = match &factor {
        sp::TableFactor::Table { name, .. } => object_name_to_table_reference(name)?.table,
        _ => "subquery".to_string(),
    };
    let column_aliases = outer
        .as_ref()
        .map(convert_table_alias_columns)
        .transpose()?
        .unwrap_or_default();
    let random = ast::Expr::Function {
        name: "RANDOM".to_string(),
        args: vec![],
        distinct: false,
        order_by: vec![],
        span,
    };
    let binary = |left, op, right| ast::Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
        span,
    };
    let number = |value| ast::Expr::Literal {
        value: ScalarValue::Float64(value),
        span,
    };
    let kept = binary(
        binary(random, ast::BinaryOp::Multiply, number(100.0)),
        ast::BinaryOp::Lt,
        number(share),
    );
    let body = ast::SelectBody {
        distinct: false,
        projection: vec![ast::SelectItem::Wildcard],
        from: vec![ast::TableWithJoins {
            relation: convert_table_factor(factor)?,
            joins: vec![],
        }],
        selection: Some(Box::new(kept)),
        group_by: vec![],
        having: None,
    };
    Ok(ast::TableFactor::Subquery {
        query: Box::new(ast::Query {
            ctes: vec![],
            body: ast::QueryBody::Select(body),
            order_by: vec![],
            limit: None,
            offset: None,
        }),
        alias: outer.map_or(table_name, |alias| alias.name.value),
        column_aliases,
    })
}

/// Convert a `sqlparser` [`sp::TableFactor`] into a arneb [`ast::TableFactor`].
fn convert_table_factor(mut factor: sp::TableFactor) -> Result<ast::TableFactor, ParseError> {
    clauses::check_table_factor(&factor)?;
    if let sp::TableFactor::Table { sample, .. } | sp::TableFactor::Derived { sample, .. } =
        &mut factor
    {
        if let Some(sp::TableSampleKind::AfterTableAlias(sample)) = sample.take() {
            return convert_table_sample(factor, *sample);
        }
    }
    match factor {
        sp::TableFactor::Table {
            name, alias, args, ..
        } if args.is_some() || is_quoted_path(&name) => {
            let scan = convert_file_scan(&name, args)?;
            let column_aliases = alias
                .as_ref()
                .map(convert_table_alias_columns)
                .transpose()?
                .unwrap_or_default();
            Ok(ast::TableFactor::Files {
                scan,
                alias: alias.map(|a| a.name.value),
                column_aliases,
            })
        }
        sp::TableFactor::Table {
            name,
            alias,
            version,
            ..
        } => {
            let table_ref = object_name_to_table_reference(&name)?;
            let column_aliases = alias
                .as_ref()
                .map(convert_table_alias_columns)
                .transpose()?
                .unwrap_or_default();
            let alias_name = alias.map(|a| a.name.value);
            Ok(ast::TableFactor::Table {
                name: table_ref,
                version: version
                    .map(convert_table_version)
                    .transpose()?
                    .map(Box::new),
                alias: alias_name,
                column_aliases,
            })
        }
        sp::TableFactor::Derived {
            subquery, alias, ..
        } => {
            let q = convert_query(*subquery)?;
            let column_aliases = alias
                .as_ref()
                .map(convert_table_alias_columns)
                .transpose()?
                .unwrap_or_default();
            let alias_name = alias
                .map(|a| a.name.value)
                .unwrap_or_else(|| "subquery".to_string());
            Ok(ast::TableFactor::Subquery {
                query: Box::new(q),
                alias: alias_name,
                column_aliases,
            })
        }
        sp::TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let inner = convert_table_with_joins(*table_with_joins)?;
            if alias.as_ref().is_some_and(|alias| {
                alias
                    .columns
                    .iter()
                    .any(|column| column.data_type.is_some())
            }) {
                return Err(ParseError::InvalidSyntax(
                    "nested join column alias cannot include a type".to_string(),
                ));
            }
            let (alias, column_aliases) = match alias {
                Some(alias) => (
                    Some(alias.name.value),
                    alias
                        .columns
                        .into_iter()
                        .map(|column| column.name.value)
                        .collect(),
                ),
                None => (None, Vec::new()),
            };
            Ok(ast::TableFactor::NestedJoin {
                relation: Box::new(inner),
                alias,
                column_aliases,
            })
        }
        sp::TableFactor::UNNEST {
            alias,
            array_exprs,
            with_ordinality,
            ..
        } => convert_unnest(array_exprs, with_ordinality, alias),
        // `LATERAL UNNEST(...)`: UNNEST is lateral without the word.
        sp::TableFactor::Function {
            name,
            args,
            with_ordinality,
            alias,
            ..
        } if is_unnest(&name) => {
            let arrays = args
                .into_iter()
                .map(|arg| match arg {
                    sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(expr)) => Ok(expr),
                    other => Err(ParseError::InvalidSyntax(format!(
                        "UNNEST takes arrays and maps, not {other}"
                    ))),
                })
                .collect::<Result<_, _>>()?;
            convert_unnest(arrays, with_ordinality, alias)
        }
        _ => Err(ParseError::UnsupportedFeature(
            "unsupported table factor".to_string(),
        )),
    }
}

fn convert_table_version(version: sp::TableVersion) -> Result<ast::TableVersion, ParseError> {
    match version {
        sp::TableVersion::VersionAsOf(e) => Ok(ast::TableVersion::Version(convert_expr(e)?)),
        sp::TableVersion::TimestampAsOf(e) => Ok(ast::TableVersion::Timestamp(convert_expr(e)?)),
        _ => unreachable!("check_table_factor refused the others"),
    }
}

fn is_unnest(name: &sp::ObjectName) -> bool {
    matches!(
        name.0.as_slice(),
        [sp::ObjectNamePart::Identifier(ident)] if ident.value.eq_ignore_ascii_case("unnest")
    )
}

/// `UNNEST(...)` as a FROM item.
fn convert_unnest(
    arrays: Vec<sp::Expr>,
    with_ordinality: bool,
    alias: Option<sp::TableAlias>,
) -> Result<ast::TableFactor, ParseError> {
    if arrays.is_empty() {
        return Err(ParseError::InvalidSyntax(
            "UNNEST needs an array or a map".to_string(),
        ));
    }
    let column_aliases = alias
        .as_ref()
        .map(convert_table_alias_columns)
        .transpose()?
        .unwrap_or_default();
    Ok(ast::TableFactor::Unnest {
        arrays: arrays
            .into_iter()
            .map(convert_expr)
            .collect::<Result<_, _>>()?,
        with_ordinality,
        alias: alias.map(|a| a.name.value),
        column_aliases,
    })
}

/// `FROM 'path'`: a one-part name written as a single-quoted string.
pub(crate) fn is_quoted_path(name: &sp::ObjectName) -> bool {
    matches!(
        name.0.as_slice(),
        [sp::ObjectNamePart::Identifier(ident)] if ident.quote_style == Some('\'')
    )
}

/// The files a `read_*(...)` call or a quoted path reads.
fn convert_file_scan(
    name: &sp::ObjectName,
    args: Option<sp::TableFunctionArgs>,
) -> Result<ast::FileScan, ParseError> {
    let Some(args) = args else {
        let [sp::ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
            unreachable!("is_quoted_path checked a one-part name");
        };
        return Ok(ast::FileScan {
            path: ident.value.clone(),
            format: None,
            options: Vec::new(),
        });
    };
    let function = name.to_string();
    let format = match name.0.as_slice() {
        [sp::ObjectNamePart::Identifier(ident)] => ast::FileScanFormat::from_function(&ident.value),
        _ => None,
    }
    .ok_or_else(|| {
        ParseError::UnsupportedFeature(format!(
            "table function {function}: the supported table functions are read_parquet, \
             read_csv, read_json and read_delta"
        ))
    })?;
    if args.settings.is_some() {
        return Err(ParseError::InvalidSyntax(format!(
            "{function} does not take SETTINGS"
        )));
    }
    let mut path = None;
    let mut options = Vec::new();
    for arg in args.args {
        match arg {
            sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(expr)) if path.is_none() => {
                path = Some(string_literal(&function, "the path", expr)?);
            }
            sp::FunctionArg::Unnamed(_) => {
                return Err(ParseError::InvalidSyntax(format!(
                    "{function} takes one path; give options by name (header => true)"
                )));
            }
            sp::FunctionArg::Named {
                name,
                arg: sp::FunctionArgExpr::Expr(expr),
                ..
            } => {
                let option = name.value.to_ascii_lowercase();
                let value = option_literal(&function, &option, expr)?;
                if options.iter().any(|(o, _)| *o == option) {
                    return Err(ParseError::InvalidSyntax(format!(
                        "{function}: option {option} is given twice"
                    )));
                }
                options.push((option, value));
            }
            other => {
                return Err(ParseError::InvalidSyntax(format!(
                    "{function}: unsupported argument {other}"
                )));
            }
        }
    }
    let path = path.ok_or_else(|| {
        ParseError::InvalidSyntax(format!(
            "{function} needs a path: {function}('{}')",
            match format {
                ast::FileScanFormat::Delta => "data/table",
                _ => "data/*.parquet",
            }
        ))
    })?;
    Ok(ast::FileScan {
        path,
        format: Some(format),
        options,
    })
}

fn string_literal(function: &str, what: &str, expr: sp::Expr) -> Result<String, ParseError> {
    match expr {
        sp::Expr::Value(v) => match v.value {
            sp::Value::SingleQuotedString(s) => Ok(s),
            other => Err(ParseError::InvalidSyntax(format!(
                "{function}: {what} must be a string literal, got {other}"
            ))),
        },
        other => Err(ParseError::InvalidSyntax(format!(
            "{function}: {what} must be a string literal, got {other}"
        ))),
    }
}

fn option_literal(function: &str, option: &str, expr: sp::Expr) -> Result<String, ParseError> {
    let invalid = |got: String| {
        ParseError::InvalidSyntax(format!(
            "{function}: option {option} must be a string, number or boolean literal, got {got}"
        ))
    };
    match expr {
        sp::Expr::Value(v) => match v.value {
            sp::Value::SingleQuotedString(s) => Ok(s),
            sp::Value::Number(n, _) => Ok(n),
            sp::Value::Boolean(b) => Ok(b.to_string()),
            other => Err(invalid(other.to_string())),
        },
        other => Err(invalid(other.to_string())),
    }
}

/// Convert a `sqlparser` [`sp::Join`] into a arneb [`ast::Join`].
fn convert_join(join: sp::Join) -> Result<ast::Join, ParseError> {
    let relation = convert_table_factor(join.relation)?;
    let (join_type, condition) = convert_join_operator(join.join_operator)?;
    Ok(ast::Join {
        relation,
        join_type,
        condition,
    })
}

/// Convert a `sqlparser` [`sp::JoinOperator`] into join type and condition.
fn convert_join_operator(
    op: sp::JoinOperator,
) -> Result<(ast::JoinType, ast::JoinCondition), ParseError> {
    match op {
        sp::JoinOperator::Join(constraint) | sp::JoinOperator::Inner(constraint) => {
            let cond = convert_join_constraint(constraint)?;
            Ok((ast::JoinType::Inner, cond))
        }
        sp::JoinOperator::Left(constraint) | sp::JoinOperator::LeftOuter(constraint) => {
            let cond = convert_join_constraint(constraint)?;
            Ok((ast::JoinType::Left, cond))
        }
        sp::JoinOperator::Right(constraint) | sp::JoinOperator::RightOuter(constraint) => {
            let cond = convert_join_constraint(constraint)?;
            Ok((ast::JoinType::Right, cond))
        }
        sp::JoinOperator::FullOuter(constraint) => {
            let cond = convert_join_constraint(constraint)?;
            Ok((ast::JoinType::Full, cond))
        }
        sp::JoinOperator::CrossJoin(sp::JoinConstraint::None) => {
            Ok((ast::JoinType::Cross, ast::JoinCondition::None))
        }
        _ => Err(ParseError::UnsupportedFeature(
            "unsupported join type".to_string(),
        )),
    }
}

/// Convert a `sqlparser` [`sp::JoinConstraint`] into a arneb [`ast::JoinCondition`].
fn convert_join_constraint(
    constraint: sp::JoinConstraint,
) -> Result<ast::JoinCondition, ParseError> {
    match constraint {
        sp::JoinConstraint::On(expr) => {
            let e = convert_expr(expr)?;
            Ok(ast::JoinCondition::On(e))
        }
        sp::JoinConstraint::Using(idents) => {
            // Quotes are stripped like everywhere else (`USING ("a")` = `USING (a)`).
            let cols = idents
                .into_iter()
                .map(|name| match name.0.last().and_then(|p| p.as_ident()) {
                    Some(ident) => ident.value.clone(),
                    None => name.to_string(),
                })
                .collect();
            Ok(ast::JoinCondition::Using(cols))
        }
        sp::JoinConstraint::UsingAlias(..) => Err(ParseError::UnsupportedFeature(
            "JOIN ... USING (...) AS alias".to_string(),
        )),
        sp::JoinConstraint::Natural => {
            Err(ParseError::UnsupportedFeature("NATURAL JOIN".to_string()))
        }
        sp::JoinConstraint::None => Ok(ast::JoinCondition::None),
    }
}

/// Convert the ORDER BY clause of a `sqlparser` [`sp::Query`].
fn convert_order_by_clause(order_by: sp::OrderBy) -> Result<Vec<ast::OrderByExpr>, ParseError> {
    match order_by.kind {
        sp::OrderByKind::All(_) => Err(ParseError::UnsupportedFeature("ORDER BY ALL".to_string())),
        sp::OrderByKind::Expressions(exprs) => {
            exprs.into_iter().map(convert_order_by_expr).collect()
        }
    }
}

/// Convert a `sqlparser` [`sp::OrderByExpr`] into a arneb [`ast::OrderByExpr`].
fn convert_order_by_expr(ob: sp::OrderByExpr) -> Result<ast::OrderByExpr, ParseError> {
    clauses::check_order_by(&ob)?;
    let expr = convert_expr(ob.expr)?;
    let asc = match ob.options.sort {
        Some(sp::OrderBySort::Asc) => Some(true),
        Some(sp::OrderBySort::Desc) => Some(false),
        Some(sp::OrderBySort::Using(op)) => {
            return Err(ParseError::UnsupportedFeature(format!(
                "ORDER BY ... USING {op}"
            )))
        }
        None => None,
    };
    let nulls_first = ob.options.nulls_first;
    Ok(ast::OrderByExpr {
        expr,
        asc,
        nulls_first,
    })
}

/// Parse a placeholder string like `"$1"` into its 1-based index.
fn parse_param_index(s: &str) -> Option<usize> {
    s.strip_prefix('$')
        .and_then(|rest| rest.parse::<usize>().ok())
}

/// Convert a `sqlparser` [`sp::Value`] into a arneb [`ScalarValue`].
pub(crate) fn convert_value(value: sp::Value) -> Result<ScalarValue, ParseError> {
    match value {
        sp::Value::Number(s, _) => {
            if s.contains(['e', 'E']) {
                // Exponent literals (`1e3`, `1.5E-2`) are DOUBLE in Trino.
                let f: f64 = s.parse().map_err(|_| {
                    ParseError::InvalidSyntax(format!("invalid float literal: {s}"))
                })?;
                Ok(ScalarValue::Float64(f))
            } else if let Some((int_part, frac_part)) = s.split_once('.') {
                decimal_literal(&s, int_part, frac_part)
            } else {
                let i: i64 = s.parse().map_err(|_| {
                    ParseError::InvalidSyntax(format!("invalid integer literal: {s}"))
                })?;
                Ok(ScalarValue::Int64(i))
            }
        }
        sp::Value::SingleQuotedString(s) => Ok(ScalarValue::Utf8(s)),
        sp::Value::DoubleQuotedString(s) | sp::Value::UnicodeStringLiteral(s) => {
            Ok(ScalarValue::Utf8(s))
        }
        sp::Value::HexStringLiteral(s) => binary_literal(&s),
        sp::Value::Boolean(b) => Ok(ScalarValue::Boolean(b)),
        sp::Value::Null => Ok(ScalarValue::Null),
        other => Err(ParseError::UnsupportedFeature(format!(
            "literal value: {other}"
        ))),
    }
}

/// The operand of a cast to PostgreSQL's `BYTEA`, whose text is not the bytes
/// themselves: `'\x6162'::bytea` is `ab`. `CAST(x AS VARBINARY)` takes the
/// UTF-8 bytes of its text, so only a constant, read here, can use this cast.
fn bytea_operand(operand: ast::Expr) -> Result<ast::Expr, ParseError> {
    match operand {
        ast::Expr::Literal {
            value: ScalarValue::Utf8(text),
            span,
        } => match arneb_common::pg_bytea::parse(&text) {
            Some(bytes) => Ok(ast::Expr::Literal {
                value: ScalarValue::Binary(bytes),
                span,
            }),
            None => Err(ParseError::InvalidSyntax(format!(
                "invalid input syntax for type bytea: '{text}'"
            ))),
        },
        ast::Expr::Literal {
            value: ScalarValue::Binary(_) | ScalarValue::Null,
            ..
        }
        | ast::Expr::Cast {
            data_type: DataType::Binary,
            ..
        }
        | ast::Expr::Parameter { .. } => Ok(operand),
        _ => Err(ParseError::UnsupportedFeature(
            "a cast to BYTEA of anything but a string or a parameter; use VARBINARY, which takes \
             the text's UTF-8 bytes"
                .to_string(),
        )),
    }
}

fn is_bytea_array(dt: &sp::DataType) -> bool {
    matches!(
        dt,
        sp::DataType::Array(
            sp::ArrayElemTypeDef::SquareBracket(element, None)
            | sp::ArrayElemTypeDef::Qualified(element, None)
            | sp::ArrayElemTypeDef::AngleBracket(element),
        ) if matches!(**element, sp::DataType::Bytea)
    )
}

/// [`bytea_operand`] for a cast to `BYTEA[]`: an array's text
/// (`'{"\\x6162",NULL}'`) or an `ARRAY[...]` of operands of a cast to `BYTEA`.
fn bytea_array_operand(operand: ast::Expr) -> Result<ast::Expr, ParseError> {
    let (elements, span) =
        match operand {
            ast::Expr::Literal {
                value: ScalarValue::Utf8(text),
                span,
            } => {
                let elements = arneb_common::array_text::parse_array_text(&text)
                    .map_err(ParseError::InvalidSyntax)?;
                if elements.is_empty() {
                    // `ARRAY[]` has no type of its own; the cast reads `{}`.
                    return Ok(ast::Expr::Literal {
                        value: ScalarValue::Utf8(text),
                        span,
                    });
                }
                let elements = elements
                    .into_iter()
                    .map(|element| ast::Expr::Literal {
                        value: element.map_or(ScalarValue::Null, ScalarValue::Utf8),
                        span,
                    })
                    .collect();
                (elements, span)
            }
            ast::Expr::Array { elements, span } => (elements, span),
            ast::Expr::Literal {
                value: ScalarValue::Null,
                ..
            }
            | ast::Expr::Parameter { .. } => return Ok(operand),
            ast::Expr::Cast {
                data_type: DataType::List(ref element),
                ..
            } if **element == DataType::Binary => return Ok(operand),
            _ => return Err(ParseError::UnsupportedFeature(
                "a cast to BYTEA[] of anything but a string, an ARRAY[...] or a parameter; use \
                 VARBINARY[], which takes the text's UTF-8 bytes"
                    .to_string(),
            )),
        };
    Ok(ast::Expr::Array {
        elements: elements
            .into_iter()
            .map(bytea_operand)
            .collect::<Result<_, _>>()?,
        span,
    })
}

/// The bytes of a `VARBINARY` literal, `X'65683F'`. As in Trino, the digits
/// may have white space between them.
fn binary_literal(digits: &str) -> Result<ScalarValue, ParseError> {
    let invalid = |why: &str| ParseError::InvalidSyntax(format!("X'{digits}': {why}"));
    let nibbles: Vec<u8> = digits
        .chars()
        .filter(|c| !c.is_whitespace())
        .map(|c| c.to_digit(16).map(|digit| digit as u8))
        .collect::<Option<_>>()
        .ok_or_else(|| invalid("a binary literal can only contain hexadecimal digits"))?;
    if !nibbles.len().is_multiple_of(2) {
        return Err(invalid(
            "a binary literal must contain an even number of digits",
        ));
    }
    let bytes = nibbles.chunks(2).map(|pair| (pair[0] << 4) | pair[1]);
    Ok(ScalarValue::Binary(bytes.collect()))
}

/// Types a literal like `100.00` as Trino does: DECIMAL(p,s) where `s` is
/// the number of fraction digits and `p` the digits left after stripping
/// leading integral zeros (`0.05` is DECIMAL(2,2), `100.00` is DECIMAL(5,2)).
/// Literals wider than 38 digits fall back to DOUBLE.
fn decimal_literal(s: &str, int_part: &str, frac_part: &str) -> Result<ScalarValue, ParseError> {
    let invalid = || ParseError::InvalidSyntax(format!("invalid decimal literal: {s}"));
    let int_part = int_part.trim_start_matches('0');
    let digits = format!("{int_part}{frac_part}");
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let precision = digits.len().max(1);
    if precision > 38 {
        let f: f64 = s.parse().map_err(|_| invalid())?;
        return Ok(ScalarValue::Float64(f));
    }
    let value: i128 = if digits.is_empty() {
        0
    } else {
        digits.parse().map_err(|_| invalid())?
    };
    Ok(ScalarValue::Decimal128 {
        value,
        precision: precision as u8,
        scale: frac_part.len() as i8,
    })
}

/// Whether `dt` is PostgreSQL type `name` (`REGCLASS`, `OID`, ...), which
/// sqlparser reports either as its own variant or as a custom type.
fn is_custom_type(dt: &sp::DataType, name: &str) -> bool {
    match dt {
        sp::DataType::Regclass => name == "regclass",
        sp::DataType::Custom(object, modifiers) => {
            modifiers.is_empty()
                && object.0.len() <= 2
                && object
                    .0
                    .last()
                    .and_then(|p| p.as_ident())
                    .is_some_and(|i| i.value.eq_ignore_ascii_case(name))
                && object
                    .0
                    .first()
                    .and_then(|p| p.as_ident())
                    .is_some_and(|i| {
                        object.0.len() == 1 || i.value.eq_ignore_ascii_case("pg_catalog")
                    })
        }
        _ => false,
    }
}

/// `left IN (elements)` (or `NOT IN`) for `left = ANY (ARRAY[elements])`;
/// any other array operand stays an [`ast::Expr::AnyAll`].
fn array_in_list(
    left: sp::Expr,
    right: sp::Expr,
    negated: bool,
    span: Span,
) -> Result<ast::Expr, ParseError> {
    let sp::Expr::Array(array) = right else {
        return Ok(ast::Expr::AnyAll {
            expr: Box::new(convert_expr(left)?),
            op: if negated {
                ast::AnyAllOp::NotEqAll
            } else {
                ast::AnyAllOp::EqAny
            },
            array: Box::new(convert_expr(right)?),
            span,
        });
    };
    let list = array
        .elem
        .into_iter()
        .map(convert_expr)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ast::Expr::InList {
        expr: Box::new(convert_expr(left)?),
        list,
        negated,
        span,
    })
}

/// The `n` of `VARCHAR(n)`, or of the elements of `VARCHAR(n)[]`, which
/// [`convert_data_type`] leaves out: only a cast applies it. No string is
/// longer than a length that does not fit in `u32`.
fn varchar_length(dt: &sp::DataType) -> Option<u32> {
    match dt {
        sp::DataType::Varchar(Some(sp::CharacterLength::IntegerLength { length, .. }))
        | sp::DataType::CharacterVarying(Some(sp::CharacterLength::IntegerLength {
            length, ..
        })) => u32::try_from(*length).ok(),
        sp::DataType::Array(
            sp::ArrayElemTypeDef::SquareBracket(element, None)
            | sp::ArrayElemTypeDef::Qualified(element, None)
            | sp::ArrayElemTypeDef::AngleBracket(element),
        ) => varchar_length(element),
        _ => None,
    }
}

/// Convert a `sqlparser` [`sp::DataType`] into a arneb [`DataType`].
pub(crate) fn convert_data_type(dt: sp::DataType) -> Result<DataType, ParseError> {
    if is_custom_type(&dt, "oid") {
        return Ok(DataType::Int64);
    }
    match dt {
        sp::DataType::Boolean => Ok(DataType::Boolean),
        sp::DataType::TinyInt(_) => Ok(DataType::Int8),
        sp::DataType::SmallInt(_) => Ok(DataType::Int16),
        sp::DataType::Int(_) | sp::DataType::Integer(_) => Ok(DataType::Int32),
        sp::DataType::BigInt(_) => Ok(DataType::Int64),
        sp::DataType::Float(_) | sp::DataType::Real => Ok(DataType::Float32),
        sp::DataType::Double(_) | sp::DataType::DoublePrecision => Ok(DataType::Float64),
        sp::DataType::Varchar(_) | sp::DataType::Text | sp::DataType::String(_) => {
            Ok(DataType::Utf8)
        }
        sp::DataType::CharacterVarying(_) => Ok(DataType::Utf8),
        sp::DataType::Char(length) | sp::DataType::Character(length) => match length {
            None => Ok(DataType::Char(1)),
            Some(sp::CharacterLength::IntegerLength { length, .. })
                if (1..=u64::from(CHAR_MAX_LENGTH)).contains(&length) =>
            {
                Ok(DataType::Char(length as u32))
            }
            Some(other) => Err(ParseError::UnsupportedFeature(format!(
                "CHAR length: {other}"
            ))),
        },
        sp::DataType::Decimal(info) | sp::DataType::Dec(info) | sp::DataType::Numeric(info) => {
            match info {
                sp::ExactNumberInfo::PrecisionAndScale(p, s) => Ok(DataType::Decimal128 {
                    precision: p as u8,
                    scale: s as i8,
                }),
                sp::ExactNumberInfo::Precision(p) => Ok(DataType::Decimal128 {
                    precision: p as u8,
                    scale: 0,
                }),
                sp::ExactNumberInfo::None => Ok(DataType::Decimal128 {
                    precision: 38,
                    scale: 0,
                }),
            }
        }
        sp::DataType::Array(
            sp::ArrayElemTypeDef::SquareBracket(element, None)
            | sp::ArrayElemTypeDef::Qualified(element, None)
            | sp::ArrayElemTypeDef::AngleBracket(element),
        ) => {
            let element = convert_data_type(*element)?;
            if matches!(element, DataType::List(_)) {
                return Err(ParseError::UnsupportedFeature(
                    "multidimensional array types".to_string(),
                ));
            }
            Ok(DataType::List(Box::new(element)))
        }
        sp::DataType::Date => Ok(DataType::Date32),
        sp::DataType::Timestamp(_, tz_info) => {
            let timezone = match tz_info {
                sp::TimezoneInfo::WithTimeZone => Some("UTC".to_string()),
                _ => None,
            };
            Ok(DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone,
            })
        }
        sp::DataType::Binary(_) | sp::DataType::Varbinary(_) | sp::DataType::Blob(_) => {
            Ok(DataType::Binary)
        }
        other => Err(ParseError::UnsupportedFeature(format!(
            "data type: {other}"
        ))),
    }
}

/// [`convert_data_type`] for a column that is read as that type: what the
/// conversion would drop is an error.
pub(crate) fn convert_column_type(dt: sp::DataType) -> Result<DataType, ParseError> {
    match &dt {
        sp::DataType::Varchar(Some(_))
        | sp::DataType::CharacterVarying(Some(_))
        | sp::DataType::String(Some(_)) => {
            return Err(ParseError::UnsupportedFeature(format!(
                "{dt} as the type of a column; use VARCHAR"
            )));
        }
        sp::DataType::Decimal(info) | sp::DataType::Dec(info) | sp::DataType::Numeric(info) => {
            let (precision, scale) = match *info {
                sp::ExactNumberInfo::PrecisionAndScale(p, s) => (p, s),
                sp::ExactNumberInfo::Precision(p) => (p, 0),
                sp::ExactNumberInfo::None => (38, 0),
            };
            if !(1..=38).contains(&precision) || !(0..=precision as i64).contains(&scale) {
                return Err(ParseError::InvalidSyntax(format!(
                    "{dt}: the precision must be from 1 to 38, and the scale from 0 to the precision"
                )));
            }
        }
        _ => {}
    }
    convert_data_type(dt)
}

/// Convert a `sqlparser` [`sp::BinaryOperator`] into a arneb [`ast::BinaryOp`].
fn convert_binary_op(op: sp::BinaryOperator) -> Result<ast::BinaryOp, ParseError> {
    match op {
        sp::BinaryOperator::Plus => Ok(ast::BinaryOp::Plus),
        sp::BinaryOperator::Minus => Ok(ast::BinaryOp::Minus),
        sp::BinaryOperator::Multiply => Ok(ast::BinaryOp::Multiply),
        sp::BinaryOperator::Divide => Ok(ast::BinaryOp::Divide),
        sp::BinaryOperator::Modulo => Ok(ast::BinaryOp::Modulo),
        sp::BinaryOperator::Eq => Ok(ast::BinaryOp::Eq),
        sp::BinaryOperator::NotEq => Ok(ast::BinaryOp::NotEq),
        sp::BinaryOperator::Lt => Ok(ast::BinaryOp::Lt),
        sp::BinaryOperator::LtEq => Ok(ast::BinaryOp::LtEq),
        sp::BinaryOperator::Gt => Ok(ast::BinaryOp::Gt),
        sp::BinaryOperator::GtEq => Ok(ast::BinaryOp::GtEq),
        sp::BinaryOperator::And => Ok(ast::BinaryOp::And),
        sp::BinaryOperator::Or => Ok(ast::BinaryOp::Or),
        other => Err(ParseError::UnsupportedFeature(format!(
            "binary operator: {other}"
        ))),
    }
}

/// Convert a `sqlparser` [`sp::UnaryOperator`] into a arneb [`ast::UnaryOp`].
fn convert_unary_op(op: sp::UnaryOperator) -> Result<ast::UnaryOp, ParseError> {
    match op {
        sp::UnaryOperator::Not => Ok(ast::UnaryOp::Not),
        sp::UnaryOperator::Minus => Ok(ast::UnaryOp::Minus),
        sp::UnaryOperator::Plus => Ok(ast::UnaryOp::Plus),
        other => Err(ParseError::UnsupportedFeature(format!(
            "unary operator: {other}"
        ))),
    }
}

/// Convert a `sqlparser` [`sp::ObjectName`] into an Arneb [`TableReference`].
pub(super) fn object_name_to_table_reference(
    name: &sp::ObjectName,
) -> Result<TableReference, ParseError> {
    // Use Ident.value to get unquoted identifier names (not .to_string() which preserves quotes)
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|p| match p.as_ident() {
            Some(ident) => ident.value.clone(),
            None => p.to_string(),
        })
        .collect();
    match parts.len() {
        1 => Ok(TableReference {
            catalog: None,
            schema: None,
            table: parts.into_iter().next().unwrap(),
        }),
        2 => {
            let mut it = parts.into_iter();
            let schema = it.next().unwrap();
            let table = it.next().unwrap();
            Ok(TableReference {
                catalog: None,
                schema: Some(schema),
                table,
            })
        }
        3 => {
            let mut it = parts.into_iter();
            let catalog = it.next().unwrap();
            let schema = it.next().unwrap();
            let table = it.next().unwrap();
            Ok(TableReference {
                catalog: Some(catalog),
                schema: Some(schema),
                table,
            })
        }
        n => Err(ParseError::UnsupportedFeature(format!(
            "object name with {n} parts"
        ))),
    }
}

/// `SELECT columns FROM table` for `COPY table [(columns)] TO ...`.
fn copy_table_query(
    table: &sp::ObjectName,
    columns: &[sp::Ident],
) -> Result<sp::Query, ParseError> {
    let columns = if columns.is_empty() {
        "*".to_string()
    } else {
        columns
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    };
    let sql = format!("SELECT {columns} FROM {table}");
    sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {})
        .try_with_sql(&sql)
        .and_then(|mut parser| parser.parse_query())
        .map(|query| *query)
        .map_err(|e| ParseError::InvalidSyntax(e.to_string()))
}

/// Return a human-readable name for a `sqlparser` statement variant.
fn statement_name(stmt: &sp::Statement) -> &'static str {
    match stmt {
        sp::Statement::Query(_) => "SELECT",
        sp::Statement::Insert(_) => "INSERT",
        sp::Statement::Update { .. } => "UPDATE",
        sp::Statement::Delete(_) => "DELETE",
        sp::Statement::CreateTable(_) => "CREATE TABLE",
        sp::Statement::CreateView { .. } => "CREATE VIEW",
        sp::Statement::CreateIndex(_) => "CREATE INDEX",
        sp::Statement::AlterTable { .. } => "ALTER TABLE",
        sp::Statement::Drop { .. } => "DROP",
        _ => "unsupported statement",
    }
}
