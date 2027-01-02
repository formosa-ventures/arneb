#![warn(missing_docs)]
#![warn(unreachable_pub)]
#![deny(unsafe_code)]

//! SQL parser for arneb.
//!
//! Parses SQL strings into a arneb-specific AST using `sqlparser-rs`
//! as the underlying parser. Only the SQL subset required for the MVP is
//! supported; unsupported constructs produce [`arneb_common::error::ParseError`].
//!
//! # Source spans
//!
//! Every [`ast::Expr`], [`ast::Statement`], and [`ast::ColumnRef`] carries
//! a [`Span`] pointing at the source range of the node in the input SQL.
//! Spans are propagated from `sqlparser-rs`'s `Spanned::span()` in the
//! conversion layer and flow through to the planner's `PlanExpr` and to
//! error diagnostics. Nodes synthesized outside the parser (tests, rewrite
//! passes) should use [`Span::empty()`].

pub mod ast;
mod bare_values;
mod clauses;
mod convert;
mod nesting;
mod recursion;
mod table_version;

use sqlparser::dialect::GenericDialect;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

use arneb_common::error::ParseError;
use arneb_common::stack::with_parser_stack;
use arneb_common::types::{DataType, TableReference};

pub use ast::*;
/// Re-export of sqlparser's [`Span`] and [`Location`] so downstream
/// crates (planner, common, protocol) can reference source positions
/// without a direct dependency on `sqlparser-rs`.
pub use sqlparser::tokenizer::{Location, Span};

/// Parse a SQL string into an Arneb [`Statement`].
///
/// Uses `sqlparser-rs` with the [`GenericDialect`] for lexing and parsing,
/// then converts to arneb's AST representation.
///
/// # Errors
///
/// Returns [`ParseError::InvalidSyntax`] for syntax errors and
/// [`ParseError::UnsupportedFeature`] for valid SQL that arneb
/// does not yet support, and for a statement that nests too deeply.
pub fn parse(sql: &str) -> Result<Statement, ParseError> {
    with_tokens(sql, |tokens: Vec<TokenWithSpan>| {
        let statement = parse_tokens(tokens)?;

        nesting::start_statement();
        convert::convert_statement(statement)
    })
}

/// Parse a list of columns with their types, `code VARCHAR, "unit price"
/// DECIMAL(10,2)`, as `read_csv` takes it in its `types` option.
///
/// # Errors
///
/// Returns [`ParseError::InvalidSyntax`] for text that is no such list, a
/// column given twice (names match ignoring case) or a precision or scale out
/// of range, and [`ParseError::UnsupportedFeature`] for a type Arneb does not
/// have or a `VARCHAR` with a length, which would not be applied.
pub fn parse_column_types(text: &str) -> Result<Vec<(String, DataType)>, ParseError> {
    with_tokens(text, |tokens: Vec<TokenWithSpan>| {
        let mut parser = Parser::new(&GenericDialect {})
            .with_recursion_limit(nesting::PARSER_RECURSION)
            .with_tokens_with_locations(tokens);
        let mut columns: Vec<(String, DataType)> = Vec::new();
        loop {
            let name = parser.parse_identifier().map_err(syntax_error)?.value;
            let data_type = parser.parse_data_type().map_err(syntax_error)?;
            if columns
                .iter()
                .any(|(other, _)| other.to_lowercase() == name.to_lowercase())
            {
                return Err(ParseError::InvalidSyntax(format!(
                    "column {name} is given twice"
                )));
            }
            columns.push((name, convert::convert_column_type(data_type)?));
            if !parser.consume_token(&Token::Comma) {
                break;
            }
        }
        parser.expect_token(&Token::EOF).map_err(syntax_error)?;
        Ok(columns)
    })
}

fn with_tokens<T>(
    sql: &str,
    consume: impl FnOnce(Vec<TokenWithSpan>) -> Result<T, ParseError>,
) -> Result<T, ParseError> {
    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e: sqlparser::tokenizer::TokenizerError| syntax_error(e.into()))?;

    let depth = nesting::check_tokens(&tokens)?;

    with_parser_stack(depth, || consume(tokens))
}

fn syntax_error(e: ParserError) -> ParseError {
    match e {
        ParserError::RecursionLimitExceeded => nesting::brackets_too_deep(),
        e => ParseError::InvalidSyntax(e.to_string()),
    }
}

fn parse_tokens(tokens: Vec<TokenWithSpan>) -> Result<sqlparser::ast::Statement, ParseError> {
    let (tokens, versions) = table_version::take(tokens).map_err(syntax_error)?;
    let parse = |tokens| {
        Parser::new(&GenericDialect {})
            .with_recursion_limit(nesting::PARSER_RECURSION)
            .with_tokens_with_locations(tokens)
            .parse_statements()
    };
    // Only text that does not parse as it is: `values` can also be a name.
    let bare = bare_values::may_have(&tokens).then(|| tokens.clone());
    let statements = parse(tokens)
        .or_else(|error| match bare.and_then(bare_values::with_parentheses) {
            Some(tokens) => parse(tokens),
            None => Err(error),
        })
        .map_err(syntax_error)?;

    if statements.is_empty() {
        return Err(ParseError::InvalidSyntax("empty SQL statement".to_string()));
    }

    if statements.len() > 1 {
        return Err(ParseError::UnsupportedFeature(
            "multiple statements".to_string(),
        ));
    }

    let mut statement = statements.into_iter().next().unwrap();
    table_version::attach(&mut statement, versions)?;
    Ok(statement)
}

/// Collect table references in traversal order, excluding visible CTE names.
/// Routing uses the parsed statement before conversion to Arneb's SQL subset.
///
/// # Errors
///
/// Returns a parse error for invalid syntax, excessive nesting or multiple statements.
pub fn referenced_tables(sql: &str) -> Result<Vec<TableReference>, ParseError> {
    Ok(statement_references(sql)?.tables)
}

/// Routing information collected before conversion to Arneb's SQL subset.
#[derive(Debug)]
pub struct StatementReferences {
    /// Table references in traversal order, excluding visible CTE names.
    pub tables: Vec<TableReference>,
    /// Whether the first token after whitespace and comments is SELECT.
    pub starts_with_select: bool,
}

/// Collect table references and identify leading SELECTs in the same pass.
///
/// # Errors
///
/// Returns a parse error for invalid syntax, excessive nesting or multiple statements.
pub fn statement_references(sql: &str) -> Result<StatementReferences, ParseError> {
    use sqlparser::ast::{ObjectName, Query, VisitMut, VisitorMut};
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::Token;
    use std::ops::ControlFlow;

    #[derive(Default)]
    struct TableCollector {
        tables: Vec<TableReference>,
        visible_ctes: Vec<String>,
        scope_starts: Vec<usize>,
    }

    impl VisitorMut for TableCollector {
        type Break = ();

        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
            self.scope_starts.push(self.visible_ctes.len());

            // Take WITH so the visitor won't walk it twice. Each CTE is
            // visible to later definitions and, under RECURSIVE, to itself.
            if let Some(with) = query.with.take() {
                for mut cte in with.cte_tables {
                    let name = cte.alias.name.value;

                    if with.recursive {
                        self.visible_ctes.push(name);
                        cte.query.visit(self)?;
                    } else {
                        cte.query.visit(self)?;
                        self.visible_ctes.push(name);
                    }
                }
            }

            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.visible_ctes.truncate(self.scope_starts.pop().unwrap());

            ControlFlow::Continue(())
        }

        fn pre_visit_relation(&mut self, name: &mut ObjectName) -> ControlFlow<()> {
            let Ok(table) = convert::object_name_to_table_reference(name) else {
                return ControlFlow::Continue(());
            };

            if table.schema.is_some() || !self.visible_ctes.contains(&table.table) {
                self.tables.push(table);
            }

            ControlFlow::Continue(())
        }
    }

    with_tokens(sql, |mut tokens: Vec<TokenWithSpan>| {
        let starts_with_select = matches!(
            tokens.iter().find(|t: &&TokenWithSpan| !matches!(t.token, Token::Whitespace(_))),
            Some(TokenWithSpan { token: Token::Word(word), .. }) if word.keyword == Keyword::SELECT
        );

        // PostgreSQL drivers use ~~ with ESCAPE. The generic dialect only
        // accepts ESCAPE after LIKE. Normalize the operator for routing only.
        for token in &mut tokens {
            if token.token == Token::DoubleTilde {
                token.token = Token::make_keyword("LIKE");
            }
        }

        let mut statement = parse_tokens(tokens)?;
        let mut collector = TableCollector::default();

        let _ = statement.visit(&mut collector);

        Ok(StatementReferences {
            tables: collector.tables,
            starts_with_select,
        })
    })
}

/// A `$N` parameter placeholder in a SQL string, as the tokenizer sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DollarPlaceholder {
    /// Byte range of the placeholder (`$` included) in the input SQL.
    pub range: std::ops::Range<usize>,
    /// The parameter number `N`, 1-based.
    pub number: usize,
}

/// Finds the `$N` placeholders in `sql` with the same tokenizer [`parse`]
/// uses, so a `$1` inside a string literal, a quoted identifier, a comment
/// or a dollar-quoted string is not a placeholder.
///
/// # Errors
///
/// Returns [`ParseError::InvalidSyntax`] when `sql` does not tokenize, for
/// example an unterminated string literal.
pub fn dollar_placeholders(sql: &str) -> Result<Vec<DollarPlaceholder>, ParseError> {
    placeholders(sql, false)
}

/// Convert positional question marks to numbered parameters using the SQL
/// tokenizer. Quoted strings, quoted names and comments keep their contents.
/// Returned byte ranges refer to the rewritten SQL.
pub fn number_question_marks(sql: &str) -> Result<(String, Vec<DollarPlaceholder>), ParseError> {
    let mut positions = placeholders(sql, true)?;

    if positions
        .iter()
        .all(|p: &DollarPlaceholder| &sql[p.range.clone()] != "?")
    {
        return Ok((sql.to_owned(), positions));
    }

    let mut out = String::with_capacity(sql.len());
    let mut offset = 0;

    for p in &mut positions {
        if &sql[p.range.clone()] != "?" {
            return Err(ParseError::InvalidSyntax(
                "cannot mix ? and $N parameters".into(),
            ));
        }

        out.push_str(&sql[offset..p.range.start]);
        let start = out.len();
        out.push('$');
        out.push_str(&p.number.to_string());
        offset = p.range.end;
        p.range = start..out.len();
    }

    out.push_str(&sql[offset..]);

    Ok((out, positions))
}

/// Return only words and qualification dots for routing virtual catalog reads.
/// Exclude literals and comments, including values supplied by a prepared client.
pub fn qualified_names(sql: &str) -> Result<String, ParseError> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let tokens = Tokenizer::new(&GenericDialect {}, sql).tokenize().map_err(
        |e: sqlparser::tokenizer::TokenizerError| ParseError::InvalidSyntax(e.to_string()),
    )?;

    let mut names = String::new();

    for token in tokens {
        match token {
            Token::Word(word) => {
                if !names.ends_with('.') {
                    names.push(' ');
                }

                names.push_str(&word.value);
            }
            Token::Period => names.push('.'),
            Token::Whitespace(_) => {}
            _ => names.push(' '),
        }
    }

    Ok(names)
}

fn placeholders(sql: &str, questions: bool) -> Result<Vec<DollarPlaceholder>, ParseError> {
    use sqlparser::tokenizer::{Token, Tokenizer};

    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| ParseError::InvalidSyntax(e.to_string()))?;
    let line_starts: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(i, _)| i + 1))
        .collect();
    let mut placeholders = Vec::new();
    for token in tokens {
        let Token::Placeholder(text) = &token.token else {
            continue;
        };

        let number = if questions && text == "?" {
            placeholders.len() + 1
        } else if let Some(number) = text
            .strip_prefix('$')
            .filter(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|digits| digits.parse::<usize>().ok())
        {
            number
        } else {
            continue;
        };
        let start = byte_offset(sql, &line_starts, token.span.start).ok_or_else(|| {
            ParseError::InvalidSyntax(format!("cannot locate placeholder {text}"))
        })?;
        let range = start..start + text.len();
        if sql.get(range.clone()) != Some(text.as_str()) {
            return Err(ParseError::InvalidSyntax(format!(
                "cannot locate placeholder {text}"
            )));
        }
        placeholders.push(DollarPlaceholder { range, number });
    }
    Ok(placeholders)
}

/// Byte offset of a tokenizer [`Location`] (1-based line, 1-based column
/// counted in chars).
fn byte_offset(sql: &str, line_starts: &[usize], at: Location) -> Option<usize> {
    let line_start = *line_starts.get(usize::try_from(at.line).ok()?.checked_sub(1)?)?;
    let column = usize::try_from(at.column).ok()?.checked_sub(1)?;
    let rest = &sql[line_start..];
    match rest.char_indices().nth(column) {
        Some((i, _)) => Some(line_start + i),
        None if rest.chars().count() == column => Some(sql.len()),
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::ScalarValue;

    /// Helper to extract the SelectBody from a query (panics if it's a set operation).
    fn select_body(query: &Query) -> &SelectBody {
        match &query.body {
            QueryBody::Select(body) => body,
            other => panic!("expected Select body, got {other:?}"),
        }
    }

    #[test]
    fn column_types_are_a_list_of_names_and_types() {
        let decimal = |precision, scale| DataType::Decimal128 { precision, scale };
        assert_eq!(
            parse_column_types("code VARCHAR, \"Unit Price\" decimal(10, 2),d NUMERIC(38)")
                .unwrap(),
            [
                ("code".to_string(), DataType::Utf8),
                ("Unit Price".to_string(), decimal(10, 2)),
                ("d".to_string(), decimal(38, 0)),
            ]
        );
        for text in [
            "",
            "a",
            "a INT,",
            "a INT b INT",
            "a INT DEFAULT 1",
            "a INT, A INT",
            "a VARCHAR(5)",
            "a DECIMAL(257, 2)",
            "a DECIMAL(5, 6)",
            "a DECIMAL(5, -1)",
            "a nosuchtype",
        ] {
            assert!(parse_column_types(text).is_err(), "{text}");
        }
    }

    // -- Basic SELECT tests --

    #[test]
    fn parse_select_literal() {
        let stmt = parse("SELECT 1").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        assert_eq!(body.projection.len(), 1);
        match &body.projection[0] {
            SelectItem::UnnamedExpr(Expr::Literal {
                value: ScalarValue::Int64(1),
                ..
            }) => {}
            other => panic!("expected literal 1, got {other:?}"),
        }
    }

    #[test]
    fn parse_select_columns_from_table() {
        let stmt = parse("SELECT a, b FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(select_body(&query).projection.len(), 2);
        assert_eq!(select_body(&query).from.len(), 1);
        match &select_body(&query).from[0].relation {
            TableFactor::Table { name, alias, .. } => {
                assert_eq!(name.table, "t");
                assert!(alias.is_none());
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn bare_session_keywords_are_calls_and_quoted_names_columns() {
        let stmt = parse(
            "SELECT current_schema, CURRENT_ROLE, current_catalog, current_user, \
             \"current_schema\", \"current_catalog\", current_database",
        )
        .unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let shapes: Vec<String> = select_body(&query)
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(Expr::Function { name, args, .. }) if args.is_empty() => {
                    format!("{}()", name.to_lowercase())
                }
                SelectItem::UnnamedExpr(Expr::Column { col_ref, .. }) => col_ref.name.clone(),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(
            shapes,
            [
                "current_schema()",
                "current_role()",
                "current_catalog()",
                "current_user()",
                "current_schema",
                "current_catalog",
                "current_database"
            ]
        );
    }

    #[test]
    fn parse_select_wildcard() {
        let stmt = parse("SELECT * FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(matches!(
            &select_body(&query).projection[0],
            SelectItem::Wildcard
        ));
    }

    #[test]
    fn parse_select_qualified_wildcard() {
        let stmt = parse("SELECT t.* FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::QualifiedWildcard(tr) => {
                assert_eq!(tr.table, "t");
            }
            other => panic!("expected qualified wildcard, got {other:?}"),
        }
    }

    // -- WHERE clause tests --

    #[test]
    fn parse_where_comparison() {
        let stmt = parse("SELECT a FROM t WHERE x > 1").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(select_body(&query).selection.is_some());
        match select_body(&query).selection.as_deref() {
            Some(Expr::BinaryOp { op, .. }) => {
                assert_eq!(*op, BinaryOp::Gt);
            }
            other => panic!("expected BinaryOp Gt, got {other:?}"),
        }
    }

    #[test]
    fn parse_where_and_or() {
        let stmt = parse("SELECT a FROM t WHERE x > 1 AND y < 2 OR z = 3").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        // Should parse successfully; exact tree depends on precedence
        assert!(select_body(&query).selection.is_some());
    }

    #[test]
    fn parse_where_is_null() {
        let stmt = parse("SELECT a FROM t WHERE x IS NULL").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(matches!(
            select_body(&query).selection.as_deref(),
            Some(Expr::IsNull { .. })
        ));
    }

    #[test]
    fn parse_where_between() {
        let stmt = parse("SELECT a FROM t WHERE x BETWEEN 1 AND 10").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match select_body(&query).selection.as_deref() {
            Some(Expr::Between { negated, .. }) => {
                assert!(!negated);
            }
            other => panic!("expected Between, got {other:?}"),
        }
    }

    #[test]
    fn parse_where_in_list() {
        let stmt = parse("SELECT a FROM t WHERE x IN (1, 2, 3)").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match select_body(&query).selection.as_deref() {
            Some(Expr::InList { list, negated, .. }) => {
                assert_eq!(list.len(), 3);
                assert!(!negated);
            }
            other => panic!("expected InList, got {other:?}"),
        }
    }

    // -- JOIN tests --

    #[test]
    fn parse_inner_join() {
        let stmt = parse("SELECT * FROM t1 JOIN t2 ON t1.id = t2.id").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(select_body(&query).from.len(), 1);
        assert_eq!(select_body(&query).from[0].joins.len(), 1);
        assert_eq!(
            select_body(&query).from[0].joins[0].join_type,
            JoinType::Inner
        );
        assert!(matches!(
            &select_body(&query).from[0].joins[0].condition,
            JoinCondition::On(_)
        ));
    }

    #[test]
    fn parse_left_join() {
        let stmt = parse("SELECT * FROM t1 LEFT JOIN t2 ON t1.id = t2.id").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(
            select_body(&query).from[0].joins[0].join_type,
            JoinType::Left
        );
    }

    #[test]
    fn parse_right_join() {
        let stmt = parse("SELECT * FROM t1 RIGHT JOIN t2 ON t1.id = t2.id").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(
            select_body(&query).from[0].joins[0].join_type,
            JoinType::Right
        );
    }

    #[test]
    fn parse_cross_join() {
        let stmt = parse("SELECT * FROM t1 CROSS JOIN t2").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(
            select_body(&query).from[0].joins[0].join_type,
            JoinType::Cross
        );
        assert!(matches!(
            &select_body(&query).from[0].joins[0].condition,
            JoinCondition::None
        ));
    }

    #[test]
    fn parse_join_using() {
        let stmt = parse("SELECT * FROM t1 LEFT JOIN t2 USING (id)").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).from[0].joins[0].condition {
            JoinCondition::Using(cols) => {
                assert_eq!(cols, &["id"]);
            }
            other => panic!("expected Using, got {other:?}"),
        }
    }

    #[test]
    fn parse_multiple_joins() {
        let stmt = parse("SELECT * FROM t1 JOIN t2 ON t1.id = t2.id LEFT JOIN t3 ON t2.id = t3.id")
            .unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(select_body(&query).from[0].joins.len(), 2);
    }

    // -- Expression tests --

    #[test]
    fn parse_arithmetic_expr() {
        let stmt = parse("SELECT a + b * 2").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        // Should parse without error; precedence handled by sqlparser
        assert_eq!(select_body(&query).projection.len(), 1);
    }

    #[test]
    fn parse_function_call() {
        let stmt = parse("SELECT COUNT(*) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Function { name, args, .. }) => {
                assert_eq!(name, "COUNT");
                assert_eq!(args.len(), 1);
                assert!(matches!(&args[0], FunctionArg::Wildcard));
            }
            other => panic!("expected function, got {other:?}"),
        }
    }

    #[test]
    fn parse_quoted_function_name_drops_the_quotes() {
        // Trino writes "sum"("x"); the quotes are identifier quoting, not
        // part of the name, so the planner must see the same name as sum(x).
        let stmt = parse(r#"SELECT "sum"("x"), "substr"("y", 1, 5), "Count"(*) FROM t"#).unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let names: Vec<&str> = select_body(&query)
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(Expr::Function { name, .. }) => name.as_str(),
                other => panic!("expected function, got {other:?}"),
            })
            .collect();
        assert_eq!(names, ["sum", "substr", "Count"]);
    }

    #[test]
    fn parse_quoted_window_function_name_drops_the_quotes() {
        let stmt = parse(r#"SELECT "rank"() OVER (ORDER BY x) FROM t"#).unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::WindowFunction { name, .. }) => assert_eq!(name, "rank"),
            other => panic!("expected window function, got {other:?}"),
        }
    }

    #[test]
    fn window_null_treatment_and_frame_survive_display() {
        for (sql, written) in [
            (
                "lag(x) IGNORE NULLS OVER (ORDER BY y)",
                "lag(x) IGNORE NULLS OVER (ORDER BY y)",
            ),
            (
                "lag(x) RESPECT NULLS OVER (ORDER BY y)",
                "lag(x) OVER (ORDER BY y)",
            ),
            (
                "sum(x) OVER (ORDER BY y ROWS UNBOUNDED PRECEDING)",
                "sum(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
            ),
            (
                "sum(x) OVER (ORDER BY y GROUPS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
                "sum(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
            ),
            (
                "sum(x) OVER (ORDER BY y ROWS 2 PRECEDING)",
                "sum(x) OVER (ORDER BY y ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
            ),
            (
                "sum(x) OVER (ORDER BY y ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
                "sum(x) OVER (ORDER BY y ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
            ),
            (
                "sum(x) OVER (ORDER BY y ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING)",
                "sum(x) OVER (ORDER BY y ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING)",
            ),
            (
                "sum(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND 0 FOLLOWING)",
                "sum(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
            ),
        ] {
            let stmt = parse(&format!("SELECT {sql} FROM t")).unwrap();
            let Statement::Query { query, .. } = stmt else {
                panic!("expected Query");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(expr) => assert_eq!(expr.to_string(), written),
                other => panic!("expected an expression, got {other:?}"),
            }
        }
    }

    /// The first select item of `sql`, as text.
    fn first_item(sql: &str) -> Result<String, ParseError> {
        let Statement::Query { query, .. } = parse(sql)? else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(expr) => Ok(expr.to_string()),
            other => panic!("expected an expression, got {other:?}"),
        }
    }

    #[test]
    fn named_windows_stand_for_their_definition() {
        for (sql, written) in [
            (
                "SELECT sum(x) OVER w FROM t WINDOW w AS (PARTITION BY p ORDER BY y ROWS 1 PRECEDING)",
                "sum(x) OVER (PARTITION BY p ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            ),
            (
                "SELECT sum(x) OVER (W ORDER BY y) FROM t WINDOW w AS (PARTITION BY p)",
                "sum(x) OVER (PARTITION BY p ORDER BY y)",
            ),
            (
                "SELECT sum(x) OVER (b ROWS 1 PRECEDING) FROM t \
                 WINDOW a AS (PARTITION BY p), b AS (a ORDER BY y)",
                "sum(x) OVER (PARTITION BY p ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            ),
            (
                "SELECT rank() OVER w FROM (SELECT sum(x) OVER w AS y FROM t WINDOW w AS (ORDER BY x)) s \
                 WINDOW w AS (ORDER BY y)",
                "rank() OVER (ORDER BY y)",
            ),
        ] {
            assert_eq!(first_item(sql).unwrap(), written, "{sql}");
        }
        // The query's ORDER BY sees them too.
        parse("SELECT x FROM t WINDOW w AS (ORDER BY x) ORDER BY rank() OVER w").unwrap();
        for (sql, message) in [
            ("SELECT sum(x) OVER w FROM t", "is not defined"),
            (
                "SELECT (SELECT sum(x) OVER w FROM t) FROM t WINDOW w AS (ORDER BY x)",
                "is not defined",
            ),
            (
                "SELECT x FROM t WINDOW b AS (a ORDER BY y), a AS (PARTITION BY p)",
                "is not defined",
            ),
            (
                "SELECT x FROM t WINDOW a AS (ORDER BY x), A AS (ORDER BY y)",
                "defined twice",
            ),
            (
                "SELECT sum(x) OVER (w PARTITION BY q) FROM t WINDOW w AS (ORDER BY x)",
                "cannot change the PARTITION BY",
            ),
            (
                "SELECT sum(x) OVER (w ORDER BY y) FROM t WINDOW w AS (ORDER BY x)",
                "cannot change the ORDER BY",
            ),
            (
                "SELECT sum(x) OVER (w ORDER BY y) FROM t WINDOW w AS (ROWS 1 PRECEDING)",
                "cannot build on the frame",
            ),
        ] {
            let error = parse(sql).unwrap_err().to_string();
            assert!(error.contains(message), "{sql}: {error}");
        }
    }

    #[test]
    fn frames_that_end_before_they_start_are_refused() {
        for frame in [
            "ROWS BETWEEN CURRENT ROW AND 1 PRECEDING",
            "ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW",
            "ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING",
            "ROWS 1 FOLLOWING",
            "ROWS BETWEEN UNBOUNDED FOLLOWING AND UNBOUNDED FOLLOWING",
            "ROWS BETWEEN 1 PRECEDING AND UNBOUNDED PRECEDING",
        ] {
            let sql = format!("SELECT sum(x) OVER (ORDER BY y {frame}) FROM t");
            assert!(
                matches!(parse(&sql), Err(ParseError::InvalidSyntax(_))),
                "{sql}: {:?}",
                parse(&sql)
            );
        }
        for frame in [
            "ROWS y PRECEDING",
            "ROWS -1 PRECEDING",
            "ROWS 1.5 PRECEDING",
            "RANGE 1 PRECEDING",
            "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
            "GROUPS 1 PRECEDING",
        ] {
            let sql = format!("SELECT sum(x) OVER (ORDER BY y {frame}) FROM t");
            assert!(
                matches!(parse(&sql), Err(ParseError::UnsupportedFeature(_))),
                "{sql}: {:?}",
                parse(&sql)
            );
        }
    }

    #[test]
    fn parse_function_distinct() {
        let stmt = parse("SELECT COUNT(DISTINCT x) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Function { distinct, .. }) => {
                assert!(distinct);
            }
            other => panic!("expected function, got {other:?}"),
        }
    }

    #[test]
    fn parse_cast_expr() {
        let stmt = parse("SELECT CAST(x AS INTEGER) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                assert_eq!(*data_type, DataType::Int32);
            }
            other => panic!("expected cast, got {other:?}"),
        }
    }

    #[test]
    fn parse_date_typed_string_literal() {
        // `DATE 'YYYY-MM-DD'` is lowered to `CAST('YYYY-MM-DD' AS DATE)` so
        // downstream passes (physical planner, expression evaluator) can
        // reuse the Cast path without needing a separate typed-string node.
        let stmt = parse("SELECT DATE '1998-12-01'").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast {
                expr, data_type, ..
            }) => {
                assert_eq!(*data_type, DataType::Date32);
                match expr.as_ref() {
                    Expr::Literal {
                        value: ScalarValue::Utf8(s),
                        ..
                    } => assert_eq!(s, "1998-12-01"),
                    other => panic!("expected Utf8 literal, got {other:?}"),
                }
            }
            other => panic!("expected Cast(Utf8 AS Date32), got {other:?}"),
        }
    }

    #[test]
    fn parse_date_literal_in_where_clause() {
        // Regression for the TPC-H Q1 shape: `WHERE l_shipdate <= DATE '1998-12-01'`.
        let stmt = parse("SELECT * FROM t WHERE d <= DATE '1998-12-01'").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let predicate = body.selection.as_ref().expect("WHERE clause");
        match predicate.as_ref() {
            Expr::BinaryOp { right, .. } => match right.as_ref() {
                Expr::Cast {
                    data_type, expr, ..
                } => {
                    assert_eq!(*data_type, DataType::Date32);
                    assert!(matches!(
                        expr.as_ref(),
                        Expr::Literal {
                            value: ScalarValue::Utf8(_),
                            ..
                        }
                    ));
                }
                other => panic!("expected Cast on RHS, got {other:?}"),
            },
            other => panic!("expected BinaryOp predicate, got {other:?}"),
        }
    }

    #[test]
    fn parse_timestamp_typed_string_literal() {
        let stmt = parse("SELECT TIMESTAMP '2025-01-02 03:04:05'").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast {
                expr, data_type, ..
            }) => {
                assert!(matches!(data_type, DataType::Timestamp { .. }));
                assert!(matches!(
                    expr.as_ref(),
                    Expr::Literal {
                        value: ScalarValue::Utf8(_),
                        ..
                    }
                ));
            }
            other => panic!("expected Cast(Utf8 AS Timestamp), got {other:?}"),
        }
    }

    #[test]
    fn parse_nested_expr() {
        let stmt = parse("SELECT (a + b) * c FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        // Should parse without error
        assert_eq!(select_body(&query).projection.len(), 1);
    }

    // -- GROUP BY, HAVING, ORDER BY, LIMIT, OFFSET tests --

    #[test]
    fn parse_group_by() {
        let stmt = parse("SELECT a, COUNT(*) FROM t GROUP BY a").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(select_body(&query).group_by.len(), 1);
    }

    #[test]
    fn parse_grouping_elements() {
        use crate::ast::GroupingElement as G;
        let sizes = |sets: &[Vec<_>]| sets.iter().map(Vec::len).collect::<Vec<_>>();
        let stmt = parse(
            "SELECT 1 FROM t GROUP BY a, ROLLUP((a, b), c), CUBE(a, b), \
             GROUPING SETS ((a, b), c, ()), (a, b), ()",
        )
        .unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let elements = &select_body(&query).group_by;
        assert_eq!(elements.len(), 6);
        assert!(matches!(&elements[0], G::Expr(_)));
        assert!(matches!(&elements[1], G::Rollup(e) if sizes(e) == [2, 1]));
        assert!(matches!(&elements[2], G::Cube(e) if sizes(e) == [1, 1]));
        assert!(matches!(&elements[3], G::GroupingSets(e) if sizes(e) == [2, 1, 0]));
        assert!(matches!(&elements[4], G::GroupingSets(e) if sizes(e) == [2]));
        assert!(matches!(&elements[5], G::GroupingSets(e) if sizes(e) == [0]));
    }

    #[test]
    fn group_by_modifiers_are_rejected() {
        let err = parse("SELECT a FROM t GROUP BY a WITH ROLLUP").unwrap_err();
        assert!(err.to_string().contains("WITH ROLLUP"), "{err}");
    }

    #[test]
    fn parse_having() {
        let stmt = parse("SELECT a, COUNT(*) FROM t GROUP BY a HAVING COUNT(*) > 1").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(select_body(&query).having.is_some());
    }

    #[test]
    fn parse_order_by() {
        let stmt = parse("SELECT a FROM t ORDER BY a DESC").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert_eq!(query.order_by.len(), 1);
        assert_eq!(query.order_by[0].asc, Some(false));
    }

    #[test]
    fn parse_limit_offset() {
        let stmt = parse("SELECT a FROM t LIMIT 10 OFFSET 5").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(query.limit.is_some());
        assert!(query.offset.is_some());
    }

    // -- Subquery tests --

    #[test]
    fn parse_subquery_in_from() {
        let stmt = parse("SELECT * FROM (SELECT a FROM t) AS sub").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).from[0].relation {
            TableFactor::Subquery { alias, .. } => {
                assert_eq!(alias, "sub");
            }
            other => panic!("expected subquery, got {other:?}"),
        }
    }

    #[test]
    fn parse_subquery_in_where() {
        let stmt = parse("SELECT * FROM t WHERE x IN (SELECT id FROM t2)").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(select_body(&query).selection.is_some());
    }

    // -- EXPLAIN test --

    #[test]
    fn parse_explain() {
        let stmt = parse("EXPLAIN SELECT 1").unwrap();
        assert!(matches!(stmt, Statement::Explain { .. }));
    }

    // -- Error case tests --

    #[test]
    fn parse_syntax_error() {
        let result = parse("SELCT 1");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, ParseError::InvalidSyntax(_)));
    }

    #[test]
    fn parse_empty_string() {
        let result = parse("");
        assert!(result.is_err());
    }

    #[test]
    fn parse_create_table() {
        let stmt = parse("CREATE TABLE t (a INT, b VARCHAR)").unwrap();
        assert!(matches!(stmt, Statement::CreateTable { .. }));
    }

    #[test]
    fn parse_drop_table() {
        let stmt = parse("DROP TABLE IF EXISTS t").unwrap();
        match stmt {
            Statement::DropTable { if_exists, .. } => assert!(if_exists),
            other => panic!("expected DropTable, got {other:?}"),
        }
    }

    #[test]
    fn parse_insert_values() {
        let stmt = parse("INSERT INTO t VALUES (1, 'hello')").unwrap();
        assert!(matches!(stmt, Statement::InsertInto { .. }));
    }

    #[test]
    fn parse_insert_with_column_list() {
        let stmt = parse("INSERT INTO t (a, b) VALUES (1, 2), (3, 4)").unwrap();
        match stmt {
            // VALUES becomes a query: a UNION ALL of one-row SELECTs.
            Statement::InsertInto {
                columns,
                source: ast::InsertSource::Query(query),
                ..
            } => {
                assert_eq!(columns, vec!["a".to_string(), "b".to_string()]);
                assert!(
                    matches!(query.body, ast::QueryBody::SetOperation { .. }),
                    "{query:?}"
                );
            }
            other => panic!("expected InsertInto with a query, got {other:?}"),
        }
    }

    #[test]
    fn parse_insert_qualified_column_is_unsupported() {
        let result = parse("INSERT INTO t (t.a) VALUES (1)");
        assert!(matches!(result, Err(ParseError::UnsupportedFeature(_))));
    }

    #[test]
    fn parse_wildcard_options_in_function_arg_is_unsupported() {
        let result = parse("SELECT count(* EXCLUDE (a)) FROM t");
        assert!(matches!(result, Err(ParseError::UnsupportedFeature(_))));
    }

    #[test]
    fn parse_multi_column_alias_is_unsupported() {
        let result = parse("SELECT f(x) AS (a, b) FROM t");
        assert!(matches!(result, Err(ParseError::UnsupportedFeature(_))));
    }

    #[test]
    fn parse_order_by_directions() {
        let stmt = parse("SELECT a FROM t ORDER BY a ASC, b DESC NULLS FIRST, c").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected query, got {stmt:?}");
        };
        let dirs: Vec<_> = query
            .order_by
            .iter()
            .map(|ob| (ob.asc, ob.nulls_first))
            .collect();
        assert_eq!(
            dirs,
            vec![(Some(true), None), (Some(false), Some(true)), (None, None)]
        );
    }

    #[test]
    fn parse_order_by_using_is_rejected() {
        // GenericDialect does not parse PostgreSQL's `ORDER BY ... USING <op>`;
        // convert_order_by_expr also rejects `OrderBySort::Using` should it
        // ever reach the AST conversion.
        assert!(parse("SELECT a FROM t ORDER BY a USING <").is_err());
    }

    #[test]
    fn parse_delete_from() {
        let stmt = parse("DELETE FROM t WHERE id = 1").unwrap();
        assert!(matches!(
            stmt,
            Statement::DeleteFrom {
                predicate: Some(_),
                ..
            }
        ));
    }

    #[test]
    fn create_table_refuses_what_it_would_ignore() {
        for (sql, named) in [
            ("CREATE TEMP TABLE t (n INT)", "TEMPORARY"),
            ("CREATE TEMPORARY TABLE t AS SELECT 1 AS n", "TEMPORARY"),
            ("CREATE UNLOGGED TABLE t (n INT)", "UNLOGGED"),
            ("CREATE EXTERNAL TABLE t (n INT)", "EXTERNAL"),
            ("CREATE TABLE t AS SELECT 1 AS n WITH NO DATA", "NO DATA"),
            // Column names and types of its own; the query has others.
            ("CREATE TABLE t (a INT) AS SELECT 'x' AS n", "column list"),
            (
                "CREATE TABLE t WITH (partitioning = ARRAY['n']) AS SELECT 1 AS n",
                "options",
            ),
            ("CREATE TABLE t (n INT) WITH (format = 'ORC')", "options"),
            ("CREATE TABLE t (n INT) PARTITION BY (n)", "options"),
            ("CREATE TABLE t (n INT) INHERITS (u)", "options"),
            ("CREATE TABLE t (n INT) ON COMMIT DROP", "options"),
            ("CREATE TABLE t (n INT) COMMENT 'x'", "options"),
            ("CREATE TABLE t LIKE u", "LIKE"),
            ("CREATE TABLE t CLONE u", "CLONE"),
            ("CREATE TABLE t (n INT DEFAULT 5)", "DEFAULT"),
            ("CREATE TABLE t (n INT NOT NULL DEFAULT 5)", "DEFAULT"),
            ("CREATE TABLE t (n INT PRIMARY KEY)", "PRIMARY KEY"),
            ("CREATE TABLE t (n INT UNIQUE)", "UNIQUE"),
            ("CREATE TABLE t (n INT CHECK (n > 0))", "CHECK"),
            ("CREATE TABLE t (n INT REFERENCES u (n))", "REFERENCES"),
            (
                "CREATE TABLE t (n INT GENERATED ALWAYS AS IDENTITY)",
                "GENERATED",
            ),
            ("CREATE TABLE t (s VARCHAR COLLATE \"C\")", "COLLATE"),
            ("CREATE TABLE t (n INT, PRIMARY KEY (n))", "PRIMARY KEY"),
            ("CREATE TABLE t (n INT, UNIQUE (n))", "UNIQUE"),
            ("CREATE TABLE t (n INT, CHECK (n > 0))", "CHECK"),
            (
                "CREATE TABLE t (n INT, FOREIGN KEY (n) REFERENCES u (n))",
                "FOREIGN KEY",
            ),
        ] {
            match parse(sql) {
                Err(ParseError::UnsupportedFeature(message)) => {
                    assert!(message.contains(named), "{sql}: {message}")
                }
                other => panic!("{sql}: expected UnsupportedFeature, got {other:?}"),
            }
        }
    }

    #[test]
    fn create_table_keeps_what_it_can_do() {
        for sql in [
            "CREATE TABLE s.t (a INT, b VARCHAR(5) NULL, c DOUBLE NOT NULL)",
            "CREATE TABLE IF NOT EXISTS t (a INT)",
            "CREATE TABLE t (a INT CONSTRAINT a_set NOT NULL)",
            "CREATE TABLE t AS SELECT 1 AS n",
            "CREATE TABLE t AS SELECT 1 AS n WITH DATA",
            "CREATE TABLE t AS (SELECT 1 AS n UNION ALL SELECT 2)",
            // An existing table is an error, not left as it was in silence.
            "CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS n",
            "CREATE OR REPLACE TABLE t AS SELECT 1 AS n",
        ] {
            let stmt = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(
                matches!(
                    stmt,
                    Statement::CreateTable { .. } | Statement::CreateTableAsSelect { .. }
                ),
                "{sql}: {stmt:?}"
            );
        }
    }

    #[test]
    fn parse_create_view() {
        let stmt = parse("CREATE VIEW v AS SELECT 1").unwrap();
        assert!(matches!(stmt, Statement::CreateView { .. }));
        let stmt = parse("CREATE OR REPLACE VIEW s.v (a, \"B c\") AS SELECT  x,y FROM t").unwrap();
        let Statement::CreateView {
            columns,
            sql,
            or_replace,
            ..
        } = stmt
        else {
            panic!("expected CreateView, got {stmt:?}");
        };
        assert_eq!(columns, ["a", "B c"]);
        assert_eq!(sql, "SELECT x, y FROM t");
        assert!(or_replace);
    }

    #[test]
    fn parse_drop_view() {
        let stmt = parse("DROP VIEW IF EXISTS v").unwrap();
        match stmt {
            Statement::DropView { if_exists, .. } => assert!(if_exists),
            other => panic!("expected DropView, got {other:?}"),
        }
    }

    #[test]
    fn parse_update() {
        let sql = "UPDATE s.t AS x SET a = a + 1, \"B\" = 'y' WHERE x.id = 1";
        let Statement::Update {
            table,
            alias,
            assignments,
            predicate,
            ..
        } = parse(sql).unwrap()
        else {
            panic!("no UPDATE");
        };
        assert_eq!(table.to_string(), "s.t");
        assert_eq!(alias.as_deref(), Some("x"));
        let columns: Vec<_> = assignments.iter().map(|(c, _)| c.as_str()).collect();
        assert_eq!(columns, ["a", "B"]);
        assert!(predicate.is_some());
        assert!(parse("UPDATE t FOR VERSION AS OF 5 SET a = 1").is_err());
    }

    #[test]
    fn parse_merge() {
        let sql = "MERGE INTO s.t AS x USING (SELECT 1 AS id) AS y ON x.id = y.id \
                   WHEN MATCHED AND x.n < 0 THEN DELETE \
                   WHEN MATCHED THEN UPDATE SET n = x.n + 1 \
                   WHEN NOT MATCHED THEN INSERT (id, n) VALUES (y.id, 0)";
        let Statement::Merge { merge, .. } = parse(sql).unwrap() else {
            panic!("no MERGE");
        };
        assert_eq!(merge.table.to_string(), "s.t");
        assert_eq!(merge.alias.as_deref(), Some("x"));
        let [delete, update, insert] = &merge.clauses[..] else {
            panic!("{:?}", merge.clauses);
        };
        assert!(delete.matched && delete.condition.is_some());
        assert_eq!(delete.action, ast::MergeAction::Delete);
        assert!(matches!(&update.action, ast::MergeAction::Update(set) if set[0].0 == "n"));
        assert!(!insert.matched);
        assert!(matches!(
            &insert.action,
            ast::MergeAction::Insert { columns, values } if columns.len() == 2 && values.len() == 2
        ));
        for clause in [
            "WHEN MATCHED THEN INSERT VALUES (1)",
            "WHEN NOT MATCHED THEN DELETE",
            "WHEN NOT MATCHED THEN INSERT VALUES (1), (2)",
        ] {
            let sql = format!("MERGE INTO t USING u ON t.x = u.x {clause}");
            assert!(parse(&sql).is_err(), "{clause}");
        }
    }

    // -- Literal conversion tests --

    #[test]
    fn parse_integer_literal() {
        let stmt = parse("SELECT 42").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Literal {
                value: ScalarValue::Int64(42),
                ..
            }) => {}
            other => panic!("expected int 42, got {other:?}"),
        }
    }

    fn first_literal(sql: &str) -> ScalarValue {
        let Statement::Query { query, .. } = parse(sql).unwrap() else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Literal { value, .. }) => value.clone(),
            other => panic!("expected literal, got {other:?}"),
        }
    }

    /// Trino types `1.5` as DECIMAL(p,s): s = fraction digits, p = digits
    /// after stripping leading integral zeros. Exponent literals stay DOUBLE.
    #[test]
    fn decimal_literals_have_trino_types() {
        let dec = |value, precision, scale| ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        };
        assert_eq!(first_literal("SELECT 100.00"), dec(10000, 5, 2));
        assert_eq!(first_literal("SELECT 7.0"), dec(70, 2, 1));
        assert_eq!(first_literal("SELECT 0.05"), dec(5, 2, 2));
        assert_eq!(first_literal("SELECT 007.50"), dec(750, 3, 2));
        assert_eq!(first_literal("SELECT .5"), dec(5, 1, 1));
        assert_eq!(first_literal("SELECT 0.0"), dec(0, 1, 1));
        assert_eq!(first_literal("SELECT 1e3"), ScalarValue::Float64(1000.0));
        assert_eq!(first_literal("SELECT 1.5E-1"), ScalarValue::Float64(0.15));
        // Wider than DECIMAL(38) falls back to DOUBLE.
        assert!(matches!(
            first_literal("SELECT 1234567890123456789012345678901234567890.5"),
            ScalarValue::Float64(_)
        ));
    }

    #[test]
    fn parse_string_literal() {
        let stmt = parse("SELECT 'hello'").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Literal {
                value: ScalarValue::Utf8(s),
                ..
            }) => {
                assert_eq!(s, "hello");
            }
            other => panic!("expected string, got {other:?}"),
        }
    }

    #[test]
    fn parse_boolean_literal() {
        let stmt = parse("SELECT TRUE").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Literal {
                value: ScalarValue::Boolean(true),
                ..
            }) => {}
            other => panic!("expected true, got {other:?}"),
        }
    }

    #[test]
    fn parse_null_literal() {
        let stmt = parse("SELECT NULL").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Literal {
                value: ScalarValue::Null,
                ..
            }) => {}
            other => panic!("expected NULL, got {other:?}"),
        }
    }

    // -- Data type conversion tests --

    #[test]
    fn parse_cast_integer_types() {
        for (sql_type, expected) in [
            ("TINYINT", DataType::Int8),
            ("SMALLINT", DataType::Int16),
            ("INTEGER", DataType::Int32),
            ("INT", DataType::Int32),
            ("BIGINT", DataType::Int64),
        ] {
            let stmt = parse(&format!("SELECT CAST(x AS {sql_type}) FROM t")).unwrap();
            let Statement::Query { query, .. } = stmt else {
                panic!("expected Query for {sql_type}");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                    assert_eq!(*data_type, expected, "failed for {sql_type}");
                }
                other => panic!("expected cast for {sql_type}, got {other:?}"),
            }
        }
    }

    #[test]
    fn parse_cast_float_types() {
        for (sql_type, expected) in [
            ("FLOAT", DataType::Float32),
            ("REAL", DataType::Float32),
            ("DOUBLE", DataType::Float64),
        ] {
            let stmt = parse(&format!("SELECT CAST(x AS {sql_type}) FROM t")).unwrap();
            let Statement::Query { query, .. } = stmt else {
                panic!("expected Query for {sql_type}");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                    assert_eq!(*data_type, expected, "failed for {sql_type}");
                }
                other => panic!("expected cast for {sql_type}, got {other:?}"),
            }
        }
    }

    #[test]
    fn parse_cast_string_types() {
        for sql_type in ["VARCHAR", "TEXT", "VARCHAR(255)"] {
            let stmt = parse(&format!("SELECT CAST(x AS {sql_type}) FROM t")).unwrap();
            let Statement::Query { query, .. } = stmt else {
                panic!("expected Query for {sql_type}");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                    assert_eq!(*data_type, DataType::Utf8, "failed for {sql_type}");
                }
                other => panic!("expected cast for {sql_type}, got {other:?}"),
            }
        }
    }

    #[test]
    fn parse_cast_char_types() {
        for (sql_type, expected) in [
            ("CHAR(5)", DataType::Char(5)),
            ("CHARACTER(16)", DataType::Char(16)),
            ("CHAR", DataType::Char(1)),
            ("CHARACTER VARYING(10)", DataType::Utf8),
        ] {
            let stmt = parse(&format!("SELECT CAST(x AS {sql_type}) FROM t")).unwrap();
            let Statement::Query { query, .. } = stmt else {
                panic!("expected Query for {sql_type}");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                    assert_eq!(*data_type, expected, "failed for {sql_type}");
                }
                other => panic!("expected cast for {sql_type}, got {other:?}"),
            }
        }
    }

    #[test]
    fn parse_cast_decimal() {
        let stmt = parse("SELECT CAST(x AS DECIMAL(10, 2)) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                assert_eq!(
                    *data_type,
                    DataType::Decimal128 {
                        precision: 10,
                        scale: 2
                    }
                );
            }
            other => panic!("expected cast, got {other:?}"),
        }
    }

    #[test]
    fn parse_cast_boolean() {
        let stmt = parse("SELECT CAST(x AS BOOLEAN) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                assert_eq!(*data_type, DataType::Boolean);
            }
            other => panic!("expected cast, got {other:?}"),
        }
    }

    #[test]
    fn parse_cast_date() {
        let stmt = parse("SELECT CAST(x AS DATE) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                assert_eq!(*data_type, DataType::Date32);
            }
            other => panic!("expected cast, got {other:?}"),
        }
    }

    #[test]
    fn a_timestamp_literal_with_a_zone_has_one() {
        for (text, zoned) in [
            ("2026-01-01 00:00:00", false),
            ("2026-01-01", false),
            ("2026-01-01T00:00:00.5", false),
            ("2026-01-01 00:00:00 UTC", true),
            ("2026-01-01T00:00:00Z", true),
            ("2026-01-01 00:00:00+08:00", true),
            ("2026-01-01 00:00:00 -05:00", true),
            ("2026-01-01 00:00:00 Asia/Taipei", true),
        ] {
            let stmt = parse(&format!("SELECT TIMESTAMP '{text}'")).unwrap();
            let Statement::Query { query, .. } = stmt else {
                panic!("expected Query");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(Expr::Cast {
                    data_type: DataType::Timestamp { timezone, .. },
                    ..
                }) => assert_eq!(timezone.as_deref(), zoned.then_some("UTC"), "{text}"),
                other => panic!("expected cast, got {other:?}"),
            }
        }
    }

    #[test]
    fn parse_cast_timestamp() {
        let stmt = parse("SELECT CAST(x AS TIMESTAMP) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => {
                assert_eq!(
                    *data_type,
                    DataType::Timestamp {
                        unit: arneb_common::types::TimeUnit::Microsecond,
                        timezone: None
                    }
                );
            }
            other => panic!("expected cast, got {other:?}"),
        }
    }

    // -- Display tests --

    #[test]
    fn binary_op_display() {
        assert_eq!(BinaryOp::Plus.to_string(), "+");
        assert_eq!(BinaryOp::And.to_string(), "AND");
        assert_eq!(BinaryOp::NotEq.to_string(), "!=");
    }

    #[test]
    fn unary_op_display() {
        assert_eq!(UnaryOp::Not.to_string(), "NOT");
        assert_eq!(UnaryOp::Minus.to_string(), "-");
    }

    #[test]
    fn expr_display() {
        let expr = Expr::BinaryOp {
            left: Box::new(Expr::Column {
                col_ref: ColumnRef::unqualified("a", Span::empty()),
                span: Span::empty(),
            }),
            op: BinaryOp::Plus,
            right: Box::new(Expr::Literal {
                value: ScalarValue::Int64(1),
                span: Span::empty(),
            }),
            span: Span::empty(),
        };
        assert_eq!(expr.to_string(), "a + 1");
    }

    // -- SELECT with alias --

    #[test]
    fn parse_select_with_alias() {
        let stmt = parse("SELECT a AS col_a FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::ExprWithAlias { alias, .. } => {
                assert_eq!(alias, "col_a");
            }
            other => panic!("expected ExprWithAlias, got {other:?}"),
        }
    }

    // -- DISTINCT --

    #[test]
    fn parse_select_distinct() {
        let stmt = parse("SELECT DISTINCT a FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(select_body(&query).distinct);
    }

    // -- Table with alias --

    #[test]
    fn parse_table_alias() {
        let stmt = parse("SELECT * FROM my_table AS t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).from[0].relation {
            TableFactor::Table { alias, .. } => {
                assert_eq!(alias.as_deref(), Some("t"));
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    // -- Files read directly --

    fn files_of(sql: &str) -> (FileScan, Option<String>) {
        let Statement::Query { query, .. } = parse(sql).unwrap() else {
            panic!("expected Query");
        };
        match &select_body(&query).from[0].relation {
            TableFactor::Files { scan, alias, .. } => (scan.clone(), alias.clone()),
            other => panic!("expected files, got {other:?}"),
        }
    }

    #[test]
    fn parse_quoted_path_as_files() {
        let (scan, alias) = files_of("SELECT * FROM 'data/events.parquet' AS e");
        assert_eq!(scan.path, "data/events.parquet");
        assert_eq!(scan.format, None);
        assert!(scan.options.is_empty());
        assert_eq!(alias.as_deref(), Some("e"));
        assert_eq!(scan.default_qualifier(), "events");
    }

    #[test]
    fn a_double_quoted_name_stays_a_table() {
        let Statement::Query { query, .. } = parse("SELECT * FROM \"data.parquet\"").unwrap()
        else {
            panic!("expected Query");
        };
        assert!(matches!(
            &select_body(&query).from[0].relation,
            TableFactor::Table { .. }
        ));
    }

    #[test]
    fn parse_read_functions_with_options() {
        let (scan, _) = files_of("SELECT * FROM read_parquet('s3://b/x/*.parquet')");
        assert_eq!(scan.path, "s3://b/x/*.parquet");
        assert_eq!(scan.format, Some(FileScanFormat::Parquet));
        assert_eq!(scan.default_qualifier(), "read_parquet");

        let (scan, _) =
            files_of("SELECT * FROM READ_CSV('a.csv', Header => true, delim => '|', skip => 2)");
        assert_eq!(scan.format, Some(FileScanFormat::Csv));
        assert_eq!(
            scan.options,
            [
                ("header".to_string(), "true".to_string()),
                ("delim".to_string(), "|".to_string()),
                ("skip".to_string(), "2".to_string()),
            ]
        );

        let (scan, _) = files_of("SELECT * FROM read_json('logs/*.ndjson')");
        assert_eq!(scan.format, Some(FileScanFormat::Json));

        let (scan, _) = files_of("SELECT * FROM read_delta('s3://lake/events')");
        assert_eq!(scan.format, Some(FileScanFormat::Delta));
        assert_eq!(scan.default_qualifier(), "read_delta");
    }

    #[test]
    fn bad_table_function_calls_are_rejected() {
        for (sql, message) in [
            (
                "SELECT * FROM generate_series(1, 3)",
                "supported table functions",
            ),
            ("SELECT * FROM read_parquet()", "needs a path"),
            ("SELECT * FROM read_delta()", "read_delta('data/table')"),
            ("SELECT * FROM read_parquet(1)", "string literal"),
            ("SELECT * FROM read_parquet('a', 'b')", "one path"),
            ("SELECT * FROM read_csv('a', header => x)", "literal"),
            (
                "SELECT * FROM read_csv('a', header => true, header => false)",
                "twice",
            ),
        ] {
            let err = parse(sql).unwrap_err().to_string();
            assert!(err.contains(message), "{sql}: {err}");
        }
    }

    // -- Multi-part table name --

    #[test]
    fn parse_qualified_table_name() {
        let stmt = parse("SELECT * FROM catalog.schema.table_name").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).from[0].relation {
            TableFactor::Table { name, .. } => {
                assert_eq!(name.catalog, Some("catalog".to_string()));
                assert_eq!(name.schema, Some("schema".to_string()));
                assert_eq!(name.table, "table_name");
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    // -- LIKE --

    #[test]
    fn parse_like_expr() {
        let stmt = parse("SELECT * FROM t WHERE name LIKE '%foo%'").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match select_body(&query).selection.as_deref() {
            Some(Expr::BinaryOp {
                op: BinaryOp::Like, ..
            }) => {}
            other => panic!("expected LIKE, got {other:?}"),
        }
    }

    // -- NOT LIKE --

    #[test]
    fn parse_not_like_expr() {
        let stmt = parse("SELECT * FROM t WHERE name NOT LIKE '%foo%'").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match select_body(&query).selection.as_deref() {
            Some(Expr::BinaryOp {
                op: BinaryOp::NotLike,
                ..
            }) => {}
            other => panic!("expected NOT LIKE, got {other:?}"),
        }
    }

    // -- IS NOT NULL --

    #[test]
    fn parse_is_not_null() {
        let stmt = parse("SELECT * FROM t WHERE x IS NOT NULL").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(matches!(
            select_body(&query).selection.as_deref(),
            Some(Expr::IsNotNull { .. })
        ));
    }

    // -- CASE / COALESCE / NULLIF tests --

    #[test]
    fn parse_any_all_over_non_literal_arrays() {
        for sql in [
            "SELECT 1 FROM t WHERE x = ANY ($1)",
            "SELECT 1 FROM t WHERE x <> ALL (y)",
            "SELECT 1 FROM t WHERE x = ANY ('{1}'::int[])",
        ] {
            let stmt = parse(sql).unwrap();
            let Statement::Query { query, .. } = stmt else {
                panic!("expected Query");
            };
            let selection = *select_body(&query).selection.clone().unwrap();
            assert!(
                matches!(selection, Expr::AnyAll { .. }),
                "{sql}: {selection:?}"
            );
        }
        // An ARRAY[...] literal stays an IN list.
        let stmt = parse("SELECT 1 FROM t WHERE x = ANY (ARRAY[1, 2])").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let selection = *select_body(&query).selection.clone().unwrap();
        assert!(matches!(selection, Expr::InList { .. }));
    }

    #[test]
    fn parse_array_constructor() {
        let stmt = parse("SELECT ARRAY[1, x + 1, NULL] FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(e @ Expr::Array { elements, .. }) => {
                assert_eq!(elements.len(), 3);
                assert_eq!(e.to_string(), "ARRAY[1, x + 1, NULL]");
            }
            other => panic!("expected Array, got {other:?}"),
        }
    }

    #[test]
    fn parse_searched_case() {
        let stmt = parse("SELECT CASE WHEN x > 1 THEN 'a' WHEN x > 2 THEN 'b' ELSE 'c' END FROM t")
            .unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            }) => {
                assert!(operand.is_none());
                assert_eq!(conditions.len(), 2);
                assert_eq!(results.len(), 2);
                assert!(else_result.is_some());
            }
            other => panic!("expected Case, got {other:?}"),
        }
    }

    #[test]
    fn parse_simple_case() {
        let stmt = parse("SELECT CASE x WHEN 1 THEN 'one' WHEN 2 THEN 'two' END FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            }) => {
                assert!(operand.is_some());
                assert_eq!(conditions.len(), 2);
                assert_eq!(results.len(), 2);
                assert!(else_result.is_none());
            }
            other => panic!("expected Case, got {other:?}"),
        }
    }

    #[test]
    fn parse_coalesce() {
        let stmt = parse("SELECT COALESCE(a, b, c) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            }) => {
                assert!(operand.is_none());
                // COALESCE(a, b, c) → WHEN a IS NOT NULL THEN a WHEN b IS NOT NULL THEN b ELSE c
                assert_eq!(conditions.len(), 2);
                assert_eq!(results.len(), 2);
                assert!(matches!(conditions[0], Expr::IsNotNull { .. }));
                assert!(matches!(conditions[1], Expr::IsNotNull { .. }));
                assert!(else_result.is_some());
            }
            other => panic!("expected Case (desugared COALESCE), got {other:?}"),
        }
    }

    #[test]
    fn parse_nullif() {
        let stmt = parse("SELECT NULLIF(a, b) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            }) => {
                assert!(operand.is_none());
                // NULLIF(a, b) → WHEN a = b THEN NULL ELSE a
                assert_eq!(conditions.len(), 1);
                assert!(matches!(
                    &conditions[0],
                    Expr::BinaryOp {
                        op: BinaryOp::Eq,
                        ..
                    }
                ));
                assert_eq!(results.len(), 1);
                assert!(matches!(
                    &results[0],
                    Expr::Literal {
                        value: ScalarValue::Null,
                        ..
                    }
                ));
                assert!(else_result.is_some());
            }
            other => panic!("expected Case (desugared NULLIF), got {other:?}"),
        }
    }

    #[test]
    fn parse_case_display() {
        let expr = Expr::Case {
            operand: None,
            conditions: vec![Expr::BinaryOp {
                left: Box::new(Expr::Column {
                    col_ref: ColumnRef::unqualified("x", Span::empty()),
                    span: Span::empty(),
                }),
                op: BinaryOp::Gt,
                right: Box::new(Expr::Literal {
                    value: ScalarValue::Int64(1),
                    span: Span::empty(),
                }),
                span: Span::empty(),
            }],
            results: vec![Expr::Literal {
                value: ScalarValue::Utf8("yes".to_string()),
                span: Span::empty(),
            }],
            else_result: Some(Box::new(Expr::Literal {
                value: ScalarValue::Utf8("no".to_string()),
                span: Span::empty(),
            })),
            span: Span::empty(),
        };
        assert_eq!(expr.to_string(), "CASE WHEN x > 1 THEN 'yes' ELSE 'no' END");
    }

    // -- Subquery expression tests --

    #[test]
    fn parse_in_subquery() {
        let stmt = parse("SELECT * FROM t WHERE id IN (SELECT id FROM u)").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(matches!(
            select_body(&query).selection.as_deref(),
            Some(Expr::InSubquery { negated: false, .. })
        ));
    }

    #[test]
    fn parse_not_in_subquery() {
        let stmt = parse("SELECT * FROM t WHERE id NOT IN (SELECT id FROM u)").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(matches!(
            select_body(&query).selection.as_deref(),
            Some(Expr::InSubquery { negated: true, .. })
        ));
    }

    #[test]
    fn parse_exists() {
        let stmt =
            parse("SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(matches!(
            select_body(&query).selection.as_deref(),
            Some(Expr::Exists { negated: false, .. })
        ));
    }

    #[test]
    fn parse_not_exists() {
        let stmt = parse("SELECT * FROM t WHERE NOT EXISTS (SELECT 1 FROM u)").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        assert!(matches!(
            select_body(&query).selection.as_deref(),
            Some(Expr::Exists { negated: true, .. })
        ));
    }

    #[test]
    fn parse_scalar_subquery() {
        let stmt = parse("SELECT (SELECT MAX(x) FROM u) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Subquery { .. }) => {}
            other => panic!("expected Subquery, got {other:?}"),
        }
    }

    // -- Span coverage tests --

    #[test]
    fn parse_column_span_covers_identifier() {
        let stmt = parse("SELECT a FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let SelectItem::UnnamedExpr(Expr::Column { col_ref, span }) = &body.projection[0] else {
            panic!("expected column projection");
        };
        assert_eq!(col_ref.name, "a");
        assert_eq!(span.start.line, 1);
        assert_eq!(span.start.column, 8);
        assert_eq!(col_ref.span.start.line, 1);
    }

    #[test]
    fn parse_qualified_column_span() {
        let stmt = parse("SELECT t.foo FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let SelectItem::UnnamedExpr(Expr::Column { col_ref, .. }) = &body.projection[0] else {
            panic!("expected column projection");
        };
        assert_eq!(col_ref.table.as_deref(), Some("t"));
        assert_eq!(col_ref.name, "foo");
        assert_eq!(col_ref.span.start.line, 1);
        assert!(col_ref.span.start.column >= 8);
    }

    #[test]
    fn schema_and_catalog_qualified_columns_keep_the_full_qualifier() {
        for (sql, qualifier) in [
            (
                "SELECT \"default\".nation.n_name FROM \"default\".nation",
                vec!["default", "nation"],
            ),
            (
                "SELECT file.\"default\".nation.n_name FROM file.\"default\".nation",
                vec!["file", "default", "nation"],
            ),
        ] {
            let Statement::Query { query, .. } = parse(sql).unwrap() else {
                panic!("expected Query");
            };
            let body = select_body(&query);
            let SelectItem::UnnamedExpr(expr @ Expr::Column { col_ref, .. }) = &body.projection[0]
            else {
                panic!("expected column projection");
            };
            assert_eq!(col_ref.qualifier(), qualifier, "{sql}");
            assert_eq!(col_ref.table.as_deref(), Some("nation"), "{sql}");
            assert_eq!(col_ref.name, "n_name", "{sql}");
            assert_eq!(expr.to_string(), format!("{}.n_name", qualifier.join(".")));
            // The span covers the whole reference, from the first part on.
            assert_eq!(col_ref.span.start.column, 8, "{sql}");
        }
        // The parts past a full name are fields of a struct column.
        let Statement::Query { query, .. } = parse("SELECT a.b.c.d.e FROM t").unwrap() else {
            panic!("expected Query");
        };
        let SelectItem::UnnamedExpr(Expr::FieldAccess { expr, field, .. }) =
            &select_body(&query).projection[0]
        else {
            panic!("expected field access");
        };
        assert_eq!(
            (expr.to_string().as_str(), field.as_str()),
            ("a.b.c.d", "e")
        );
    }

    #[test]
    fn postgres_catalog_syntax() {
        let projection = |sql: &str| {
            let Statement::Query { query, .. } = parse(sql).unwrap() else {
                panic!("expected Query");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(e) => e.clone(),
                other => panic!("unexpected {other:?}"),
            }
        };
        for sql in [
            "SELECT 'pg_rewrite'::regclass",
            "SELECT CAST('pg_catalog.pg_constraint' AS REGCLASS)",
        ] {
            let Expr::Function { name, args, .. } = projection(sql) else {
                panic!("{sql}: expected a regclass call");
            };
            assert_eq!(name, "regclass", "{sql}");
            assert_eq!(args.len(), 1, "{sql}");
        }
        let Expr::Cast { data_type, .. } = projection("SELECT CAST(x AS oid) FROM t") else {
            panic!("expected cast");
        };
        assert_eq!(data_type, DataType::Int64);
        for sql in [
            "SELECT pg_catalog.format_type(1, 2)",
            r#"SELECT "pg_catalog"."format_type"(1, 2)"#,
            r#"SELECT "format_type"(1, 2)"#,
        ] {
            let Expr::Function { name, .. } = projection(sql) else {
                panic!("{sql}: expected function");
            };
            assert_eq!(name, "format_type", "{sql}");
        }

        for (sql, negated) in [
            ("SELECT x = ANY (ARRAY['r', 'p']) FROM t", false),
            ("SELECT x = SOME (ARRAY['r']) FROM t", false),
            ("SELECT x <> ALL (ARRAY['r', 'p']) FROM t", true),
        ] {
            let Expr::InList {
                list, negated: n, ..
            } = projection(sql)
            else {
                panic!("{sql}: expected IN list");
            };
            assert_eq!(n, negated, "{sql}");
            assert!(!list.is_empty(), "{sql}");
        }
        // A non-literal array operand is `Expr::AnyAll`.
        assert!(matches!(
            projection("SELECT x = ANY (y) FROM t"),
            Expr::AnyAll {
                op: AnyAllOp::EqAny,
                ..
            }
        ));
        assert!(parse("SELECT x > ANY (ARRAY[1]) FROM t").is_err());
    }

    #[test]
    fn parse_binary_op_span_covers_whole_expr() {
        let stmt = parse("SELECT a <= b FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let SelectItem::UnnamedExpr(Expr::BinaryOp {
            left, right, span, ..
        }) = &body.projection[0]
        else {
            panic!("expected binary op");
        };
        assert_eq!(span.start.line, 1);
        // The outer span covers roughly cols 8..13
        assert!(span.start.column <= 8 && span.end.column >= 13);
        // Child spans should be narrower
        assert!(left.span().end.column <= span.end.column);
        assert!(right.span().start.column >= left.span().end.column);
    }

    #[test]
    fn parse_nested_binary_op_inner_spans_are_narrower() {
        let stmt = parse("SELECT * FROM t WHERE (x + 1) * 2 <= 10").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let pred = body.selection.as_deref().expect("WHERE clause");
        let outer_span = pred.span();
        assert_eq!(outer_span.start.line, 1);
        // Dig for the inner (x + 1)
        let Expr::BinaryOp {
            left: outer_left, ..
        } = pred
        else {
            panic!("outer not binary op");
        };
        // outer_left is `(x + 1) * 2`
        let Expr::BinaryOp {
            left: inner_nested, ..
        } = outer_left.as_ref()
        else {
            panic!("expected inner binary op");
        };
        let inner_span = inner_nested.span();
        assert!(inner_span.start.column > 0);
        assert!(inner_span.end.column <= outer_span.end.column);
    }

    #[test]
    fn parse_function_call_span() {
        let stmt = parse("SELECT COUNT(*) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let SelectItem::UnnamedExpr(Expr::Function { span, .. }) = &body.projection[0] else {
            panic!("expected function call");
        };
        assert_eq!(span.start.line, 1);
        assert_eq!(span.start.column, 8);
    }

    #[test]
    fn parse_cast_span() {
        let stmt = parse("SELECT CAST(x AS INTEGER) FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let SelectItem::UnnamedExpr(Expr::Cast { span, .. }) = &body.projection[0] else {
            panic!("expected cast");
        };
        // sqlparser places the Cast span on the inner expression + type, not
        // the leading CAST keyword. Just verify it points somewhere within
        // the CAST construct.
        assert_eq!(span.start.line, 1);
        assert!(span.start.column >= 8);
    }

    #[test]
    fn decimal_typed_literal_takes_its_type_from_the_text() {
        // Trino: DECIMAL '1.3' is decimal(2,1); the digits decide p and s.
        for (sql, value, precision, scale) in [
            ("SELECT DECIMAL '1.3'", 13, 2, 1),
            ("SELECT DECIMAL '-0.05'", -5, 2, 2),
            ("SELECT DECIMAL '12'", 12, 2, 0),
            ("SELECT DECIMAL '0012.50'", 1250, 4, 2),
            ("SELECT DECIMAL '.5'", 5, 1, 1),
        ] {
            let Statement::Query { query, .. } = parse(sql).unwrap() else {
                panic!("expected Query for {sql}");
            };
            match &select_body(&query).projection[0] {
                SelectItem::UnnamedExpr(Expr::Literal {
                    value:
                        ScalarValue::Decimal128 {
                            value: v,
                            precision: p,
                            scale: s,
                        },
                    ..
                }) => assert_eq!((*v, *p, *s), (value, precision, scale), "{sql}"),
                other => panic!("{sql}: expected a decimal literal, got {other:?}"),
            }
        }
        assert!(parse("SELECT DECIMAL 'abc'").is_err());
    }

    #[test]
    fn cast_to_bare_decimal_keeps_scale_zero() {
        // Unlike the typed literal, CAST('1.3' AS DECIMAL) is decimal(38,0)
        // in Trino (it yields 1).
        let Statement::Query { query, .. } = parse("SELECT CAST('1.3' AS DECIMAL)").unwrap() else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => assert_eq!(
                *data_type,
                DataType::Decimal128 {
                    precision: 38,
                    scale: 0
                }
            ),
            other => panic!("expected cast, got {other:?}"),
        }
    }

    #[test]
    fn parse_typed_string_date_span() {
        let stmt = parse("SELECT DATE '1998-12-01'").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let SelectItem::UnnamedExpr(Expr::Cast {
            span, data_type, ..
        }) = &body.projection[0]
        else {
            panic!("expected typed-string Cast");
        };
        assert_eq!(*data_type, DataType::Date32);
        assert_eq!(span.start.line, 1);
        // sqlparser's TypedString span points at the string literal, not the
        // leading type name. We only verify it is within the literal.
        assert!(span.start.column >= 8);
    }

    #[test]
    fn parse_case_span() {
        let stmt = parse("SELECT CASE WHEN a > 0 THEN 1 ELSE 0 END FROM t").unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        let body = select_body(&query);
        let SelectItem::UnnamedExpr(Expr::Case { span, .. }) = &body.projection[0] else {
            panic!("expected CASE expression");
        };
        assert_eq!(span.start.line, 1);
        assert_eq!(span.start.column, 8);
    }

    // -- Trino function-syntax lowering (trino-functions-batch1) --

    #[test]
    fn parse_subscripts_and_field_access() {
        let Expr::Subscript { expr, index, .. } = first_projection("SELECT (ARRAY[1, 2])[1]")
        else {
            panic!("expected Subscript");
        };
        assert!(matches!(*expr, Expr::Nested { .. }));
        assert_eq!(index.to_string(), "1");
        // `(k.e).x`: a field of a qualified column.
        let Expr::FieldAccess { expr, field, .. } = first_projection("SELECT (k.e).x FROM k")
        else {
            panic!("expected FieldAccess");
        };
        assert_eq!(field, "x");
        assert_eq!(expr.to_string(), "(k.e)");
        // A chain applies left to right.
        let e = first_projection("SELECT (f(a)).x[2] FROM t");
        assert_eq!(e.to_string(), "(f(a)).x[2]");
        assert!(matches!(e, Expr::Subscript { .. }));
        // The names before a subscript are one dotted name, as without it.
        for name in ["t.tags", "c.s.t.tags", "c.s.t.addr.geo.tags"] {
            let Expr::Subscript { expr, .. } =
                first_projection(&format!("SELECT {name}[1] FROM t"))
            else {
                panic!("expected Subscript");
            };
            let plain = first_projection(&format!("SELECT {name} FROM t"));
            assert_eq!(expr.to_string(), plain.to_string());
        }
        let err = parse("SELECT (ARRAY[1, 2])[1:2]").unwrap_err();
        assert!(err.to_string().contains("slice"), "{err}");
    }

    #[test]
    fn negated_i64_min_literal_folds_to_bigint() {
        for sql in [
            "SELECT -9223372036854775808",
            "SELECT - 9223372036854775808",
        ] {
            let e = first_projection(sql);
            assert!(
                matches!(
                    e,
                    Expr::Literal {
                        value: ScalarValue::Int64(i64::MIN),
                        ..
                    }
                ),
                "{sql}: {e:?}"
            );
        }
        // Other negated literals keep their unary-minus shape.
        let e = first_projection("SELECT -9223372036854775807");
        assert!(
            matches!(
                e,
                Expr::UnaryOp {
                    op: UnaryOp::Minus,
                    ..
                }
            ),
            "{e:?}"
        );
        let e = first_projection("SELECT -1");
        assert!(
            matches!(
                e,
                Expr::UnaryOp {
                    op: UnaryOp::Minus,
                    ..
                }
            ),
            "{e:?}"
        );
        // As in Trino, the magnitude alone (bare or parenthesised) and
        // anything past i64::MIN stay invalid.
        for sql in [
            "SELECT 9223372036854775808",
            "SELECT -(9223372036854775808)",
            "SELECT -9223372036854775809",
        ] {
            let err = parse(sql).unwrap_err();
            assert!(
                err.to_string().contains("invalid integer literal"),
                "{sql}: {err}"
            );
        }
    }

    fn first_projection(sql: &str) -> Expr {
        let stmt = parse(sql).unwrap();
        let Statement::Query { query, .. } = stmt else {
            panic!("expected Query");
        };
        match &select_body(&query).projection[0] {
            SelectItem::UnnamedExpr(e) => e.clone(),
            other => panic!("expected unnamed expr, got {other:?}"),
        }
    }

    fn function_name_and_arity(e: &Expr) -> (String, usize) {
        match e {
            Expr::Function { name, args, .. } => (name.clone(), args.len()),
            other => panic!("expected Function, got {other:?}"),
        }
    }

    #[test]
    fn parse_if_desugars_to_case() {
        match first_projection("SELECT IF(a > 1, 'x', 'y') FROM t") {
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                assert!(operand.is_none());
                assert_eq!(conditions.len(), 1);
                assert_eq!(results.len(), 1);
                assert!(else_result.is_some());
            }
            other => panic!("expected Case, got {other:?}"),
        }
        match first_projection("SELECT IF(a > 1, 'x') FROM t") {
            Expr::Case { else_result, .. } => assert!(else_result.is_none()),
            other => panic!("expected Case, got {other:?}"),
        }
        assert!(parse("SELECT IF(a) FROM t").is_err());
    }

    #[test]
    fn parse_ceil_floor_lower_to_functions() {
        assert_eq!(
            function_name_and_arity(&first_projection("SELECT CEIL(x) FROM t")),
            ("CEIL".to_string(), 1)
        );
        assert_eq!(
            function_name_and_arity(&first_projection("SELECT FLOOR(x) FROM t")),
            ("FLOOR".to_string(), 1)
        );
    }

    #[test]
    fn parse_position_in_lowers_to_function() {
        assert_eq!(
            function_name_and_arity(&first_projection("SELECT POSITION('a' IN s) FROM t")),
            ("POSITION".to_string(), 2)
        );
    }

    #[test]
    fn parse_trim_forms_lower_to_functions() {
        let cases = [
            ("SELECT TRIM(s) FROM t", "TRIM", 1),
            ("SELECT TRIM(BOTH 'x' FROM s) FROM t", "TRIM", 2),
            ("SELECT TRIM(LEADING 'x' FROM s) FROM t", "LTRIM", 2),
            ("SELECT TRIM(TRAILING 'x' FROM s) FROM t", "RTRIM", 2),
            ("SELECT TRIM(s, 'xy') FROM t", "TRIM", 2),
        ];
        for (sql, name, arity) in cases {
            assert_eq!(
                function_name_and_arity(&first_projection(sql)),
                (name.to_string(), arity),
                "{sql}"
            );
        }
    }

    #[test]
    fn parse_string_concat_operator_lowers_to_concat() {
        assert_eq!(
            function_name_and_arity(&first_projection("SELECT a || 'b' FROM t")),
            ("CONCAT".to_string(), 2)
        );
    }

    /// FILTER becomes a CASE inside the call; `array_agg`, which keeps NULL,
    /// gets the condition as a second argument.
    #[test]
    fn aggregate_filter_is_rewritten() {
        let args = |sql: &str| match first_projection(sql) {
            Expr::Function { args, .. } => args,
            other => panic!("expected function, got {other:?}"),
        };
        for call in ["count(*)", "count()", "sum(x)", "count(DISTINCT x)"] {
            let args = args(&format!("SELECT {call} FILTER (WHERE x > 1) FROM t"));
            assert!(
                matches!(
                    args.as_slice(),
                    [FunctionArg::Unnamed(Expr::Case {
                        else_result: None,
                        ..
                    })]
                ),
                "{call}: {args:?}"
            );
        }
        let args = args("SELECT array_agg(x) FILTER (WHERE x > 1) FROM t");
        assert!(matches!(
            args.as_slice(),
            [
                FunctionArg::Unnamed(Expr::Column { .. }),
                FunctionArg::Unnamed(Expr::Case {
                    else_result: Some(_),
                    ..
                })
            ]
        ));
    }

    #[test]
    fn filter_on_other_functions_is_refused() {
        for call in [
            "upper(x)",
            "coalesce(x, 1)",
            "if(true, 1)",
            "row_number()",
            "nullif(x, 1)",
        ] {
            match parse(&format!("SELECT {call} FILTER (WHERE x > 1) FROM t")) {
                Err(ParseError::UnsupportedFeature(msg)) => {
                    assert!(msg.contains("FILTER"), "{msg}")
                }
                other => panic!("{call}: expected UnsupportedFeature, got {other:?}"),
            }
        }
        for sql in [
            "SELECT sum(*) FILTER (WHERE x > 1) FROM t",
            "SELECT sum(x, y) FILTER (WHERE x > 1) FROM t",
            "SELECT array_agg(x, true) FROM t",
        ] {
            assert!(
                matches!(parse(sql), Err(ParseError::InvalidSyntax(_))),
                "{sql}"
            );
        }
    }

    #[test]
    fn function_within_group_is_refused() {
        for sql in [
            "SELECT sum(x) WITHIN GROUP (ORDER BY x) FROM t",
            "SELECT array_agg(x) WITHIN GROUP (ORDER BY x) FROM t",
        ] {
            match parse(sql) {
                Err(ParseError::UnsupportedFeature(msg)) => {
                    assert!(msg.contains("WITHIN GROUP"), "{msg}")
                }
                other => panic!("expected UnsupportedFeature, got {other:?}"),
            }
        }
    }

    #[test]
    fn percentile_within_group_becomes_fraction_key_and_order_by() {
        let Expr::Function {
            name,
            args,
            order_by,
            distinct,
            ..
        } = first_projection("SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY x DESC) FROM t")
        else {
            panic!("expected function");
        };
        assert_eq!(name, "percentile_disc");
        assert!(!distinct);
        assert_eq!(args.len(), 2);
        assert!(matches!(
            &args[0],
            FunctionArg::Unnamed(Expr::Literal { .. })
        ));
        assert!(
            matches!(&args[1], FunctionArg::Unnamed(Expr::Column { col_ref, .. }) if col_ref.name == "x")
        );
        assert_eq!(order_by.len(), 1);
        assert_eq!(order_by[0].asc, Some(false));
    }

    #[test]
    fn percentile_needs_one_key_and_no_window() {
        for sql in [
            "SELECT percentile_cont(0.5) FROM t",
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x, y) FROM t",
            "SELECT percentile_cont(0.5, 0.6) WITHIN GROUP (ORDER BY x) FROM t",
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) OVER () FROM t",
            "SELECT percentile_cont(0.5) FILTER (WHERE x > 1) WITHIN GROUP (ORDER BY x) FROM t",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn aggregate_order_by_is_kept() {
        let Expr::Function { order_by, .. } =
            first_projection("SELECT array_agg(a ORDER BY b DESC) FROM t")
        else {
            panic!("expected function");
        };
        assert_eq!(order_by.len(), 1);
        assert!(matches!(&order_by[0].expr, Expr::Column { col_ref, .. } if col_ref.name == "b"));
        assert_eq!(order_by[0].asc, Some(false));
    }

    #[test]
    fn window_aggregate_order_by_is_refused() {
        match parse("SELECT sum(x ORDER BY y) OVER () FROM t") {
            Err(ParseError::UnsupportedFeature(msg)) => assert!(msg.contains("ORDER BY"), "{msg}"),
            other => panic!("expected UnsupportedFeature, got {other:?}"),
        }
    }

    #[test]
    fn window_aggregate_filter_is_rewritten() {
        for call in ["sum(x)", "count(*)"] {
            let sql = format!("SELECT {call} FILTER (WHERE x > 1) OVER () FROM t");
            let Expr::WindowFunction { args, .. } = first_projection(&sql) else {
                panic!("expected window function");
            };
            assert!(matches!(args.as_slice(), [Expr::Case { .. }]), "{args:?}");
        }
    }

    // -- `$N` placeholders --

    fn placeholder_numbers(sql: &str) -> Vec<(String, usize)> {
        dollar_placeholders(sql)
            .unwrap()
            .into_iter()
            .map(|p| (sql[p.range].to_string(), p.number))
            .collect()
    }

    #[test]
    fn question_marks_preserve_quoted_text_and_offsets() {
        let (sql, positions) =
            number_question_marks("SELECT 'é?', ?, \"?\", /* ? */ ? -- ?").unwrap();
        assert_eq!(sql, "SELECT 'é?', $1, \"?\", /* ? */ $2 -- ?");
        assert_eq!(positions, dollar_placeholders(&sql).unwrap());

        let (sql, positions) = number_question_marks("SELECT $2, $1, $2").unwrap();

        assert_eq!(positions, dollar_placeholders(&sql).unwrap());

        assert!(number_question_marks("SELECT $1, ?").is_err());
        assert!(number_question_marks("SELECT 'broken").is_err());
    }

    #[test]
    fn statement_references_skip_comments_before_select() {
        let sql = "-- ignore\n/* nested /* SELECT */ */sElEcT* FROM pg_catalog.pg_class";
        let references = statement_references(sql).unwrap();

        assert!(references.starts_with_select);
        assert_eq!(references.tables[0].table, "pg_class");
    }

    #[test]
    fn referenced_tables_ignore_literals_and_include_subqueries() {
        let tables = referenced_tables(
            "SELECT 'pg_class' FROM example \
             JOIN (SELECT * FROM system./*x*/runtime.queries) q ON true",
        )
        .unwrap();

        assert_eq!(tables.len(), 2);
        assert_eq!(tables[0].table, "example");
        assert_eq!(tables[1].table, "queries");
        assert_eq!(tables[1].schema.as_deref(), Some("runtime"));
        assert_eq!(tables[1].catalog.as_deref(), Some("system"));
    }

    #[test]
    fn referenced_tables_respect_cte_scope() {
        let tables = referenced_tables(
            "WITH pg_class AS (SELECT * FROM pg_class), \
                  pg_type AS (SELECT * FROM pg_class) \
             SELECT * FROM pg_type JOIN pg_catalog.pg_class ON true",
        )
        .unwrap();

        assert_eq!(tables.len(), 2);
        assert_eq!(tables[0].table, "pg_class");
        assert_eq!(tables[0].schema, None);
        assert_eq!(tables[1].schema.as_deref(), Some("pg_catalog"));
        assert_eq!(tables[1].table, "pg_class");

        let tables = referenced_tables(
            "SELECT * FROM (WITH pg_class AS (SELECT * FROM nation) \
                            SELECT * FROM pg_class) c JOIN pg_class ON true",
        )
        .unwrap();

        assert_eq!(tables.len(), 2);
        assert_eq!(tables[0].table, "nation");
        assert_eq!(tables[1].table, "pg_class");

        let tables = referenced_tables(
            "WITH RECURSIVE pg_class(n) AS (SELECT 1 UNION ALL \
             SELECT n + 1 FROM pg_class WHERE n < 2) SELECT * FROM pg_class",
        )
        .unwrap();

        assert!(tables.is_empty());
    }

    #[test]
    fn routing_accepts_driver_like_syntax_without_changing_execution() {
        let sql = "SELECT * FROM information_schema.tables WHERE table_name ~~ 'n%' ESCAPE '\\'";
        let tables = referenced_tables(sql).unwrap();

        assert_eq!(tables[0].table, "tables");
        assert!(parse(sql).is_err());
    }

    #[test]
    fn referenced_tables_reject_invalid_or_multiple_statements() {
        for sql in [
            "",
            "/* SELECT */",
            "/* unclosed SELECT",
            "\"SELECT\" * FROM pg_catalog.pg_class",
            "'SELECT' FROM pg_catalog.pg_class",
            "SELECT 'broken",
            "SELECT * FROM",
            "SELECT 1; SELECT version()",
        ] {
            assert!(referenced_tables(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn qualified_names_exclude_comments_and_literals() {
        let sql =
            "SELECT 'information_schema.tables' FROM \"system\" . /* secret */ runtime.queries";
        assert_eq!(
            qualified_names(sql)
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["SELECT", "FROM", "system.runtime.queries"]
        );
        assert!(qualified_names("SELECT 'broken").is_err());
    }

    #[test]
    fn dollar_placeholders_are_found_with_their_numbers() {
        assert_eq!(
            placeholder_numbers("SELECT $1, $10 FROM t WHERE a = $2"),
            vec![
                ("$1".to_string(), 1),
                ("$10".to_string(), 10),
                ("$2".to_string(), 2)
            ]
        );
    }

    #[test]
    fn dollar_placeholders_skip_quoted_text_and_comments() {
        let sql = "SELECT '$1', 'it''s $2', E'\\' $3', \"$4\", `$5`, $$ $6 $$, $q$ $7 $q$, \
                   a$8 -- $9\n /* $10 /* $11 */ */ + $12";
        assert_eq!(placeholder_numbers(sql), vec![("$12".to_string(), 12)]);
    }

    #[test]
    fn dollar_placeholders_locate_multibyte_and_multiline_text() {
        let sql = "SELECT 'é漢', $1\n  ,\t$2";
        assert_eq!(
            placeholder_numbers(sql),
            vec![("$1".to_string(), 1), ("$2".to_string(), 2)]
        );
    }

    #[test]
    fn dollar_placeholders_reject_sql_that_does_not_tokenize() {
        assert!(dollar_placeholders("SELECT 'unterminated $1").is_err());
    }

    // -- Regex operators --

    fn regexp_like_args(e: &Expr) -> &[FunctionArg] {
        match e {
            Expr::Function { name, args, .. } if name == "regexp_like" => args,
            other => panic!("expected regexp_like, got {other:?}"),
        }
    }

    #[test]
    fn regex_operators_lower_to_regexp_like() {
        // `~` -> regexp_like(a, p)
        let e = first_projection("SELECT a ~ 'x' FROM t");
        let args = regexp_like_args(&e);
        assert_eq!(args.len(), 2);
        assert!(matches!(
            &args[1],
            FunctionArg::Unnamed(Expr::Literal { value: ScalarValue::Utf8(s), .. }) if s == "x"
        ));

        // `~*` with a literal folds the (?i) prefix into the literal.
        let e = first_projection("SELECT a ~* 'x' FROM t");
        assert!(matches!(
            &regexp_like_args(&e)[1],
            FunctionArg::Unnamed(Expr::Literal { value: ScalarValue::Utf8(s), .. }) if s == "(?i)x"
        ));

        // `!~` -> NOT regexp_like(..)
        let e = first_projection("SELECT a !~ 'x' FROM t");
        let Expr::UnaryOp { op, expr, .. } = &e else {
            panic!("expected NOT, got {e:?}");
        };
        assert_eq!(*op, UnaryOp::Not);
        regexp_like_args(expr);

        // `!~*` with a non-literal pattern uses CONCAT('(?i)', p).
        let e = first_projection("SELECT a !~* b FROM t");
        let Expr::UnaryOp { expr, .. } = &e else {
            panic!("expected NOT, got {e:?}");
        };
        let args = regexp_like_args(expr);
        match &args[1] {
            FunctionArg::Unnamed(Expr::Function { name, args, .. }) => {
                assert_eq!(name, "CONCAT");
                assert!(matches!(
                    &args[0],
                    FunctionArg::Unnamed(Expr::Literal { value: ScalarValue::Utf8(s), .. }) if s == "(?i)"
                ));
            }
            other => panic!("expected CONCAT, got {other:?}"),
        }
    }

    #[test]
    fn regex_operator_rejects_invalid_constant_pattern() {
        let err = parse("SELECT a ~ '(' FROM t").unwrap_err().to_string();
        assert!(err.contains("invalid regular expression in ~"), "{err}");
    }

    #[test]
    fn interval_string_forms() {
        for (sql, value, unit) in [
            ("SELECT INTERVAL '1 day'", 1, IntervalUnit::Day),
            ("SELECT INTERVAL '-30 year'", -30, IntervalUnit::Year),
            ("SELECT INTERVAL '2 months'", 2, IntervalUnit::Month),
            ("SELECT INTERVAL '-1 months'", -1, IntervalUnit::Month),
            ("SELECT INTERVAL '3 quarters'", 3, IntervalUnit::Quarter),
            ("SELECT INTERVAL '1 week'", 1, IntervalUnit::Week),
            ("SELECT INTERVAL '2 hours'", 2, IntervalUnit::Hour),
            ("SELECT INTERVAL '5 minute'", 5, IntervalUnit::Minute),
            ("SELECT INTERVAL '7 seconds'", 7, IntervalUnit::Second),
            ("SELECT INTERVAL '1' DAY", 1, IntervalUnit::Day),
            ("SELECT INTERVAL '3' MONTH", 3, IntervalUnit::Month),
            ("SELECT INTERVAL '-2' HOUR", -2, IntervalUnit::Hour),
        ] {
            match first_projection(sql) {
                Expr::Interval {
                    value: v, unit: u, ..
                } => assert_eq!((v, u), (value, unit), "{sql}"),
                other => panic!("{sql}: expected Interval, got {other:?}"),
            }
        }
        for sql in [
            "SELECT INTERVAL '1 day 2 hours'",
            "SELECT INTERVAL '1 fortnight'",
            "SELECT INTERVAL 'x day'",
        ] {
            match parse(sql) {
                Err(ParseError::UnsupportedFeature(msg)) => {
                    assert!(msg.contains("interval"), "{sql}: {msg}")
                }
                other => panic!("{sql}: expected UnsupportedFeature, got {other:?}"),
            }
        }
    }

    #[test]
    fn date_literal_interval_string_still_folds() {
        // 2000-02-29 is day 11016: month ends clamp.
        for (sql, days) in [
            ("SELECT DATE '2000-01-31' + INTERVAL '1 month'", 11016),
            ("SELECT DATE '2000-01-31' + INTERVAL '1' MONTH", 11016),
            ("SELECT DATE '2000-03-31' - INTERVAL '1 month'", 11016),
            ("SELECT DATE '2000-03-31' + INTERVAL '-1 months'", 11016),
            ("SELECT DATE '2000-03-01' - INTERVAL '1 day'", 11016),
            ("SELECT DATE '2000-03-07' - INTERVAL '1 week'", 11016),
            ("SELECT DATE '1999-11-30' + INTERVAL '1 quarter'", 11016),
            ("SELECT INTERVAL '1 year' + DATE '1999-02-28'", 11016 - 1),
        ] {
            match first_projection(sql) {
                Expr::Literal {
                    value: ScalarValue::Date32(d),
                    ..
                } => assert_eq!(d, days, "{sql}"),
                other => panic!("{sql}: expected Date32 literal, got {other:?}"),
            }
        }
    }

    // -- COPY ... TO --

    #[test]
    fn parse_copy_query_to_a_file_with_options() {
        let stmt = parse(
            "COPY (SELECT a FROM t) TO 's3://b/x.csv' (FORMAT CSV, HEADER false, DELIMITER ';')",
        )
        .unwrap();
        let Statement::CopyTo {
            query,
            path,
            options,
            ..
        } = stmt
        else {
            panic!("expected CopyTo, got {stmt:?}");
        };
        assert_eq!(path, "s3://b/x.csv");
        assert_eq!(
            options,
            CopyOptions {
                format: Some("csv".to_string()),
                header: Some(false),
                delimiter: Some(';'),
            }
        );
        assert_eq!(select_body(&query).projection.len(), 1);
    }

    #[test]
    fn parse_copy_table_reads_its_columns() {
        let Statement::CopyTo { query, options, .. } =
            parse("COPY s.t (a, b) TO 'x.parquet'").unwrap()
        else {
            panic!("expected CopyTo");
        };
        assert_eq!(options, CopyOptions::default());
        let body = select_body(&query);
        assert_eq!(body.projection.len(), 2);
        assert_eq!(body.from.len(), 1);
    }

    #[test]
    fn copy_from_stdout_and_other_options_are_refused() {
        for (sql, expected) in [
            ("COPY t FROM 'x.csv'", "INSERT INTO"),
            ("COPY t TO STDOUT", "file path"),
            ("COPY t TO 'x.csv' (FREEZE)", "FORMAT, HEADER and DELIMITER"),
        ] {
            let err = parse(sql).unwrap_err().to_string();
            assert!(err.contains(expected), "{sql}: {err}");
        }
    }

    /// The set operation at the top of `sql`'s query body.
    fn set_operator(sql: &str) -> ast::SetOperator {
        let Statement::Query { query, .. } = parse(sql).unwrap() else {
            panic!("expected a query: {sql}");
        };
        match query.body {
            ast::QueryBody::SetOperation { op, .. } => op,
            other => panic!("expected a set operation: {other:?}"),
        }
    }

    /// INTERSECT ALL and EXCEPT ALL keep duplicates (`min(m, n)` and
    /// `max(m - n, 0)` copies), which is not implemented: they are refused
    /// rather than run as INTERSECT and EXCEPT, also inside a subquery or
    /// a CTE.
    #[test]
    fn intersect_all_and_except_all_are_refused() {
        for (sql, named) in [
            (
                "SELECT a FROM t INTERSECT ALL SELECT a FROM u",
                "INTERSECT ALL",
            ),
            ("SELECT a FROM t EXCEPT ALL SELECT a FROM u", "EXCEPT ALL"),
            (
                "SELECT * FROM (SELECT a FROM t EXCEPT ALL SELECT a FROM u) s",
                "EXCEPT ALL",
            ),
            (
                "WITH c AS (SELECT a FROM t INTERSECT ALL SELECT a FROM u) SELECT * FROM c",
                "INTERSECT ALL",
            ),
            (
                "SELECT a FROM t UNION ALL (SELECT a FROM u INTERSECT ALL SELECT a FROM v)",
                "INTERSECT ALL",
            ),
            // MINUS is EXCEPT; ALL BY NAME keeps duplicates too.
            ("SELECT a FROM t MINUS ALL SELECT a FROM u", "MINUS ALL"),
            (
                "SELECT a FROM t INTERSECT ALL BY NAME SELECT a FROM u",
                "INTERSECT ALL",
            ),
            (
                "SELECT a FROM t EXCEPT ALL BY NAME SELECT a FROM u",
                "EXCEPT ALL",
            ),
        ] {
            match parse(sql) {
                Err(ParseError::UnsupportedFeature(message)) => {
                    assert!(message.contains(named), "{sql}: {message}")
                }
                other => panic!("{sql}: expected an unsupported-feature error, got {other:?}"),
            }
        }
    }

    /// BY NAME matches the two sides' columns by name, which is not
    /// implemented: every BY NAME form of every set operation is refused
    /// rather than run by position (UNION ALL BY NAME also dropped ALL).
    #[test]
    fn by_name_set_operations_are_refused() {
        for (sql, named) in [
            (
                "SELECT a, b FROM t UNION BY NAME SELECT b, a FROM u",
                "UNION BY NAME",
            ),
            (
                "SELECT a, b FROM t UNION ALL BY NAME SELECT b, a FROM u",
                "UNION ALL BY NAME",
            ),
            (
                "SELECT a, b FROM t UNION DISTINCT BY NAME SELECT b, a FROM u",
                "UNION DISTINCT BY NAME",
            ),
            (
                "SELECT a, b FROM t INTERSECT BY NAME SELECT b, a FROM u",
                "INTERSECT BY NAME",
            ),
            (
                "SELECT a, b FROM t EXCEPT DISTINCT BY NAME SELECT b, a FROM u",
                "EXCEPT DISTINCT BY NAME",
            ),
            (
                "SELECT a, b FROM t MINUS BY NAME SELECT b, a FROM u",
                "MINUS BY NAME",
            ),
            (
                "SELECT * FROM (SELECT a FROM t UNION ALL BY NAME SELECT a FROM u) s",
                "UNION ALL BY NAME",
            ),
            (
                "WITH c AS (SELECT a FROM t UNION BY NAME SELECT a FROM u) SELECT * FROM c",
                "UNION BY NAME",
            ),
        ] {
            match parse(sql) {
                Err(ParseError::UnsupportedFeature(message)) => {
                    assert!(message.contains(named), "{sql}: {message}")
                }
                other => panic!("{sql}: expected an unsupported-feature error, got {other:?}"),
            }
        }
    }

    /// Without ALL, or with an explicit DISTINCT, they parse as before, and
    /// UNION ALL is untouched.
    #[test]
    fn distinct_set_operations_still_parse() {
        for (sql, op) in [
            (
                "SELECT a FROM t INTERSECT SELECT a FROM u",
                ast::SetOperator::Intersect,
            ),
            (
                "SELECT a FROM t INTERSECT DISTINCT SELECT a FROM u",
                ast::SetOperator::Intersect,
            ),
            (
                "SELECT a FROM t EXCEPT SELECT a FROM u",
                ast::SetOperator::Except,
            ),
            (
                "SELECT a FROM t EXCEPT DISTINCT SELECT a FROM u",
                ast::SetOperator::Except,
            ),
            (
                "SELECT a FROM t UNION ALL SELECT a FROM u",
                ast::SetOperator::UnionAll,
            ),
            (
                "SELECT a FROM t UNION SELECT a FROM u",
                ast::SetOperator::Union,
            ),
            (
                "SELECT a FROM t UNION DISTINCT SELECT a FROM u",
                ast::SetOperator::Union,
            ),
        ] {
            assert_eq!(set_operator(sql), op, "{sql}");
        }
    }

    /// A chain of thousands of set operations converts without recursing
    /// once per branch (#533), keeping each operator and the branch order.
    #[test]
    fn long_set_operation_chains_convert() {
        let n = 5000;
        let sql = (0..n)
            .map(|i| format!("SELECT {i}"))
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        let Statement::Query { query, .. } = parse(&sql).unwrap() else {
            panic!("expected a query");
        };
        // Left-deep: walk the left spine, collecting right operands.
        let mut branches = 1;
        let mut body = &query.body;
        while let ast::QueryBody::SetOperation { op, left, right } = body {
            assert_eq!(*op, ast::SetOperator::UnionAll);
            assert!(matches!(**right, ast::QueryBody::Select(_)));
            branches += 1;
            body = left;
        }
        assert_eq!(branches, n);
        // The innermost branch is the first one.
        let ast::QueryBody::Select(first) = body else {
            panic!("expected a SELECT");
        };
        assert_eq!(first.projection.len(), 1);

        // The first unsupported operator still fails the conversion.
        let sql = format!("{sql} INTERSECT ALL SELECT 1");
        assert!(parse(&sql)
            .unwrap_err()
            .to_string()
            .contains("INTERSECT ALL"));
    }
}
