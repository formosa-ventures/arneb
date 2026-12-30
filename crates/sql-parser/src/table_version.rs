//! `FROM t FOR VERSION AS OF ...` and `FROM t FOR TIMESTAMP AS OF ...`, the
//! syntax Trino has for reading a past state of a table.
//!
//! sqlparser knows neither. The clauses are taken out of the tokens before it
//! parses them ([`take`]), and put on the tables they followed afterwards
//! ([`attach`]).

use std::collections::HashMap;
use std::ops::ControlFlow;

use sqlparser::ast as sp;
use sqlparser::ast::{VisitMut, VisitorMut};
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Location, Token, TokenWithSpan};

use arneb_common::error::ParseError;

/// The clauses of a statement, by where the token before each one ends.
pub(crate) type Versions = HashMap<Location, sp::TableVersion>;

fn starts_at(tokens: &[TokenWithSpan]) -> bool {
    let mut words = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .map(|t| match &t.token {
            Token::Word(w) if w.quote_style.is_none() => w.keyword,
            _ => Keyword::NoKeyword,
        });
    words.next() == Some(Keyword::FOR)
        && matches!(words.next(), Some(Keyword::VERSION | Keyword::TIMESTAMP))
        && words.next() == Some(Keyword::AS)
        && words.next() == Some(Keyword::OF)
}

/// `tokens` without the version clauses, and those clauses.
pub(crate) fn take(
    tokens: Vec<TokenWithSpan>,
) -> Result<(Vec<TokenWithSpan>, Versions), ParserError> {
    let mut versions = Versions::new();
    if !(0..tokens.len()).any(|i| starts_at(&tokens[i..])) {
        return Ok((tokens, versions));
    }
    let mut rest = Vec::with_capacity(tokens.len());
    let mut parser = Parser::new(&GenericDialect {})
        .with_recursion_limit(crate::nesting::PARSER_RECURSION)
        .with_tokens_with_locations(tokens);
    let mut before = Location::empty();
    loop {
        let version =
            if parser.parse_keywords(&[Keyword::FOR, Keyword::VERSION, Keyword::AS, Keyword::OF]) {
                sp::TableVersion::VersionAsOf(parser.parse_expr()?)
            } else if parser.parse_keywords(&[
                Keyword::FOR,
                Keyword::TIMESTAMP,
                Keyword::AS,
                Keyword::OF,
            ]) {
                sp::TableVersion::TimestampAsOf(parser.parse_expr()?)
            } else {
                let Some(token) = parser.next_token_no_skip() else {
                    return Ok((rest, versions));
                };
                if !matches!(token.token, Token::Whitespace(_)) {
                    before = token.span.end;
                }
                rest.push(token.clone());
                continue;
            };
        // A second clause would follow the same token.
        if versions.insert(before, version).is_some() {
            return Err(ParserError::ParserError(
                "a table takes one FOR VERSION or FOR TIMESTAMP clause".to_string(),
            ));
        }
    }
}

/// Puts each clause on the table whose name it followed.
pub(crate) fn attach(
    statement: &mut sp::Statement,
    mut versions: Versions,
) -> Result<(), ParseError> {
    if versions.is_empty() {
        return Ok(());
    }

    struct Attach<'a>(&'a mut Versions);

    impl VisitorMut for Attach<'_> {
        type Break = ();

        fn pre_visit_table_factor(&mut self, factor: &mut sp::TableFactor) -> ControlFlow<()> {
            if let sp::TableFactor::Table { name, version, .. } = factor {
                if let Some(sp::ObjectNamePart::Identifier(last)) = name.0.last() {
                    if let Some(found) = self.0.remove(&last.span.end) {
                        *version = Some(found);
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }

    let _ = statement.visit(&mut Attach(&mut versions));
    match versions.keys().min() {
        None => Ok(()),
        Some(at) => Err(ParseError::InvalidSyntax(format!(
            "FOR VERSION AS OF and FOR TIMESTAMP AS OF must directly follow a table name in FROM, \
             before its alias{at}"
        ))),
    }
}

/// `query` as SQL that [`crate::parse`] reads back. sqlparser writes a version
/// behind the table's alias, and without `FOR`.
pub(crate) fn to_sql(mut query: sp::Query) -> String {
    struct Spell;

    impl VisitorMut for Spell {
        type Break = ();

        fn pre_visit_table_factor(&mut self, factor: &mut sp::TableFactor) -> ControlFlow<()> {
            let sp::TableFactor::Table { name, version, .. } = factor else {
                return ControlFlow::Continue(());
            };
            let clause = match version.take() {
                Some(sp::TableVersion::VersionAsOf(e)) => format!("FOR VERSION AS OF {e}"),
                Some(sp::TableVersion::TimestampAsOf(e)) => format!("FOR TIMESTAMP AS OF {e}"),
                other => {
                    *version = other;
                    return ControlFlow::Continue(());
                }
            };
            if let Some(last) = name.0.last_mut() {
                // An identifier without quotes is written as it is.
                *last = sp::ObjectNamePart::Identifier(sp::Ident::new(format!("{last} {clause}")));
            }
            ControlFlow::Continue(())
        }
    }

    let _ = query.visit(&mut Spell);
    query.to_string()
}

#[cfg(test)]
mod tests {
    use crate::{parse, Expr, QueryBody, Statement, TableFactor, TableVersion};
    use arneb_common::error::ParseError;
    use arneb_common::types::ScalarValue;

    /// The `FROM` items of `sql`, joined ones included, as
    /// `(table, alias, version)`.
    fn tables(sql: &str) -> Vec<(String, Option<String>, Option<TableVersion>)> {
        let Statement::Query { query, .. } = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
        else {
            panic!("{sql}");
        };
        let QueryBody::Select(body) = query.body else {
            panic!("{sql}");
        };
        body.from
            .into_iter()
            .flat_map(|t| {
                std::iter::once(t.relation).chain(t.joins.into_iter().map(|j| j.relation))
            })
            .map(|f| match f {
                TableFactor::Table {
                    name,
                    alias,
                    version,
                    ..
                } => (name.to_string(), alias, version.map(|v| *v)),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    fn id(version: &Option<TableVersion>) -> i64 {
        match version {
            Some(TableVersion::Version(Expr::Literal {
                value: ScalarValue::Int64(id),
                ..
            })) => *id,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_version_belongs_to_the_table_before_it() {
        let found = tables(
            "SELECT * FROM t FOR VERSION AS OF 5 AS a JOIN s.t b ON a.x = b.x \
             LEFT JOIN c.s.t /* then */ for\n version as of 6 d ON d.x = a.x, u FOR VERSION AS OF 7 \
             WHERE a.x > 1",
        );
        assert_eq!(found.len(), 4);
        assert_eq!((found[0].1.as_deref(), id(&found[0].2)), (Some("a"), 5));
        assert_eq!((found[1].1.as_deref(), &found[1].2), (Some("b"), &None));
        assert_eq!((found[2].1.as_deref(), id(&found[2].2)), (Some("d"), 6));
        assert_eq!((found[3].1.as_deref(), id(&found[3].2)), (None, 7));
    }

    #[test]
    fn a_timestamp_is_an_expression() {
        let found = tables(
            "SELECT * FROM \"T\" FOR TIMESTAMP AS OF current_timestamp - INTERVAL '1' DAY AS x",
        );
        assert_eq!(found[0].1.as_deref(), Some("x"));
        assert!(matches!(
            found[0].2,
            Some(TableVersion::Timestamp(Expr::BinaryOp { .. }))
        ));
    }

    #[test]
    fn a_version_anywhere_else_is_an_error() {
        for sql in [
            "SELECT * FROM t a FOR VERSION AS OF 5",
            "SELECT * FROM (SELECT 1) FOR VERSION AS OF 5",
            "SELECT a FOR VERSION AS OF 5 FROM t",
            "SELECT * FROM t FOR VERSION AS OF 5 FOR VERSION AS OF 6",
            "SELECT * FROM t FOR VERSION AS OF",
            "SELECT * FROM read_parquet('x') FOR VERSION AS OF 5",
            "INSERT INTO t FOR VERSION AS OF 5 VALUES (1)",
            "DELETE FROM t FOR VERSION AS OF 5",
            "DELETE FROM t FOR VERSION AS OF 5 WHERE x = 1",
            "DROP TABLE t FOR VERSION AS OF 5",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
        let err = parse("SELECT * FROM 'x.parquet' FOR VERSION AS OF 5").unwrap_err();
        assert!(matches!(err, ParseError::UnsupportedFeature(_)), "{err}");
    }

    #[test]
    fn the_words_stay_usable_as_names() {
        assert_eq!(tables("SELECT version AS of FROM version")[0].2, None);
        assert_eq!(
            tables("SELECT 'FOR VERSION AS OF 5' FROM t")[0].2,
            None,
            "inside a string"
        );
    }

    #[test]
    fn a_view_keeps_its_versions() {
        let query = "SELECT * FROM t FOR VERSION AS OF 'v1' AS a JOIN (SELECT * FROM s.\"U\" FOR \
                     TIMESTAMP AS OF DATE '2026-01-01') AS b ON a.x = b.x";
        let Statement::CreateView { sql, .. } =
            parse(&format!("CREATE VIEW v AS {query}")).unwrap()
        else {
            panic!("not a view");
        };
        assert_eq!(sql, query);
        parse(&sql).unwrap();
    }

    #[test]
    fn a_table_with_a_version_is_still_referenced() {
        let found = crate::referenced_tables("SELECT * FROM s.t FOR VERSION AS OF 5 x, u").unwrap();
        let names: Vec<_> = found.iter().map(ToString::to_string).collect();
        assert_eq!(names, ["s.t", "u"]);
    }
}
