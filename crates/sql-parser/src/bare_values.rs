//! `VALUES 1, 2`: rows of one column without parentheses, as Trino has them.
//!
//! sqlparser wants parentheses around every row, so they are added to the
//! tokens ([`with_parentheses`]) of a statement that it cannot parse. The
//! parentheses of a subquery are its own: `VALUES (SELECT 1)` lacks a pair.
//!
//! In an expression sqlparser knows `(SELECT ...)` only, so `(VALUES 1)` is
//! made `(SELECT * FROM (VALUES 1))` there ([`as_subqueries`]).

use sqlparser::ast::Expr;
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Span, Token, TokenWithSpan};

fn keyword(token: &TokenWithSpan) -> Keyword {
    match &token.token {
        Token::Word(word) if word.quote_style.is_none() => word.keyword,
        _ => Keyword::NoKeyword,
    }
}

/// The first token from `at` on that is not a space or a comment.
fn skip_spaces(tokens: &[TokenWithSpan], at: usize) -> usize {
    let spaces = tokens[at..]
        .iter()
        .take_while(|t| matches!(t.token, Token::Whitespace(_)));
    at + spaces.count()
}

/// Where the parenthesis that opens at `open` closes.
fn closing(tokens: &[TokenWithSpan], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (i, token) in tokens.iter().enumerate().skip(open) {
        match token.token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

/// Whether the list after the `VALUES` at `values` may have a row without
/// parentheses. Not when it is a list of rows in parentheses that ends with
/// the statement or a subquery.
fn may_be_bare(tokens: &[TokenWithSpan], values: usize) -> bool {
    let mut row = skip_spaces(tokens, values + 1);
    loop {
        let Some(Token::LParen) = tokens.get(row).map(|t| &t.token) else {
            return true;
        };
        let inner = tokens.get(skip_spaces(tokens, row + 1)).map(keyword);
        if matches!(inner, Some(Keyword::SELECT | Keyword::WITH)) {
            return true;
        }
        let Some(close) = closing(tokens, row) else {
            return false;
        };
        let next = skip_spaces(tokens, close + 1);
        match tokens.get(next).map(|t| &t.token) {
            Some(Token::Comma) => row = skip_spaces(tokens, next + 1),
            None | Some(Token::EOF | Token::SemiColon | Token::RParen) => return false,
            Some(_) => return true,
        }
    }
}

/// `tokens` with every `(VALUES ...)` in an expression as a `SELECT`. What
/// follows `VALUES` tells it from a column of that name.
pub(crate) fn as_subqueries(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    for open in (0..tokens.len()).rev() {
        if tokens[open].token != Token::LParen {
            continue;
        }
        let values = skip_spaces(&tokens, open + 1);
        if tokens.get(values).map(keyword) != Some(Keyword::VALUES) {
            continue;
        }
        let first = tokens.get(skip_spaces(&tokens, values + 1));
        let is_list = first.is_some_and(|t| match &t.token {
            Token::LParen | Token::Number(..) | Token::SingleQuotedString(_) => true,
            Token::Word(_) => !matches!(
                keyword(t),
                Keyword::AND
                    | Keyword::OR
                    | Keyword::IS
                    | Keyword::IN
                    | Keyword::NOT
                    | Keyword::LIKE
                    | Keyword::ILIKE
                    | Keyword::BETWEEN
                    | Keyword::AS
                    | Keyword::ORDER
                    | Keyword::UNION
                    | Keyword::INTERSECT
                    | Keyword::EXCEPT
            ),
            _ => false,
        });
        let before = tokens[..open]
            .iter()
            .rfind(|t| !matches!(t.token, Token::Whitespace(_)));
        // A query is expected after these, and a CTE can refer to itself.
        let query = before.is_none_or(|t| {
            matches!(
                keyword(t),
                Keyword::FROM
                    | Keyword::JOIN
                    | Keyword::IN
                    | Keyword::AS
                    | Keyword::MATERIALIZED
                    | Keyword::LATERAL
                    | Keyword::UNION
                    | Keyword::INTERSECT
                    | Keyword::EXCEPT
                    | Keyword::EXPLAIN
            )
        });
        let Some(close) = closing(&tokens, open).filter(|_| is_list && !query) else {
            continue;
        };
        let at = |place| move |token| TokenWithSpan::new(token, Span::new(place, place));
        let end = tokens[close].span.start;
        tokens.insert(close, at(end)(Token::RParen));
        let start = tokens[values].span.start;
        let select = [
            Token::make_keyword("SELECT"),
            Token::Mul,
            Token::make_keyword("FROM"),
            Token::LParen,
        ];
        tokens.splice(values..values, select.map(at(start)));
    }
    tokens
}

/// Whether [`with_parentheses`] could change `tokens`.
pub(crate) fn may_have(tokens: &[TokenWithSpan]) -> bool {
    (0..tokens.len()).any(|i| keyword(&tokens[i]) == Keyword::VALUES && may_be_bare(tokens, i))
}

/// `tokens` with parentheses around the rows of `VALUES` that have none, or
/// `None` if there are no such rows.
pub(crate) fn with_parentheses(mut tokens: Vec<TokenWithSpan>) -> Option<Vec<TokenWithSpan>> {
    let mut changed = false;
    // From the last one, so that a list inside a row comes before that row.
    for values in (0..tokens.len()).rev() {
        if keyword(&tokens[values]) != Keyword::VALUES || !may_be_bare(&tokens, values) {
            continue;
        }
        let first = values + 1;
        let rows = bare_rows(&tokens[first..]).unwrap_or_default();
        for (start, end) in rows.into_iter().rev() {
            let (start, end) = (first + start, first + end);
            let (from, to) = (tokens[start].span.start, tokens[end - 1].span.end);
            tokens.insert(end, TokenWithSpan::new(Token::RParen, Span::new(to, to)));
            tokens.insert(
                start,
                TokenWithSpan::new(Token::LParen, Span::new(from, from)),
            );
            changed = true;
        }
    }
    changed.then_some(tokens)
}

/// The rows without parentheses of the list that `tokens` start with, each as
/// its first token and the one after its last. `None` if it is no list of
/// expressions.
fn bare_rows(tokens: &[TokenWithSpan]) -> Option<Vec<(usize, usize)>> {
    let mut parser = Parser::new(&GenericDialect {})
        .with_recursion_limit(crate::nesting::PARSER_RECURSION)
        .with_tokens_with_locations(tokens.to_vec());
    let mut rows = Vec::new();
    loop {
        let start = skip_spaces(tokens, parser.index());
        let expr = parser.parse_expr().ok()?;
        let end = parser.index();
        let row = match tokens[start].token {
            Token::LParen => {
                closing(tokens, start) == Some(end - 1) && !matches!(expr, Expr::Subquery(_))
            }
            _ => keyword(&tokens[start]) == Keyword::ROW,
        };
        if !row {
            rows.push((start, end));
        }
        if !parser.consume_token(&Token::Comma) {
            return Some(rows);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::parse;

    /// Parsed without the positions in the text.
    fn parsed(sql: &str) -> String {
        let statement = parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let text = format!("{statement:?}");
        let mut out = String::new();
        let mut rest = text.as_str();
        while let Some(at) = rest.find("Span(") {
            out.push_str(&rest[..at]);
            let span = &rest[at..];
            let mut depth = 0;
            let end = span.find(|c| {
                depth += i32::from(c == '(') - i32::from(c == ')');
                c == ')' && depth == 0
            });
            rest = &span[end.unwrap() + 1..];
        }
        out + rest
    }

    #[test]
    fn a_row_of_one_column_needs_no_parentheses() {
        for (bare, rows) in [
            ("VALUES 1, 2", "VALUES (1), (2)"),
            ("values 1", "VALUES (1)"),
            ("VALUES (1), 2 + 3, (4)", "VALUES (1), (2 + 3), (4)"),
            (
                "VALUES 1, (2), 3 ORDER BY 1 LIMIT 2",
                "VALUES (1), (2), (3) ORDER BY 1 LIMIT 2",
            ),
            (
                "VALUES f(1, 2), -x /* , */, 'a,b'",
                "VALUES (f(1, 2)), (-x), ('a,b')",
            ),
            ("VALUES ARRAY[1, 2], NULL", "VALUES (ARRAY[1, 2]), (NULL)"),
            (
                "SELECT * FROM (VALUES 1, 2) AS v(x)",
                "SELECT * FROM (VALUES (1), (2)) AS v(x)",
            ),
            (
                "WITH v(x) AS (VALUES 1, 2) SELECT x FROM v UNION ALL VALUES 3",
                "WITH v(x) AS (VALUES (1), (2)) SELECT x FROM v UNION ALL VALUES (3)",
            ),
            (
                "SELECT 1 WHERE 1 IN (VALUES 1, 2)",
                "SELECT 1 WHERE 1 IN (VALUES (1), (2))",
            ),
            ("INSERT INTO t VALUES 1, 2", "INSERT INTO t VALUES (1), (2)"),
            ("INSERT INTO t (a) VALUES 1", "INSERT INTO t (a) VALUES (1)"),
            (
                "VALUES (SELECT max(x) FROM (VALUES 1, 2) AS v(x)), 5",
                "VALUES ((SELECT max(x) FROM (VALUES (1), (2)) AS v(x))), (5)",
            ),
            ("VALUES 1, 2;", "VALUES (1), (2)"),
        ] {
            assert_eq!(parsed(bare), parsed(rows), "{bare}");
        }
    }

    #[test]
    fn a_list_in_parentheses_is_a_subquery() {
        for (values, select) in [
            (
                "SELECT (VALUES 3), (VALUES (4)) FROM t",
                "SELECT (SELECT * FROM (VALUES (3))), (SELECT * FROM (VALUES (4))) FROM t",
            ),
            (
                "SELECT 1 WHERE EXISTS (VALUES 1, 2) AND 1 > ALL (VALUES 'a', x)",
                "SELECT 1 WHERE EXISTS (SELECT * FROM (VALUES (1), (2))) \
                 AND 1 > ALL (SELECT * FROM (VALUES ('a'), (x)))",
            ),
        ] {
            assert_eq!(parsed(values), parsed(select), "{values}");
        }
    }

    #[test]
    fn an_expression_may_start_with_a_parenthesis() {
        assert_eq!(
            parsed("VALUES ((1) + (2)), (3)"),
            parsed("VALUES (1) + (2), 3")
        );
    }

    #[test]
    fn values_stays_a_name_where_it_was_one() {
        for sql in [
            "SELECT \"values\" FROM t",
            "SELECT (values - 1) FROM t",
            "SELECT (values -1) FROM t WHERE values > 1",
            "SELECT 1 FROM t WHERE (values IS NULL) OR (values)",
        ] {
            let text = parsed(sql);
            assert!(!text.contains("_col0"), "{sql}: {text}");
        }
    }

    #[test]
    fn what_is_wrong_stays_wrong() {
        for sql in [
            "VALUES",
            "VALUES 1,",
            "VALUES 1 2",
            "VALUES (1, 2), 3",
            "VALUES (1",
            "SELECT * FROM (VALUES 1, 2",
            "VALUES 1, 2 FROM",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
        // The place of an error is one of the text as it was written.
        let error = parse("VALUES 1, 2 LIMIT 1 2").unwrap_err().to_string();
        assert!(error.contains("Column: 21"), "{error}");
    }
}
