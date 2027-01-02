//! Trino syntax that sqlparser knows by another name: `TABLE t`, which is
//! `SELECT * FROM t`, and the type `ARRAY(T)`, which is `ARRAY<T>` there. The
//! tokens are replaced before it parses them.

use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, TokenWithSpan};

fn keyword(token: &Token) -> Option<Keyword> {
    match token {
        Token::Word(word) if word.quote_style.is_none() => Some(word.keyword),
        _ => None,
    }
}

/// The tokens of `tokens` that are not spaces or comments, by place.
fn words(tokens: &[TokenWithSpan]) -> Vec<usize> {
    let word = |&i: &usize| !matches!(tokens[i].token, Token::Whitespace(_));
    (0..tokens.len()).filter(word).collect()
}

/// Whether a query may start after `before`.
fn starts_query(before: Option<&Token>) -> bool {
    use Keyword::{ALL, AS, DISTINCT, EXCEPT, EXPLAIN, INTERSECT, UNION};
    match before {
        None | Some(Token::LParen) => true,
        Some(token) => matches!(
            keyword(token),
            Some(ALL | AS | DISTINCT | EXCEPT | EXPLAIN | INTERSECT | UNION)
        ),
    }
}

/// Whether the name of a table starts at `name` and a query may end, or go on,
/// after it. `AS table FROM t` and a column `(table varchar, ...)` are not
/// queries.
fn names_table(tokens: &[TokenWithSpan], name: &[usize]) -> bool {
    let token = |i: usize| name.get(i).map(|&i| &tokens[i].token);
    let mut at = 0;
    while matches!(token(at), Some(Token::Word(_))) {
        if token(at + 1) != Some(&Token::Period) {
            use Keyword::{EXCEPT, FETCH, INTERSECT, LIMIT, OFFSET, ORDER, UNION};
            return match token(at + 1) {
                None | Some(Token::RParen | Token::SemiColon) => true,
                Some(token) => matches!(
                    keyword(token),
                    Some(EXCEPT | FETCH | INTERSECT | LIMIT | OFFSET | ORDER | UNION)
                ),
            };
        }
        at += 2;
    }
    false
}

pub(crate) fn rewrite(mut tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &TokenWithSpan, k: Keyword| keyword(&token.token) == Some(k);
    let candidate = |t: &TokenWithSpan| is(t, Keyword::TABLE) || is(t, Keyword::ARRAY);
    if !tokens.iter().any(candidate) {
        return tokens;
    }
    let words = words(&tokens);
    let token =
        |tokens: &[TokenWithSpan], word: usize| words.get(word).map(|&i| tokens[i].token.clone());
    let mut queries = Vec::new();
    for word in 0..words.len() {
        let next = token(&tokens, word + 1);
        if is(&tokens[words[word]], Keyword::TABLE) {
            let before = word.checked_sub(1).and_then(|w| token(&tokens, w));
            if starts_query(before.as_ref()) && names_table(&tokens, &words[word + 1..]) {
                queries.push(words[word]);
            }
        } else if is(&tokens[words[word]], Keyword::ARRAY) && next == Some(Token::LParen) {
            // `ARRAY(SELECT ...)` is an array of a query's rows.
            let inner = token(&tokens, word + 2).as_ref().and_then(keyword);
            use Keyword::{SELECT, TABLE, VALUES, WITH};
            if matches!(inner, None | Some(SELECT | TABLE | VALUES | WITH)) {
                continue;
            }
            let mut depth = 0usize;
            let close = (word + 1..words.len()).find(|&w| {
                match tokens[words[w]].token {
                    Token::LParen => depth += 1,
                    Token::RParen => depth -= 1,
                    _ => {}
                }
                depth == 0
            });
            if let Some(close) = close {
                tokens[words[word + 1]].token = Token::Lt;
                tokens[words[close]].token = Token::Gt;
            }
        }
    }
    for at in queries.into_iter().rev() {
        let span = tokens[at].span;
        let replacement = [
            Token::make_keyword("SELECT"),
            Token::Mul,
            Token::make_keyword("FROM"),
        ];
        let replacement = replacement.map(|token| TokenWithSpan { token, span });
        tokens.splice(at..=at, replacement);
    }
    tokens
}

#[cfg(test)]
mod tests {
    use crate::parse;

    fn same(written: &str, meant: &str) {
        let text = |sql: &str| parse(sql).unwrap().to_string();
        assert_eq!(text(written), text(meant));
    }

    #[test]
    fn table_is_a_query() {
        same("TABLE t", "SELECT * FROM t");
        same(
            "TABLE t ORDER BY a LIMIT 1;",
            "SELECT * FROM t ORDER BY a LIMIT 1",
        );
        same(
            "SELECT 1 UNION ALL TABLE c.s.\"T\"",
            "SELECT 1 UNION ALL SELECT * FROM c.s.\"T\"",
        );
        same(
            "WITH c AS (TABLE t) SELECT a FROM c WHERE a IN (TABLE u)",
            "WITH c AS (SELECT * FROM t) SELECT a FROM c WHERE a IN (SELECT * FROM u)",
        );
        same(
            "CREATE TABLE a AS TABLE b",
            "CREATE TABLE a AS SELECT * FROM b",
        );
        same("SELECT 1 AS table FROM t", "SELECT 1 AS \"table\" FROM t");
    }

    #[test]
    fn array_types_as_in_trino() {
        same(
            "SELECT CAST(a AS ARRAY(VARCHAR(3))), TRY_CAST(a AS array<decimal(5, 2)>)",
            "SELECT a::varchar(3)[], TRY_CAST(a AS decimal(5, 2)[])",
        );
        assert!(parse("SELECT ARRAY(SELECT a FROM t)").is_err());
    }
}
