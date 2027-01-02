//! Number literals that sqlparser's generic dialect cuts in two.
//!
//! It reads `1_000` as `1` with the alias `_000`, `0b11` as `0` with the
//! alias `b11` and `12x` as `12` with the alias `x`, which gives a wrong
//! value without a message, and `0x1F` as a string of bytes. As in Trino and
//! PostgreSQL, the first two and `0x1F` are numbers, and a name cannot follow
//! a number without a space.

use arneb_common::error::ParseError;
use sqlparser::tokenizer::{Location, Span, Token, TokenWithSpan};

/// `tokens`, the tokens of `sql`, with each number literal as one token.
pub(crate) fn join(
    sql: &str,
    tokens: Vec<TokenWithSpan>,
) -> Result<Vec<TokenWithSpan>, ParseError> {
    if !(0..tokens.len()).any(|i| may_be_cut(&tokens, i)) {
        return Ok(tokens);
    }
    let mut source = Source {
        rest: sql,
        at: Location { line: 1, column: 1 },
    };
    let mut joined = Vec::with_capacity(tokens.len());
    // Where the last joined literal ends.
    let mut covered = source.at;
    for i in 0..tokens.len() {
        let token = &tokens[i];
        if token.span.start < covered {
            continue;
        }
        if may_be_cut(&tokens, i) {
            let text = source.skip_to(token.span.start);
            // Not `X'1F'`.
            if text.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
                let (number, len) = read_number(text)?;
                covered = Location {
                    line: token.span.start.line,
                    column: token.span.start.column + len as u64,
                };
                joined.push(TokenWithSpan {
                    token: Token::Number(number, false),
                    span: Span::new(token.span.start, covered),
                });
                continue;
            }
        }
        joined.push(token.clone());
    }
    Ok(joined)
}

/// Whether token `i` may be a part of a number literal, or is one that
/// sqlparser takes for bytes.
fn may_be_cut(tokens: &[TokenWithSpan], i: usize) -> bool {
    match &tokens[i].token {
        Token::HexStringLiteral(_) => true,
        Token::Number(..) => tokens.get(i + 1).is_some_and(|next| {
            next.span.start == tokens[i].span.end
                && matches!(&next.token, Token::Word(word) if word.quote_style.is_none())
        }),
        _ => false,
    }
}

/// What is left of the SQL text from a location on.
struct Source<'a> {
    rest: &'a str,
    at: Location,
}

impl<'a> Source<'a> {
    fn skip_to(&mut self, to: Location) -> &'a str {
        let mut chars = self.rest.chars();
        while self.at < to {
            match chars.next() {
                Some('\n') => {
                    self.at.line += 1;
                    self.at.column = 1;
                }
                Some(_) => self.at.column += 1,
                None => break,
            }
        }
        self.rest = chars.as_str();
        self.rest
    }
}

/// The number literal at the start of `text` as plain decimal digits, and
/// its length in `text`.
fn read_number(text: &str) -> Result<(String, usize), ParseError> {
    let bytes = text.as_bytes();
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || !b.is_ascii();
    let invalid = || {
        let end = bytes.iter().position(|b| !is_word(*b) && *b != b'.');
        ParseError::InvalidSyntax(format!(
            "invalid number literal: {} (a name cannot start with a digit or follow a number \
             without a space)",
            &text[..end.unwrap_or(text.len())]
        ))
    };
    let radix = match (bytes[0], bytes.get(1).map(u8::to_ascii_lowercase)) {
        (b'0', Some(b'x')) => Some(16),
        (b'0', Some(b'o')) => Some(8),
        (b'0', Some(b'b')) => Some(2),
        _ => None,
    };
    let (number, end) = if let Some(radix) = radix {
        // `0x_1F` is a number too.
        let start = 2 + usize::from(bytes.get(2) == Some(&b'_'));
        let (digits, end) = read_digits(bytes, start, radix);
        if digits.is_empty() {
            return Err(invalid());
        }
        let value = u128::from_str_radix(&digits, radix).map_err(|_| invalid())?;
        (value.to_string(), end)
    } else {
        let (mut number, mut end) = read_digits(bytes, 0, 10);
        if bytes.get(end) == Some(&b'.') {
            let (fraction, after) = read_digits(bytes, end + 1, 10);
            number.push('.');
            number.push_str(&fraction);
            end = after;
        }
        if bytes
            .get(end)
            .is_some_and(|b| b.eq_ignore_ascii_case(&b'e'))
        {
            let sign = bytes.get(end + 1).filter(|b| matches!(b, b'+' | b'-'));
            let (exponent, after) = read_digits(bytes, end + 1 + usize::from(sign.is_some()), 10);
            if exponent.is_empty() {
                return Err(invalid());
            }
            number.push('e');
            number.extend(sign.map(|b| char::from(*b)));
            number.push_str(&exponent);
            end = after;
        }
        (number, end)
    };
    if bytes.get(end).is_some_and(|b| is_word(*b)) {
        return Err(invalid());
    }
    Ok((number, end))
}

/// The digits from `start` on, without the single `_` that may stand between
/// two of them, and where they end.
fn read_digits(bytes: &[u8], start: usize, radix: u32) -> (String, usize) {
    let digit = |i: usize| {
        let c = char::from(*bytes.get(i)?);
        c.is_digit(radix).then_some(c)
    };
    let mut digits = String::new();
    let mut end = start;
    loop {
        if let Some(c) = digit(end) {
            digits.push(c);
            end += 1;
        } else if end > start && bytes.get(end) == Some(&b'_') && digit(end + 1).is_some() {
            end += 1;
        } else {
            return (digits, end);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{parse, Expr, QueryBody, SelectItem, Statement};
    use arneb_common::types::ScalarValue;

    fn projection(sql: &str) -> Vec<Expr> {
        let Ok(Statement::Query { query, .. }) = parse(sql) else {
            panic!("{sql}: {:?}", parse(sql));
        };
        let QueryBody::Select(select) = query.body else {
            panic!("{sql}: not a SELECT");
        };
        let exprs = select.projection.into_iter().map(|item| match item {
            SelectItem::UnnamedExpr(expr) => expr,
            other => panic!("{sql}: {other:?}"),
        });
        exprs.collect()
    }

    fn values(sql: &str) -> Vec<ScalarValue> {
        let values = projection(sql).into_iter().map(|expr| match expr {
            Expr::Literal { value, .. } => value,
            other => panic!("{sql}: {other:?}"),
        });
        values.collect()
    }

    #[test]
    fn digits_may_be_grouped() {
        assert_eq!(
            values("SELECT 1_000, 1_000_000, 1_0"),
            [1000, 1_000_000, 10].map(ScalarValue::Int64)
        );
        assert_eq!(values("SELECT 1_000.2_5"), values("SELECT 1000.25"));
        assert_eq!(values("SELECT 1.2_5, .2_5"), values("SELECT 1.25, .25"));
        assert_eq!(
            values("SELECT 1_0e-2, 1_0.5E+1, 1e1_0"),
            [0.1, 105.0, 1e10].map(ScalarValue::Float64)
        );
    }

    #[test]
    fn hexadecimal_octal_and_binary_numbers() {
        assert_eq!(
            values("SELECT 0x1F, 0XfF, 0x_1_f, 0b101, 0B1_1, 0o17, 0O1_7, 0x7fffffffffffffff"),
            [31, 255, 31, 5, 3, 15, 15, i64::MAX].map(ScalarValue::Int64)
        );
    }

    #[test]
    fn bytes_are_no_number() {
        assert_eq!(
            values("SELECT X'1F', x'ab', 1_0"),
            [
                ScalarValue::Binary(vec![0x1f]),
                ScalarValue::Binary(vec![0xab]),
                ScalarValue::Int64(10)
            ]
        );
    }

    #[test]
    fn a_name_does_not_follow_a_number() {
        for number in [
            "1a",
            "1_",
            "1__0",
            "1_000a",
            "0b12",
            "0b",
            "0o8",
            "0x",
            "0xg",
            "0x1_",
            "1e",
            "1_0e",
            "1.5x",
            "1é",
            "0x8000000000000000",
            "0xfffffffffffffffffffffffffffffffff",
        ] {
            assert!(parse(&format!("SELECT {number}")).is_err(), "{number}");
            assert!(
                parse(&format!("SELECT {number} FROM t")).is_err(),
                "{number}"
            );
        }
        // A quoted name, or one after a space, is an alias.
        assert!(parse("SELECT 1 a, 1\"a\", 1 _000").is_ok());
    }

    #[test]
    fn literals_are_found_by_their_location() {
        let sql = "SELECT 'é\n_1_0', -- 2_0\n  /* ü */ 1_0 + t.a1_0,\n\t0x10 -- 3_0";
        let exprs = projection(sql);
        assert_eq!(exprs.len(), 3);
        assert_eq!(exprs[1].to_string(), "10 + t.a1_0");
        assert_eq!(exprs[2].to_string(), "16");
        let span = exprs[2].span();
        assert_eq!((span.start.line, span.start.column), (4, 2));
        assert_eq!(span.end.column, 6);
    }

    #[test]
    fn numbers_elsewhere_in_a_statement() {
        for (cut, plain) in [
            ("SELECT a FROM t LIMIT 1_0", "SELECT a FROM t LIMIT 10"),
            ("SELECT a[0x1] FROM t", "SELECT a[1] FROM t"),
            (
                "SELECT a FROM t WHERE b IN (1_0,-2_0)",
                "SELECT a FROM t WHERE b IN (10, -20)",
            ),
            ("VALUES 1_0, 0b1", "VALUES 10, 1"),
        ] {
            let show = |sql: &str| parse(sql).unwrap().to_string();
            assert_eq!(show(cut), show(plain));
        }
    }
}
