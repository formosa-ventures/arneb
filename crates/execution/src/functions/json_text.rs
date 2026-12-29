//! JSON text as Trino's JSON functions read and write it.
//!
//! `json_extract` in Trino is a streaming reader: it stops at the value the
//! path names, so text after that value is never checked, while anything
//! malformed before it makes the result NULL. A JSON tree library would
//! reject such documents, reorder keys or lose digits, so this is a small
//! scanner of its own. The behavior was compared case by case with Trino
//! 484.

use std::borrow::Cow;
use std::fmt::Write;

/// Deepest nesting a value may have when it is written out (Trino's limit).
/// Skipped values have none.
const MAX_DEPTH: usize = 1000;

/// Why JSON text could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonError {
    /// Not JSON.
    Malformed,
    /// More than [`MAX_DEPTH`] levels.
    TooDeep,
}

type Result<T> = std::result::Result<T, JsonError>;

/// How values are written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Style {
    /// `json_extract` over text: a number with a fraction or an exponent
    /// becomes a DOUBLE, characters outside the BMP are escaped.
    Extract,
    /// `json_parse`, and `json_extract` over JSON: a number without an
    /// exponent keeps its digits.
    Keep,
}

/// A path such as `$.store.book[0]["title"]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JsonPath {
    steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Step {
    /// The key in an object.
    key: String,
    /// The position in an array, when the key is a number.
    index: Option<usize>,
}

impl JsonPath {
    /// Parses `path`; `None` when it is not one Trino accepts.
    pub(crate) fn parse(path: &str) -> Option<Self> {
        let mut rest = path.strip_prefix('$')?;
        let mut steps = Vec::new();
        while !rest.is_empty() {
            let key;
            if let Some(after) = rest.strip_prefix('.') {
                (key, rest) = unquoted(after, true)?;
            } else {
                let after = rest.strip_prefix('[')?;
                (key, rest) = match after.strip_prefix('"') {
                    Some(quoted) => quoted_key(quoted)?,
                    None => unquoted(after, false)?,
                };
                rest = rest.strip_prefix(']')?;
            }
            let index = key.parse::<i32>().ok().and_then(|i| i.try_into().ok());
            steps.push(Step { key, index });
        }
        Some(Self { steps })
    }
}

/// A non-empty run of letters, digits and `_` (also `:` after a dot).
fn unquoted(text: &str, colon: bool) -> Option<(String, &str)> {
    let end = text
        .find(|c: char| !(c == '_' || c.is_alphanumeric() || (colon && c == ':')))
        .unwrap_or(text.len());
    (end > 0).then(|| (text[..end].to_string(), &text[end..]))
}

/// The rest of a quoted key, where `\` escapes only `"` and itself.
fn quoted_key(text: &str) -> Option<(String, &str)> {
    let mut key = String::new();
    let mut chars = text.char_indices();
    while let Some((at, c)) = chars.next() {
        match c {
            '"' => return Some((key, &text[at + 1..])),
            '\\' => match chars.next()?.1 {
                c @ ('"' | '\\') => key.push(c),
                _ => return None,
            },
            c => key.push(c),
        }
    }
    None
}

/// The value at `path` as JSON text in `out`; false when there is none.
pub(crate) fn extract(json: &str, path: &JsonPath, style: Style, out: &mut String) -> Result<bool> {
    let mut scanner = Scanner::new(json);
    if !scanner.descend(path)? {
        return Ok(false);
    }
    scanner.value(Some((out, style)))?;
    Ok(true)
}

/// The scalar at `path` as plain text; `None` when there is no value there
/// or it is `null`, an object or an array.
pub(crate) fn extract_scalar<'a>(json: &'a str, path: &JsonPath) -> Result<Option<Cow<'a, str>>> {
    let mut scanner = Scanner::new(json);
    if !scanner.descend(path)? {
        return Ok(None);
    }
    Ok(match scanner.scalar()? {
        Scalar::Null | Scalar::Container => None,
        Scalar::Boolean(b) => Some(Cow::Borrowed(if b { "true" } else { "false" })),
        Scalar::Number(text) => Some(Cow::Borrowed(text)),
        Scalar::String(text) => Some(text),
    })
}

/// The whole of `json`, normalized, as `json_parse` returns it.
pub(crate) fn normalize(json: &str, out: &mut String) -> Result<()> {
    let mut scanner = Scanner::new(json);
    scanner.value(Some((out, Style::Keep)))?;
    scanner.end()
}

/// A key equal for exactly the values Trino's `=` calls equal: numbers by
/// value (`1` = `1.0`), objects whatever the order of their keys.
pub(crate) fn comparison_key(json: &str) -> Result<String> {
    let mut scanner = Scanner::new(json);
    let key = scanner.key_of_value(0)?;
    scanner.end()?;
    Ok(key)
}

/// A JSON value for a cast to an SQL type.
#[derive(Debug, PartialEq)]
pub(crate) enum Scalar<'a> {
    Null,
    Boolean(bool),
    Number(&'a str),
    String(Cow<'a, str>),
    /// An object or an array.
    Container,
}

/// The value `json` holds.
pub(crate) fn scalar(json: &str) -> Result<Scalar<'_>> {
    let mut scanner = Scanner::new(json);
    let scalar = scanner.scalar()?;
    if scalar != Scalar::Container {
        scanner.end()?;
    }
    Ok(scalar)
}

/// Whether a number has a fraction or an exponent.
fn is_fractional(number: &str) -> bool {
    number.contains(['.', 'e', 'E'])
}

/// One piece of a string.
enum Piece<'a> {
    Text(&'a str),
    Char(char),
    /// Half of a surrogate pair, from a `\u` escape.
    Surrogate(u16),
}

struct Scanner<'a> {
    text: &'a str,
    at: usize,
    /// Still at the document's own value: a number there must end the
    /// document or be followed by white space.
    root: bool,
}

impl<'a> Scanner<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            at: 0,
            root: true,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }

    fn skip_space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    /// The next byte that is not white space, consumed.
    fn next_token(&mut self) -> Result<u8> {
        self.skip_space();
        let byte = self.peek().ok_or(JsonError::Malformed)?;
        self.at += 1;
        Ok(byte)
    }

    fn end(&mut self) -> Result<()> {
        self.skip_space();
        match self.peek() {
            None => Ok(()),
            Some(_) => Err(JsonError::Malformed),
        }
    }

    /// Moves to the value at `path`; false when there is none.
    fn descend(&mut self, path: &JsonPath) -> Result<bool> {
        for step in &path.steps {
            let found = match self.next_token()? {
                b'{' => self.find_key(&step.key)?,
                b'[' => self.find_index(step.index)?,
                _ => return Err(JsonError::Malformed),
            };
            if !found {
                return Ok(false);
            }
            self.root = false;
        }
        Ok(true)
    }

    fn find_key(&mut self, wanted: &str) -> Result<bool> {
        self.root = false;
        self.skip_space();
        if self.peek() == Some(b'}') {
            return Ok(false);
        }
        loop {
            let key = self.key()?;
            if key == wanted {
                return Ok(true);
            }
            self.value(None)?;
            match self.next_token()? {
                b',' => {}
                b'}' => return Ok(false),
                _ => return Err(JsonError::Malformed),
            }
        }
    }

    fn find_index(&mut self, wanted: Option<usize>) -> Result<bool> {
        self.root = false;
        self.skip_space();
        if self.peek() == Some(b']') {
            return Ok(false);
        }
        let mut index = 0;
        while Some(index) != wanted {
            self.value(None)?;
            match self.next_token()? {
                b',' => index += 1,
                b']' => return Ok(false),
                _ => return Err(JsonError::Malformed),
            }
        }
        Ok(true)
    }

    /// An object's key and its colon.
    fn key(&mut self) -> Result<Cow<'a, str>> {
        self.skip_space();
        let key = self.decoded_string()?;
        match self.next_token()? {
            b':' => Ok(key),
            _ => Err(JsonError::Malformed),
        }
    }

    /// Reads one value of any kind, writing it when `out` is given. Not
    /// recursive, so a deeply nested value cannot exhaust the stack.
    fn value(&mut self, mut out: Option<(&mut String, Style)>) -> Result<()> {
        let mut open: Vec<u8> = Vec::new();
        loop {
            self.skip_space();
            let start = self.peek().ok_or(JsonError::Malformed)?;
            match start {
                b'{' | b'[' => {
                    self.root = false;
                    self.at += 1;
                    if out.is_some() && open.len() == MAX_DEPTH {
                        return Err(JsonError::TooDeep);
                    }
                    let close = if start == b'{' { b'}' } else { b']' };
                    push(&mut out, start);
                    self.skip_space();
                    if self.peek() != Some(close) {
                        open.push(close);
                        if start == b'{' {
                            self.write_key(&mut out)?;
                        }
                        continue;
                    }
                    self.at += 1;
                    push(&mut out, close);
                }
                b'"' => self.write_string(&mut out)?,
                b'-' | b'0'..=b'9' => {
                    let number = self.number()?;
                    if let Some((out, style)) = &mut out {
                        write_number(number, *style, out)?;
                    }
                }
                _ => {
                    let word = self.word()?;
                    if let Some((out, _)) = &mut out {
                        out.push_str(word);
                    }
                }
            }
            // After a value: the next one, or the end of what holds it.
            loop {
                let Some(&close) = open.last() else {
                    return Ok(());
                };
                let token = self.next_token()?;
                push(&mut out, token);
                if token == b',' {
                    if close == b'}' {
                        self.write_key(&mut out)?;
                    }
                    break;
                }
                if token != close {
                    return Err(JsonError::Malformed);
                }
                open.pop();
            }
        }
    }

    fn write_key(&mut self, out: &mut Option<(&mut String, Style)>) -> Result<()> {
        self.skip_space();
        self.write_string(out)?;
        if self.next_token()? != b':' {
            return Err(JsonError::Malformed);
        }
        push(out, b':');
        Ok(())
    }

    fn write_string(&mut self, out: &mut Option<(&mut String, Style)>) -> Result<()> {
        let Some((out, style)) = out else {
            return self.string(|_| Ok(()));
        };
        out.push('"');
        self.string(|piece| {
            match piece {
                Piece::Text(text) => text.chars().for_each(|c| write_char(c, *style, out)),
                Piece::Char(c) => write_char(c, *style, out),
                Piece::Surrogate(_) if *style == Style::Keep => return Err(JsonError::Malformed),
                Piece::Surrogate(unit) => write_unit(unit, out),
            }
            Ok(())
        })?;
        out.push('"');
        Ok(())
    }

    /// A string's characters; half a surrogate pair reads as `?`.
    fn decoded_string(&mut self) -> Result<Cow<'a, str>> {
        let mut decoded = Cow::Borrowed("");
        self.string(|piece| {
            match piece {
                Piece::Text(text) if decoded.is_empty() => decoded = Cow::Borrowed(text),
                Piece::Text(text) => decoded.to_mut().push_str(text),
                Piece::Char(c) => decoded.to_mut().push(c),
                Piece::Surrogate(_) => decoded.to_mut().push('?'),
            }
            Ok(())
        })?;
        Ok(decoded)
    }

    fn string(&mut self, mut piece: impl FnMut(Piece<'a>) -> Result<()>) -> Result<()> {
        if self.peek() != Some(b'"') {
            return Err(JsonError::Malformed);
        }
        self.at += 1;
        loop {
            let start = self.at;
            while matches!(self.peek(), Some(b) if b != b'"' && b != b'\\' && b >= 0x20) {
                self.at += 1;
            }
            if self.at > start {
                piece(Piece::Text(&self.text[start..self.at]))?;
            }
            match self.peek() {
                Some(b'"') => {
                    self.at += 1;
                    return Ok(());
                }
                Some(b'\\') => {
                    self.at += 1;
                    self.escape(&mut piece)?;
                }
                _ => return Err(JsonError::Malformed),
            }
        }
    }

    fn escape(&mut self, piece: &mut impl FnMut(Piece<'a>) -> Result<()>) -> Result<()> {
        let c = match self.peek().ok_or(JsonError::Malformed)? {
            c @ (b'"' | b'\\' | b'/') => c as char,
            b'b' => '\u{8}',
            b'f' => '\u{c}',
            b'n' => '\n',
            b'r' => '\r',
            b't' => '\t',
            b'u' => {
                self.at += 1;
                let unit = self.hex()?;
                if (0xD800..0xDC00).contains(&unit)
                    && self.text.as_bytes()[self.at..].starts_with(b"\\u")
                {
                    let before = self.at;
                    self.at += 2;
                    let low = self.hex()?;
                    if let Some(Ok(c)) = char::decode_utf16([unit, low]).next() {
                        return piece(Piece::Char(c));
                    }
                    self.at = before;
                }
                return piece(match char::from_u32(u32::from(unit)) {
                    Some(c) => Piece::Char(c),
                    None => Piece::Surrogate(unit),
                });
            }
            _ => return Err(JsonError::Malformed),
        };
        self.at += 1;
        piece(Piece::Char(c))
    }

    fn hex(&mut self) -> Result<u16> {
        let digits = self.text.as_bytes().get(self.at..self.at + 4);
        let mut unit = 0;
        for &digit in digits.ok_or(JsonError::Malformed)? {
            let digit = (digit as char).to_digit(16).ok_or(JsonError::Malformed)?;
            unit = unit << 4 | digit as u16;
        }
        self.at += 4;
        Ok(unit)
    }

    fn digits(&mut self) -> usize {
        let start = self.at;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.at += 1;
        }
        self.at - start
    }

    fn number(&mut self) -> Result<&'a str> {
        let start = self.at;
        if self.peek() == Some(b'-') {
            self.at += 1;
        }
        let leading_zero = self.peek() == Some(b'0');
        let digits = self.digits();
        if digits == 0 || (leading_zero && digits > 1) {
            return Err(JsonError::Malformed);
        }
        if self.peek() == Some(b'.') {
            self.at += 1;
            if self.digits() == 0 {
                return Err(JsonError::Malformed);
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.at += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.at += 1;
            }
            if self.digits() == 0 {
                return Err(JsonError::Malformed);
            }
        }
        if self.root && !matches!(self.peek(), None | Some(b' ' | b'\t' | b'\n' | b'\r')) {
            return Err(JsonError::Malformed);
        }
        Ok(&self.text[start..self.at])
    }

    /// `true`, `false` or `null`.
    fn word(&mut self) -> Result<&'static str> {
        let rest = &self.text[self.at..];
        let word = ["true", "false", "null"]
            .into_iter()
            .find(|word| rest.starts_with(word))
            .ok_or(JsonError::Malformed)?;
        let next = rest[word.len()..].chars().next();
        if next.is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '$') {
            return Err(JsonError::Malformed);
        }
        self.at += word.len();
        Ok(word)
    }

    /// The value here, read only as far as an object or array's bracket.
    fn scalar(&mut self) -> Result<Scalar<'a>> {
        self.skip_space();
        Ok(match self.peek().ok_or(JsonError::Malformed)? {
            b'{' | b'[' => Scalar::Container,
            b'"' => Scalar::String(self.decoded_string()?),
            b'-' | b'0'..=b'9' => Scalar::Number(self.number()?),
            _ => match self.word()? {
                "null" => Scalar::Null,
                word => Scalar::Boolean(word == "true"),
            },
        })
    }

    fn key_of_value(&mut self, depth: usize) -> Result<String> {
        if depth > MAX_DEPTH {
            return Err(JsonError::TooDeep);
        }
        self.skip_space();
        let open = self.peek();
        let (Some(b'{') | Some(b'[')) = open else {
            let mut key = String::new();
            match self.peek() {
                Some(b'-' | b'0'..=b'9') => write_number_key(self.number()?, &mut key),
                _ => self.value(Some((&mut key, Style::Extract)))?,
            }
            return Ok(key);
        };
        self.root = false;
        self.at += 1;
        let object = open == Some(b'{');
        let close = if object { b'}' } else { b']' };
        let mut parts = Vec::new();
        self.skip_space();
        if self.peek() == Some(close) {
            self.at += 1;
        } else {
            loop {
                let mut part = String::new();
                if object {
                    self.write_key(&mut Some((&mut part, Style::Extract)))?;
                }
                part.push_str(&self.key_of_value(depth + 1)?);
                parts.push(part);
                match self.next_token()? {
                    b',' => {}
                    token if token == close => break,
                    _ => return Err(JsonError::Malformed),
                }
            }
        }
        if object {
            parts.sort_unstable();
        }
        let (open, close) = if object { ('{', '}') } else { ('[', ']') };
        Ok(format!("{open}{}{close}", parts.join(",")))
    }
}

fn push(out: &mut Option<(&mut String, Style)>, byte: u8) {
    if let Some((out, _)) = out {
        out.push(byte as char);
    }
}

fn write_char(c: char, style: Style, out: &mut String) {
    match c {
        '"' => out.push_str("\\\""),
        '\\' => out.push_str("\\\\"),
        '\u{8}' => out.push_str("\\b"),
        '\u{c}' => out.push_str("\\f"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        c if c < ' ' => write_unit(c as u16, out),
        c if c > '\u{ffff}' && style == Style::Extract => {
            for unit in c.encode_utf16(&mut [0; 2]) {
                write_unit(*unit, out);
            }
        }
        c => out.push(c),
    }
}

fn write_unit(unit: u16, out: &mut String) {
    let _ = write!(out, "\\u{unit:04X}");
}

fn write_number(number: &str, style: Style, out: &mut String) -> Result<()> {
    let is_zero = || !number.contains(|c: char| ('1'..='9').contains(&c));
    let exponent = number.contains(['e', 'E']);
    if !is_fractional(number) || (style == Style::Keep && !exponent) {
        // No negative zero among integers and decimals.
        out.push_str(match number.strip_prefix('-') {
            Some(zero) if is_zero() => zero,
            _ => number,
        });
        return Ok(());
    }
    let value: f64 = number.parse().map_err(|_| JsonError::Malformed)?;
    if value.is_finite() {
        write_double(value, out);
    } else if style == Style::Keep {
        return Err(JsonError::Malformed);
    } else {
        out.push_str(if value > 0.0 {
            "\"Infinity\""
        } else {
            "\"-Infinity\""
        });
    }
    Ok(())
}

/// A finite DOUBLE as Java's `Double.toString`: `100.0`, `1.0E10`, `1.0E-4`.
pub(crate) fn write_double<T>(value: T, out: &mut String)
where
    T: Copy + Into<f64> + std::fmt::Debug + std::fmt::LowerExp,
{
    let magnitude = value.into().abs();
    if magnitude == 0.0 || (1e-3..1e7).contains(&magnitude) {
        let _ = write!(out, "{value:?}");
        return;
    }
    let text = format!("{value:e}");
    let (mantissa, exponent) = text.split_once('e').expect("`{:e}` writes an exponent");
    out.push_str(mantissa);
    if !mantissa.contains('.') {
        out.push_str(".0");
    }
    out.push('E');
    out.push_str(exponent);
}

/// A number as its significant digits and a power of ten, so that equal
/// numbers have equal text.
fn write_number_key(number: &str, out: &mut String) {
    let (sign, unsigned) = match number.strip_prefix('-') {
        Some(unsigned) => ("-", unsigned),
        None => ("", number),
    };
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_end_matches('0');
    let trailing = digits.len() - significant.len();
    let significant = significant.trim_start_matches('0');
    if significant.is_empty() {
        out.push('0');
        return;
    }
    let exponent = exponent.parse::<i64>().unwrap_or(0) - fraction.len() as i64 + trailing as i64;
    let _ = write!(out, "{sign}{significant}e{exponent}");
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `json_extract(json, path)`, with `ERR` for an error.
    fn extracted(json: &str, path: &str, style: Style) -> Option<String> {
        let path = JsonPath::parse(path).expect("valid path");
        let mut out = String::new();
        match extract(json, &path, style, &mut out) {
            Ok(true) => Some(out),
            Ok(false) | Err(JsonError::Malformed) => None,
            Err(JsonError::TooDeep) => Some("ERR".to_string()),
        }
    }

    /// Expected values are the output of Trino 484.
    #[test]
    fn extract_matches_trino() {
        for (json, path, expected) in [
            (r#"{"a":1.50}"#, "$.a", Some("1.5")),
            (r#"{"a":1e3}"#, "$.a", Some("1000.0")),
            (r#"{"a":1e10}"#, "$.a", Some("1.0E10")),
            (r#"{"a":0.0001}"#, "$.a", Some("1.0E-4")),
            (r#"{"a":12345678.9}"#, "$.a", Some("1.23456789E7")),
            (r#"{"a":2.0E-3}"#, "$.a", Some("0.002")),
            (r#"{"a":-0}"#, "$.a", Some("0")),
            (r#"{"a":-0.0}"#, "$.a", Some("-0.0")),
            (r#"{"a":1e999}"#, "$.a", Some("\"Infinity\"")),
            (
                r#"{"a":123456789012345678901234567890}"#,
                "$.a",
                Some("123456789012345678901234567890"),
            ),
            (r#"{"a":null}"#, "$.a", Some("null")),
            // Only the text up to the value is read.
            (r#"{"a":1}, garbage"#, "$.a", Some("1")),
            (r#"{"a":1 garbage"#, "$.a", Some("1")),
            (r#"{"a":1x"#, "$.a", Some("1")),
            (r#"{"a":[1,2"#, "$.a", None),
            (r#"{"a":[1,2}"#, "$.a[0]", Some("1")),
            (r#"{"b":tru,"a":1}"#, "$.a", None),
            (r#"{"b":[1,],"a":1}"#, "$.a", None),
            (r#"{"a":1, "a":2}"#, "$.a", Some("1")),
            (
                r#"{"b":[1,{"c": 2}], "a" : { "x" : [ 1 , { } , [ ] ] } }"#,
                "$.a",
                Some(r#"{"x":[1,{},[]]}"#),
            ),
            (r#"{"b":1,"a":2}"#, "$", Some(r#"{"b":1,"a":2}"#)),
            ("[1,2,3]", "$[1]", Some("2")),
            ("[1,2,3]", "$.1", Some("2")),
            ("[1,2,3]", "$[\"1\"]", Some("2")),
            ("[1,2,3]", "$[99999999999]", None),
            ("[1,2,3]", "$.a", None),
            (r#"{"1":7}"#, "$[1]", Some("7")),
            (r#"{"":7}"#, r#"$[""]"#, Some("7")),
            (r#"{"a\"b":7}"#, r#"$["a\"b"]"#, Some("7")),
            (r#"{"\u0061":7}"#, "$.a", Some("7")),
            (r#"{"a":7}"#, "$.a.b", None),
            ("", "$", None),
            ("01", "$", None),
            ("1.", "$", None),
            ("1 2", "$", Some("1")),
            ("12a", "$", None),
            ("true]", "$", Some("true")),
            ("truex", "$", None),
            ("\"a\nb\"", "$", None),
            (r#""\x""#, "$", None),
            (r#""\u12""#, "$", None),
            (r#""\ud83dabc""#, "$", Some(r#""\uD83Dabc""#)),
            (
                "\"😀é\\ud83d\\ude00\\/\\u001f\\t\"",
                "$",
                Some("\"\\uD83D\\uDE00é\\uD83D\\uDE00/\\u001F\\t\""),
            ),
        ] {
            assert_eq!(
                extracted(json, path, Style::Extract).as_deref(),
                expected,
                "{json} {path}"
            );
        }
        assert_eq!(
            extracted(r#"{"a":1.50}"#, "$.a", Style::Keep).as_deref(),
            Some("1.50")
        );
    }

    #[test]
    fn nesting_is_limited_only_in_what_is_written() {
        let nested = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
        let get = |json: &str, path| extracted(json, path, Style::Extract);
        assert_eq!(get(&nested(1000), "$"), Some(nested(1000)));
        assert_eq!(get(&nested(1001), "$").as_deref(), Some("ERR"));
        let json = format!(r#"{{"b":{},"a":1}}"#, nested(100_000));
        assert_eq!(get(&json, "$.a").as_deref(), Some("1"));
        assert!(comparison_key(&nested(1000)).is_ok());
    }

    #[test]
    fn paths_trino_refuses() {
        for path in [
            "",
            "a",
            ".a",
            "$a",
            "$.",
            "$..a",
            "$[]",
            "$[*]",
            "$.*",
            "$[-1]",
            "$['a']",
            "$ .a",
            "$.a ",
            "$.a-b",
            "$[\"a",
            "$[\"\\n\"]",
            "$[1",
            "lax $.a",
            "$[a:b]",
        ] {
            assert_eq!(JsonPath::parse(path), None, "{path}");
        }
        for path in ["$", "$.a:b", "$.ä", "$[a_1].b[0]"] {
            assert!(JsonPath::parse(path).is_some(), "{path}");
        }
    }

    #[test]
    fn scalars_are_plain_text() {
        let get = |json, path| {
            let path = JsonPath::parse(path).unwrap();
            extract_scalar(json, &path)
                .ok()
                .flatten()
                .map(Cow::into_owned)
        };
        for (json, expected) in [
            (r#"{"a":1.50}"#, Some("1.50")),
            (r#"{"a":1E+3}"#, Some("1E+3")),
            (r#"{"a":true"#, Some("true")),
            (r#"{"a":"x\ny"#, None),
            (r#"{"a":"x\ny""#, Some("x\ny")),
            (r#"{"a":"\ud83d\ude00\ud83d"}"#, Some("😀?")),
            (r#"{"a":""}"#, Some("")),
            (r#"{"a":null}"#, None),
            (r#"{"a":[1]}"#, None),
            (r#"{"a":{}}"#, None),
        ] {
            assert_eq!(get(json, "$.a").as_deref(), expected, "{json}");
        }
    }

    #[test]
    fn normalize_matches_trino() {
        let parse = |json: &str| {
            let mut out = String::new();
            normalize(json, &mut out).ok().map(|()| out)
        };
        for (json, expected) in [
            (r#" {"b": 1.50, "a":[ ]} "#, Some(r#"{"b":1.50,"a":[]}"#)),
            ("1e2", Some("100.0")),
            ("-0.0", Some("0.0")),
            ("-0", Some("0")),
            ("1e-400", Some("0.0")),
            ("1e309", None),
            (r#""\ud83d\ude00""#, Some("\"😀\"")),
            (r#""\ud83d""#, None),
            (r#"{"a":1} x"#, None),
            ("", None),
        ] {
            assert_eq!(parse(json).as_deref(), expected, "{json}");
        }
    }

    #[test]
    fn comparison_keys_follow_json_equality() {
        let equal = |a, b| comparison_key(a).unwrap() == comparison_key(b).unwrap();
        for (a, b) in [
            ("1", "1.0"),
            ("100", "1.0E2"),
            ("0.1", "1.0E-1"),
            ("0", "-0.0"),
            ("[1.0]", "[1]"),
            (r#"{"a":1,"b":2}"#, r#"{"b":2,"a":1}"#),
            (r#"{"a":1,"a":2}"#, r#"{"a":2,"a":1}"#),
            (r#""\uD83D\uDE00""#, "\"😀\""),
        ] {
            assert!(equal(a, b), "{a} = {b}");
        }
        for (a, b) in [
            ("1", "-1"),
            ("1", "10"),
            ("1", "\"1\""),
            ("[1,2]", "[2,1]"),
            ("[]", "{}"),
            ("9007199254740993", "9007199254740992"),
            (r#"{"a":1,"a":2}"#, r#"{"a":2}"#),
            ("\"a \"", "\"a\""),
        ] {
            assert!(!equal(a, b), "{a} <> {b}");
        }
    }
}
