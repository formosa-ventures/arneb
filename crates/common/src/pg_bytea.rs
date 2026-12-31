//! PostgreSQL's text form of `BYTEA`, for pgwire parameters and `'...'::bytea`.

/// The bytes that `text` stands for, `None` when it is malformed.
///
/// Both input formats of PostgreSQL are read: hex (`\x6162`, with white space
/// allowed between bytes) and escape (`ab\\\000`, where a backslash is doubled
/// and `\nnn` is a byte in octal).
///
/// ```
/// use arneb_common::pg_bytea::parse;
///
/// assert_eq!(parse(r"\x6162").as_deref(), Some(&b"ab"[..]));
/// assert_eq!(parse(r"a\\\000").as_deref(), Some(&b"a\\\0"[..]));
/// assert_eq!(parse(r"\x616"), None);
/// ```
pub fn parse(text: &str) -> Option<Vec<u8>> {
    let digit = |byte: u8, radix: u32| Some(char::from(byte).to_digit(radix)? as u8);
    let mut bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    if let Some(hex) = text.strip_prefix(r"\x") {
        bytes = hex.as_bytes();
        loop {
            bytes = match bytes {
                [] => return Some(out),
                [b' ' | b'\n' | b'\t' | b'\r', rest @ ..] => rest,
                [high, low, rest @ ..] => {
                    out.push((digit(*high, 16)? << 4) | digit(*low, 16)?);
                    rest
                }
                [_] => return None,
            };
        }
    }
    loop {
        bytes = match bytes {
            [] => return Some(out),
            [b'\\', b'\\', rest @ ..] => {
                out.push(b'\\');
                rest
            }
            [b'\\', a @ b'0'..=b'3', b, c, rest @ ..] => {
                out.push((digit(*a, 8)? << 6) | (digit(*b, 8)? << 3) | digit(*c, 8)?);
                rest
            }
            [b'\\', ..] => return None,
            [byte, rest @ ..] => {
                out.push(*byte);
                rest
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn both_formats_are_read() {
        for (text, bytes) in [
            ("", &b""[..]),
            (r"\x", b""),
            (r"\x00fF 10", &[0, 255, 16]),
            ("abc", b"abc"),
            ("é", "é".as_bytes()),
            (r"\\x61", br"\x61"),
            (r"\377\000z", &[255, 0, b'z']),
        ] {
            assert_eq!(parse(text).as_deref(), Some(bytes), "{text}");
        }
    }

    #[test]
    fn malformed_text_is_refused() {
        for text in [
            r"\x1", r"\xzz", r"\x1 2", r"\x+1", "\\xé", r"\", r"a\b", r"\400", r"\08", r"\189",
        ] {
            assert_eq!(parse(text), None, "{text}");
        }
    }
}
