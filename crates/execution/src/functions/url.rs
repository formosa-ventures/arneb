//! URL functions as in Trino: `url_extract_*`, `url_encode`, `url_decode`.
//!
//! A URL is taken apart by the rules of Java's `java.net.URI`, which Trino
//! uses: RFC 2396 with any visible character outside ASCII allowed. What is
//! no URL by these gives NULL.

use std::net::Ipv6Addr;
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::{ArrayRef, Int64Array, StringArray};

use super::args::{check_arity, out_of_domain, utf8};
use super::registry::ScalarFunction;

#[derive(Debug)]
struct UrlFunction {
    name: &'static str,
    form: Form,
}

#[derive(Debug, Clone, Copy)]
enum Form {
    /// A part of a URL, decoded; empty when the URL has none.
    Part(fn(&Url) -> String),
    Port,
    Parameter,
    Encode,
    Decode,
}

pub(super) fn all_url_functions() -> Vec<Arc<dyn ScalarFunction>> {
    [
        (
            "URL_EXTRACT_PROTOCOL",
            Form::Part(|u| u.scheme.unwrap_or_default().to_string()),
        ),
        (
            "URL_EXTRACT_HOST",
            Form::Part(|u| u.host.unwrap_or_default().to_string()),
        ),
        (
            "URL_EXTRACT_PATH",
            Form::Part(|u| unescape(u.path.unwrap_or_default())),
        ),
        (
            "URL_EXTRACT_QUERY",
            Form::Part(|u| unescape(u.query.unwrap_or_default())),
        ),
        (
            "URL_EXTRACT_FRAGMENT",
            Form::Part(|u| unescape(u.fragment.unwrap_or_default())),
        ),
        ("URL_EXTRACT_PORT", Form::Port),
        ("URL_EXTRACT_PARAMETER", Form::Parameter),
        ("URL_ENCODE", Form::Encode),
        ("URL_DECODE", Form::Decode),
    ]
    .into_iter()
    .map(|(name, form)| Arc::new(UrlFunction { name, form }) as _)
    .collect()
}

impl ScalarFunction for UrlFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(match self.form {
            Form::Port => DataType::Int64,
            _ => DataType::Utf8,
        })
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let arity = match self.form {
            Form::Parameter => 2,
            _ => 1,
        };
        check_arity(self.name, args, arity, arity)?;
        let texts = utf8(&args[0], self.name)?;
        let out: StringArray = match self.form {
            Form::Port => {
                let ports: Int64Array = texts
                    .iter()
                    .map(|text| Url::parse(text?)?.port.map(i64::from))
                    .collect();
                return Ok(Arc::new(ports));
            }
            Form::Part(part) => texts
                .iter()
                .map(|text| Url::parse(text?).map(|url| part(&url)))
                .collect(),
            Form::Parameter => {
                let names = utf8(&args[1], self.name)?;
                texts
                    .iter()
                    .zip(names.iter())
                    .map(|(text, name)| parameter(Url::parse(text?)?.query?, name?))
                    .collect()
            }
            Form::Encode => texts.iter().map(|text| text.map(encode)).collect(),
            Form::Decode => texts
                .iter()
                .map(|text| text.map(decode).transpose())
                .collect::<Result<_, _>>()
                .map_err(|message| out_of_domain(self.name, message))?,
        };
        Ok(Arc::new(out))
    }
}

/// The value of the first parameter called `name`, which is compared with
/// the names as the query has them.
fn parameter(query: &str, name: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (key == name).then(|| decode(value).expect("the escapes of a URL are valid"))
    })
}

/// As an HTML form does it: a space is `+`.
fn encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => {
                out.push(byte.into())
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// The reverse of [`encode`].
fn decode(text: &str) -> Result<String, &'static str> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'%' => {
                out.push(
                    escaped(&bytes[at..]).ok_or("% must be followed by two hexadecimal digits")?,
                );
                at += 3;
                continue;
            }
            b'+' => out.push(b' '),
            byte => out.push(byte),
        }
        at += 1;
    }
    Ok(text_of(&out))
}

/// The byte an escape such as `%2F` at the start of `bytes` stands for.
fn escaped(bytes: &[u8]) -> Option<u8> {
    let digit = |i: usize| char::from(*bytes.get(i)?).to_digit(16);
    (bytes.first() == Some(&b'%')).then_some(())?;
    Some((digit(1)? << 4 | digit(2)?) as u8)
}

/// Resolves the escapes of a part of a URL; a `+` stays.
fn unescape(part: &str) -> String {
    if !part.contains('%') {
        return part.to_string();
    }
    let bytes = part.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match escaped(&bytes[at..]) {
            Some(byte) => {
                out.push(byte);
                at += 3;
            }
            None => {
                out.push(bytes[at]);
                at += 1;
            }
        }
    }
    text_of(&out)
}

/// The text of UTF-8 bytes as Java decodes them: U+FFFD for what is invalid,
/// and only one for an encoded surrogate, where
/// `String::from_utf8_lossy` gives three.
fn text_of(mut bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len());
    while let Err(e) = std::str::from_utf8(bytes) {
        let (valid, rest) = bytes.split_at(e.valid_up_to());
        text.push_str(std::str::from_utf8(valid).expect("valid up to there"));
        text.push(char::REPLACEMENT_CHARACTER);
        bytes = match rest {
            [0xED, 0xA0..=0xBF, 0x80..=0xBF, ..] => &rest[3..],
            _ => &rest[e.error_len().unwrap_or(rest.len())..],
        };
    }
    text.push_str(std::str::from_utf8(bytes).expect("the loop ends when valid"));
    text
}

/// The parts of a URL, not decoded.
#[derive(Debug, Default, PartialEq)]
struct Url<'a> {
    scheme: Option<&'a str>,
    host: Option<&'a str>,
    port: Option<i32>,
    /// None for an opaque URL such as `mailto:a@b.c`.
    path: Option<&'a str>,
    query: Option<&'a str>,
    fragment: Option<&'a str>,
}

const MARKS: &str = "-_.!~*'()";

fn unreserved(c: char) -> bool {
    c.is_ascii_alphanumeric() || MARKS.contains(c)
}

fn in_path(c: char) -> bool {
    unreserved(c) || ":@&=+$,;/".contains(c)
}

/// What a query, a fragment and an opaque part may have.
fn in_query(c: char) -> bool {
    unreserved(c) || ";/?:@&=+$,[]".contains(c)
}

fn in_user_info(c: char) -> bool {
    unreserved(c) || ";:&=+$,".contains(c)
}

fn in_server(c: char) -> bool {
    in_user_info(c) || "@[]%".contains(c)
}

fn in_registry_name(c: char) -> bool {
    unreserved(c) || "$,;:@&=+".contains(c)
}

/// Whether `text` has only characters `allowed`, escapes, and visible
/// characters outside ASCII.
fn consists_of(text: &str, allowed: fn(char) -> bool) -> bool {
    text.char_indices().all(|(at, c)| match c {
        '%' => allowed('%') || escaped(&text.as_bytes()[at..]).is_some(),
        c if c.is_ascii() => allowed(c),
        c => !c.is_control() && !is_space(c),
    })
}

/// Java's `Character.isSpaceChar` outside ASCII.
fn is_space(c: char) -> bool {
    matches!(
        c,
        '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}'
    )
}

impl<'a> Url<'a> {
    fn parse(text: &'a str) -> Option<Self> {
        let mut url = Url::default();
        let mut rest = text;
        if let Some((before, fragment)) = rest.split_once('#') {
            url.fragment = Some(valid(fragment, in_query)?);
            rest = before;
        }
        if let Some(colon) = rest
            .find([':', '/', '?'])
            .filter(|at| rest[*at..].starts_with(':'))
        {
            let (scheme, after) = (&rest[..colon], &rest[colon + 1..]);
            let mut chars = scheme.chars();
            if !chars.next()?.is_ascii_alphabetic()
                || !chars.all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c))
            {
                return None;
            }
            url.scheme = Some(scheme);
            rest = after;
            if !rest.starts_with('/') {
                // Opaque: no path and no query.
                return (!rest.is_empty() && consists_of(rest, in_query)).then_some(url);
            }
        }
        if let Some((before, query)) = rest.split_once('?') {
            url.query = Some(valid(query, in_query)?);
            rest = before;
        }
        if let Some(after) = rest.strip_prefix("//") {
            let end = after.find('/').unwrap_or(after.len());
            let authority = &after[..end];
            rest = &after[end..];
            if authority.is_empty() {
                if rest.is_empty() && url.query.is_none() && url.fragment.is_none() {
                    return None;
                }
            } else {
                url.authority(authority)?;
            }
        }
        url.path = Some(valid(rest, in_path)?);
        Some(url)
    }

    /// Reads `user@host:port`. Where it has not this form but may still be
    /// some name, the URL has no host; otherwise it is None.
    fn authority(&mut self, text: &'a str) -> Option<()> {
        let server = consists_of(text, in_server).then(|| server(text)).flatten();
        if let Some((host, port)) = server {
            (self.host, self.port) = (Some(host), port);
            return Some(());
        }
        consists_of(text, in_registry_name).then_some(())
    }
}

fn valid(part: &str, allowed: fn(char) -> bool) -> Option<&str> {
    consists_of(part, allowed).then_some(part)
}

/// The host and port of `[user@]host[:port]`.
fn server(text: &str) -> Option<(&str, Option<i32>)> {
    let text = match text.split_once('@') {
        Some((user, rest)) => {
            valid(user, in_user_info)?;
            rest
        }
        None => text,
    };
    let (host, rest) = if text.starts_with('[') {
        let end = text.find(']')?;
        let (address, scope) = match text[1..end].split_once('%') {
            Some((address, scope)) => (address, Some(scope)),
            None => (&text[1..end], None),
        };
        address.parse::<Ipv6Addr>().ok()?;
        let in_scope = |c: char| c.is_ascii_alphanumeric() || "_.%".contains(c);
        if scope.is_some_and(|s| s.is_empty() || !s.chars().all(in_scope)) {
            return None;
        }
        text.split_at(end + 1)
    } else {
        let (host, rest) = text.split_at(text.find(':').unwrap_or(text.len()));
        (is_ipv4(host) || is_hostname(host)).then_some((host, rest))?
    };
    let port = match rest.strip_prefix(':') {
        Some("") => None,
        Some(digits) if digits.bytes().all(|b| b.is_ascii_digit()) => Some(digits.parse().ok()?),
        None if rest.is_empty() => None,
        _ => return None,
    };
    Some((host, port))
}

fn is_ipv4(host: &str) -> bool {
    host.split('.').count() == 4
        && host.split('.').all(|part| {
            part.bytes().all(|b| b.is_ascii_digit()) && part.parse::<u32>().is_ok_and(|n| n <= 255)
        })
}

/// Labels of letters, digits and inner dashes. The last of several starts
/// with a letter; a dot may follow it.
fn is_hostname(host: &str) -> bool {
    let labels = host.strip_suffix('.').unwrap_or(host);
    let last = labels.rsplit('.').next().unwrap_or_default();
    labels.split('.').all(|label| {
        !label.is_empty()
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            && !label.starts_with('-')
            && !label.ends_with('-')
    }) && (last.len() == labels.len() || last.starts_with(|c: char| c.is_ascii_alphabetic()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Scheme, host, port, path, query and fragment, decoded, as Trino 484
    /// gives them; `-` where it gives NULL for each.
    fn parts(text: &str) -> String {
        Url::parse(text).map_or("-".to_string(), |u| {
            format!(
                "{} {} {} {} {} {}",
                u.scheme.unwrap_or_default(),
                u.host.unwrap_or_default(),
                u.port.map_or(String::new(), |p| p.to_string()),
                unescape(u.path.unwrap_or_default()),
                unescape(u.query.unwrap_or_default()),
                unescape(u.fragment.unwrap_or_default()),
            )
        })
    }

    #[test]
    fn urls_are_taken_apart_as_in_trino() {
        for (url, expected) in [
            (
                "http://example.com:80/a%20b/c?k=v%20w+x&b=2#frag%21",
                "http example.com 80 /a b/c k=v w+x&b=2 frag!",
            ),
            ("https://user:pw@Example.COM/p", "https Example.COM  /p  "),
            ("http://example.com?k", "http example.com   k "),
            ("mailto:a@b.com", "mailto     "),
            ("/rel/path?k=1#x", "   /rel/path k=1 x"),
            ("//host:8/p", " host 8 /p  "),
            ("http://[::1]:90/x", "http [::1] 90 /x  "),
            ("http://[fe80::1%25en0]/x", "http [fe80::1%25en0]  /x  "),
            ("http://[zz]/x", "-"),
            // No host name, but still some authority.
            ("http://a_b.com/x", "http   /x  "),
            ("http://例え.jp/p", "http   /p  "),
            ("http://example.com:abc/x", "http   /x  "),
            ("http://example.com:99999999999/x", "http   /x  "),
            ("http://1.2.3/x", "http   /x  "),
            ("http://256.1.1.1/", "http   /  "),
            ("http://x..y/", "http   /  "),
            ("http://x-.com/", "http   /  "),
            ("http://1.2.3.4/x", "http 1.2.3.4  /x  "),
            ("http://x.com./", "http x.com.  /  "),
            ("http://example.com:/x", "http example.com  /x  "),
            ("http:///path", "http   /path  "),
            ("http://example.com/é?k=é#é", "http example.com  /é k=é é"),
            ("http://h/%C3%A9%ff", "http h  /é\u{fffd}  "),
            ("", "     "),
            ("http:", "-"),
            ("http://", "-"),
            ("1http://x/", "-"),
            ("not a url", "-"),
            ("http://h/%zz", "-"),
            ("http://h/a|b", "-"),
            ("http://h/p[1]", "-"),
            ("http://h/p?k=1#a#b", "-"),
            ("http://h/\u{3000}", "-"),
        ] {
            assert_eq!(parts(url), expected, "{url}");
        }
    }

    #[test]
    fn a_parameter_is_found_by_its_name_as_written() {
        let get = |url: &str, name: &str| parameter(Url::parse(url)?.query?, name);
        assert_eq!(get("http://h/?k=v%20w+x", "k").as_deref(), Some("v w x"));
        assert_eq!(get("http://h/?a&k=1=2&k=3", "k").as_deref(), Some("1=2"));
        assert_eq!(get("http://h/?k", "k").as_deref(), Some(""));
        assert_eq!(get("http://h/?a%20b=1", "a b"), None);
        assert_eq!(get("http://h/", "k"), None);
    }

    #[test]
    fn encoding_and_decoding() {
        assert_eq!(encode("a b&é*-_.~+%"), "a+b%26%C3%A9*-_.%7E%2B%25");
        assert_eq!(decode("a+b%26c%2F%C3%A9").unwrap(), "a b&c/é");
        assert_eq!(
            decode("%ED%A0%80|%C3é|%E2%82x").unwrap(),
            "\u{fffd}|\u{fffd}é|\u{fffd}x"
        );
        for bad in ["%", "%4", "%zz", "%-1", "%+1"] {
            assert!(decode(bad).is_err(), "{bad}");
        }
    }
}
