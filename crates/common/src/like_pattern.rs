//! The rewrite of `x LIKE pattern ESCAPE 'c'` into the LIKE kernel's form,
//! shared by the `like_escape` function (a pattern computed per row) and
//! the planner (a constant pattern, rewritten once).

/// `pattern`, written with `escape` as its escape character, in the LIKE
/// kernel's backslash-escaped form. An empty `escape` means no escape
/// character, as in PostgreSQL. The error is the message to report.
pub fn backslash_escaped(pattern: &str, escape: &str) -> Result<String, &'static str> {
    let mut it = escape.chars();
    let escape = match (it.next(), it.next()) {
        (None, _) => None,
        (Some(c), None) => Some(c),
        _ => return Err("invalid escape string: must be one character"),
    };
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            let next = chars
                .next()
                .ok_or("LIKE pattern must not end with escape character")?;
            if matches!(next, '%' | '_' | '\\') {
                out.push('\\');
            }
            out.push(next);
        } else if c == '\\' {
            out.push_str("\\\\");
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_escapes_into_backslashes() {
        assert_eq!(backslash_escaped("a!%b\\_", "!").unwrap(), "a\\%b\\\\_");
        assert_eq!(backslash_escaped("a!!", "!").unwrap(), "a!");
        assert_eq!(backslash_escaped("a!%", "").unwrap(), "a!%");
        assert!(backslash_escaped("a!", "!").is_err());
        assert!(backslash_escaped("a", "!!").is_err());
    }
}
