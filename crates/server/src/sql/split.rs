//! Splits `arneb sql` input into SQL statements and meta commands.
//!
//! A statement ends at a `;` outside a string, quoted identifier or
//! comment. A line that starts with `.` or `\` where a statement would
//! start is a meta command (`.tables`, `\d t`); it ends at the line's end.

/// One piece of input to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Item {
    /// A SQL statement, without its terminating `;`.
    Sql(String),
    /// A meta command line, trimmed (`.tables`, `\d t`).
    Meta(String),
}

/// What [`split`] found: the complete items, and the text after the last
/// one when it holds an unfinished statement.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Split {
    pub(crate) items: Vec<Item>,
    /// A statement with no terminating `;` yet (or an open string or
    /// comment). `None` when only whitespace and comments follow the
    /// last item.
    pub(crate) rest: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Normal,
    /// Inside `'...'`; `''` is an escaped quote.
    String,
    /// Inside `"..."`; `""` is an escaped quote.
    Identifier,
    /// Inside `/* ... */`.
    BlockComment,
}

/// Splits `input` into statements and meta commands.
pub(crate) fn split(input: &str) -> Split {
    let mut items = Vec::new();
    let mut current = String::new();
    // Whether `current` holds anything besides whitespace and comments.
    let mut has_sql = false;
    let mut state = State::Normal;

    for line in input.split_inclusive('\n') {
        if state == State::Normal && !has_sql {
            let trimmed = line.trim_start();
            if trimmed.starts_with('.') || trimmed.starts_with('\\') {
                items.push(Item::Meta(trimmed.trim_end().to_string()));
                current.clear();
                continue;
            }
        }
        let mut chars = line.char_indices().peekable();
        while let Some((_, c)) = chars.next() {
            let next = chars.peek().map(|&(_, n)| n);
            match state {
                State::Normal => match c {
                    ';' => {
                        if has_sql {
                            items.push(Item::Sql(current.trim().to_string()));
                        }
                        current.clear();
                        has_sql = false;
                        continue;
                    }
                    '\'' => {
                        state = State::String;
                        has_sql = true;
                    }
                    '"' => {
                        state = State::Identifier;
                        has_sql = true;
                    }
                    '-' if next == Some('-') => {
                        // A line comment: the rest of the line.
                        let (start, _) = chars.next().expect("peeked");
                        current.push('-');
                        current.push_str(&line[start..]);
                        break;
                    }
                    '/' if next == Some('*') => {
                        chars.next();
                        current.push_str("/*");
                        state = State::BlockComment;
                        continue;
                    }
                    c if c.is_whitespace() => {}
                    _ => has_sql = true,
                },
                State::String | State::Identifier => {
                    let quote = if state == State::String { '\'' } else { '"' };
                    if c == quote {
                        if next == Some(quote) {
                            chars.next();
                            current.push(c);
                        } else {
                            state = State::Normal;
                        }
                    }
                }
                State::BlockComment => {
                    if c == '*' && next == Some('/') {
                        chars.next();
                        current.push_str("*/");
                        state = State::Normal;
                        continue;
                    }
                }
            }
            current.push(c);
        }
    }

    let rest = (has_sql || state != State::Normal).then(|| current.trim().to_string());
    Split { items, rest }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql(s: &str) -> Item {
        Item::Sql(s.to_string())
    }

    fn meta(s: &str) -> Item {
        Item::Meta(s.to_string())
    }

    #[test]
    fn statements_end_at_semicolons() {
        let s = split("SELECT 1; SELECT 2;\nSELECT\n  3;");
        assert_eq!(
            s.items,
            vec![sql("SELECT 1"), sql("SELECT 2"), sql("SELECT\n  3")]
        );
        assert_eq!(s.rest, None);
    }

    #[test]
    fn a_statement_without_a_semicolon_is_the_rest() {
        let s = split("SELECT 1; SELECT\n 2");
        assert_eq!(s.items, vec![sql("SELECT 1")]);
        assert_eq!(s.rest.as_deref(), Some("SELECT\n 2"));
    }

    #[test]
    fn semicolons_in_strings_identifiers_and_comments_do_not_end_a_statement() {
        let s =
            split("SELECT 'a;b', 'it''s;' AS \"x;\"\"y\" -- not; here\n/* nor; here */ FROM t;");
        assert_eq!(
            s.items,
            vec![sql(
                "SELECT 'a;b', 'it''s;' AS \"x;\"\"y\" -- not; here\n/* nor; here */ FROM t"
            )]
        );
        assert_eq!(s.rest, None);
    }

    #[test]
    fn an_open_string_or_comment_is_unfinished() {
        assert_eq!(split("SELECT 'a;").rest.as_deref(), Some("SELECT 'a;"));
        assert_eq!(split("/* a;").rest.as_deref(), Some("/* a;"));
    }

    #[test]
    fn comments_and_blank_statements_are_dropped() {
        let s = split("-- a comment\n;;  /* b */ ;\n");
        assert_eq!(s.items, vec![]);
        assert_eq!(s.rest, None);
    }

    #[test]
    fn meta_commands_take_their_line_where_a_statement_would_start() {
        let s = split(".tables\n  \\d t  \nSELECT 1;\n\\timing on\nSELECT\n.5;");
        assert_eq!(
            s.items,
            vec![
                meta(".tables"),
                meta("\\d t"),
                sql("SELECT 1"),
                meta("\\timing on"),
                // Inside a statement, a line starting with `.` is SQL.
                sql("SELECT\n.5"),
            ]
        );
    }
}
