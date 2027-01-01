//! `max_recursion_depth`: how many steps a recursive query may take. A
//! session property for Trino clients, and `SET` / `SHOW` / `RESET
//! max_recursion_depth` on pgwire, stored per connection.

use arneb_planner::{default_max_recursion_depth, parse_max_recursion_depth};

use crate::metadata::MetadataResult;
use crate::session::keyword;

pub(crate) const MAX_RECURSION_DEPTH: &str = "max_recursion_depth";

/// A connection's `max_recursion_depth`; `None` is the server's default.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SessionDepth(pub(crate) Option<usize>);

impl SessionDepth {
    /// The result of `SHOW max_recursion_depth`.
    pub(crate) fn show(self) -> MetadataResult {
        let depth = self.0.unwrap_or_else(default_max_recursion_depth);
        crate::session::show_result(MAX_RECURSION_DEPTH, &depth.to_string())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Command {
    /// The new value (`None`: the default) and the command tag.
    Set(Option<usize>, &'static str),
    Show,
}

/// Parse a `max_recursion_depth` command. `None`: not one. `Some(Err)`: an
/// invalid value (SQLSTATE `22023`).
pub(crate) fn parse(sql: &str) -> Option<Result<Command, String>> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let whole = |rest| {
        keyword(rest, MAX_RECURSION_DEPTH)
            .filter(|rest| rest.trim().is_empty())
            .is_some()
    };
    if let Some(rest) = keyword(sql, "show") {
        return whole(rest).then_some(Ok(Command::Show));
    }
    if let Some(rest) = keyword(sql, "reset") {
        return whole(rest).then_some(Ok(Command::Set(None, "RESET")));
    }
    let rest = keyword(sql, "set")?;
    let rest = keyword(rest, "session")
        .or_else(|| keyword(rest, "local"))
        .unwrap_or(rest);
    let rest = keyword(rest, MAX_RECURSION_DEPTH)?.trim_start();
    let value = rest
        .strip_prefix('=')
        .or_else(|| keyword(rest, "to"))?
        .trim();
    if value.eq_ignore_ascii_case("default") {
        return Some(Ok(Command::Set(None, "SET")));
    }
    Some(
        parse_max_recursion_depth(value.trim_matches('\''))
            .map(|depth| Command::Set(Some(depth), "SET"))
            .map_err(|e| format!("invalid value for parameter \"{MAX_RECURSION_DEPTH}\": {e}")),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_set_show_reset() {
        let set = |depth| Some(Ok(Command::Set(depth, "SET")));
        assert_eq!(parse("SET max_recursion_depth = 50"), set(Some(50)));
        assert_eq!(
            parse("set session max_recursion_depth to '7';"),
            set(Some(7))
        );
        assert_eq!(parse("SET max_recursion_depth TO DEFAULT"), set(None));
        assert_eq!(
            parse("RESET max_recursion_depth"),
            Some(Ok(Command::Set(None, "RESET")))
        );
        assert_eq!(parse("SHOW max_recursion_depth"), Some(Ok(Command::Show)));
        for bad in ["0", "-1", "many", "1.5"] {
            let sql = format!("SET max_recursion_depth = {bad}");
            assert!(matches!(parse(&sql), Some(Err(_))), "{sql}");
        }
        assert_eq!(parse("SET statement_timeout = 5"), None);
        assert_eq!(parse("SHOW max_recursion_depths"), None);
    }
}
