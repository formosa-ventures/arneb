//! Query tags from clients that have no `tags` field to send: Trino's
//! `X-Trino-Client-Tags` and `X-Trino-Source` headers, and on pgwire
//! `application_name` and `arneb.query_tags`. They end up where the agent
//! API's `tags` do (`system.runtime.queries`, the queries API, the audit
//! entry of a kill).
//!
//! Tags describe a query and never decide whether it runs. What a client
//! sends on its own (headers, startup parameters) is therefore cleaned, not
//! refused; only `SET arneb.query_tags`, which asks for tags by name,
//! reports a bad value.

use arneb_scheduler::{format_query_tags, QueryTags};

use crate::agent::{
    tag_value, truncate_on_char_boundary, validate_tags, MAX_TAGS, MAX_TAG_KEY_BYTES,
};
use crate::metadata::MetadataResult;
use crate::session::keyword;

/// The tag, `SET` parameter and startup parameter of a pgwire client's name.
const APPLICATION_NAME: &str = "application_name";
/// The `SET` and startup parameter holding a pgwire client's tags.
const QUERY_TAGS: &str = "arneb.query_tags";

/// The `key=value` pairs of a comma-separated list. An entry without `=` (a
/// plain Trino client tag, `etl`) is the key with the value `true`.
fn pairs(list: &str) -> impl Iterator<Item = (&str, &str)> {
    list.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| match entry.split_once('=') {
            Some((key, value)) => (key.trim(), value.trim()),
            None => (entry, "true"),
        })
}

/// Adds a tag, made valid; dropped when nothing is left of it, when the key
/// is taken, or when there are already [`MAX_TAGS`].
fn add(tags: &mut QueryTags, key: &str, value: &str) {
    let mut key: String = key
        .chars()
        .map(|c| match c {
            '_' | '-' | '.' => c,
            c if c.is_ascii_alphanumeric() => c,
            _ => '_',
        })
        .collect();
    truncate_on_char_boundary(&mut key, MAX_TAG_KEY_BYTES);
    if key.is_empty() || tags.contains_key(&key) || tags.len() >= MAX_TAGS {
        return;
    }
    if let Some(value) = tag_value(value) {
        tags.insert(key, value);
    }
}

/// The tags of a Trino client: its client tags, then its source as `source`.
pub(crate) fn from_trino<'a>(
    client_tags: impl Iterator<Item = &'a str>,
    source: Option<&str>,
) -> QueryTags {
    let mut tags = QueryTags::new();
    for (key, value) in client_tags.flat_map(pairs) {
        add(&mut tags, key, value);
    }
    if let Some(source) = source {
        add(&mut tags, "source", source);
    }
    tags
}

/// What a pgwire connection `SET`; `None` leaves the startup parameter.
#[derive(Debug, Clone, Default)]
pub(crate) struct SessionTags {
    application_name: Option<String>,
    query_tags: Option<QueryTags>,
}

impl SessionTags {
    /// The connection's application name, given its startup parameters.
    fn application_name<'a>(&'a self, startup: &'a Startup) -> &'a str {
        self.application_name
            .as_deref()
            .or_else(|| startup.get(APPLICATION_NAME).map(String::as_str))
            .unwrap_or_default()
    }

    fn query_tags(&self, startup: &Startup) -> QueryTags {
        self.query_tags.clone().unwrap_or_else(|| {
            let mut tags = QueryTags::new();
            for (key, value) in startup.get(QUERY_TAGS).into_iter().flat_map(|t| pairs(t)) {
                add(&mut tags, key, value);
            }
            tags
        })
    }

    /// The tags of the connection's next statement.
    pub(crate) fn effective(&self, startup: &Startup) -> QueryTags {
        let mut tags = self.query_tags(startup);
        add(&mut tags, APPLICATION_NAME, self.application_name(startup));
        tags
    }

    /// Applies a `SET` / `RESET`; `SHOW` changes nothing.
    pub(crate) fn apply(&mut self, command: Command) {
        match command {
            Command::SetName(name) => self.application_name = Some(name),
            Command::SetTags(tags) => self.query_tags = Some(tags),
            Command::Default(Parameter::Name, _) => self.application_name = None,
            Command::Default(Parameter::Tags, _) => self.query_tags = None,
            Command::Show(_) => {}
        }
    }

    /// The `SHOW` result of `parameter`.
    pub(crate) fn show(&self, parameter: Parameter, startup: &Startup) -> MetadataResult {
        match parameter {
            Parameter::Name => {
                crate::session::show_result(APPLICATION_NAME, self.application_name(startup))
            }
            Parameter::Tags => crate::session::show_result(
                QUERY_TAGS,
                &format_query_tags(&self.query_tags(startup)).unwrap_or_default(),
            ),
        }
    }
}

/// A connection's startup parameters.
type Startup = std::collections::HashMap<String, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Parameter {
    Name,
    Tags,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Command {
    SetName(String),
    SetTags(QueryTags),
    /// `SET ... TO DEFAULT` or `RESET`, with its command tag.
    Default(Parameter, &'static str),
    Show(Parameter),
}

impl Command {
    /// The command tag of a `SET` / `RESET` (`None` for `SHOW`).
    pub(crate) fn tag(&self) -> Option<&'static str> {
        match self {
            Self::SetName(_) | Self::SetTags(_) => Some("SET"),
            Self::Default(_, tag) => Some(tag),
            Self::Show(_) => None,
        }
    }
}

/// The parameter `sql` starts with, and the rest.
fn parameter(sql: &str) -> Option<(Parameter, &str)> {
    keyword(sql, APPLICATION_NAME)
        .map(|rest| (Parameter::Name, rest))
        .or_else(|| keyword(sql, QUERY_TAGS).map(|rest| (Parameter::Tags, rest)))
}

/// Parse a command on `application_name` or `arneb.query_tags`. `None`: not
/// one. `Some(Err)`: an invalid value (SQLSTATE `22023`).
pub(crate) fn parse(sql: &str) -> Option<Result<Command, String>> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let whole = |rest| {
        parameter(rest)
            .filter(|(_, rest)| rest.trim().is_empty())
            .map(|(p, _)| p)
    };
    if let Some(rest) = keyword(sql, "show") {
        return whole(rest).map(|p| Ok(Command::Show(p)));
    }
    if let Some(rest) = keyword(sql, "reset") {
        return whole(rest).map(|p| Ok(Command::Default(p, "RESET")));
    }
    let rest = keyword(sql, "set")?;
    let rest = keyword(rest, "session")
        .or_else(|| keyword(rest, "local"))
        .unwrap_or(rest);
    let (parameter, rest) = parameter(rest)?;
    let rest = rest.trim_start();
    let value = rest
        .strip_prefix('=')
        .or_else(|| keyword(rest, "to"))?
        .trim();
    if value.eq_ignore_ascii_case("default") {
        return Some(Ok(Command::Default(parameter, "SET")));
    }
    let value = unquote(value);
    Some(match parameter {
        Parameter::Name => Ok(Command::SetName(value)),
        Parameter::Tags => {
            let mut tags: QueryTags = pairs(&value)
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect();
            validate_tags(&mut tags)
                .map(|()| Command::SetTags(tags))
                .map_err(|e| {
                    format!(
                        "invalid value for parameter \"{QUERY_TAGS}\": {}",
                        e.message
                    )
                })
        }
    })
}

/// The text of a `'...'` or `"..."` value, or a bare one as it is.
fn unquote(value: &str) -> String {
    for quote in ["'", "\""] {
        if let Some(inner) = value
            .strip_prefix(quote)
            .and_then(|v| v.strip_suffix(quote))
        {
            return inner.replace(&quote.repeat(2), quote);
        }
    }
    value.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tags(pairs: &[(&str, &str)]) -> QueryTags {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn trino_tags_are_cleaned_and_never_refused() {
        let of = |list: &str, source| from_trino([list].into_iter(), source);
        assert_eq!(
            of("agent=claude-code, etl", Some("trino-cli")),
            tags(&[
                ("agent", "claude-code"),
                ("etl", "true"),
                ("source", "trino-cli")
            ])
        );
        assert_eq!(of("", None), QueryTags::new());
        // Bad keys and values are made valid, empty ones dropped.
        assert_eq!(
            of("a b=1,=2,k=,url=x=y,,", Some(" ")),
            tags(&[("a_b", "1"), ("url", "x=y")])
        );
        // A client tag wins over the header it stands for.
        assert_eq!(of("source=mine", Some("cli")), tags(&[("source", "mine")]));

        let many: Vec<String> = (0..40)
            .map(|i| format!("k{i}={}", "v".repeat(400)))
            .collect();
        let mut kept = of(&many.join(","), Some("cli"));
        assert_eq!(kept.len(), MAX_TAGS);
        validate_tags(&mut kept).unwrap();
        let mut long = of(&"k".repeat(200), None);
        assert_eq!(long.len(), 1);
        validate_tags(&mut long).unwrap();
    }

    #[test]
    fn parses_set_show_and_reset() {
        let ok = |sql: &str| parse(sql).unwrap().unwrap();
        for sql in [
            "SET application_name = 'My App'",
            "set session application_name to 'My App';",
            "SET application_name TO \"My App\"",
        ] {
            assert_eq!(ok(sql), Command::SetName("My App".into()), "{sql}");
        }
        assert_eq!(
            ok("SET application_name = 'it''s'"),
            Command::SetName("it's".into())
        );
        assert_eq!(
            ok("SET arneb.query_tags = 'agent=claude-code,task=daily report'"),
            Command::SetTags(tags(&[("agent", "claude-code"), ("task", "daily report")]))
        );
        assert_eq!(
            ok("SET arneb.query_tags = ''"),
            Command::SetTags(QueryTags::new())
        );
        let default = ok("SET application_name TO DEFAULT");
        assert_eq!(default.tag(), Some("SET"));
        assert_eq!(ok("RESET arneb.query_tags").tag(), Some("RESET"));
        assert_eq!(ok("SHOW application_name"), Command::Show(Parameter::Name));
        for bad in ["a b=1", "k=", "=v"] {
            let error = parse(&format!("SET arneb.query_tags = '{bad}'"))
                .unwrap()
                .unwrap_err();
            assert!(error.contains("arneb.query_tags"), "{error}");
        }
        for other in [
            "SET application_names = 'x'",
            "SHOW arneb.query_tags_x",
            "SET search_path = x",
            "SELECT 1",
        ] {
            assert_eq!(parse(other), None, "{other}");
        }
    }

    #[test]
    fn a_set_value_wins_over_the_startup_parameter() {
        let startup = Startup::from([
            (APPLICATION_NAME.to_owned(), "psql".to_owned()),
            (QUERY_TAGS.to_owned(), "team=bi".to_owned()),
        ]);
        let mut session = SessionTags::default();
        let run = |session: &mut SessionTags, sql: &str| {
            session.apply(parse(sql).unwrap().unwrap());
            session.effective(&startup)
        };
        let initial = tags(&[("application_name", "psql"), ("team", "bi")]);
        assert_eq!(session.effective(&startup), initial);
        assert_eq!(
            run(&mut session, "SET application_name = 'etl'"),
            tags(&[("application_name", "etl"), ("team", "bi")])
        );
        assert_eq!(
            run(&mut session, "SET arneb.query_tags = 'agent=x'"),
            tags(&[("agent", "x"), ("application_name", "etl")])
        );
        run(&mut session, "RESET arneb.query_tags");
        assert_eq!(run(&mut session, "RESET application_name"), initial);
        // An empty name is no tag.
        assert_eq!(
            run(&mut session, "SET application_name = ''"),
            tags(&[("team", "bi")])
        );
    }
}
