//! `$N` parameter binding.

use arneb_sql_parser::DollarPlaceholder;

fn highest_index(positions: &[DollarPlaceholder]) -> usize {
    positions
        .iter()
        .map(|p: &DollarPlaceholder| p.number)
        .max()
        .unwrap_or(0)
}

/// Substitute `$1`, `$2`, ... placeholders with parameter values, each
/// already a SQL literal. Shared by pgwire's extended protocol and the
/// embedding API's prepared statements.
///
/// One pass over the placeholders the SQL tokenizer finds, so a `$N` inside
/// a string literal, a quoted identifier or a comment stays as written, and
/// a parameter value is never scanned again (a value containing `$1` cannot
/// pull another parameter into the statement). A `$N` with no matching
/// parameter is left for the parser to reject. SQL that does not tokenize is
/// returned unchanged so the parser reports the syntax error.
pub fn bind_parameters(sql: &str, params: &[String]) -> String {
    let Ok(placeholders) = arneb_sql_parser::dollar_placeholders(sql) else {
        return sql.to_string();
    };
    render(sql, &placeholders, params, sql.len())
}

/// A prepared statement's numbered SQL and the byte ranges to replace on each bind.
pub struct ParameterTemplate {
    sql: std::sync::Arc<str>,
    positions: Vec<DollarPlaceholder>,
    count: usize,
}

impl ParameterTemplate {
    /// Normalize positional parameters once, preserving quoted text and comments.
    pub fn parse(sql: &str) -> Result<Self, arneb_common::error::ParseError> {
        let (sql, positions) = arneb_sql_parser::number_question_marks(sql)?;
        Self::new(sql.into(), positions)
    }

    /// Cache only numbered placeholders for pgwire, leaving question marks intact.
    pub fn numbered(sql: &str) -> Result<Self, arneb_common::error::ParseError> {
        let positions = arneb_sql_parser::dollar_placeholders(sql)?;
        Self::new(sql.into(), positions)
    }

    fn new(
        sql: std::sync::Arc<str>,
        positions: Vec<DollarPlaceholder>,
    ) -> Result<Self, arneb_common::error::ParseError> {
        if positions.iter().any(|p: &DollarPlaceholder| p.number == 0) {
            return Err(arneb_common::error::ParseError::InvalidSyntax(
                "parameter indices start at 1".into(),
            ));
        }

        Ok(Self {
            sql,
            count: highest_index(&positions),
            positions,
        })
    }

    /// The normalized statement, without parameter values.
    pub fn sql(&self) -> &std::sync::Arc<str> {
        &self.sql
    }

    /// The highest parameter number, or zero for a read with no parameters.
    pub fn count(&self) -> usize {
        self.count
    }

    /// Substitute preformatted literals using the cached byte ranges.
    pub fn bind_literals(&self, values: &[String]) -> String {
        render(&self.sql, &self.positions, values, self.sql.len())
    }

    /// Reserve the exact output size before allocating or substituting literals.
    pub fn bind<E>(
        &self,
        values: &[String],
        reserve: impl FnOnce(usize) -> Result<(), E>,
    ) -> Result<String, E> {
        let mut size = self.sql.len();

        for p in &self.positions {
            if let Some(value) = values.get(p.number - 1) {
                size = (size - p.range.len()).saturating_add(value.len());
            }
        }

        reserve(size)?;

        Ok(render(&self.sql, &self.positions, values, size))
    }
}

fn render(
    sql: &str,
    placeholders: &[DollarPlaceholder],
    params: &[String],
    capacity: usize,
) -> String {
    let mut bound = String::with_capacity(capacity);
    let mut copied = 0;
    for placeholder in placeholders {
        let Some(literal) = placeholder
            .number
            .checked_sub(1)
            .and_then(|i: usize| params.get(i))
        else {
            continue;
        };
        bound.push_str(&sql[copied..placeholder.range.start]);
        bound.push_str(literal);
        copied = placeholder.range.end;
    }
    bound.push_str(&sql[copied..]);
    bound
}

/// How many parameters `sql` takes: the highest `$N` it uses outside
/// string literals, quoted identifiers and comments (`$1` and `$3` take
/// three, as in PostgreSQL). `None` when the SQL does not tokenize.
pub fn parameter_count(sql: &str) -> Option<usize> {
    let placeholders = arneb_sql_parser::dollar_placeholders(sql).ok()?;
    Some(highest_index(&placeholders))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbered_template_reuses_positions_without_normalizing_question_marks() {
        let query = ParameterTemplate::numbered("SELECT $2, ?, $1, $2, '$8' /* $5 */").unwrap();

        assert_eq!(query.count(), 2);

        for value in ["1", "'$2'", "NULL"] {
            let args = [value.to_owned(), "42".to_owned()];

            assert_eq!(
                query.bind_literals(&args),
                format!("SELECT 42, ?, {value}, 42, '$8' /* $5 */")
            );
        }

        assert!(ParameterTemplate::numbered("SELECT $0").is_err());
    }

    #[test]
    fn cached_bindings_reserve_the_exact_rendered_size() {
        let template = ParameterTemplate::parse("SELECT $2, $1, $2, '$2'").unwrap();

        assert_eq!(template.count(), 2);

        for value in ["0", "'é'", "'$1'"] {
            let args = vec![value.to_string(), "42".into()];
            let expected = bind_parameters(template.sql(), &args);
            let sql = template
                .bind(&args, |size: usize| {
                    assert_eq!(size, expected.len());
                    Ok::<_, ()>(())
                })
                .unwrap();
            assert_eq!(sql, expected);
        }

        assert!(ParameterTemplate::parse("SELECT $0").is_err());
    }

    #[test]
    fn parameter_count_is_the_highest_placeholder() {
        assert_eq!(parameter_count("SELECT 1"), Some(0));
        assert_eq!(parameter_count("SELECT $1, $1"), Some(1));
        assert_eq!(parameter_count("SELECT $3 + $1"), Some(3));
        assert_eq!(parameter_count("SELECT '$2', $1 -- $4"), Some(1));
    }

    #[test]
    fn bind_parameters_substitutes_each_placeholder_once() {
        let params = ["'x'".to_string(), "2".to_string()];
        assert_eq!(
            bind_parameters("SELECT $1, $2, $1", &params),
            "SELECT 'x', 2, 'x'"
        );
    }

    /// A parameter value is never rescanned: a value that contains `$1`
    /// stays inside its literal, so a quote in another parameter cannot
    /// close that literal and inject SQL.
    #[test]
    fn a_parameter_value_containing_a_placeholder_is_not_rebound() {
        let params = ["'''); DROP TABLE t; --'".to_string(), "'$1'".to_string()];
        let bound = bind_parameters("SELECT * FROM t WHERE a = $1 AND b = $2", &params);
        assert_eq!(
            bound,
            "SELECT * FROM t WHERE a = '''); DROP TABLE t; --' AND b = '$1'"
        );
        let Ok(arneb_sql_parser::ast::Statement::Query { .. }) = arneb_sql_parser::parse(&bound)
        else {
            panic!("bound SQL must stay a single query: {bound}");
        };
    }

    #[test]
    fn placeholders_inside_quotes_and_comments_are_left_alone() {
        let params = ["1".to_string()];
        assert_eq!(
            bind_parameters("SELECT '$1' AS \"$1\" -- $1\n , $1", &params),
            "SELECT '$1' AS \"$1\" -- $1\n , 1"
        );
    }

    #[test]
    fn a_placeholder_beyond_the_parameters_is_left_for_the_parser() {
        let params = ["1".to_string()];
        assert_eq!(bind_parameters("SELECT $1, $2", &params), "SELECT 1, $2");
        assert_eq!(bind_parameters("SELECT $0", &params), "SELECT $0");
        assert_eq!(bind_parameters("SELECT $10", &params), "SELECT $10");
    }
}
