//! Limits on how deep a statement nests.
//!
//! Parsing, planning and running a statement recurse over its tree. A tree
//! without a limit overflows some thread's stack, which aborts the process,
//! so past a limit a query fails with an error instead.
//!
//! [`check_tokens`] reads the depth off the tokens, before there is a tree.
//! sqlparser limits its own recursion, but it reads `a + b + c + ...` in a
//! loop: the tree it returns is one level deep per operator, and whatever
//! walks or drops that tree recurses that deep. [`Level`] and [`copy_nodes`]
//! then count what the converter builds.

use std::cell::Cell;

use arneb_common::error::ParseError;
use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, TokenWithSpan};

/// How deep brackets, `CASE` expressions and prefix operators (`NOT`, `-`)
/// may nest. sqlparser recurses for each of them.
const MAX_BRACKETS: usize = 50;

/// How far sqlparser may recurse, by its own count: for a bracket once per
/// precedence of its operators at most, and a few times for a query.
pub(crate) const PARSER_RECURSION: usize = 20 * MAX_BRACKETS;

/// How deep expressions may nest, over subqueries too. `a + b + c` nests one
/// level per operator. A chain of `AND` or of `OR` does not, because the
/// converter balances it.
pub(crate) const MAX_EXPRESSION_DEPTH: usize = 1000;

/// How many `UNION`, `INTERSECT` and `EXCEPT` operations may follow each
/// other. The planner refuses a chain far below this, and says so better.
const MAX_SET_OPERATIONS: usize = 5000;

/// How many `AND`s and `OR`s, or set operations, may follow each other.
const MAX_LINKS: usize = 100_000;

/// The deepest tree sqlparser may build: [`crate::parse`] reserves a stack
/// that fits it. The limits above keep any real statement far below it.
const MAX_PARSED_DEPTH: usize = 5 * MAX_LINKS;

/// How many expressions `COALESCE` and `NULLIF` may copy in one statement.
/// The `CASE` they stand for repeats an argument, so nested calls double
/// the expression at every level.
const MAX_COPIES: usize = 1_000_000;

fn too_deep(limit: String) -> ParseError {
    ParseError::UnsupportedFeature(format!("query is too deeply nested: the limit is {limit}"))
}

/// The error of a statement past [`MAX_BRACKETS`].
pub(crate) fn brackets_too_deep() -> ParseError {
    too_deep(format!(
        "{MAX_BRACKETS} levels of brackets, CASE expressions and prefix operators"
    ))
}

fn expressions_too_deep() -> ParseError {
    too_deep(format!(
        "{MAX_EXPRESSION_DEPTH} levels of expressions (a chain of an operator other than AND \
         and OR takes one level per operator)"
    ))
}

/// Checks the number of `AND`s and `OR`s, or of set operations, in a row.
pub(crate) fn check_links(links: usize) -> Result<(), ParseError> {
    if links > MAX_LINKS {
        return Err(too_deep(format!(
            "{MAX_LINKS} AND, OR or set operators in a row"
        )));
    }
    Ok(())
}

/// What a token says about the one after it.
#[derive(Clone, Copy, PartialEq)]
enum After {
    /// An operand has ended: an infix operator or the end of the expression
    /// follows.
    Operand,
    /// An operand has to follow.
    Operator,
    /// A keyword that can also be a name, such as `date`.
    Unknown,
}

fn after(token: &Token) -> After {
    match token {
        Token::Word(word) => match word.keyword {
            Keyword::NoKeyword | Keyword::NULL | Keyword::TRUE | Keyword::FALSE | Keyword::END => {
                After::Operand
            }
            Keyword::NOT
            | Keyword::SELECT
            | Keyword::WHERE
            | Keyword::ON
            | Keyword::HAVING
            | Keyword::BY
            | Keyword::WHEN
            | Keyword::THEN
            | Keyword::ELSE => After::Operator,
            _ if precedence(token).is_some() => After::Operator,
            _ => After::Unknown,
        },
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::EscapedStringLiteral(_)
        | Token::NationalStringLiteral(_)
        | Token::HexStringLiteral(_)
        | Token::DollarQuotedString(_)
        | Token::Placeholder(_)
        | Token::RParen
        | Token::RBracket => After::Operand,
        _ => After::Operator,
    }
}

const PRECEDENCES: usize = 8;
const OR: usize = 0;
const AND: usize = 1;
const PLUS: usize = 5;

/// How tightly an infix operator Arneb supports binds, `OR` loosest, in the
/// order of sqlparser's `Precedence`.
fn precedence(token: &Token) -> Option<usize> {
    Some(match token {
        Token::Word(word) => match word.keyword {
            Keyword::OR => OR,
            Keyword::AND => AND,
            Keyword::IS => 2,
            Keyword::LIKE => 3,
            Keyword::IN | Keyword::BETWEEN => 4,
            _ => return None,
        },
        Token::Eq
        | Token::Neq
        | Token::Lt
        | Token::LtEq
        | Token::Gt
        | Token::GtEq
        | Token::Tilde
        | Token::TildeAsterisk
        | Token::ExclamationMarkTilde
        | Token::ExclamationMarkTildeAsterisk => 4,
        Token::Plus | Token::Minus => PLUS,
        Token::Mul | Token::Div | Token::Mod | Token::StringConcat => 6,
        Token::DoubleColon => 7,
        _ => return None,
    })
}

/// What the scan has seen in one bracket, in one `CASE`, or outside of any.
#[derive(Default)]
struct Scope {
    /// Opened by the word `CASE`: a column of that name has no `END`.
    case: bool,

    // What is certain, for the errors.
    /// The brackets, CASEs and prefix operators nested in this scope.
    brackets: usize,
    /// Prefix operators whose operand is being read: a NOT applies up to the
    /// next AND, a sign to the operand after it.
    nots: usize,
    signs: usize,
    /// Operators in a row, per precedence: those of one precedence nest to
    /// the left until a looser one ends the chain.
    chain: [usize; PRECEDENCES],

    // An upper bound on the depth of sqlparser's tree, in parts.
    /// The set operations in this scope.
    set_operations: usize,
    /// The deepest expression so far.
    deepest: usize,
    /// ANDs and ORs of the expression being read, and the deepest operand
    /// of them so far.
    links: usize,
    deepest_operand: usize,
    /// Operators of the operand being read, its deepest bracket, and the
    /// BETWEENs in it that wait for their AND.
    operators: usize,
    inner: usize,
    betweens: usize,
}

impl Scope {
    /// Counts an infix operator into its chain.
    fn link(&mut self, precedence: usize) -> Result<(), ParseError> {
        self.chain[precedence + 1..].fill(0);
        self.chain[precedence] += 1;
        if precedence <= AND {
            self.nots = 0;
            check_links(self.chain[precedence])
        } else if self.chain[precedence] > MAX_EXPRESSION_DEPTH {
            Err(expressions_too_deep())
        } else {
            Ok(())
        }
    }

    fn end_chains(&mut self) {
        self.chain = [0; PRECEDENCES];
        self.nots = 0;
        self.signs = 0;
    }

    fn end_operand(&mut self) {
        self.deepest_operand = self.deepest_operand.max(self.operators + self.inner);
        self.operators = 0;
        self.inner = 0;
        self.betweens = 0;
    }

    fn end_expression(&mut self) {
        self.end_operand();
        self.deepest = self.deepest.max(self.links + self.deepest_operand);
        self.links = 0;
        self.deepest_operand = 0;
        self.end_chains();
    }

    fn depth(&mut self) -> usize {
        self.end_expression();
        self.set_operations + self.deepest
    }

    /// Adds what a scope inside this one has seen; a CASE that turned out to
    /// be a column is no bracket.
    fn close(&mut self, mut scope: Scope, bracket: bool) {
        let brackets = scope.brackets + usize::from(bracket);
        self.brackets = self.brackets.max(self.nots + self.signs + brackets);
        self.inner = self.inner.max(scope.depth() + 1);
        self.signs = 0;
    }

    /// Counts a prefix operator, whose operand follows.
    fn prefix(&mut self, operator: Prefix) {
        match operator {
            Prefix::Not => self.nots += 1,
            Prefix::Sign => self.signs += 1,
        }
        self.brackets = self.brackets.max(self.nots + self.signs);
    }
}

enum Prefix {
    Not,
    Sign,
}

/// Refuses a statement whose tokens nest past a limit. Returns how deep
/// sqlparser's tree of it can be, in levels, at the most.
///
/// An error is certain: a chain of columns named like a clause, or of an
/// operator not in [`precedence`], is left to [`Level`]. The depth is the
/// other way round: a token counts unless it cannot add a level.
pub(crate) fn check_tokens(tokens: &[TokenWithSpan]) -> Result<usize, ParseError> {
    // The scopes around `scope`, outermost first.
    let mut outer: Vec<Scope> = Vec::new();
    let mut scope = Scope::default();
    let mut previous = &Token::EOF;
    let mut rest = tokens
        .iter()
        .map(|token| &token.token)
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .peekable();
    while let Some(token) = rest.next() {
        let position = after(previous);
        let keyword = keyword_of(token);
        match (token, keyword) {
            (Token::LParen | Token::LBracket | Token::LBrace, _) => {
                scope.operators += 1;
                outer.push(std::mem::take(&mut scope));
            }
            (Token::RParen | Token::RBracket | Token::RBrace, _) => {
                // A CASE without its END was a column in this bracket.
                while let Some(mut parent) = outer.pop() {
                    let column = scope.case;
                    parent.close(scope, !column);
                    scope = parent;
                    if !column {
                        break;
                    }
                }
            }
            (Token::Comma | Token::SemiColon, _) => scope.end_expression(),
            (Token::Word(_), Keyword::NoKeyword) => scope.signs = 0,
            (_, Keyword::CASE) => {
                let case = Scope {
                    case: true,
                    ..Scope::default()
                };
                outer.push(std::mem::replace(&mut scope, case));
            }
            (_, Keyword::END) if scope.case && position != After::Operator => {
                if let Some(mut parent) = outer.pop() {
                    parent.close(scope, true);
                    scope = parent;
                }
            }
            (_, Keyword::WHEN | Keyword::THEN | Keyword::ELSE)
                if scope.case && position == After::Operand =>
            {
                scope.end_expression();
            }
            (_, Keyword::AND) if scope.betweens > 0 => {
                scope.betweens -= 1;
                scope.links += 1;
            }
            (_, Keyword::AND | Keyword::OR) => {
                // After anything else it may be the name of a column.
                if position == After::Operand {
                    scope.end_operand();
                }
                scope.links += 1;
                scope.link(if keyword == Keyword::OR { OR } else { AND })?;
            }
            (_, Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT | Keyword::MINUS) => {
                if position == After::Operand {
                    scope.end_expression();
                }
                scope.end_chains();
                scope.operators += 1;
                scope.set_operations += 1;
                check_links(scope.set_operations)?;
            }
            // `IS NOT NULL` and `x NOT IN (...)` have one operator.
            (_, Keyword::NOT)
                if keyword_of(previous) != Keyword::IS
                    && !rest.peek().is_some_and(|next| is_negated_operator(next)) =>
            {
                scope.operators += 1;
                scope.prefix(Prefix::Not);
            }
            (Token::Word(_), _) => {
                scope.operators += 1;
                scope.signs = 0;
                match keyword {
                    Keyword::BETWEEN => scope.betweens += 1,
                    Keyword::SELECT
                    | Keyword::FROM
                    | Keyword::WHERE
                    | Keyword::ON
                    | Keyword::HAVING
                    | Keyword::WHEN
                    | Keyword::THEN
                    | Keyword::ELSE => scope.end_chains(),
                    _ => {}
                }
                if let Some(precedence) = precedence(token) {
                    scope.link(precedence)?;
                }
            }
            _ if after(token) == After::Operand => scope.signs = 0,
            _ => {
                scope.operators += 1;
                match precedence(token) {
                    Some(PLUS) if position == After::Operator => scope.prefix(Prefix::Sign),
                    Some(precedence) => scope.link(precedence)?,
                    None => {}
                }
            }
        }
        previous = token;
    }
    while let Some(mut parent) = outer.pop() {
        let bracket = !scope.case;
        parent.close(scope, bracket);
        scope = parent;
    }
    if scope.brackets > MAX_BRACKETS {
        return Err(brackets_too_deep());
    }
    let depth = scope.depth();
    if depth > MAX_PARSED_DEPTH {
        return Err(too_deep(format!("{MAX_PARSED_DEPTH} operators in a row")));
    }
    Ok(depth)
}

fn keyword_of(token: &Token) -> Keyword {
    match token {
        Token::Word(word) => word.keyword,
        _ => Keyword::NoKeyword,
    }
}

/// An operator that a NOT in front of it belongs to.
fn is_negated_operator(token: &Token) -> bool {
    matches!(
        keyword_of(token),
        Keyword::IN | Keyword::LIKE | Keyword::ILIKE | Keyword::BETWEEN | Keyword::NULL
    )
}

thread_local! {
    /// The levels of expressions around the one being converted.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
    /// The expressions converted so far on this thread, copies included.
    static NODES: Cell<usize> = const { Cell::new(0) };
    /// The copies among them, of this statement.
    static COPIES: Cell<usize> = const { Cell::new(0) };
}

/// Levels of the tree being built, for as long as what is inside them is
/// being converted.
pub(crate) struct Level(usize);

impl Level {
    /// Goes `levels` deeper; fails past [`MAX_EXPRESSION_DEPTH`].
    pub(crate) fn enter(levels: usize) -> Result<Self, ParseError> {
        let depth = check_depth(levels)?;
        DEPTH.set(depth);
        NODES.set(NODES.get().wrapping_add(1));
        Ok(Level(levels))
    }

    /// Goes below a chain of `operations` other than `UNION ALL`. One takes
    /// much less of the stack than a level of expressions, so this counts
    /// the chain as a part of its length.
    pub(crate) fn enter_set_operations(operations: usize) -> Result<Self, ParseError> {
        if operations > MAX_SET_OPERATIONS {
            return Err(too_deep(format!(
                "{MAX_SET_OPERATIONS} UNION, INTERSECT and EXCEPT operations in a row"
            )));
        }
        Self::enter(operations * MAX_EXPRESSION_DEPTH / MAX_SET_OPERATIONS)
    }
}

/// The depth `levels` below the expression being converted; fails past
/// [`MAX_EXPRESSION_DEPTH`].
pub(crate) fn check_depth(levels: usize) -> Result<usize, ParseError> {
    let depth = DEPTH.get() + levels;
    // One more for the operand below the last operator.
    if depth > MAX_EXPRESSION_DEPTH + 1 {
        return Err(expressions_too_deep());
    }
    Ok(depth)
}

impl Drop for Level {
    fn drop(&mut self) {
        DEPTH.set(DEPTH.get() - self.0);
    }
}

/// Starts counting the copies of a statement.
pub(crate) fn start_statement() {
    COPIES.set(0);
}

/// Runs `convert` and returns its result with the number of expressions in it.
pub(crate) fn count_nodes<T>(
    convert: impl FnOnce() -> Result<T, ParseError>,
) -> Result<(T, usize), ParseError> {
    let before = NODES.get();
    let converted = convert()?;
    Ok((converted, NODES.get().wrapping_sub(before)))
}

/// Counts `nodes` expressions that are about to be copied; fails past
/// [`MAX_COPIES`].
pub(crate) fn copy_nodes(nodes: usize) -> Result<(), ParseError> {
    let copies = COPIES.get().saturating_add(nodes);
    if copies > MAX_COPIES {
        return Err(too_deep(format!(
            "{MAX_COPIES} expressions repeated by nested COALESCE and NULLIF calls"
        )));
    }
    COPIES.set(copies);
    NODES.set(NODES.get().wrapping_add(nodes));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{parse, BinaryOp, Expr, QueryBody, SelectItem, Statement};

    /// `first`, then `n` times `next`.
    fn chain(first: &str, next: &str, n: usize) -> String {
        format!("SELECT {first}{}", next.repeat(n))
    }

    /// `n` times `open`, `inner`, `n` times `close`.
    fn nest(open: &str, inner: &str, close: &str, n: usize) -> String {
        format!("SELECT {}{inner}{}", open.repeat(n), close.repeat(n))
    }

    /// The error of a statement that nests too deeply.
    fn error(sql: &str) -> String {
        let error = parse(sql).expect_err("too deep").to_string();
        assert!(error.contains("too deeply nested"), "{error}");
        error
    }

    /// The expression a statement selects.
    fn selected(sql: &str) -> Expr {
        let Statement::Query { query, .. } = parse(sql).unwrap() else {
            panic!("a query");
        };
        let QueryBody::Select(mut select) = query.body else {
            panic!("a SELECT");
        };
        match select.projection.remove(0) {
            SelectItem::UnnamedExpr(expr) => expr,
            other => panic!("{other:?}"),
        }
    }

    /// The operands of a chain of `op`, in order, and how deep it nests.
    fn operands(expr: Expr, op: BinaryOp) -> (Vec<Expr>, usize) {
        match expr {
            Expr::BinaryOp {
                left,
                op: found,
                right,
                ..
            } if found == op => {
                let (mut operands, left) = self::operands(*left, op);
                let (more, right) = self::operands(*right, op);
                operands.extend(more);
                (operands, left.max(right) + 1)
            }
            operand => (vec![operand], 0),
        }
    }

    #[test]
    fn any_operator_chains_to_the_limit_and_no_further() {
        for (first, next) in [
            ("k", " + 1"),
            ("k", " - k"),
            ("k", " * k"),
            ("s", " || s"),
            ("b", " = TRUE"),
            ("k", " IS NULL"),
            ("k", "::int::bigint"),
            ("b", " IN (TRUE)"),
            ("b", " NOT IN (TRUE)"),
            ("b", " NOT BETWEEN FALSE AND TRUE"),
            ("a", "[1]"),
            ("date", " + date"),
            ("on", " + on"),
        ] {
            let levels = if next.contains("int::") { 2 } else { 1 };
            let longest = MAX_EXPRESSION_DEPTH / levels;
            assert!(parse(&chain(first, next, longest)).is_ok(), "{next}");
            for n in [longest + 1, 20_000] {
                let error = error(&chain(first, next, n));
                assert!(error.contains("the limit is 1000 levels"), "{error}");
            }
        }
        error(&chain("1", " + 1", 200_000));
    }

    #[test]
    fn a_chain_inside_brackets_counts_too() {
        let sum = |n| format!("(1{})", " + 1".repeat(n));
        for (before, after) in [
            ("abs(1 - ", ") IN (1, 2)"),
            ("CASE WHEN x = ", " THEN 1 END"),
        ] {
            error(&format!("SELECT {before}{}{after}", sum(20_000)));
        }
        // Over a subquery as well: 600 levels inside 600.
        let sql = |n| {
            format!(
                "SELECT (SELECT 1 WHERE 1 = {}){}",
                sum(n),
                " + 1".repeat(600)
            )
        };
        assert!(parse(&sql(300)).is_ok());
        error(&sql(600));
    }

    #[test]
    fn long_and_and_or_chains_keep_their_order_and_nest_little() {
        for (word, op) in [("AND", BinaryOp::And), ("OR", BinaryOp::Or)] {
            for (n, depth) in [(2, 1), (64, 63), (65, 7), (5000, 13)] {
                let terms: Vec<_> = (0..n).map(|i| format!("a{i}")).collect();
                let (operands, nested) = operands(
                    selected(&format!("SELECT {}", terms.join(&format!(" {word} ")))),
                    op,
                );
                assert_eq!(nested, depth, "{n} terms");
                let names: Vec<_> = operands.iter().map(ToString::to_string).collect();
                assert_eq!(names, terms);
            }
        }
    }

    #[test]
    fn a_chain_spans_its_text() {
        let sql = chain("a", " AND b", 5000);
        let span = selected(&sql).span();
        assert_eq!(
            (span.start.column, span.end.column),
            (8, sql.len() as u64 + 1)
        );
    }

    #[test]
    fn too_many_links_fail() {
        for op in ["AND", "OR"] {
            let error = error(&chain("a", &format!(" {op} a"), MAX_LINKS + 1));
            assert!(error.contains("the limit is 100000 AND, OR"), "{error}");
            // A column with a keyword's name hides the chain from the scan.
            parse(&chain("a", &format!(" {op} on {op} a"), MAX_LINKS / 2 + 1)).unwrap_err();
        }
        error(&chain("1", " UNION ALL SELECT 1", MAX_LINKS + 1));
        error(&chain("1", " UNION SELECT 1", MAX_SET_OPERATIONS + 1));
    }

    #[test]
    fn brackets_nest_to_the_limit_and_no_further() {
        for (open, inner, close, levels) in [
            ("(", "1", ")", 1),
            ("NOT ", "TRUE", "", 1),
            ("- ", "1", "", 1),
            ("CASE WHEN TRUE THEN ", "1", " END", 1),
            ("CASE ", "1", " WHEN 1 THEN 1 END", 1),
            ("abs(", "1", ")", 1),
            ("ARRAY[", "1", "]", 1),
            ("1 + (", "1", ")", 1),
            ("1 IN (", "1", ")", 1),
            ("(SELECT ", "1", ")", 1),
            ("NOT EXISTS (SELECT 1 WHERE ", "TRUE", ")", 2),
            ("TRUE = NOT ", "TRUE", "", 1),
            ("NOT (", "TRUE", ")", 2),
            ("-(", "1", ")", 2),
        ] {
            let deepest = MAX_BRACKETS / levels;
            let result = parse(&nest(open, inner, close, deepest));
            assert!(result.is_ok(), "{open}: {}", result.unwrap_err());
            let error = error(&nest(open, inner, close, deepest + 1));
            assert!(error.contains("the limit is 50 levels"), "{open}: {error}");
            self::error(&nest(open, inner, close, 20_000));
        }
    }

    #[test]
    fn long_flat_statements_pass() {
        let list = |item: &str, n| vec![item; n].join(", ");
        for sql in [
            // Columns with the names of keywords.
            format!("SELECT {} FROM t", list("case", 60)),
            format!("SELECT {} FROM t", list("t.case + t.end", 60)),
            format!("SELECT {} FROM t", list("- date - year", 2000)),
            format!(
                "INSERT INTO t VALUES {}",
                list("(-1, - 2.5, NULL, NOT TRUE)", 5000)
            ),
            format!("SELECT 1 IN ({})", list("-1", 50_000)),
            format!(
                "SELECT CASE {} END",
                vec!["WHEN a = 1 THEN b + 1"; 5000].join(" ")
            ),
            chain("1 + 1", " UNION ALL SELECT 1 + 1, 2 - 1", 5000),
            chain(
                "a",
                " AND a NOT IN (1) AND a IS NOT NULL AND NOT a = - 1 * - 1",
                5000,
            ),
            chain(
                "a",
                " AND a BETWEEN - 1 AND 1 + 1 AND (a = 1 OR a = 2)",
                5000,
            ),
        ] {
            let result = parse(&sql);
            assert!(result.is_ok(), "{sql:.80}: {}", result.unwrap_err());
        }
    }

    #[test]
    fn copies_of_nested_arguments_are_limited() {
        for (open, close) in [("coalesce(", ", 1)"), ("nullif(", ", 1)")] {
            assert!(parse(&nest(open, "k", close, 15)).is_ok());
            let error = error(&nest(open, "k", close, 40));
            assert!(error.contains("COALESCE and NULLIF"), "{error}");
        }
        // One after the other they copy little.
        let flat = vec!["coalesce(k, 1)"; 5000].join(", ");
        assert!(parse(&format!("SELECT {flat}")).is_ok());
    }

    #[test]
    fn a_failed_statement_leaves_no_levels_behind() {
        error(&chain("k", "[1]", 5000));
        assert!(parse(&chain("k", " + 1", MAX_EXPRESSION_DEPTH)).is_ok());
    }

    /// The parser stops at the last token, with the whole tree built: it is
    /// dropped, and none of the names and operators in it may hide its depth.
    #[test]
    fn a_syntax_error_after_a_long_chain_is_clean() {
        for next in [
            " AND a",
            " OR on",
            " UNION ALL SELECT 1",
            " IS NULL",
            " LIKE when",
            " BETWEEN 1 AND 2",
            " AT TIME ZONE 'utc'",
            " + INTERVAL '1' DAY",
            " IS DISTINCT FROM a",
            " | and",
            "::double precision",
            " -> 'a'",
        ] {
            for case in ["", "CASE WHEN "] {
                let sql = chain(&format!("{case}a"), next, 20_000) + " FROM WHERE )";
                assert!(parse(&sql).is_err(), "{next}");
            }
        }
    }
}
