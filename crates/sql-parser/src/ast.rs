//! AST types for the arneb SQL parser.
//!
//! These types represent the subset of SQL supported by arneb's MVP.
//! They are produced by converting `sqlparser-rs` AST nodes through
//! the conversion layer in [`crate::convert`].
//!
//! Every [`Expr`], [`Statement`], and [`ColumnRef`] carries a
//! [`Span`] pointing at the source range of the node in the original
//! SQL text. Spans flow through to [`crate::PlanExpr`] and error
//! rendering so diagnostics can surface `file:line:col` carets. Nodes
//! synthesized outside the parser (tests, fixtures) should use
//! [`Span::empty()`].

use std::fmt;

use arneb_common::types::{DataType, ScalarValue, TableReference};
use sqlparser::tokenizer::Span;

/// Column definition for CREATE TABLE.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    /// Column name.
    pub name: String,
    /// Column data type.
    pub data_type: DataType,
    /// Whether the column is nullable (default true).
    pub nullable: bool,
}

/// Source for INSERT INTO.
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    /// INSERT INTO ... SELECT ..., and INSERT INTO ... VALUES (...) as the
    /// query the parser turns VALUES into.
    Query(Box<Query>),
}

/// A top-level SQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// A SQL query (SELECT).
    Query {
        /// The query payload.
        query: Box<Query>,
        /// Source span covering the whole statement.
        span: Span,
    },
    /// EXPLAIN [ANALYZE] followed by a statement. With `analyze=true`,
    /// the inner statement runs and per-stage actual row counts are
    /// merged into the output; without it, only static plan/estimates
    /// are rendered.
    Explain {
        /// The statement to explain.
        stmt: Box<Statement>,
        /// `EXPLAIN ANALYZE` — execute the statement and annotate the
        /// rendered plan with actual runtime stats.
        analyze: bool,
        /// Source span covering the whole EXPLAIN statement.
        span: Span,
    },
    /// CREATE TABLE name (columns...) [IF NOT EXISTS]
    CreateTable {
        /// Table name.
        name: TableReference,
        /// Column definitions.
        columns: Vec<ColumnDef>,
        /// IF NOT EXISTS flag.
        if_not_exists: bool,
        /// Source span.
        span: Span,
    },
    /// DROP TABLE [IF EXISTS] name
    DropTable {
        /// Table name.
        name: TableReference,
        /// IF EXISTS flag.
        if_exists: bool,
        /// Source span.
        span: Span,
    },
    /// CREATE TABLE name AS SELECT ...
    CreateTableAsSelect {
        /// Table name.
        name: TableReference,
        /// Source query.
        query: Box<Query>,
        /// Source span.
        span: Span,
    },
    /// INSERT INTO table [(columns)] source
    InsertInto {
        /// Target table.
        table: TableReference,
        /// Optional column list.
        columns: Vec<String>,
        /// Values or subquery source.
        source: InsertSource,
        /// Source span.
        span: Span,
    },
    /// DELETE FROM table [WHERE predicate]
    DeleteFrom {
        /// Target table.
        table: TableReference,
        /// Optional WHERE predicate.
        predicate: Option<Box<Expr>>,
        /// Source span.
        span: Span,
    },
    /// CREATE [OR REPLACE] VIEW name [(columns)] AS query
    CreateView {
        /// View name.
        name: TableReference,
        /// The view's column names; empty to take the query's.
        columns: Vec<String>,
        /// The query as SQL, to store.
        sql: String,
        /// Source query.
        query: Box<Query>,
        /// Whether OR REPLACE was specified.
        or_replace: bool,
        /// Source span.
        span: Span,
    },
    /// DROP VIEW [IF EXISTS] name
    DropView {
        /// View name.
        name: TableReference,
        /// IF EXISTS flag.
        if_exists: bool,
        /// Source span.
        span: Span,
    },
    /// `COPY (query) TO 'path' [(options)]`, or `COPY table [(columns)] TO
    /// 'path'`: writes a query's rows to a file.
    CopyTo {
        /// The rows to write (`COPY table` becomes `SELECT ... FROM table`).
        query: Box<Query>,
        /// A local path or object-store URI.
        path: String,
        /// The options in parentheses.
        options: CopyOptions,
        /// Source span.
        span: Span,
    },
}

/// The options of a `COPY ... TO`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CopyOptions {
    /// `FORMAT name` (`parquet`, `csv` or `json`); without it, the format
    /// comes from the path's extension.
    pub format: Option<String>,
    /// `HEADER [boolean]`, for CSV.
    pub header: Option<bool>,
    /// `DELIMITER 'c'`, for CSV.
    pub delimiter: Option<char>,
}

impl Statement {
    /// Returns the source span of this statement.
    pub fn span(&self) -> Span {
        match self {
            Statement::Query { span, .. }
            | Statement::Explain { span, .. }
            | Statement::CreateTable { span, .. }
            | Statement::DropTable { span, .. }
            | Statement::CreateTableAsSelect { span, .. }
            | Statement::InsertInto { span, .. }
            | Statement::DeleteFrom { span, .. }
            | Statement::CreateView { span, .. }
            | Statement::DropView { span, .. }
            | Statement::CopyTo { span, .. } => *span,
        }
    }
}

/// A Common Table Expression (CTE) definition.
#[derive(Debug, Clone, PartialEq)]
pub struct CTEDefinition {
    /// The CTE name.
    pub name: String,
    /// Optional column aliases.
    pub column_aliases: Vec<String>,
    /// The CTE subquery.
    pub query: Box<Query>,
    /// Whether it follows `WITH RECURSIVE` and reads itself. Its query is
    /// then `base UNION [ALL] step`, and `step` reads its name once.
    pub recursive: bool,
}

/// A complete SQL query with optional CTEs, ORDER BY, LIMIT, and OFFSET.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    /// Common Table Expressions (WITH clause).
    pub ctes: Vec<CTEDefinition>,
    /// The SELECT body of the query (may be a set operation).
    pub body: QueryBody,
    /// ORDER BY clauses.
    pub order_by: Vec<OrderByExpr>,
    /// LIMIT expression.
    pub limit: Option<Box<Expr>>,
    /// OFFSET expression.
    pub offset: Option<Box<Expr>>,
}

/// The body of a query — a SELECT, a parenthesized query, or a set operation.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryBody {
    /// A simple SELECT statement.
    Select(SelectBody),
    /// A parenthesized query used as a set-operation operand.
    Query(Box<Query>),
    /// A set operation (UNION ALL, UNION, INTERSECT, EXCEPT).
    SetOperation {
        /// The set operator.
        op: SetOperator,
        /// Left side query body.
        left: Box<QueryBody>,
        /// Right side query body.
        right: Box<QueryBody>,
    },
}

/// Set operation types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOperator {
    /// UNION ALL — concatenate without deduplication.
    UnionAll,
    /// UNION — concatenate with deduplication.
    Union,
    /// INTERSECT — rows in both sides.
    Intersect,
    /// EXCEPT — rows in left but not right.
    Except,
}

/// The body of a SELECT statement.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectBody {
    /// Whether SELECT DISTINCT was specified.
    pub distinct: bool,
    /// The projected columns/expressions.
    pub projection: Vec<SelectItem>,
    /// The FROM clause, each entry may include joins.
    pub from: Vec<TableWithJoins>,
    /// The WHERE clause filter.
    pub selection: Option<Box<Expr>>,
    /// GROUP BY elements. Several of them group by every combination of
    /// their grouping sets.
    pub group_by: Vec<GroupingElement>,
    /// HAVING clause filter (applied after GROUP BY).
    pub having: Option<Box<Expr>>,
}

/// An element of a GROUP BY clause. The inner lists are composite elements,
/// such as `(a, b)`, whose expressions are grouped by together.
#[derive(Debug, Clone, PartialEq)]
pub enum GroupingElement {
    /// A plain expression.
    Expr(Expr),
    /// `ROLLUP(a, b)`: the grouping sets `(a, b)`, `(a)` and `()`.
    Rollup(Vec<Vec<Expr>>),
    /// `CUBE(a, b)`: every subset, `(a, b)`, `(a)`, `(b)` and `()`.
    Cube(Vec<Vec<Expr>>),
    /// `GROUPING SETS ((a, b), (a), ())`: the sets as written.
    GroupingSets(Vec<Vec<Expr>>),
}

impl GroupingElement {
    /// The expressions of the element, in the order written.
    pub fn exprs(&self) -> impl Iterator<Item = &Expr> {
        let (expr, lists) = match self {
            GroupingElement::Expr(expr) => (Some(expr), &[][..]),
            GroupingElement::Rollup(lists)
            | GroupingElement::Cube(lists)
            | GroupingElement::GroupingSets(lists) => (None, &lists[..]),
        };
        expr.into_iter().chain(lists.iter().flatten())
    }
}

/// An item in the SELECT projection list.
#[derive(Debug, Clone, PartialEq)]
pub enum SelectItem {
    /// An expression without an explicit alias.
    UnnamedExpr(Expr),
    /// An expression with an explicit alias (`expr AS alias`).
    ExprWithAlias {
        /// The expression.
        expr: Expr,
        /// The alias name.
        alias: String,
    },
    /// `SELECT *`.
    Wildcard,
    /// `SELECT table.*`.
    QualifiedWildcard(TableReference),
}

/// A SQL expression.
///
/// Every variant carries a `span` field pointing at its source location.
/// For nodes synthesized outside the parser (unit tests, fixtures), use
/// [`Span::empty()`].
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// A column reference, optionally qualified by a table name.
    Column {
        /// The column reference.
        col_ref: ColumnRef,
        /// Source span.
        span: Span,
    },
    /// A literal value.
    Literal {
        /// The scalar value.
        value: ScalarValue,
        /// Source span.
        span: Span,
    },
    /// A binary operation (`left op right`).
    BinaryOp {
        /// Left operand.
        left: Box<Expr>,
        /// Operator.
        op: BinaryOp,
        /// Right operand.
        right: Box<Expr>,
        /// Source span covering the whole binary expression.
        span: Span,
    },
    /// A unary operation (`op expr`).
    UnaryOp {
        /// Operator.
        op: UnaryOp,
        /// Operand.
        expr: Box<Expr>,
        /// Source span covering the whole unary expression.
        span: Span,
    },
    /// A function call.
    Function {
        /// Function name.
        name: String,
        /// Function arguments.
        args: Vec<FunctionArg>,
        /// Whether DISTINCT was specified (e.g., `COUNT(DISTINCT x)`).
        distinct: bool,
        /// `ORDER BY` inside the call (e.g., `array_agg(x ORDER BY y)`).
        order_by: Vec<OrderByExpr>,
        /// Source span covering the call.
        span: Span,
    },
    /// `expr IS NULL`.
    IsNull {
        /// The expression being tested.
        expr: Box<Expr>,
        /// Source span.
        span: Span,
    },
    /// `expr IS NOT NULL`.
    IsNotNull {
        /// The expression being tested.
        expr: Box<Expr>,
        /// Source span.
        span: Span,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        /// The expression being tested.
        expr: Box<Expr>,
        /// Whether this is NOT BETWEEN.
        negated: bool,
        /// Lower bound.
        low: Box<Expr>,
        /// Upper bound.
        high: Box<Expr>,
        /// Source span.
        span: Span,
    },
    /// `expr [NOT] IN (list)`.
    InList {
        /// The expression being tested.
        expr: Box<Expr>,
        /// The list of values.
        list: Vec<Expr>,
        /// Whether this is NOT IN.
        negated: bool,
        /// Source span.
        span: Span,
    },
    /// `CAST(expr AS data_type)`.
    Cast {
        /// The expression to cast.
        expr: Box<Expr>,
        /// The target data type, without the length of a `VARCHAR(n)`.
        data_type: DataType,
        /// The `n` of `VARCHAR(n)`, or of the elements of `VARCHAR(n)[]`.
        length: Option<u32>,
        /// Source span.
        span: Span,
    },
    /// A parenthesized sub-expression.
    Nested {
        /// The inner expression.
        expr: Box<Expr>,
        /// Source span (covers the parens as well).
        span: Span,
    },
    /// A subquery expression (scalar subquery).
    Subquery {
        /// The subquery.
        query: Box<Query>,
        /// Source span.
        span: Span,
    },
    /// `expr [NOT] IN (subquery)`.
    InSubquery {
        /// The expression being tested.
        expr: Box<Expr>,
        /// The subquery providing the set.
        subquery: Box<Query>,
        /// Whether this is NOT IN.
        negated: bool,
        /// Source span.
        span: Span,
    },
    /// `[NOT] EXISTS (subquery)`.
    Exists {
        /// The subquery.
        subquery: Box<Query>,
        /// Whether this is NOT EXISTS.
        negated: bool,
        /// Source span.
        span: Span,
    },
    /// A window function call: `func(...) OVER (PARTITION BY ... ORDER BY ...)`.
    WindowFunction {
        /// Function name (e.g., ROW_NUMBER, SUM).
        name: String,
        /// Function arguments.
        args: Vec<Expr>,
        /// PARTITION BY expressions.
        partition_by: Vec<Expr>,
        /// ORDER BY expressions.
        order_by: Vec<OrderByExpr>,
        /// `IGNORE NULLS` after the arguments (`RESPECT NULLS` is the default).
        ignore_nulls: bool,
        /// The frame clause, if one is written.
        frame: Option<WindowFrame>,
        /// Source span.
        span: Span,
    },
    /// A CASE expression (both searched and simple forms).
    Case {
        /// For simple CASE: the operand expression. None for searched CASE.
        operand: Option<Box<Expr>>,
        /// The WHEN condition expressions.
        conditions: Vec<Expr>,
        /// The THEN result expressions (same length as conditions).
        results: Vec<Expr>,
        /// The optional ELSE expression.
        else_result: Option<Box<Expr>>,
        /// Source span.
        span: Span,
    },
    /// An `ARRAY[e1, e2, ...]` constructor.
    Array {
        /// The element expressions.
        elements: Vec<Expr>,
        /// Source span.
        span: Span,
    },
    /// `expr = ANY (array)` or `expr <> ALL (array)` where `array` is not an
    /// `ARRAY[...]` literal (those become [`Expr::InList`]): a parameter, a
    /// cast, a column or any other array-valued expression.
    AnyAll {
        /// The left operand.
        expr: Box<Expr>,
        /// Which quantified comparison.
        op: AnyAllOp,
        /// The array operand.
        array: Box<Expr>,
        /// Source span.
        span: Span,
    },
    /// An extended-query-protocol parameter placeholder (`$1`, `$2`, …).
    ///
    /// Parameters only appear when the query is submitted via the
    /// pgwire extended-query protocol (Parse → Bind). Simple query
    /// text with `$N` typically passes through unchanged here and is
    /// resolved before the planner runs (see
    /// `crates/protocol/src/handler.rs::bind_parameters`). The
    /// planner's describe-statement path, which runs before Bind, is
    /// the one that sees this variant.
    Parameter {
        /// 1-based placeholder index as it appeared in the SQL text.
        index: usize,
        /// Source span covering the placeholder literal.
        span: Span,
    },
    /// A single-unit interval literal: `INTERVAL '3' MONTH`,
    /// `INTERVAL '-1 months'`. Intervals are not a value type; the
    /// planner lowers `date/timestamp ± interval` and rejects an
    /// interval anywhere else.
    Interval {
        /// The signed count of `unit`s.
        value: i64,
        /// The unit.
        unit: IntervalUnit,
        /// Source span.
        span: Span,
    },
    /// `expr[index]`: a 1-based array subscript (PostgreSQL). Slices
    /// (`expr[a:b]`) are refused by the parser.
    Subscript {
        /// The array expression.
        expr: Box<Expr>,
        /// The 1-based index.
        index: Box<Expr>,
        /// Source span.
        span: Span,
    },
    /// `(expr).field`: a field of a composite (struct) value.
    FieldAccess {
        /// The composite expression (usually parenthesized).
        expr: Box<Expr>,
        /// The field name, unquoted.
        field: String,
        /// Source span.
        span: Span,
    },
}

/// The unit of an [`Expr::Interval`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum IntervalUnit {
    /// Years.
    Year,
    /// Quarters (3 months).
    Quarter,
    /// Months.
    Month,
    /// Weeks (7 days).
    Week,
    /// Days.
    Day,
    /// Hours.
    Hour,
    /// Minutes.
    Minute,
    /// Seconds.
    Second,
}

impl IntervalUnit {
    /// The lower-case unit name, as `date_add` takes it.
    pub fn name(self) -> &'static str {
        match self {
            IntervalUnit::Year => "year",
            IntervalUnit::Quarter => "quarter",
            IntervalUnit::Month => "month",
            IntervalUnit::Week => "week",
            IntervalUnit::Day => "day",
            IntervalUnit::Hour => "hour",
            IntervalUnit::Minute => "minute",
            IntervalUnit::Second => "second",
        }
    }

    /// Parses a singular or plural unit name, ignoring case.
    pub fn from_name(name: &str) -> Option<Self> {
        let lower = name.to_ascii_lowercase();
        let singular = lower.strip_suffix('s').unwrap_or(&lower);
        Some(match singular {
            "year" => IntervalUnit::Year,
            "quarter" => IntervalUnit::Quarter,
            "month" => IntervalUnit::Month,
            "week" => IntervalUnit::Week,
            "day" => IntervalUnit::Day,
            "hour" => IntervalUnit::Hour,
            "minute" => IntervalUnit::Minute,
            "second" => IntervalUnit::Second,
            _ => return None,
        })
    }
}

impl Expr {
    /// Returns the source span of this expression.
    pub fn span(&self) -> Span {
        match self {
            Expr::Column { span, .. }
            | Expr::Literal { span, .. }
            | Expr::BinaryOp { span, .. }
            | Expr::UnaryOp { span, .. }
            | Expr::Function { span, .. }
            | Expr::IsNull { span, .. }
            | Expr::IsNotNull { span, .. }
            | Expr::Between { span, .. }
            | Expr::InList { span, .. }
            | Expr::Cast { span, .. }
            | Expr::Nested { span, .. }
            | Expr::Subquery { span, .. }
            | Expr::InSubquery { span, .. }
            | Expr::Exists { span, .. }
            | Expr::WindowFunction { span, .. }
            | Expr::Case { span, .. }
            | Expr::Array { span, .. }
            | Expr::AnyAll { span, .. }
            | Expr::Parameter { span, .. }
            | Expr::Interval { span, .. }
            | Expr::Subscript { span, .. }
            | Expr::FieldAccess { span, .. } => *span,
        }
    }
}

/// The quantified comparisons over an array operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnyAllOp {
    /// `expr = ANY (array)`.
    EqAny,
    /// `expr <> ALL (array)`.
    NotEqAll,
}

/// A reference to a column, optionally qualified by a table name, which
/// may itself be qualified by a schema and a catalog
/// (`[[[catalog.]schema.]table.]column`).
///
/// The `span` field covers the identifier (including any table qualifier)
/// in the original source. Synthetic column references (inserted by
/// optimizer rewrites, tests, etc.) should use [`Span::empty()`].
#[derive(Debug, Clone)]
pub struct ColumnRef {
    /// The column name.
    pub name: String,
    /// Optional table qualifier.
    pub table: Option<String>,
    /// The schema qualifying `table` (`schema.table.column`).
    pub schema: Option<String>,
    /// The catalog qualifying `schema` (`catalog.schema.table.column`).
    pub catalog: Option<String>,
    /// Source span pointing at the column reference in the SQL text.
    pub span: Span,
}

impl ColumnRef {
    /// An unqualified reference to the column `name`.
    pub fn unqualified(name: impl Into<String>, span: Span) -> Self {
        Self {
            name: name.into(),
            table: None,
            schema: None,
            catalog: None,
            span,
        }
    }

    /// A reference to column `name` qualified by the table (or alias) `table`.
    pub fn qualified(table: impl Into<String>, name: impl Into<String>, span: Span) -> Self {
        Self {
            table: Some(table.into()),
            ..Self::unqualified(name, span)
        }
    }

    /// The qualifier's parts, outermost first: `[catalog, schema, table]`
    /// without the ones not written. Empty for an unqualified reference.
    pub fn qualifier(&self) -> Vec<&str> {
        [&self.catalog, &self.schema, &self.table]
            .into_iter()
            .filter_map(|part| part.as_deref())
            .collect()
    }
}

impl PartialEq for ColumnRef {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.table == other.table
            && self.schema == other.schema
            && self.catalog == other.catalog
    }
}

impl Eq for ColumnRef {}

impl std::hash::Hash for ColumnRef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.table.hash(state);
        self.schema.hash(state);
        self.catalog.hash(state);
    }
}

/// A binary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum BinaryOp {
    // Arithmetic
    /// Addition (`+`).
    Plus,
    /// Subtraction (`-`).
    Minus,
    /// Multiplication (`*`).
    Multiply,
    /// Division (`/`).
    Divide,
    /// Modulo (`%`).
    Modulo,

    // Comparison
    /// Equality (`=`).
    Eq,
    /// Inequality (`!=` or `<>`).
    NotEq,
    /// Less than (`<`).
    Lt,
    /// Less than or equal (`<=`).
    LtEq,
    /// Greater than (`>`).
    Gt,
    /// Greater than or equal (`>=`).
    GtEq,

    // Logical
    /// Logical AND.
    And,
    /// Logical OR.
    Or,

    // String
    /// LIKE pattern match.
    Like,
    /// NOT LIKE pattern match.
    NotLike,
}

/// A unary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum UnaryOp {
    /// Logical NOT.
    Not,
    /// Arithmetic negation (`-`).
    Minus,
    /// Unary plus (`+`).
    Plus,
}

/// A function argument.
#[derive(Debug, Clone, PartialEq)]
pub enum FunctionArg {
    /// An unnamed argument expression.
    Unnamed(Expr),
    /// A wildcard argument (e.g., `COUNT(*)`).
    Wildcard,
}

/// A FROM clause item: a table/subquery with optional joins.
#[derive(Debug, Clone, PartialEq)]
pub struct TableWithJoins {
    /// The base table or subquery.
    pub relation: TableFactor,
    /// Joins applied to the base relation.
    pub joins: Vec<Join>,
}

/// A table reference or subquery in a FROM clause.
#[derive(Debug, Clone, PartialEq)]
pub enum TableFactor {
    /// A named table reference.
    Table {
        /// The table name (possibly multi-part).
        name: TableReference,
        /// The past state to read, `None` for the current one.
        version: Option<Box<TableVersion>>,
        /// Optional alias for the table.
        alias: Option<String>,
        /// Column names supplied with the table alias.
        column_aliases: Vec<String>,
    },
    /// A subquery in parentheses.
    Subquery {
        /// The subquery.
        query: Box<Query>,
        /// Required alias for a derived table.
        alias: String,
        /// Column names supplied with the derived table alias.
        column_aliases: Vec<String>,
    },
    /// A parenthesized table with its joins.
    NestedJoin {
        /// The joined relation inside the parentheses.
        relation: Box<TableWithJoins>,
        /// Optional name for the joined relation.
        alias: Option<String>,
        /// Optional replacement names for its columns.
        column_aliases: Vec<String>,
    },
    /// Files read directly: `read_parquet('data/*.parquet')`,
    /// `read_csv('x.csv', header => true)`, `read_json('x.ndjson')`, or a
    /// quoted path such as `'data/*.parquet'`.
    Files {
        /// What to read, and how.
        scan: FileScan,
        /// Optional alias for the files' rows.
        alias: Option<String>,
        /// Column names supplied with the alias.
        column_aliases: Vec<String>,
    },
    /// `UNNEST(array_or_map, ...) [WITH ORDINALITY]`: one row per element.
    /// The arguments may read the columns of the FROM items to its left.
    Unnest {
        /// The arrays and maps, read side by side.
        arrays: Vec<Expr>,
        /// Whether a last column counts the elements, from 1.
        with_ordinality: bool,
        /// Optional alias for the rows.
        alias: Option<String>,
        /// Column names supplied with the alias.
        column_aliases: Vec<String>,
    },
}

/// The past state of a table that a query reads. The expressions are
/// constant.
#[derive(Debug, Clone, PartialEq)]
pub enum TableVersion {
    /// `FOR VERSION AS OF expr`: a snapshot ID, or the name of a tag or
    /// branch.
    Version(Expr),
    /// `FOR TIMESTAMP AS OF expr`: the state at that time.
    Timestamp(Expr),
}

/// Files a query reads directly, without a catalog table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileScan {
    /// A local path or an object-store URI (`s3://`, `gs://`, `az://`), with
    /// optional `*`, `?` and `**` wildcards.
    pub path: String,
    /// The table function's format; `None` for a quoted path, whose format
    /// comes from its extension.
    pub format: Option<FileScanFormat>,
    /// Named options (`header => true`), names lower-cased, values as their
    /// literal text (`'|'` is `|`, `true` is `true`).
    pub options: Vec<(String, String)>,
}

impl FileScan {
    /// The name the files' columns are qualified with when there is no
    /// alias: the table function's name, or the path's last segment up to
    /// its first `.` (`events` for `'data/events.parquet'`).
    pub fn default_qualifier(&self) -> String {
        match self.format {
            Some(format) => format.function_name().to_string(),
            None => {
                // `\` separates names too on Windows, and only there.
                let last = self
                    .path
                    .rsplit(std::path::is_separator)
                    .next()
                    .unwrap_or(&self.path);
                let stem = last.split('.').next().unwrap_or(last);
                if stem.is_empty() {
                    last.to_string()
                } else {
                    stem.to_string()
                }
            }
        }
    }
}

/// A file format a table function reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileScanFormat {
    /// `read_parquet`.
    Parquet,
    /// `read_csv`.
    Csv,
    /// `read_json` (newline-delimited JSON).
    Json,
    /// `read_delta` (the directory of a Delta Lake table).
    Delta,
}

impl FileScanFormat {
    /// The format named by table function `name` (case-insensitive).
    pub fn from_function(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "read_parquet" => Some(Self::Parquet),
            "read_csv" => Some(Self::Csv),
            "read_json" => Some(Self::Json),
            "read_delta" => Some(Self::Delta),
            _ => None,
        }
    }

    /// The table function that reads this format.
    pub fn function_name(self) -> &'static str {
        match self {
            Self::Parquet => "read_parquet",
            Self::Csv => "read_csv",
            Self::Json => "read_json",
            Self::Delta => "read_delta",
        }
    }
}

/// A JOIN clause.
#[derive(Debug, Clone, PartialEq)]
pub struct Join {
    /// The table/subquery on the right side of the JOIN.
    pub relation: TableFactor,
    /// The type of join.
    pub join_type: JoinType,
    /// The join condition.
    pub condition: JoinCondition,
}

/// The rows of its partition that a window function reads for one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum WindowFrame {
    /// `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, the default: up
    /// to the last row that ties with the current one on ORDER BY, so the
    /// whole partition without an ORDER BY.
    Range,
    /// `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`: up to the current
    /// row, even when later rows tie with it.
    Rows,
    /// `BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`, in any unit:
    /// the whole partition.
    Partition,
    /// Any other `ROWS` frame. Its ends are counted from the current row, up
    /// to and with them: -2 is `2 PRECEDING`, 0 the current row and 2 `2
    /// FOLLOWING`. Not a frame that another variant stands for.
    RowsBetween {
        /// `None`: `UNBOUNDED PRECEDING`.
        start: Option<i64>,
        /// `None`: `UNBOUNDED FOLLOWING`.
        end: Option<i64>,
    },
    /// A `GROUPS` frame that is none of the above, its ends counted like
    /// those of `RowsBetween` but in groups of rows that tie on ORDER BY. Also
    /// a `RANGE` frame from the current row to `UNBOUNDED FOLLOWING`.
    GroupsBetween {
        /// `None`: `UNBOUNDED PRECEDING`.
        start: Option<i64>,
        /// `None`: `UNBOUNDED FOLLOWING`.
        end: Option<i64>,
    },
    /// A `RANGE` frame with an offset: the rows whose ORDER BY key is at most
    /// so far from that of the current row.
    RangeBetween {
        /// Where it starts.
        start: RangeBound,
        /// Where it ends.
        end: RangeBound,
    },
}

/// An end of a [`WindowFrame::RangeBetween`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum RangeBound {
    /// `UNBOUNDED PRECEDING` or `UNBOUNDED FOLLOWING`.
    Unbounded,
    /// `CURRENT ROW`: the first or the last row that ties with it.
    CurrentRow,
    /// `n PRECEDING`, as a negative offset, or `n FOLLOWING`.
    Offset(RangeOffset),
}

/// A distance between ORDER BY keys, negative for `PRECEDING`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum RangeOffset {
    /// `value / 10^scale`.
    Number {
        /// The digits.
        value: i64,
        /// How many of them are after the decimal point.
        scale: u8,
    },
    /// An interval.
    Interval {
        /// How many units.
        count: i64,
        /// The unit.
        unit: IntervalUnit,
    },
}

impl fmt::Display for RangeOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let negative = match *self {
            Self::Number { value, scale } => {
                let unit = 10u64.saturating_pow(u32::from(scale));
                let (whole, part) = (value.unsigned_abs() / unit, value.unsigned_abs() % unit);
                write!(f, "{whole}")?;
                if scale > 0 {
                    write!(f, ".{part:0width$}", width = usize::from(scale))?;
                }
                value < 0
            }
            Self::Interval { count, unit } => {
                let unit = unit.name().to_uppercase();
                write!(f, "INTERVAL '{}' {unit}", count.unsigned_abs())?;
                count < 0
            }
        };
        f.write_str(if negative { " PRECEDING" } else { " FOLLOWING" })
    }
}

impl fmt::Display for WindowFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bound = |offset: Option<i64>, unbounded: &str| match offset {
            None => format!("UNBOUNDED {unbounded}"),
            Some(0) => "CURRENT ROW".to_string(),
            Some(n) if n < 0 => format!("{} PRECEDING", n.unsigned_abs()),
            Some(n) => format!("{n} FOLLOWING"),
        };
        f.write_str(match self {
            WindowFrame::RowsBetween { start, end } => {
                let (start, end) = (bound(*start, "PRECEDING"), bound(*end, "FOLLOWING"));
                return write!(f, "ROWS BETWEEN {start} AND {end}");
            }
            WindowFrame::GroupsBetween { start, end } => {
                let (start, end) = (bound(*start, "PRECEDING"), bound(*end, "FOLLOWING"));
                return write!(f, "GROUPS BETWEEN {start} AND {end}");
            }
            WindowFrame::RangeBetween { start, end } => {
                let bound = |bound: &RangeBound, unbounded: &str| match bound {
                    RangeBound::Unbounded => format!("UNBOUNDED {unbounded}"),
                    RangeBound::CurrentRow => "CURRENT ROW".to_string(),
                    RangeBound::Offset(offset) => offset.to_string(),
                };
                let (start, end) = (bound(start, "PRECEDING"), bound(end, "FOLLOWING"));
                return write!(f, "RANGE BETWEEN {start} AND {end}");
            }
            WindowFrame::Range => "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            WindowFrame::Rows => "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            WindowFrame::Partition => "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
        })
    }
}

/// The type of a JOIN operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum JoinType {
    /// INNER JOIN.
    Inner,
    /// LEFT [OUTER] JOIN.
    Left,
    /// RIGHT [OUTER] JOIN.
    Right,
    /// FULL [OUTER] JOIN.
    Full,
    /// CROSS JOIN.
    Cross,
}

impl JoinType {
    /// Whether the join fills the left side with NULL for unmatched right
    /// rows (RIGHT and FULL joins), so left columns become nullable.
    pub fn null_extends_left(self) -> bool {
        matches!(self, JoinType::Right | JoinType::Full)
    }

    /// Whether the join fills the right side with NULL for unmatched left
    /// rows (LEFT and FULL joins), so right columns become nullable.
    pub fn null_extends_right(self) -> bool {
        matches!(self, JoinType::Left | JoinType::Full)
    }
}

/// A JOIN condition.
#[derive(Debug, Clone, PartialEq)]
pub enum JoinCondition {
    /// ON expression.
    On(Expr),
    /// USING (column_list).
    Using(Vec<String>),
    /// No condition (for CROSS JOIN).
    None,
}

/// An expression in an ORDER BY clause.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByExpr {
    /// The expression to sort by.
    pub expr: Expr,
    /// Sort direction: `Some(true)` = ASC, `Some(false)` = DESC, `None` = default.
    pub asc: Option<bool>,
    /// Nulls ordering: `Some(true)` = NULLS FIRST, `Some(false)` = NULLS LAST, `None` = default.
    pub nulls_first: Option<bool>,
}

// --- Display implementations ---

impl fmt::Display for Statement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Statement::Query { .. } => write!(f, "SELECT ..."),
            Statement::Explain { stmt, analyze, .. } => {
                if *analyze {
                    write!(f, "EXPLAIN ANALYZE {stmt}")
                } else {
                    write!(f, "EXPLAIN {stmt}")
                }
            }
            Statement::CreateTable { name, .. } => write!(f, "CREATE TABLE {name}"),
            Statement::DropTable { name, .. } => write!(f, "DROP TABLE {name}"),
            Statement::CreateTableAsSelect { name, .. } => {
                write!(f, "CREATE TABLE {name} AS SELECT ...")
            }
            Statement::InsertInto { table, .. } => write!(f, "INSERT INTO {table}"),
            Statement::DeleteFrom { table, .. } => write!(f, "DELETE FROM {table}"),
            Statement::CreateView { name, .. } => write!(f, "CREATE VIEW {name}"),
            Statement::DropView { name, .. } => write!(f, "DROP VIEW {name}"),
            Statement::CopyTo { path, .. } => write!(f, "COPY (...) TO '{path}'"),
        }
    }
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BinaryOp::Plus => write!(f, "+"),
            BinaryOp::Minus => write!(f, "-"),
            BinaryOp::Multiply => write!(f, "*"),
            BinaryOp::Divide => write!(f, "/"),
            BinaryOp::Modulo => write!(f, "%"),
            BinaryOp::Eq => write!(f, "="),
            BinaryOp::NotEq => write!(f, "!="),
            BinaryOp::Lt => write!(f, "<"),
            BinaryOp::LtEq => write!(f, "<="),
            BinaryOp::Gt => write!(f, ">"),
            BinaryOp::GtEq => write!(f, ">="),
            BinaryOp::And => write!(f, "AND"),
            BinaryOp::Or => write!(f, "OR"),
            BinaryOp::Like => write!(f, "LIKE"),
            BinaryOp::NotLike => write!(f, "NOT LIKE"),
        }
    }
}

impl fmt::Display for UnaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UnaryOp::Not => write!(f, "NOT"),
            UnaryOp::Minus => write!(f, "-"),
            UnaryOp::Plus => write!(f, "+"),
        }
    }
}

/// The function that `a IS [NOT] DISTINCT FROM b` is planned as. Both kinds
/// of expression are displayed, and so name their column, as the operator.
pub const IS_DISTINCT_FROM: &str = "__is_distinct_from";

impl Expr {
    /// The operands of `a IS DISTINCT FROM b`.
    fn distinct_from_operands(&self) -> Option<(&FunctionArg, &FunctionArg)> {
        match self {
            Expr::Function { name, args, .. } if name == IS_DISTINCT_FROM => match &args[..] {
                [left, right] => Some((left, right)),
                _ => None,
            },
            _ => None,
        }
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some((left, right)) = self.distinct_from_operands() {
            return write!(f, "{left} IS DISTINCT FROM {right}");
        }
        match self {
            Expr::Column { col_ref, .. } => {
                for part in col_ref.qualifier() {
                    write!(f, "{part}.")?;
                }
                write!(f, "{}", col_ref.name)
            }
            Expr::Literal { value, .. } => write!(f, "{value}"),
            Expr::BinaryOp {
                left, op, right, ..
            } => write!(f, "{left} {op} {right}"),
            Expr::UnaryOp { op, expr, .. } => match expr.distinct_from_operands() {
                Some((left, right)) if *op == UnaryOp::Not => {
                    write!(f, "{left} IS NOT DISTINCT FROM {right}")
                }
                _ => write!(f, "{op} {expr}"),
            },
            Expr::Function {
                name,
                args,
                distinct,
                order_by,
                ..
            } => {
                write!(f, "{name}(")?;
                if *distinct {
                    write!(f, "DISTINCT ")?;
                }
                for (i, arg) in args.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{arg}")?;
                }
                for (i, ob) in order_by.iter().enumerate() {
                    write!(f, "{}{}", if i == 0 { " ORDER BY " } else { ", " }, ob.expr)?;
                    match ob.asc {
                        Some(true) => write!(f, " ASC")?,
                        Some(false) => write!(f, " DESC")?,
                        None => {}
                    }
                    match ob.nulls_first {
                        Some(true) => write!(f, " NULLS FIRST")?,
                        Some(false) => write!(f, " NULLS LAST")?,
                        None => {}
                    }
                }
                write!(f, ")")
            }
            Expr::Array { elements, .. } => {
                write!(f, "ARRAY[")?;
                for (i, e) in elements.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{e}")?;
                }
                write!(f, "]")
            }
            Expr::AnyAll {
                expr, op, array, ..
            } => match op {
                AnyAllOp::EqAny => write!(f, "{expr} = ANY ({array})"),
                AnyAllOp::NotEqAll => write!(f, "{expr} <> ALL ({array})"),
            },
            Expr::IsNull { expr, .. } => write!(f, "{expr} IS NULL"),
            Expr::IsNotNull { expr, .. } => write!(f, "{expr} IS NOT NULL"),
            Expr::Between {
                expr,
                negated,
                low,
                high,
                ..
            } => {
                if *negated {
                    write!(f, "{expr} NOT BETWEEN {low} AND {high}")
                } else {
                    write!(f, "{expr} BETWEEN {low} AND {high}")
                }
            }
            Expr::InList {
                expr,
                list,
                negated,
                ..
            } => {
                write!(f, "{expr}")?;
                if *negated {
                    write!(f, " NOT")?;
                }
                write!(f, " IN (")?;
                for (i, item) in list.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, ")")
            }
            Expr::Cast {
                expr,
                data_type,
                length,
                ..
            } => write!(
                f,
                "CAST({expr} AS {})",
                data_type.with_varchar_length(*length)
            ),
            Expr::Nested { expr, .. } => write!(f, "({expr})"),
            Expr::Subquery { .. } => write!(f, "(subquery)"),
            Expr::InSubquery { expr, negated, .. } => {
                if *negated {
                    write!(f, "{expr} NOT IN (subquery)")
                } else {
                    write!(f, "{expr} IN (subquery)")
                }
            }
            Expr::WindowFunction {
                name,
                args,
                partition_by,
                order_by,
                ignore_nulls,
                frame,
                ..
            } => {
                write!(f, "{name}(")?;
                for (i, arg) in args.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{arg}")?;
                }
                write!(f, ")")?;
                if *ignore_nulls {
                    write!(f, " IGNORE NULLS")?;
                }
                write!(f, " OVER (")?;
                if !partition_by.is_empty() {
                    write!(f, "PARTITION BY ")?;
                    for (i, p) in partition_by.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "{p}")?;
                    }
                }
                if !order_by.is_empty() {
                    if !partition_by.is_empty() {
                        write!(f, " ")?;
                    }
                    write!(f, "ORDER BY ")?;
                    for (i, o) in order_by.iter().enumerate() {
                        if i > 0 {
                            write!(f, ", ")?;
                        }
                        write!(f, "{}", o.expr)?;
                        match o.asc {
                            Some(true) => write!(f, " ASC")?,
                            Some(false) => write!(f, " DESC")?,
                            None => {}
                        }
                        match o.nulls_first {
                            Some(true) => write!(f, " NULLS FIRST")?,
                            Some(false) => write!(f, " NULLS LAST")?,
                            None => {}
                        }
                    }
                }
                if let Some(frame) = frame {
                    write!(f, " {frame}")?;
                }
                write!(f, ")")
            }
            Expr::Exists { negated, .. } => {
                if *negated {
                    write!(f, "NOT EXISTS (subquery)")
                } else {
                    write!(f, "EXISTS (subquery)")
                }
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                write!(f, "CASE")?;
                if let Some(op) = operand {
                    write!(f, " {op}")?;
                }
                for (cond, res) in conditions.iter().zip(results.iter()) {
                    write!(f, " WHEN {cond} THEN {res}")?;
                }
                if let Some(el) = else_result {
                    write!(f, " ELSE {el}")?;
                }
                write!(f, " END")
            }
            Expr::Parameter { index, .. } => write!(f, "${index}"),
            Expr::Interval { value, unit, .. } => {
                write!(f, "INTERVAL '{value}' {}", unit.name().to_ascii_uppercase())
            }
            Expr::Subscript { expr, index, .. } => write!(f, "{expr}[{index}]"),
            Expr::FieldAccess { expr, field, .. } => write!(f, "{expr}.{field}"),
        }
    }
}

impl fmt::Display for FunctionArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FunctionArg::Unnamed(expr) => write!(f, "{expr}"),
            FunctionArg::Wildcard => write!(f, "*"),
        }
    }
}

#[cfg(test)]
mod join_type_tests {
    use super::JoinType;

    #[test]
    fn null_extension_per_join_type() {
        for (join_type, left, right) in [
            (JoinType::Inner, false, false),
            (JoinType::Cross, false, false),
            (JoinType::Left, false, true),
            (JoinType::Right, true, false),
            (JoinType::Full, true, true),
        ] {
            assert_eq!(join_type.null_extends_left(), left, "{join_type:?}");
            assert_eq!(join_type.null_extends_right(), right, "{join_type:?}");
        }
    }
}
