//! Error types for the arneb query engine.
//!
//! Variants that reference a specific SQL source construct carry an
//! optional `location: Option<Location>` field. The [`Display`] impl —
//! produced by `thiserror` — emits only the message body; line/column
//! prefixes and source snippets are the job of
//! [`crate::diagnostic::render_plan_error`]. This keeps
//! `err.to_string()` stable for log lines and test assertions that
//! don't care about position.

use thiserror::Error;

pub use sqlparser::tokenizer::Location;

use crate::types::DataType;

/// Top-level error type composing all domain errors.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ArnebError {
    /// SQL parsing error.
    #[error(transparent)]
    Parse(#[from] ParseError),

    /// Query planning error.
    #[error(transparent)]
    Plan(#[from] PlanError),

    /// Query execution error.
    #[error(transparent)]
    Execution(#[from] ExecutionError),

    /// Data source connector error.
    #[error(transparent)]
    Connector(#[from] ConnectorError),

    /// Catalog metadata error.
    #[error(transparent)]
    Catalog(#[from] CatalogError),

    /// Configuration loading error.
    #[error(transparent)]
    Config(#[from] ConfigError),
}

impl ArnebError {
    /// The PostgreSQL SQLSTATE a client sees for this error: pgwire sends
    /// it, and the Python package maps it to a DB-API exception.
    ///
    /// `42601` a syntax error or an unsupported or invalid expression;
    /// `0A000` valid SQL that is not supported yet;
    /// `42P01` / `42703` / `42883` a table / column / function not found;
    /// `42804` a type mismatch; `42501` access denied; `42P07` a table that
    /// already exists; class `22` and `23502` a bad value
    /// ([`DataErrorKind::sqlstate`]); `25006` a write to a read-only table;
    /// `40001` a write that lost to other writers and can be run again;
    /// `53200` over the memory limit; `58030` a source that could not be
    /// read or written; `3D000` another catalog error; `F0000`
    /// configuration; `XX000` anything else.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            // Valid SQL that Arneb does not run yet: feature_not_supported,
            // not a syntax error a client would read as a typo (#452).
            ArnebError::Parse(ParseError::UnsupportedFeature(_)) => "0A000",
            ArnebError::Parse(_) => "42601",
            ArnebError::Plan(e) => match e {
                PlanError::ColumnNotFound { .. } | PlanError::AmbiguousReference { .. } => "42703",
                PlanError::TableNotFound(_) => "42P01",
                PlanError::AccessDenied(_) => "42501",
                PlanError::FunctionNotFound { .. } => "42883",
                PlanError::TypeMismatch { .. } => "42804",
                PlanError::ParameterTypeConflict { .. } => "42P08",
                PlanError::UnsupportedExpression { .. } | PlanError::InvalidExpression { .. } => {
                    "42601"
                }
                PlanError::Data { kind, .. } => kind.sqlstate(),
                PlanError::InternalError(_) => "XX000",
                // io_error, class 58 ("system error", external to the
                // server): retryable, and not 08xxx, which drivers read as
                // the client connection itself having failed.
                PlanError::SourceUnavailable(_) | PlanError::TableUnreadable(_) => "58030",
                // invalid_object_definition
                PlanError::View(_) => "42P17",
                // invalid_parameter_value
                PlanError::TableVersion(_) => "22023",
                _ => "42P01",
            },
            // A query over its memory limit is `out_of_memory`, which clients
            // can tell apart from an internal error (admission-control D3).
            e if is_resource_exhausted(e) => "53200",
            ArnebError::Execution(ExecutionError::Data { kind, .. }) => kind.sqlstate(),
            ArnebError::Execution(_) => "XX000",
            ArnebError::Connector(ConnectorError::TableNotFound(_)) => "42P01",
            ArnebError::Connector(ConnectorError::TableAlreadyExists(_)) => "42P07",
            // A table that cannot be written: read_only_sql_transaction, the
            // class PostgreSQL uses for writes refused as read-only.
            ArnebError::Connector(ConnectorError::ReadOnly(_)) => "25006",
            ArnebError::Connector(ConnectorError::WrongObjectType(_)) => "42809",
            // serialization_failure: clients know that they can retry.
            ArnebError::Connector(ConnectorError::WriteConflict(_)) => "40001",
            ArnebError::Connector(ConnectorError::Data { kind, .. }) => kind.sqlstate(),
            ArnebError::Connector(_) => "58030",
            ArnebError::Catalog(CatalogError::AccessDenied(_)) => "42501",
            ArnebError::Catalog(CatalogError::Unavailable(_)) => "58030",
            ArnebError::Catalog(CatalogError::TableAlreadyExists(_)) => "42P07",
            // A file COPY cannot write as asked (format, options, path, or
            // writes turned off): invalid_parameter_value.
            ArnebError::Catalog(CatalogError::Files(_)) => "22023",
            // Writing the file failed: io_error, as for an unreachable source.
            ArnebError::Catalog(CatalogError::FileWrite(_)) => "58030",
            ArnebError::Catalog(_) => "3D000",
            ArnebError::Config(_) => "F0000",
        }
    }

    /// The error as logs and the query history record it for a statement
    /// with bound parameters, which must stay out of both. An error that
    /// only names tables, columns, functions, types or resources reads as
    /// the client sees it. Any other text can quote a value, so only what
    /// kind of error it is and the SQLSTATE are kept.
    pub fn without_values(&self) -> String {
        let kind = match self {
            ArnebError::Plan(
                PlanError::TableNotFound(_)
                | PlanError::AccessDenied(_)
                | PlanError::ColumnNotFound { .. }
                | PlanError::TypeMismatch { .. }
                | PlanError::FunctionNotFound { .. }
                | PlanError::AmbiguousReference { .. }
                | PlanError::ParameterTypeConflict { .. },
            )
            | ArnebError::Execution(ExecutionError::ResourceExhausted(_))
            | ArnebError::Catalog(
                CatalogError::CatalogNotFound(_)
                | CatalogError::SchemaNotFound(_)
                | CatalogError::AccessDenied(_),
            ) => return self.to_string(),
            ArnebError::Plan(PlanError::Data { kind, .. })
            | ArnebError::Execution(ExecutionError::Data { kind, .. })
            | ArnebError::Connector(ConnectorError::Data { kind, .. }) => match kind {
                DataErrorKind::DivisionByZero => return "Division by zero".to_string(),
                kind => kind.description(),
            },
            // The reason can quote the transport's or the worker's error.
            ArnebError::Execution(ExecutionError::WorkerLost {
                worker_id, address, ..
            }) => return format!("worker '{worker_id}' ({address}) was lost"),
            ArnebError::Parse(ParseError::InvalidSyntax(_)) => "invalid syntax",
            ArnebError::Parse(ParseError::UnsupportedFeature(_)) => "unsupported feature",
            ArnebError::Plan(PlanError::InvalidExpression { .. }) => "invalid expression",
            ArnebError::Plan(PlanError::UnsupportedExpression { .. }) => "unsupported expression",
            ArnebError::Plan(PlanError::InvalidLiteral { .. }) => "invalid literal",
            ArnebError::Plan(PlanError::SourceUnavailable(_)) => "source unavailable",
            ArnebError::Plan(PlanError::TableUnreadable(_)) => "cannot read a table",
            ArnebError::Plan(_) => "planning failed",
            ArnebError::Execution(_) => "execution failed",
            ArnebError::Connector(_) => "data source error",
            ArnebError::Catalog(_) => "catalog error",
            ArnebError::Config(_) => "configuration error",
        };
        let sqlstate = self.sqlstate();
        format!("{kind} (SQLSTATE {sqlstate}, details withheld: bound parameters)")
    }
}

/// Errors from SQL parsing.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ParseError {
    /// The SQL statement contains a syntax error.
    #[error("invalid syntax: {0}")]
    InvalidSyntax(String),

    /// The SQL statement uses a feature not yet supported.
    #[error("unsupported feature: {0}")]
    UnsupportedFeature(String),
}

impl ParseError {
    /// Returns the source location embedded in this error, if any.
    ///
    /// sqlparser reports positions as trailing text of the form
    /// `Line: N, Column: M`; this parses that suffix.
    pub fn location(&self) -> Option<Location> {
        let msg = match self {
            ParseError::InvalidSyntax(m) | ParseError::UnsupportedFeature(m) => m,
        };
        let rest = &msg[msg.rfind("Line: ")? + "Line: ".len()..];
        let (line, rest) = rest.split_once(", Column: ")?;
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        Some(Location {
            line: line.trim().parse().ok()?,
            column: digits.parse().ok()?,
        })
    }
}

/// Errors from query planning.
///
/// Variants that reference a specific source construct carry
/// `location: Option<Location>`. Use [`PlanError::location`] to retrieve
/// it without matching every variant.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PlanError {
    /// The referenced table does not exist in any catalog.
    #[error("table not found: {0}")]
    TableNotFound(String),

    /// The session user may not read a referenced table (access control).
    /// The message is the denial, e.g. `Cannot select from table c.s.t`.
    #[error("Access Denied: {0}")]
    AccessDenied(String),

    /// The referenced column does not exist in the table schema.
    #[error("column not found: {name}")]
    ColumnNotFound {
        /// Column name that failed to resolve.
        name: String,
        /// Source position of the column reference, if known.
        location: Option<Location>,
        /// Nearest in-scope column names ("did you mean"), best first.
        candidates: Vec<String>,
    },

    /// An expression has incompatible types.
    #[error("type mismatch: expected {expected}, found {found}")]
    TypeMismatch {
        /// The type that was expected.
        expected: DataType,
        /// The type that was actually found.
        found: DataType,
        /// Source position of the offending expression, if known.
        location: Option<Location>,
    },

    /// An expression is syntactically valid but semantically invalid.
    #[error("invalid expression: {message}")]
    InvalidExpression {
        /// Explanation of what went wrong.
        message: String,
        /// Source position of the offending expression, if known.
        location: Option<Location>,
    },

    /// A referenced function name does not exist in the scalar or
    /// aggregate registry.
    #[error("function not found: {name}")]
    FunctionNotFound {
        /// Function name that failed to resolve.
        name: String,
        /// Source position of the call site, if known.
        location: Option<Location>,
    },

    /// The planner does not support the requested expression construct.
    #[error("unsupported expression: {message}")]
    UnsupportedExpression {
        /// Human-readable description of what is unsupported.
        message: String,
        /// Source position of the offending expression, if known.
        location: Option<Location>,
    },

    /// A column name is ambiguous (matches more than one input relation).
    #[error("ambiguous column reference: {name}")]
    AmbiguousReference {
        /// Column name that matched multiple sources.
        name: String,
        /// Source position of the column reference, if known.
        location: Option<Location>,
    },

    /// A literal value is malformed for its declared target type —
    /// detected at plan time by [`crate::diagnostic`] / constant
    /// folding when converting `Cast(Literal)` (e.g., unparseable
    /// `DATE '1998-13-45'`).
    #[error("invalid literal: {message}")]
    InvalidLiteral {
        /// Human-readable explanation of the parse / conversion failure.
        message: String,
        /// Source position of the offending literal, if known.
        location: Option<Location>,
    },

    /// A constant the planner folds is bad for its type (e.g.
    /// `CAST('abc' AS INTEGER)`, `CAST(300 AS TINYINT)`): the plan-time
    /// twin of [`ExecutionError::Data`], with the same kinds.
    #[error("{message}")]
    Data {
        /// What is wrong with the value.
        kind: DataErrorKind,
        /// Human-readable description of the bad value.
        message: String,
        /// Source position of the offending expression, if known.
        location: Option<Location>,
    },

    /// Extended-query parameter inferred as two incompatible types at
    /// different usage sites (e.g., `$1` used in `a <= $1` against a
    /// Date column AND in `b = $1` against an Int column).
    #[error("parameter ${index} inferred as incompatible types: {conflict_types}")]
    ParameterTypeConflict {
        /// 1-based placeholder index.
        index: usize,
        /// Human-readable list of the conflicting types.
        conflict_types: String,
        /// Source position of the second inference site, if known.
        location: Option<Location>,
    },

    /// A view that cannot be created as written, or no longer read: its
    /// query fails or gives other columns than when it was created. The
    /// message names the view. It has no location: a position would be in
    /// the view's stored query, not in the statement.
    #[error("{0}")]
    View(String),

    /// A source the query reads could not be asked about a table (e.g. its
    /// metastore is unreachable). Not a missing table and not an engine
    /// bug: clients see it as an external failure to retry.
    #[error("source unavailable: {0}")]
    SourceUnavailable(String),

    /// A table the query reads exists, but what describes it cannot be read
    /// or asks for something Arneb does not have
    /// ([`CatalogError::TableUnreadable`]). The message names the table.
    #[error("cannot read table {0}")]
    TableUnreadable(String),

    /// The table does not have the version a query asks for
    /// ([`CatalogError::VersionNotFound`]), or the version given can be none.
    #[error("{0}")]
    TableVersion(String),

    /// Files a query reads directly (`read_parquet`, `FROM 'path'`) could
    /// not be read: none match, a format is unknown, schemas disagree, or
    /// reading files is turned off.
    #[error("{0}")]
    Files(String),

    /// An internal planner invariant was violated. These errors carry no
    /// location because they point at engine-internal state rather than
    /// user SQL.
    #[error("planner internal error: {0}")]
    InternalError(String),
}

impl PlanError {
    /// Returns the source location attached to this error, if the
    /// variant carries one. This lets diagnostics render `file:line:col`
    /// without matching every variant explicitly.
    pub fn location(&self) -> Option<Location> {
        match self {
            PlanError::ColumnNotFound { location, .. }
            | PlanError::TypeMismatch { location, .. }
            | PlanError::InvalidExpression { location, .. }
            | PlanError::FunctionNotFound { location, .. }
            | PlanError::UnsupportedExpression { location, .. }
            | PlanError::AmbiguousReference { location, .. }
            | PlanError::InvalidLiteral { location, .. }
            | PlanError::Data { location, .. }
            | PlanError::ParameterTypeConflict { location, .. } => *location,
            PlanError::TableNotFound(_)
            | PlanError::AccessDenied(_)
            | PlanError::View(_)
            | PlanError::SourceUnavailable(_)
            | PlanError::TableUnreadable(_)
            | PlanError::TableVersion(_)
            | PlanError::Files(_)
            | PlanError::InternalError(_) => None,
        }
    }

    /// Short helper to construct `ColumnNotFound` without a location.
    /// Keeps existing call sites `PlanError::ColumnNotFound(name)` working
    /// with a tiny migration (`PlanError::column_not_found(name)`).
    pub fn column_not_found(name: impl Into<String>) -> Self {
        Self::ColumnNotFound {
            name: name.into(),
            location: None,
            candidates: Vec::new(),
        }
    }

    /// Short helper to construct `InvalidExpression` without a location.
    pub fn invalid_expression(message: impl Into<String>) -> Self {
        Self::InvalidExpression {
            message: message.into(),
            location: None,
        }
    }
}

/// Errors from query execution.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ExecutionError {
    /// An error propagated from the Arrow compute layer.
    #[error("arrow error: {0}")]
    ArrowError(#[source] arrow::error::ArrowError),

    /// A value the query computed is bad for its type: a cast the target
    /// cannot hold, an overflow, a division by zero (SQL class 22). The
    /// message is what the client sees.
    #[error("{message}")]
    Data {
        /// What is wrong with the value; decides the SQLSTATE / Trino code.
        kind: DataErrorKind,
        /// Human-readable description of the bad value.
        message: String,
    },

    /// An operation that is not valid in the current execution context.
    #[error("invalid operation: {0}")]
    InvalidOperation(String),

    /// A resource limit (memory, threads, etc.) has been exceeded.
    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),

    /// An operation ended without an outcome: it may or may not have taken
    /// effect (e.g. a query kill whose task was dropped mid-kill).
    #[error("interrupted: {0}")]
    Interrupted(String),

    /// A worker running part of a distributed query was lost: it crashed,
    /// its connection broke, it could not be reached, it missed its
    /// heartbeat deadline, or it left the cluster. The coordinator raises
    /// it where it detects the loss; operators re-raising it keep it
    /// ([`ExecutionError::upstream`]), and query retry
    /// (`retry_policy = "query"`) re-runs a query on this variant alone.
    ///
    /// The text is the one clients saw before the variant existed, so
    /// `reason` starts with how the loss showed: `lost: no heartbeat for
    /// 10 s`, `failed: <transport error>` or `unreachable: <error>`.
    #[error("invalid operation: worker '{worker_id}' ({address}) {reason}")]
    WorkerLost {
        /// The lost worker's id.
        worker_id: String,
        /// Its Flight address (empty when unknown).
        address: String,
        /// How the loss showed, as above.
        reason: String,
    },
}

/// Arrow's own error variants say when a kernel hit a bad value
/// (`DivideByZero`, `ArithmeticOverflow`); those become
/// [`ExecutionError::Data`]. Everything else stays an Arrow error. A failed
/// cast is a `CastError` whether the value or the cast is at fault, so the
/// cast site classifies it with [`DataErrorKind::of_cast`] instead.
impl From<arrow::error::ArrowError> for ExecutionError {
    fn from(err: arrow::error::ArrowError) -> Self {
        use arrow::error::ArrowError;
        match err {
            ArrowError::DivideByZero => ExecutionError::Data {
                kind: DataErrorKind::DivisionByZero,
                message: "Division by zero".to_string(),
            },
            ArrowError::ArithmeticOverflow(message) => ExecutionError::Data {
                kind: DataErrorKind::NumericValueOutOfRange,
                message,
            },
            other => ExecutionError::ArrowError(other),
        }
    }
}

/// What is wrong with a value in a data error (SQL class 22). Each protocol
/// maps it to its own code: pgwire SQLSTATE, Trino `StandardErrorCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DataErrorKind {
    /// A number does not fit the target type (a narrowing cast, an
    /// arithmetic overflow). pgwire `22003`, Trino `NUMERIC_VALUE_OUT_OF_RANGE`.
    NumericValueOutOfRange,
    /// A string is not a valid number or boolean, or the text of a value is
    /// longer than the `VARCHAR(n)` it is cast to. pgwire `22P02`, Trino
    /// `INVALID_CAST_ARGUMENT`.
    InvalidTextRepresentation,
    /// A string is not a valid date, time or timestamp. pgwire `22007`,
    /// Trino `INVALID_CAST_ARGUMENT`.
    InvalidDatetimeFormat,
    /// Division (or modulo) by zero. pgwire `22012`, Trino `DIVISION_BY_ZERO`.
    DivisionByZero,
    /// A NULL written into a `NOT NULL` column. pgwire `23502`
    /// (`not_null_violation`, class 23 rather than 22), Trino
    /// `CONSTRAINT_VIOLATION`.
    NotNullViolation,
    /// Several rows of the source of a `MERGE` change one row of its target.
    /// pgwire `21000` (`cardinality_violation`), Trino
    /// `MERGE_TARGET_ROW_MULTIPLE_MATCHES`.
    MultipleMatches,
    /// A floating-point NaN cast to an integer type. pgwire `22003`, as
    /// PostgreSQL reports `'NaN'::float8::int`; Trino `INVALID_CAST_ARGUMENT`.
    NanToInteger,
    /// A function argument outside its domain, such as `NTILE(0)`. pgwire
    /// `22023`, Trino `INVALID_FUNCTION_ARGUMENT`.
    InvalidFunctionArgument,
    /// A recursive query did not end within the allowed number of steps.
    /// pgwire `54001`, Trino `NOT_SUPPORTED`.
    RecursionLimit,
}

impl DataErrorKind {
    /// The kind of a failed cast of a value from `from` to `to`, decided by
    /// the types alone: a string that does not parse, or a value outside
    /// the target's range. For a cast between arrays, the element types
    /// decide.
    pub fn of_cast(from: &arrow::datatypes::DataType, to: &arrow::datatypes::DataType) -> Self {
        use arrow::datatypes::DataType as A;
        if let (A::List(from), A::List(to)) = (from, to) {
            return Self::of_cast(from.data_type(), to.data_type());
        }
        let from_text = matches!(from, A::Utf8 | A::LargeUtf8 | A::Utf8View);
        let to_datetime = matches!(
            to,
            A::Date32 | A::Date64 | A::Timestamp(..) | A::Time32(_) | A::Time64(_)
        );
        match (from_text, to_datetime) {
            (true, true) => Self::InvalidDatetimeFormat,
            (true, false) => Self::InvalidTextRepresentation,
            (false, _) => Self::NumericValueOutOfRange,
        }
    }

    /// The kind of a cast from `from` to `to` that failed with `err`: as
    /// [`Self::of_cast`], except a NaN cast to an integer, which only the
    /// error itself can tell from a value out of range.
    pub fn of_cast_error(
        from: &arrow::datatypes::DataType,
        to: &arrow::datatypes::DataType,
        err: &arrow::error::ArrowError,
    ) -> Self {
        use arrow::datatypes::DataType as A;
        if let (A::List(from), A::List(to)) = (from, to) {
            return Self::of_cast_error(from.data_type(), to.data_type(), err);
        }
        if crate::numeric_cast::is_nan_cast_error(from, to, err) {
            Self::NanToInteger
        } else {
            Self::of_cast(from, to)
        }
    }

    /// PostgreSQL's SQLSTATE for the kind, as PostgreSQL itself reports the
    /// same failure: `'abc'::int` is `22P02`, `70000::int2` is `22003`,
    /// `'x'::date` is `22007`, `1/0` is `22012`.
    pub fn sqlstate(self) -> &'static str {
        match self {
            Self::NumericValueOutOfRange | Self::NanToInteger => "22003",
            Self::InvalidTextRepresentation => "22P02",
            Self::InvalidDatetimeFormat => "22007",
            Self::DivisionByZero => "22012",
            Self::NotNullViolation => "23502",
            Self::MultipleMatches => "21000",
            Self::InvalidFunctionArgument => "22023",
            Self::RecursionLimit => "54001",
        }
    }

    /// What is wrong, without the value.
    fn description(self) -> &'static str {
        match self {
            Self::NumericValueOutOfRange => "numeric value out of range",
            Self::InvalidTextRepresentation => "invalid text for the target type",
            Self::InvalidDatetimeFormat => "invalid date, time or timestamp",
            Self::DivisionByZero => "division by zero",
            Self::NanToInteger => "NaN cast to an integer",
            Self::NotNullViolation => "NULL in a NOT NULL column",
            Self::MultipleMatches => "a row matched by several rows of a MERGE",
            Self::InvalidFunctionArgument => "invalid function argument",
            Self::RecursionLimit => "recursion depth limit exceeded",
        }
    }

    /// Stable name of the kind, used to carry it across the exchange wire.
    pub fn tag(self) -> &'static str {
        match self {
            Self::NumericValueOutOfRange => "numeric-value-out-of-range",
            Self::InvalidTextRepresentation => "invalid-text-representation",
            Self::InvalidDatetimeFormat => "invalid-datetime-format",
            Self::DivisionByZero => "division-by-zero",
            Self::NanToInteger => "nan-to-integer",
            Self::NotNullViolation => "not-null-violation",
            Self::MultipleMatches => "multiple-matches",
            Self::InvalidFunctionArgument => "invalid-function-argument",
            Self::RecursionLimit => "recursion-limit",
        }
    }

    /// The kind a [`Self::tag`] names.
    pub fn from_tag(tag: &str) -> Option<Self> {
        [
            Self::NumericValueOutOfRange,
            Self::InvalidTextRepresentation,
            Self::InvalidDatetimeFormat,
            Self::DivisionByZero,
            Self::NanToInteger,
            Self::NotNullViolation,
            Self::MultipleMatches,
            Self::InvalidFunctionArgument,
            Self::RecursionLimit,
        ]
        .into_iter()
        .find(|kind| kind.tag() == tag)
    }
}

/// Errors from data source connectors.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ConnectorError {
    /// Failed to establish a connection to the data source.
    #[error("connection failed: {0}")]
    ConnectionFailed(String),

    /// The requested table does not exist in the data source.
    #[error("table not found: {0}")]
    TableNotFound(String),

    /// A table being created already exists in the data source.
    #[error("table already exists: {0}")]
    TableAlreadyExists(String),

    /// An error occurred while reading data from the source.
    #[error("read error: {0}")]
    ReadError(String),

    /// The connector does not support the requested operation.
    #[error("unsupported operation: {0}")]
    UnsupportedOperation(String),

    /// An error occurred while writing data to the source (a table's files,
    /// a database's manifest). The previous contents stay as they were.
    #[error("write error: {0}")]
    WriteError(String),

    /// Another writer changed the table first, and too often or in a way that
    /// the rows do not fit any more. Nothing was written, so the statement can
    /// be run again.
    #[error("write conflict: {0}; nothing was written, the statement can be run again")]
    WriteConflict(String),

    /// The rows given to a writer are bad for the table: the connector's twin
    /// of [`ExecutionError::Data`].
    #[error("{message}")]
    Data {
        /// What is wrong with them.
        kind: DataErrorKind,
        /// Human-readable description.
        message: String,
    },

    /// The table can be read but not written (a registered file, say). The
    /// message names the table and what to do instead.
    #[error("{0}")]
    ReadOnly(String),

    /// The statement is for a table and the name is a view's, or the other
    /// way round. The message names the object and what it is.
    #[error("{0}")]
    WrongObjectType(String),
}

/// Errors from the catalog system.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CatalogError {
    /// The named catalog is not registered.
    #[error("catalog not found: {0}")]
    CatalogNotFound(String),

    /// The named schema does not exist within its catalog.
    #[error("schema not found: {0}")]
    SchemaNotFound(String),

    /// A table with this name already exists in the schema.
    #[error("table already exists: {0}")]
    TableAlreadyExists(String),

    /// The session user is not allowed this access (access control). The
    /// message is the denial, e.g. `Cannot select from table c.s.t`.
    #[error("Access Denied: {0}")]
    AccessDenied(String),

    /// The source could not be asked whether the object exists (e.g. its
    /// metastore is unreachable). Distinct from a not-found answer, so a
    /// caller does not mistake an outage for a missing object.
    #[error("catalog unavailable: {0}")]
    Unavailable(String),

    /// The table exists, but what describes it cannot be read (its metadata
    /// file, say). Unlike [`Unavailable`](Self::Unavailable) it concerns
    /// this table only, so a listing leaves the table out and goes on.
    #[error("cannot read table {0}")]
    TableUnreadable(String),

    /// The table does not have the version a query asks for with
    /// `FOR VERSION AS OF` or `FOR TIMESTAMP AS OF`. The message names both.
    #[error("{0}")]
    VersionNotFound(String),

    /// Files a query reads directly could not be resolved (see
    /// [`PlanError::Files`]), or a `COPY ... TO` asked for a file that
    /// cannot be written as asked (its format, options or path).
    #[error("{0}")]
    Files(String),

    /// Writing a `COPY ... TO` file failed part-way (disk full, the
    /// directory missing, the object store refusing the upload).
    #[error("{0}")]
    FileWrite(String),
}

/// Errors from configuration loading.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The configuration file does not exist at the given path.
    #[error("config file not found: {0}")]
    FileNotFound(String),

    /// The configuration file could not be parsed.
    #[error("config parse error: {0}")]
    ParseError(String),

    /// A configuration value failed validation.
    #[error("invalid config value for '{key}': '{value}' ({reason})")]
    InvalidValue {
        /// The configuration key that has an invalid value.
        key: String,
        /// The invalid value that was provided.
        value: String,
        /// Why the value is invalid.
        reason: String,
    },
}

/// Convenience type alias for Results using ArnebError.
pub type Result<T> = std::result::Result<T, ArnebError>;

impl ExecutionError {
    /// Whether this is [`ExecutionError::Interrupted`]: decided by the
    /// variant, never by the message.
    pub fn is_interrupted(&self) -> bool {
        matches!(self, ExecutionError::Interrupted(_))
    }

    /// An upstream failure (an input stream, a child operator, a remote
    /// task) re-raised by an operator under `context`. A memory-limit
    /// failure keeps its variant and its message, so it reaches the client
    /// as one (pgwire `53200`, Trino `EXCEEDED_LOCAL_MEMORY_LIMIT`) however
    /// many operators re-raise it (admission-control D3). A data error and
    /// a lost worker ([`ExecutionError::WorkerLost`], which query retry
    /// matches on) are kept the same way. Anything else becomes
    /// `InvalidOperation("{context}: {err}")`.
    pub fn upstream(context: impl std::fmt::Display, err: impl Into<ArnebError>) -> Self {
        match err.into() {
            ArnebError::Execution(ExecutionError::ResourceExhausted(msg)) => {
                ExecutionError::ResourceExhausted(msg)
            }
            ArnebError::Execution(data @ ExecutionError::Data { .. }) => data,
            ArnebError::Execution(lost @ ExecutionError::WorkerLost { .. }) => lost,
            other => ExecutionError::InvalidOperation(format!("{context}: {other}")),
        }
    }
}

/// Whether `err` is a memory-limit failure. Decided by the variant alone:
/// operators keep it when they re-raise one ([`ExecutionError::upstream`]),
/// and the exchange restores it from the gRPC status code, so no error
/// text (a table name, a string value) can make an error look like one.
pub fn is_resource_exhausted(err: &ArnebError) -> bool {
    matches!(
        err,
        ArnebError::Execution(ExecutionError::ResourceExhausted(_))
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn without_values_keeps_only_messages_that_quote_no_value() {
        let data = |kind| ExecutionError::Data {
            kind,
            message: "Cannot cast 'secret' to INTEGER".into(),
        };
        let kept: [(ArnebError, &str); 4] = [
            (
                PlanError::column_not_found("nme").into(),
                "column not found: nme",
            ),
            (
                ExecutionError::ResourceExhausted("query memory limit exceeded".into()).into(),
                "resource exhausted: query memory limit exceeded",
            ),
            (
                data(DataErrorKind::DivisionByZero).into(),
                "Division by zero",
            ),
            (
                ExecutionError::WorkerLost {
                    worker_id: "w1".into(),
                    address: "10.0.0.1:9091".into(),
                    reason: "failed: secret".into(),
                }
                .into(),
                "worker 'w1' (10.0.0.1:9091) was lost",
            ),
        ];
        for (error, text) in kept {
            assert_eq!(error.without_values(), text);
        }

        let withheld: [(ArnebError, &str); 4] = [
            (
                data(DataErrorKind::InvalidTextRepresentation).into(),
                "invalid text for the target type (SQLSTATE 22P02,",
            ),
            (
                PlanError::invalid_expression("bad 'secret'").into(),
                "invalid expression (SQLSTATE 42601,",
            ),
            (
                ExecutionError::InvalidOperation("secret".into()).into(),
                "execution failed (SQLSTATE XX000,",
            ),
            (
                ConnectorError::ReadError("secret".into()).into(),
                "data source error (SQLSTATE 58030,",
            ),
        ];
        for (error, start) in withheld {
            let text = error.without_values();
            assert!(text.starts_with(start), "{text}");
            assert!(!text.contains("secret"), "{text}");
        }
    }

    #[test]
    fn resource_exhausted_survives_upstream_wrapping() {
        let root = ExecutionError::ResourceExhausted("query memory limit exceeded: x".into());
        let once = ExecutionError::upstream("aggregate input stream", ArnebError::Execution(root));
        let twice = ExecutionError::upstream(format_args!("TopKExec.input"), once);
        let err = ArnebError::Execution(twice);
        assert!(is_resource_exhausted(&err));
        assert_eq!(
            err.to_string(),
            "resource exhausted: query memory limit exceeded: x"
        );

        let other = ExecutionError::upstream(
            "aggregate input stream",
            ExecutionError::InvalidOperation("boom".into()),
        );
        assert_eq!(
            other.to_string(),
            "invalid operation: aggregate input stream: invalid operation: boom"
        );
        assert!(!is_resource_exhausted(&ArnebError::Execution(other)));
    }

    /// #187: a lost worker keeps its variant and its text through any
    /// number of operators, so query retry can match on it, and clients
    /// see the same message and SQLSTATE as before the variant existed.
    #[test]
    fn worker_lost_survives_upstream_wrapping() {
        let root = ExecutionError::WorkerLost {
            worker_id: "worker-2".into(),
            address: "http://w2:9090".into(),
            reason: "lost: no heartbeat for 10 s".into(),
        };
        let once = ExecutionError::upstream("aggregate input stream", root);
        let twice = ExecutionError::upstream("root stage collection failed", once);
        assert!(
            matches!(&twice, ExecutionError::WorkerLost { worker_id, .. } if worker_id == "worker-2"),
            "{twice:?}"
        );
        let err = ArnebError::Execution(twice);
        assert_eq!(
            err.to_string(),
            "invalid operation: worker 'worker-2' (http://w2:9090) lost: no heartbeat for 10 s"
        );
        assert_eq!(err.sqlstate(), "XX000");
        assert!(!is_resource_exhausted(&err));
    }

    /// #145: classification never looks at the text. A table literally
    /// named like the old wire tag is still a missing table.
    #[test]
    fn resource_exhausted_is_not_sniffed_from_text() {
        let err = ArnebError::Plan(PlanError::TableNotFound("[resource exhausted] x".into()));
        assert!(!is_resource_exhausted(&err));
        let err = ArnebError::Execution(ExecutionError::InvalidOperation(
            "resource exhausted: [resource exhausted] x".into(),
        ));
        assert!(!is_resource_exhausted(&err));
    }

    use super::*;

    #[test]
    fn parse_error_display() {
        let err = ParseError::InvalidSyntax("unexpected token SELCT".to_string());
        assert_eq!(err.to_string(), "invalid syntax: unexpected token SELCT");
    }

    #[test]
    fn parse_error_unsupported_display() {
        let err = ParseError::UnsupportedFeature("LATERAL JOIN".to_string());
        assert_eq!(err.to_string(), "unsupported feature: LATERAL JOIN");
    }

    #[test]
    fn plan_error_type_mismatch_display() {
        let err = PlanError::TypeMismatch {
            expected: DataType::Int64,
            found: DataType::Utf8,
            location: None,
        };
        assert_eq!(err.to_string(), "type mismatch: expected Int64, found Utf8");
    }

    #[test]
    fn parse_error_location_is_read_from_sqlparser_text() {
        let e =
            ParseError::InvalidSyntax("Expected: ..., found: FORM at Line: 2, Column: 8".into());
        assert_eq!(e.location(), Some(Location { line: 2, column: 8 }));
        assert_eq!(ParseError::InvalidSyntax("nope".into()).location(), None);
    }

    #[test]
    fn plan_error_location_accessor() {
        let loc = Location {
            line: 3,
            column: 19,
        };
        let err = PlanError::ColumnNotFound {
            name: "l_shipdate".to_string(),
            location: Some(loc),
            candidates: vec![],
        };
        assert_eq!(err.location(), Some(loc));

        let err = PlanError::TableNotFound("users".to_string());
        assert_eq!(err.location(), None);
    }

    #[test]
    fn execution_error_from_arrow() {
        let arrow_err = arrow::error::ArrowError::ComputeError("test".to_string());
        let exec_err = ExecutionError::from(arrow_err);
        assert!(exec_err.to_string().contains("arrow error"));
        // Verify source() chaining
        assert!(std::error::Error::source(&exec_err).is_some());
    }

    #[test]
    fn connector_error_display() {
        let err = ConnectorError::ConnectionFailed("timeout after 30s".to_string());
        assert_eq!(err.to_string(), "connection failed: timeout after 30s");
    }

    #[test]
    fn catalog_error_display() {
        let err = CatalogError::SchemaNotFound("public".to_string());
        assert_eq!(err.to_string(), "schema not found: public");
    }

    #[test]
    fn config_error_invalid_value_display() {
        let err = ConfigError::InvalidValue {
            key: "port".to_string(),
            value: "not_a_number".to_string(),
            reason: "expected u16".to_string(),
        };
        assert_eq!(
            err.to_string(),
            "invalid config value for 'port': 'not_a_number' (expected u16)"
        );
    }

    #[test]
    fn arneb_error_from_parse() {
        let parse_err = ParseError::InvalidSyntax("bad sql".to_string());
        let arneb_err: ArnebError = parse_err.into();
        assert!(matches!(arneb_err, ArnebError::Parse(_)));
        assert!(arneb_err.to_string().contains("bad sql"));
    }

    #[test]
    fn arneb_error_from_plan() {
        let plan_err = PlanError::TableNotFound("users".to_string());
        let arneb_err: ArnebError = plan_err.into();
        assert!(matches!(arneb_err, ArnebError::Plan(_)));
    }

    #[test]
    fn arneb_error_from_execution() {
        let exec_err = ExecutionError::ResourceExhausted("memory limit exceeded".to_string());
        let arneb_err: ArnebError = exec_err.into();
        assert!(matches!(arneb_err, ArnebError::Execution(_)));
    }

    #[test]
    fn arneb_error_from_connector() {
        let conn_err = ConnectorError::ReadError("disk full".to_string());
        let arneb_err: ArnebError = conn_err.into();
        assert!(matches!(arneb_err, ArnebError::Connector(_)));
    }

    #[test]
    fn arneb_error_from_catalog() {
        let cat_err = CatalogError::TableAlreadyExists("users".to_string());
        let arneb_err: ArnebError = cat_err.into();
        assert!(matches!(arneb_err, ArnebError::Catalog(_)));
    }

    #[test]
    fn arneb_error_from_config() {
        let cfg_err = ConfigError::FileNotFound("/etc/trino.toml".to_string());
        let arneb_err: ArnebError = cfg_err.into();
        assert!(matches!(arneb_err, ArnebError::Config(_)));
    }

    #[test]
    fn arrow_bad_value_errors_become_data_errors() {
        use arrow::error::ArrowError;
        let kind = |e: ArrowError| match ExecutionError::from(e) {
            ExecutionError::Data { kind, .. } => Some(kind),
            _ => None,
        };
        assert_eq!(
            kind(ArrowError::DivideByZero),
            Some(DataErrorKind::DivisionByZero)
        );
        assert_eq!(
            kind(ArrowError::ArithmeticOverflow("1 + 2".into())),
            Some(DataErrorKind::NumericValueOutOfRange)
        );
        // A cast error may be the cast's fault, not the value's: the cast
        // site decides, so the conversion leaves it an Arrow error.
        assert_eq!(kind(ArrowError::CastError("x".into())), None);
        assert_eq!(kind(ArrowError::ComputeError("x".into())), None);
    }

    #[test]
    fn data_errors_survive_upstream_wrapping_with_their_message() {
        let root = ExecutionError::Data {
            kind: DataErrorKind::InvalidTextRepresentation,
            message: "Cannot cast string 'abc' to value of Int32 type".into(),
        };
        let once = ExecutionError::upstream("aggregate input stream", root);
        let twice = ExecutionError::upstream("TopKExec.input", once);
        assert!(matches!(
            &twice,
            ExecutionError::Data {
                kind: DataErrorKind::InvalidTextRepresentation,
                ..
            }
        ));
        assert_eq!(
            twice.to_string(),
            "Cannot cast string 'abc' to value of Int32 type"
        );
    }

    #[test]
    fn cast_failures_are_classified_by_their_types() {
        use arrow::datatypes::{DataType as A, TimeUnit};
        assert_eq!(
            DataErrorKind::of_cast(&A::Utf8, &A::Int32),
            DataErrorKind::InvalidTextRepresentation
        );
        assert_eq!(
            DataErrorKind::of_cast(&A::Utf8, &A::Boolean),
            DataErrorKind::InvalidTextRepresentation
        );
        assert_eq!(
            DataErrorKind::of_cast(&A::Utf8, &A::Date32),
            DataErrorKind::InvalidDatetimeFormat
        );
        assert_eq!(
            DataErrorKind::of_cast(&A::Utf8, &A::Timestamp(TimeUnit::Microsecond, None)),
            DataErrorKind::InvalidDatetimeFormat
        );
        assert_eq!(
            DataErrorKind::of_cast(&A::Int64, &A::Int32),
            DataErrorKind::NumericValueOutOfRange
        );
        assert_eq!(
            DataErrorKind::of_cast(&A::Float64, &A::Int32),
            DataErrorKind::NumericValueOutOfRange
        );
        assert_eq!(
            DataErrorKind::of_cast(&A::Int64, &A::Decimal128(5, 0)),
            DataErrorKind::NumericValueOutOfRange
        );
    }

    #[test]
    fn data_error_kinds_round_trip_through_their_tag() {
        for kind in [
            DataErrorKind::NumericValueOutOfRange,
            DataErrorKind::InvalidTextRepresentation,
            DataErrorKind::InvalidDatetimeFormat,
            DataErrorKind::DivisionByZero,
            DataErrorKind::NanToInteger,
        ] {
            assert_eq!(DataErrorKind::from_tag(kind.tag()), Some(kind));
        }
        assert_eq!(DataErrorKind::from_tag("resource-exhausted"), None);
    }

    #[test]
    fn execution_error_source_chain() {
        let arrow_err = arrow::error::ArrowError::InvalidArgumentError("bad arg".to_string());
        let exec_err = ExecutionError::ArrowError(arrow_err);
        let source = std::error::Error::source(&exec_err).unwrap();
        let downcast = source.downcast_ref::<arrow::error::ArrowError>();
        assert!(downcast.is_some());
    }
}
