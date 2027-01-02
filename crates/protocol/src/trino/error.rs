//! Mapping from [`ArnebError`] to the Trino `QueryError` JSON object.

use arneb_common::diagnostic::{render_plan_error, SourceFile};
use arneb_common::error::{
    ArnebError, CatalogError, ConnectorError, DataErrorKind, ExecutionError, Location, ParseError,
    PlanError,
};
use serde_json::{json, Value};

/// A Trino `QueryError`: the `(errorCode, errorName, errorType)` triple
/// matches Trino's `StandardErrorCode` so client-side error classification
/// (e.g. "user error vs. server error" retries) behaves the same.
#[derive(Debug, Clone)]
pub(crate) struct TrinoError {
    pub(crate) message: String,
    pub(crate) code: i64,
    pub(crate) name: &'static str,
    pub(crate) kind: &'static str,
    /// SQL position of the offending construct, when known.
    pub(crate) location: Option<Location>,
    /// Nearest-name suggestions (column typos only).
    pub(crate) candidates: Vec<String>,
}

const USER_ERROR: &str = "USER_ERROR";
const INTERNAL_ERROR: &str = "INTERNAL_ERROR";
const INSUFFICIENT_RESOURCES: &str = "INSUFFICIENT_RESOURCES";
const EXTERNAL: &str = "EXTERNAL";
/// A source (metastore, remote database) that could not be asked: the
/// connector error class Trino reports for metastore failures, so
/// clients retry it as `EXTERNAL` rather than treat it as an engine bug
/// or a missing object.
const SOURCE_UNAVAILABLE: (i64, &str, &str) = (16777216, "CONNECTOR_ERROR", EXTERNAL);

impl TrinoError {
    pub(crate) fn user(code: i64, name: &'static str, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code,
            name,
            kind: USER_ERROR,
            location: None,
            candidates: Vec::new(),
        }
    }

    /// A query ran past `query_max_execution_time` / `query_max_run_time`
    /// (Trino `EXCEEDED_TIME_LIMIT`).
    pub(crate) fn exceeded_time_limit(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: 131075,
            name: "EXCEEDED_TIME_LIMIT",
            kind: INSUFFICIENT_RESOURCES,
            location: None,
            candidates: Vec::new(),
        }
    }

    /// A session property has an invalid value (Trino
    /// `INVALID_SESSION_PROPERTY`).
    pub(crate) fn invalid_session_property(message: impl Into<String>) -> Self {
        Self::user(14, "INVALID_SESSION_PROPERTY", message)
    }

    /// The admission queue is full (Trino `QUERY_QUEUE_FULL`).
    pub(crate) fn queue_full(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: 131074,
            name: "QUERY_QUEUE_FULL",
            kind: INSUFFICIENT_RESOURCES,
            location: None,
            candidates: Vec::new(),
        }
    }

    /// A statement's estimated scan is over its budget (Trino
    /// `EXCEEDED_SCAN_LIMIT`); refused before it runs.
    pub(crate) fn exceeded_scan_limit(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: 131081,
            name: "EXCEEDED_SCAN_LIMIT",
            kind: INSUFFICIENT_RESOURCES,
            location: None,
            candidates: Vec::new(),
        }
    }

    /// An agent statement that must be audited, while the audit log cannot be
    /// written; refused before it runs. Trino has no such error, so the name
    /// and code are Arneb's own.
    pub(crate) fn audit_unavailable(why: String) -> Self {
        Self {
            message: format!("Statement was not run: it must be audited, and {why}"),
            code: 65536,
            name: "AUDIT_UNAVAILABLE",
            kind: "INTERNAL_ERROR",
            location: None,
            candidates: Vec::new(),
        }
    }

    pub(crate) fn not_supported(message: impl Into<String>) -> Self {
        Self::user(13, "NOT_SUPPORTED", message)
    }

    pub(crate) fn canceled() -> Self {
        Self::user(3, "USER_CANCELED", "Query was canceled")
    }

    /// Killed by another user through the manage API (manage-api D7).
    pub(crate) fn killed_by(user: &str) -> Self {
        Self::user(3, "USER_CANCELED", format!("Query was killed by {user}"))
    }

    pub(crate) fn abandoned() -> Self {
        Self::user(
            2,
            "ABANDONED_QUERY",
            "Query was abandoned by the client (no request within the client timeout)",
        )
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: 65536,
            name: "GENERIC_INTERNAL_ERROR",
            kind: INTERNAL_ERROR,
            location: None,
            candidates: Vec::new(),
        }
    }

    /// Classifies an engine error. `source` enables the caret-annotated
    /// planner diagnostics already used by the pgwire path.
    pub(crate) fn from_arneb(err: &ArnebError, source: Option<&SourceFile>) -> Self {
        let message = match (err, source) {
            (ArnebError::Plan(e), Some(src)) => render_plan_error(e, src),
            _ => err.to_string(),
        };
        let (code, name, kind) = match err {
            // A memory-limit failure, kept typed by operators re-raising it
            // and across exchanges (admission-control D3).
            _ if arneb_common::error::is_resource_exhausted(err) => (
                131079,
                "EXCEEDED_LOCAL_MEMORY_LIMIT",
                INSUFFICIENT_RESOURCES,
            ),
            // A bad value, at plan time or at run time.
            ArnebError::Plan(PlanError::Data { kind, .. })
            | ArnebError::Execution(ExecutionError::Data { kind, .. })
            | ArnebError::Connector(ConnectorError::Data { kind, .. }) => {
                let (code, name) = data_error_code(*kind);
                (code, name, USER_ERROR)
            }
            ArnebError::Parse(ParseError::UnsupportedFeature(_)) => {
                (13, "NOT_SUPPORTED", USER_ERROR)
            }
            ArnebError::Parse(_) => (1, "SYNTAX_ERROR", USER_ERROR),
            ArnebError::Plan(e) => match e {
                PlanError::TableNotFound(_) => (46, "TABLE_NOT_FOUND", USER_ERROR),
                PlanError::AccessDenied(_) => (4, "PERMISSION_DENIED", USER_ERROR),
                PlanError::ColumnNotFound { .. } => (47, "COLUMN_NOT_FOUND", USER_ERROR),
                PlanError::FunctionNotFound { .. } => (6, "FUNCTION_NOT_FOUND", USER_ERROR),
                PlanError::TableVersion(_) => (76, "INVALID_ARGUMENTS", USER_ERROR),
                PlanError::TypeMismatch { .. } => (58, "TYPE_MISMATCH", USER_ERROR),
                PlanError::UnsupportedExpression { .. } => (13, "NOT_SUPPORTED", USER_ERROR),
                PlanError::InternalError(_) => (65536, "GENERIC_INTERNAL_ERROR", INTERNAL_ERROR),
                PlanError::SourceUnavailable(_) | PlanError::TableUnreadable(_) => {
                    SOURCE_UNAVAILABLE
                }
                _ => (0, "GENERIC_USER_ERROR", USER_ERROR),
            },
            ArnebError::Catalog(e) => match e {
                CatalogError::CatalogNotFound(_) => (44, "CATALOG_NOT_FOUND", USER_ERROR),
                CatalogError::SchemaNotFound(_) => (45, "SCHEMA_NOT_FOUND", USER_ERROR),
                CatalogError::TableAlreadyExists(_) => (50, "TABLE_ALREADY_EXISTS", USER_ERROR),
                CatalogError::AccessDenied(_) => (4, "PERMISSION_DENIED", USER_ERROR),
                CatalogError::Unavailable(_) => SOURCE_UNAVAILABLE,
                CatalogError::FileWrite(_) => (65536, "GENERIC_INTERNAL_ERROR", INTERNAL_ERROR),
                #[allow(unreachable_patterns)]
                _ => (0, "GENERIC_USER_ERROR", USER_ERROR),
            },
            ArnebError::Connector(ConnectorError::TableNotFound(_)) => {
                (46, "TABLE_NOT_FOUND", USER_ERROR)
            }
            ArnebError::Connector(ConnectorError::TableAlreadyExists(_)) => {
                (50, "TABLE_ALREADY_EXISTS", USER_ERROR)
            }
            ArnebError::Connector(ConnectorError::ReadOnly(_)) => (13, "NOT_SUPPORTED", USER_ERROR),
            ArnebError::Connector(ConnectorError::UnsupportedOperation(_)) => {
                (13, "NOT_SUPPORTED", USER_ERROR)
            }
            ArnebError::Connector(ConnectorError::WriteConflict(_)) => {
                (17, "TRANSACTION_CONFLICT", USER_ERROR)
            }
            ArnebError::Connector(ConnectorError::WrongObjectType(_)) => {
                (0, "GENERIC_USER_ERROR", USER_ERROR)
            }
            // Trino reserves 0x0100_0000+ for connector-specific codes.
            ArnebError::Connector(_) => SOURCE_UNAVAILABLE,
            _ => (65536, "GENERIC_INTERNAL_ERROR", INTERNAL_ERROR),
        };
        let (location, candidates) = match err {
            ArnebError::Parse(e) => (e.location(), Vec::new()),
            ArnebError::Plan(PlanError::ColumnNotFound {
                location,
                candidates,
                ..
            }) => (*location, candidates.clone()),
            ArnebError::Plan(e) => (e.location(), Vec::new()),
            _ => (None, Vec::new()),
        };
        Self {
            message,
            code,
            name,
            kind,
            location,
            candidates,
        }
    }

    /// The `error` object of a `QueryResults` response.
    pub(crate) fn to_json(&self) -> Value {
        let mut v = json!({
            "message": self.message,
            "errorCode": self.code,
            "errorName": self.name,
            "errorType": self.kind,
            "failureInfo": {
                "type": "io.trino.spi.TrinoException",
                "message": self.message,
                "suppressed": [],
                "stack": [],
            },
        });
        if let Some(loc) = self.location {
            v["errorLocation"] = json!({"lineNumber": loc.line, "columnNumber": loc.column});
        }
        v
    }
}

/// Trino's `StandardErrorCode` for a data error, as Trino raises it for the
/// same failure: a string that does not cast is `INVALID_CAST_ARGUMENT`, a
/// number that does not fit is `NUMERIC_VALUE_OUT_OF_RANGE`.
fn data_error_code(kind: DataErrorKind) -> (i64, &'static str) {
    match kind {
        DataErrorKind::NumericValueOutOfRange => (19, "NUMERIC_VALUE_OUT_OF_RANGE"),
        DataErrorKind::InvalidTextRepresentation
        | DataErrorKind::InvalidDatetimeFormat
        | DataErrorKind::NanToInteger => (9, "INVALID_CAST_ARGUMENT"),
        DataErrorKind::DivisionByZero => (8, "DIVISION_BY_ZERO"),
        DataErrorKind::NotNullViolation => (16, "CONSTRAINT_VIOLATION"),
        DataErrorKind::MultipleMatches => (103, "MERGE_TARGET_ROW_MULTIPLE_MATCHES"),
        DataErrorKind::InvalidFunctionArgument => (7, "INVALID_FUNCTION_ARGUMENT"),
        DataErrorKind::RecursionLimit => (13, "NOT_SUPPORTED"),
        _ => (0, "GENERIC_USER_ERROR"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_conflict_is_a_transaction_conflict() {
        let err = ArnebError::Connector(ConnectorError::WriteConflict("altered".into()));
        let e = TrinoError::from_arneb(&err, None);
        assert_eq!((e.code, e.name), (17, "TRANSACTION_CONFLICT"));
    }

    #[test]
    fn classifies_common_errors() {
        let e = TrinoError::from_arneb(
            &ArnebError::Parse(ParseError::InvalidSyntax("bad".into())),
            None,
        );
        assert_eq!((e.code, e.name, e.kind), (1, "SYNTAX_ERROR", "USER_ERROR"));
        let e = TrinoError::from_arneb(
            &ArnebError::Parse(ParseError::UnsupportedFeature("INTERSECT ALL".into())),
            None,
        );
        assert_eq!(
            (e.code, e.name, e.kind),
            (13, "NOT_SUPPORTED", "USER_ERROR")
        );
        let e = TrinoError::from_arneb(
            &ArnebError::Plan(PlanError::TableNotFound("t".into())),
            None,
        );
        assert_eq!(e.name, "TABLE_NOT_FOUND");
        let json = e.to_json();
        assert_eq!(json["errorCode"], 46);
        assert_eq!(json["failureInfo"]["type"], "io.trino.spi.TrinoException");
    }

    /// #145: a table named like the old wire tag is still a missing table,
    /// and a memory-limit failure is recognized by its variant.
    #[test]
    fn memory_limit_is_classified_by_variant_not_text() {
        let e = TrinoError::from_arneb(
            &ArnebError::Plan(PlanError::TableNotFound("[resource exhausted] x".into())),
            None,
        );
        assert_eq!(e.name, "TABLE_NOT_FOUND");
        let e = TrinoError::from_arneb(
            &ArnebError::Execution(arneb_common::error::ExecutionError::ResourceExhausted(
                "query memory limit exceeded".into(),
            )),
            None,
        );
        assert_eq!(e.name, "EXCEEDED_LOCAL_MEMORY_LIMIT");
        assert_eq!(e.message, "resource exhausted: query memory limit exceeded");
    }

    /// An unreachable source is `EXTERNAL`, from the planner or straight
    /// from the catalog, never an internal error or a missing object.
    #[test]
    fn an_unreachable_source_is_external() {
        for err in [
            ArnebError::Plan(PlanError::SourceUnavailable("metastore down".into())),
            ArnebError::Catalog(CatalogError::Unavailable("metastore down".into())),
        ] {
            let e = TrinoError::from_arneb(&err, None);
            assert_eq!(
                (e.code, e.name, e.kind),
                (16777216, "CONNECTOR_ERROR", "EXTERNAL"),
                "{err}"
            );
        }
    }

    #[test]
    fn trino_json_carries_error_location() {
        let err = ArnebError::Plan(PlanError::ColumnNotFound {
            name: "x".into(),
            location: Some(Location { line: 1, column: 8 }),
            candidates: vec!["y".into()],
        });
        let e = TrinoError::from_arneb(&err, None);
        assert_eq!(e.candidates, ["y"]);
        assert_eq!(
            e.to_json()["errorLocation"],
            json!({"lineNumber": 1, "columnNumber": 8})
        );
        let e = TrinoError::from_arneb(
            &ArnebError::Plan(PlanError::TableNotFound("t".into())),
            None,
        );
        assert!(e.to_json().get("errorLocation").is_none());
    }
}
