use arneb_common::diagnostic::{render_plan_error, SourceFile};
use arneb_common::error::ArnebError;
use pgwire::error::{ErrorInfo, PgWireError};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[allow(dead_code)]
pub enum ProtocolError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Pipeline(#[from] ArnebError),
}

pub fn arneb_error_to_pg_error(err: &ArnebError) -> PgWireError {
    arneb_error_to_pg_error_with_source(err, None)
}

/// Variant of [`arneb_error_to_pg_error`] that consults the original
/// SQL text (if available) to produce a rustc-style caret-annotated
/// diagnostic in the error message body. SQLSTATE codes are unchanged.
///
/// The source is typically captured at the pgwire entrypoint before
/// planning begins; pass `None` when you don't have it (e.g., error
/// types raised before the parser runs).
pub fn arneb_error_to_pg_error_with_source(
    err: &ArnebError,
    source: Option<&SourceFile>,
) -> PgWireError {
    let (sqlstate, message) = match err {
        // Valid SQL that Arneb does not run yet is feature_not_supported,
        // as in PostgreSQL, not a syntax error a client would read as a typo.
        ArnebError::Parse(e @ arneb_common::error::ParseError::UnsupportedFeature(_)) => {
            ("0A000".to_string(), e.to_string())
        }
        ArnebError::Parse(e) => ("42601".to_string(), e.to_string()),
        ArnebError::Plan(e) => {
            // Classify SQLSTATE by variant so we don't rely on `to_string().contains("column")`.
            use arneb_common::error::PlanError;
            let code = match e {
                PlanError::ColumnNotFound { .. } | PlanError::AmbiguousReference { .. } => "42703",
                PlanError::TableNotFound(_) => "42P01",
                PlanError::AccessDenied(_) => "42501",
                PlanError::FunctionNotFound { .. } => "42883",
                PlanError::TypeMismatch { .. } => "42804",
                PlanError::UnsupportedExpression { .. } | PlanError::InvalidExpression { .. } => {
                    "42601"
                }
                PlanError::Data { kind, .. } => data_error_sqlstate(*kind),
                PlanError::InternalError(_) => "XX000",
                // io_error, class 58 ("system error", external to the
                // server): retryable, and not 08xxx, which drivers read as
                // the client connection itself having failed.
                PlanError::SourceUnavailable(_) => "58030",
                _ => "42P01",
            };
            let message = match source {
                Some(src) => render_plan_error(e, src),
                None => e.to_string(),
            };
            (code.to_string(), message)
        }
        // A query over its memory limit is `out_of_memory`, which clients
        // can tell apart from an internal error (admission-control D3).
        e if arneb_common::error::is_resource_exhausted(e) => ("53200".to_string(), e.to_string()),
        ArnebError::Execution(e @ arneb_common::error::ExecutionError::Data { kind, .. }) => {
            (data_error_sqlstate(*kind).to_string(), e.to_string())
        }
        ArnebError::Execution(e) => ("XX000".to_string(), e.to_string()),
        ArnebError::Connector(e @ arneb_common::error::ConnectorError::TableNotFound(_)) => {
            ("42P01".to_string(), e.to_string())
        }
        ArnebError::Connector(e @ arneb_common::error::ConnectorError::TableAlreadyExists(_)) => {
            ("42P07".to_string(), e.to_string())
        }
        // A table that cannot be written: read_only_sql_transaction, the
        // class PostgreSQL uses for writes refused as read-only.
        ArnebError::Connector(e @ arneb_common::error::ConnectorError::ReadOnly(_)) => {
            ("25006".to_string(), e.to_string())
        }
        ArnebError::Connector(e) => ("58030".to_string(), e.to_string()),
        ArnebError::Catalog(e @ arneb_common::error::CatalogError::AccessDenied(_)) => {
            ("42501".to_string(), e.to_string())
        }
        ArnebError::Catalog(e @ arneb_common::error::CatalogError::Unavailable(_)) => {
            ("58030".to_string(), e.to_string())
        }
        ArnebError::Catalog(e @ arneb_common::error::CatalogError::TableAlreadyExists(_)) => {
            ("42P07".to_string(), e.to_string())
        }
        // A file COPY cannot write as asked (format, options, path, or
        // writes turned off): invalid_parameter_value.
        ArnebError::Catalog(e @ arneb_common::error::CatalogError::Files(_)) => {
            ("22023".to_string(), e.to_string())
        }
        // Writing the file failed: io_error, as for an unreachable source.
        ArnebError::Catalog(e @ arneb_common::error::CatalogError::FileWrite(_)) => {
            ("58030".to_string(), e.to_string())
        }
        ArnebError::Catalog(e) => ("3D000".to_string(), e.to_string()),
        ArnebError::Config(e) => ("F0000".to_string(), e.to_string()),
        _ => ("XX000".to_string(), err.to_string()),
    };

    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        sqlstate,
        message,
    )))
}

/// PostgreSQL's SQLSTATE for a data error (class 22), as PostgreSQL itself
/// reports the same failure: `'abc'::int` is `22P02`, `300::int2` fits but
/// `70000::int2` is `22003`, `'x'::date` is `22007`, `1/0` is `22012`.
fn data_error_sqlstate(kind: arneb_common::error::DataErrorKind) -> &'static str {
    use arneb_common::error::DataErrorKind;
    match kind {
        DataErrorKind::NumericValueOutOfRange | DataErrorKind::NanToInteger => "22003",
        DataErrorKind::InvalidTextRepresentation => "22P02",
        DataErrorKind::InvalidDatetimeFormat => "22007",
        DataErrorKind::DivisionByZero => "22012",
        DataErrorKind::NotNullViolation => "23502",
        _ => "22000",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::error::*;

    #[test]
    fn unsupported_sql_maps_to_feature_not_supported() {
        let err = ArnebError::Parse(ParseError::UnsupportedFeature("INTERSECT ALL".to_string()));
        match arneb_error_to_pg_error(&err) {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "0A000");
                assert!(info.message.contains("INTERSECT ALL"), "{}", info.message);
            }
            other => panic!("expected a user error, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_error_maps_to_42601() {
        let err = ArnebError::Parse(ParseError::InvalidSyntax("unexpected token".into()));
        let pg_err = arneb_error_to_pg_error(&err);
        match pg_err {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "42601");
                assert!(info.message.contains("unexpected token"));
            }
            _ => panic!("expected UserError"),
        }
    }

    #[test]
    fn test_plan_error_maps_to_42p01() {
        let err = ArnebError::Plan(PlanError::TableNotFound("users".into()));
        let pg_err = arneb_error_to_pg_error(&err);
        match pg_err {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "42P01");
                assert!(info.message.contains("users"));
            }
            _ => panic!("expected UserError"),
        }
    }

    #[test]
    fn test_plan_error_column_maps_to_42703() {
        let err = ArnebError::Plan(PlanError::column_not_found("age"));
        let pg_err = arneb_error_to_pg_error(&err);
        match pg_err {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "42703");
                assert!(info.message.contains("age"));
            }
            _ => panic!("expected UserError"),
        }
    }

    #[test]
    fn test_execution_error_maps_to_xx000() {
        let err = ArnebError::Execution(ExecutionError::InvalidOperation("bad op".into()));
        let pg_err = arneb_error_to_pg_error(&err);
        match pg_err {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "XX000");
            }
            _ => panic!("expected UserError"),
        }
    }

    #[test]
    fn test_resource_exhausted_maps_to_53200() {
        let err = ArnebError::Execution(ExecutionError::ResourceExhausted(
            "query memory limit exceeded".into(),
        ));
        match arneb_error_to_pg_error(&err) {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "53200");
                assert!(info.message.contains("memory limit"), "{}", info.message);
            }
            other => panic!("expected UserError, got {other:?}"),
        }
    }

    /// #145: classification is by variant, not by the message text.
    #[test]
    fn test_tag_like_table_name_maps_to_42p01() {
        let err = ArnebError::Plan(PlanError::TableNotFound("[resource exhausted] x".into()));
        match arneb_error_to_pg_error(&err) {
            PgWireError::UserError(info) => assert_eq!(info.code, "42P01"),
            other => panic!("expected UserError, got {other:?}"),
        }
    }

    #[test]
    fn test_catalog_error_maps_to_3d000() {
        let err = ArnebError::Catalog(CatalogError::CatalogNotFound("mycat".into()));
        let pg_err = arneb_error_to_pg_error(&err);
        match pg_err {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "3D000");
                assert!(info.message.contains("mycat"));
            }
            _ => panic!("expected UserError"),
        }
    }

    /// An unreachable source is SQLSTATE 58030 (io_error), from the
    /// planner or straight from the catalog: not XX000 (an engine bug) nor
    /// 3D000 (no such catalog).
    #[test]
    fn an_unreachable_source_maps_to_58030() {
        for err in [
            ArnebError::Plan(PlanError::SourceUnavailable("metastore down".into())),
            ArnebError::Catalog(CatalogError::Unavailable("metastore down".into())),
        ] {
            match arneb_error_to_pg_error(&err) {
                PgWireError::UserError(info) => {
                    assert_eq!(info.code, "58030", "{err}");
                    assert!(info.message.contains("metastore down"));
                }
                _ => panic!("expected UserError"),
            }
        }
    }

    /// A read-only table refuses a write with 25006, not as a missing table
    /// or an unreachable source.
    #[test]
    fn a_read_only_table_maps_to_25006() {
        let err = ArnebError::Connector(arneb_common::error::ConnectorError::ReadOnly(
            "table t is a read-only file table (t.csv)".into(),
        ));
        match arneb_error_to_pg_error(&err) {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "25006");
                assert_eq!(info.message, "table t is a read-only file table (t.csv)");
            }
            _ => panic!("expected UserError"),
        }
    }
}
