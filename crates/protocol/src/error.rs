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
    // One mapping for every client (`ArnebError::sqlstate`): the Python
    // package raises its DB-API exceptions from the same codes.
    let sqlstate = err.sqlstate().to_string();
    let message = match (err, source) {
        (ArnebError::Plan(e), Some(src)) => render_plan_error(e, src),
        _ => err.to_string(),
    };

    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        sqlstate,
        message,
    )))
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

    /// A write that lost to other writers is a serialization failure, which
    /// clients and drivers run again.
    #[test]
    fn a_write_conflict_maps_to_40001() {
        let err = ArnebError::Connector(arneb_common::error::ConnectorError::WriteConflict(
            "the table's schema has changed".into(),
        ));
        match arneb_error_to_pg_error(&err) {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, "40001");
                assert!(info.message.contains("nothing was written"));
            }
            _ => panic!("expected UserError"),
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
