//! Errors of a statement whose name is a view's, for every
//! [`crate::DDLProvider`] that keeps views.

use arneb_common::error::ConnectorError;
use arneb_common::types::TableReference;

/// `CREATE TABLE` or `CREATE VIEW` of a name a view has.
pub fn view_exists(name: &TableReference) -> ConnectorError {
    ConnectorError::TableAlreadyExists(format!("view '{}' already exists", name.table))
}

/// `DROP VIEW` of a name nothing has.
pub fn view_not_found(name: &TableReference) -> ConnectorError {
    ConnectorError::TableNotFound(format!("view '{}' not found", name.table))
}

/// A write to a table, or `DROP TABLE`, that names a view.
pub fn is_a_view(name: &TableReference) -> ConnectorError {
    ConnectorError::WrongObjectType(format!(
        "'{}' is a view, not a table (DROP VIEW drops it)",
        name.table
    ))
}

/// `DROP VIEW` of a table.
pub fn is_a_table(name: &TableReference) -> ConnectorError {
    ConnectorError::WrongObjectType(format!(
        "'{}' is a table, not a view (DROP TABLE drops it)",
        name.table
    ))
}
