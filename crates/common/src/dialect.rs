//! The SQL dialect a statement is written in.

use serde::{Deserialize, Serialize};

/// The client dialect a statement is planned for, where Arneb follows
/// PostgreSQL and Trino differently. Only literal coercion depends on it
/// today: a quoted literal compared with a `BOOLEAN` operand
/// (`bool_col = 'f'`) is read as a boolean in PostgreSQL and is a type
/// mismatch in Trino. A view keeps the dialect it was created in.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SqlDialect {
    /// pgwire, the embedded engine and `arneb sql`.
    #[default]
    PostgreSql,
    /// The Trino client protocol (and the agent API, which runs on it).
    Trino,
}
