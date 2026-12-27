//! Views: named queries the planner expands where they are read.

use std::sync::Arc;

use arneb_common::types::ColumnInfo;
use arneb_common::SqlDialect;
use serde::{Deserialize, Serialize};

use crate::TableProvider;

/// A view as `CREATE VIEW` stored it: its query, and what the query needs to
/// mean the same thing in another session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ViewDefinition {
    /// The query, as SQL.
    pub sql: String,
    /// The catalog unqualified names in `sql` are looked up in: the
    /// session's when the view was created.
    pub catalog: String,
    /// The schema unqualified names in `sql` are looked up in.
    pub schema: String,
    /// The dialect `sql` is written in.
    pub dialect: SqlDialect,
    /// The view's columns. They are fixed at creation: when the query later
    /// gives others, the view is stale and reading it fails.
    pub columns: Vec<ColumnInfo>,
    /// What the query itself calls those columns, when `CREATE VIEW v (a, b)`
    /// gave them names of its own; empty otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub query_columns: Vec<String>,
}

/// So a schema can answer a lookup of the view's name.
impl TableProvider for ViewDefinition {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn view(&self) -> Option<Arc<ViewDefinition>> {
        Some(Arc::new(self.clone()))
    }

    /// Found by its exact name only.
    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}
