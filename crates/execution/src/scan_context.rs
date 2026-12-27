//! Scan context for pushdown hints to connectors.

use std::sync::Arc;

use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::Domain;
use arneb_planner::PlanExpr;

use crate::scan_admission::ScanAdmission;

/// Resolved dynamic-filter domain bound to one source column.
#[derive(Debug, Clone)]
pub struct DynamicFilterDomain {
    /// Source column index the domain applies to.
    pub column_index: usize,
    /// Source column name for diagnostics.
    pub column_name: String,
    /// Resolved dynamic-filter domain.
    pub domain: Domain,
}

/// Pushdown hints passed to [`DataSource::scan()`](crate::DataSource::scan).
///
/// All pushdown fields are optional. A connector that doesn't support a
/// particular pushdown simply ignores that field and performs a full scan.
#[derive(Debug, Clone)]
pub struct ScanContext {
    /// Filter predicates to push down into the scan.
    /// The connector should apply as many as it can; any remaining filters
    /// will still be evaluated by a `FilterExec` above the scan.
    pub filters: Vec<PlanExpr>,

    /// Predicates that every row must pass, in source-schema indices, for
    /// deciding which files need no reading. Set only for a source with
    /// [`DataSource::uses_skip_filters`](crate::DataSource::uses_skip_filters);
    /// they are not meant to be evaluated on rows.
    pub skip_filters: Arc<[PlanExpr]>,

    /// Resolved cross-fragment dynamic-filter domains that cannot be
    /// represented compactly as `PlanExpr` filters.
    pub dynamic_filter_domains: Vec<DynamicFilterDomain>,

    /// Index in [`filters`](Self::filters) at which runtime dynamic-filter
    /// conjuncts begin (`None` = every filter is static). Lets a connector
    /// treat runtime filters differently, e.g. bound how much remote SQL a
    /// large build-side key set may produce. Connectors that only read
    /// `filters` can ignore it.
    pub dynamic_filters_start: Option<usize>,

    /// Column indices to project — only these columns need to be returned.
    /// `None` means all columns.
    pub projection: Option<Vec<usize>>,

    /// Maximum number of rows to return.
    pub limit: Option<usize>,

    /// Batch size hint for record batch readers.
    /// `None` means use the reader's default (typically 8192).
    pub batch_size: Option<usize>,

    /// Pool the scan accounts its read buffers against. Defaults to an
    /// [`UnboundedMemoryPool`]; the physical planner sets the query's pool.
    pub memory_pool: Arc<dyn MemoryPool>,

    /// Admission gate shared by every partition of one scan operator: a
    /// stream whose read buffer does not fit in `memory_pool` waits for a
    /// sibling instead of going past the cap (see [`ScanAdmission`]).
    /// Clones of a context share it.
    pub scan_admission: Arc<ScanAdmission>,
}

impl Default for ScanContext {
    fn default() -> Self {
        Self {
            filters: Vec::new(),
            skip_filters: Arc::new([]),
            dynamic_filter_domains: Vec::new(),
            dynamic_filters_start: None,
            projection: None,
            limit: None,
            batch_size: None,
            memory_pool: Arc::new(UnboundedMemoryPool::new()),
            scan_admission: Arc::new(ScanAdmission::new()),
        }
    }
}

impl ScanContext {
    /// Creates an empty scan context (no pushdown).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the projection columns.
    pub fn with_projection(mut self, projection: Vec<usize>) -> Self {
        self.projection = Some(projection);
        self
    }

    /// Sets the filter predicates.
    pub fn with_filters(mut self, filters: Vec<PlanExpr>) -> Self {
        self.filters = filters;
        self
    }

    /// Sets the predicates for skipping files.
    pub fn with_skip_filters(mut self, filters: impl Into<Arc<[PlanExpr]>>) -> Self {
        self.skip_filters = filters.into();
        self
    }

    /// Sets resolved dynamic-filter domains.
    pub fn with_dynamic_filter_domains(mut self, domains: Vec<DynamicFilterDomain>) -> Self {
        self.dynamic_filter_domains = domains;
        self
    }

    /// Sets the row limit.
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Sets the batch size hint.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = Some(batch_size);
        self
    }

    /// Sets the memory pool for scan buffer accounting.
    pub fn with_memory_pool(mut self, pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = pool;
        self
    }
}

/// Declares which pushdown operations a connector supports.
#[derive(Debug, Clone, Default)]
pub struct ConnectorCapabilities {
    /// Whether the connector can filter rows based on predicates.
    pub supports_filter_pushdown: bool,
    /// Whether the connector can project (select) specific columns.
    pub supports_projection_pushdown: bool,
    /// Whether the connector can limit the number of rows returned.
    pub supports_limit_pushdown: bool,
}
