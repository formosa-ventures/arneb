//! [`Engine`]: the state every entry point shares, built once by
//! [`EngineBuilder`].

use std::sync::Arc;
use std::time::Duration;

use arneb_catalog::{CatalogManager, RulesHandle};
use arneb_common::error::ArnebError;
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{
    GreedyMemoryPool, MemoryPool, QueryMemoryPool, TrackConsumersPool, UnboundedMemoryPool,
};
use arneb_scheduler::{AdmissionController, QueryTracker};

use crate::DistributedExecutor;

/// The state a query needs no matter which protocol it arrived on:
/// catalogs, connectors, the node memory pool and its per-query limit,
/// admission control, the default statement timeout, the query tracker,
/// access rules, and the distributed executor on a coordinator.
///
/// Cloning is cheap: every field is shared. pgwire, the Trino listener and
/// the agent API take the same `Engine`, so they plan and execute against
/// the same state.
#[derive(Clone)]
pub struct Engine {
    catalog_manager: Arc<CatalogManager>,
    connector_registry: Arc<ConnectorRegistry>,
    memory_pool: Arc<dyn MemoryPool>,
    query_memory_limit: Option<usize>,
    admission: Option<AdmissionController>,
    statement_timeout: Option<Duration>,
    query_tracker: Arc<QueryTracker>,
    access_rules: RulesHandle,
    distributed_executor: Option<Arc<dyn DistributedExecutor>>,
}

impl Engine {
    /// Starts an [`EngineBuilder`] over `catalog_manager` and
    /// `connector_registry`.
    pub fn builder(
        catalog_manager: Arc<CatalogManager>,
        connector_registry: Arc<ConnectorRegistry>,
    ) -> EngineBuilder {
        EngineBuilder::new(catalog_manager, connector_registry)
    }

    /// A builder that starts from this engine's state, to change some of it.
    pub fn to_builder(&self) -> EngineBuilder {
        EngineBuilder {
            engine: self.clone(),
        }
    }

    /// The catalogs queries resolve names against.
    pub fn catalog_manager(&self) -> &Arc<CatalogManager> {
        &self.catalog_manager
    }

    /// The connectors that read each catalog's tables.
    pub fn connector_registry(&self) -> &Arc<ConnectorRegistry> {
        &self.connector_registry
    }

    /// The node memory pool spillable operators reserve from.
    pub fn memory_pool(&self) -> &Arc<dyn MemoryPool> {
        &self.memory_pool
    }

    /// Create the pool for one statement or metadata request under the node budget.
    pub fn statement_memory_pool(&self) -> Arc<dyn MemoryPool> {
        crate::pipeline::statement_memory_pool(self.memory_pool(), self.query_memory_limit())
    }

    /// Keep a statement-local peak even when only the node has a memory limit.
    pub fn tracked_statement_memory_pool(&self) -> Arc<QueryMemoryPool> {
        crate::pipeline::query_memory_pool(
            self.memory_pool(),
            self.query_memory_limit().unwrap_or(usize::MAX),
        )
    }

    /// The per-query memory limit on this node, if any.
    pub fn query_memory_limit(&self) -> Option<usize> {
        self.query_memory_limit
    }

    /// Admission control, if statements queue for a slot.
    pub fn admission(&self) -> Option<&AdmissionController> {
        self.admission.as_ref()
    }

    /// The statement timeout for sessions that set none.
    pub fn statement_timeout(&self) -> Option<Duration> {
        self.statement_timeout
    }

    /// Records each statement (Web UI, `system.runtime.queries`, `/metrics`).
    pub fn query_tracker(&self) -> &Arc<QueryTracker> {
        &self.query_tracker
    }

    /// The access rules every statement is checked against.
    pub fn access_rules(&self) -> &RulesHandle {
        &self.access_rules
    }

    /// The distributed executor on a coordinator; `None` runs every query
    /// on this node.
    pub fn distributed_executor(&self) -> Option<&Arc<dyn DistributedExecutor>> {
        self.distributed_executor.as_ref()
    }
}

/// Who runs a statement, and where its unqualified names resolve.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Session {
    /// The user statements run as: access rules are checked for this user,
    /// and `current_user` returns it.
    pub user: String,
    /// The catalog unqualified names resolve in; `None` is the engine's
    /// default catalog.
    pub catalog: Option<String>,
    /// The schema unqualified names resolve in; `None` is the default
    /// catalog's default schema, or `default` in any other catalog.
    pub schema: Option<String>,
    /// Refuse every write (`CREATE`, `DROP`, `INSERT`, `DELETE`, `COPY ...
    /// TO`) for this session, whatever the access rules allow. Off by
    /// default; an engine that is read-only stays read-only either way.
    pub read_only: bool,
    /// How many steps a recursive query may take; `None` is the default.
    pub max_recursion_depth: Option<usize>,
}

impl Session {
    /// A session for `user` over the engine's default catalog and schema.
    pub fn new(user: impl Into<String>) -> Self {
        Self {
            user: user.into(),
            catalog: None,
            schema: None,
            read_only: false,
            max_recursion_depth: None,
        }
    }

    /// Refuses writes for this session when `on` (see
    /// [`Session::read_only`]).
    pub fn with_read_only(mut self, on: bool) -> Self {
        self.read_only = on;
        self
    }

    /// Limits recursive queries to `depth` steps (`None`: the default).
    pub fn with_max_recursion_depth(mut self, depth: Option<usize>) -> Self {
        self.max_recursion_depth = depth;
        self
    }

    /// Resolves unqualified names in `catalog` (`None`: the default).
    pub fn with_catalog(mut self, catalog: Option<String>) -> Self {
        self.catalog = catalog;
        self
    }

    /// Resolves unqualified names in `schema` (`None`: the default).
    pub fn with_schema(mut self, schema: Option<String>) -> Self {
        self.schema = schema;
        self
    }
}

impl Engine {
    /// The catalog and schema `session`'s unqualified names resolve in.
    pub fn session_defaults(&self, session: &Session) -> (String, String) {
        let root = &self.catalog_manager;
        let catalog = session
            .catalog
            .clone()
            .unwrap_or_else(|| root.default_catalog().to_string());
        let schema = session.schema.clone().unwrap_or_else(|| {
            if catalog == root.default_catalog() {
                root.default_schema().to_string()
            } else {
                "default".to_string()
            }
        });
        (catalog, schema)
    }

    /// The catalogs a statement of `session` plans against: the engine's
    /// catalogs with `session`'s defaults and user, checked against the
    /// access rules current now (one snapshot per statement). Fails when
    /// the rules do not let the user run statements. A read-only session
    /// gets a read-only view.
    pub fn session_catalogs(&self, session: &Session) -> Result<Arc<CatalogManager>, ArnebError> {
        let root = &self.catalog_manager;
        let (catalog, schema) = self.session_defaults(session);
        let scoped = if catalog == root.default_catalog() && schema == root.default_schema() {
            root.with_session_user(session.user.as_str())
        } else {
            root.with_session_defaults(catalog, schema)
                .with_session_user(session.user.as_str())
        };
        let scoped = if session.read_only {
            scoped.with_read_only(true)
        } else {
            scoped
        }
        .with_max_recursion_depth(session.max_recursion_depth);

        let Some(rules) = self.access_rules.current() else {
            return Ok(Arc::new(scoped));
        };
        let view = scoped.with_access(session.user.clone(), rules);
        view.check_execute()?;
        Ok(Arc::new(view))
    }
}

/// Builds an [`Engine`]. Everything but the catalogs and connectors has a
/// default: an unbounded memory pool, no per-query limit, no admission
/// control, no statement timeout, a fresh query tracker, no access rules
/// and no distributed executor.
pub struct EngineBuilder {
    engine: Engine,
}

impl EngineBuilder {
    /// Starts a builder over `catalog_manager` and `connector_registry`.
    pub fn new(
        catalog_manager: Arc<CatalogManager>,
        connector_registry: Arc<ConnectorRegistry>,
    ) -> Self {
        Self {
            engine: Engine {
                catalog_manager,
                connector_registry,
                memory_pool: Arc::new(UnboundedMemoryPool::new()),
                query_memory_limit: None,
                admission: None,
                statement_timeout: None,
                query_tracker: Arc::new(QueryTracker::new()),
                access_rules: RulesHandle::default(),
                distributed_executor: None,
            },
        }
    }

    /// Uses `pool` as the node memory pool.
    pub fn memory_pool(mut self, pool: Arc<dyn MemoryPool>) -> Self {
        self.engine.memory_pool = pool;
        self
    }

    /// Limits each query to `limit` bytes of the node pool.
    pub fn query_memory_limit(mut self, limit: Option<usize>) -> Self {
        self.engine.query_memory_limit = limit;
        self
    }

    /// Queues statements through `admission`.
    pub fn admission(mut self, admission: Option<AdmissionController>) -> Self {
        self.engine.admission = admission;
        self
    }

    /// Times out statements of sessions that set no timeout of their own.
    pub fn statement_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.engine.statement_timeout = timeout;
        self
    }

    /// Records statements in `tracker` instead of a fresh one.
    pub fn query_tracker(mut self, tracker: Arc<QueryTracker>) -> Self {
        self.engine.query_tracker = tracker;
        self
    }

    /// Checks every statement against `rules`.
    pub fn access_rules(mut self, rules: RulesHandle) -> Self {
        self.engine.access_rules = rules;
        self
    }

    /// Runs queries across workers through `executor`.
    pub fn distributed_executor(mut self, executor: Option<Arc<dyn DistributedExecutor>>) -> Self {
        self.engine.distributed_executor = executor;
        self
    }

    /// Finishes the engine.
    pub fn build(self) -> Engine {
        self.engine
    }
}

/// The node memory pool for a spill budget: a `GreedyMemoryPool` of
/// `budget` bytes whose out-of-memory errors name the top five consumers,
/// or an unbounded pool when there is no budget.
pub fn node_memory_pool(budget: Option<usize>) -> Arc<dyn MemoryPool> {
    match budget {
        Some(bytes) => Arc::new(TrackConsumersPool::new(
            Arc::new(GreedyMemoryPool::new(bytes)),
            5,
        )),
        None => Arc::new(UnboundedMemoryPool::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn builder() -> EngineBuilder {
        Engine::builder(
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
        )
    }

    #[test]
    fn defaults_run_everything_locally_without_limits() {
        let engine = builder().build();
        assert!(engine.query_memory_limit().is_none());
        assert!(engine.admission().is_none());
        assert!(engine.statement_timeout().is_none());
        assert!(engine.distributed_executor().is_none());
    }

    #[test]
    fn a_session_without_defaults_resolves_in_the_engine_defaults() {
        let engine = builder().build();
        let catalogs = engine.session_catalogs(&Session::new("ann")).unwrap();
        assert_eq!(catalogs.default_catalog(), "memory");
        assert_eq!(catalogs.default_schema(), "default");
        assert_eq!(catalogs.session_user(), Some("ann"));
    }

    #[test]
    fn a_session_catalog_defaults_its_schema_to_default() {
        let engine = Engine::builder(
            Arc::new(CatalogManager::new("memory", "main")),
            Arc::new(ConnectorRegistry::new()),
        )
        .build();
        let session = Session::new("ann").with_catalog(Some("hive".into()));
        assert_eq!(
            engine.session_defaults(&session),
            ("hive".to_string(), "default".to_string())
        );
        let same = Session::new("ann").with_catalog(Some("memory".into()));
        assert_eq!(
            engine.session_defaults(&same),
            ("memory".to_string(), "main".to_string())
        );
        let catalogs = engine
            .session_catalogs(&session.with_schema(Some("sales".into())))
            .unwrap();
        assert_eq!(catalogs.default_catalog(), "hive");
        assert_eq!(catalogs.default_schema(), "sales");
    }

    #[test]
    fn clones_share_their_state() {
        let tracker = Arc::new(QueryTracker::new());
        let engine = builder()
            .query_tracker(tracker.clone())
            .query_memory_limit(Some(1024))
            .statement_timeout(Some(Duration::from_secs(5)))
            .build();
        let clone = engine.clone();
        assert!(Arc::ptr_eq(clone.query_tracker(), &tracker));
        assert!(Arc::ptr_eq(
            clone.catalog_manager(),
            engine.catalog_manager()
        ));
        assert_eq!(clone.query_memory_limit(), Some(1024));
        assert_eq!(clone.statement_timeout(), Some(Duration::from_secs(5)));
    }
}
