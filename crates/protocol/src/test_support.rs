//! Fixtures shared by protocol unit tests.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::memory_pool::GreedyMemoryPool;
use arneb_connectors::ConnectorRegistry;
use arneb_engine::Engine;

/// Empty engine with a 100-byte node pool and an optional statement limit.
pub(crate) fn statement_engine(limit: Option<usize>) -> Engine {
    Engine::builder(
        Arc::new(CatalogManager::new("memory", "default")),
        Arc::new(ConnectorRegistry::new()),
    )
    .memory_pool(Arc::new(GreedyMemoryPool::new(100)))
    .query_memory_limit(limit)
    .build()
}
