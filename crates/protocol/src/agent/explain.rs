//! Explain for agents: plan a query without running it and report the
//! estimated scan size wherever the connectors know it. Not admitted and not
//! tracked; `EXPLAIN ANALYZE` is a statement, not an explain.

use serde::{Deserialize, Serialize};

use arneb_common::diagnostic::SourceFile;

use super::error::{AgentError, AgentErrorCode};
use super::service::AgentQueryService;
use super::truncate_on_char_boundary;
use crate::trino::{parse_control, ClientSession, TrinoError};

/// Body of an explain request.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ExplainRequest {
    /// The query to plan.
    pub sql: String,
    /// Default catalog for unqualified names.
    pub catalog: Option<String>,
    /// Default schema for unqualified names.
    pub schema: Option<String>,
}

/// What one table scan in the plan is expected to read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ScanEstimate {
    /// Fully qualified `catalog.schema.table`.
    pub table: String,
    /// Approximate row count; null when the connector does not know.
    pub row_count: Option<u64>,
    /// Size in bytes; null when the connector does not know.
    pub size_bytes: Option<u64>,
}

/// A planned query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Explanation {
    /// The optimized logical plan, as `EXPLAIN` prints it, cut at the
    /// caller's `plan_bytes` (default `default_page_bytes`) on a character
    /// boundary.
    pub plan: String,
    /// Whether `plan` was cut.
    pub plan_truncated: bool,
    /// One entry per table scan: those of the plan, then those of the scalar
    /// subqueries in its expressions.
    pub scans: Vec<ScanEstimate>,
    /// Sum of the scans' `size_bytes`; null (unknown) unless every scan
    /// knows its size.
    pub estimated_scan_bytes: Option<u64>,
}

impl AgentQueryService {
    /// Plans `req.sql` for `user` without executing it. The plan text is cut
    /// at `plan_bytes` (default `default_page_bytes`; a value outside
    /// `1..=max_page_bytes` is `invalid_argument`).
    pub async fn explain(
        &self,
        user: &str,
        req: &ExplainRequest,
        plan_bytes: Option<usize>,
    ) -> Result<Explanation, AgentError> {
        let plan_bytes = self.page_budget("plan_bytes", plan_bytes)?;
        let sql = req.sql.trim().trim_end_matches(';').trim();
        if sql.is_empty() {
            return Err(AgentError::new(
                AgentErrorCode::InvalidArgument,
                "sql is empty",
            ));
        }
        let not_a_query = || {
            AgentError::new(
                AgentErrorCode::InvalidArgument,
                "statement has no query plan",
            )
            .with_hint("explain applies to queries")
        };
        if parse_control(sql).is_some() {
            return Err(not_a_query());
        }
        match arneb_sql_parser::parse(sql) {
            Ok(arneb_sql_parser::ast::Statement::Query { .. }) => {}
            Ok(arneb_sql_parser::ast::Statement::Explain { .. }) => {
                return Err(AgentError::new(
                    AgentErrorCode::InvalidArgument,
                    "statement is already an EXPLAIN",
                )
                .with_hint("send the query without EXPLAIN"))
            }
            Ok(_) => return Err(not_a_query()),
            Err(e) => {
                let source = SourceFile::new("<query>", sql);
                return Err(AgentError::from_trino(&TrinoError::from_arneb(
                    &e.into(),
                    Some(&source),
                )));
            }
        }
        let session = ClientSession::for_agent(user, req.catalog.clone(), req.schema.clone());
        let (plan, scans) = self
            .engine
            .plan_for_explain(&session, sql)
            .await
            .map_err(|e| AgentError::from_trino(&e))?;
        let mut plan = plan;
        let plan_truncated = truncate_on_char_boundary(&mut plan, plan_bytes);
        let estimated_scan_bytes = scans
            .iter()
            .map(|s| s.size_bytes)
            .try_fold(0u64, |sum, size| size.map(|n| sum.saturating_add(n)));
        Ok(Explanation {
            plan,
            plan_truncated,
            scans,
            estimated_scan_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;

    use arneb_catalog::{
        CatalogManager, CatalogProvider, SchemaProvider, TableProvider, TableStatistics,
    };
    use arneb_common::types::{ColumnInfo, DataType};
    use arneb_connectors::memory::{
        MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
    };
    use arneb_connectors::ConnectorRegistry;
    use arneb_scheduler::QueryTracker;

    use super::*;
    use crate::agent::{AgentLimits, StatementState, StatementStatus, SubmitRequest};

    fn columns() -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: false,
        }]
    }

    #[derive(Debug)]
    struct SizedTable(u64);

    impl TableProvider for SizedTable {
        fn schema(&self) -> Vec<ColumnInfo> {
            columns()
        }
        fn canonical_name(&self) -> Option<(String, String)> {
            None
        }
        fn statistics(&self) -> Option<TableStatistics> {
            Some(TableStatistics {
                row_count: Some(self.0 / 10),
                size_bytes: Some(self.0),
                columns: Default::default(),
            })
        }
    }

    #[derive(Debug)]
    struct SizedSchema;

    #[async_trait]
    impl SchemaProvider for SizedSchema {
        async fn table_names(&self) -> Vec<String> {
            vec!["a".into(), "b".into()]
        }
        async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
            match name {
                "a" => Some(Arc::new(SizedTable(1000))),
                "b" => Some(Arc::new(SizedTable(240))),
                _ => None,
            }
        }
        fn canonical_name(&self) -> Option<String> {
            None
        }
    }

    #[derive(Debug)]
    struct SizedCatalog;

    #[async_trait]
    impl CatalogProvider for SizedCatalog {
        async fn schema_names(&self) -> Vec<String> {
            vec!["s".into()]
        }
        async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
            (name == "s").then(|| Arc::new(SizedSchema) as Arc<dyn SchemaProvider>)
        }
    }

    fn service() -> (AgentQueryService, Arc<QueryTracker>) {
        service_with(AgentLimits::default())
    }

    fn service_with(limits: AgentLimits) -> (AgentQueryService, Arc<QueryTracker>) {
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("mem", Arc::new(MemoryTable::new(columns(), vec![])));
        let memory = Arc::new(MemoryCatalog::new());
        memory.register_schema("default", schema);
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", memory.clone());
        cm.register_catalog("sized", Arc::new(SizedCatalog));
        let registry = ConnectorRegistry::new();
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(memory, "default")),
        );
        let tracker = Arc::new(QueryTracker::new());
        let svc = AgentQueryService::new(
            Arc::new(cm),
            Arc::new(registry),
            Arc::clone(&tracker),
            limits,
        );
        (svc, tracker)
    }

    fn req(sql: &str) -> ExplainRequest {
        ExplainRequest {
            sql: sql.into(),
            catalog: None,
            schema: None,
        }
    }

    #[tokio::test]
    async fn explain_text_matches_explain_statement() {
        let (svc, _) = service();
        let sql = "SELECT id FROM sized.s.a WHERE id > 3";
        let explained = svc.explain("alice", &req(sql), None).await.unwrap();
        let status = svc
            .submit(
                "alice",
                SubmitRequest {
                    sql: format!("EXPLAIN {sql}"),
                    catalog: None,
                    schema: None,
                    max_rows: None,
                    ..Default::default()
                },
                Duration::from_secs(30),
                None,
            )
            .await
            .unwrap();
        let page = svc.results("alice", &status.id, 0, None).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0][0].as_str().unwrap(), explained.plan);
        assert!(!explained.plan_truncated);
    }

    /// #217 review: the caller's budget cuts the plan, so the MCP tool keeps
    /// to its page budget; out-of-range budgets are refused.
    #[tokio::test]
    async fn explain_plan_is_cut_at_the_callers_budget() {
        let (svc, _) = service_with(AgentLimits::default());
        let sql = format!("SELECT '{}' AS t, id FROM sized.s.a", "x".repeat(200));
        let full = svc.explain("alice", &req(&sql), None).await.unwrap();
        assert!(!full.plan_truncated && full.plan.len() > 100, "{full:?}");
        let cut = svc.explain("alice", &req(&sql), Some(100)).await.unwrap();
        assert!(cut.plan_truncated);
        assert_eq!(cut.plan, full.plan[..100]);
        for bad in [0, AgentLimits::default().max_page_bytes + 1] {
            let err = svc
                .explain("alice", &req(&sql), Some(bad))
                .await
                .unwrap_err();
            assert_eq!(err.code, AgentErrorCode::InvalidArgument);
            assert!(err.hint.unwrap_or_default().contains("plan_bytes"));
        }
    }

    #[tokio::test]
    async fn explain_plan_is_cut_at_the_page_budget() {
        // A multi-byte literal puts character boundaries off the budget.
        let sql = format!("SELECT '{}' AS t, id FROM sized.s.a", "測".repeat(40));
        for budget in 60..=72 {
            let (svc, _) = service_with(AgentLimits {
                default_page_bytes: budget,
                ..AgentLimits::default()
            });
            let e = svc.explain("alice", &req(&sql), None).await.unwrap();
            assert!(e.plan_truncated, "{budget}: {e:?}");
            assert!(e.plan.len() <= budget, "{budget}: {} bytes", e.plan.len());
            assert!(
                e.plan.len() > budget - 3,
                "{budget}: {} bytes",
                e.plan.len()
            );
            assert!(std::str::from_utf8(e.plan.as_bytes()).is_ok());
            assert_eq!(e.scans.len(), 1, "scan estimates are kept");
        }
    }

    async fn submit(
        svc: &AgentQueryService,
        sql: &str,
        max_scan_bytes: Option<u64>,
    ) -> StatementStatus {
        let req = SubmitRequest {
            sql: sql.into(),
            max_scan_bytes,
            ..Default::default()
        };
        svc.submit("alice", req, Duration::from_secs(30), None)
            .await
            .unwrap()
    }

    /// A statement whose scans add up to more than its budget is refused
    /// before it runs, whether the budget is the server's or the
    /// request's; one under it (or of unknown size) runs.
    #[tokio::test]
    async fn scan_budget_refuses_an_estimated_overrun_before_it_runs() {
        let join = "SELECT a.id FROM sized.s.a a JOIN sized.s.b b ON a.id = b.id";
        let (svc, tracker) = service_with(AgentLimits {
            max_scan_bytes: Some(1200),
            ..AgentLimits::default()
        });
        let s = submit(&svc, join, None).await;
        assert_eq!(s.state, StatementState::Failed);
        let error = s.error.expect("an error body");
        assert_eq!(error.code, AgentErrorCode::ExceededScanBudget, "{error:?}");
        assert!(
            error.message.contains("1240") && error.message.contains("1200"),
            "{error:?}"
        );
        assert!(error.message.contains("sized.s.a"), "{error:?}");
        assert!(error.hint.unwrap_or_default().contains("explain"));
        // Recorded as failed, never admitted to run.
        let info = tracker
            .list_queries(None)
            .into_iter()
            .find(|q| q.query_id.to_string() == s.id)
            .unwrap();
        assert_eq!(info.state, arneb_scheduler::QueryState::Failed);
        assert!(info.started.is_none() || info.error.is_some());
        // Under the budget, it is not refused for its size (it then fails
        // for want of a connector, which this fixture lacks).
        let s = submit(&svc, "SELECT id FROM sized.s.a", None).await;
        assert_ne!(
            s.error.map(|e| e.code),
            Some(AgentErrorCode::ExceededScanBudget)
        );
        // A request's own, lower budget applies.
        let s = submit(&svc, "SELECT id FROM sized.s.a", Some(999)).await;
        assert_eq!(s.error.unwrap().code, AgentErrorCode::ExceededScanBudget);
        // Unknown sizes count as 0.
        let s = submit(&svc, "SELECT id FROM mem", Some(1)).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
    }

    /// A table that only a scalar subquery reads counts too, in each place an
    /// expression can stand and at every depth.
    #[tokio::test]
    async fn scan_budget_counts_what_scalar_subqueries_read() {
        let (svc, tracker) = service_with(AgentLimits {
            max_scan_bytes: Some(1200),
            ..AgentLimits::default()
        });
        const A: &str = "(SELECT max(id) FROM sized.s.a)";
        let mut wrong = Vec::new();
        for sql in [
            format!("SELECT id FROM sized.s.b WHERE id < {A}"),
            format!("SELECT id + {A} FROM sized.s.b"),
            format!("SELECT sum(id * {A}) FROM sized.s.b"),
            format!("SELECT count(*) FROM sized.s.b HAVING count(*) > {A}"),
            format!("SELECT id FROM sized.s.b ORDER BY abs(id - {A})"),
            format!("SELECT id > {A}, count(*) FROM sized.s.b GROUP BY id > {A}"),
            format!("SELECT rank() OVER (ORDER BY id > {A}) FROM sized.s.b"),
            format!("SELECT x.id FROM mem x LEFT JOIN sized.s.b y ON x.id = y.id AND y.id < {A}"),
            format!("SELECT id FROM mem WHERE id IN (SELECT id FROM sized.s.b WHERE id < {A})"),
            format!("SELECT id FROM mem EXCEPT SELECT id FROM sized.s.b WHERE id < {A}"),
            format!("SELECT id FROM mem WHERE id < (SELECT max(id) FROM sized.s.b WHERE id < {A})"),
            format!("COPY (SELECT id + {A} FROM sized.s.b) TO '/tmp/arneb-agent-copy.csv'"),
            format!("EXPLAIN ANALYZE SELECT id + {A} FROM sized.s.b"),
            format!("INSERT INTO mem SELECT id + {A} FROM sized.s.b"),
            format!("CREATE TABLE memory.default.t AS SELECT id + {A} AS id FROM sized.s.b"),
            format!("DELETE FROM mem WHERE id < {A} OR id > (SELECT max(id) FROM sized.s.b)"),
            format!("DELETE FROM mem WHERE id < (SELECT max(id) FROM sized.s.b WHERE id < {A})"),
        ] {
            let s = submit(&svc, &sql, None).await;
            let refused = s.error.as_ref().is_some_and(|e| {
                e.code == AgentErrorCode::ExceededScanBudget && e.message.contains("1240")
            });
            let started = tracker
                .list_queries(None)
                .into_iter()
                .any(|q| q.query_id.to_string() == s.id && q.started.is_some());
            if !refused || started {
                wrong.push(format!("{sql}\n   {:?} {:?}", s.state, s.error));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// The copies the planner makes of a subquery count once, and a table read
    /// twice counts twice.
    #[tokio::test]
    async fn explain_lists_the_scans_of_scalar_subqueries_once() {
        let (svc, _) = service();
        const A: &str = "(SELECT max(id) FROM sized.s.a)";
        for (sql, expected) in [
            (format!("SELECT {A}"), vec![1000]),
            (
                format!(
                    "SELECT id > {A}, count(*) FROM sized.s.b GROUP BY id > {A} ORDER BY id > {A}"
                ),
                vec![240, 1000],
            ),
            (
                "SELECT id FROM sized.s.a WHERE id < (SELECT sum(id) FROM sized.s.a)".to_string(),
                vec![1000, 1000],
            ),
            // One scan: the maximum is computed beside the rows it filters.
            (
                format!("SELECT id FROM sized.s.a WHERE id = {A}"),
                vec![1000],
            ),
            (
                format!("SELECT id + {A}, id - (SELECT min(id) FROM sized.s.a) FROM sized.s.b"),
                vec![240, 1000, 1000],
            ),
        ] {
            let explained = svc.explain("alice", &req(&sql), None).await.unwrap();
            let mut sizes: Vec<u64> = explained
                .scans
                .iter()
                .filter_map(|s| s.size_bytes)
                .collect();
            sizes.sort_unstable();
            assert_eq!(sizes, expected, "{sql}: {:?}", explained.scans);
            let total = Some(expected.iter().sum::<u64>());
            assert_eq!(explained.estimated_scan_bytes, total, "{sql}");
        }
    }

    /// `COPY ... TO` is held to the budget by the query it copies.
    #[tokio::test]
    async fn scan_budget_applies_to_copy() {
        let (svc, tracker) = service_with(AgentLimits {
            max_scan_bytes: Some(10),
            ..AgentLimits::default()
        });
        for sql in [
            "COPY (SELECT id FROM sized.s.a) TO '/tmp/arneb-agent-copy.csv'",
            "COPY sized.s.a TO '/tmp/arneb-agent-copy.csv'",
        ] {
            let s = submit(&svc, sql, None).await;
            assert_eq!(s.state, StatementState::Failed, "{sql}");
            let error = s.error.expect("an error body");
            assert_eq!(error.code, AgentErrorCode::ExceededScanBudget, "{error:?}");
            assert!(error.message.contains("1000"), "{error:?}");
            let info = tracker
                .list_queries(None)
                .into_iter()
                .find(|q| q.query_id.to_string() == s.id)
                .unwrap();
            assert!(info.started.is_none(), "{sql}: refused before it ran");
        }
        // Under the budget, it is not refused for its size (it then fails
        // as file writes are off in this fixture).
        let (svc, _) = service();
        let s = submit(
            &svc,
            "COPY (SELECT id FROM sized.s.a) TO '/tmp/arneb-agent-copy.csv'",
            Some(1000),
        )
        .await;
        let error = s.error.expect("file writes are off");
        assert_ne!(error.code, AgentErrorCode::ExceededScanBudget, "{error:?}");
        assert!(error.message.contains("writing files"), "{error:?}");
    }

    /// With a budget, a statement that reads tables but cannot be planned
    /// for the estimate is refused before it runs, with its planning error;
    /// statements that read no table are not held to the budget.
    #[tokio::test]
    async fn scan_budget_refuses_what_it_cannot_estimate() {
        let (svc, tracker) = service_with(AgentLimits {
            max_scan_bytes: Some(1),
            ..AgentLimits::default()
        });
        for sql in [
            "SELECT nope FROM sized.s.a",
            "COPY (SELECT nope FROM sized.s.a) TO '/tmp/arneb-agent-copy.csv'",
        ] {
            let s = submit(&svc, sql, None).await;
            assert_eq!(s.state, StatementState::Failed, "{sql}");
            let error = s.error.expect("an error body");
            assert!(error.message.contains("nope"), "{sql}: {error:?}");
            let info = tracker
                .list_queries(None)
                .into_iter()
                .find(|q| q.query_id.to_string() == s.id)
                .unwrap();
            assert!(info.started.is_none(), "{sql}: refused before it ran");
        }
        for sql in [
            "CREATE TABLE memory.default.t (id BIGINT)",
            "DROP TABLE memory.default.t",
            "SHOW TABLES FROM sized.s",
            "EXPLAIN SELECT id FROM sized.s.a",
        ] {
            let s = submit(&svc, sql, None).await;
            assert_eq!(s.state, StatementState::Finished, "{sql}: {:?}", s.error);
        }
    }

    #[tokio::test]
    async fn scan_budget_request_is_bounded_by_the_servers() {
        let (svc, _) = service_with(AgentLimits {
            max_scan_bytes: Some(1000),
            ..AgentLimits::default()
        });
        for bad in [0, 1001] {
            let req = SubmitRequest {
                sql: "SELECT 1".into(),
                max_scan_bytes: Some(bad),
                ..Default::default()
            };
            let err = svc
                .submit("alice", req, Duration::from_secs(30), None)
                .await
                .unwrap_err();
            assert_eq!(err.code, AgentErrorCode::InvalidArgument);
            assert!(err.hint.unwrap_or_default().contains("1..=1000"));
        }
        // No server budget: a request may set any positive one.
        let (svc, _) = service();
        let s = submit(&svc, "SELECT id FROM sized.s.a", Some(10)).await;
        assert_eq!(s.error.unwrap().code, AgentErrorCode::ExceededScanBudget);
        let s = submit(&svc, "SELECT id FROM sized.s.a", None).await;
        assert_ne!(
            s.error.map(|e| e.code),
            Some(AgentErrorCode::ExceededScanBudget)
        );
    }

    /// Sampling reads a bounded number of rows, so the budget does not
    /// apply to it.
    #[tokio::test]
    async fn sampling_is_not_held_to_the_scan_budget() {
        let (svc, _) = service_with(AgentLimits {
            max_scan_bytes: Some(1),
            ..AgentLimits::default()
        });
        let code = match svc.sample("alice", "sized", "s", "a", Some(1), None).await {
            Ok(s) => s.error.map(|e| e.code),
            Err(e) => Some(e.code),
        };
        assert_ne!(code, Some(AgentErrorCode::ExceededScanBudget));
        // The same read as a statement is refused.
        let s = submit(&svc, "SELECT * FROM sized.s.a LIMIT 1", None).await;
        assert_eq!(s.error.unwrap().code, AgentErrorCode::ExceededScanBudget);
    }

    #[tokio::test]
    async fn explain_sums_known_scan_sizes() {
        let (svc, _) = service();
        let e = svc
            .explain(
                "alice",
                &req("SELECT a.id FROM sized.s.a a JOIN sized.s.b b ON a.id = b.id"),
                None,
            )
            .await
            .unwrap();
        assert_eq!(e.scans.len(), 2);
        assert!(e.scans.iter().all(|s| s.table.starts_with("sized.s.")));
        assert_eq!(e.estimated_scan_bytes, Some(1240));
        let a = e.scans.iter().find(|s| s.table == "sized.s.a").unwrap();
        assert_eq!((a.row_count, a.size_bytes), (Some(100), Some(1000)));
    }

    #[tokio::test]
    async fn explain_unknown_size_is_null() {
        let (svc, _) = service();
        let e = svc
            .explain(
                "alice",
                &req("SELECT a.id FROM sized.s.a a JOIN mem m ON a.id = m.id"),
                None,
            )
            .await
            .unwrap();
        assert_eq!(e.estimated_scan_bytes, None);
        let mem = e
            .scans
            .iter()
            .find(|s| s.table == "memory.default.mem")
            .unwrap();
        assert_eq!(mem.size_bytes, None);
        let a = e.scans.iter().find(|s| s.table == "sized.s.a").unwrap();
        assert_eq!(a.size_bytes, Some(1000));
    }

    #[tokio::test]
    async fn explain_reports_a_repeated_table_once_per_scan() {
        let (svc, _) = service();
        let e = svc
            .explain(
                "alice",
                &req("SELECT id FROM sized.s.b UNION ALL SELECT id FROM sized.s.b"),
                None,
            )
            .await
            .unwrap();
        assert_eq!(e.scans.len(), 2);
        assert_eq!(e.estimated_scan_bytes, Some(480));
    }

    #[tokio::test]
    async fn explain_refuses_ddl_and_nested_explain() {
        let (svc, _) = service();
        for sql in [
            "CREATE TABLE t (id BIGINT)",
            "USE memory.default",
            "DROP TABLE mem",
        ] {
            let err = svc.explain("alice", &req(sql), None).await.unwrap_err();
            assert_eq!(err.code, AgentErrorCode::InvalidArgument, "{sql}");
            assert_eq!(
                err.hint.as_deref(),
                Some("explain applies to queries"),
                "{sql}"
            );
        }
        let err = svc
            .explain("alice", &req("EXPLAIN SELECT 1"), None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::InvalidArgument);
        assert_eq!(err.hint.as_deref(), Some("send the query without EXPLAIN"));
    }

    #[tokio::test]
    async fn explain_error_has_location() {
        let (svc, _) = service();
        let err = svc
            .explain("alice", &req("SELECT nope FROM sized.s.a"), None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::ColumnNotFound);
        assert!(err.location.is_some(), "{err:?}");
    }

    #[tokio::test]
    async fn explain_plans_virtual_catalogs_like_run() {
        let (svc, _) = service();
        for sql in [
            "SELECT table_name FROM information_schema.tables",
            "SELECT query_id FROM system.runtime.queries",
        ] {
            let e = svc.explain("alice", &req(sql), None).await.unwrap();
            assert_eq!(e.scans.len(), 1, "{sql}: {e:?}");
        }
    }

    #[tokio::test]
    async fn explain_resolves_unqualified_tables_with_session_defaults() {
        let (svc, _) = service();
        let e = svc
            .explain(
                "alice",
                &ExplainRequest {
                    sql: "SELECT id FROM a".into(),
                    catalog: Some("sized".into()),
                    schema: Some("s".into()),
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(e.scans.len(), 1);
        assert_eq!(e.scans[0].table, "sized.s.a");
        assert_eq!(e.estimated_scan_bytes, Some(1000));
    }

    #[tokio::test]
    async fn explain_does_not_register_with_tracker() {
        let (svc, tracker) = service();
        svc.explain("alice", &req("SELECT id FROM sized.s.a"), None)
            .await
            .unwrap();
        assert!(tracker.list_queries(None).is_empty());
    }
}
