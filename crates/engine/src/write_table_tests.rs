//! What an `INSERT` does to a [`TableWriteProvider`], however it ends.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorFactory;
use arneb_execution::memory_pool::UnboundedMemoryPool;
use arneb_execution::{DataSource, ExecutionContext};
use arrow::array::Int64Array;
use async_trait::async_trait;

use super::*;
use crate::{execute_query_capped, SqlDialect};

/// A connector that keeps no rows and logs what it is asked to do.
#[derive(Debug, Default)]
struct Lake {
    log: Mutex<Vec<String>>,
    query_ids: Mutex<Vec<arneb_common::identifiers::QueryId>>,
    /// Batches a writer takes before it fails.
    writes_left: Option<AtomicUsize>,
    outcome: Mutex<Option<CommitOutcome>>,
    /// Offers no write provider.
    off: bool,
    /// Commits wait for a permit when set.
    gate: Option<tokio::sync::Semaphore>,
}

impl Lake {
    fn note(&self, event: impl Into<String>) {
        self.log.lock().unwrap().push(event.into());
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    async fn pass(&self) {
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
    }

    /// Waits for `event`; cleanup runs in the background.
    async fn seen(&self, event: &str) {
        for _ in 0..500 {
            if self.log().iter().any(|e| e == event) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no {event} in {:?}", self.log());
    }
}

fn error(message: &str) -> ConnectorError {
    ConnectorError::WriteError(message.into())
}

#[derive(Debug, Clone)]
struct Provider(Arc<Lake>);

#[async_trait]
impl TableWriteProvider for Provider {
    async fn begin_insert(
        &self,
        query_id: arneb_common::identifiers::QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        self.0.note(format!("begin {table} {}", planned.len()));
        self.0.query_ids.lock().unwrap().push(query_id);
        Ok(WriteHandle {
            query_id,
            table: table.clone(),
            schema: columns(),
            state: Default::default(),
        })
    }

    async fn begin_create(
        &self,
        query_id: arneb_common::identifiers::QueryId,
        table: &TableReference,
        schema: &[ColumnInfo],
    ) -> Result<WriteHandle, ConnectorError> {
        self.0.note(format!("create {table}"));
        self.0.query_ids.lock().unwrap().push(query_id);
        if table.table == "taken" {
            return Err(ConnectorError::TableAlreadyExists(table.to_string()));
        }
        assert_eq!(schema[0].nullable, table.table != "strict");
        // A format without SMALLINT.
        let mut schema = schema.to_vec();
        schema[0].data_type = DataType::Int64;
        Ok(WriteHandle {
            query_id,
            table: table.clone(),
            schema,
            state: Default::default(),
        })
    }

    async fn drop_table(&self, table: &TableReference) -> Result<(), ConnectorError> {
        self.0.note(format!("drop {table}"));
        match table.table.as_str() {
            "gone" => Err(ConnectorError::TableNotFound(table.to_string())),
            _ => Ok(()),
        }
    }

    fn renew(&self, handle: &WriteHandle) -> Result<WriteHandle, ConnectorError> {
        self.0.note("renew");
        Ok(WriteHandle {
            state: "again".into(),
            ..handle.clone()
        })
    }

    async fn writer(
        &self,
        _: &WriteHandle,
        _: &Arc<dyn MemoryPool>,
    ) -> Result<Box<dyn TableWriter>, ConnectorError> {
        self.0.note("writer");
        Ok(Box::new(Writer(Arc::clone(&self.0), 0)))
    }

    async fn commit(&self, _: &WriteHandle, files: Vec<WrittenFile>) -> CommitOutcome {
        self.0.note("commit begins");
        self.0.pass().await;
        self.0.note(format!("commit {} files", files.len()));
        let outcome = self.0.outcome.lock().unwrap().take();
        outcome.unwrap_or(CommitOutcome::Committed)
    }

    async fn abort(&self, handle: &WriteHandle) {
        self.0.note(match handle.state.as_str() {
            Some(state) => format!("abort {state}"),
            None => "abort".into(),
        });
    }
}

struct Writer(Arc<Lake>, u64);

#[async_trait]
impl TableWriter for Writer {
    async fn write(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        self.0.note("write");
        if let Some(left) = &self.0.writes_left {
            if left.fetch_sub(1, Ordering::SeqCst) == 0 {
                return Err(error("the disk is full"));
            }
        }
        assert_eq!(batch.schema().field(0).name(), "n");
        assert!(batch.column(0).as_any().is::<Int64Array>());
        self.1 += batch.num_rows() as u64;
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<Vec<WrittenFile>, ConnectorError> {
        self.0.note("finish");
        Ok(vec![WrittenFile {
            rows: self.1,
            bytes: 0,
            state: Default::default(),
        }])
    }

    async fn abort(self: Box<Self>) {
        self.0.note("writer abort");
    }
}

#[derive(Debug)]
struct Factory(Arc<Lake>);

#[async_trait]
impl ConnectorFactory for Factory {
    fn name(&self) -> &str {
        "lake"
    }

    async fn create_data_source(
        &self,
        _: &TableReference,
        _: &[ColumnInfo],
        _: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        unreachable!()
    }

    fn write_provider(&self) -> Option<Arc<dyn TableWriteProvider>> {
        (!self.0.off).then(|| Arc::new(Provider(Arc::clone(&self.0))) as _)
    }
}

fn columns() -> Vec<ColumnInfo> {
    vec![ColumnInfo {
        name: "n".into(),
        data_type: DataType::Int64,
        nullable: false,
    }]
}

fn batch(values: &[i64]) -> RecordBatch {
    let schema = arneb_execution::column_info_to_arrow_schema(&columns());
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
}

/// Runs `sql` where `lake.s.t` goes to `lake`, and `src` holds three
/// batches of two rows.
async fn run(
    lake: &Arc<Lake>,
    sql: &str,
    executor: Option<&dyn DistributedExecutor>,
) -> Result<Option<u64>, String> {
    run_as(lake, sql, executor, |catalogs| catalogs).await
}

/// [`run`] in the session that `session` makes.
async fn run_as(
    lake: &Arc<Lake>,
    sql: &str,
    executor: Option<&dyn DistributedExecutor>,
    session: impl FnOnce(CatalogManager) -> CatalogManager,
) -> Result<Option<u64>, String> {
    let catalog = |schema: &str, table: &str, batches| {
        let tables = Arc::new(MemorySchema::new());
        tables.register_table(table, Arc::new(MemoryTable::new(columns(), batches)));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema(schema, tables);
        catalog
    };
    let memory = catalog(
        "default",
        "src",
        vec![batch(&[1, 2]), batch(&[3, 4]), batch(&[5, 6])],
    );
    let catalogs = CatalogManager::new("memory", "default");
    catalogs.register_catalog("memory", memory.clone());
    catalogs.register_catalog("lake", catalog("s", "t", vec![]));
    let catalogs = session(catalogs);
    let connectors = ConnectorRegistry::new();
    connectors.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory, "default")),
    );
    connectors.register("lake", Arc::new(Factory(Arc::clone(lake))));
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let result = execute_query_capped(
        sql,
        &catalogs,
        &connectors,
        executor,
        &pool,
        None,
        None,
        SqlDialect::PostgreSql,
    )
    .await;
    result
        .map(|(plan, _)| crate::CommandExec::of(&plan).unwrap().rows)
        .map_err(|e| e.to_string())
}

const INSERT: &str = "INSERT INTO lake.s.t SELECT n FROM src";

#[tokio::test]
async fn rows_are_written_as_they_come_and_committed_once() {
    let lake = Arc::new(Lake::default());
    assert_eq!(run(&lake, INSERT, None).await, Ok(Some(6)));
    let log = lake.log();
    assert_eq!(log[0], "begin lake.s.t 0");
    assert_eq!(log[1], "writer");
    assert!(log[2..log.len() - 3].iter().all(|e| e == "write"));
    assert_eq!(
        log[log.len() - 3..],
        ["finish", "commit begins", "commit 1 files"]
    );
}

#[tokio::test]
async fn a_write_has_the_id_its_statement_is_tracked_by() {
    let lake = Arc::new(Lake::default());
    let id = arneb_common::identifiers::QueryId::new();
    for sql in [INSERT, "CREATE TABLE lake.s.u AS SELECT n FROM src"] {
        crate::with_query_id(id, run(&lake, sql, None))
            .await
            .unwrap();
    }
    run(&lake, INSERT, None).await.unwrap();
    let ids = lake.query_ids.lock().unwrap();
    assert_eq!(ids[..2], [id, id]);
    assert_ne!(ids[2], id);
}

#[tokio::test]
async fn nothing_to_insert_commits_nothing() {
    let lake = Arc::new(Lake::default());
    let sql = format!("{INSERT} WHERE n > 10");
    assert_eq!(run(&lake, &sql, None).await, Ok(Some(0)));
    assert_eq!(lake.log(), ["begin lake.s.t 0"]);
}

#[tokio::test]
async fn a_new_table_is_committed_with_its_rows() {
    let lake = Arc::new(Lake::default());
    let sql = "CREATE TABLE lake.s.u AS SELECT CAST(n AS SMALLINT) AS n FROM src";
    assert_eq!(run(&lake, sql, None).await, Ok(Some(6)));
    let log = lake.log();
    assert_eq!(log[..2], ["create lake.s.u", "writer"]);
    assert_eq!(log.last().unwrap(), "commit 1 files");

    // Without rows there is a table all the same.
    let lake = Arc::new(Lake::default());
    let sql = format!("{sql} WHERE n > 10");
    assert_eq!(run(&lake, &sql, None).await, Ok(Some(0)));
    assert_eq!(
        lake.log(),
        ["create lake.s.u", "commit begins", "commit 0 files"]
    );
}

#[tokio::test]
async fn a_failure_before_the_commit_deletes_the_files() {
    let full = || Lake {
        writes_left: Some(AtomicUsize::new(0)),
        ..Default::default()
    };
    for (lake, sql, message) in [
        (full(), INSERT, "the disk is full"),
        (
            Lake::default(),
            "INSERT INTO lake.s.t SELECT 1 / (n - 5) FROM src",
            "ivision by zero",
        ),
        (
            Lake::default(),
            "INSERT INTO lake.s.t SELECT CASE WHEN n < 5 THEN n END FROM src",
            "null value in column \"n\"",
        ),
        (
            Lake::default(),
            "INSERT INTO lake.s.t SELECT n, n FROM src",
            "has 2 columns",
        ),
        (
            Lake::default(),
            "CREATE TABLE lake.s.u AS SELECT 1 / (n - 5) AS n FROM src",
            "ivision by zero",
        ),
    ] {
        let lake = Arc::new(lake);
        let e = run(&lake, sql, None).await.unwrap_err();
        assert!(e.contains(message), "{e}");
        lake.seen("abort").await;
        assert!(!lake.log().iter().any(|e| e.contains("commit")));
    }
}

#[tokio::test]
async fn the_outcome_of_the_commit_decides_about_the_files() {
    let with = |outcome| {
        Arc::new(Lake {
            outcome: Mutex::new(Some(outcome)),
            ..Default::default()
        })
    };
    let lake = with(CommitOutcome::NotCommitted(error("conflict")));
    assert!(run(&lake, INSERT, None)
        .await
        .unwrap_err()
        .contains("conflict"));
    lake.seen("abort").await;

    let lake = with(CommitOutcome::Unknown(error("who knows")));
    assert!(run(&lake, INSERT, None)
        .await
        .unwrap_err()
        .contains("who knows"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!lake.log().iter().any(|e| e.contains("abort")));
}

#[tokio::test]
async fn a_statement_dropped_during_the_commit_still_commits() {
    let lake = Arc::new(Lake {
        gate: Some(tokio::sync::Semaphore::new(0)),
        ..Default::default()
    });
    tokio::select! {
        r = run(&lake, INSERT, None) => panic!("{r:?}"),
        () = lake.seen("commit begins") => {}
    }
    lake.gate.as_ref().unwrap().add_permits(1);
    lake.seen("commit 1 files").await;
    assert!(!lake.log().iter().any(|e| e.contains("abort")));
}

/// A cluster whose workers write. The first run loses a worker, once with
/// files written.
struct WritingCluster {
    lake: Arc<Lake>,
    lost: bool,
}

/// The rows of one task's plan.
#[derive(Debug)]
struct Rows(Vec<RecordBatch>);

#[async_trait]
impl arneb_execution::ExecutionPlan for Rows {
    fn schema(&self) -> Vec<ColumnInfo> {
        columns()
    }

    async fn execute(
        &self,
        _: usize,
    ) -> Result<arneb_common::stream::SendableRecordBatchStream, arneb_common::error::ExecutionError>
    {
        Ok(arneb_common::stream::stream_from_batches(
            self.0[0].schema(),
            self.0.clone(),
        ))
    }

    fn display_name(&self) -> &str {
        "Rows"
    }
}

/// Runs a task that writes `rows` as told by `write`, which goes there as
/// JSON.
async fn task(
    lake: &Arc<Lake>,
    write: &RemoteWrite,
    rows: Vec<RecordBatch>,
) -> Result<RecordBatch, arneb_common::error::ExecutionError> {
    use futures::StreamExt;
    let write = serde_json::to_string(write).unwrap();
    let write: RemoteWrite = serde_json::from_str(&write).unwrap();
    assert_eq!(write.catalog(), "lake");
    let pool = Arc::new(UnboundedMemoryPool::default());
    let plan = write.over(Arc::new(Rows(rows)), &Factory(Arc::clone(lake)), pool)?;
    let files = plan.execute(0).await?.next().await.unwrap().unwrap();
    assert_eq!(files.num_columns(), plan.schema().len());
    Ok(files)
}

#[async_trait]
impl DistributedExecutor for WritingCluster {
    async fn execute(
        &self,
        _: LogicalPlan,
        _: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        unreachable!()
    }

    async fn execute_into(
        &self,
        _: LogicalPlan,
        _: &ExecutionContext,
        sink: &mut dyn BatchSink,
    ) -> Result<(), ArnebError> {
        sink.reset();
        if self.lost {
            let write = sink.remote_write().unwrap();
            let files = task(&self.lake, &write, vec![batch(&[1, 2])]).await?;
            sink.push_files(RemoteWrite::files(&files)?);
            sink.reset();
        }
        let write = sink.remote_write().unwrap();
        for rows in [vec![batch(&[1, 2]), batch(&[3])], vec![batch(&[4, 5])]] {
            let files = task(&self.lake, &write, rows).await?;
            sink.push_files(RemoteWrite::files(&files)?);
        }
        Ok(())
    }

    fn has_workers(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn files_of_workers_are_committed_once() {
    let lake = Arc::new(Lake::default());
    let cluster = |lost| WritingCluster {
        lake: Arc::clone(&lake),
        lost,
    };
    let written = run(&lake, INSERT, Some(&cluster(false))).await;
    assert_eq!(written, Ok(Some(5)));
    let log = lake.log();
    assert_eq!(log[0], "begin lake.s.t 0");
    assert_eq!(log.iter().filter(|e| *e == "writer").count(), 2);
    assert_eq!(log.last().unwrap(), "commit 2 files");

    // Run again, only the files of the last run count, and the others go.
    lake.log.lock().unwrap().clear();
    let written = run(&lake, INSERT, Some(&cluster(true))).await;
    assert_eq!(written, Ok(Some(5)));
    lake.seen("abort").await;
    let log = lake.log();
    assert!(log.contains(&"renew".into()));
    assert_eq!(log[log.len() - 2..], ["commit 2 files", "abort"]);
}

#[tokio::test]
async fn a_worker_that_cannot_write_fails_the_statement() {
    let lake = Arc::new(Lake {
        writes_left: Some(AtomicUsize::new(1)),
        ..Default::default()
    });
    let cluster = WritingCluster {
        lake: Arc::clone(&lake),
        lost: false,
    };
    let e = run(&lake, INSERT, Some(&cluster)).await.unwrap_err();
    assert!(e.contains("the disk is full"), "{e}");
    lake.seen("abort").await;
    lake.seen("writer abort").await;
    assert!(!lake.log().iter().any(|e| e.contains("commit")));

    let write = RemoteWrite::new(WriteHandle {
        query_id: arneb_common::identifiers::QueryId::new(),
        table: TableReference {
            catalog: Some("lake".into()),
            schema: Some("s".into()),
            table: "t".into(),
        },
        schema: columns(),
        state: Default::default(),
    });
    let off = Arc::new(Lake {
        off: true,
        ..Default::default()
    });
    let e = task(&off, &write, vec![]).await.unwrap_err().to_string();
    assert!(e.contains("takes no writes on this worker"), "{e}");
    // An older worker sends the rows themselves.
    let e = RemoteWrite::files(&batch(&[1])).unwrap_err().to_string();
    assert!(e.contains("did not describe the files"), "{e}");
}

/// A cluster that delivers a batch, loses it, and then does as told.
struct Cluster {
    then: Then,
}

#[derive(PartialEq)]
enum Then {
    Finish,
    Hang,
}

#[async_trait]
impl DistributedExecutor for Cluster {
    async fn execute(
        &self,
        _: LogicalPlan,
        _: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        unreachable!()
    }

    async fn execute_into(
        &self,
        _: LogicalPlan,
        _: &ExecutionContext,
        sink: &mut dyn BatchSink,
    ) -> Result<(), ArnebError> {
        sink.push(batch(&[1, 2]));
        sink.ready().await;
        sink.push(batch(&[3]));
        sink.reset();
        if self.then == Then::Hang {
            std::future::pending::<()>().await;
        }
        for n in [7, 8, 9] {
            sink.push(batch(&[n]));
            sink.ready().await;
        }
        Ok(())
    }

    fn has_workers(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_retried_source_leaves_only_its_last_rows() {
    let lake = Arc::new(Lake::default());
    let cluster = Cluster { then: Then::Finish };
    assert_eq!(run(&lake, INSERT, Some(&cluster)).await, Ok(Some(3)));
    assert_eq!(
        lake.log(),
        [
            "begin lake.s.t 0",
            "writer",
            "write",
            "writer abort",
            "writer",
            "write",
            "write",
            "write",
            "finish",
            "commit begins",
            "commit 1 files"
        ]
    );
}

#[tokio::test]
async fn a_statement_dropped_while_it_writes_deletes_its_files() {
    let lake = Arc::new(Lake::default());
    let cluster = Cluster { then: Then::Hang };
    tokio::select! {
        r = run(&lake, INSERT, Some(&cluster)) => panic!("{r:?}"),
        () = lake.seen("write") => {}
    }
    lake.seen("abort").await;
    assert!(lake.log().contains(&"writer abort".to_owned()));
    assert!(!lake.log().iter().any(|e| e.contains("commit")));
}

#[tokio::test]
async fn tables_are_created_and_dropped() {
    let lake = Arc::new(Lake::default());
    let sql = "CREATE TABLE lake.s.strict (n SMALLINT NOT NULL)";
    assert_eq!(run(&lake, sql, None).await, Ok(None));
    assert_eq!(
        lake.log(),
        ["create lake.s.strict", "commit begins", "commit 0 files"]
    );
    lake.log.lock().unwrap().clear();
    run(&lake, "DROP TABLE lake.s.t", None).await.unwrap();
    assert_eq!(lake.log(), ["drop lake.s.t"]);

    for (statement, condition, reason) in [
        (
            "CREATE TABLE lake.s.taken (n BIGINT)",
            "IF NOT EXISTS ",
            "already exists",
        ),
        ("DROP TABLE lake.s.gone", "IF EXISTS ", "not found"),
    ] {
        let e = run(&lake, statement, None).await.unwrap_err();
        assert!(e.contains(reason), "{e}");
        let excused = statement.replace("TABLE ", &format!("TABLE {condition}"));
        run(&lake, &excused, None).await.unwrap();
    }

    // Lost to a table that somebody else has made meanwhile.
    for (sql, excused) in [
        ("CREATE TABLE lake.s.u (n BIGINT)", false),
        ("CREATE TABLE IF NOT EXISTS lake.s.u (n BIGINT)", true),
    ] {
        let taken = ConnectorError::TableAlreadyExists("s.u".into());
        *lake.outcome.lock().unwrap() = Some(CommitOutcome::NotCommitted(taken));
        assert_eq!(run(&lake, sql, None).await.is_ok(), excused, "{sql}");
    }
}

#[tokio::test]
async fn other_statements_are_refused() {
    let lake = Arc::new(Lake::default());
    for sql in [
        "DELETE FROM lake.s.t",
        "DROP VIEW lake.s.v",
        "CREATE VIEW lake.s.v AS SELECT 1 AS n",
    ] {
        let e = run(&lake, sql, None).await.unwrap_err();
        assert!(
            e.contains("takes only INSERT, CREATE TABLE [AS] and DROP TABLE"),
            "{sql}: {e}"
        );
    }
    assert_eq!(lake.log(), [""; 0]);
}

/// What refuses a write in any catalog refuses it here before the
/// connector hears of it.
#[tokio::test]
async fn a_session_that_may_not_write_begins_nothing() {
    use arneb_catalog::AccessRules;
    let rules = r#"{"tables": [{"user": "ann", "privileges": ["SELECT"]}]}"#;
    let rules = Arc::new(AccessRules::from_json(rules).unwrap());
    let lake = Arc::new(Lake::default());
    let read_only = run_as(&lake, INSERT, None, |c| c.with_read_only(true)).await;
    assert!(read_only.unwrap_err().contains("read-only"));
    let denied = {
        let rules = Arc::clone(&rules);
        run_as(&lake, INSERT, None, |c| c.with_access("ann", rules)).await
    };
    assert!(denied.unwrap_err().contains("Access Denied"));
    for sql in ["CREATE TABLE lake.s.u (n BIGINT)", "DROP TABLE lake.s.t"] {
        let read_only = run_as(&lake, sql, None, |c| c.with_read_only(true)).await;
        assert!(read_only.unwrap_err().contains("read-only"));
        let rules = Arc::clone(&rules);
        let denied = run_as(&lake, sql, None, |c| c.with_access("ann", rules)).await;
        assert!(denied.unwrap_err().contains("Access Denied"));
    }
    assert_eq!(lake.log(), [""; 0]);
}

/// A catalog without a write provider, as with `writes_enabled = false`.
#[tokio::test]
async fn a_catalog_with_writes_off_is_read_only() {
    let lake = Arc::new(Lake {
        off: true,
        ..Default::default()
    });
    let e = run(&lake, INSERT, None).await.unwrap_err();
    assert!(e.contains("catalog lake is read-only"), "{e}");
}
