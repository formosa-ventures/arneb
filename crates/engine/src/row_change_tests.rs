//! Which rows a statement that changes rows in place hands to the
//! connector, whatever its condition looks like.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arneb_catalog::{
    AccessRules, CatalogManager, MemoryCatalog, MemorySchema, TableProvider, ROW_IDS_PROPERTY,
};
use arneb_common::error::ConnectorError;
use arneb_common::identifiers::QueryId;
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::{
    CommitOutcome, ConnectorFactory, ConnectorRegistry, TableWriteProvider, TableWriter,
    WriteHandle, WrittenFile,
};
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_execution::{DataSource, InMemoryDataSource};
use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::datatypes::Int64Type;
use async_trait::async_trait;

use crate::{execute_query_capped, CommandExec, SqlDialect};

/// `n` of the rows of `t`, whose IDs are 100, 101, ...
const T: [Option<i64>; 6] = [Some(1), Some(2), None, Some(3), Some(3), Some(5)];
/// The same of `u`, whose rows have no IDs.
const U: [Option<i64>; 4] = [Some(3), Some(3), Some(5), Some(9)];

fn column(name: &str) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type: DataType::Int64,
        nullable: true,
    }
}

#[derive(Debug, Clone)]
struct Table {
    name: &'static str,
    row_ids: bool,
}

impl TableProvider for Table {
    fn schema(&self) -> Vec<ColumnInfo> {
        let columns = [column("n"), column("m"), column("$row")];
        columns[..2 + usize::from(self.row_ids)].to_vec()
    }

    fn properties(&self) -> HashMap<String, String> {
        let row_ids = self.row_ids.then_some((ROW_IDS_PROPERTY, "true"));
        let all = row_ids.into_iter().chain([("from", self.name)]);
        all.map(|(k, v)| (k.into(), v.into())).collect()
    }

    fn with_row_ids(&self) -> Option<Arc<dyn TableProvider>> {
        let row_ids = true;
        let table = Table { row_ids, ..*self };
        (self.name == "t").then(|| Arc::new(table) as _)
    }

    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}

/// A row's position and its new values.
type Updated = (i64, Option<i64>, Option<i64>);

/// What the connector was asked to do.
#[derive(Debug, Default)]
struct Lake {
    begun: Mutex<Vec<HashMap<String, String>>>,
    deleted: Mutex<Vec<i64>>,
    /// The ID of each row that was replaced, and its `n` and `m` now.
    updated: Mutex<Vec<Updated>>,
}

#[derive(Debug, Clone)]
struct Connector(Arc<Lake>);

#[async_trait]
impl ConnectorFactory for Connector {
    fn name(&self) -> &str {
        "lake"
    }

    async fn create_data_source(
        &self,
        _: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let row_ids = properties.contains_key(ROW_IDS_PROPERTY);
        assert_eq!(schema.len(), 2 + usize::from(row_ids));
        let rows = if properties["from"] == "t" {
            &T[..]
        } else {
            &U
        };
        let n: ArrayRef = Arc::new(Int64Array::from(rows.to_vec()));
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(100..100 + rows.len() as i64));
        let m: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows.len() as i64));
        let columns = [n, m, ids].into_iter().take(schema.len()).collect();
        let arrow = arneb_execution::column_info_to_arrow_schema(schema);
        let batch = RecordBatch::try_new(arrow, columns).unwrap();
        Ok(Arc::new(InMemoryDataSource::new(
            schema.to_vec(),
            vec![batch],
        )))
    }

    fn write_provider(&self) -> Option<Arc<dyn TableWriteProvider>> {
        Some(Arc::new(self.clone()))
    }
}

#[async_trait]
impl TableWriteProvider for Connector {
    async fn begin_insert(
        &self,
        _: QueryId,
        _: &TableReference,
        _: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        unreachable!()
    }

    async fn begin_create(
        &self,
        _: QueryId,
        _: &TableReference,
        _: &[ColumnInfo],
    ) -> Result<WriteHandle, ConnectorError> {
        unreachable!()
    }

    async fn drop_table(&self, _: &TableReference) -> Result<(), ConnectorError> {
        unreachable!()
    }

    async fn begin_delete(
        &self,
        query_id: QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        self.0.begun.lock().unwrap().push(planned.clone());
        Ok(WriteHandle {
            query_id,
            table: table.clone(),
            schema: vec![column("$row")],
            state: Default::default(),
        })
    }

    async fn begin_update(
        &self,
        query_id: QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        let handle = self.begin_delete(query_id, table, planned).await?;
        let schema = vec![column("n"), column("m"), column("$row")];
        Ok(WriteHandle { schema, ..handle })
    }

    fn renew(&self, handle: &WriteHandle) -> Result<WriteHandle, ConnectorError> {
        Ok(handle.clone())
    }

    async fn writer(
        &self,
        _: &WriteHandle,
        _: &Arc<dyn MemoryPool>,
    ) -> Result<Box<dyn TableWriter>, ConnectorError> {
        Ok(Box::new(Writer(Arc::clone(&self.0), 0)))
    }

    async fn commit(&self, _: &WriteHandle, _: Vec<WrittenFile>) -> CommitOutcome {
        CommitOutcome::Committed
    }

    async fn abort(&self, _: &WriteHandle) {}
}

struct Writer(Arc<Lake>, u64);

#[async_trait]
impl TableWriter for Writer {
    async fn write(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| c.as_primitive::<Int64Type>())
            .collect();
        let ids = columns[columns.len() - 1];
        assert_eq!(ids.null_count(), 0);
        if let [n, m, ids] = columns[..] {
            let rows = ids.values().iter().zip(n).zip(m);
            let rows = rows.map(|((id, n), m)| (*id, n, m));
            self.0.updated.lock().unwrap().extend(rows);
        } else {
            self.0.deleted.lock().unwrap().extend(ids.values());
        }
        self.1 += ids.len() as u64;
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<Vec<WrittenFile>, ConnectorError> {
        Ok(vec![WrittenFile {
            rows: self.1,
            bytes: 0,
            state: Default::default(),
        }])
    }

    async fn abort(self: Box<Self>) {}
}

/// Runs `sql` in the session that `session` makes.
async fn run_as(
    lake: &Arc<Lake>,
    sql: &str,
    session: impl FnOnce(CatalogManager) -> CatalogManager,
) -> Result<Option<u64>, String> {
    let tables = MemorySchema::new();
    for name in ["t", "u"] {
        let row_ids = false;
        tables.register_table(name, Arc::new(Table { name, row_ids }));
    }
    let catalog = MemoryCatalog::new();
    catalog.register_schema("s", Arc::new(tables));
    let catalogs = CatalogManager::new("lake", "s");
    catalogs.register_catalog("lake", Arc::new(catalog));
    let connectors = ConnectorRegistry::new();
    connectors.register("lake", Arc::new(Connector(Arc::clone(lake))));
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let (catalogs, dialect) = (session(catalogs), SqlDialect::PostgreSql);
    execute_query_capped(
        sql,
        &catalogs,
        &connectors,
        None,
        &pool,
        None,
        None,
        dialect,
    )
    .await
    .map(|(plan, _)| CommandExec::of(&plan).and_then(|c| c.rows))
    .map_err(|e| e.to_string())
}

/// The IDs of the rows that `sql` deletes, after checking its count.
async fn deleted(sql: &str) -> Vec<i64> {
    let lake = Arc::new(Lake::default());
    let count = run_as(&lake, sql, |c| c).await;
    let mut ids = lake.deleted.lock().unwrap().clone();
    assert_eq!(count, Ok(Some(ids.len() as u64)), "{sql}");
    let begun = lake.begun.lock().unwrap();
    // The connector gets to know which state of the table was planned.
    assert_eq!(begun.len(), 1);
    assert_eq!(begun[0]["from"], "t");
    ids.sort();
    ids
}

#[tokio::test]
async fn the_rows_for_which_the_condition_is_true_are_deleted() {
    for (condition, rows) in [
        ("", vec![100, 101, 102, 103, 104, 105]),
        ("WHERE n > 2", vec![103, 104, 105]),
        ("WHERE t.n = 1 OR s.t.n = 5", vec![100, 105]),
        ("WHERE n IS NULL", vec![102]),
        ("WHERE NOT n > 2", vec![100, 101]),
        ("WHERE false", vec![]),
        ("WHERE n IN (1, 9)", vec![100]),
        // Once each, however many rows of `u` match.
        ("WHERE n IN (SELECT n FROM u)", vec![103, 104, 105]),
        ("WHERE n NOT IN (SELECT n FROM u)", vec![100, 101]),
        (
            "WHERE n = 1 OR n IN (SELECT n FROM u)",
            vec![100, 103, 104, 105],
        ),
        (
            "WHERE EXISTS (SELECT 1 FROM u WHERE u.n = t.n)",
            vec![103, 104, 105],
        ),
        (
            "WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.n = t.n)",
            vec![100, 101, 102],
        ),
        // The table itself, next to the scan of it that has row IDs.
        ("WHERE n = (SELECT max(n) FROM t)", vec![105]),
        (
            "WHERE 2 = (SELECT count(*) FROM t AS x WHERE x.n = t.n)",
            vec![103, 104],
        ),
        (
            "WHERE n IN (SELECT n FROM t GROUP BY n HAVING count(*) > 1)",
            vec![103, 104],
        ),
    ] {
        let sql = format!("DELETE FROM t {condition}");
        assert_eq!(deleted(&sql).await, rows, "{sql}");
    }
    assert_eq!(
        deleted("DELETE FROM lake.s.t WHERE lake.s.t.n = 2").await,
        [101]
    );
}

#[tokio::test]
async fn updated_rows_get_the_new_values() {
    for (sql, rows) in [
        (
            "UPDATE t SET n = n * 10 WHERE n > 2",
            vec![(103, Some(30), 3), (104, Some(30), 4), (105, Some(50), 5)],
        ),
        // Every expression sees the old row.
        (
            "UPDATE t SET m = n, n = m + 1 WHERE n < 3",
            vec![(100, Some(1), 1), (101, Some(2), 2)],
        ),
        (
            "UPDATE s.t AS x SET N = NULL WHERE x.n = 1 OR x.n IS NULL",
            vec![(100, None, 0), (102, None, 2)],
        ),
        // Converted as by an INSERT.
        ("UPDATE t SET n = '7' WHERE m = 0", vec![(100, Some(7), 0)]),
        ("UPDATE t SET n = 1.6 WHERE m = 0", vec![(100, Some(2), 0)]),
        (
            "UPDATE t SET n = (SELECT max(n) FROM u) WHERE n IN (SELECT n FROM u)",
            vec![(103, Some(9), 3), (104, Some(9), 4), (105, Some(9), 5)],
        ),
        (
            "UPDATE t SET n = (SELECT count(*) FROM u WHERE u.n = t.n) WHERE m > 3",
            vec![(104, Some(2), 4), (105, Some(1), 5)],
        ),
        ("UPDATE t SET n = 1 WHERE false", vec![]),
    ] {
        let lake = Arc::new(Lake::default());
        let count = run_as(&lake, sql, |c| c).await;
        let mut updated = lake.updated.lock().unwrap().clone();
        assert_eq!(count, Ok(Some(updated.len() as u64)), "{sql}");
        updated.sort();
        let rows: Vec<_> = rows
            .into_iter()
            .map(|(id, n, m)| (id, n, Some(m)))
            .collect();
        assert_eq!(updated, rows, "{sql}");
    }
    let lake = Arc::new(Lake::default());
    assert_eq!(
        run_as(&lake, "UPDATE t SET n = 0", |c| c).await,
        Ok(Some(6))
    );
}

#[tokio::test]
async fn an_update_that_makes_no_sense_is_refused() {
    for (sql, reason) in [
        ("UPDATE t SET x = 1", "x (of table t)"),
        ("UPDATE t SET n = 1, N = 2", "twice"),
        (r#"UPDATE t SET "$row" = 1"#, "$row"),
        (r#"UPDATE t SET n = "$row""#, "$row"),
        ("UPDATE t AS x SET n = 1 WHERE t.n = 1", "t.n"),
        ("UPDATE nowhere SET n = 1", "nowhere"),
        ("UPDATE u SET n = 1", "no Iceberg table"),
        ("UPDATE t SET n = 'x'", "x"),
    ] {
        let lake = Arc::new(Lake::default());
        let e = run_as(&lake, sql, |c| c).await.unwrap_err();
        assert!(e.contains(reason), "{sql}: {e}");
        assert!(lake.updated.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn row_ids_are_out_of_reach() {
    let lake = Arc::new(Lake::default());
    for sql in [
        r#"DELETE FROM t WHERE "$row" = 100"#,
        r#"DELETE FROM t WHERE n IN (SELECT "$row" FROM t)"#,
        r#"SELECT "$row" FROM t"#,
    ] {
        let e = run_as(&lake, sql, |c| c).await.unwrap_err();
        assert!(e.contains("$row"), "{sql}: {e}");
    }
    assert!(lake.begun.lock().unwrap().is_empty());
}

#[tokio::test]
async fn explaining_a_delete_deletes_nothing() {
    let lake = Arc::new(Lake::default());
    run_as(&lake, "EXPLAIN DELETE FROM t WHERE n = 1", |c| c)
        .await
        .unwrap();
    assert!(lake.begun.lock().unwrap().is_empty());
}

/// A condition tells about the rows, so it takes the right to read them.
#[tokio::test]
async fn a_change_takes_the_rights_it_needs() {
    let may = |privileges: &str| {
        let rules = format!(r#"{{"tables": [{{"user": "ann", "privileges": [{privileges}]}}]}}"#);
        Arc::new(AccessRules::from_json(&rules).unwrap())
    };
    for (sql, privileges, allowed) in [
        ("DELETE FROM t", r#""DELETE""#, true),
        ("DELETE FROM t", r#""SELECT", "INSERT""#, false),
        ("DELETE FROM t WHERE n = 1", r#""DELETE""#, false),
        ("DELETE FROM t WHERE n = 1", r#""DELETE", "SELECT""#, true),
        ("DELETE FROM t WHERE n = 1", r#""SELECT""#, false),
        ("UPDATE t SET n = 1", r#""UPDATE", "SELECT""#, true),
        ("UPDATE t SET n = 1", r#""UPDATE""#, false),
        (
            "UPDATE t SET n = 1",
            r#""SELECT", "INSERT", "DELETE""#,
            false,
        ),
    ] {
        let lake = Arc::new(Lake::default());
        let rules = may(privileges);
        let result = run_as(&lake, sql, |c| c.with_access("ann", rules)).await;
        assert_eq!(result.is_ok(), allowed, "{sql} {privileges}: {result:?}");
        assert_eq!(lake.begun.lock().unwrap().len(), usize::from(allowed));
        if let Err(e) = result {
            assert!(e.contains("Access Denied"), "{e}");
        }
    }
    let lake = Arc::new(Lake::default());
    for sql in ["DELETE FROM t", "UPDATE t SET n = 1"] {
        let read_only = run_as(&lake, sql, |c| c.with_read_only(true)).await;
        assert!(read_only.unwrap_err().contains("read-only"));
    }
    assert!(lake.begun.lock().unwrap().is_empty());
}

/// Of a table without row IDs, as a Hive table next to Iceberg ones.
#[tokio::test]
async fn a_table_without_row_ids_is_refused() {
    let lake = Arc::new(Lake::default());
    let e = run_as(&lake, "DELETE FROM u", |c| c).await.unwrap_err();
    assert!(e.contains("DELETE and UPDATE of Iceberg tables"), "{e}");
}
