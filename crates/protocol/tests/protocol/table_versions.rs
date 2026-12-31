//! `FOR VERSION AS OF` and `FOR TIMESTAMP AS OF` over pgwire, on a connector
//! that keeps three versions of a table.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{CatalogManager, TableProvider, TableVersion};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::{ConnectorFactory, ConnectorRegistry};
use arneb_execution::{DataSource, InMemoryDataSource};
use arneb_protocol::{ProtocolConfig, ProtocolServer};
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

/// Version `n` has the ids 1 to `n`, and its column is called `v{n}`.
/// Version 3 is the current one; version `n` is from `n` January 2026.
#[derive(Debug, Clone)]
struct Versioned(i64);

fn columns(version: i64) -> Vec<ColumnInfo> {
    ["id".to_string(), format!("v{version}")]
        .into_iter()
        .map(|name| ColumnInfo {
            name,
            data_type: DataType::Int64,
            nullable: true,
        })
        .collect()
}

impl TableProvider for Versioned {
    fn schema(&self) -> Vec<ColumnInfo> {
        columns(self.0)
    }

    fn properties(&self) -> HashMap<String, String> {
        HashMap::from([("version".to_string(), self.0.to_string())])
    }

    fn at_version(
        &self,
        version: &TableVersion,
    ) -> Result<Option<Arc<dyn TableProvider>>, CatalogError> {
        const FIRST: i64 = 1_767_225_600_000_000; // 2026-01-01 UTC
        let found = match version {
            TableVersion::Id(id) => *id,
            TableVersion::Name(name) if name == "first" => 1,
            TableVersion::Name(_) => 0,
            TableVersion::Timestamp(at) => ((at - FIRST).div_euclid(86_400_000_000) + 1).min(3),
        };
        if !(1..=3).contains(&found) {
            return Err(CatalogError::VersionNotFound(format!("no {version}")));
        }
        Ok(Some(Arc::new(Versioned(found))))
    }

    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}

#[derive(Debug)]
struct Factory;

#[async_trait]
impl ConnectorFactory for Factory {
    fn name(&self) -> &str {
        "lake"
    }

    async fn create_data_source(
        &self,
        _table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let version: i64 = properties["version"].parse().unwrap();
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(1..=version));
        let fields: Vec<Field> = schema
            .iter()
            .map(|c| Field::new(&c.name, ArrowDataType::Int64, true))
            .collect();
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![ids.clone(), ids]).unwrap();
        Ok(Arc::new(InMemoryDataSource::new(
            schema.to_vec(),
            vec![batch],
        )))
    }
}

async fn connect() -> Client {
    let lake_schema = arneb_catalog::MemorySchema::new();
    lake_schema.register_table("t", Arc::new(Versioned(3)));
    let lake = arneb_catalog::MemoryCatalog::new();
    lake.register_schema("s", Arc::new(lake_schema));

    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", Arc::new(MemorySchema::new()));

    let catalogs = Arc::new(CatalogManager::new("memory", "default"));
    catalogs.register_catalog("lake", Arc::new(lake));
    catalogs.register_catalog("memory", memory.clone());
    let registry = ConnectorRegistry::new();
    registry.register("lake", Arc::new(Factory));
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory, "default")),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        catalogs,
        Arc::new(registry),
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    let (client, connection) =
        tokio_postgres::connect(&format!("host=127.0.0.1 port={port} user=test"), NoTls)
            .await
            .unwrap();
    tokio::spawn(connection);
    client
}

/// The rows of `sql`, cells joined with `|`.
async fn rows(client: &Client, sql: &str) -> Vec<String> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("NULL"))
                    .collect::<Vec<_>>()
                    .join("|"),
            ),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn one_query_reads_several_versions() {
    let client = connect().await;
    for (sql, expected) in [
        (
            "SELECT * FROM lake.s.t ORDER BY id",
            vec!["1|1", "2|2", "3|3"],
        ),
        (
            "SELECT id, v2 FROM lake.s.t FOR VERSION AS OF 2 ORDER BY id",
            vec!["1|1", "2|2"],
        ),
        // Each scan its own rows, whichever comes first in the plan.
        (
            "SELECT now.id, old.v1 FROM lake.s.t AS now \
             LEFT JOIN lake.s.t FOR VERSION AS OF 1 AS old ON now.id = old.id ORDER BY 1",
            vec!["1|1", "2|NULL", "3|NULL"],
        ),
        (
            "SELECT count(*) FROM lake.s.t FOR VERSION AS OF 2 a, lake.s.t FOR VERSION AS OF 1 b, \
             lake.s.t c",
            vec!["6"],
        ),
        (
            "SELECT id FROM lake.s.t EXCEPT SELECT id FROM lake.s.t FOR VERSION AS OF 'first' \
             ORDER BY id",
            vec!["2", "3"],
        ),
        // Paths of the physical planner that look a scan up themselves:
        // aggregates, filters, limits, scalar subqueries.
        (
            "SELECT count(*), max(id), (SELECT max(id) FROM lake.s.t) \
             FROM lake.s.t FOR VERSION AS OF 2 WHERE v2 > 0",
            vec!["2|2|3"],
        ),
        (
            "SELECT count(*) FROM (SELECT id FROM lake.s.t FOR VERSION AS OF 2 LIMIT 5) x",
            vec!["2"],
        ),
        (
            "WITH old AS (SELECT * FROM lake.s.t FOR VERSION AS OF 1) \
             SELECT count(*) FROM lake.s.t WHERE id NOT IN (SELECT id FROM old)",
            vec!["2"],
        ),
    ] {
        assert_eq!(rows(&client, sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn a_version_is_a_constant_expression() {
    let client = connect().await;
    let count = |version: &str| format!("SELECT count(*) FROM lake.s.t FOR {version}");
    for (version, expected) in [
        ("VERSION AS OF 1 + 1", "2"),
        ("VERSION AS OF 'fir' || 'st'", "1"),
        ("TIMESTAMP AS OF DATE '2026-01-02'", "2"),
        (
            "TIMESTAMP AS OF TIMESTAMP '2026-01-02 23:59:59.999999'",
            "2",
        ),
        (
            "TIMESTAMP AS OF TIMESTAMP '2026-01-02 00:30:00 +01:00'",
            "1",
        ),
        ("TIMESTAMP AS OF DATE '2026-01-01' + INTERVAL '1' DAY", "2"),
        ("TIMESTAMP AS OF date_add('day', 1, DATE '2026-01-01')", "2"),
    ] {
        assert_eq!(
            rows(&client, &count(version)).await,
            [expected],
            "{version}"
        );
    }
    for (version, state, message) in [
        ("VERSION AS OF 9", "22023", "FOR VERSION AS OF 9"),
        ("VERSION AS OF 'it''s'", "22023", "'it''s'"),
        ("VERSION AS OF NULL", "22023", "not NULL"),
        ("VERSION AS OF 1.5", "22023", "takes a snapshot ID"),
        ("VERSION AS OF id", "22023", "not the column id"),
        ("VERSION AS OF (SELECT 1)", "22023", "not a subquery"),
        (
            "TIMESTAMP AS OF '2026-01-02'",
            "22023",
            "takes a DATE or TIMESTAMP",
        ),
        ("TIMESTAMP AS OF DATE '2025-12-31'", "22023", "2025-12-31"),
        (
            "TIMESTAMP AS OF current_date + INTERVAL '2' DAY",
            "22023",
            "not in the past",
        ),
    ] {
        let error = client.simple_query(&count(version)).await.unwrap_err();
        let error = error.as_db_error().unwrap();
        assert_eq!(error.code().code(), state, "{version}: {error}");
        assert!(error.message().contains(message), "{version}: {error}");
    }
}

#[tokio::test]
async fn what_has_no_versions_is_refused() {
    let client = connect().await;
    rows(&client, "CREATE TABLE plain (id BIGINT)").await;
    rows(&client, "CREATE VIEW v AS SELECT * FROM lake.s.t").await;
    for sql in [
        "SELECT * FROM plain FOR VERSION AS OF 1",
        "SELECT * FROM v FOR VERSION AS OF 1",
        "WITH c AS (SELECT 1) SELECT * FROM c FOR VERSION AS OF 1",
    ] {
        let error = client.simple_query(sql).await.unwrap_err();
        let error = error.as_db_error().unwrap();
        assert!(
            error.message().contains("has no versions"),
            "{sql}: {error}"
        );
    }
}

#[tokio::test]
async fn a_view_can_read_a_version() {
    let client = connect().await;
    rows(
        &client,
        "CREATE VIEW old AS SELECT a.id FROM lake.s.t FOR VERSION AS OF 2 AS a \
         JOIN lake.s.t FOR TIMESTAMP AS OF DATE '2026-01-01' AS b ON a.id = b.id",
    )
    .await;
    assert_eq!(rows(&client, "SELECT * FROM old").await, ["1"]);
}

#[tokio::test]
async fn a_version_can_be_a_parameter() {
    let client = connect().await;
    let by_id = client
        .prepare("SELECT count(*) FROM lake.s.t FOR VERSION AS OF $1")
        .await
        .unwrap();
    for id in [1i64, 3, 2] {
        let row = client.query_one(&by_id, &[&id]).await.unwrap();
        assert_eq!(row.get::<_, i64>(0), id);
    }
    let by_time = client
        .prepare("SELECT count(*) FROM lake.s.t FOR TIMESTAMP AS OF $1")
        .await
        .unwrap();
    let at = chrono::NaiveDate::from_ymd_opt(2026, 1, 2)
        .unwrap()
        .and_hms_opt(12, 0, 0)
        .unwrap();
    let row = client.query_one(&by_time, &[&at]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
}
