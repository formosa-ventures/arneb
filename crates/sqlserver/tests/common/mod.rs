//! Helpers of the tests against a real SQL Server loaded with
//! `docker/sqlserver/init`. Each test file uses some of them.
#![allow(dead_code)]

use std::sync::Arc;

use arneb_catalog::{CatalogProvider, TableProvider};
use arneb_common::stream::collect_stream;
use arneb_common::types::{ScalarValue, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{DataSource, ScanContext};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arneb_sqlserver::{SqlServerCatalog, SqlServerConfig};
use arrow::array::RecordBatch;
use tiberius::{AuthMethod, Client, Config};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

/// The connector refuses a password inside its URL, so the test URL's moves
/// to its field. `None` (and a note) without `ARNEB_TEST_SQLSERVER_URL`.
pub fn config() -> Option<SqlServerConfig> {
    let Ok(url) = std::env::var("ARNEB_TEST_SQLSERVER_URL") else {
        eprintln!("ARNEB_TEST_SQLSERVER_URL not set; skipping");
        return None;
    };
    let mut url = url::Url::parse(&url).expect("ARNEB_TEST_SQLSERVER_URL");
    let password = url.password().map(String::from);
    url.set_password(None).unwrap();
    let mut config = SqlServerConfig::new(url);
    config.password = password;
    Some(config)
}

/// The test config, or return from the test.
#[macro_export]
macro_rules! require_sqlserver {
    () => {
        match common::config() {
            Some(config) => config,
            None => return,
        }
    };
}

pub async fn connect(config: SqlServerConfig) -> SqlServerCatalog {
    SqlServerCatalog::connect("ms", config).await.unwrap()
}

pub async fn table(cat: &SqlServerCatalog, schema: &str, name: &str) -> Arc<dyn TableProvider> {
    cat.schema(schema)
        .await
        .unwrap_or_else(|| panic!("schema {schema}"))
        .table(name)
        .await
        .unwrap_or_else(|| panic!("table {name}"))
}

pub async fn source(cat: &SqlServerCatalog, schema: &str, name: &str) -> Arc<dyn DataSource> {
    let t = table(cat, schema, name).await;
    cat.connector_factory()
        .create_data_source(
            &TableReference {
                catalog: Some("ms".into()),
                schema: Some(schema.into()),
                table: name.into(),
            },
            &t.schema(),
            &t.properties(),
        )
        .await
        .unwrap()
}

pub async fn scan_all(ds: &dyn DataSource, ctx: &ScanContext) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    for p in 0..ds.partition_count() {
        out.extend(
            collect_stream(ds.scan(ctx, p).await.unwrap())
                .await
                .unwrap(),
        );
    }
    out
}

/// The whole of a small table as one batch.
pub async fn read(cat: &SqlServerCatalog, name: &str, projection: Vec<usize>) -> RecordBatch {
    let ds = source(cat, "arneb_test", name).await;
    let ctx = ScanContext::default().with_projection(projection);
    let batches = scan_all(ds.as_ref(), &ctx).await;
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

pub fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

pub fn col(index: usize) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: format!("c{index}"),
        span: None,
    }
}

pub fn lit(value: ScalarValue) -> PlanExpr {
    PlanExpr::Literal { value, span: None }
}

pub fn bin(l: PlanExpr, op: BinaryOp, r: PlanExpr) -> PlanExpr {
    PlanExpr::BinaryOp {
        left: Box::new(l),
        op,
        right: Box::new(r),
        span: None,
    }
}

/// A client of the test's own, to look at the server.
pub async fn client(config: &SqlServerConfig) -> Client<Compat<TcpStream>> {
    let url = url::Url::parse(&config.connection_url).unwrap();
    let mut c = Config::new();
    c.host(url.host_str().unwrap());
    c.port(url.port().unwrap());
    c.database(url.path().trim_start_matches('/'));
    c.application_name("arneb-test");
    c.authentication(AuthMethod::sql_server(
        url.username(),
        config.password.as_deref().unwrap(),
    ));
    c.trust_cert();
    let tcp = TcpStream::connect(c.get_addr()).await.unwrap();
    Client::connect(c, tcp.compat_write()).await.unwrap()
}
