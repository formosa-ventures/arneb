//! Helpers of the tests against a real Oracle loaded with
//! `docker/oracle/init`. Each test file uses some of them.
#![allow(dead_code)]

use std::sync::Arc;

use arneb_catalog::{CatalogProvider, TableProvider};
use arneb_common::stream::collect_stream;
use arneb_common::types::{ScalarValue, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{DataSource, ScanContext};
use arneb_oracle::{OracleCatalog, OracleConfig};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::RecordBatch;
use oracledb::Connection;

/// The connector refuses a password inside its URL, so the test URL's moves
/// to its field. `None` (and a note) without `ARNEB_TEST_ORACLE_URL`.
pub fn config() -> Option<OracleConfig> {
    let Ok(url) = std::env::var("ARNEB_TEST_ORACLE_URL") else {
        eprintln!("ARNEB_TEST_ORACLE_URL not set; skipping");
        return None;
    };
    let mut url = url::Url::parse(&url).expect("ARNEB_TEST_ORACLE_URL");
    let password = url.password().map(String::from);
    url.set_password(None).unwrap();
    let mut config = OracleConfig::new(url);
    config.password = password;
    Some(config)
}

/// The test config, or return from the test.
#[macro_export]
macro_rules! require_oracle {
    () => {
        match common::config() {
            Some(config) => config,
            None => return,
        }
    };
}

pub async fn connect(config: OracleConfig) -> OracleCatalog {
    OracleCatalog::connect("ora", config).await.unwrap()
}

pub async fn table(cat: &OracleCatalog, schema: &str, name: &str) -> Arc<dyn TableProvider> {
    cat.schema(schema)
        .await
        .unwrap_or_else(|| panic!("schema {schema}"))
        .table(name)
        .await
        .unwrap_or_else(|| panic!("table {name}"))
}

pub async fn source(cat: &OracleCatalog, schema: &str, name: &str) -> Arc<dyn DataSource> {
    let t = table(cat, schema, name).await;
    cat.connector_factory()
        .create_data_source(
            &TableReference {
                catalog: Some("ora".into()),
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
pub async fn read(cat: &OracleCatalog, name: &str, projection: Vec<usize>) -> RecordBatch {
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

/// A connection of the test's own, to look at the server. It blocks.
pub fn client(config: &OracleConfig) -> Connection {
    let url = url::Url::parse(&config.connection_url).unwrap();
    let (host, port) = (url.host_str().unwrap(), url.port().unwrap());
    let config = oracledb::Config::default()
        .set_credentials(url.username(), config.password.as_deref().unwrap())
        .set_connect_string(&format!("{host}:{port}{}", url.path()))
        .unwrap();
    oracledb::connect(config).unwrap()
}
