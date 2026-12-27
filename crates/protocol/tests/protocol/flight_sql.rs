//! Integration tests against the Flight SQL listener on an ephemeral loopback port.
use arneb_catalog::CatalogManager;
use arneb_common::error::ExecutionError;
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_engine::{Engine, Session};
use arneb_protocol::flight_sql::{FlightQueries, FlightSqlServer, Limits};
use arrow::array::Int32Array;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::{
    Any, CommandPreparedStatementQuery, CommandStatementQuery, ProstMessageExt,
    TicketStatementQuery,
};
use arrow_flight::{CancelFlightInfoRequest, FlightDescriptor, FlightInfo, Ticket};
use futures::TryStreamExt;
use prost::Message;
use std::sync::{Arc, LazyLock};
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic::{Code, Status};

mod cross_protocol;
mod lifecycle;
mod listener;
mod metadata;
mod output;
mod parameters;
mod profile;

const SQL: &str = "SELECT 1 AS n";

static SAMPLE_BATCH: LazyLock<RecordBatch> = LazyLock::new(|| {
    RecordBatch::try_from_iter([("n", Arc::new(arrow::array::Int64Array::from(vec![1])) as _)])
        .unwrap()
});

struct FlightSqlFixture {
    engine: Engine,
}

fn engine() -> Engine {
    let columns = vec![arneb_common::types::ColumnInfo {
        name: "n".into(),
        data_type: arneb_common::types::DataType::Int32,
        nullable: false,
    }];
    let schema = Arc::new(MemorySchema::new());
    let batches = [0..0, 0..6000, 6000..12000]
        .into_iter()
        .map(|range: std::ops::Range<i32>| {
            RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from_iter_values(range)) as _)])
                .unwrap()
        })
        .collect();

    let table = Arc::new(MemoryTable::new(columns, batches));
    schema.register_table("numbers", table.clone());
    schema.register_table("secret", table);

    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let catalogs = Arc::new(CatalogManager::new("arneb", "default"));
    catalogs.register_catalog("arneb", catalog.clone());

    let connectors = Arc::new(ConnectorRegistry::new());
    connectors.register(
        "arneb",
        Arc::new(MemoryConnectorFactory::new(catalog, "default")),
    );

    let rules = arneb_catalog::AccessRules::from_json(
        r#"{
        "catalogs":[{"allow":"read-only"}],
        "tables":[{"user":"reader|anonymous","table":"numbers","privileges":["SELECT"]}],
        "queries":[{"user":"reader|anonymous","allow":["execute"]}]
    }"#,
    )
    .unwrap();
    Engine::builder(catalogs, connectors)
        .access_rules(arneb_catalog::RulesHandle::new(Some(Arc::new(rules))))
        .build()
}

async fn serve() -> (u16, FlightSqlFixture) {
    serve_engine(engine()).await
}

async fn serve_engine(engine: Engine) -> (u16, FlightSqlFixture) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let service = FlightSqlServer::from_engine(&engine, None);
    let state = FlightSqlFixture { engine };

    tokio::spawn(async move {
        service
            .serve(listener, None, futures::future::pending())
            .await
            .unwrap();
    });
    (port, state)
}

async fn connect() -> Channel {
    let (port, _) = serve().await;
    connect_to(port).await
}

async fn connect_to(port: u16) -> Channel {
    Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

fn allow_only_secret(engine: &Engine) {
    let rules = arneb_catalog::AccessRules::from_json(
        r#"{
        "catalogs":[{"allow":"read-only"}],
        "tables":[{"table":"secret","privileges":["SELECT"]}],
        "queries":[{"allow":["execute"]}]
    }"#,
    )
    .unwrap();

    engine.access_rules().replace(Some(Arc::new(rules)));
}

async fn read_stream_error(
    client: &mut FlightSqlServiceClient<Channel>,
    info: FlightInfo,
) -> Status {
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let mut stream = client
        .inner_mut()
        .do_get(ticket)
        .await
        .unwrap()
        .into_inner();

    loop {
        match stream.message().await {
            Ok(Some(_)) => continue,
            Ok(None) => panic!("error stream ended successfully"),
            Err(status) => return status,
        }
    }
}

async fn read_batches(
    client: &mut FlightSqlServiceClient<Channel>,
    mut info: FlightInfo,
) -> Vec<RecordBatch> {
    assert_eq!(info.endpoint.len(), 1);
    let ticket = info.endpoint.pop().unwrap().ticket.unwrap();
    let expected = info.try_decode_schema().unwrap();

    let mut stream = client.do_get(ticket).await.unwrap();
    let batches = (&mut stream).try_collect().await.unwrap();

    assert_eq!(stream.schema().map(AsRef::as_ref), Some(&expected));
    batches
}

#[tokio::test]
async fn schema_and_statement_over_grpc() {
    let mut client = FlightSqlServiceClient::new(connect().await);
    let descriptor = |sql: &str| {
        FlightDescriptor::new_cmd(
            CommandStatementQuery {
                query: sql.to_string(),
                transaction_id: None,
            }
            .as_any()
            .encode_to_vec(),
        )
    };

    let schema = Schema::try_from(
        client
            .inner_mut()
            .get_schema(descriptor(SQL))
            .await
            .unwrap()
            .into_inner(),
    )
    .unwrap();
    assert_eq!(schema, *SAMPLE_BATCH.schema());

    let info = client.execute(SQL.into(), None).await.unwrap();

    assert_eq!(info.clone().try_decode_schema().unwrap(), schema);
    assert_eq!(
        read_batches(&mut client, info).await,
        std::slice::from_ref(&*SAMPLE_BATCH)
    );

    for invalid in [
        descriptor("SELECT 2; SELECT 3"),
        FlightDescriptor::new_cmd(vec![0xff]),
    ] {
        let err = client.inner_mut().get_schema(invalid).await.unwrap_err();

        assert_eq!(err.code(), Code::InvalidArgument);
    }

    let err = client
        .execute("SELECT 2; SELECT 3".into(), None)
        .await
        .unwrap_err();
    assert_eq!(Status::from(err).code(), Code::InvalidArgument);
}

#[tokio::test]
async fn empty_reads_preserve_the_planned_schema() {
    let engine = engine();
    let mut client = FlightSqlServiceClient::new(connect().await);

    for (sql, names) in [
        (
            "SELECT 1 AS a, 2 AS b, 3 AS c WHERE false",
            &["a", "b", "c"][..],
        ),
        (
            "SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d LIMIT 0",
            &["a", "b", "c", "d"][..],
        ),
    ] {
        let query = engine
            .plan_read_query(&Session::new("anonymous"), sql)
            .await
            .unwrap();
        let expected = query.schema().clone();

        assert_eq!(expected.fields().len(), names.len());

        for (field, name) in expected.fields().iter().zip(names) {
            assert_eq!(field.name(), name);
            assert_eq!(field.data_type(), &arrow::datatypes::DataType::Int64);
        }

        let mut batches = query.execute().await.unwrap();

        while let Some(batch) = batches.try_next().await.unwrap() {
            assert_eq!(batch.schema_ref(), &expected);
            assert_eq!(batch.num_rows(), 0);
        }

        let cmd = CommandStatementQuery {
            query: sql.into(),
            transaction_id: None,
        };
        let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
        let schema = Schema::try_from(
            client
                .inner_mut()
                .get_schema(descriptor)
                .await
                .unwrap()
                .into_inner(),
        )
        .unwrap();
        assert_eq!(&schema, expected.as_ref());

        let mut prepared = client.prepare(sql.into(), None).await.unwrap();

        assert_eq!(prepared.dataset_schema().unwrap(), &schema);

        for info in [
            client.execute(sql.into(), None).await.unwrap(),
            prepared.execute().await.unwrap(),
        ] {
            assert_eq!(info.clone().try_decode_schema().unwrap(), schema);
            let ticket = info.endpoint[0].ticket.clone().unwrap();
            let mut frames = client
                .inner_mut()
                .do_get(ticket)
                .await
                .unwrap()
                .into_inner();
            let frame = frames.message().await.unwrap().unwrap();

            assert_eq!(Schema::try_from(&frame).unwrap(), schema);
            assert!(frames.message().await.unwrap().is_none());
        }

        prepared.close().await.unwrap();
    }
}

#[tokio::test]
async fn prepared_statement_can_be_reused_until_closed() {
    let mut client = FlightSqlServiceClient::new(connect().await);
    let mut stmt = client.prepare(SQL.into(), None).await.unwrap();

    assert_eq!(
        stmt.dataset_schema().unwrap(),
        SAMPLE_BATCH.schema_ref().as_ref()
    );
    assert_eq!(stmt.parameter_schema().unwrap(), &Schema::empty());

    let first = stmt.execute().await.unwrap();
    let descriptor = first.flight_descriptor.clone().unwrap();
    let schema = client
        .inner_mut()
        .get_schema(descriptor.clone())
        .await
        .unwrap();
    let expected = std::slice::from_ref(&*SAMPLE_BATCH);

    assert_eq!(
        Schema::try_from(schema.into_inner()).unwrap(),
        *SAMPLE_BATCH.schema()
    );
    assert_eq!(read_batches(&mut client, first).await, expected);

    let second = stmt.execute().await.unwrap();

    assert_eq!(read_batches(&mut client, second).await, expected);

    stmt.clone().close().await.unwrap();

    let err = client.inner_mut().get_schema(descriptor).await.unwrap_err();

    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(
        Status::from(stmt.execute().await.unwrap_err()).code(),
        Code::NotFound
    );
    assert_eq!(
        Status::from(stmt.close().await.unwrap_err()).code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn unknown_ticket_and_prepared_handle_are_rejected() {
    let mut client = FlightSqlServiceClient::new(connect().await);
    let stmt = client.prepare(SQL.into(), None).await.unwrap();

    let invalid = CommandPreparedStatementQuery {
        prepared_statement_handle: b"unknown".as_slice().into(),
    };
    let desc = FlightDescriptor::new_cmd(invalid.as_any().encode_to_vec());
    let err = client
        .inner_mut()
        .get_schema(desc.clone())
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::NotFound);

    let err = client.inner_mut().get_flight_info(desc).await.unwrap_err();

    assert_eq!(err.code(), Code::NotFound);

    let invalid = TicketStatementQuery {
        statement_handle: b"unknown".as_slice().into(),
    };
    let ticket = Ticket::new(invalid.as_any().encode_to_vec());
    let err = client.inner_mut().do_get(ticket).await.unwrap_err();

    assert_eq!(err.code(), Code::NotFound);

    stmt.close().await.unwrap();
}

#[tokio::test]
async fn catalogs_are_discoverable() {
    let mut client = FlightSqlServiceClient::new(connect().await);
    let info = client.get_catalogs().await.unwrap();
    let batches = read_batches(&mut client, info).await;

    assert_eq!(batches.len(), 1);
    let catalogs = batches[0].column_by_name("catalog_name").unwrap();

    assert_eq!(
        catalogs.as_ref(),
        &arrow::array::StringArray::from(vec!["arneb"])
    );
}

#[tokio::test]
async fn local_batches_keep_the_planned_schema_and_only_the_sql_limit() {
    let mut client = FlightSqlServiceClient::new(connect().await);

    for (suffix, expected) in [("", 12000), (" LIMIT 7", 7), (" WHERE false", 0)] {
        let sql = format!("SELECT n FROM numbers{suffix}");
        let cmd = CommandStatementQuery {
            query: sql.clone(),
            transaction_id: None,
        };
        let desc = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
        let schema = Schema::try_from(
            client
                .inner_mut()
                .get_schema(desc)
                .await
                .unwrap()
                .into_inner(),
        )
        .unwrap();

        let info = client.execute(sql, None).await.unwrap();

        assert_eq!(info.clone().try_decode_schema().unwrap(), schema);
        let batches = read_batches(&mut client, info).await;

        if suffix.is_empty() {
            assert!(batches.len() >= 2);
            assert!(expected > arneb_protocol::agent::AgentLimits::default().max_rows);
        }

        let mut values = Vec::new();

        for batch in batches {
            assert_eq!(batch.schema_ref().as_ref(), &schema);
            let arr = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            values.extend_from_slice(arr.values());
        }

        values.sort_unstable();
        assert_eq!(values.len(), expected);

        if suffix.is_empty() {
            assert!(values.into_iter().eq(0..12000));
        }
    }
}

#[tokio::test]
async fn local_query_preserves_arrow_types_and_char_padding() {
    use arrow::array::{Array, Decimal128Array, StringArray, TimestampMicrosecondArray};
    let mut client = FlightSqlServiceClient::new(connect().await);
    let sql = "SELECT CAST('x' AS CHAR(3)) AS c, CAST(12.34 AS DECIMAL(8,2)) AS d,
                      CAST(NULL AS BIGINT) AS missing, TIMESTAMP '1970-01-01 00:00:01.234567' AS t";

    let info = client.execute(sql.into(), None).await.unwrap();
    let schema = info.clone().try_decode_schema().unwrap();
    let rows = read_batches(&mut client, info).await;
    let batch = &rows[0];

    assert_eq!(batch.schema_ref().as_ref(), &schema);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "x  "
    );
    assert_eq!(
        schema.field(1).data_type(),
        &arrow::datatypes::DataType::Decimal128(8, 2)
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        1234
    );

    assert!(schema.field(2).is_nullable() && batch.column(2).is_null(0));
    assert_eq!(
        batch.column(3).as_ref(),
        &TimestampMicrosecondArray::from(vec![1_234_567])
    );
}

#[tokio::test]
async fn json_columns_go_as_text() {
    use arrow::array::StringArray;
    let mut client = FlightSqlServiceClient::new(connect().await);
    let sql = r#"SELECT json_extract('{"a": {"b": 1}}', '$.a') AS j"#;

    let info = client.execute(sql.into(), None).await.unwrap();
    let schema = info.clone().try_decode_schema().unwrap();
    let rows = read_batches(&mut client, info).await;

    assert_eq!(rows[0].schema_ref().as_ref(), &schema);
    assert_eq!(
        rows[0].column(0).as_ref(),
        &StringArray::from(vec![r#"{"b":1}"#])
    );
}

#[tokio::test]
async fn file_access_requires_an_allowlisted_session_even_when_enabled() {
    let resolver = arneb_connectors::files::FilesResolver::new(Arc::new(
        arneb_connectors::storage::StorageRegistry::with_config(Default::default()),
    ));
    let catalogs = CatalogManager::new("arneb", "default")
        .with_file_resolver(Arc::new(resolver), Some(vec!["other".into()]));

    let engine = Engine::builder(Arc::new(catalogs), Arc::new(ConnectorRegistry::new())).build();
    let err = engine
        .plan_read_query(
            &Session::new("reader"),
            "SELECT * FROM read_csv('blocked.csv')",
        )
        .await
        .err()
        .unwrap();

    assert_eq!(err.sqlstate(), "42501", "{err}");
    assert!(err.to_string().contains("reader"), "{err}");
}

#[tokio::test]
async fn planning_checks_access_without_running_the_statement() {
    use arneb_common::error::{ArnebError, ExecutionError, ParseError, PlanError};

    let engine = engine();
    let session = Session::new("reader");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("out.csv");
    let copy = format!("COPY (SELECT 1) TO '{}'", file.display());

    for sql in [
        "DROP TABLE numbers",
        "DELETE FROM numbers",
        "INSERT INTO numbers VALUES (1)",
        &copy,
    ] {
        let err = engine.plan_read_query(&session, sql).await.err().unwrap();

        assert!(
            matches!(&err, ArnebError::Parse(ParseError::UnsupportedFeature(msg)) if msg == "expected a read-only query"),
            "{sql}: {err}"
        );
    }

    assert!(!file.exists());

    let err = engine
        .plan_read_query(&session, "SELECT 1; SELECT 2")
        .await
        .err()
        .unwrap();

    assert!(
        matches!(&err, ArnebError::Parse(ParseError::UnsupportedFeature(msg)) if msg == "multiple statements"),
        "{err}"
    );

    let err = engine
        .plan_read_query(&session, "SELECT * FROM read_csv('unavailable.csv')")
        .await
        .err()
        .unwrap();

    assert!(
        matches!(&err, ArnebError::Plan(PlanError::Files(msg)) if msg.contains("turned off")),
        "{err}"
    );

    for sql in [
        "SELECT * FROM secret",
        "WITH s AS (SELECT * FROM secret) SELECT * FROM s",
    ] {
        let err = engine.plan_read_query(&session, sql).await.err().unwrap();

        assert_eq!(err.sqlstate(), "42501", "{err}");
    }

    let plan = engine
        .plan_read_query(&session, "SELECT (SELECT n FROM numbers) AS v")
        .await
        .unwrap();
    assert_eq!(plan.schema().field(0).name(), "v");

    // The scalar subquery has too many rows. Only execution can detect that.
    let err = plan.execute().await.err().unwrap();

    assert!(
        matches!(&err, ArnebError::Execution(ExecutionError::InvalidOperation(msg)) if msg.contains("at most one row")),
        "{err}"
    );
}

#[tokio::test]
async fn local_query_enforces_memory_limit_and_recovers() {
    let engine = engine().to_builder().query_memory_limit(Some(1024)).build();
    let session = Session::new("reader");
    let run = |sql: &'static str| async {
        let query = engine.plan_read_query(&session, sql).await?;
        query.execute().await?.try_collect::<Vec<_>>().await
    };

    let err = run("SELECT array_agg(n) FROM numbers").await.unwrap_err();

    assert_eq!(err.sqlstate(), "53200", "{err}");
    assert_eq!(
        run(SQL).await.unwrap(),
        std::slice::from_ref(&*SAMPLE_BATCH)
    );
}

fn test_auth() -> arneb_protocol::BasicAuthenticator {
    let users = arneb_protocol::UserCredentials::new(["reader", "other"].map(|name: &str| {
        (
            name.to_owned(),
            arneb_protocol::ScramVerifier::generate("test-password").unwrap(),
        )
    }))
    .unwrap();
    arneb_protocol::BasicAuthenticator::new(Arc::new(users)).unwrap()
}

async fn serve_tls(pki: &crate::support::TestPki) -> (u16, FlightSqlFixture) {
    serve_tls_with_auth(pki, test_auth()).await
}

async fn serve_tls_with_auth(
    pki: &crate::support::TestPki,
    auth: arneb_protocol::BasicAuthenticator,
) -> (u16, FlightSqlFixture) {
    let tls = arneb_protocol::ServerTls::load(&pki.cert_path, &pki.key_path).unwrap();
    let engine = engine();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let service = FlightSqlServer::from_engine(&engine, Some(auth));
    let state = FlightSqlFixture { engine };

    tokio::spawn(async move {
        service
            .serve(listener, Some(&tls), futures::future::pending())
            .await
            .unwrap();
    });
    (port, state)
}

async fn run_driver(cmd: &mut tokio::process::Command, one_row_reads: usize) {
    let pki = crate::support::TestPki::new();
    let ca = pki.dir.join("ca.pem");
    std::fs::write(&ca, &pki.ca_pem).unwrap();

    for secure in [false, true] {
        let (port, state) = if secure {
            serve_tls(&pki).await
        } else {
            serve().await
        };

        let mut process = tokio::process::Command::new(cmd.as_std().get_program());
        process.args(cmd.as_std().get_args());

        if secure {
            process.env("ARNEB_TEST_FLIGHT_CA", &ca);
        } else {
            process.env_remove("ARNEB_TEST_FLIGHT_CA");
        }

        let status = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            process.arg(port.to_string()).kill_on_drop(true).status(),
        )
        .await
        .expect("driver timed out")
        .expect("start driver");
        assert!(status.success(), "driver exited with {status}");

        let history = state.engine.query_tracker().list_queries(None);

        assert_eq!(history.len(), one_row_reads + 2);
        assert_eq!(
            history
                .iter()
                .filter(|q: &&arneb_scheduler::QueryInfo| q.rows == Some(0))
                .count(),
            2
        );
        assert_eq!(
            history
                .iter()
                .filter(|q: &&arneb_scheduler::QueryInfo| q.rows == Some(1))
                .count(),
            one_row_reads
        );

        for query in history {
            assert_eq!(query.source, "flight_sql");
            assert_eq!(query.state, arneb_scheduler::QueryState::Finished);
            assert_eq!(
                query.user.as_deref(),
                Some(if secure { "reader" } else { "anonymous" })
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires Python ADBC, see openspec/changes/flight-sql/design.md"]
async fn python_adbc() {
    let python =
        std::env::var_os("ARNEB_FLIGHT_SQL_TEST_PYTHON").unwrap_or_else(|| "python3".into());
    run_driver(
        tokio::process::Command::new(python).arg("tests/protocol/flight_sql/adbc.py"),
        20,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires Flight SQL JDBC, see openspec/changes/flight-sql/design.md"]
async fn java_jdbc() {
    let jar = std::env::var_os("ARNEB_FLIGHT_SQL_TEST_JDBC_JAR")
        .expect("set ARNEB_FLIGHT_SQL_TEST_JDBC_JAR to an absolute path");
    run_driver(
        tokio::process::Command::new("java")
            .args(["--add-opens=java.base/java.nio=ALL-UNNAMED", "-cp"])
            .arg(jar)
            .arg("tests/protocol/flight_sql/Jdbc.java"),
        7,
    )
    .await;
}
