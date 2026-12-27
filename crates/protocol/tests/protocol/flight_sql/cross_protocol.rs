//! Compare both listeners against the same catalog, rules and query resources.
use super::*;
use arneb_protocol::{ProtocolConfig, ProtocolServer};
use arneb_scheduler::{AdmissionController, QueryState};
use arrow::array::AsArray;
use arrow::datatypes::{DataType, Int32Type, Int64Type};
use tokio_postgres::types::Type;

async fn clients(engine: &Engine) -> (tokio_postgres::Client, FlightSqlServiceClient<Channel>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server = ProtocolServer::from_engine(
        ProtocolConfig {
            bind_address: address.to_string(),
        },
        engine,
    );

    tokio::spawn(async move { server.serve(listener).await.unwrap() });
    let pg = crate::support::pg_connect(address.port(), "user=anonymous").await;

    let (port, _) = serve_engine(engine.clone()).await;
    let channel = connect_to(port).await;

    (pg, FlightSqlServiceClient::new(channel))
}

fn assert_single_value(batches: &[RecordBatch], expected: i64, sql: &str) {
    let values = batches
        .iter()
        .flat_map(|batch: &RecordBatch| batch.column(0).as_primitive::<Int64Type>().iter());

    assert!(
        values.eq([Some(expected)]),
        "{sql}: expected one row with {expected}"
    );
}

async fn assert_count(
    pg: &tokio_postgres::Client,
    flight: &mut FlightSqlServiceClient<Channel>,
    sql: &str,
    expected: i64,
) {
    let row = pg.query_one(sql, &[]).await.unwrap();

    assert_eq!(row.get::<_, i64>(0), expected, "{sql}");

    let info = flight.execute(sql.to_owned(), None).await.unwrap();
    let batches = read_batches(flight, info).await;

    assert_single_value(&batches, expected, sql);
}

#[tokio::test]
async fn ordered_nullable_rows_and_empty_results_keep_the_same_schema() {
    let engine = engine();
    let (pg, mut flight) = clients(&engine).await;

    // The two nonempty input batches meet at n = 6000.
    for limit in [0, 12000] {
        let sql =
            format!("SELECT n, NULLIF(n, 6000) AS v FROM numbers WHERE n < {limit} ORDER BY n");

        let statement = pg.prepare(&sql).await.unwrap();
        let info = flight.execute(sql, None).await.unwrap();
        let schema = info.clone().try_decode_schema().unwrap();

        assert_eq!(statement.columns().len(), 2);
        assert_eq!(schema.fields().len(), 2);

        for (i, name) in ["n", "v"].into_iter().enumerate() {
            let column = &statement.columns()[i];

            assert_eq!(column.name(), name);
            assert_eq!(column.type_(), &Type::INT4);
            assert_eq!(schema.field(i).name(), name);
            assert_eq!(schema.field(i).data_type(), &DataType::Int32);
        }

        let rows = pg.query(&statement, &[]).await.unwrap();
        let batches = read_batches(&mut flight, info).await;

        assert_eq!(rows.len(), limit);

        for column in 0..2 {
            let pg_values = rows
                .iter()
                .map(|row: &tokio_postgres::Row| row.get::<_, Option<i32>>(column));
            let flight_values = batches.iter().flat_map(|batch: &RecordBatch| {
                batch.column(column).as_primitive::<Int32Type>().iter()
            });

            assert!(
                pg_values.eq(flight_values),
                "column {column}, limit {limit}"
            );
        }

        if limit > 0 {
            assert_eq!(rows[6000].get::<_, i32>(0), 6000);
            assert_eq!(rows[6000].get::<_, Option<i32>>(1), None);
        }
    }
}

#[tokio::test]
async fn rules_reload_changes_metadata_and_existing_prepared_reads() {
    let engine = engine();
    let (pg, mut flight) = clients(&engine).await;

    let sql = "SELECT count(*) FROM numbers";
    let numbers_count =
        "SELECT count(*) FROM information_schema.tables WHERE table_name = 'numbers'";
    let secret_count = "SELECT count(*) FROM information_schema.tables WHERE table_name = 'secret'";

    assert_count(&pg, &mut flight, numbers_count, 1).await;
    assert_count(&pg, &mut flight, secret_count, 0).await;

    let statement = pg.prepare(sql).await.unwrap();
    let mut prepared = flight.prepare(sql.into(), None).await.unwrap();

    allow_only_secret(&engine);

    assert_count(&pg, &mut flight, numbers_count, 0).await;
    assert_count(&pg, &mut flight, secret_count, 1).await;

    let error = pg.query_one(&statement, &[]).await.unwrap_err();

    assert_eq!(error.code().unwrap().code(), "42501");

    let status = Status::from(prepared.execute().await.unwrap_err());

    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(status.metadata().get("x-arneb-sqlstate").unwrap(), "42501");

    engine.access_rules().replace(None);

    let row = pg.query_one(&statement, &[]).await.unwrap();

    assert_eq!(row.get::<_, i64>(0), 12000);

    let info = prepared.execute().await.unwrap();
    let batches = read_batches(&mut flight, info).await;

    assert_single_value(&batches, 12000, sql);

    prepared.close().await.unwrap();
}

#[tokio::test]
async fn planning_and_execution_errors_preserve_sqlstate_and_connections() {
    let engine = engine();
    engine.access_rules().replace(None);

    let (pg, mut flight) = clients(&engine).await;

    for (sql, state, code) in [
        ("SELECT * FROM missing", "42P01", Code::NotFound),
        ("SELECT 42 / 0", "22012", Code::InvalidArgument),
    ] {
        let error = pg.simple_query(sql).await.unwrap_err();

        assert_eq!(error.code().unwrap().code(), state, "{sql}");

        let status = match flight.execute(sql.into(), None).await {
            Err(error) => Status::from(error),
            Ok(info) => read_stream_error(&mut flight, info).await,
        };

        assert_eq!(status.code(), code, "{sql}");
        assert_eq!(
            status.metadata().get("x-arneb-sqlstate").unwrap(),
            state,
            "{sql}"
        );

        assert_count(&pg, &mut flight, "SELECT count(*) FROM numbers", 12000).await;
    }
}

#[tokio::test]
async fn exhausted_memory_releases_the_shared_slot_and_records_both_failures() {
    let admission = AdmissionController::new(1, 0);
    let engine = engine()
        .to_builder()
        .admission(Some(admission.clone()))
        .query_memory_limit(Some(1024))
        .build();

    let (pg, mut flight) = clients(&engine).await;
    let sql = "SELECT array_agg(n) FROM numbers";

    let error = pg.simple_query(sql).await.unwrap_err();

    assert_eq!(error.code().unwrap().code(), "53200");
    assert_eq!(engine.memory_pool().reserved(), 0);
    assert_eq!(admission.snapshot().running, 0);

    let info = flight.execute(sql.into(), None).await.unwrap();
    let status = read_stream_error(&mut flight, info).await;

    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(status.metadata().get("x-arneb-sqlstate").unwrap(), "53200");

    let tracker = engine.query_tracker();
    let failed = tracker.list_queries(Some(QueryState::Failed));

    assert_eq!(failed.len(), 2);

    for source in ["pgwire", "flight_sql"] {
        assert!(failed
            .iter()
            .any(|q: &arneb_scheduler::QueryInfo| q.source == source && q.sql == sql));
    }

    assert_eq!(tracker.active_count(), 0);

    // The stream receives the error before the producer drops its resources.
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while engine.memory_pool().reserved() != 0 || admission.snapshot().running != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_: tokio::time::error::Elapsed| {
        panic!(
            "resources still held: {} bytes, {} running",
            engine.memory_pool().reserved(),
            admission.snapshot().running
        )
    });

    assert_count(&pg, &mut flight, SQL, 1).await;
}
