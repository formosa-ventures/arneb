use super::*;
use arrow::array::{Int64Array, StringArray};

#[tokio::test]
async fn bind_and_rebind_without_recording_values() {
    let (port, fixture) = serve().await;
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);

    let mut stmt = client
        .prepare("SELECT n FROM numbers WHERE n = ? /* ? */".into(), None)
        .await
        .unwrap();
    assert_eq!(stmt.parameter_schema().unwrap().fields().len(), 1);
    assert_eq!(
        Status::from(stmt.execute().await.unwrap_err()).code(),
        Code::FailedPrecondition
    );

    for n in [9997, 9998] {
        stmt.set_parameters(
            RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![n])) as _)]).unwrap(),
        )
        .unwrap();
        let info = stmt.execute().await.unwrap();
        let batches = read_batches(&mut client, info).await;
        assert_eq!(
            batches[0].column(0).as_ref(),
            &Int32Array::from(vec![n as i32])
        );
    }
    assert!(fixture.engine.memory_pool().reserved() > 0);

    stmt.set_parameters(
        RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![1, 2])) as _)]).unwrap(),
    )
    .unwrap();
    assert_eq!(
        Status::from(stmt.execute().await.unwrap_err()).code(),
        Code::InvalidArgument
    );
    assert_eq!(fixture.engine.memory_pool().reserved(), 0);

    stmt.set_parameters(
        RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![1])) as _)]).unwrap(),
    )
    .unwrap();
    let info = stmt.execute().await.unwrap();
    stmt.close().await.unwrap();
    assert!(fixture.engine.memory_pool().reserved() > 0);

    let batches = read_batches(&mut client, info).await;
    assert_eq!(batches[0].column(0).as_ref(), &Int32Array::from(vec![1]));
    assert_eq!(fixture.engine.memory_pool().reserved(), 0);

    for query in fixture.engine.query_tracker().list_queries(None) {
        assert!(query.sql.contains("$1"));
        assert!(!query.sql.contains("999"));
    }
}

#[tokio::test]
async fn text_null_and_wrong_parameter_counts() {
    let mut client = FlightSqlServiceClient::new(connect().await);
    let mut stmt = client
        .prepare("SELECT CAST($1 AS VARCHAR) AS v, '?' AS q".into(), None)
        .await
        .unwrap();

    for value in [Some("X' AND ? -- $1"), None] {
        stmt.set_parameters(
            RecordBatch::try_from_iter([("v", Arc::new(StringArray::from(vec![value])) as _)])
                .unwrap(),
        )
        .unwrap();
        let info = stmt.execute().await.unwrap();
        let batches = read_batches(&mut client, info).await;
        assert_eq!(
            batches[0].column(0).as_ref(),
            &StringArray::from(vec![value])
        );
        assert_eq!(batches[0].column(1).as_ref(), &StringArray::from(vec!["?"]));
    }

    stmt.set_parameters(
        RecordBatch::try_from_iter([
            ("a", Arc::new(Int32Array::from(vec![1])) as _),
            ("b", Arc::new(Int32Array::from(vec![2])) as _),
        ])
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        Status::from(stmt.execute().await.unwrap_err()).code(),
        Code::InvalidArgument
    );
    stmt.close().await.unwrap();
}

#[tokio::test]
async fn parameter_types_use_the_planners_one_based_indices() {
    let query = engine()
        .plan_read_query(
            &Session::new("reader"),
            "SELECT n FROM numbers WHERE n = $1",
        )
        .await
        .unwrap();

    assert_eq!(
        query.parameter_type(1),
        Some(arrow::datatypes::DataType::Int32)
    );
    assert_eq!(query.parameter_type(0), None);
    assert_eq!(query.parameter_type(2), None);
}
