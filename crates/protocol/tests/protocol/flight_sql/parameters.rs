use super::*;
use arrow::array::{Int64Array, StringArray};

#[tokio::test]
async fn round_precision_takes_priority_over_a_text_cast_in_either_order() {
    use arrow::array::BooleanArray;
    use arrow::datatypes::DataType;

    let mut client = FlightSqlServiceClient::new(connect().await);

    for (sql, rounded) in [
        ("SELECT CAST($1 AS VARCHAR), ROUND(1.2345, $1) = 1.23", 1),
        ("SELECT ROUND(1.2345, $1) = 1.23, CAST($1 AS VARCHAR)", 0),
    ] {
        let mut statement = client.prepare(sql.into(), None).await.unwrap();
        let schema = statement.parameter_schema().unwrap();

        assert_eq!(schema.field(0).data_type(), &DataType::Int64, "{sql}");

        let input =
            RecordBatch::try_from_iter([("digits", Arc::new(Int64Array::from(vec![2])) as _)])
                .unwrap();
        statement.set_parameters(input).unwrap();

        let info = statement.execute().await.unwrap();
        let batches = read_batches(&mut client, info).await;

        assert_eq!(
            batches[0].column(rounded).as_ref(),
            &BooleanArray::from(vec![true])
        );
        assert_eq!(
            batches[0].column(1 - rounded).as_ref(),
            &StringArray::from(vec!["2"])
        );

        statement.close().await.unwrap();
    }
}

#[tokio::test]
async fn typed_uploads_determine_numeric_order_and_arithmetic_on_each_bind() {
    use arrow::array::{ArrayRef, BooleanArray, Float64Array};

    let mut client = FlightSqlServiceClient::new(connect().await);
    let mut statement = client
        .prepare("SELECT $1 < $2 AS smaller, $1 + $2 AS total".into(), None)
        .await
        .unwrap();

    let integers = |n: i64| Arc::new(Int64Array::from(vec![n])) as ArrayRef;
    let doubles = |n: f64| Arc::new(Float64Array::from(vec![n])) as ArrayRef;

    for (left, right, total) in [
        (integers(2), integers(10), integers(12)),
        (doubles(3.5), integers(10), doubles(13.5)),
        (
            integers(2),
            integers(9_007_199_254_740_993),
            integers(9_007_199_254_740_995),
        ),
    ] {
        let input = RecordBatch::try_from_iter([("x", left), ("y", right)]).unwrap();
        statement.set_parameters(input).unwrap();

        let info = statement.execute().await.unwrap();
        let schema = info.clone().try_decode_schema().unwrap();
        let batches = read_batches(&mut client, info).await;

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].schema().as_ref(), &schema);
        assert_eq!(
            batches[0].column(0).as_ref(),
            &BooleanArray::from(vec![true])
        );
        assert_eq!(batches[0].column(1).as_ref(), total.as_ref());
    }

    statement.close().await.unwrap();
}

#[tokio::test]
async fn defaulted_comparison_uses_the_current_upload_type() {
    use arrow::array::{ArrayRef, BooleanArray, NullArray};

    let mut client = FlightSqlServiceClient::new(connect().await);
    let mut statement = client
        .prepare("SELECT ? < ? AS smaller".into(), None)
        .await
        .unwrap();

    let number = |n: i64| Arc::new(Int64Array::from(vec![n])) as ArrayRef;
    let text = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;

    for (left, right, expected) in [
        (number(2), number(10), Some(true)),
        (text("2"), text("10"), Some(false)),
        (Arc::new(NullArray::new(1)) as ArrayRef, number(10), None),
    ] {
        let input = RecordBatch::try_from_iter([("x", left), ("y", right)]).unwrap();
        statement.set_parameters(input).unwrap();

        let info = statement.execute().await.unwrap();
        let batches = read_batches(&mut client, info).await;

        assert_eq!(
            batches[0].column(0).as_ref(),
            &BooleanArray::from(vec![expected])
        );
    }

    statement.close().await.unwrap();
}

#[tokio::test]
async fn round_precision_and_explicit_text_keep_their_input_types() {
    use arrow::array::BooleanArray;
    use arrow::datatypes::DataType;

    let mut client = FlightSqlServiceClient::new(connect().await);
    let mut statement = client
        .prepare(
            "SELECT ROUND(1.2345, $1) = 1.23 AS rounded, CAST($2 AS VARCHAR) < '10' AS lexical"
                .into(),
            None,
        )
        .await
        .unwrap();

    let schema = statement.parameter_schema().unwrap();
    assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

    let batch = RecordBatch::try_from_iter([
        ("precision", Arc::new(Int32Array::from(vec![2])) as _),
        ("value", Arc::new(Int64Array::from(vec![2])) as _),
    ])
    .unwrap();
    statement.set_parameters(batch).unwrap();

    let info = statement.execute().await.unwrap();
    let batches = read_batches(&mut client, info).await;

    assert_eq!(
        batches[0].column(0).as_ref(),
        &BooleanArray::from(vec![true])
    );
    assert_eq!(
        batches[0].column(1).as_ref(),
        &BooleanArray::from(vec![false])
    );
    statement.close().await.unwrap();
}

async fn clients() -> (tokio_postgres::Client, FlightSqlServiceClient<Channel>) {
    let port =
        crate::support::pg_server(crate::support::empty_state(), std::convert::identity).await;
    let pg = crate::support::pg_connect(port, "user=reader").await;
    let flight = FlightSqlServiceClient::new(connect().await);

    (pg, flight)
}

#[tokio::test]
async fn rebind_nullable_filters_and_preserve_empty_result_schemas() {
    use arrow::array::BooleanArray;
    use tokio_postgres::types::Type;

    let (pg, mut flight) = clients().await;

    let sql = "SELECT CAST($1 AS VARCHAR) AS v WHERE CAST($2 AS BOOLEAN)";
    let pg_stmt = pg.prepare(sql).await.unwrap();
    let mut stmt = flight.prepare(sql.into(), None).await.unwrap();

    assert_eq!(pg_stmt.params(), &[Type::VARCHAR, Type::BOOL]);
    assert_eq!(pg_stmt.columns()[0].name(), "v");
    assert_eq!(stmt.dataset_schema().unwrap().field(0).name(), "v");

    for (text, keep) in [
        (Some("O'Brien $2  "), Some(true)),
        (Some("hidden"), Some(false)),
        (Some("unknown"), None),
        (None, Some(true)),
        (Some(""), Some(true)),
    ] {
        let rows = pg.query(&pg_stmt, &[&text, &keep]).await.unwrap();

        stmt.set_parameters(
            RecordBatch::try_from_iter([
                ("text", Arc::new(StringArray::from(vec![text])) as _),
                ("keep", Arc::new(BooleanArray::from(vec![keep])) as _),
            ])
            .unwrap(),
        )
        .unwrap();

        let info = stmt.execute().await.unwrap();

        assert_eq!(
            &info.clone().try_decode_schema().unwrap(),
            stmt.dataset_schema().unwrap()
        );

        let batches = read_batches(&mut flight, info).await;

        let expected = usize::from(keep == Some(true));

        assert_eq!(rows.len(), expected);
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected
        );

        if expected == 1 {
            assert_eq!(rows[0].get::<_, Option<&str>>(0), text);
            assert_eq!(
                batches[0].column(0).as_ref(),
                &StringArray::from(vec![text])
            );
        }
    }

    stmt.close().await.unwrap();
}

#[tokio::test]
async fn both_drivers_can_reuse_a_prepared_read_after_a_data_error() {
    let (pg, mut flight) = clients().await;

    let sql = "SELECT 42 / CAST($1 AS BIGINT) AS n";
    let pg_stmt = pg.prepare(sql).await.unwrap();
    let mut stmt = flight.prepare(sql.into(), None).await.unwrap();

    let params = |n: i64| {
        RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![n])) as _)]).unwrap()
    };

    let err = pg.query_one(&pg_stmt, &[&0i64]).await.unwrap_err();

    assert_eq!(err.code().unwrap().code(), "22012");

    stmt.set_parameters(params(0)).unwrap();
    let info = stmt.execute().await.unwrap();
    let err = read_stream_error(&mut flight, info).await;

    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.metadata().get("x-arneb-sqlstate").unwrap(), "22012");

    let row = pg.query_one(&pg_stmt, &[&6i64]).await.unwrap();

    stmt.set_parameters(params(6)).unwrap();
    let info = stmt.execute().await.unwrap();
    let batches = read_batches(&mut flight, info).await;

    assert_eq!(row.get::<_, i64>("n"), 7);
    assert_eq!(batches[0].column(0).as_ref(), &Int64Array::from(vec![7]));

    stmt.close().await.unwrap();
}

#[tokio::test]
async fn bind_and_rebind_without_recording_values() {
    let (port, fixture) = serve().await;
    let channel = connect_to(port).await;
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
async fn pgwire_and_flight_agree_on_parameter_positions_and_types() {
    use arrow::datatypes::DataType;
    use tokio_postgres::types::Type;

    let (pg, mut flight) = clients().await;

    let sql = "SELECT CAST($2 AS BIGINT) AS n, CAST($1 AS VARCHAR) AS v, \
               CAST($2 AS BIGINT) AS again, '$7' AS \"$8\" /* $9 */";

    let statement = pg.prepare(sql).await.unwrap();

    assert_eq!(statement.params(), &[Type::VARCHAR, Type::INT8]);

    let mut prepared = flight.prepare(sql.into(), None).await.unwrap();
    let schema = prepared.parameter_schema().unwrap();

    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);

    let text = "it's $2";
    let row = pg.query_one(&statement, &[&text, &42i64]).await.unwrap();

    prepared
        .set_parameters(
            RecordBatch::try_from_iter([
                ("s", Arc::new(StringArray::from(vec![text])) as _),
                ("i", Arc::new(Int64Array::from(vec![42])) as _),
            ])
            .unwrap(),
        )
        .unwrap();

    let info = prepared.execute().await.unwrap();
    let batches = read_batches(&mut flight, info).await;

    assert_eq!(batches.len(), 1);

    let batch = &batches[0];

    for i in [0, 2] {
        assert_eq!(row.get::<_, i64>(i), 42);
        assert_eq!(batch.column(i).as_ref(), &Int64Array::from(vec![42]));
    }

    for (i, expected) in [(1, text), (3, "$7")] {
        assert_eq!(row.get::<_, String>(i), expected);
        assert_eq!(batch.column(i).as_ref(), &StringArray::from(vec![expected]));
    }

    prepared.close().await.unwrap();
}

#[tokio::test]
async fn conflicting_parameter_types_report_a_type_error() {
    let mut client = FlightSqlServiceClient::new(connect().await);

    let error = client
        .prepare(
            "SELECT n FROM numbers WHERE n = $1 AND $1 = DATE '2020-01-01'".into(),
            None,
        )
        .await
        .expect_err("a parameter cannot be both an integer and a date");

    let status = Status::from(error);

    assert_eq!(status.code(), Code::InvalidArgument, "{status}");
    assert_eq!(status.metadata().get("x-arneb-sqlstate").unwrap(), "42P08");
}

#[tokio::test]
async fn only_unconstrained_parameters_are_defaulted() {
    use arrow::datatypes::DataType;

    let query = engine()
        .plan_read_query(
            &Session::new("reader"),
            "SELECT $1 < $2, $3, CAST($4 AS VARCHAR), ROUND(1.2345, $5)",
        )
        .await
        .unwrap();

    for (index, expected_type, defaulted) in [
        (1, DataType::Int64, true),
        (2, DataType::Int64, true),
        (3, DataType::Utf8, true),
        (4, DataType::Utf8, false),
        (5, DataType::Int64, false),
    ] {
        assert_eq!(query.parameter_type(index), Some(expected_type));
        assert_eq!(query.parameter_is_defaulted(index), defaulted, "${index}");
    }

    assert!(!query.parameter_is_defaulted(0));
    assert!(!query.parameter_is_defaulted(6));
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

#[tokio::test]
async fn bytes_bind_from_each_arrow_binary_type() {
    use arrow::array::{
        ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
        LargeBinaryArray,
    };
    use arrow::datatypes::DataType;

    let mut client = FlightSqlServiceClient::new(connect().await);
    let mut statement = client
        .prepare("SELECT X'00ff' = $1, $2".into(), None)
        .await
        .unwrap();
    let schema = statement.parameter_schema().unwrap();
    assert_eq!(schema.field(0).data_type(), &DataType::Binary);

    let bytes = &b"\x00\xff"[..];
    let arrays: [ArrayRef; 4] = [
        Arc::new(BinaryArray::from(vec![bytes])),
        Arc::new(LargeBinaryArray::from(vec![bytes])),
        Arc::new(BinaryViewArray::from(vec![bytes])),
        Arc::new(FixedSizeBinaryArray::try_from_iter([bytes].into_iter()).unwrap()),
    ];
    for array in arrays {
        let input = RecordBatch::try_from_iter([("a", array.clone()), ("b", array)]).unwrap();
        statement.set_parameters(input).unwrap();
        let info = statement.execute().await.unwrap();
        let batches = read_batches(&mut client, info).await;
        assert_eq!(
            batches[0].column(0).as_ref(),
            &BooleanArray::from(vec![true])
        );
        assert_eq!(
            batches[0].column(1).as_ref(),
            &BinaryArray::from(vec![bytes])
        );
    }
    statement.close().await.unwrap();
}
