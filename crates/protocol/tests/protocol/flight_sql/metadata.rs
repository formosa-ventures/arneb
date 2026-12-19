//! Metadata, access control and prepared statements on the client listener.
use super::*;
use arrow::array::{BinaryArray, BooleanArray, StringArray, UInt32Array, UnionArray};
use arrow_flight::sql::{CommandGetDbSchemas, CommandGetTables, SqlInfo};

fn tables(include_schema: bool) -> CommandGetTables {
    CommandGetTables {
        catalog: Some("arneb".into()),
        db_schema_filter_pattern: Some("def%".into()),
        table_name_filter_pattern: Some("n_m%".into()),
        table_types: vec!["TABLE".into()],
        include_schema,
    }
}

#[tokio::test]
async fn discovery_filters_names_and_returns_ipc_schemas() {
    let mut client = FlightSqlServiceClient::new(connect().await);
    let info = client.get_table_types().await.unwrap();
    let batches = read_batches(&mut client, info).await;
    assert_eq!(
        batches[0].column(0).as_ref(),
        &StringArray::from(vec!["TABLE"])
    );

    let info = client
        .get_db_schemas(CommandGetDbSchemas {
            catalog: Some("arneb".into()),
            db_schema_filter_pattern: Some("d_f%".into()),
        })
        .await
        .unwrap();
    let batches = read_batches(&mut client, info).await;
    assert_eq!(
        batches[0].column(1).as_ref(),
        &StringArray::from(vec!["default"])
    );

    for include in [false, true] {
        let info = client.get_tables(tables(include)).await.unwrap();
        let batches = read_batches(&mut client, info).await;
        let batch = &batches[0];
        assert_eq!(
            batch.column(2).as_ref(),
            &StringArray::from(vec!["numbers"])
        );
        assert_eq!(batch.num_columns(), if include { 5 } else { 4 });
        if include {
            let encoded = batch
                .column(4)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            let schema =
                Schema::try_from(arrow_flight::IpcMessage(encoded.value(0).to_vec().into()))
                    .unwrap();
            assert_eq!(schema.field(0).name(), "n");
            assert_eq!(
                schema.field(0).data_type(),
                &arrow::datatypes::DataType::Int32
            );
        }
    }

    for query in [
        CommandGetTables {
            catalog: Some("missing".into()),
            ..tables(false)
        },
        CommandGetTables {
            table_types: vec!["VIEW".into()],
            ..tables(false)
        },
        CommandGetTables {
            table_name_filter_pattern: Some("secret".into()),
            ..tables(true)
        },
    ] {
        let info = client.get_tables(query).await.unwrap();
        assert!(read_batches(&mut client, info).await.is_empty());
    }
}

#[tokio::test]
async fn sql_info_reports_read_only_and_no_transactions() {
    let mut client = FlightSqlServiceClient::new(connect().await);
    let fields = vec![
        SqlInfo::FlightSqlServerReadOnly,
        SqlInfo::FlightSqlServerTransaction,
    ];

    let info = client.get_sql_info(fields).await.unwrap();
    let batches = read_batches(&mut client, info).await;
    assert_eq!(
        batches[0].column(0).as_ref(),
        &UInt32Array::from(vec![3, 8])
    );

    let values = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<UnionArray>()
        .unwrap();
    assert_eq!(values.value(0).as_ref(), &BooleanArray::from(vec![true]));
    assert_eq!(values.value(1).as_ref(), &Int32Array::from(vec![0]));

    let err = client
        .execute(SQL.into(), Some(vec![1].into()))
        .await
        .unwrap_err();
    assert_eq!(Status::from(err).code(), Code::Unimplemented);
}

#[tokio::test]
async fn schema_discovery_skips_insert_only_tables_without_hiding_visible_names() {
    let engine = engine();
    let rules = arneb_catalog::AccessRules::from_json(
        r#"{
        "catalogs":[{"allow":"all"}],
        "tables":[{"table":"numbers","privileges":["SELECT"]},
                  {"table":"secret","privileges":["INSERT"]}],
        "queries":[{"allow":["execute"]}]
    }"#,
    )
    .unwrap();
    engine.access_rules().replace(Some(Arc::new(rules)));

    let (port, _) = serve_engine(engine).await;
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);

    for (pattern, include, expected) in [
        ("numbers", true, vec!["numbers"]),
        ("%", true, vec!["numbers"]),
        ("%", false, vec!["numbers", "secret"]),
    ] {
        let query = CommandGetTables {
            table_name_filter_pattern: Some(pattern.into()),
            ..tables(include)
        };
        let info = client.get_tables(query).await.unwrap();
        let batches = read_batches(&mut client, info).await;
        assert_eq!(batches[0].column(2).as_ref(), &StringArray::from(expected));
    }

    let info = client
        .execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'secret'".into(),
            None,
        )
        .await
        .unwrap();
    assert!(read_batches(&mut client, info)
        .await
        .iter()
        .all(|b| b.num_rows() == 0));

    let err = client
        .execute("SELECT * FROM secret".into(), None)
        .await
        .unwrap_err();
    assert_eq!(Status::from(err).code(), Code::PermissionDenied);
}

#[tokio::test]
async fn metadata_construction_respects_query_budget_and_releases_node_memory() {
    let engine = engine().to_builder().query_memory_limit(Some(1200)).build();
    let (port, state) = serve_engine(engine).await;
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);

    let info = client.get_tables(tables(true)).await.unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let err = client.inner_mut().do_get(ticket).await.unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(err.message().contains("flight-sql-metadata"), "{err}");
    assert_eq!(state.engine.memory_pool().reserved(), 0);

    let info = client.get_catalogs().await.unwrap();
    assert_eq!(read_batches(&mut client, info).await.len(), 1);
    assert_eq!(state.engine.memory_pool().reserved(), 0);
}

#[tokio::test]
async fn rules_reload_applies_to_existing_metadata_tickets_and_prepared_reads() {
    let (port, state) = serve().await;
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);

    let mut prepared = client
        .prepare("SELECT n FROM numbers LIMIT 1".into(), None)
        .await
        .unwrap();
    let info = client.get_tables(tables(true)).await.unwrap();

    let rules = arneb_catalog::AccessRules::from_json(
        r#"{
        "catalogs":[{"allow":"read-only"}],
        "tables":[{"table":"secret","privileges":["SELECT"]}],
        "queries":[{"allow":["execute"]}]
    }"#,
    )
    .unwrap();
    state.engine.access_rules().replace(Some(Arc::new(rules)));

    assert!(read_batches(&mut client, info).await.is_empty());
    assert_eq!(
        Status::from(prepared.execute().await.unwrap_err()).code(),
        Code::PermissionDenied
    );
    prepared.close().await.unwrap();
}

#[tokio::test]
async fn virtual_catalogs_obey_the_query_budget() {
    for sql in [
        "SELECT * FROM information_schema.columns",
        "SELECT * FROM system.runtime.queries",
    ] {
        let engine = engine().to_builder().query_memory_limit(Some(64)).build();
        let queries = FlightQueries::new(&engine, Limits::default());

        let err = queries
            .submit(&Session::new("reader"), sql, FlightDescriptor::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted, "{err}");
        assert!(err.message().contains("flight-sql-catalog"), "{err}");
        assert_eq!(engine.memory_pool().reserved(), 0);
    }
}
