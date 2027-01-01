use std::sync::{Arc, Mutex};

use arneb_catalog::{CatalogProvider, TableLookup};
use arneb_common::error::CatalogError;
use arneb_connectors::storage::{CloudStorageConfig, S3StorageConfig, StorageRegistry};
use object_store::client::{HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService};

use super::*;
use crate::catalog::HiveCatalogProvider;

type Reply = Result<(u16, Value), HttpErrorKind>;
type Requests = Arc<Mutex<Vec<(String, Value)>>>;

#[derive(Debug)]
struct MockGlue {
    replies: Vec<Reply>,
    requests: Requests,
}

#[async_trait]
impl HttpService for MockGlue {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let headers = request.headers();
        let auth = headers["authorization"].to_str().unwrap();
        assert!(auth.contains("Credential=local/"));
        assert!(auth.contains("/us-east-1/glue/aws4_request"));
        assert_eq!(headers["content-type"], "application/x-amz-json-1.1");

        let target = headers["x-amz-target"].to_str().unwrap();
        let body: Value = serde_json::from_slice(request.body().as_bytes().unwrap()).unwrap();
        assert_eq!(body["CatalogId"], "123");

        let mut requests = self.requests.lock().unwrap();
        let reply = &self.replies[requests.len()];
        requests.push((target.to_owned(), body));

        let (status, reply) = reply.as_ref().map_err(|kind: &HttpErrorKind| {
            HttpError::new(*kind, std::io::Error::other("simulated network failure"))
        })?;

        Ok(http::Response::builder()
            .status(*status)
            .body(reply.to_string().into())
            .unwrap())
    }
}

fn mock(replies: Vec<(u16, Value)>) -> (GlueClient, Requests) {
    mock_replies(replies.into_iter().map(Ok).collect())
}

fn mock_replies(replies: Vec<Reply>) -> (GlueClient, Requests) {
    let config = GlueConfig::new("us-east-1", Some("123"), Some("http://127.0.0.1:5000")).unwrap();
    let storage = CloudStorageConfig {
        s3: Some(S3StorageConfig {
            access_key_id: Some("local".into()),
            secret_access_key: Some("local-secret".into()),
            ..Default::default()
        }),
    };

    let requests = Requests::default();
    let mut client = GlueClient::new(config, &storage).unwrap();
    client.http = HttpClient::new(MockGlue {
        replies,
        requests: requests.clone(),
    });

    (client, requests)
}

#[test]
fn validates_glue_origins_and_resolves_regional_endpoints() {
    for origin in [
        "",
        "http://example.org",
        "https://user@example.org",
        "https://example.org/path",
    ] {
        assert!(GlueConfig::new("us-east-1", None, Some(origin)).is_err());
    }

    assert!(GlueConfig::new("us-east-1", Some(" "), None).is_err());
    assert!(GlueConfig::new("bad/region", None, None).is_err());

    let config = GlueConfig::new("cn-north-1", None, None).unwrap();
    assert_eq!(config.endpoint, "https://glue.cn-north-1.amazonaws.com.cn/");
}

#[tokio::test]
async fn rejects_incomplete_metadata_and_pagination_loops() {
    let (client, _) = mock(vec![
        (
            200,
            json!({"Table": {"Name": "t", "DatabaseName": "db", "StorageDescriptor": {}}}),
        ),
        (200, json!({"TableList": [], "NextToken": "same"})),
        (200, json!({"TableList": [], "NextToken": "same"})),
    ]);

    assert!(client.get_table("db", "t").await.is_err());
    assert!(client.get_all_tables("db").await.is_err());
}

#[tokio::test(start_paused = true)]
async fn signs_retries_and_paginates() {
    let (client, requests) = mock(vec![
        (
            400,
            json!({"__type": "com.amazonaws.glue#ThrottlingException"}),
        ),
        (
            200,
            json!({"DatabaseList": [{"Name": "a"}], "NextToken": "more"}),
        ),
        (200, json!({"DatabaseList": [{"Name": "b"}]})),
        (200, json!({"TableList": [{"Name": "t"}]})),
        (
            200,
            json!({
                "Partitions": [{"Values": ["1"], "StorageDescriptor": {"Location": "s3://b/p"}}],
                "NextToken": "p2"
            }),
        ),
        (
            200,
            json!({"Partitions": [{"Values": ["2"], "StorageDescriptor": {"Location": "s3://b/q"}}]}),
        ),
    ]);

    assert_eq!(client.get_all_databases().await.unwrap(), ["a", "b"]);
    assert_eq!(client.get_all_tables("a").await.unwrap(), ["t"]);

    let parts = client.get_partitions("a", "t").await.unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[1].location, "s3://b/q");
    assert_eq!(parts[1].values, ["2"]);

    let calls = requests.lock().unwrap();
    assert_eq!(calls[0].0, "AWSGlue.GetDatabases");
    assert_eq!(calls[0], calls[1]);
    assert_eq!(calls[2].1["NextToken"], "more");
    assert_eq!(calls[3].1["DatabaseName"], "a");
    assert_eq!(calls[5].1["NextToken"], "p2");
}

#[tokio::test]
async fn missing_denied_and_unavailable_are_distinct() {
    let (client, _) = mock(vec![
        (400, json!({"__type": "EntityNotFoundException"})),
        (200, json!({"Database": {"Name": "db"}})),
        (403, json!({"__type": "AccessDeniedException"})),
        (400, json!({"__type": "AccessDeniedException"})),
        (
            200,
            json!({"Table": {"Name": "t", "DatabaseName": "db", "StorageDescriptor": {"Location": "s3://b/t"}}}),
        ),
        (400, json!({"__type": "InternalServiceException"})),
        (400, json!({"__type": "InternalServiceException"})),
    ]);

    let catalog = HiveCatalogProvider::new(Arc::new(client), Arc::new(StorageRegistry::new()));
    assert!(catalog.try_schema("hidden").await.unwrap().is_none());

    let schema = catalog.try_schema("DB").await.unwrap().unwrap();
    assert_eq!(schema.canonical_name().as_deref(), Some("db"));
    assert!(schema.try_table_names().await.unwrap().is_empty());

    let allow = |_: &str, _: &str| true;
    assert!(matches!(
        schema.table_if_allowed("t", &allow).await.unwrap(),
        TableLookup::Missing
    ));

    assert!(matches!(
        schema
            .table_if_allowed("T", &|db: &str, table: &str| {
                assert_eq!((db, table), ("db", "t"));
                false
            })
            .await
            .unwrap(),
        TableLookup::Denied
    ));

    assert!(matches!(
        schema.table_if_allowed("t", &allow).await,
        Err(CatalogError::Unavailable(_))
    ));
    assert!(matches!(
        catalog.try_schema_names().await,
        Err(CatalogError::Unavailable(_))
    ));
}

#[tokio::test]
async fn maps_hive_fields_and_statistics() {
    let (client, requests) = mock(vec![
        (
            200,
            json!({"Table": {
                "Name": "t",
                "DatabaseName": "db",
                "StorageDescriptor": {
                    "Columns": [{"Name": "id", "Type": "bigint"}],
                    "Location": "s3://b/t",
                    "SerdeInfo": {"SerializationLibrary": "OrcSerde"}
                },
                "PartitionKeys": [{"Name": "p", "Type": "int"}],
                "Parameters": {"numRows": "20", "totalSize": "64"}
            }}),
        ),
        (
            200,
            json!({"ColumnStatisticsList": [{
                "ColumnName": "id",
                "StatisticsData": {
                    "Type": "LONG",
                    "LongColumnStatisticsData": {"NumberOfDistinctValues": 8}
                }
            }]}),
        ),
    ]);

    let meta = client.get_table("db", "t").await.unwrap();
    assert_eq!(meta.columns[0].name, "id");
    assert_eq!(meta.partition_columns[0].name, "p");
    assert_eq!(meta.serde_lib, "OrcSerde");
    assert_eq!((meta.row_count, meta.size_bytes), (Some(20), Some(64)));

    let stats = client
        .get_table_column_stats("db", "t", &meta.columns)
        .await
        .unwrap();
    assert_eq!(stats["id"].ndv, Some(8));
    assert_eq!(requests.lock().unwrap()[1].1["ColumnNames"], json!(["id"]));
}

#[tokio::test]
async fn malformed_next_token_does_not_truncate_partitions() {
    let (client, _) = mock(vec![(200, json!({"Partitions": [], "NextToken": 42}))]);

    assert!(matches!(
        client.get_partitions("db", "t").await,
        Err(ConnectorError::ConnectionFailed(_))
    ));
}

#[tokio::test]
async fn malformed_success_is_an_outage() {
    let (client, _) = mock(vec![(200, json!([]))]);

    assert!(matches!(
        client.get_table("db", "t").await,
        Err(ConnectorError::ConnectionFailed(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn retries_stop_after_four_requests() {
    let (client, requests) = mock(vec![(429, json!({})); 4]);

    assert!(matches!(
        client.get_all_databases().await,
        Err(ConnectorError::ConnectionFailed(_))
    ));
    assert_eq!(requests.lock().unwrap().len(), 4);
}

fn test_columns(count: usize) -> Vec<ColumnInfo> {
    (0..count)
        .map(|index: usize| ColumnInfo {
            name: format!("col{index}"),
            data_type: arneb_common::types::DataType::Int64,
            nullable: true,
        })
        .collect()
}

#[tokio::test]
async fn statistics_are_requested_in_batches_of_at_most_100_columns() {
    let (client, requests) = mock(vec![(200, json!({"ColumnStatisticsList": []})); 2]);
    let columns = test_columns(101);

    client
        .get_table_column_stats("db", "t", &columns)
        .await
        .unwrap();

    let calls = requests.lock().unwrap();
    assert_eq!(calls[0].1["ColumnNames"].as_array().unwrap().len(), 100);
    assert_eq!(calls[1].1["ColumnNames"], json!(["col100"]));
}

#[tokio::test(start_paused = true)]
async fn statistics_timeout_spans_all_batches() {
    // Each batch alone would succeed after 700 ms of backoff.
    let batch = [
        (429, json!({})),
        (429, json!({})),
        (429, json!({})),
        (200, json!({"ColumnStatisticsList": []})),
    ];
    let (client, _) = mock([batch.clone(), batch].concat());
    let columns = test_columns(101);

    let start = tokio::time::Instant::now();
    let result = client.get_table_column_stats("db", "t", &columns).await;

    assert!(
        matches!(result, Err(ConnectorError::ConnectionFailed(message)) if message.contains("timed out"))
    );
    assert_eq!(start.elapsed(), Duration::from_secs(1));
}

#[tokio::test]
async fn invalid_metadata_is_unreadable_and_never_falls_back_to_a_root_scan() {
    for keys in [
        json!([{"Name": "p"}]),
        json!([{"Name": "p", "Type": null}]),
        json!([{"Name": "p", "Type": "timestamp with local time zone"}]),
        json!([{"Name": "p", "Type": "int"}, {"Name": "q", "Type": "unknown"}]),
    ] {
        let (client, requests) = mock(vec![
            (200, json!({"Database": {"Name": "db"}})),
            (
                200,
                json!({"Table": {
                    "Name": "t", "DatabaseName": "db",
                    "StorageDescriptor": {"Location": "s3://b/t"},
                    "PartitionKeys": keys
                }}),
            ),
        ]);

        let catalog = HiveCatalogProvider::new(Arc::new(client), Arc::new(StorageRegistry::new()));
        let schema = catalog.try_schema("db").await.unwrap().unwrap();

        let result = schema.table_if_allowed("t", &|_: &str, _: &str| true).await;
        assert!(
            matches!(result, Err(CatalogError::TableUnreadable(message)) if message.contains("partition key"))
        );
        assert_eq!(requests.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn missing_location_is_distinct_from_a_missing_table() {
    let (client, _) = mock(vec![
        (200, json!({"Database": {"Name": "db"}})),
        (
            200,
            json!({"Table": {"Name": "broken", "DatabaseName": "db"}}),
        ),
        (400, json!({"__type": "EntityNotFoundException"})),
    ]);

    let catalog = HiveCatalogProvider::new(Arc::new(client), Arc::new(StorageRegistry::new()));
    let schema = catalog.try_schema("db").await.unwrap().unwrap();
    let allow = |_: &str, _: &str| true;

    assert!(matches!(
        schema.table_if_allowed("broken", &allow).await,
        Err(CatalogError::TableUnreadable(_))
    ));
    assert!(matches!(
        schema.table_if_allowed("missing", &allow).await,
        Ok(TableLookup::Missing)
    ));
}

#[tokio::test]
async fn planning_uses_the_scan_snapshot_even_when_statistics_fail() {
    let (client, requests) = mock(vec![
        (200, json!({"Database": {"Name": "db"}})),
        (
            200,
            json!({"Table": {
                "Name": "t", "DatabaseName": "db",
                "StorageDescriptor": {
                    "Location": "s3://b/t",
                    "Columns": [{"Name": "id", "Type": "bigint"}]
                },
                "Parameters": {"numRows": "27"}
            }}),
        ),
        (500, json!({"__type": "InternalServiceException"})),
    ]);

    let catalog = HiveCatalogProvider::new(Arc::new(client), Arc::new(StorageRegistry::new()));
    let manager = arneb_catalog::CatalogManager::new("lake", "db");
    manager.register_catalog("lake", Arc::new(catalog));

    let planner = arneb_planner::QueryPlanner::new(&manager);
    let stmt = arneb_sql_parser::parse("SELECT id FROM lake.db.t").unwrap();
    let (_, ctx) = planner.plan_statement_with_context(&stmt).await.unwrap();
    let table = arneb_common::types::TableReference {
        catalog: Some("lake".into()),
        schema: Some("db".into()),
        table: "t".into(),
    };
    assert_eq!(ctx.catalog_stats.get(&table).unwrap().row_count, Some(27));
    assert_eq!(requests.lock().unwrap().len(), 3);

    let next = arneb_sql_parser::parse("SELECT 1").unwrap();
    let (_, ctx) = planner.plan_statement_with_context(&next).await.unwrap();
    assert!(ctx.catalog_stats.is_empty());
}

#[tokio::test]
async fn partition_visitor_stops_before_requesting_the_next_page() {
    let (client, requests) = mock(vec![(
        200,
        json!({
            "Partitions": [{"Values": ["1"], "StorageDescriptor": {"Location": "s3://lake/p=1"}}],
            "NextToken": "unused"
        }),
    )]);

    let error = client
        .visit_partitions("db", "t", &mut |_: HivePartition| {
            Err(ConnectorError::ReadError("visitor stopped".into()))
        })
        .await
        .unwrap_err();

    assert!(matches!(error, ConnectorError::ReadError(message) if message == "visitor stopped"));
    assert_eq!(requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn partition_formats_survive_glue_lookup() {
    use crate::datasource::HiveFileFormat;

    let (client, _) = mock(vec![(
        200,
        json!({"Partitions": [
            {"Values":["1"], "StorageDescriptor":{"Location":"s3://b/1","InputFormat":"TextInputFormat"}},
            {"Values":["2"], "StorageDescriptor":{"Location":"s3://b/2","SerdeInfo":{"SerializationLibrary":"OrcSerde"}}},
            {"Values":["3"], "StorageDescriptor":{"Location":"s3://b/3"}}
        ]}),
    )]);
    let partitions = client.get_partitions("db", "t").await.unwrap();

    assert!(
        matches!(&partitions[0].format, Some(HiveFileFormat::Unsupported(msg)) if msg.contains("TextInputFormat"))
    );
    assert_eq!(partitions[1].format, Some(HiveFileFormat::Orc));
    assert_eq!(partitions[2].format, None);
}

#[tokio::test]
async fn missing_partition_location_is_a_table_error() {
    for partition in [
        json!({"Values": ["1"]}),
        json!({"Values": ["1"], "StorageDescriptor": {}}),
        json!({"Values": ["1"], "StorageDescriptor": {"Location": ""}}),
    ] {
        let (client, _) = mock(vec![(200, json!({"Partitions": [partition]}))]);

        assert!(matches!(
            client.get_partitions("db", "t").await,
            Err(ConnectorError::ReadError(_))
        ));
    }
}

#[tokio::test]
async fn mismatched_partition_values_stop_before_statistics() {
    let (client, requests) = mock(vec![
        (200, json!({"Database": {"Name": "db"}})),
        (
            200,
            json!({"Table": {
                "Name": "t", "DatabaseName": "db",
                "StorageDescriptor": {
                    "Location": "s3://b/t",
                    "Columns": [{"Name": "id", "Type": "bigint"}]
                },
                "PartitionKeys": [{"Name": "p", "Type": "int"}]
            }}),
        ),
        (
            200,
            json!({"Partitions": [
                {"Values": [], "StorageDescriptor": {"Location": "s3://b/p"}}
            ], "NextToken": "must-not-fetch"}),
        ),
    ]);

    let catalog = HiveCatalogProvider::new(Arc::new(client), Arc::new(StorageRegistry::new()));
    let schema = catalog.try_schema("db").await.unwrap().unwrap();
    let result = schema.table_if_allowed("t", &|_: &str, _: &str| true).await;

    assert!(matches!(result, Err(CatalogError::TableUnreadable(_))));
    assert_eq!(requests.lock().unwrap()[2].0, "AWSGlue.GetPartitions");
}

#[tokio::test]
async fn glue_skipped_column_keeps_the_original_parquet_position() {
    use crate::scan_tests::{ints, parquet_bytes, scan_rows};
    use arneb_common::types::TableReference;
    use arneb_connectors::ConnectorFactory;
    use arneb_execution::ScanContext;
    use object_store::{memory::InMemory, path::Path, ObjectStoreExt};

    let (client, _) = mock(vec![
        (200, json!({"Database": {"Name": "db"}})),
        (
            200,
            json!({"Table": {
                "Name": "t", "DatabaseName": "db",
                "StorageDescriptor": {"Location": "s3://lake/t", "Columns": [
                    {"Name": "skip", "Type": "uniontype<int,string>"},
                    {"Name": "id", "Type": "int"}
                ]}
            }}),
        ),
        (200, json!({"ColumnStatisticsList": []})),
    ]);
    let storage = Arc::new(StorageRegistry::new());
    let store = Arc::new(InMemory::new());
    let data = parquet_bytes(&ints(&[("_col0", &[7]), ("_col1", &[70])]));

    store.put(&Path::from("t/f"), data.into()).await.unwrap();
    storage.register_store("s3://lake", store);

    let catalog = HiveCatalogProvider::new(Arc::new(client), storage);
    let schema = catalog.try_schema("db").await.unwrap().unwrap();
    let table = schema.table("t").await.unwrap();
    let source = catalog
        .connector_factory()
        .create_data_source(
            &TableReference::table("t"),
            &table.schema(),
            &table.properties(),
        )
        .await
        .unwrap();

    assert_eq!(scan_rows(&source, ScanContext::default()).await, ["70"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn glue_delta_scan_uses_the_serde_path_and_only_live_files() {
    use arneb_common::types::TableReference;
    use arneb_connectors::ConnectorFactory;
    use arneb_execution::ScanContext;

    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../delta/tests/data/spark/rewritten");
    let (client, _) = mock(vec![
        (200, json!({"Database": {"Name": "db"}})),
        (
            200,
            json!({"Table": {
                "Name": "events",
                "DatabaseName": "db",
                "Parameters": {"spark.sql.sources.provider": "delta"},
                "StorageDescriptor": {
                    "Location": "s3://b/placeholder",
                    "SerdeInfo": {"Parameters": {"path": path}}
                }
            }}),
        ),
    ]);

    let catalog = HiveCatalogProvider::new(Arc::new(client), Arc::new(StorageRegistry::new()));
    let schema = catalog.try_schema("db").await.unwrap().unwrap();
    let table = schema.table("events").await.unwrap();
    let source = catalog
        .connector_factory()
        .create_data_source(
            &TableReference::table("events"),
            &table.schema(),
            &table.properties(),
        )
        .await
        .unwrap();

    // The directory also contains files removed by earlier commits.
    let mut rows = 0;
    for partition in 0..source.partition_count() {
        let stream = source
            .scan(&ScanContext::default(), partition)
            .await
            .unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        rows += batches
            .iter()
            .map(arrow::record_batch::RecordBatch::num_rows)
            .sum::<usize>();
    }

    assert_eq!(rows, 4);
}

#[tokio::test(start_paused = true)]
async fn failures_report_the_aws_code_without_the_response_message() {
    for (code, attempts) in [
        ("ExpiredTokenException", 1),
        ("SignatureDoesNotMatch", 1),
        ("ThrottlingException", 4),
    ] {
        let body =
            json!({"__type": format!("aws.glue#{code}:detail"), "Message": "private details"});
        let (client, requests) = mock(vec![(400, body); attempts]);

        let error = client.get_table("db", "t").await.unwrap_err();
        assert!(matches!(error, ConnectorError::ConnectionFailed(message)
            if message == format!("Glue GetTable returned 400 Bad Request ({code})")));
        assert_eq!(requests.lock().unwrap().len(), attempts);
    }
}

#[tokio::test]
async fn denied_database_listing_is_empty_but_invalid_credentials_are_an_outage() {
    let (client, _) = mock(vec![
        (403, json!({"__type": "AccessDeniedException"})),
        (403, json!({"__type": "ExpiredTokenException"})),
    ]);

    assert!(client.get_all_databases().await.unwrap().is_empty());
    assert!(matches!(client.get_all_databases().await,
        Err(ConnectorError::ConnectionFailed(message)) if message.contains("ExpiredTokenException")));
}

#[tokio::test]
async fn missing_data_column_types_leave_typed_columns_readable() {
    let (client, _) = mock(vec![(
        200,
        json!({"Table": {
            "Name": "t",
            "DatabaseName": "db",
            "StorageDescriptor": {
                "Location": "s3://b/t",
                "Columns": [
                    {"Name": "untyped"},
                    {"Name": "id", "Type": "bigint"},
                    {"Name": "unknown", "Type": null}
                ]
            }
        }}),
    )]);

    let table = client.get_table("db", "t").await.unwrap();

    assert_eq!(table.columns.len(), 1);
    assert_eq!(table.columns[0].name, "id");
    assert_eq!(table.data_ordinals, [1]);
}

#[tokio::test(start_paused = true)]
async fn transient_transport_errors_retry_the_same_signed_request() {
    for kind in [
        HttpErrorKind::Connect,
        HttpErrorKind::Request,
        HttpErrorKind::Timeout,
        HttpErrorKind::Interrupted,
    ] {
        let (client, requests) = mock_replies(vec![
            Err(kind),
            Ok((200, json!({"DatabaseList": [{"Name": "db"}]}))),
        ]);

        assert_eq!(client.get_all_databases().await.unwrap(), ["db"]);

        let calls = requests.lock().unwrap();
        assert_eq!(calls[0], calls[1]);
    }
}

#[tokio::test(start_paused = true)]
async fn transport_and_service_failures_share_the_retry_budget() {
    let (client, requests) = mock_replies(vec![
        Err(HttpErrorKind::Connect),
        Ok((429, json!({}))),
        Ok((503, json!({}))),
        Err(HttpErrorKind::Timeout),
    ]);

    let start = tokio::time::Instant::now();
    let result = client.get_all_databases().await;

    assert!(
        matches!(result, Err(ConnectorError::ConnectionFailed(message)) if message.contains("Timeout"))
    );
    assert_eq!(requests.lock().unwrap().len(), 4);
    assert_eq!(start.elapsed(), Duration::from_millis(700));
}

#[tokio::test]
async fn decode_and_unknown_failures_are_not_retried() {
    for kind in [HttpErrorKind::Decode, HttpErrorKind::Unknown] {
        let (client, requests) = mock_replies(vec![Err(kind)]);

        assert!(matches!(
            client.get_all_databases().await,
            Err(ConnectorError::ConnectionFailed(_))
        ));
        assert_eq!(requests.lock().unwrap().len(), 1);
    }
}
