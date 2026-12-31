use super::*;
use arneb_catalog::{CatalogManager, MemoryCatalog, MemorySchema};
use arneb_connectors::ConnectorRegistry;
use arneb_engine::{execute_query, Engine, Session};
use futures::stream::BoxStream;
use futures::TryStreamExt;
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutResult,
};
use std::sync::Mutex;

#[derive(Debug)]
struct RecordingStore {
    inner: Arc<dyn ObjectStore>,
    lists: Mutex<Vec<String>>,
    reads: Mutex<Vec<String>>,
}

impl std::fmt::Display for RecordingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordingStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for RecordingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.reads.lock().unwrap().push(location.to_string());
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.lists
            .lock()
            .unwrap()
            .push(prefix.map(Path::to_string).unwrap_or_default());
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

async fn partitioned_table(input: &str, bytes: &[u8]) -> (Engine, Arc<RecordingStore>) {
    let store = Arc::new(RecordingStore {
        inner: Arc::new(InMemory::new()),
        lists: Mutex::default(),
        reads: Mutex::default(),
    });
    let storage = Arc::new(StorageRegistry::new());
    storage.register_store("s3://lake", store.clone());

    let mut partitions = Vec::new();
    for value in ["1", "2", "__HIVE_DEFAULT_PARTITION__"] {
        let path = format!("custom/{value}");
        partitions.push(partition(&[value], &format!("s3://lake/{path}")));
        store
            .put(&Path::from(format!("{path}/f")), bytes.to_vec().into())
            .await
            .unwrap();
    }

    let table = HiveTableProvider::new(
        vec![col("id", DataType::Int32)],
        "s3://lake/custom".into(),
        input.into(),
    )
    .with_partition_columns(vec![col("p", DataType::Int32)])
    .with_partitions(partitions);

    let schema = Arc::new(MemorySchema::new());
    schema.register_table("t", Arc::new(table));
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let catalogs = Arc::new(CatalogManager::new("lake", "default"));
    catalogs.register_catalog("lake", catalog);

    let connectors = Arc::new(ConnectorRegistry::new());
    connectors.register("lake", Arc::new(HiveConnectorFactory::new(storage)));

    (Engine::builder(catalogs, connectors).build(), store)
}

#[tokio::test]
async fn partition_predicates_skip_listing_before_source_registration() {
    for (input, bytes) in [
        (PARQUET_INPUT, parquet_bytes(&people(&[7]))),
        (ORC_INPUT, orc_bytes(&[people(&[7])])),
    ] {
        let (engine, store) = partitioned_table(input, &bytes).await;

        for (predicate, expected) in [
            ("p = 2", Some("custom/2")),
            ("p IS NULL", Some("custom/__HIVE_DEFAULT_PARTITION__")),
            ("p = 9", None),
        ] {
            store.lists.lock().unwrap().clear();
            store.reads.lock().unwrap().clear();

            let sql = format!("SELECT p, id FROM t WHERE {predicate}");
            let query = engine
                .plan_read_query(&Session::new("reader"), &sql)
                .await
                .unwrap();
            let batches: Vec<RecordBatch> =
                query.execute().await.unwrap().try_collect().await.unwrap();

            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                usize::from(expected.is_some())
            );
            assert_eq!(
                *store.lists.lock().unwrap(),
                expected.into_iter().collect::<Vec<_>>()
            );

            let reads = store.reads.lock().unwrap();
            if let Some(prefix) = expected {
                assert!(!reads.is_empty());
                assert!(reads
                    .iter()
                    .all(|path: &String| path == &format!("{prefix}/f")));
            } else {
                assert!(reads.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn shared_sources_keep_partitions_needed_by_other_scans() {
    let (engine, store) = partitioned_table(PARQUET_INPUT, &parquet_bytes(&people(&[7]))).await;

    for (sql, rows, lists) in [
        ("SELECT id FROM t WHERE p = 2", 1, 1),
        ("SELECT p FROM t WHERE id = 7", 3, 3),
        ("SELECT id FROM t WHERE p = 1 OR id = 7", 3, 3),
        (
            "SELECT p FROM t WHERE p = 1 UNION ALL SELECT p FROM t WHERE p = 2",
            2,
            6,
        ),
        (
            "SELECT p FROM t WHERE p = 1 AND id = (SELECT max(id) FROM t WHERE p = 2)",
            1,
            6,
        ),
    ] {
        store.lists.lock().unwrap().clear();

        let (_, batches) = execute_query(
            sql,
            engine.catalog_manager(),
            engine.connector_registry(),
            None,
            engine.memory_pool(),
        )
        .await
        .unwrap();

        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            rows,
            "{sql}"
        );
        assert_eq!(store.lists.lock().unwrap().len(), lists, "{sql}");
    }
}
