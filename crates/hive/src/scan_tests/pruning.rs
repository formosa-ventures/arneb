use super::*;
use arneb_catalog::{CatalogManager, MemoryCatalog, MemorySchema};
use arneb_connectors::ConnectorRegistry;
use arneb_engine::{execute_query, Engine, Session};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutResult,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

#[derive(Debug, Default)]
struct ListingConcurrency {
    active: AtomicUsize,
    peak: AtomicUsize,
}

#[derive(Debug)]
struct RecordingStore {
    concurrency: Option<Arc<ListingConcurrency>>,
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

        let stream = self.inner.list(prefix);
        let Some(concurrency) = self.concurrency.clone() else {
            return stream;
        };

        // Let the second directory finish before the first.
        let slow = prefix.is_some_and(|path: &Path| path.as_ref() == "data/0");

        futures::stream::once(async move {
            let active = concurrency.active.fetch_add(1, Ordering::Relaxed) + 1;
            concurrency.peak.fetch_max(active, Ordering::Relaxed);

            tokio::time::sleep(Duration::from_millis(if slow { 1500 } else { 10 })).await;

            concurrency.active.fetch_sub(1, Ordering::Relaxed);
            stream
        })
        .flatten()
        .boxed()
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

fn recording_storage(
    concurrency: Option<Arc<ListingConcurrency>>,
) -> (Arc<StorageRegistry>, Arc<RecordingStore>) {
    let store = Arc::new(RecordingStore {
        concurrency,
        inner: Arc::new(InMemory::new()),
        lists: Mutex::default(),
        reads: Mutex::default(),
    });
    let storage = Arc::new(StorageRegistry::new());
    storage.register_store("s3://lake", store.clone());

    (storage, store)
}

async fn partitioned_table(input: &str, bytes: &[u8]) -> (Engine, Arc<RecordingStore>) {
    let (storage, store) = recording_storage(None);
    let mut partitions = Vec::new();

    for value in ["1", "2", "__HIVE_DEFAULT_PARTITION__"] {
        let path = format!("custom/{value}");
        partitions.push(partition(&[value], &format!("s3://lake/{path}")));
        store
            .put(&Path::from(format!("{path}/f")), bytes.to_vec().into())
            .await
            .unwrap();
    }

    (engine_with_table(input, partitions, storage), store)
}

fn engine_with_table(
    input: &str,
    partitions: Vec<HivePartition>,
    storage: Arc<StorageRegistry>,
) -> Engine {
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

    Engine::builder(catalogs, connectors).build()
}

#[tokio::test]
async fn partition_budget_applies_after_pruning_during_planning() {
    // Highly compressible metadata exercises the expanded JSON budget.
    let mut partitions = vec![partition(&["1"], "s3://lake/data")];
    let padding = "x".repeat(1024 * 1024);

    for p in 2..=65 {
        partitions.push(partition(&[&p.to_string()], &padding));
    }

    let engine = engine_with_table(PARQUET_INPUT, partitions, Arc::new(StorageRegistry::new()));
    let session = Session::new("reader");

    // The two scans in the union share a source and cannot prune independently.
    for sql in [
        "SELECT id FROM t",
        "SELECT id FROM t WHERE p = 1 UNION ALL SELECT id FROM t WHERE p = 2",
    ] {
        let error = engine.plan_read_query(&session, sql).await.err().unwrap();

        assert!(error.to_string().contains("64 MiB"), "{error}");
    }

    engine
        .plan_read_query(&session, "SELECT id FROM t WHERE p = 1")
        .await
        .unwrap();
}

#[tokio::test]
async fn unsupported_partition_is_pruned_before_listing() {
    let (storage, store) = recording_storage(None);

    store
        .put(&Path::from("data/1/f"), parquet_bytes(&people(&[7])).into())
        .await
        .unwrap();

    let mut text = partition(&["2"], "s3://lake/data/2");
    text.format = HiveFileFormat::declared_format(Some("TextInputFormat"), None);
    let partitions = vec![partition(&["1"], "s3://lake/data/1"), text];
    let engine = engine_with_table(PARQUET_INPUT, partitions, storage);

    let query = engine
        .plan_read_query(&Session::new("reader"), "SELECT id FROM t WHERE p = 1")
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = query.execute().await.unwrap().try_collect().await.unwrap();

    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(*store.lists.lock().unwrap(), ["data/1"]);
}

#[tokio::test(start_paused = true)]
async fn partition_listings_overlap_with_bounded_concurrency_and_stable_order() {
    use crate::datasource::{HiveDataSource, PARTITION_LIST_CONCURRENCY};

    let concurrency = Arc::new(ListingConcurrency::default());
    let (storage, store) = recording_storage(Some(concurrency.clone()));

    for p in 0..2 {
        store
            .put(
                &Path::from(format!("data/{p}/f")),
                parquet_bytes(&people(&[p])).into(),
            )
            .await
            .unwrap();
    }

    let partitions: Vec<_> = (0..3000)
        .map(|p: usize| partition(&[&p.to_string()], &format!("s3://lake/data/{p}")))
        .collect();

    let start = tokio::time::Instant::now();
    let ds = HiveDataSource::open_partitions(
        &storage,
        "s3://lake/data",
        vec![col("id", DataType::Int32), col("p", DataType::Int32)],
        HiveFileFormat::Parquet,
        1,
        &partitions,
    )
    .await
    .unwrap();
    let elapsed = start.elapsed();

    assert_eq!(store.lists.lock().unwrap().len(), partitions.len());
    assert_eq!(
        concurrency.peak.load(Ordering::Relaxed),
        PARTITION_LIST_CONCURRENCY
    );
    assert_eq!(concurrency.active.load(Ordering::Relaxed), 0);
    // Waiting for data/0 before refilling the window takes over 3 seconds.
    assert!(elapsed < Duration::from_millis(2500), "{elapsed:?}");

    let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
    collect_stream(stream).await.unwrap();

    assert_eq!(store.reads.lock().unwrap()[0], "data/0/f");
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
            3,
        ),
        (
            "SELECT p FROM t WHERE p = 1 AND id = (SELECT max(id) FROM t WHERE p = 2)",
            1,
            3,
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
