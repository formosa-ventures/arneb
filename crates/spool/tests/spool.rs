//! Tier 1 tests of the exchange spool on `InMemory` and `LocalFileSystem`.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arneb_common::identifiers::{QueryId, StageId};
use arneb_spool::{
    delete_prefix, segment_checksum, AttemptLocation, Manifest, SpoolError, SpoolReader, SpoolRoot,
    SpoolWriter, SpoolWriterOptions,
};
use arrow::array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, DictionaryArray, Int32Array, Int64Array,
    ListArray, MapBuilder, StringArray, StringBuilder, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

/// A store under test, with the temp dir that backs it (if any).
struct TestStore {
    name: &'static str,
    store: Arc<dyn ObjectStore>,
    _dir: Option<tempfile::TempDir>,
}

fn stores() -> Vec<TestStore> {
    let dir = tempfile::tempdir().unwrap();
    let local = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    vec![
        TestStore {
            name: "in-memory",
            store: Arc::new(InMemory::new()),
            _dir: None,
        },
        TestStore {
            name: "local",
            store: Arc::new(local),
            _dir: Some(dir),
        },
    ]
}

fn root() -> SpoolRoot {
    SpoolRoot::new(Path::from("spool"))
}

fn simple_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn simple_batch(start: i64, rows: usize) -> RecordBatch {
    let ids: Vec<i64> = (start..start + rows as i64).collect();
    let names: Vec<Option<String>> = ids
        .iter()
        .map(|i| (i % 7 != 0).then(|| format!("name-{i}")))
        .collect();
    RecordBatch::try_new(
        simple_schema(),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(names)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn small_segments() -> SpoolWriterOptions {
    SpoolWriterOptions {
        segment_bytes: 4 * 1024,
        max_bytes: None,
    }
}

async fn read_all(reader: &SpoolReader, partition: usize) -> Result<Vec<RecordBatch>, SpoolError> {
    reader.read_partition(partition)?.try_collect().await
}

fn concat(schema: &SchemaRef, batches: &[RecordBatch]) -> RecordBatch {
    concat_batches(schema, batches).unwrap()
}

async fn list(store: &Arc<dyn ObjectStore>, prefix: &Path) -> BTreeSet<String> {
    store
        .list(Some(prefix))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

/// Writes `batches[k]` to output partition `k` and commits.
async fn write_attempt(
    store: &Arc<dyn ObjectStore>,
    location: &AttemptLocation,
    schema: &SchemaRef,
    batches: &[Vec<RecordBatch>],
    options: SpoolWriterOptions,
) -> Manifest {
    let mut writer = SpoolWriter::new(
        Arc::clone(store),
        location.clone(),
        Arc::clone(schema),
        batches.len(),
        options,
    )
    .unwrap();
    for (k, partition) in batches.iter().enumerate() {
        for batch in partition {
            writer.write_and_upload(k, batch.clone()).await.unwrap();
        }
    }
    writer.finish(None).await.unwrap()
}

#[tokio::test]
async fn round_trip_many_partitions_some_empty() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(2), 3, 0);
        // Five output partitions; 1 and 3 get nothing.
        let input: Vec<Vec<RecordBatch>> = (0..5)
            .map(|k| {
                if k % 2 == 1 {
                    Vec::new()
                } else {
                    (0..20).map(|i| simple_batch(i * 100, 100)).collect()
                }
            })
            .collect();
        let manifest = write_attempt(&t.store, &location, &schema, &input, small_segments()).await;

        assert_eq!(manifest.partitions.len(), 5, "{}", t.name);
        assert_eq!(manifest.total_rows, 3 * 2000, "{}", t.name);
        for (k, partition) in manifest.partitions.iter().enumerate() {
            if k % 2 == 1 {
                assert_eq!(partition.rows, 0);
                assert!(partition.segments.is_empty());
                assert!(
                    list(&t.store, &location.partition_prefix(k))
                        .await
                        .is_empty(),
                    "{}: an empty partition writes no segment",
                    t.name
                );
            } else {
                assert_eq!(partition.rows, 2000);
                assert!(
                    partition.segments.len() > 1,
                    "{}: small segments roll over",
                    t.name
                );
            }
        }

        let reader = SpoolReader::open(Arc::clone(&t.store), location.clone(), schema.clone())
            .await
            .unwrap();
        assert_eq!(reader.manifest(), &manifest);
        for (k, expected) in input.iter().enumerate() {
            let got = read_all(&reader, k).await.unwrap();
            if expected.is_empty() {
                assert!(got.is_empty(), "{}", t.name);
            } else {
                assert_eq!(
                    concat(&schema, &got),
                    concat(&schema, expected),
                    "{}",
                    t.name
                );
            }
        }
        assert!(matches!(
            reader.read_partition(5),
            Err(SpoolError::PartitionOutOfRange { .. })
        ));
    }
}

#[tokio::test]
async fn segment_rollover_and_flush_largest() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        // A one-byte segment size: every batch is its own segment.
        let options = SpoolWriterOptions {
            segment_bytes: 1,
            max_bytes: None,
        };
        let input = vec![(0..4).map(|i| simple_batch(i * 10, 10)).collect::<Vec<_>>()];
        let manifest = write_attempt(&t.store, &location, &schema, &input, options).await;
        let segments = &manifest.partitions[0].segments;
        assert_eq!(segments.len(), 4, "{}", t.name);
        assert_eq!(
            segments.iter().map(|s| s.seq).collect::<Vec<_>>(),
            vec![0, 1, 2, 3]
        );
        assert!(segments.iter().all(|s| s.rows == 10 && s.bytes > 0));
        assert_eq!(
            manifest.total_bytes,
            segments.iter().map(|s| s.bytes).sum::<u64>()
        );

        // flush_largest writes the biggest buffer early.
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            2,
            SpoolWriterOptions::default(),
        )
        .unwrap();
        writer
            .write_and_upload(0, simple_batch(0, 10))
            .await
            .unwrap();
        writer
            .write_and_upload(1, simple_batch(0, 500))
            .await
            .unwrap();
        let before = writer.buffered_bytes();
        let segment = writer.flush_largest().unwrap().unwrap();
        assert_eq!(segment.partition(), 1);
        assert_eq!(segment.rows(), 500);
        let freed = segment.released_bytes();
        assert!(freed > 0);
        assert_eq!(writer.buffered_bytes(), before - freed);
        // Encoded but not uploaded: nothing in the store yet.
        assert_eq!(writer.bytes_written(), 0);
        assert!(list(&t.store, &location.prefix()).await.is_empty());
        let bytes = segment.bytes();
        writer
            .commit_segment(segment.upload().await.unwrap())
            .unwrap();
        assert_eq!(writer.bytes_written(), bytes);
        let objects = list(&t.store, &location.prefix()).await;
        assert_eq!(
            objects,
            BTreeSet::from([location.segment_path(1, 0).to_string()]),
            "{}",
            t.name
        );
        let manifest = writer.finish(None).await.unwrap();
        assert_eq!(manifest.partitions[0].segments.len(), 1);
        assert_eq!(manifest.partitions[1].segments.len(), 1);
        assert_eq!(manifest.total_rows, 510);
    }
}

#[tokio::test]
async fn all_partitions_empty_commit_only_a_manifest() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(1), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            3,
            SpoolWriterOptions::default(),
        )
        .unwrap();
        // A batch with no rows is skipped.
        writer
            .write_and_upload(0, simple_batch(0, 0))
            .await
            .unwrap();
        let manifest = writer.finish(None).await.unwrap();
        assert_eq!(manifest.total_rows, 0);
        assert_eq!(
            list(&t.store, &location.prefix()).await,
            BTreeSet::from([location.manifest_path().to_string()]),
            "{}",
            t.name
        );
        let reader = SpoolReader::open(Arc::clone(&t.store), location, schema)
            .await
            .unwrap();
        for k in 0..3 {
            assert!(read_all(&reader, k).await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn missing_or_partial_manifest_is_never_read() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            1,
            SpoolWriterOptions {
                segment_bytes: 1,
                max_bytes: None,
            },
        )
        .unwrap();
        writer
            .write_and_upload(0, simple_batch(0, 10))
            .await
            .unwrap();
        // The attempt dies before it commits: its segment is there, its
        // manifest is not.
        drop(writer);
        assert_eq!(list(&t.store, &location.prefix()).await.len(), 1);
        let err = SpoolReader::open(Arc::clone(&t.store), location.clone(), schema.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err, SpoolError::NotCommitted { .. }),
            "{}: {err}",
            t.name
        );

        // A partial manifest is refused, not read.
        let complete = write_attempt(
            &t.store,
            &location,
            &schema,
            &[vec![simple_batch(0, 10)]],
            SpoolWriterOptions::default(),
        )
        .await
        .to_json()
        .unwrap();
        t.store
            .put(
                &location.manifest_path(),
                PutPayload::from(complete[..complete.len() - 10].to_vec()),
            )
            .await
            .unwrap();
        let err = SpoolReader::open(Arc::clone(&t.store), location, schema)
            .await
            .unwrap_err();
        assert!(
            matches!(err, SpoolError::CorruptManifest { .. }),
            "{}: {err}",
            t.name
        );
        assert!(err.is_retryable());
    }
}

#[tokio::test]
async fn segments_not_in_the_manifest_are_ignored() {
    for t in stores() {
        let schema = simple_schema();
        let query_id = QueryId::new();
        let location = root().attempt(query_id, StageId(0), 0, 1);
        let input = vec![vec![simple_batch(0, 10)]];
        write_attempt(
            &t.store,
            &location,
            &schema,
            &input,
            SpoolWriterOptions::default(),
        )
        .await;
        // A stray segment of this attempt and a dead attempt's output.
        let stray_bytes = t
            .store
            .get(&location.segment_path(0, 0))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        t.store
            .put(&location.segment_path(0, 7), PutPayload::from(stray_bytes))
            .await
            .unwrap();
        let dead = root().attempt(query_id, StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            dead,
            schema.clone(),
            1,
            SpoolWriterOptions {
                segment_bytes: 1,
                max_bytes: None,
            },
        )
        .unwrap();
        writer
            .write_and_upload(0, simple_batch(1000, 50))
            .await
            .unwrap();
        drop(writer);

        let reader = SpoolReader::open(Arc::clone(&t.store), location, schema.clone())
            .await
            .unwrap();
        let got = read_all(&reader, 0).await.unwrap();
        assert_eq!(concat(&schema, &got), input[0][0], "{}", t.name);
    }
}

/// Commits one partition of two segments and returns its location.
async fn two_segment_attempt(store: &Arc<dyn ObjectStore>) -> (AttemptLocation, Manifest) {
    let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
    let input = vec![vec![simple_batch(0, 10), simple_batch(10, 10)]];
    let manifest = write_attempt(
        store,
        &location,
        &simple_schema(),
        &input,
        SpoolWriterOptions {
            segment_bytes: 1,
            max_bytes: None,
        },
    )
    .await;
    (location, manifest)
}

async fn expect_mismatch(store: &Arc<dyn ObjectStore>, location: &AttemptLocation, name: &str) {
    let reader = SpoolReader::open(Arc::clone(store), location.clone(), simple_schema())
        .await
        .unwrap();
    let err = read_all(&reader, 0).await.unwrap_err();
    assert!(
        matches!(err, SpoolError::ReadMismatch { .. }),
        "{name}: {err}"
    );
    assert!(err.is_retryable(), "{name}");
}

#[tokio::test]
async fn truncated_segment_is_a_retryable_mismatch() {
    for t in stores() {
        let (location, _) = two_segment_attempt(&t.store).await;
        let path = location.segment_path(0, 1);
        let bytes = t.store.get(&path).await.unwrap().bytes().await.unwrap();
        t.store
            .put(&path, PutPayload::from(bytes.slice(..bytes.len() / 2)))
            .await
            .unwrap();
        expect_mismatch(&t.store, &location, t.name).await;
    }
}

#[tokio::test]
async fn missing_segment_is_a_retryable_mismatch() {
    for t in stores() {
        let (location, _) = two_segment_attempt(&t.store).await;
        t.store.delete(&location.segment_path(0, 0)).await.unwrap();
        expect_mismatch(&t.store, &location, t.name).await;
    }
}

#[tokio::test]
async fn segment_checksums_are_recorded_and_verified() {
    for t in stores() {
        let (location, manifest) = two_segment_attempt(&t.store).await;
        for segment in &manifest.partitions[0].segments {
            let path = location.segment_path(0, segment.seq);
            let bytes = t.store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(segment.crc32c, Some(segment_checksum(&bytes)), "{}", t.name);
        }

        // A valid segment with the same size and rows but other content (the
        // second segment's names with one letter replaced): the byte and row
        // checks pass, only the checksum catches it.
        let second = simple_batch(10, 10);
        let names = second
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .map(|name| name.map(|n| n.replace('a', "b")))
            .collect::<StringArray>();
        let altered = RecordBatch::try_new(
            simple_schema(),
            vec![second.column(0).clone(), Arc::new(names) as ArrayRef],
        )
        .unwrap();
        let other = root().attempt(QueryId::new(), StageId(0), 0, 0);
        write_attempt(
            &t.store,
            &other,
            &simple_schema(),
            &[vec![altered]],
            SpoolWriterOptions::default(),
        )
        .await;
        let swapped = t
            .store
            .get(&other.segment_path(0, 0))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let path = location.segment_path(0, 1);
        let original = t.store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(swapped.len(), original.len(), "{}", t.name);
        assert_ne!(swapped, original);
        t.store.put(&path, PutPayload::from(swapped)).await.unwrap();
        let reader = SpoolReader::open(Arc::clone(&t.store), location.clone(), simple_schema())
            .await
            .unwrap();
        let err = read_all(&reader, 0).await.unwrap_err();
        assert!(
            matches!(&err, SpoolError::ReadMismatch { message, .. } if message.contains("CRC-32C")),
            "{}: {err}",
            t.name
        );
        assert!(err.is_retryable());

        // A flipped byte in the body is caught before decoding.
        let mut flipped = original.to_vec();
        let mid = flipped.len() / 2;
        flipped[mid] ^= 0x01;
        t.store.put(&path, PutPayload::from(flipped)).await.unwrap();
        let err = read_all(&reader, 0).await.unwrap_err();
        assert!(
            matches!(&err, SpoolError::ReadMismatch { message, .. } if message.contains("CRC-32C")),
            "{}: {err}",
            t.name
        );

        // A manifest without checksums is read without verifying them.
        t.store
            .put(&path, PutPayload::from(original))
            .await
            .unwrap();
        let mut unchecked = manifest.clone();
        for segment in &mut unchecked.partitions[0].segments {
            segment.crc32c = None;
        }
        t.store
            .put(
                &location.manifest_path(),
                PutPayload::from(unchecked.to_json().unwrap()),
            )
            .await
            .unwrap();
        let reader = SpoolReader::open(Arc::clone(&t.store), location.clone(), simple_schema())
            .await
            .unwrap();
        let got = read_all(&reader, 0).await.unwrap();
        assert_eq!(
            concat(&simple_schema(), &got),
            concat(
                &simple_schema(),
                &[simple_batch(0, 10), simple_batch(10, 10)]
            ),
            "{}",
            t.name
        );
    }
}

#[tokio::test]
async fn row_count_mismatch_is_detected() {
    for t in stores() {
        let (location, mut manifest) = two_segment_attempt(&t.store).await;
        // A manifest that is consistent with itself but lists one row more
        // in the second segment than it holds.
        manifest.partitions[0].segments[1].rows += 1;
        manifest.partitions[0].rows += 1;
        manifest.total_rows += 1;
        t.store
            .put(
                &location.manifest_path(),
                PutPayload::from(manifest.to_json().unwrap()),
            )
            .await
            .unwrap();
        expect_mismatch(&t.store, &location, t.name).await;

        // And one row fewer.
        manifest.partitions[0].segments[1].rows -= 2;
        manifest.partitions[0].rows -= 2;
        manifest.total_rows -= 2;
        t.store
            .put(
                &location.manifest_path(),
                PutPayload::from(manifest.to_json().unwrap()),
            )
            .await
            .unwrap();
        expect_mismatch(&t.store, &location, t.name).await;
    }
}

#[tokio::test]
async fn budget_is_refused_past_the_limit() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            1,
            SpoolWriterOptions {
                segment_bytes: 1,
                max_bytes: Some(100),
            },
        )
        .unwrap();
        let err = writer
            .write_and_upload(0, simple_batch(0, 1000))
            .await
            .unwrap_err();
        assert!(
            matches!(err, SpoolError::BudgetExceeded { limit: 100, .. }),
            "{}: {err}",
            t.name
        );
        assert!(!err.is_retryable());
        assert!(err.to_string().contains("exchange spool limit"));
        assert!(list(&t.store, &location.prefix()).await.is_empty());

        // Within the budget it writes; finish refuses once it would pass.
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let one = {
            let probe = root().attempt(QueryId::new(), StageId(0), 0, 0);
            write_attempt(
                &t.store,
                &probe,
                &schema,
                &[vec![simple_batch(0, 100)]],
                SpoolWriterOptions::default(),
            )
            .await
            .total_bytes
        };
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            2,
            SpoolWriterOptions {
                segment_bytes: usize::MAX,
                max_bytes: Some(one + one / 2),
            },
        )
        .unwrap();
        writer
            .write_and_upload(0, simple_batch(0, 100))
            .await
            .unwrap();
        writer
            .write_and_upload(1, simple_batch(0, 100))
            .await
            .unwrap();
        let err = writer.finish(None).await.unwrap_err();
        assert!(matches!(err, SpoolError::BudgetExceeded { .. }), "{err}");
        assert!(
            SpoolReader::open(Arc::clone(&t.store), location, schema.clone())
                .await
                .is_err(),
            "{}: a refused attempt never commits",
            t.name
        );

        // Pending segments count against the budget before they are uploaded.
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            2,
            SpoolWriterOptions {
                segment_bytes: 1,
                max_bytes: Some(one + one / 2),
            },
        )
        .unwrap();
        let pending = writer.write(0, simple_batch(0, 100)).unwrap();
        assert!(pending.is_some());
        let err = writer.write(1, simple_batch(0, 100)).unwrap_err();
        assert!(matches!(err, SpoolError::BudgetExceeded { .. }), "{err}");
        assert!(list(&t.store, &location.prefix()).await.is_empty());
    }
}

#[tokio::test]
async fn schema_fingerprint_mismatch() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        write_attempt(
            &t.store,
            &location,
            &schema,
            &[vec![simple_batch(0, 10)]],
            SpoolWriterOptions::default(),
        )
        .await;
        let other: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let err = SpoolReader::open(Arc::clone(&t.store), location.clone(), other.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err, SpoolError::SchemaMismatch { .. }),
            "{}: {err}",
            t.name
        );
        assert!(!err.is_retryable());

        // The writer refuses a batch of another schema.
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            root().attempt(QueryId::new(), StageId(0), 0, 0),
            other,
            1,
            SpoolWriterOptions::default(),
        )
        .unwrap();
        let err = writer
            .write_and_upload(0, simple_batch(0, 10))
            .await
            .unwrap_err();
        assert!(matches!(err, SpoolError::SchemaMismatch { .. }), "{err}");
        assert!(matches!(
            writer.write_and_upload(1, simple_batch(0, 10)).await,
            Err(SpoolError::PartitionOutOfRange { .. })
        ));
    }
}

/// `write` compares column types only: other names and nullability flags
/// are accepted and read back under the writer's schema, but nulls in a
/// column the writer declares non-nullable are refused.
#[tokio::test]
async fn write_compares_types_not_names_and_refuses_nulls_in_non_nullable() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            1,
            SpoolWriterOptions::default(),
        )
        .unwrap();
        // Renamed, and `id` nullable in the batch's schema but with no nulls.
        let renamed = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Utf8, true),
        ]));
        let batch = simple_batch(0, 10);
        let renamed_batch = RecordBatch::try_new(renamed, batch.columns().to_vec()).unwrap();
        writer.write_and_upload(0, renamed_batch).await.unwrap();

        // A null in `id`, which the writer's schema declares non-nullable.
        let nullable = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let with_null = RecordBatch::try_new(
            nullable,
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), Some("b")])) as ArrayRef,
            ],
        )
        .unwrap();
        let err = writer.write_and_upload(0, with_null).await.unwrap_err();
        assert!(
            matches!(&err, SpoolError::NullsInNonNullableColumn { column } if column == "id"),
            "{}: {err}",
            t.name
        );
        assert!(!err.is_retryable());

        writer.finish(None).await.unwrap();
        let reader = SpoolReader::open(Arc::clone(&t.store), location, schema.clone())
            .await
            .unwrap();
        let got = read_all(&reader, 0).await.unwrap();
        assert_eq!(got[0].schema(), schema, "{}", t.name);
        assert_eq!(concat(&schema, &got), batch, "{}", t.name);
    }
}

#[tokio::test]
async fn segments_commit_in_any_order_and_finish_needs_them_all() {
    for t in stores() {
        let schema = simple_schema();
        let one_byte = SpoolWriterOptions {
            segment_bytes: 1,
            max_bytes: None,
        };
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            1,
            one_byte.clone(),
        )
        .unwrap();
        let input = [simple_batch(0, 10), simple_batch(10, 10)];
        let first = writer.write(0, input[0].clone()).unwrap().unwrap();
        let second = writer.write(0, input[1].clone()).unwrap().unwrap();
        assert_eq!(writer.pending_segments(), 2);
        assert_eq!(writer.buffered_bytes(), 0);
        assert_eq!(first.path(), &location.segment_path(0, 0));
        assert_eq!(second.path(), &location.segment_path(0, 1));
        // Upload both at once, and commit the second first.
        let (first, second) = tokio::join!(first.upload(), second.upload());
        writer.commit_segment(second.unwrap()).unwrap();
        writer.commit_segment(first.unwrap()).unwrap();
        assert_eq!(writer.pending_segments(), 0);
        let manifest = writer.finish(None).await.unwrap();
        let seqs: Vec<u32> = manifest.partitions[0]
            .segments
            .iter()
            .map(|s| s.seq)
            .collect();
        assert_eq!(seqs, vec![0, 1], "{}", t.name);
        let reader = SpoolReader::open(Arc::clone(&t.store), location, schema.clone())
            .await
            .unwrap();
        assert_eq!(
            read_all(&reader, 0).await.unwrap(),
            input.to_vec(),
            "{}",
            t.name
        );

        // A segment that is never committed (its upload failed, say) keeps
        // the attempt from committing.
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let mut writer = SpoolWriter::new(
            Arc::clone(&t.store),
            location.clone(),
            schema.clone(),
            1,
            one_byte.clone(),
        )
        .unwrap();
        drop(writer.write(0, simple_batch(0, 10)).unwrap().unwrap());
        let err = writer.finish(None).await.unwrap_err();
        assert!(
            matches!(err, SpoolError::SegmentsPending { count: 1 }),
            "{}: {err}",
            t.name
        );
        assert!(!err.is_retryable());
        assert!(matches!(
            SpoolReader::open(Arc::clone(&t.store), location, schema.clone()).await,
            Err(SpoolError::NotCommitted { .. })
        ));

        // A segment can only be committed to the writer that encoded it.
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        let new_writer = |location: &AttemptLocation| {
            SpoolWriter::new(
                Arc::clone(&t.store),
                location.clone(),
                schema.clone(),
                1,
                one_byte.clone(),
            )
            .unwrap()
        };
        let mut writer = new_writer(&location);
        let mut other_attempt = new_writer(&root().attempt(QueryId::new(), StageId(0), 0, 1));
        let mut same_location = new_writer(&location);
        let segment = writer.write(0, simple_batch(0, 10)).unwrap().unwrap();
        let err = other_attempt
            .commit_segment(segment.upload().await.unwrap())
            .unwrap_err();
        assert!(matches!(err, SpoolError::UnknownSegment { .. }), "{err}");
        let segment = writer.write(0, simple_batch(0, 10)).unwrap().unwrap();
        let err = same_location
            .commit_segment(segment.upload().await.unwrap())
            .unwrap_err();
        assert!(matches!(err, SpoolError::UnknownSegment { .. }), "{err}");
        assert_eq!(writer.pending_segments(), 2);
    }
}

/// Holds `put`s to paths that contain `gate` until [`GatedStore::open`],
/// and records the most `put`s in flight at once.
#[derive(Debug)]
struct GatedStore {
    inner: Arc<dyn ObjectStore>,
    gate: &'static str,
    open: tokio::sync::Semaphore,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl GatedStore {
    fn new(gate: &'static str) -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            gate,
            open: tokio::sync::Semaphore::new(0),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        }
    }

    fn open(&self) {
        self.open.add_permits(tokio::sync::Semaphore::MAX_PERMITS);
    }
}

impl std::fmt::Display for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GatedStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        if location.as_ref().contains(self.gate) {
            drop(self.open.acquire().await.unwrap());
        }
        let result = self.inner.put_opts(location, payload, opts).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        result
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
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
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

/// Several producers share one writer behind a lock, as step 3's pumpers
/// will. A stalled upload of one partition holds up neither the other
/// partitions' writes nor their uploads.
#[tokio::test]
async fn shared_writer_uploads_partitions_concurrently() {
    let gated = Arc::new(GatedStore::new("part-0/"));
    let store: Arc<dyn ObjectStore> = gated.clone();
    let schema = simple_schema();
    let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
    const PARTITIONS: usize = 4;
    const BATCHES: usize = 3;
    let writer = Arc::new(std::sync::Mutex::new(
        SpoolWriter::new(
            Arc::clone(&store),
            location.clone(),
            schema.clone(),
            PARTITIONS,
            SpoolWriterOptions {
                segment_bytes: 1,
                max_bytes: None,
            },
        )
        .unwrap(),
    ));
    let batch = |k: usize, i: usize| simple_batch((k * 1000 + i * 10) as i64, 10);
    let mut pumpers: Vec<_> = (0..PARTITIONS)
        .map(|k| {
            let writer = Arc::clone(&writer);
            tokio::spawn(async move {
                for i in 0..BATCHES {
                    let pending = writer.lock().unwrap().write(k, batch(k, i))?;
                    if let Some(segment) = pending {
                        let uploaded = segment.upload().await?;
                        writer.lock().unwrap().commit_segment(uploaded)?;
                    }
                }
                Ok::<_, SpoolError>(())
            })
        })
        .collect();

    // Partitions 1.. finish while partition 0's first upload is held.
    for pumper in pumpers.drain(1..) {
        tokio::time::timeout(Duration::from_secs(5), pumper)
            .await
            .expect("other partitions are not blocked")
            .unwrap()
            .unwrap();
    }
    assert!(!pumpers[0].is_finished());
    assert_eq!(writer.lock().unwrap().pending_segments(), 1);
    assert!(gated.max_in_flight.load(Ordering::SeqCst) >= 2);

    gated.open();
    pumpers.remove(0).await.unwrap().unwrap();
    let writer = Arc::into_inner(writer).unwrap().into_inner().unwrap();
    assert_eq!(writer.pending_segments(), 0);
    let manifest = writer.finish(None).await.unwrap();
    assert_eq!(manifest.total_rows, (PARTITIONS * BATCHES * 10) as u64);

    let reader = SpoolReader::open(store, location, schema).await.unwrap();
    for (k, partition) in manifest.partitions.iter().enumerate() {
        assert_eq!(partition.segments.len(), BATCHES);
        let expected: Vec<RecordBatch> = (0..BATCHES).map(|i| batch(k, i)).collect();
        assert_eq!(
            read_all(&reader, k).await.unwrap(),
            expected,
            "partition {k}"
        );
    }
}

#[tokio::test]
async fn concurrent_attempts_write_to_distinct_prefixes() {
    for t in stores() {
        let schema = simple_schema();
        let query_id = QueryId::new();
        let first = root().attempt(query_id, StageId(4), 2, 0);
        let second = root().attempt(query_id, StageId(4), 2, 1);
        let input_a: Vec<Vec<RecordBatch>> = vec![
            (0..10).map(|i| simple_batch(i * 10, 10)).collect(),
            vec![simple_batch(500, 5)],
        ];
        let input_b: Vec<Vec<RecordBatch>> = vec![
            (0..10).map(|i| simple_batch(10_000 + i * 10, 10)).collect(),
            vec![],
        ];
        let (manifest_a, manifest_b) = tokio::join!(
            write_attempt(&t.store, &first, &schema, &input_a, small_segments()),
            write_attempt(&t.store, &second, &schema, &input_b, small_segments()),
        );
        assert_eq!(manifest_a.attempt, 0);
        assert_eq!(manifest_b.attempt, 1);

        let objects_a = list(&t.store, &first.prefix()).await;
        let objects_b = list(&t.store, &second.prefix()).await;
        assert!(objects_a.is_disjoint(&objects_b), "{}", t.name);
        let task = root().task_prefix(query_id, StageId(4), 2);
        assert_eq!(
            list(&t.store, &task).await.len(),
            objects_a.len() + objects_b.len()
        );

        for (location, input) in [(&first, &input_a), (&second, &input_b)] {
            let reader = SpoolReader::open(Arc::clone(&t.store), location.clone(), schema.clone())
                .await
                .unwrap();
            for (k, expected) in input.iter().enumerate() {
                let got = read_all(&reader, k).await.unwrap();
                if expected.is_empty() {
                    assert!(got.is_empty());
                } else {
                    assert_eq!(
                        concat(&schema, &got),
                        concat(&schema, expected),
                        "{}",
                        t.name
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn cleanup_by_prefix() {
    for t in stores() {
        let schema = simple_schema();
        let query_id = QueryId::new();
        let other_query = QueryId::new();
        let input = vec![vec![simple_batch(0, 10), simple_batch(10, 10)]];
        let options = || SpoolWriterOptions {
            segment_bytes: 1,
            max_bytes: None,
        };
        let a1 = root().attempt(query_id, StageId(0), 0, 1);
        let a10 = root().attempt(query_id, StageId(0), 0, 10);
        let s1 = root().attempt(query_id, StageId(1), 0, 0);
        let other = root().attempt(other_query, StageId(0), 0, 0);
        for location in [&a1, &a10, &s1, &other] {
            write_attempt(&t.store, location, &schema, &input, options()).await;
        }

        // An attempt: two segments and the manifest. Attempt 10 survives.
        let stats = delete_prefix(&t.store, &a1.prefix()).await.unwrap();
        assert_eq!(stats.objects, 3, "{}", t.name);
        assert!(stats.bytes > 0);
        assert!(list(&t.store, &a1.prefix()).await.is_empty());
        assert_eq!(list(&t.store, &a10.prefix()).await.len(), 3, "{}", t.name);

        // A stage.
        let stats = delete_prefix(&t.store, &root().stage_prefix(query_id, StageId(1)))
            .await
            .unwrap();
        assert_eq!(stats.objects, 3);

        // The query: everything left of it, nothing of the other query.
        let stats = delete_prefix(&t.store, &root().query_prefix(query_id))
            .await
            .unwrap();
        assert_eq!(stats.objects, 3);
        assert!(list(&t.store, &root().query_prefix(query_id))
            .await
            .is_empty());
        assert_eq!(list(&t.store, &other.prefix()).await.len(), 3);

        // Deleting again is a no-op; the store root is refused.
        let stats = delete_prefix(&t.store, &root().query_prefix(query_id))
            .await
            .unwrap();
        assert_eq!(stats.objects, 0);
        assert!(matches!(
            delete_prefix(&t.store, &Path::default()).await,
            Err(SpoolError::InvalidPrefix(_))
        ));
    }
}

/// Reads the compression codec of the first record batch message of an
/// Arrow IPC stream with no dictionaries.
fn record_batch_codec(bytes: &[u8]) -> Option<arrow::ipc::CompressionType> {
    let mut offset = 0;
    loop {
        assert_eq!(
            &bytes[offset..offset + 4],
            &[0xff; 4],
            "continuation marker"
        );
        let len = i32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let start = offset + 8;
        let message = arrow::ipc::root_as_message(&bytes[start..start + len]).unwrap();
        if let Some(batch) = message.header_as_record_batch() {
            return batch.compression().map(|c| c.codec());
        }
        offset = start + len + message.bodyLength() as usize;
    }
}

#[tokio::test]
async fn segments_are_lz4_compressed() {
    for t in stores() {
        let schema = simple_schema();
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        // Very compressible: the same name on every row.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![7; 10_000])) as ArrayRef,
                Arc::new(StringArray::from(vec!["the same string"; 10_000])) as ArrayRef,
            ],
        )
        .unwrap();
        let manifest = write_attempt(
            &t.store,
            &location,
            &schema,
            &[vec![batch.clone()]],
            SpoolWriterOptions::default(),
        )
        .await;
        let segment = t
            .store
            .get(&location.segment_path(0, 0))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(
            record_batch_codec(&segment),
            Some(arrow::ipc::CompressionType::LZ4_FRAME),
            "{}",
            t.name
        );
        let raw = batch.get_array_memory_size() as u64;
        assert!(
            manifest.total_bytes * 5 < raw,
            "{}: {} bytes for {raw} bytes in memory",
            t.name,
            manifest.total_bytes
        );
    }
}

/// A schema with the types the engine produces beyond flat primitives:
/// string views, dictionaries, nested lists, structs and maps, decimals and
/// time zones.
fn rich_schema() -> SchemaRef {
    let struct_fields = vec![
        Field::new("x", DataType::Int32, true),
        Field::new("y", DataType::Utf8, true),
    ];
    let map_entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ]
            .into(),
        ),
        false,
    );
    Arc::new(Schema::new(vec![
        Field::new("view", DataType::Utf8View, true),
        Field::new(
            "dict",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
        Field::new(
            "list",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
        Field::new("struct", DataType::Struct(struct_fields.into()), true),
        Field::new("map", DataType::Map(Arc::new(map_entries), false), true),
        Field::new("decimal", DataType::Decimal128(15, 2), true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("date", DataType::Date32, true),
        Field::new("flag", DataType::Boolean, true),
    ]))
}

/// A batch of `rich_schema`; `dictionary` picks the dictionary values so
/// batches of one segment can carry different dictionaries.
fn rich_batch(seed: i32, dictionary: &[&str]) -> RecordBatch {
    let n = 6;
    let view: ArrayRef =
        Arc::new(StringViewArray::from_iter((0..n).map(|i| {
            (i != 2).then(|| format!("a string longer than twelve bytes {seed}-{i}"))
        })));
    let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(0), Some(1), None, Some(0), Some(1), Some(0)]),
        Arc::new(StringArray::from(dictionary.to_vec())),
    ));
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..n).map(|i| {
            (i != 3).then(|| {
                (0..i)
                    .map(|j| Some(i64::from(seed) + j as i64))
                    .collect::<Vec<_>>()
            })
        }),
    ));
    let strukt: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("x", DataType::Int32, true)),
            Arc::new(Int32Array::from_iter((0..n).map(|i| Some(seed + i)))) as ArrayRef,
        ),
        (
            Arc::new(Field::new("y", DataType::Utf8, true)),
            Arc::new(StringArray::from_iter(
                (0..n).map(|i| (i % 2 == 0).then_some("y")),
            )) as ArrayRef,
        ),
    ]));
    let mut map = MapBuilder::new(
        None,
        StringBuilder::new(),
        arrow::array::Int32Builder::new(),
    );
    for i in 0..n {
        for j in 0..i % 3 {
            map.keys().append_value(format!("k{j}"));
            map.values().append_value(seed + j);
        }
        map.append(i != 4).unwrap();
    }
    let map: ArrayRef = Arc::new(map.finish());
    let decimal: ArrayRef = Arc::new(
        Decimal128Array::from_iter((0..n).map(|i| Some(i128::from(seed) * 100 + i128::from(i))))
            .with_precision_and_scale(15, 2)
            .unwrap(),
    );
    let ts: ArrayRef = Arc::new(
        TimestampMicrosecondArray::from_iter(
            (0..n).map(|i| Some(1_700_000_000_000_000 + i64::from(i))),
        )
        .with_timezone("UTC"),
    );
    let date: ArrayRef = Arc::new(Date32Array::from_iter((0..n).map(|i| Some(19_000 + i))));
    let flag: ArrayRef = Arc::new(BooleanArray::from_iter(
        (0..n).map(|i| (i != 1).then_some(i % 2 == 0)),
    ));
    RecordBatch::try_new(
        rich_schema(),
        vec![view, dict, list, strukt, map, decimal, ts, date, flag],
    )
    .unwrap()
}

#[tokio::test]
async fn nested_dictionary_and_view_types_round_trip() {
    for t in stores() {
        let schema = rich_schema();
        let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
        // Both batches land in one segment with different dictionaries.
        let input = vec![
            vec![
                rich_batch(1, &["red", "green"]),
                rich_batch(2, &["blue", "cyan"]),
            ],
            vec![rich_batch(3, &["x", "y"])],
        ];
        let manifest = write_attempt(
            &t.store,
            &location,
            &schema,
            &input,
            SpoolWriterOptions::default(),
        )
        .await;
        assert_eq!(manifest.partitions[0].segments.len(), 1);
        let reader = SpoolReader::open(Arc::clone(&t.store), location, schema.clone())
            .await
            .unwrap();
        for (k, expected) in input.iter().enumerate() {
            let got = read_all(&reader, k).await.unwrap();
            assert_eq!(got.len(), expected.len(), "{}", t.name);
            for (got, expected) in got.iter().zip(expected) {
                assert_eq!(got, expected, "{}", t.name);
            }
        }
    }
}

/// Counts `get` calls, to see how far the reader reads ahead.
#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    gets: AtomicUsize,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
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
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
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

#[tokio::test]
async fn reader_prefetches_one_segment() {
    let counting = Arc::new(CountingStore {
        inner: Arc::new(InMemory::new()),
        gets: AtomicUsize::new(0),
    });
    let store: Arc<dyn ObjectStore> = counting.clone();
    let schema = simple_schema();
    let location = root().attempt(QueryId::new(), StageId(0), 0, 0);
    let input = vec![(0..5).map(|i| simple_batch(i * 10, 10)).collect::<Vec<_>>()];
    write_attempt(
        &store,
        &location,
        &schema,
        &input,
        SpoolWriterOptions {
            segment_bytes: 1,
            max_bytes: None,
        },
    )
    .await;
    let reader = SpoolReader::open(Arc::clone(&store), location, schema.clone())
        .await
        .unwrap();
    assert_eq!(counting.gets.load(Ordering::SeqCst), 1, "the manifest");

    let mut stream = reader.read_partition(0).unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first, input[0][0]);
    // The first segment and the prefetched second, and nothing more, while
    // the consumer holds the first batch.
    for _ in 0..50 {
        if counting.gets.load(Ordering::SeqCst) >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(counting.gets.load(Ordering::SeqCst), 3);

    let rest: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(rest.len(), 4);
    assert_eq!(counting.gets.load(Ordering::SeqCst), 6);
}
