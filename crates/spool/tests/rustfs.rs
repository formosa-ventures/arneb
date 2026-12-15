//! The exchange spool on S3-compatible storage (RustFS from docker compose).
//!
//! Requires: `docker compose up -d` (starts RustFS on localhost:9000 with the
//! `warehouse` bucket).
//! Run with: `cargo test -p arneb-spool --test rustfs -- --ignored`

use std::sync::Arc;

use arneb_common::identifiers::{QueryId, StageId};
use arneb_spool::{
    delete_prefix, SpoolError, SpoolReader, SpoolRoot, SpoolWriter, SpoolWriterOptions,
};
use arrow::array::{ArrayRef, Int64Array, StringViewArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use futures::stream::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

fn rustfs() -> Arc<dyn ObjectStore> {
    Arc::new(
        AmazonS3Builder::new()
            .with_bucket_name("warehouse")
            .with_region("us-east-1")
            .with_endpoint("http://localhost:9000")
            .with_allow_http(true)
            .with_access_key_id("s3admin")
            .with_secret_access_key("s3adminsecret")
            .build()
            .expect("failed to create S3 client for RustFS"),
    )
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8View, true),
    ]))
}

fn batch(start: i64, rows: i64) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(start..start + rows)) as ArrayRef,
            Arc::new(StringViewArray::from_iter(
                (start..start + rows).map(|i| Some(format!("label number {i}"))),
            )) as ArrayRef,
        ],
    )
    .unwrap()
}

#[tokio::test]
#[ignore]
async fn spool_round_trip_mismatch_and_cleanup_on_rustfs() {
    let store = rustfs();
    let root = SpoolRoot::new(Path::from("arneb-spool-test"));
    let query_id = QueryId::new();
    let location = root.attempt(query_id, StageId(1), 0, 0);

    // Nothing committed yet.
    let err = SpoolReader::open(Arc::clone(&store), location.clone(), schema())
        .await
        .unwrap_err();
    assert!(matches!(err, SpoolError::NotCommitted { .. }), "{err}");

    let mut writer = SpoolWriter::new(
        Arc::clone(&store),
        location.clone(),
        schema(),
        3,
        SpoolWriterOptions {
            segment_bytes: 64 * 1024,
            max_bytes: None,
        },
    )
    .unwrap();
    let mut expected_rows = [0u64; 3];
    for i in 0..30 {
        let k = (i % 2) as usize * 2; // partitions 0 and 2; 1 stays empty
        writer
            .write_and_upload(k, batch(i * 1000, 1000))
            .await
            .unwrap();
        expected_rows[k] += 1000;
    }
    let manifest = writer.finish(Some("source-digest".into())).await.unwrap();
    assert_eq!(
        manifest.source_fingerprint.as_deref(),
        Some("source-digest")
    );
    assert!(manifest.partitions[0].segments.len() > 1);

    let reader = SpoolReader::open(Arc::clone(&store), location.clone(), schema())
        .await
        .unwrap();
    for (k, expected) in expected_rows.iter().enumerate() {
        let batches: Vec<RecordBatch> = reader
            .read_partition(k)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        assert_eq!(rows, *expected);
    }

    // A truncated segment is a retryable mismatch.
    let segment = location.segment_path(0, 0);
    let bytes = store.get(&segment).await.unwrap().bytes().await.unwrap();
    store
        .put(&segment, PutPayload::from(bytes.slice(..bytes.len() / 3)))
        .await
        .unwrap();
    let err = reader
        .read_partition(0)
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(matches!(err, SpoolError::ReadMismatch { .. }), "{err}");
    assert!(err.is_retryable());

    // Cleanup by the query prefix removes it all.
    let stats = delete_prefix(&store, &root.query_prefix(query_id))
        .await
        .unwrap();
    assert_eq!(
        stats.objects,
        manifest.partitions[0].segments.len() as u64
            + manifest.partitions[2].segments.len() as u64
            + 1
    );
    let left: Vec<_> = store
        .list(Some(&root.query_prefix(query_id)))
        .try_collect()
        .await
        .unwrap();
    assert!(left.is_empty());
}
