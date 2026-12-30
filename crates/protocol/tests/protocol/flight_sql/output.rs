use arneb_common::memory_pool::{batch_memory_size, MemoryPool};
use arneb_protocol::flight_sql::encode;
use arrow::record_batch::RecordBatch;
use futures::stream;
use prost::Message;
use std::sync::Arc;
use tonic::Status;

#[tokio::test]
async fn schema_reservation_failure_releases_the_pool() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use futures::TryStreamExt;
    let pool = Arc::new(GreedyMemoryPool::new(1));
    let mut frames = encode(
        super::SAMPLE_BATCH.schema(),
        stream::pending(),
        pool.clone(),
        1024,
        1024,
    );
    let err = frames.try_next().await.unwrap_err();

    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(err.message().contains("flight-sql-output"));
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn output_reports_one_profile_per_stream() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::Int32Array;
    use futures::TryStreamExt;

    let Some(log) = super::profile::capture() else {
        return;
    };

    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let batch =
        RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from_iter_values(0..1000)) as _)])
            .unwrap();
    let frames = encode(
        batch.schema(),
        stream::iter([Ok(batch.clone())]),
        pool.clone(),
        1024,
        1024,
    );
    let data: Vec<_> = frames.try_collect().await.unwrap();
    let bytes: usize = data.iter().map(Message::encoded_len).sum();
    let peak = pool.reserved_peak();

    assert!(data.len() > 2);

    let mut failed = encode(
        batch.schema(),
        stream::iter([Err(Status::unavailable("worker lost"))]),
        pool.clone(),
        1024,
        1024,
    );
    failed.try_next().await.unwrap().unwrap();
    assert_eq!(
        failed.try_next().await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    drop(failed);

    let mut cancelled = encode(batch.schema(), stream::pending(), pool.clone(), 1024, 1024);
    cancelled.try_next().await.unwrap().unwrap();
    drop(cancelled);

    assert_eq!(pool.reserved(), 0);

    let text = log.text();
    let events: Vec<_> = text
        .lines()
        .filter(|l: &&str| l.contains("arneb::profile") && l.contains("FlightSqlOutput"))
        .collect();
    assert_eq!(events.len(), 3, "{text}");

    for (event, outcome) in events.iter().zip(["completed", "failed", "cancelled"]) {
        assert!(event.contains(outcome), "{event}");
        assert!(
            event.contains("elapsed_ms=") && event.contains("backpressure_wait_ms="),
            "{event}"
        );
    }

    for field in [
        "rows=1000".to_string(),
        "batches=1".to_string(),
        "first_batch_ms=".to_string(),
        format!("frames={}", data.len()),
        format!("split_count={}", data.len() - 2),
        format!("encoded_bytes={bytes}"),
        format!("peak_reserved_bytes={peak}"),
    ] {
        assert!(events[0].contains(&field), "{field}: {}", events[0]);
    }
}

#[tokio::test]
async fn list_frames_count_only_the_sliced_values() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::ListArray;
    use arrow::datatypes::Int32Type;
    use futures::TryStreamExt;

    let array = ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..4096).map(|i: i32| Some(vec![Some(i)])),
    );
    let batch = RecordBatch::try_from_iter([("a", Arc::new(array) as _)]).unwrap();
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));

    let encoded: Vec<_> = encode(
        batch.schema(),
        stream::iter([Ok(batch.clone())]),
        pool.clone(),
        1024,
        1024,
    )
    .try_collect()
    .await
    .unwrap();
    assert!(encoded.len() > 2);
    assert!(encoded
        .iter()
        .all(|frame: &arrow_flight::FlightData| frame.encoded_len() <= 1024));

    let decoded = arrow_flight::utils::flight_data_to_batches(&encoded).unwrap();

    assert_eq!(
        arrow::compute::concat_batches(batch.schema_ref(), &decoded).unwrap(),
        batch
    );
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn a_small_result_does_not_reserve_the_full_frame_limit() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use futures::TryStreamExt;
    let pool = Arc::new(GreedyMemoryPool::new(4096));
    let frames = encode(
        super::SAMPLE_BATCH.schema(),
        stream::iter([Ok(super::SAMPLE_BATCH.clone())]),
        pool.clone(),
        2 * 1024 * 1024,
        2 * 1024 * 1024,
    );

    assert_eq!(frames.try_collect::<Vec<_>>().await.unwrap().len(), 2);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn frames_are_bounded_and_dropping_the_stream_releases_its_budget() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::Int32Array;
    use futures::TryStreamExt;

    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let batch =
        RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from_iter_values(0..5000)) as _)])
            .unwrap();

    let frames = || {
        encode(
            batch.schema(),
            stream::iter([Ok(batch.clone())]),
            pool.clone(),
            1024,
            1024,
        )
    };

    let mut paused = frames();
    paused.try_next().await.unwrap().unwrap();
    paused.try_next().await.unwrap().unwrap();
    assert!(pool.reserved() >= batch_memory_size(&batch));
    drop(paused);

    assert_eq!(pool.reserved(), 0);

    let encoded: Vec<_> = frames().try_collect().await.unwrap();

    assert!(encoded.len() > 2);
    assert!(encoded
        .iter()
        .all(|frame: &arrow_flight::FlightData| frame.encoded_len() <= 1024));

    let decoded = arrow_flight::utils::flight_data_to_batches(&encoded).unwrap();

    assert_eq!(
        arrow::compute::concat_batches(batch.schema_ref(), &decoded).unwrap(),
        batch
    );
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn oversized_row_fails_instead_of_ending_the_stream() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::StringArray;
    use futures::TryStreamExt;
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let batch = RecordBatch::try_from_iter([(
        "s",
        Arc::new(StringArray::from(vec!["x".repeat(2048)])) as _,
    )])
    .unwrap();

    let mut frames = encode(
        batch.schema(),
        stream::iter([Ok(batch)]),
        pool.clone(),
        1024,
        1024,
    );

    frames.try_next().await.unwrap().unwrap();
    assert_eq!(
        frames.try_next().await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn a_large_row_gets_a_frame_of_its_own() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::StringArray;
    use futures::TryStreamExt;
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let sizes = [10, 10, 4000, 10, 10, 10, 4000];
    let values = sizes.map(|n: usize| "x".repeat(n));
    let batch =
        RecordBatch::try_from_iter([("s", Arc::new(StringArray::from(values.to_vec())) as _)])
            .unwrap();
    let frames: Vec<_> = encode(
        batch.schema(),
        stream::iter([Ok(batch.clone())]),
        pool.clone(),
        1024,
        8192,
    )
    .try_collect()
    .await
    .unwrap();

    let decoded = arrow_flight::utils::flight_data_to_batches(&frames).unwrap();
    for (frame, rows) in frames[1..].iter().zip(&decoded) {
        assert!(frame.encoded_len() <= 1024 || rows.num_rows() == 1);
    }
    assert_eq!(
        arrow::compute::concat_batches(batch.schema_ref(), &decoded).unwrap(),
        batch
    );
    assert_eq!(pool.reserved(), 0);
}
