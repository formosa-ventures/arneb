//! A spill writer's own buffers (the IPC encoder, and with LZ4 the frame
//! encoder's blocks and hash table) are accounted against the memory pool
//! by a fixed estimate, `SpillWriter::buffer_bytes`. Measure the heap a
//! writer keeps after writing, so the estimate follows the arrow version.
//! A test binary of its own, so no other test allocates meanwhile.

use std::sync::Arc;

use arneb_execution::spill::SpillWriter;
use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::CompressionType;

/// Bytes the C allocator has handed out and not taken back. zstd allocates
/// through it directly, so a Rust `GlobalAlloc` counter would miss it.
#[cfg(target_os = "macos")]
fn heap_in_use() -> usize {
    #[repr(C)]
    #[derive(Default)]
    struct MallocStatistics {
        blocks_in_use: u32,
        size_in_use: usize,
        max_size_in_use: usize,
        size_allocated: usize,
    }
    extern "C" {
        fn malloc_zone_statistics(zone: *mut std::ffi::c_void, stats: *mut MallocStatistics);
    }
    let mut stats = MallocStatistics::default();
    // SAFETY: a null zone asks for the sum over all zones; `stats` is a
    // valid, writable `malloc_statistics_t`.
    unsafe { malloc_zone_statistics(std::ptr::null_mut(), &mut stats) };
    stats.size_in_use
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn heap_in_use() -> usize {
    #[repr(C)]
    struct MallInfo2 {
        arena: usize,
        ordblks: usize,
        smblks: usize,
        hblks: usize,
        hblkhd: usize,
        usmblks: usize,
        fsmblks: usize,
        uordblks: usize,
        fordblks: usize,
        keepcost: usize,
    }
    extern "C" {
        fn mallinfo2() -> MallInfo2;
    }
    // SAFETY: glibc's `mallinfo2` takes no arguments and returns by value.
    let info = unsafe { mallinfo2() };
    info.uordblks + info.hblkhd
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
#[test]
fn writer_buffers_fit_the_accounted_estimate() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let rows = 64 * 1024;
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from((0..rows).collect::<Vec<i64>>())),
            Arc::new(StringArray::from(
                (0..rows).map(|i| format!("value-{i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();

    for (name, compression) in [
        ("lz4", Some(CompressionType::LZ4_FRAME)),
        ("zstd", Some(CompressionType::ZSTD)),
        ("off", None),
    ] {
        let before = heap_in_use();
        let mut writers = Vec::new();
        for i in 0..16 {
            let mut writer = SpillWriter::new_with_compression(
                Arc::clone(&schema),
                &format!("heap_{name}_{i}"),
                compression,
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.write(&batch).unwrap();
            writers.push(writer);
        }
        let per_writer = heap_in_use().saturating_sub(before) / writers.len();
        let estimate = writers[0].buffer_bytes();
        eprintln!("{name}: {per_writer} bytes kept per writer, estimate {estimate}");
        assert!(
            per_writer <= estimate,
            "{name}: a writer keeps {per_writer} bytes, more than the {estimate} accounted"
        );
        assert!(
            per_writer * 2 >= estimate,
            "{name}: a writer keeps {per_writer} bytes, under half the {estimate} accounted"
        );
    }
}
