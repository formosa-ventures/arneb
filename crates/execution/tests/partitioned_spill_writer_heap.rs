//! A partitioned spill writer keeps one compression encoder, not one per
//! partition (#317).
//!
//! With LZ4 (the default) every open partition file used to keep its own
//! encoder: a source block, an output block and a hash table, about 0.57 MB.
//! A 64-way aggregate spill held about 37 MB of them, outside the memory
//! pool.
//!
//! This file holds one test on purpose: it reads a process-wide allocation
//! counter, which another test running beside it would disturb.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::Arc;

use arneb_execution::spill::PartitionedSpillWriter;
use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as isize, Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE.fetch_add(
            new_size as isize - layout.size() as isize,
            Ordering::Relaxed,
        );
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn live() -> isize {
    LIVE.load(Ordering::Relaxed)
}

fn batch(rows: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|i| format!("row-{i}")),
            )),
        ],
    )
    .unwrap()
}

const PARTITIONS: usize = 64;
const MIB: isize = 1024 * 1024;

#[test]
fn sixty_four_open_partitions_hold_about_one_encoder_not_sixty_four() {
    assert!(
        std::env::var_os("ARNEB_SPILL_COMPRESSION").is_none(),
        "this test measures the default (LZ4) spill compression"
    );
    let batch = batch(128);
    let before = live();
    let mut writer = PartitionedSpillWriter::new(batch.schema(), PARTITIONS, "heap_test");
    for _round in 0..3 {
        for p in 0..PARTITIONS {
            writer.write_partition(p, &batch).unwrap();
        }
    }
    let held = live() - before;
    // One encoder is about 0.57 MB and each open file keeps a few KB of
    // write buffer. Sixty-four encoders were 36.9 MB.
    assert!(
        held < 2 * MIB,
        "a {PARTITIONS}-partition writer holds {held} bytes with every partition open"
    );

    let files = writer.finish().unwrap();
    let after_finish = live() - before;
    assert!(
        after_finish < MIB / 4,
        "{after_finish} bytes still held after finish()"
    );
    drop(files);
}
