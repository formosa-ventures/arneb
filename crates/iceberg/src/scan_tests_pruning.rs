//! Files the filters rule out are not opened. A file that must stay closed
//! does not exist in these tables, so opening it fails the scan.

use arneb_common::stream::collect_stream;
use arneb_common::types::ScalarValue;
use arneb_common::{BloomFilter, Domain};
use arneb_execution::{DynamicFilterDomain, ScanContext};
use arneb_planner::PlanExpr;

use crate::scan_tests::{eq, scan_rows};
use crate::scan_tests_deletes::{data, positions, File, Table, ABC};

fn closed(f: File) -> File {
    File { bytes: None, ..f }
}

/// A data file whose manifest entry has these bounds for `id`.
fn bounded(name: &'static str, lower: &[u8], upper: &[u8]) -> File {
    File {
        bounds: Some((lower.into(), upper.into())),
        ..data(name, 1, &ABC)
    }
}

async fn ids(files: &[File], ctx: ScanContext) -> Vec<String> {
    let table = Table::new(files).await;
    let ctx = ctx.with_projection(vec![0]);
    let one = scan_rows(&table.source(1).await.unwrap(), ctx.clone()).await;
    let source = table.source(16).await.unwrap();
    // Every node has to number the partitions alike.
    assert!(source.partition_count() >= files.len());
    assert_eq!(scan_rows(&source, ctx).await, one);
    one
}

fn filter(filters: Vec<PlanExpr>) -> ScanContext {
    ScanContext::default().with_filters(filters)
}

#[tokio::test]
async fn partition_values_and_bounds_keep_files_closed() {
    let files = [
        // An `int` bound, from before the column became `long`.
        bounded("a", &1i32.to_le_bytes(), &3i32.to_le_bytes()).in_region(1),
        closed(bounded("b", &4i64.to_le_bytes(), &9i64.to_le_bytes())).in_region(1),
        closed(data("c", 1, &ABC)).in_region(2),
        // Written before the table was partitioned, without statistics.
        data("d", 1, &[(2, None)]),
    ];
    let two = || eq(0, ScalarValue::Int64(2));
    let region = || eq(2, ScalarValue::Int64(1));
    // The file has no `region` column, so the filter that runs inside the
    // scan sees NULL; `skip_filters` only choose files.
    let ctx = ScanContext {
        skip_filters: vec![region()].into(),
        ..filter(vec![two()])
    };
    assert_eq!(ids(&files, ctx).await, ["2", "2"]);
}

#[tokio::test]
async fn deletes_of_a_closed_file_are_not_read() {
    let files = [
        data("a", 1, &ABC).in_region(1),
        closed(data("b", 1, &ABC)).in_region(2),
        closed(positions("p", 2, &[])).in_region(2),
    ];
    let ctx = ScanContext {
        skip_filters: vec![eq(2, ScalarValue::Int64(1))].into(),
        ..Default::default()
    };
    assert_eq!(ids(&files, ctx).await, ["1", "2", "3"]);
}

#[tokio::test]
async fn a_filter_no_row_passes_opens_nothing() {
    let files = [closed(data("a", 1, &ABC)).in_region(1)];
    let null = PlanExpr::Literal {
        value: ScalarValue::Null,
        span: None,
    };
    assert!(ids(&files, filter(vec![null])).await.is_empty());
}

#[tokio::test]
async fn a_join_filter_keeps_files_of_other_partitions_closed() {
    let files = [
        data("a", 1, &ABC).in_region(1),
        closed(data("b", 1, &ABC)).in_region(2),
    ];
    let mut bloom = BloomFilter::with_fixed_params();
    bloom.insert(&ScalarValue::Int64(1));
    let table = Table::new(&files).await;
    let source = table.source(1).await.unwrap();
    let domain = |column_index| DynamicFilterDomain {
        column_index,
        column_name: String::new(),
        domain: Domain::Bloom(bloom.clone()),
    };
    let scan = |column| {
        let ctx = ScanContext::default().with_projection(vec![0]);
        ctx.with_dynamic_filter_domains(vec![domain(column)])
    };
    // Only the second partition is scanned: the file of the first has no
    // `region` column for the bloom filter to run on.
    let batches = collect_stream(source.scan(&scan(2), 1).await.unwrap());
    assert!(batches.await.unwrap().is_empty());
    // Nothing is known about `id`, so the file is opened.
    assert!(source.scan(&scan(0), 1).await.is_err());
}
