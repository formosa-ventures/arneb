//! Files the filters rule out are not opened. A file that must stay closed
//! does not exist in these tables, so opening it fails the scan.

use arneb_common::stream::collect_stream;
use arneb_common::types::ScalarValue;
use arneb_common::{BloomFilter, Domain};
use arneb_execution::{DynamicFilterDomain, ScanContext};
use arneb_planner::PlanExpr;

use crate::scan_tests::{eq, scan_rows};
use crate::scan_tests_deletes::{data, positions, uri, File, Table, ABC};

fn closed(f: File) -> File {
    File { bytes: None, ..f }
}

/// The file's manifest must not be read either.
fn unread(f: File) -> File {
    File {
        summary: true,
        no_manifest: true,
        ..closed(f)
    }
}

/// Reads the files of region 1.
fn region_one() -> ScanContext {
    ScanContext {
        skip_filters: vec![eq(2, ScalarValue::Int64(1))].into(),
        ..Default::default()
    }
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
    if files.iter().any(|f| f.no_manifest) {
        // Read at once for more partitions, see `few_manifests_are_read_at_once`.
        return one;
    }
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

#[tokio::test]
async fn manifests_of_other_partitions_are_not_read() {
    let summarized = |f| File { summary: true, ..f };
    let mut files = vec![
        unread(data("a", 1, &ABC).in_region(2)),
        summarized(data("b", 1, &ABC).in_region(1)),
        unread(data("c", 1, &ABC).in_region(3)),
        // Of another partition spec, which says nothing about the region.
        summarized(data("d", 1, &[(4, None)])),
    ];
    assert_eq!(ids(&files, region_one()).await, ["1", "2", "3", "4"]);

    // With deletes, the data files are planned together, those of the
    // manifests left out excepted.
    files.push(summarized(positions("p", 2, &[("b", 0)]).in_region(1)));
    files.push(summarized(closed(positions("q", 2, &[])).in_region(2)));
    assert_eq!(ids(&files, region_one()).await, ["2", "3", "4"]);

    // A delete file may name a data file of another partition.
    let named = File {
        referenced: Some(uri("b")),
        ..positions("r", 2, &[("b", 1)]).in_region(2)
    };
    files.push(summarized(named));
    assert_eq!(ids(&files, region_one()).await, ["3", "4"]);
}

#[tokio::test]
async fn a_scan_with_other_filters_reads_the_manifests_it_needs() {
    // One source, two scans of the table, as in a self-join.
    let summarized = |f| File { summary: true, ..f };
    let files = [
        summarized(data("a", 1, &ABC).in_region(1)),
        summarized(data("b", 1, &ABC).in_region(2)),
        summarized(data("c", 1, &ABC).in_region(1)),
        positions("p", 2, &[("a", 0)]).in_region(1),
        positions("q", 2, &[("b", 1)]).in_region(2),
    ];
    for files in [&files[..], &files[..3]] {
        let source = Table::new(files).await.source(1).await.unwrap();
        let one = scan_rows(&source, region_one().with_projection(vec![0])).await;
        let all = ScanContext::default().with_projection(vec![0]);
        let all = scan_rows(&source, all).await;
        if files.len() == 5 {
            assert_eq!(one, ["1", "2", "2", "3", "3"]);
            assert_eq!(all, ["1", "1", "2", "2", "3", "3", "3"]);
        } else {
            assert_eq!((one.len(), all.len()), (6, 9));
        }
    }
}

#[tokio::test]
async fn few_manifests_are_read_at_once() {
    // For the sizes of the files. That one cannot be read has to be an
    // error: the other nodes may have read it.
    let names = ["a", "b", "c", "d", "e", "f", "g", "h", "i"];
    let mut files: Vec<File> = names.iter().map(|n| unread(data(n, 1, &ABC))).collect();
    let error = Table::new(&files[..2]).await.source(4).await.err().unwrap();
    assert!(error.contains(".avro"), "{error}");

    // Nine are only read for their files.
    files[0] = data("a", 1, &ABC);
    let source = Table::new(&files).await.source(18).await.unwrap();
    assert_eq!(source.partition_count(), 18);
    assert!(source.scan(&ScanContext::default(), 0).await.is_ok());
    assert!(source.scan(&ScanContext::default(), 2).await.is_err());
}

#[tokio::test]
async fn a_file_that_cannot_be_read_is_no_error_when_ruled_out() {
    let lance = File {
        format: Some("LANCE"),
        ..closed(data("a", 1, &ABC).in_region(2))
    };
    let lance = File {
        summary: true,
        ..lance
    };
    let files = [lance, data("b", 1, &ABC).in_region(1)];
    assert_eq!(ids(&files, region_one()).await, ["1", "2", "3"]);
}

#[tokio::test]
async fn a_source_is_made_without_reading_manifests() {
    let files = [unread(data("a", 1, &ABC)), unread(data("b", 1, &ABC))];
    let source = Table::new(&files).await.source(1).await.unwrap();
    assert_eq!(source.partition_count(), 2);
    let error = source.scan(&ScanContext::default(), 1).await.err().unwrap();
    assert!(error.to_string().contains("m1.avro"), "{error}");
}
