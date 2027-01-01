//! Dynamic filters from joins whose keys are DECIMAL, or differ in type
//! (#809): in a cluster the keys of one side reach the other side's scans,
//! and the query gives the rows it gives with the filters off.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use arrow::array::{ArrayRef, Decimal128Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

mod support {
    include!("support/mod.rs");
    pub mod cluster;
}
use support::cluster::Cluster;

/// `t`: 8,000 rows in four files. `k` is 0, 1, ... and each other column is
/// `k / 2` in its own type, so every second one has a fraction where the
/// type has room for it. `d`: the 30 even `k` below 60, the same way.
fn data(dir: &Path) {
    let write = |name: String, k: Vec<i64>| {
        let halves: ArrayRef = Arc::new(
            Decimal128Array::from_iter_values(k.iter().map(|k| i128::from(*k) * 5))
                .with_precision_and_scale(20, 1)
                .unwrap(),
        );
        let mut columns: Vec<(&str, ArrayRef)> = vec![("k", Arc::new(Int64Array::from(k)))];
        for (name, data_type) in [
            ("big", DataType::Int64),
            ("small", DataType::Int32),
            ("whole", DataType::Decimal128(10, 0)),
            ("money", DataType::Decimal128(12, 2)),
            ("fine", DataType::Decimal128(18, 6)),
            ("wide", DataType::Decimal128(38, 10)),
        ] {
            columns.push((name, arrow::compute::cast(&halves, &data_type).unwrap()));
        }
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let arrays = columns.into_iter().map(|(_, array)| array).collect();
        let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
        let file = std::fs::File::create(dir.join(name)).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    };
    for i in 0..4 {
        write(
            format!("t{i}.parquet"),
            (i * 2000..i * 2000 + 2000).collect(),
        );
    }
    write("d.parquet".into(), (0..30).map(|k| k * 2 + 1).collect());
}

fn on_files(cluster: &Cluster, sql: &str) -> String {
    let dir = cluster.data();
    let dir = dir.display();
    sql.replace("@t", &format!("read_parquet('{dir}/t*.parquet')"))
        .replace("@d", &format!("read_parquet('{dir}/d.parquet')"))
}

/// The rows of `sql` on one node with dynamic filters off, as sorted text.
fn without_filters(cluster: &Cluster, sql: &str) -> Vec<String> {
    let output = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["sql", "--format", "csv", "-c", &on_files(cluster, sql)])
        .env("ARNEB_DISABLE_DF", "1")
        .output()
        .unwrap();
    assert!(output.status.success(), "{sql}: {output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    let mut rows: Vec<String> = text.lines().skip(1).map(String::from).collect();
    rows.sort();
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn decimal_and_mixed_keys_filter_the_other_side() {
    let cluster = Cluster::start(
        data,
        &[
            ("ARNEB_DISTRIBUTED_DF", "1"),
            ("RUST_LOG", "info,arneb::dynamic_filter=debug"),
        ],
    );
    let client = cluster.connect().await;
    let types = ["big", "small", "whole", "money", "fine", "wide"];
    for probe in types {
        for build in types {
            for query in [
                format!("SELECT t.k, d.k FROM @t t JOIN @d d ON t.{probe} = d.{build}"),
                format!("SELECT t.k FROM @t t WHERE t.{probe} IN (SELECT d.{build} FROM @d d)"),
            ] {
                let mark = cluster.mark();
                let messages = client
                    .simple_query(&on_files(&cluster, &query))
                    .await
                    .unwrap_or_else(|e| panic!("{query}: {e:?}\n{}", cluster.logs()));
                let mut rows: Vec<String> = messages
                    .iter()
                    .filter_map(|message| match message {
                        tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                            (0..row.len())
                                .map(|i| row.get(i).unwrap_or(""))
                                .collect::<Vec<_>>()
                                .join(","),
                        ),
                        _ => None,
                    })
                    .collect();
                rows.sort();
                assert_eq!(rows, without_filters(&cluster, &query), "{query}");
                let log = cluster.worker_logs_since(&mark);
                let filtered = log.contains("scan skip_local")
                    || log
                        .lines()
                        .any(|l| l.contains("scan resolved") && l.contains("DistinctValues(len="));
                assert!(filtered, "{query}: no filter\n{log}");
            }
        }
    }
}
