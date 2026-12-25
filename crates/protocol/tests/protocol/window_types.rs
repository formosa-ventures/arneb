//! End-to-end result types of aggregate window functions: SUM/AVG/MIN/MAX
//! OVER return the same Trino types as their GROUP BY form (BIGINT for
//! integer SUM, DECIMAL for decimal SUM/AVG, the argument type for MIN/MAX),
//! through the same `execute_query` pipeline the pgwire handler uses.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array, Int8Array,
    StringArray,
};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

/// Table `t`:
///
/// | id | grp | v    | d    | tiny | small | day        |
/// |----|-----|------|------|------|-------|------------|
/// | 1  | a   | 10   | 1.50 | 100  | 30000 | 2024-01-03 |
/// | 2  | a   | 20   | 2.00 | 100  | 30000 | 2024-01-01 |
/// | 3  | a   | 20   | 3.00 | 100  | 30000 | 2024-01-02 |
/// | 4  | b   | NULL | 4.00 | NULL | NULL  | NULL       |
/// | 5  | b   | 5    | 5.25 | -3   | -7    | 2024-02-01 |
/// | 6  | c   | 7    | NULL | NULL | NULL  | NULL       |
fn setup() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int32, false),
        Field::new("grp", ArrowDataType::Utf8, false),
        Field::new("v", ArrowDataType::Int64, true),
        Field::new("d", ArrowDataType::Decimal128(10, 2), true),
        Field::new("tiny", ArrowDataType::Int8, true),
        Field::new("small", ArrowDataType::Int16, true),
        Field::new("day", ArrowDataType::Date32, true),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
            Arc::new(StringArray::from(vec!["a", "a", "a", "b", "b", "c"])),
            Arc::new(Int64Array::from(vec![
                Some(10),
                Some(20),
                Some(20),
                None,
                Some(5),
                Some(7),
            ])),
            Arc::new(
                Decimal128Array::from(vec![
                    Some(150),
                    Some(200),
                    Some(300),
                    Some(400),
                    Some(525),
                    None,
                ])
                .with_precision_and_scale(10, 2)
                .unwrap(),
            ),
            Arc::new(Int8Array::from(vec![
                Some(100),
                Some(100),
                Some(100),
                None,
                Some(-3),
                None,
            ])),
            Arc::new(Int16Array::from(vec![
                Some(30000),
                Some(30000),
                Some(30000),
                None,
                Some(-7),
                None,
            ])),
            // Days since 1970-01-01: 2024-01-03, 01-01, 01-02, NULL, 02-01, NULL.
            Arc::new(Date32Array::from(vec![
                Some(19725),
                Some(19723),
                Some(19724),
                None,
                Some(19754),
                None,
            ])),
        ],
    )
    .unwrap();

    let col = |name: &str, data_type: DataType, nullable: bool| ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable,
    };
    let table = Arc::new(MemoryTable::new(
        vec![
            col("id", DataType::Int32, false),
            col("grp", DataType::Utf8, false),
            col("v", DataType::Int64, true),
            col(
                "d",
                DataType::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            col("tiny", DataType::Int8, true),
            col("small", DataType::Int16, true),
            col("day", DataType::Date32, true),
        ],
        vec![batch],
    ));

    let schema = Arc::new(MemorySchema::new());
    schema.register_table("t", table);
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
    let catalog_manager = Arc::new(CatalogManager::new("memory", "default"));
    catalog_manager.register_catalog("memory", catalog);
    let registry = ConnectorRegistry::new();
    registry.register("memory", Arc::new(factory));
    (catalog_manager, Arc::new(registry))
}

async fn try_query(sql: &str) -> Result<(Vec<ArrowDataType>, Vec<Vec<String>>), String> {
    let (cm, cr) = setup();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, &cm, &cr, None, &pool)
        .await
        .map_err(|e| e.to_string())?;
    let types = batches
        .first()
        .map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect()
        })
        .unwrap_or_default();
    let mut rows = Vec::new();
    for batch in &batches {
        for r in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|c: &ArrayRef| {
                        if c.is_null(r) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(c, r).unwrap()
                        }
                    })
                    .collect(),
            );
        }
    }
    Ok((types, rows))
}

/// Run `sql`, returning the result column types and every cell as text
/// (`NULL` for nulls).
async fn query(sql: &str) -> (Vec<ArrowDataType>, Vec<Vec<String>>) {
    try_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}\n{e}"))
}

fn rows(cells: &[&[&str]]) -> Vec<Vec<String>> {
    cells
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect()
}

#[tokio::test]
async fn aggregates_over_whole_partition() {
    let (types, got) = query(
        "SELECT id, sum(v) OVER (PARTITION BY grp), count(v) OVER (PARTITION BY grp), \
         count(*) OVER (), min(v) OVER (PARTITION BY grp), max(grp) OVER () \
         FROM t ORDER BY id",
    )
    .await;
    assert_eq!(
        types[1..],
        [
            ArrowDataType::Int64,
            ArrowDataType::Int64,
            ArrowDataType::Int64,
            ArrowDataType::Int64,
            ArrowDataType::Utf8,
        ]
    );
    assert_eq!(
        got,
        rows(&[
            &["1", "50", "3", "6", "10", "c"],
            &["2", "50", "3", "6", "10", "c"],
            &["3", "50", "3", "6", "10", "c"],
            &["4", "5", "1", "6", "5", "c"],
            &["5", "5", "1", "6", "5", "c"],
            &["6", "7", "1", "6", "7", "c"],
        ])
    );
}

#[tokio::test]
async fn decimal_aggregates_keep_trino_types() {
    let (types, got) = query(
        "SELECT id, sum(d) OVER (PARTITION BY grp), avg(d) OVER (PARTITION BY grp) \
         FROM t ORDER BY id",
    )
    .await;
    assert_eq!(
        types[1..],
        [
            ArrowDataType::Decimal128(38, 2),
            ArrowDataType::Decimal128(10, 2),
        ]
    );
    // avg rounds half up: 6.50 / 3 = 2.1666.. -> 2.17, 9.25 / 2 = 4.625 -> 4.63.
    assert_eq!(
        got,
        rows(&[
            &["1", "6.50", "2.17"],
            &["2", "6.50", "2.17"],
            &["3", "6.50", "2.17"],
            &["4", "9.25", "4.63"],
            &["5", "9.25", "4.63"],
            &["6", "NULL", "NULL"],
        ])
    );
}

#[tokio::test]
async fn running_decimal_sum_is_exact_and_includes_peers() {
    let (types, got) =
        query("SELECT id, sum(d) OVER (PARTITION BY grp ORDER BY v) FROM t ORDER BY id").await;
    assert_eq!(types[1], ArrowDataType::Decimal128(38, 2));
    // ids 2 and 3 tie on v = 20, so both see 1.50 + 2.00 + 3.00.
    assert_eq!(
        got,
        rows(&[
            &["1", "1.50"],
            &["2", "6.50"],
            &["3", "6.50"],
            &["4", "9.25"],
            &["5", "5.25"],
            &["6", "NULL"],
        ])
    );
}

#[tokio::test]
async fn small_int_sum_avg_widen() {
    let (types, got) = query(
        "SELECT id, sum(tiny) OVER (PARTITION BY grp), sum(small) OVER (PARTITION BY grp ORDER BY v), \
         avg(small) OVER (PARTITION BY grp) FROM t ORDER BY id",
    )
    .await;
    assert_eq!(
        types[1..],
        [
            ArrowDataType::Int64,
            ArrowDataType::Int64,
            ArrowDataType::Float64,
        ]
    );
    // Totals exceed the input type's range (300 > i8::MAX, 90000 > i16::MAX).
    assert_eq!(
        got,
        rows(&[
            &["1", "300", "30000", "30000.0"],
            &["2", "300", "90000", "30000.0"],
            &["3", "300", "90000", "30000.0"],
            &["4", "-3", "-7", "-7.0"],
            &["5", "-3", "-7", "-7.0"],
            &["6", "NULL", "NULL", "NULL"],
        ])
    );
}

#[tokio::test]
async fn running_min_max_keep_date_and_varchar_types() {
    let (types, got) = query(
        "SELECT id, min(day) OVER (PARTITION BY grp ORDER BY id), \
         max(day) OVER (PARTITION BY grp ORDER BY v), \
         max(grp) OVER (ORDER BY id DESC), min(grp) OVER (ORDER BY day) \
         FROM t ORDER BY id",
    )
    .await;
    assert_eq!(
        types[1..],
        [
            ArrowDataType::Date32,
            ArrowDataType::Date32,
            ArrowDataType::Utf8,
            ArrowDataType::Utf8,
        ]
    );
    // max(day) ORDER BY v: ids 2 and 3 tie on v = 20, so both see all of `a`.
    // min(grp) ORDER BY day: NULL days sort last, so ids 4 and 6 are peers.
    assert_eq!(
        got,
        rows(&[
            &["1", "2024-01-03", "2024-01-03", "c", "a"],
            &["2", "2024-01-01", "2024-01-03", "c", "a"],
            &["3", "2024-01-01", "2024-01-03", "c", "a"],
            &["4", "NULL", "2024-02-01", "c", "a"],
            &["5", "2024-02-01", "2024-02-01", "c", "a"],
            &["6", "NULL", "NULL", "c", "a"],
        ])
    );
}

/// The operands inside a window call get the casts they get anywhere else:
/// each query gives what it gives when a derived table computes the
/// expression first.
#[tokio::test]
async fn window_expressions_are_coerced_like_any_other() {
    let argument = "SELECT id, sum({}) OVER (PARTITION BY grp ORDER BY id), max({}) OVER () \
                    FROM t ORDER BY id";
    let key = "SELECT id, count(*) OVER (PARTITION BY {}), rank() OVER (ORDER BY {}), \
               dense_rank() OVER (ORDER BY {} DESC) FROM t ORDER BY id";
    let cases = [
        (argument, "id + 1"),
        (argument, "id * 1.5"),
        (argument, "tiny + id"),
        (argument, "v + d"),
        (argument, "d * 2"),
        (argument, "v * CAST(0.5 AS DOUBLE)"),
        (argument, "coalesce(v, 0.5)"),
        (argument, "CASE WHEN id > 2 THEN v ELSE 0.5 END"),
        (argument, "CASE WHEN day >= '2024-01-02' THEN 1 ELSE 0 END"),
        (key, "id % 2"),
        (key, "v > 8.5"),
        (key, "d = 2"),
        (key, "day >= '2024-01-02'"),
        (key, "id BETWEEN 1.5 AND 4"),
        (key, "id IN (1, 2.5, 4)"),
        (key, "coalesce(v, 5.5)"),
        (key, "coalesce(small, id)"),
        (key, "CASE WHEN id < 3 THEN id ELSE 1.5 END"),
    ];
    let mut wrong = Vec::new();
    for (sql, expr) in cases {
        let derived = sql.replace("{}", "x").replace(
            "FROM t",
            &format!("FROM (SELECT id, grp, {expr} AS x FROM t) AS s"),
        );
        let expected = query(&derived).await;
        let got = try_query(&sql.replace("{}", expr)).await;
        if got.as_ref() != Ok(&expected) {
            wrong.push(format!("{expr}: {got:?}, expected {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A rank compares its keys in their common type, as the sort below it
/// does. 5.5 ranks between 5 and 7; as a BIGINT it was 5, and tied with 5.
#[tokio::test]
async fn a_rank_key_of_two_types_is_compared_in_the_common_type() {
    let (_, got) =
        query("SELECT id, rank() OVER (ORDER BY coalesce(v, 5.5)) FROM t ORDER BY id").await;
    assert_eq!(
        got,
        rows(&[
            &["1", "4"],
            &["2", "5"],
            &["3", "5"],
            &["4", "2"],
            &["5", "1"],
            &["6", "3"],
        ])
    );
}

/// The same above a GROUP BY, where the operands are aggregates.
#[tokio::test]
async fn a_window_over_aggregates_is_coerced_too() {
    let (_, got) = query(
        "SELECT grp, sum(sum(d) * 2) OVER (), sum(count(*) * 0.5) OVER (ORDER BY grp), \
         rank() OVER (ORDER BY coalesce(nullif(sum(v), 7), 5.5)) \
         FROM t GROUP BY grp ORDER BY grp",
    )
    .await;
    assert_eq!(
        got,
        rows(&[
            &["a", "31.50", "1.5", "3"],
            &["b", "31.50", "2.5", "1"],
            &["c", "31.50", "3.0", "2"],
        ])
    );
}

/// Operands without a common type are the user's error, reported as it is
/// outside a window, not an internal one.
#[tokio::test]
async fn operands_that_do_not_fit_are_a_type_error_in_a_window_too() {
    for (windowed, plain) in [
        ("sum(grp + 1) OVER ()", "grp + 1"),
        ("rank() OVER (ORDER BY day + 1.5)", "day + 1.5"),
        ("count(*) OVER (PARTITION BY grp * 2)", "grp * 2"),
    ] {
        let expected = try_query(&format!("SELECT {plain} FROM t"))
            .await
            .expect_err(plain);
        assert!(expected.contains("type mismatch"), "{plain}: {expected}");
        assert_eq!(
            try_query(&format!("SELECT {windowed} FROM t")).await,
            Err(expected),
            "{windowed}"
        );
    }
}
