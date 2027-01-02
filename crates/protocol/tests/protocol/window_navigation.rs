//! LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE, NTILE, PERCENT_RANK and
//! CUME_DIST, with IGNORE NULLS and the frame of the whole partition, from SQL to result.

use arrow::array::Array;
use arrow::util::display::array_value_to_string;

use crate::window_rows_frame::{setup, table};

/// Runs `sql` over the table `t(p, d, id, v)` of `window_rows_frame`.
async fn run(sql: &str) -> Result<Vec<Vec<String>>, String> {
    let (cm, cr) = setup();
    let pool: std::sync::Arc<dyn arneb_execution::memory_pool::MemoryPool> =
        std::sync::Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, &cm, &cr, None, &pool)
        .await
        .map_err(|e| e.to_string())?;
    let cell = |c: &dyn Array, r: usize| match c.is_null(r) {
        true => "NULL".to_string(),
        false => array_value_to_string(c, r).unwrap(),
    };
    Ok(batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(move |r| (b, r)))
        .map(|(b, r)| b.columns().iter().map(|c| cell(c, r)).collect())
        .collect())
}

#[tokio::test]
async fn lag_and_lead_with_offset_and_default() {
    assert_eq!(
        run(
            "SELECT id, lag(v) OVER w1, lead(v, 2) OVER w2, lag(v, 1, 0) OVER w3 FROM t \
             ORDER BY id"
                .replace("w1", "(PARTITION BY p ORDER BY id)")
                .replace("w2", "(PARTITION BY p ORDER BY id)")
                .replace("w3", "(PARTITION BY p ORDER BY id DESC)")
                .as_str()
        )
        .await
        .unwrap(),
        table(&[
            &["1", "NULL", "5", "20"],
            &["2", "10", "NULL", "5"],
            &["3", "20", "7", "NULL"],
            &["4", "5", "NULL", "7"],
            &["5", "NULL", "NULL", "0"],
            &["6", "NULL", "NULL", "4"],
            &["7", "3", "NULL", "0"],
        ])
    );
}

#[tokio::test]
async fn ignore_nulls_skips_to_the_next_value() {
    assert_eq!(
        run(
            "SELECT id, lag(v) IGNORE NULLS OVER (PARTITION BY p ORDER BY id), \
             lead(v) IGNORE NULLS OVER (PARTITION BY p ORDER BY id), \
             last_value(v) IGNORE NULLS OVER (PARTITION BY p ORDER BY id), \
             last_value(v) RESPECT NULLS OVER (PARTITION BY p ORDER BY id) FROM t ORDER BY id"
        )
        .await
        .unwrap(),
        table(&[
            &["1", "NULL", "20", "10", "10"],
            &["2", "10", "5", "20", "20"],
            &["3", "20", "7", "5", "5"],
            &["4", "5", "7", "5", "NULL"],
            &["5", "5", "NULL", "7", "7"],
            &["6", "NULL", "4", "3", "3"],
            &["7", "3", "NULL", "4", "4"],
        ])
    );
}

#[tokio::test]
async fn first_and_last_value_follow_the_frame() {
    assert_eq!(
        run(
            "SELECT id, first_value(id) OVER (PARTITION BY p ORDER BY id DESC), \
             last_value(id) OVER (PARTITION BY p ORDER BY id), \
             last_value(id) OVER (PARTITION BY p ORDER BY id \
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), \
             sum(v) OVER (PARTITION BY p ORDER BY id \
               RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) \
             FROM t ORDER BY id"
        )
        .await
        .unwrap(),
        table(&[
            &["1", "5", "1", "5", "42"],
            &["2", "5", "2", "5", "42"],
            &["3", "5", "3", "5", "42"],
            &["4", "5", "4", "5", "42"],
            &["5", "5", "5", "5", "42"],
            &["6", "7", "6", "7", "7"],
            &["7", "7", "7", "7", "7"],
        ])
    );
}

#[tokio::test]
async fn ntile_puts_the_larger_buckets_first() {
    assert_eq!(
        run(
            "SELECT id, ntile(3) OVER (ORDER BY id), ntile(4) OVER (PARTITION BY p ORDER BY id) \
             FROM t ORDER BY id"
        )
        .await
        .unwrap(),
        table(&[
            &["1", "1", "1"],
            &["2", "1", "1"],
            &["3", "1", "2"],
            &["4", "2", "3"],
            &["5", "2", "4"],
            &["6", "3", "1"],
            &["7", "3", "2"],
        ])
    );
}

#[tokio::test]
async fn nth_value_reads_the_frame() {
    assert_eq!(
        run(
            "SELECT id, nth_value(id, 2) OVER (PARTITION BY p ORDER BY d), \
             nth_value(v, 2) IGNORE NULLS OVER (PARTITION BY p ORDER BY id \
               ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), \
             nth_value(id, d) OVER (PARTITION BY p), \
             nth_value(id, NULL) OVER (ORDER BY id), \
             nth_value(id, 0) OVER (ORDER BY id ROWS BETWEEN 9 PRECEDING AND 8 PRECEDING) \
             FROM t ORDER BY id"
        )
        .await
        .unwrap(),
        table(&[
            &["1", "NULL", "20", "1", "NULL", "NULL"],
            &["2", "2", "5", "2", "NULL", "NULL"],
            &["3", "2", "7", "2", "NULL", "NULL"],
            &["4", "2", "NULL", "3", "NULL", "NULL"],
            &["5", "2", "NULL", "4", "NULL", "NULL"],
            &["6", "7", "4", "6", "NULL", "NULL"],
            &["7", "7", "NULL", "6", "NULL", "NULL"],
        ])
    );
}

#[tokio::test]
async fn percent_rank_and_cume_dist_count_ties_together() {
    assert_eq!(
        run(
            "SELECT id, percent_rank() OVER (PARTITION BY p ORDER BY d), \
             cume_dist() OVER (PARTITION BY p ORDER BY d), \
             percent_rank() OVER (PARTITION BY id), cume_dist() OVER () FROM t ORDER BY id"
        )
        .await
        .unwrap(),
        table(&[
            &["1", "0.0", "0.2", "0.0", "1.0"],
            &["2", "0.25", "0.6", "0.0", "1.0"],
            &["3", "0.25", "0.6", "0.0", "1.0"],
            &["4", "0.75", "0.8", "0.0", "1.0"],
            &["5", "1.0", "1.0", "0.0", "1.0"],
            &["6", "0.0", "1.0", "0.0", "1.0"],
            &["7", "0.0", "1.0", "0.0", "1.0"],
        ])
    );
}

/// Over a GROUP BY, inside an expression, and repeated in ORDER BY: the
/// change against the previous group.
#[tokio::test]
async fn lag_over_an_aggregate() {
    assert_eq!(
        run(
            "SELECT d, sum(v) - lag(sum(v), 1, 0) OVER (ORDER BY d) AS change FROM t \
             GROUP BY d ORDER BY lag(sum(v), 1, 0) OVER (ORDER BY d), d"
        )
        .await
        .unwrap(),
        // Sums by d: 17, 25, NULL, 7.
        table(&[&["1", "17"], &["2", "8"], &["3", "NULL"], &["4", "NULL"]])
    );
}

/// The default takes the common type of both, as the arms of a CASE do.
#[tokio::test]
async fn the_default_widens_the_result() {
    assert_eq!(
        run("SELECT id, lag(v, 1, 0.5) OVER (ORDER BY id) FROM t WHERE id < 3 ORDER BY id")
            .await
            .unwrap(),
        table(&[&["1", "0.5"], &["2", "10.0"]])
    );
}

#[tokio::test]
async fn invalid_calls_are_rejected() {
    for (call, message) in [
        ("lag(v) OVER (PARTITION BY p)", "requires an ORDER BY"),
        (
            "lead(v) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING)",
            "does not take a frame clause",
        ),
        ("lag() OVER (ORDER BY id)", "wrong number of arguments"),
        ("lag(v, id) OVER (ORDER BY id)", "must be a constant"),
        ("lag(v, 1.5) OVER (ORDER BY id)", "must be an integer"),
        ("lag(v, -1) OVER (ORDER BY id)", "must be at least 0"),
        ("lag(v, NULL) OVER (ORDER BY id)", "must not be NULL"),
        ("ntile(0) OVER (ORDER BY id)", "greater than 0"),
        ("nth_value(v, 0) OVER (ORDER BY id)", "must be at least 1"),
        ("nth_value(v, 1.5) OVER (ORDER BY id)", "must be an integer"),
        (
            "nth_value(v) OVER (ORDER BY id)",
            "wrong number of arguments",
        ),
        (
            "percent_rank(v) OVER (ORDER BY id)",
            "wrong number of arguments",
        ),
        (
            "cume_dist() IGNORE NULLS OVER (ORDER BY id)",
            "does not take IGNORE NULLS",
        ),
        (
            "percent_rank() OVER (ORDER BY id ROWS 2 PRECEDING)",
            "does not take a frame clause",
        ),
        ("ntile('a') OVER (ORDER BY id)", "must be an integer"),
        (
            "sum(v) IGNORE NULLS OVER (ORDER BY id)",
            "does not take IGNORE NULLS",
        ),
        ("array_agg(v) IGNORE NULLS", "without an OVER clause"),
        (
            "sum(v) OVER (ORDER BY id RANGE BETWEEN v PRECEDING AND CURRENT ROW)",
            "must be an integer, decimal or interval literal",
        ),
        (
            "sum(v) OVER (ORDER BY id ROWS BETWEEN v PRECEDING AND CURRENT ROW)",
            "must be an integer literal",
        ),
        (
            "sum(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING)",
            "cannot end before it starts",
        ),
    ] {
        let err = run(&format!("SELECT {call} FROM t")).await.unwrap_err();
        assert!(err.contains(message), "{call}: {err}");
    }
}

/// As in Trino, a wrong argument value is the query's error, not an internal
/// one.
#[tokio::test]
async fn wrong_argument_values_are_data_errors() {
    use arneb_common::error::{ArnebError, DataErrorKind, ExecutionError};
    let (cm, cr) = setup();
    let pool: std::sync::Arc<dyn arneb_execution::memory_pool::MemoryPool> =
        std::sync::Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
    for call in [
        "ntile(0)",
        "ntile(-1)",
        "lag(v, -1)",
        "lead(v, NULL)",
        "nth_value(v, 0)",
    ] {
        let sql = format!("SELECT {call} OVER (ORDER BY id) FROM t");
        let result = arneb_protocol::__private::execute_query(&sql, &cm, &cr, None, &pool).await;
        let Err(ArnebError::Execution(ExecutionError::Data { kind, .. })) = result else {
            panic!("{call}: expected a data error");
        };
        assert_eq!(kind, DataErrorKind::InvalidFunctionArgument, "{call}");
    }
}
