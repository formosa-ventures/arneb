//! `aggregate(...) FILTER (WHERE ...)`, over the table `s(a, b, v)` of
//! `group_by_rollup`. Expected rows are Trino 484's, but those of the window
//! calls: Trino has no FILTER there, and PostgreSQL's meaning is used.
//! `rows` also checks each query split into stages.

use crate::group_by_rollup::{rows, table};

#[tokio::test]
async fn each_aggregate_reads_the_rows_its_filter_keeps() {
    assert_eq!(
        rows(
            "SELECT count(*), count(*) FILTER (WHERE v > 3), sum(v) FILTER (WHERE a = 1), \
             avg(v) FILTER (WHERE b = 10), min(v) FILTER (WHERE a = 2), \
             max(v) FILTER (WHERE b IS NULL), count(DISTINCT a) FILTER (WHERE b = 10), \
             bool_or(v > 6) FILTER (WHERE a = 2), count(b) FILTER (WHERE a = 2) FROM s"
        )
        .await,
        table(&[&["5", "3", "12", "4.0", "3", "4", "2", "false", "1"]])
    );
}

/// A group stays, with 0 or NULL, when the filter rejects all its rows.
#[tokio::test]
async fn a_group_without_kept_rows_stays() {
    assert_eq!(
        rows(
            "SELECT a, count(*) FILTER (WHERE v > 4), sum(v) FILTER (WHERE v > 4), \
             array_agg(v ORDER BY v) FILTER (WHERE v > 4) FROM s GROUP BY a ORDER BY a"
        )
        .await,
        table(&[
            &["1", "2", "12", "[5, 7]"],
            &["2", "0", "NULL", "NULL"],
            &["NULL", "0", "NULL", "NULL"],
        ])
    );
}

/// `array_agg` keeps the NULLs of the rows it reads.
#[tokio::test]
async fn array_agg_keeps_nulls_that_pass_the_filter() {
    assert_eq!(
        rows(
            "SELECT array_agg(b ORDER BY v) FILTER (WHERE a = 2), \
             array_agg(b ORDER BY v DESC) FILTER (WHERE b IS NOT NULL) FROM s"
        )
        .await,
        table(&[&["[10, ]", "[20, 10, 10, 30]"]])
    );
}

#[tokio::test]
async fn a_null_condition_keeps_no_row() {
    assert_eq!(
        rows(
            "SELECT count(*) FILTER (WHERE a > 1), count(*) FILTER (WHERE NOT a > 1), \
             count(*) FILTER (WHERE NULL), array_agg(a) FILTER (WHERE NULL) FROM s"
        )
        .await,
        table(&[&["2", "2", "0", "NULL"]])
    );
}

/// The argument is not evaluated for a rejected row.
#[tokio::test]
async fn a_rejected_row_does_not_fail_the_argument() {
    assert_eq!(
        rows("SELECT sum(12 / (v - 1)) FILTER (WHERE v <> 1) FROM s").await,
        table(&[&["15"]])
    );
}

#[tokio::test]
async fn in_having_order_by_and_rollup() {
    assert_eq!(
        rows(
            "SELECT a FROM s GROUP BY a HAVING count(*) FILTER (WHERE v < 5) > 0 \
             ORDER BY sum(v) FILTER (WHERE v < 4) DESC, a"
        )
        .await,
        table(&[&["2"], &["NULL"]])
    );
    assert_eq!(
        rows(
            "SELECT a, sum(v) FILTER (WHERE b = 10) FROM s GROUP BY ROLLUP(a) \
             ORDER BY grouping(a), a"
        )
        .await,
        table(&[&["1", "5"], &["2", "3"], &["NULL", "NULL"], &["NULL", "8"]])
    );
}

#[tokio::test]
async fn window_aggregates_take_a_filter() {
    assert_eq!(
        rows(
            "SELECT v, sum(v) FILTER (WHERE v > 3) OVER (ORDER BY v), \
             count(*) FILTER (WHERE a = 1) OVER () FROM s ORDER BY v"
        )
        .await,
        table(&[
            &["1", "NULL", "2"],
            &["3", "NULL", "2"],
            &["4", "4", "2"],
            &["5", "9", "2"],
            &["7", "16", "2"],
        ])
    );
}

#[tokio::test]
async fn approx_distinct_takes_a_filter() {
    assert_eq!(
        rows(
            "SELECT approx_distinct(a) FILTER (WHERE b = 10), \
             approx_distinct(b, 0.1) FILTER (WHERE v > 3), \
             approx_distinct(v) FILTER (WHERE v > 9), approx_distinct(a) FROM s"
        )
        .await,
        table(&[&["2", "2", "0", "2"]])
    );
    assert_eq!(
        rows(
            "SELECT a, approx_distinct(v, 0.01) FILTER (WHERE v > 4) FROM s \
             GROUP BY ROLLUP(a) ORDER BY grouping(a), a"
        )
        .await,
        table(&[&["1", "2"], &["2", "0"], &["NULL", "0"], &["NULL", "2"]])
    );
}
