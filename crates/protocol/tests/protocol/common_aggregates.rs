//! `max_by`, `min_by`, `arbitrary`, `count_if`, `approx_percentile` and
//! `listagg`, over the table `s(a, b, v)` of `group_by_rollup`. Expected rows
//! are Trino 484's. `rows` also checks each query split into stages.

use crate::group_by_rollup::{plan_error, rows, table};

#[tokio::test]
async fn max_by_returns_the_value_of_the_best_row() {
    assert_eq!(
        rows(
            "SELECT a, max_by(b, v), min_by(b, v), max_by(v, b), max_by(v, v * 1.5), \
             max_by(b, v) FILTER (WHERE v < 4), max_by(DISTINCT v, CAST(v AS VARCHAR)) \
             FROM s GROUP BY a ORDER BY a"
        )
        .await,
        table(&[
            &["1", "20", "10", "7", "7", "NULL", "7"],
            &["2", "NULL", "10", "3", "4", "10", "4"],
            &["NULL", "30", "30", "1", "1", "30", "1"],
        ])
    );
}

#[tokio::test]
async fn the_best_n_values_are_an_array() {
    assert_eq!(
        rows(
            "SELECT a, max(v, 2), min(v, 1), max_by(b, v, 2), min_by(v, b, 5), \
             max(v, 3) FILTER (WHERE v < 7), cardinality(max(DISTINCT v > 0, 3)) \
             FROM s GROUP BY a ORDER BY a"
        )
        .await,
        table(&[
            &["1", "[7, 5]", "[5]", "[20, 10]", "[5, 7]", "[5]", "1"],
            &["2", "[4, 3]", "[3]", "[, 10]", "[3]", "[4, 3]", "1"],
            &["NULL", "[1]", "[1]", "[30]", "[1]", "[1]", "1"],
        ])
    );
    assert_eq!(
        rows(
            "SELECT max(v, 2), min(v, 2)[2], max_by(a, v, 2), max(CAST(v AS VARCHAR), 1), \
             (SELECT max(v, 2) FROM s WHERE v > 100) FROM s"
        )
        .await,
        table(&[&["[7, 5]", "3", "[1, 1]", "[7]", "NULL"]])
    );
    // NaN is last in both.
    assert_eq!(
        rows("SELECT max(x, 3), min(x, 3) FROM (VALUES 1e0, nan(), 3e0, NULL) v (x)").await,
        table(&[&["[3.0, 1.0, NaN]", "[1.0, 3.0, NaN]"]])
    );
}

#[tokio::test]
async fn arbitrary_and_count_if() {
    assert_eq!(
        rows(
            "SELECT a, arbitrary(a), any_value(b) IS NULL, arbitrary(v > 0), count_if(v > 3), \
             count_if(b = 10) FILTER (WHERE v > 3), count_if(NULL) \
             FROM s GROUP BY a ORDER BY a"
        )
        .await,
        table(&[
            &["1", "1", "false", "true", "2", "1", "0"],
            &["2", "2", "false", "true", "1", "0", "0"],
            &["NULL", "NULL", "false", "true", "0", "0", "0"],
        ])
    );
    // No rows: 0 and NULL.
    assert_eq!(
        rows("SELECT count_if(v > 3), arbitrary(v), max_by(a, v) FROM s WHERE v > 100").await,
        table(&[&["0", "NULL", "NULL"]])
    );
    assert_eq!(
        rows("SELECT v, count_if(v > 3) OVER (ORDER BY v) FROM s ORDER BY v").await,
        table(&[
            &["1", "0"],
            &["3", "0"],
            &["4", "1"],
            &["5", "2"],
            &["7", "3"]
        ])
    );
}

#[tokio::test]
async fn approx_percentile_of_few_values_is_exact() {
    assert_eq!(
        rows(
            "SELECT approx_percentile(v, 0), approx_percentile(v, 0.5), \
             approx_percentile(v, 0.6), approx_percentile(v / 2e0, 1), \
             approx_percentile(b, 0.5) FILTER (WHERE a = 2), \
             approx_percentile(b, 0.5) FILTER (WHERE v > 100) FROM s"
        )
        .await,
        table(&[&["1", "4", "5", "3.5", "10", "NULL"]])
    );
}

#[tokio::test]
async fn listagg_joins_text_in_order() {
    assert_eq!(
        rows(
            "SELECT a, listagg(CAST(b AS VARCHAR), ', ') WITHIN GROUP (ORDER BY v DESC), \
             listagg(CAST(v AS VARCHAR)) WITHIN GROUP (ORDER BY b NULLS FIRST), \
             listagg(CAST(b AS VARCHAR)) WITHIN GROUP (ORDER BY v) FILTER (WHERE v = 4) \
             FROM s GROUP BY a ORDER BY a"
        )
        .await,
        table(&[
            &["1", "20, 10", "57", "NULL"],
            &["2", "10", "43", "NULL"],
            &["NULL", "30", "1", "NULL"],
        ])
    );
}

#[tokio::test]
async fn distinct_lists_and_booleans() {
    assert_eq!(
        rows(
            "SELECT a, listagg(DISTINCT CAST(b AS VARCHAR), ',') \
               WITHIN GROUP (ORDER BY CAST(b AS VARCHAR) DESC), \
             array_join(array_agg(DISTINCT CAST(b IS NULL AS VARCHAR) \
               ORDER BY CAST(b IS NULL AS VARCHAR)), ','), \
             min(v > 3), max(v > 3), max(v > 3) FILTER (WHERE v < 4) \
             FROM s GROUP BY a ORDER BY a"
        )
        .await,
        table(&[
            &["1", "20,10", "false", "true", "true", "NULL"],
            &["2", "10", "false,true", "false", "true", "false"],
            &["NULL", "30", "false", "false", "false", "false"],
        ])
    );
    assert_eq!(
        rows("SELECT v, min(v < 5) OVER (ORDER BY v) FROM s ORDER BY v").await,
        table(&[
            &["1", "true"],
            &["3", "true"],
            &["4", "true"],
            &["5", "false"],
            &["7", "false"]
        ])
    );
}

#[tokio::test]
async fn calls_that_cannot_run_are_refused() {
    for (sql, needle) in [
        ("max_by(a, b, 2, 3)", "takes two arguments"),
        ("max_by(a, b, 0)", "between 1 and 10000"),
        ("max_by(DISTINCT a, b, 2)", "DISTINCT"),
        ("min(a, 10001)", "between 1 and 10000"),
        ("min(a, b)", "integer literal"),
        ("max(ARRAY[a], 2)", "cannot compare"),
        ("max(a, 2) OVER ()", "window function"),
        ("max_by(a)", "takes two arguments"),
        ("max_by(a, ARRAY[b])", "cannot compare"),
        ("arbitrary(a, b)", "takes one argument"),
        ("count_if(a, b)", "takes one argument"),
        ("approx_percentile(v, 1.5)", "between 0 and 1"),
        ("approx_percentile(v, a)", "constant"),
        ("approx_percentile(v, ARRAY[0.5])", "constant"),
        ("approx_percentile('x', 0.5)", "numeric"),
        ("approx_percentile(DISTINCT v, 0.5)", "DISTINCT"),
        ("listagg(v) WITHIN GROUP (ORDER BY v)", "VARCHAR"),
        ("listagg('x', ',')", "WITHIN GROUP"),
        ("listagg('x', a) WITHIN GROUP (ORDER BY v)", "literal"),
        (
            "listagg(DISTINCT 'x') WITHIN GROUP (ORDER BY v)",
            "DISTINCT",
        ),
        ("max_by(a, b) OVER ()", "not supported"),
    ] {
        let error = plan_error(&format!("SELECT {sql} FROM s")).await;
        assert!(error.contains(needle), "{sql}: {error}");
    }
}
