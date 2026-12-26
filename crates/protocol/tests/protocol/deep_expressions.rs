//! Long chains of operators over pgwire. The parser reads `a AND b AND c ...`
//! in a loop, so its recursion limit does not see one, and a generated filter
//! can have thousands of terms. Each operator used to be one level of the
//! plan, and about 285 of them overflowed the stack, which aborted the whole
//! server.

use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::support::{empty_state, pg_connect, pg_server};

/// The keys 0 to 9 and a NULL.
const T: &str = "(VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9), (NULL)) AS t(k)";

/// As many operators as a release build could run before.
const BEFORE: usize = 284;

/// `term(0) <op> term(1) <op> ... term(terms - 1)`.
fn chain(op: &str, terms: usize, term: impl Fn(usize) -> String) -> String {
    (0..terms)
        .map(term)
        .collect::<Vec<_>>()
        .join(&format!(" {op} "))
}

async fn connect() -> Client {
    let port = pg_server(empty_state(), |s| s).await;
    pg_connect(port, "user=t").await
}

/// The one value `sql` returns, or the server's error message.
async fn value(client: &Client, sql: &str) -> Result<String, String> {
    let messages = client.simple_query(sql).await.map_err(|e| {
        e.as_db_error()
            .unwrap_or_else(|| panic!("the server went away: {e}"))
            .message()
            .to_string()
    })?;
    let rows: Vec<_> = messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap_or("NULL").to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(rows.into_iter().next().unwrap())
}

#[tokio::test]
async fn thousands_of_and_and_or_terms_give_the_right_rows() {
    let client = connect().await;
    for terms in [300, 5000] {
        let and = chain("AND", terms, |i| format!("k <> {}", i + 3));
        let or = chain("OR", terms, |i| format!("k = {}", i + 3));
        for (sql, expected) in [
            (format!("SELECT count(*) FROM {T} WHERE {and}"), "3"),
            (format!("SELECT count(*) FROM {T} WHERE {or}"), "7"),
            (format!("SELECT count(*) FROM {T} WHERE NOT ({and})"), "7"),
            (format!("SELECT count(*) FROM {T} WHERE NOT ({or})"), "3"),
            // Unknown for the NULL only.
            (
                format!("SELECT count(*) FROM {T} WHERE ({and}) IS NULL"),
                "1",
            ),
            (
                format!("SELECT count(*) FROM {T} WHERE ({or}) IS NULL"),
                "1",
            ),
            // One chain inside the other, and next to it.
            (
                format!("SELECT count(*) FROM {T} WHERE ({or}) AND k <> 4 AND k <> 5"),
                "5",
            ),
            (
                format!("SELECT count(*) FROM {T} WHERE k = 0 OR ({and}) OR k = 9"),
                "4",
            ),
            (
                format!("SELECT sum(CASE WHEN {or} THEN 1 ELSE 0 END) FROM {T}"),
                "7",
            ),
            (
                format!("SELECT count(*) FROM {T} GROUP BY ({or}) IS NULL HAVING count(*) < 2"),
                "1",
            ),
        ] {
            let got = value(&client, &sql).await;
            assert_eq!(got.as_deref(), Ok(expected), "{terms} terms: {sql:.90}");
        }
    }
}

#[tokio::test]
async fn a_long_chain_in_a_join_and_beside_a_subquery() {
    let client = connect().await;
    let or = chain("OR", 300, |i| format!("t.k = {}", i + 3));
    let and = chain("AND", 300, |i| format!("t.k <> {}", i + 3));
    let join = "JOIN (VALUES (1), (4)) AS u(k) ON t.k = u.k";
    let one = "FROM (VALUES (1)) AS s(x)";
    for (rest, expected) in [
        (format!("{join} AND {and}"), "1"),
        (format!("{join} AND ({or})"), "1"),
        (format!("WHERE {or} OR t.k IN (SELECT x {one})"), "8"),
        (format!("WHERE {and} AND t.k > (SELECT min(x) {one})"), "1"),
    ] {
        let sql = format!("SELECT count(*) FROM {T} {rest}");
        let got = value(&client, &sql).await;
        assert_eq!(got.as_deref(), Ok(expected), "{sql:.150}");
    }
}

/// `s <> 'abc' AND CAST(s AS INTEGER) ...`: the terms after a guard are not
/// evaluated for a row it decides, wherever in the chain it stands.
#[tokio::test]
async fn a_guard_in_a_long_chain_protects_the_terms_after_it() {
    let client = connect().await;
    let s = "(VALUES ('1'), ('20'), ('abc')) AS t(s)";
    let cast_ne = chain("AND", 200, |i| format!("CAST(s AS INTEGER) <> {}", i + 20));
    let cast_eq = chain("OR", 200, |i| format!("CAST(s AS INTEGER) = {}", i + 20));
    let harmless_ne = chain("AND", 100, |i| format!("s <> 'x{i}'"));
    let harmless_eq = chain("OR", 100, |i| format!("s = 'x{i}'"));
    for (filter, expected) in [
        (format!("s <> 'abc' AND {cast_ne}"), "1"),
        (format!("{harmless_ne} AND s <> 'abc' AND {cast_ne}"), "1"),
        (format!("s = 'abc' OR {cast_eq}"), "2"),
        (format!("{harmless_eq} OR s = 'abc' OR {cast_eq}"), "2"),
    ] {
        let sql = format!("SELECT count(*) FROM {s} WHERE {filter}");
        let got = value(&client, &sql).await;
        assert_eq!(got.as_deref(), Ok(expected), "{sql:.90}");
    }
    // Without the guard the row fails the query, also in a long chain.
    let sql = format!("SELECT count(*) FROM {s} WHERE {cast_ne}");
    let error = value(&client, &sql).await.unwrap_err();
    assert!(error.contains("abc"), "{error}");
}

/// The terms of a filter as parameters, as a client library writes them.
#[tokio::test]
async fn a_chain_of_parameters_runs() {
    let client = connect().await;
    let filter = chain("OR", 1000, |i| format!("k = ${}", i + 1));
    let keys: Vec<i64> = (3..1003).collect();
    let params: Vec<&(dyn ToSql + Sync)> = keys.iter().map(|k| k as _).collect();
    let row = client
        .query_one(&format!("SELECT count(*) FROM {T} WHERE {filter}"), &params)
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 7);
}

/// An arithmetic chain cannot be regrouped. It runs up to a limit, and one
/// past the limit fails, however long it is, while the server goes on.
#[tokio::test]
async fn chains_of_other_operators_run_or_fail_cleanly() {
    let client = connect().await;
    let ones = |operators| chain("+", operators + 1, |_| "1".to_string());
    let keys = |operators| chain("-", operators + 1, |_| "k".to_string());
    let text = |operators| chain("||", operators + 1, |_| "s".to_string());
    let (two, x) = ("(VALUES (1), (2)) AS t(k)", "(VALUES ('x')) AS t(s)");
    for operators in [100, BEFORE] {
        for (sql, expected) in [
            (format!("SELECT {}", ones(operators)), operators + 1),
            (
                format!("SELECT -min({}) FROM {two}", keys(operators)),
                2 * (operators - 1),
            ),
            (
                format!("SELECT length({}) FROM {x}", text(operators)),
                operators + 1,
            ),
        ] {
            let got = value(&client, &sql).await;
            assert_eq!(got, Ok(expected.to_string()), "{operators}: {sql:.60}");
        }
    }
    for operators in [20_000, 200_000] {
        for sql in [
            format!("SELECT {}", ones(operators)),
            format!("SELECT count(*) FROM {two} WHERE {} > 0", keys(operators)),
            format!("SELECT length({}) FROM {x}", text(operators)),
            // Not at the top of the expression.
            format!("SELECT abs(1 - ({})) IN (1, 2)", ones(operators)),
        ] {
            let error = value(&client, &sql).await.expect_err(&sql[..60]);
            let clean = error.contains("too deeply nested");
            assert!(clean, "{operators}: {sql:.60}: {error:.200}");
        }
    }
    assert_eq!(value(&client, "SELECT 1").await.as_deref(), Ok("1"));
}
