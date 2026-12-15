//! Long chains of set operations over pgwire (#533). A chain of `UNION ALL`
//! used to plan one nested level per branch and overflow the stack at about
//! 172 branches, which aborted the whole server. It now plans as one flat
//! union of any length; other set operations nested too deeply fail with a
//! clean error, and the server keeps serving.

use tokio_postgres::SimpleQueryMessage;

use crate::support::{empty_state, pg_connect, pg_server};

/// `SELECT 0 AS x <op> SELECT 1 <op> ... SELECT n-1`.
fn chain(op: &str, n: usize) -> String {
    (0..n)
        .map(|i| format!("SELECT {i} AS x"))
        .collect::<Vec<_>>()
        .join(&format!(" {op} "))
}

/// The cells of the one row `sql` returns.
async fn one_row(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    let messages = client.simple_query(sql).await.unwrap();
    let rows: Vec<_> = messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap().to_string())
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .collect();
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows.into_iter().next().unwrap()
}

#[tokio::test]
async fn thousands_of_union_all_branches_return_every_row() {
    let port = pg_server(empty_state(), |s| s).await;
    let client = pg_connect(port, "user=t").await;
    for n in [172, 1000, 3000] {
        let sql = format!("SELECT count(*), sum(x) FROM ({}) t", chain("UNION ALL", n));
        let expected = vec![n.to_string(), (n * (n - 1) / 2).to_string()];
        assert_eq!(one_row(&client, &sql).await, expected, "{n} branches");
    }
}

#[tokio::test]
async fn too_deeply_nested_set_operations_fail_and_the_server_keeps_serving() {
    let port = pg_server(empty_state(), |s| s).await;
    let client = pg_connect(port, "user=t").await;
    for op in ["UNION", "INTERSECT", "EXCEPT"] {
        let error = client
            .simple_query(&format!("SELECT count(*) FROM ({}) t", chain(op, 1000)))
            .await
            .expect_err(op);
        let message = error.as_db_error().expect("a server error").message();
        assert!(message.contains("too deeply nested"), "{op}: {message}");
    }
    assert_eq!(one_row(&client, "SELECT 1").await, vec!["1"]);
}
