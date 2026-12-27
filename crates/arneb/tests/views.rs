//! `CREATE VIEW` and `DROP VIEW` (E6, #371): what a view reads, what makes
//! it stale, the statements that refuse one, and views in a database on
//! disk.

use arneb::{Connection, OpenOptions};

async fn run(conn: &Connection, sql: &str) {
    conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The rows of `sql`: `|` between columns, `;` between rows.
async fn rows(conn: &Connection, sql: &str) -> String {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for batch in result.batches() {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| arrow::util::display::array_value_to_string(c, row).unwrap())
                .collect();
            out.push(cells.join("|"));
        }
    }
    out.join(";")
}

async fn error(conn: &Connection, sql: &str) -> String {
    match conn.sql(sql).await {
        Ok(_) => panic!("{sql} succeeded"),
        Err(e) => e.to_string(),
    }
}

async fn people() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    run(
        &conn,
        "CREATE TABLE people (id INTEGER, name VARCHAR, active BOOLEAN)",
    )
    .await;
    run(
        &conn,
        "INSERT INTO people VALUES (1, 'ann', TRUE), (2, 'bob', FALSE), (3, 'cat', TRUE)",
    )
    .await;
    conn
}

#[tokio::test]
async fn a_view_reads_the_tables_as_they_are_now() {
    let conn = people().await;
    run(
        &conn,
        "CREATE VIEW active AS SELECT id, name FROM people WHERE active",
    )
    .await;
    assert_eq!(
        rows(&conn, "SELECT * FROM active ORDER BY id").await,
        "1|ann;3|cat"
    );
    run(&conn, "INSERT INTO people VALUES (4, 'dan', TRUE)").await;
    assert_eq!(
        rows(&conn, "SELECT count(*), max(name) FROM active").await,
        "3|dan"
    );
    // Aliases, its own name and its full name reach the columns.
    for sql in [
        "SELECT a.name FROM active AS a WHERE a.id = 3",
        "SELECT n FROM active AS a (i, n) WHERE a.i = 3",
        "SELECT active.name FROM active WHERE active.id = 3",
        "SELECT memory.default.active.name FROM memory.default.active WHERE id = 3",
        "SELECT NAME FROM ACTIVE WHERE ID = 3",
    ] {
        assert_eq!(rows(&conn, sql).await, "cat", "{sql}");
    }
    // Joined with a table and itself, in a subquery and in a CTE.
    assert_eq!(
        rows(
            &conn,
            "SELECT p.name FROM people p LEFT JOIN active a ON p.id = a.id WHERE a.id IS NULL"
        )
        .await,
        "bob"
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM active a JOIN active b ON a.id < b.id"
        )
        .await,
        "3"
    );
    assert_eq!(
        rows(
            &conn,
            "WITH x AS (SELECT * FROM active) SELECT count(*) FROM people \
             WHERE id IN (SELECT id FROM x) AND id > (SELECT min(id) FROM active)"
        )
        .await,
        "2"
    );
    assert_eq!(
        conn.table_schema("active").await.unwrap().field(1).name(),
        "name"
    );
    assert_eq!(conn.tables().await, ["active", "people"]);
}

#[tokio::test]
async fn any_query_can_be_a_view() {
    let conn = people().await;
    for (query, expected) in [
        (
            "WITH a AS (SELECT * FROM people WHERE active) SELECT count(*) AS n FROM a",
            "2",
        ),
        (
            "SELECT active, count(*) AS n FROM people GROUP BY active HAVING count(*) > 1",
            "true|2",
        ),
        ("SELECT name FROM people ORDER BY id DESC LIMIT 1", "cat"),
        (
            "SELECT id FROM people WHERE id < 2 UNION ALL SELECT 9 AS id",
            "1;9",
        ),
        (
            "SELECT id, row_number() OVER (ORDER BY name DESC) AS r FROM people WHERE id = 2",
            "2|1",
        ),
        (
            "SELECT CASE WHEN id = 1 THEN 'it''s' END AS \"odd name\" FROM people WHERE id = 1",
            "it's",
        ),
        (
            "SELECT CAST('2024-02-29' AS DATE) + INTERVAL '1' DAY AS d",
            "2024-03-01",
        ),
        ("SELECT * FROM (VALUES (1, 'x')) AS v (a, b)", "1|x"),
        // The PostgreSQL dialect's boolean literal.
        ("SELECT id FROM people WHERE active = 'f'", "2"),
    ] {
        run(&conn, &format!("CREATE OR REPLACE VIEW v AS {query}")).await;
        assert_eq!(
            rows(&conn, "SELECT * FROM v ORDER BY 1").await,
            expected,
            "{query}"
        );
    }
}

#[tokio::test]
async fn views_read_views_but_never_themselves() {
    let conn = people().await;
    run(&conn, "CREATE VIEW a AS SELECT id FROM people").await;
    run(&conn, "CREATE VIEW b AS SELECT id + 1 AS id FROM a").await;
    assert_eq!(rows(&conn, "SELECT sum(id) FROM b").await, "9");
    // Directly, and through another view.
    for sql in [
        "CREATE OR REPLACE VIEW a AS SELECT * FROM a",
        "CREATE OR REPLACE VIEW a AS SELECT * FROM b",
        "CREATE OR REPLACE VIEW memory.default.a AS SELECT 1 AS id WHERE 1 IN (SELECT id FROM b)",
    ] {
        let e = error(&conn, sql).await;
        assert!(e.contains("view a would read itself"), "{sql}: {e}");
    }
    assert_eq!(rows(&conn, "SELECT sum(id) FROM b").await, "9");
    // A WITH query of the statement does not reach into a view.
    assert_eq!(
        rows(
            &conn,
            "WITH people AS (SELECT 100 AS id) SELECT sum(b.id), max(people.id) FROM b, people"
        )
        .await,
        "9|100"
    );
    // Nor one of the view out of it.
    run(
        &conn,
        "CREATE VIEW c AS WITH people AS (SELECT 7 AS id) SELECT id FROM people",
    )
    .await;
    assert_eq!(
        rows(&conn, "SELECT max(c.id), count(*) FROM c, people").await,
        "7|3"
    );
}

/// Each view reads the one before twice, so the plan doubles: refused
/// before it uses up the memory.
#[tokio::test]
async fn views_that_multiply_are_refused() {
    let conn = Connection::open_in_memory().unwrap();
    // Each column of a scan counts, so a wide table gets there sooner.
    let columns: Vec<String> = (0..2000).map(|i| format!("c{i} INTEGER")).collect();
    run(
        &conn,
        &format!("CREATE TABLE wide ({})", columns.join(", ")),
    )
    .await;
    run(&conn, "CREATE VIEW v0 AS SELECT c0 AS x FROM wide").await;
    let mut refused = None;
    for i in 1..40 {
        let sql = format!(
            "CREATE VIEW v{i} AS SELECT x FROM v{0} UNION ALL SELECT x FROM v{0}",
            i - 1
        );
        if let Err(e) = conn.sql(&sql).await {
            refused = Some(e.to_string());
            break;
        }
    }
    let e = refused.expect("a limit");
    assert!(e.contains("too deeply nested"), "{e}");
}

#[tokio::test]
async fn a_long_chain_of_views_is_refused_not_a_crash() {
    let conn = Connection::open_in_memory().unwrap();
    run(&conn, "CREATE VIEW v0 AS SELECT 1 AS x").await;
    let mut last = 0;
    for i in 1..200 {
        let sql = format!("CREATE VIEW v{i} AS SELECT x FROM v{}", i - 1);
        match conn.sql(&sql).await {
            Ok(_) => last = i,
            Err(e) => {
                assert!(e.to_string().contains("other views"), "{e}");
                break;
            }
        }
    }
    assert_eq!(last, 100);
    assert_eq!(rows(&conn, "SELECT x FROM v99").await, "1");
}

#[tokio::test]
async fn columns_get_names_and_have_to_differ() {
    let conn = people().await;
    run(
        &conn,
        "CREATE VIEW v (key, label) AS SELECT id, name FROM people",
    )
    .await;
    assert_eq!(
        rows(&conn, "SELECT label FROM v WHERE key = 2").await,
        "bob"
    );
    run(
        &conn,
        "CREATE OR REPLACE VIEW v (key) AS SELECT id, name FROM people",
    )
    .await;
    assert_eq!(rows(&conn, "SELECT name FROM v WHERE key = 2").await, "bob");
    for (sql, text) in [
        (
            "CREATE VIEW w AS SELECT id, name AS ID FROM people",
            "two columns named",
        ),
        (
            "CREATE VIEW w AS SELECT * FROM people a JOIN people b ON a.id = b.id",
            "two columns named id",
        ),
        (
            "CREATE VIEW w (a, b, c) AS SELECT id, name FROM people",
            "names 3 columns, its query gives 2",
        ),
        ("CREATE VIEW w AS SELECT nope FROM people", "nope"),
        ("CREATE VIEW w AS SELECT * FROM nope", "nope"),
        (
            "CREATE VIEW w AS SELECT * FROM people WHERE id = $1",
            "cannot take parameters",
        ),
        (
            "CREATE MATERIALIZED VIEW w AS SELECT 1 AS x",
            "MATERIALIZED",
        ),
        ("CREATE TEMPORARY VIEW w AS SELECT 1 AS x", "TEMPORARY"),
        (
            "CREATE VIEW IF NOT EXISTS w AS SELECT 1 AS x",
            "CREATE OR REPLACE VIEW",
        ),
    ] {
        let e = error(&conn, sql).await;
        assert!(e.contains(text), "{sql}: {e}");
    }
    assert_eq!(conn.tables().await, ["people", "v"]);
    // A bound parameter is a literal by the time the view is stored.
    conn.prepare("CREATE VIEW w AS SELECT name FROM people WHERE id = $1")
        .query(&[2i64.into()])
        .await
        .unwrap();
    assert_eq!(rows(&conn, "SELECT * FROM w").await, "bob");
}

#[tokio::test]
async fn a_view_whose_table_changed_says_so() {
    let conn = Connection::open_in_memory().unwrap();
    let replace = |columns: &'static str| {
        let conn = conn.clone();
        async move {
            run(&conn, "DROP TABLE IF EXISTS t").await;
            run(&conn, &format!("CREATE TABLE t ({columns})")).await;
        }
    };
    replace("a INTEGER, b INTEGER").await;
    run(&conn, "CREATE VIEW v AS SELECT * FROM t").await;
    run(&conn, "CREATE VIEW n (x, y) AS SELECT * FROM t").await;
    run(&conn, "CREATE VIEW only_a AS SELECT a FROM t").await;
    for (columns, text) in [
        ("a INTEGER, b INTEGER, c INTEGER", "gives 3 columns, not 2"),
        // Same types: read by position, `a` would silently be `b`.
        ("b INTEGER, a INTEGER", "column a of its query became b"),
        ("a INTEGER, b VARCHAR", "column b changed from"),
    ] {
        replace(columns).await;
        for view in ["v", "n"] {
            let e = error(&conn, &format!("SELECT * FROM {view}")).await;
            assert!(e.contains("is stale") && e.contains(text), "{columns}: {e}");
        }
        run(&conn, "SELECT * FROM only_a").await;
    }
    run(&conn, "CREATE OR REPLACE VIEW v AS SELECT * FROM t").await;
    run(&conn, "SELECT * FROM v").await;

    replace("b INTEGER").await;
    let e = error(&conn, "SELECT * FROM only_a").await;
    assert!(
        e.contains("view memory.default.only_a") && e.contains("a"),
        "{e}"
    );
    run(&conn, "DROP TABLE t").await;
    let e = error(&conn, "SELECT * FROM only_a").await;
    assert!(
        e.contains("table not found") && e.contains("read by view memory.default.only_a"),
        "{e}"
    );
    run(&conn, "DROP VIEW only_a").await;
}

#[tokio::test]
async fn tables_and_views_share_names_and_refuse_each_others_statements() {
    let tmp = tempfile::tempdir().unwrap();
    let on_disk = Connection::open(tmp.path().join("db")).unwrap();
    for conn in [Connection::open_in_memory().unwrap(), on_disk] {
        run(&conn, "CREATE TABLE t (x INTEGER)").await;
        run(&conn, "INSERT INTO t VALUES (1), (2)").await;
        run(&conn, "CREATE VIEW v AS SELECT x FROM t").await;
        for (sql, text) in [
            ("CREATE VIEW v AS SELECT 1 AS x", "view 'v' already exists"),
            ("CREATE VIEW t AS SELECT 1 AS x", "table 't' already exists"),
            (
                "CREATE OR REPLACE VIEW t AS SELECT 1 AS x",
                "table 't' already exists",
            ),
            ("CREATE TABLE v (x INTEGER)", "view 'v' already exists"),
            ("CREATE TABLE v AS SELECT 1 AS x", "view 'v' already exists"),
            ("DROP TABLE v", "'v' is a view"),
            ("DROP TABLE IF EXISTS v", "'v' is a view"),
            ("DROP VIEW t", "'t' is a table"),
            ("DROP VIEW IF EXISTS t", "'t' is a table"),
            ("DROP VIEW nope", "view 'nope' not found"),
            ("INSERT INTO v VALUES (3)", "'v' is a view"),
            ("INSERT INTO v (x) VALUES (3)", "'v' is a view"),
            ("DELETE FROM v", "'v' is a view"),
            ("DELETE FROM v WHERE x = 1", "'v' is a view"),
        ] {
            let e = error(&conn, sql).await;
            assert!(e.contains(text), "{sql}: {e}");
        }
        run(&conn, "DROP VIEW IF EXISTS nope").await;
        assert_eq!(rows(&conn, "SELECT sum(x) FROM v").await, "3");
        // Writes that read a view.
        run(&conn, "INSERT INTO t SELECT x + 10 FROM v").await;
        run(&conn, "DELETE FROM t WHERE x < (SELECT max(x) - 1 FROM v)").await;
        assert_eq!(rows(&conn, "SELECT x FROM v ORDER BY x").await, "11;12");

        let batches = conn.sql("SELECT 1 AS x").await.unwrap();
        let e = conn
            .register_batches("v", batches.batches().to_vec())
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("v is a view"), "{e}");
        run(&conn, "DROP VIEW v").await;
        assert_eq!(conn.tables().await, ["t"]);
        run(&conn, "CREATE TABLE v (x INTEGER)").await;
    }
}

#[tokio::test]
async fn a_view_can_read_files() {
    let tmp = tempfile::tempdir().unwrap();
    let csv = tmp.path().join("it's.csv");
    std::fs::write(&csv, "a;b\n1;x\n2;y\n").unwrap();
    let path = csv.display().to_string().replace('\'', "''");
    let conn = Connection::open_in_memory().unwrap();
    run(
        &conn,
        &format!("CREATE VIEW f AS SELECT * FROM read_csv('{path}', header => true, delim => ';')"),
    )
    .await;
    assert_eq!(rows(&conn, "SELECT b FROM f WHERE a = 2").await, "y");
}

fn manifest(path: &std::path::Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path.join("manifest.json")).unwrap()).unwrap()
}

#[tokio::test]
async fn views_survive_a_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    {
        let conn = Connection::open(&path).unwrap();
        run(
            &conn,
            "CREATE TABLE t AS SELECT 1 AS x, DATE '2024-01-02' AS d",
        )
        .await;
        // Builds from before views open a database that has none.
        assert_eq!(manifest(&path)["format_version"], 1);
        assert!(manifest(&path).get("views").is_none());
        run(&conn, "CREATE VIEW v (a, b) AS SELECT x + 1, d FROM t").await;
        run(&conn, "CREATE VIEW gone AS SELECT 1 AS x").await;
        run(&conn, "DROP VIEW gone").await;
        // They would lose the views, so they must refuse one that has some.
        assert_eq!(manifest(&path)["format_version"], 2);
    }
    {
        let conn =
            Connection::open_with(&path, OpenOptions::default().with_read_only(true)).unwrap();
        assert_eq!(conn.tables().await, ["t", "v"]);
        assert_eq!(rows(&conn, "SELECT a, b FROM v").await, "2|2024-01-02");
        for sql in ["CREATE VIEW w AS SELECT 1 AS x", "DROP VIEW v"] {
            let e = error(&conn, sql).await;
            assert!(e.contains("read-only"), "{sql}: {e}");
        }
    }
    let conn = Connection::open(&path).unwrap();
    run(&conn, "INSERT INTO t VALUES (5, NULL)").await;
    assert_eq!(rows(&conn, "SELECT max(a) FROM v").await, "6");
    run(&conn, "DROP VIEW v").await;
    assert_eq!(manifest(&path)["format_version"], 1);
}
