//! A database opened with `Connection::open` keeps its tables across
//! reopens (E6, #371): every write statement, the column types the engine
//! uses, the single-writer lock, and what a crash can leave behind.

use std::path::Path;

use arneb::{Connection, OpenOptions};

/// The rows of `sql`, pretty-printed.
async fn rows(conn: &Connection, sql: &str) -> String {
    let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    arrow::util::pretty::pretty_format_batches(result.batches())
        .unwrap()
        .to_string()
}

async fn run(conn: &Connection, sql: &str) {
    conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn open(path: &Path) -> Connection {
    Connection::open(path).unwrap()
}

fn data_files(path: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(dirs) = std::fs::read_dir(path.join("data")) else {
        return out;
    };
    for dir in dirs.flatten() {
        for file in std::fs::read_dir(dir.path()).unwrap().flatten() {
            out.push(file.path().display().to_string());
        }
    }
    out.sort();
    out
}

#[tokio::test]
async fn create_insert_and_ctas_survive_a_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("analytics.arneb");
    {
        let conn = open(&path);
        run(&conn, "CREATE TABLE t (id BIGINT, name VARCHAR)").await;
        run(&conn, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;
        run(&conn, "INSERT INTO t VALUES (3, 'c')").await;
        run(&conn, "CREATE TABLE empty (x INTEGER)").await;
        run(
            &conn,
            "CREATE TABLE big AS SELECT id * 10 AS v FROM t WHERE id > 1",
        )
        .await;
        assert_eq!(
            conn.database_path(),
            Some(path.canonicalize().unwrap().as_path())
        );
    }
    let conn = open(&path);
    assert_eq!(conn.tables().await, vec!["big", "empty", "t"]);
    assert_eq!(
        rows(&conn, "SELECT id, name FROM t ORDER BY id").await,
        "+----+------+\n\
         | id | name |\n\
         +----+------+\n\
         | 1  | a    |\n\
         | 2  | b    |\n\
         | 3  | c    |\n\
         +----+------+"
    );
    assert_eq!(
        rows(&conn, "SELECT count(*) AS n FROM empty").await,
        "+---+\n| n |\n+---+\n| 0 |\n+---+"
    );
    assert_eq!(
        rows(&conn, "SELECT v FROM big ORDER BY v").await,
        "+----+\n| v  |\n+----+\n| 20 |\n| 30 |\n+----+"
    );
    // The reopened tables take more writes.
    run(&conn, "INSERT INTO empty VALUES (7)").await;
    drop(conn);
    let conn = open(&path);
    assert_eq!(
        rows(&conn, "SELECT x FROM empty").await,
        "+---+\n| x |\n+---+\n| 7 |\n+---+"
    );
}

#[tokio::test]
async fn delete_and_drop_survive_a_reopen_and_free_their_files() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    {
        let conn = open(&path);
        run(
            &conn,
            "CREATE TABLE t AS SELECT * FROM (VALUES (1), (2), (3), (4)) AS v(x)",
        )
        .await;
        run(&conn, "INSERT INTO t VALUES (5)").await;
        let deleted = conn.sql("DELETE FROM t WHERE x % 2 = 0").await.unwrap();
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(deleted.batches())
                .unwrap()
                .to_string(),
            "+------+\n| rows |\n+------+\n| 2    |\n+------+"
        );
        run(&conn, "CREATE TABLE gone (y INTEGER)").await;
        run(&conn, "INSERT INTO gone VALUES (1)").await;
        run(&conn, "DROP TABLE gone").await;
        run(&conn, "CREATE TABLE cleared AS SELECT 1 AS z").await;
        run(&conn, "DELETE FROM cleared").await;
    }
    // Closing deleted the files the DELETEs and the DROP replaced: one
    // file is left, t's kept rows.
    assert_eq!(data_files(&path).len(), 1, "{:?}", data_files(&path));
    let conn = open(&path);
    assert_eq!(conn.tables().await, vec!["cleared", "t"]);
    assert_eq!(
        rows(&conn, "SELECT x FROM t ORDER BY x").await,
        "+---+\n| x |\n+---+\n| 1 |\n| 3 |\n| 5 |\n+---+"
    );
    assert_eq!(
        rows(&conn, "SELECT count(*) AS n FROM cleared").await,
        "+---+\n| n |\n+---+\n| 0 |\n+---+"
    );
    assert!(conn.sql("SELECT * FROM gone").await.is_err());
    // A dropped table's name can be used again.
    run(&conn, "CREATE TABLE gone (y VARCHAR)").await;
    run(&conn, "INSERT INTO gone VALUES ('back')").await;
    drop(conn);
    let conn = open(&path);
    assert_eq!(
        rows(&conn, "SELECT y FROM gone").await,
        "+------+\n| y    |\n+------+\n| back |\n+------+"
    );
}

#[tokio::test]
async fn column_types_round_trip() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("types");
    let create = "CREATE TABLE t (\
        b BOOLEAN, i INTEGER, bi BIGINT, si SMALLINT, r REAL, d DOUBLE, \
        dec DECIMAL(12, 2), wide DECIMAL(38, 10), v VARCHAR, c CHAR(3), \
        dt DATE, ts TIMESTAMP, n BIGINT NOT NULL)";
    let insert = "INSERT INTO t VALUES \
        (true, 1, 10000000000, 7, 1.5, 2.25, DECIMAL '1234.56', \
         DECIMAL '12345678.0123456789', 'hello', 'ab', DATE '2024-02-29', \
         TIMESTAMP '2024-02-29 13:14:15.123456', 1), \
        (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2)";
    let query = "SELECT * FROM t ORDER BY n";
    let (schema, before, ctas_schema, ctas_before) = {
        let conn = open(&path);
        run(&conn, create).await;
        run(&conn, insert).await;
        // Arrays come from a query: CREATE TABLE takes no ARRAY column.
        run(
            &conn,
            "CREATE TABLE copy AS SELECT *, ARRAY[n, n + 1] AS arr, ARRAY['x', v] AS words FROM t",
        )
        .await;
        (
            conn.table_schema("t").await.unwrap(),
            rows(&conn, query).await,
            conn.table_schema("copy").await.unwrap(),
            rows(&conn, "SELECT * FROM copy ORDER BY n").await,
        )
    };
    let conn = open(&path);
    assert_eq!(conn.table_schema("t").await.unwrap(), schema);
    assert_eq!(rows(&conn, query).await, before);
    assert_eq!(conn.table_schema("copy").await.unwrap(), ctas_schema);
    assert_eq!(
        rows(&conn, "SELECT * FROM copy ORDER BY n").await,
        ctas_before
    );
    assert!(before.contains("1234.56"), "{before}");
    assert!(before.contains("2024-02-29T13:14:15.123456"), "{before}");
    assert!(ctas_before.contains("[1, 2]"), "{ctas_before}");
    // NOT NULL is kept.
    let err = conn
        .sql("INSERT INTO t (n) VALUES (NULL)")
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("not-null") || err.contains("null"), "{err}");
}

#[tokio::test]
async fn a_second_writer_is_refused_until_the_first_closes() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    let first = open(&path);
    let clone = first.clone();
    let err = Connection::open(&path).unwrap_err().to_string();
    assert!(err.contains("is locked"), "{err}");
    let err = Connection::open_with(&path, OpenOptions::default().with_read_only(true))
        .unwrap_err()
        .to_string();
    assert!(err.contains("is locked"), "{err}");
    run(&clone, "CREATE TABLE t (x INTEGER)").await;
    drop(first);
    // A clone keeps the database open.
    assert!(Connection::open(&path).is_err());
    drop(clone);
    let second = open(&path);
    assert_eq!(second.tables().await, vec!["t"]);
}

#[tokio::test]
async fn read_only_opens_share_the_database_and_refuse_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    {
        let conn = open(&path);
        run(&conn, "CREATE TABLE t AS SELECT 42 AS x").await;
    }
    let read_only = || Connection::open_with(&path, OpenOptions::default().with_read_only(true));
    let a = read_only().unwrap();
    let b = read_only().unwrap();
    assert_eq!(
        rows(&a, "SELECT x FROM t").await,
        rows(&b, "SELECT x FROM t").await
    );
    assert!(a.sql("INSERT INTO t VALUES (1)").await.is_err());
    let err = Connection::open(&path).unwrap_err().to_string();
    assert!(err.contains("is locked"), "{err}");
    drop((a, b));
    open(&path);
    // Read-only never creates a database.
    let err = Connection::open_with(
        tmp.path().join("missing"),
        OpenOptions::default().with_read_only(true),
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("no database"), "{err}");
    assert!(!tmp.path().join("missing").exists());
}

#[tokio::test]
async fn crash_leftovers_are_ignored_then_cleaned() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    {
        let conn = open(&path);
        run(&conn, "CREATE TABLE t AS SELECT 1 AS x").await;
    }
    // What a crash between writing a file and committing leaves: a data
    // file no manifest lists, in the table's directory and in a new
    // table's, and a manifest that was never renamed.
    let committed = data_files(&path);
    assert_eq!(committed.len(), 1);
    let table_dir = Path::new(&committed[0]).parent().unwrap();
    std::fs::copy(&committed[0], table_dir.join("999.parquet")).unwrap();
    std::fs::create_dir_all(path.join("data/new-998")).unwrap();
    std::fs::copy(&committed[0], path.join("data/new-998/997.parquet")).unwrap();
    std::fs::write(path.join("manifest.json.tmp"), b"{\"half\": ").unwrap();

    let conn = open(&path);
    assert_eq!(conn.tables().await, vec!["t"]);
    assert_eq!(
        rows(&conn, "SELECT count(*) AS n FROM t").await,
        "+---+\n| n |\n+---+\n| 1 |\n+---+"
    );
    assert_eq!(data_files(&path), committed);
    assert!(!path.join("manifest.json.tmp").exists());
}

#[tokio::test]
async fn refuses_what_is_not_a_database() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(tmp.path().join("notes.txt"), b"mine").unwrap();
    let err = Connection::open(tmp.path()).unwrap_err().to_string();
    assert!(err.contains("not an Arneb database"), "{err}");
    assert!(!tmp.path().join("lock").exists());
    let file = tmp.path().join("notes.txt");
    let err = Connection::open(&file).unwrap_err().to_string();
    assert!(err.contains("is a file"), "{err}");
    std::fs::create_dir(tmp.path().join("other")).unwrap();
    std::fs::write(
        tmp.path().join("other/manifest.json"),
        b"{\"format\": \"x\"}",
    )
    .unwrap();
    assert!(Connection::open(tmp.path().join("other")).is_err());
}

#[tokio::test]
async fn in_memory_and_file_tables_sit_beside_database_tables() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    let conn = open(&path);
    run(&conn, "CREATE TABLE kept (x INTEGER)").await;
    let batch = conn.sql("SELECT 1 AS y").await.unwrap().into_batches();
    conn.register_batches("scratch", batch.clone())
        .await
        .unwrap();
    // Names are shared: neither kind may take the other's.
    assert!(conn.register_batches("kept", batch).await.is_err());
    assert!(conn.sql("CREATE TABLE scratch (z INTEGER)").await.is_err());
    // Writes to the in-memory table stay in memory.
    run(&conn, "INSERT INTO scratch VALUES (2)").await;
    run(&conn, "INSERT INTO kept SELECT y FROM scratch").await;
    drop(conn);
    let conn = open(&path);
    assert_eq!(conn.tables().await, vec!["kept"]);
    assert_eq!(
        rows(&conn, "SELECT x FROM kept ORDER BY x").await,
        "+---+\n| x |\n+---+\n| 1 |\n| 2 |\n+---+"
    );
}

/// Many small inserts leave few files, with every row, of every type.
#[tokio::test]
async fn small_inserts_are_merged_into_few_files() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    let conn = open(&path);
    run(
        &conn,
        "CREATE TABLE t (id BIGINT NOT NULL, name VARCHAR, c CHAR(3), price DECIMAL(20, 4), \
         day DATE, at TIMESTAMP, r REAL, tags VARCHAR[], raw VARBINARY)",
    )
    .await;
    // Another table, to see that it is left alone.
    run(&conn, "CREATE TABLE other AS SELECT 1 AS x").await;
    let insert = |i: usize| {
        let name = match i % 5 {
            0 => "NULL".to_string(),
            _ => format!("'name {i}'"),
        };
        format!(
            "INSERT INTO t VALUES ({i}, {name}, 'ab', {i}.1234, DATE '2026-01-01', \
             TIMESTAMP '2026-01-01 01:02:03.456', {i}.5, ARRAY['x', NULL, '{i}'], X'00FF')"
        )
    };
    for i in 0..15 {
        run(&conn, &insert(i)).await;
    }
    let all = "SELECT * FROM t ORDER BY id";
    let before = rows(&conn, all).await;
    // A query started before the merge still reads the files it replaces.
    let mut started = conn.sql_stream("SELECT id FROM t");
    let first = started.next().await.unwrap().unwrap();
    for i in 15..100 {
        run(&conn, &insert(i)).await;
    }
    let mut seen = first.num_rows();
    while let Some(batch) = started.next().await.unwrap() {
        seen += batch.num_rows();
    }
    assert_eq!(seen, 15);

    let after = rows(&conn, all).await;
    drop(conn);
    assert!(data_files(&path).len() < 17, "{:?}", data_files(&path));
    let conn = open(&path);
    assert_eq!(rows(&conn, all).await, after);
    let ids = conn.sql("SELECT id FROM t ORDER BY id").await.unwrap();
    let ids: Vec<i64> = ids
        .batches()
        .iter()
        .flat_map(|b| {
            let ids = b.column(0).as_any();
            let ids = ids.downcast_ref::<arrow::array::Int64Array>().unwrap();
            ids.values().to_vec()
        })
        .collect();
    assert_eq!(ids, (0..100).collect::<Vec<_>>());
    // The rows merged are the rows inserted.
    assert_eq!(
        rows(&conn, "SELECT * FROM t WHERE id < 15 ORDER BY id").await,
        before
    );
    assert_eq!(
        rows(&conn, "SELECT count(*) AS n FROM other").await,
        "+---+\n| n |\n+---+\n| 1 |\n+---+"
    );
    // Writes that replace rows go on as before.
    run(&conn, "DELETE FROM t WHERE id >= 10").await;
    assert_eq!(
        rows(&conn, "SELECT count(*) AS n FROM t").await,
        "+----+\n| n  |\n+----+\n| 10 |\n+----+"
    );
}

/// Files registered on a database stay registered, with views over them;
/// the table reads the file as it is now, and `DROP TABLE` forgets it
/// without deleting it.
#[tokio::test]
async fn registered_files_survive_a_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    let csv = tmp.path().join("zones.csv");
    std::fs::write(&csv, "id,zip\n1,01234\n").unwrap();
    let parquet = tmp.path().join("trips.parquet");
    let conn = open(&path);
    run(
        &conn,
        &format!("COPY (SELECT 7 AS n) TO '{}'", parquet.display()),
    )
    .await;
    conn.register_csv("zones", csv.to_str().unwrap())
        .await
        .unwrap();
    conn.register_parquet("trips", parquet.to_str().unwrap())
        .await
        .unwrap();
    run(&conn, "CREATE VIEW zips AS SELECT zip FROM zones").await;
    drop(conn);

    std::fs::write(&csv, "id,zip\n1,01234\n2,00501\n").unwrap();
    let conn = open(&path);
    assert_eq!(conn.tables().await, vec!["trips", "zips", "zones"]);
    // The name is taken before the file is read in this session.
    for statement in [
        "CREATE TABLE zones (x INTEGER)",
        "CREATE VIEW zones AS SELECT 1 AS x",
    ] {
        let err = conn.sql(statement).await.unwrap_err().to_string();
        assert!(err.contains("already exists"), "{statement}: {err}");
    }
    let batch = conn.sql("SELECT 1 AS y").await.unwrap().into_batches();
    assert!(conn.register_batches("zones", batch).await.is_err());
    for statement in ["INSERT INTO zones VALUES (3, 'x')", "DELETE FROM zones"] {
        let err = conn.sql(statement).await.unwrap_err().to_string();
        assert!(err.contains("read-only file table"), "{statement}: {err}");
    }
    assert_eq!(
        rows(&conn, "SELECT zip FROM zips ORDER BY zip").await,
        "+-------+\n| zip   |\n+-------+\n| 00501 |\n| 01234 |\n+-------+"
    );
    assert_eq!(
        rows(&conn, "SELECT n FROM trips").await,
        "+---+\n| n |\n+---+\n| 7 |\n+---+"
    );
    run(&conn, "DROP TABLE zones").await;
    assert!(csv.exists());
    assert!(conn.sql("SELECT * FROM zones").await.is_err());
    run(&conn, "CREATE TABLE zones AS SELECT 5 AS id").await;
    drop(conn);
    let conn = open(&path);
    assert_eq!(
        rows(&conn, "SELECT id FROM zones").await,
        "+----+\n| id |\n+----+\n| 5  |\n+----+"
    );
}

/// A registered file that is gone does not keep the database from opening:
/// only reading it fails, saying which file, and it can be dropped.
#[tokio::test]
async fn a_registered_file_that_is_gone_fails_only_its_reads() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    let csv = tmp.path().join("gone.csv");
    std::fs::write(&csv, "x\n1\n").unwrap();
    let conn = open(&path);
    conn.register_csv("gone", csv.to_str().unwrap())
        .await
        .unwrap();
    run(&conn, "CREATE TABLE t AS SELECT 1 AS x").await;
    drop(conn);
    std::fs::remove_file(&csv).unwrap();
    let conn = open(&path);
    assert_eq!(conn.tables().await, vec!["gone", "t"]);
    run(&conn, "SELECT * FROM t").await;
    let err = conn.sql("SELECT * FROM gone").await.unwrap_err();
    assert!(err.to_string().contains("gone.csv"), "{err}");
    // Back again, it is read without a reopen.
    std::fs::write(&csv, "x\n2\n").unwrap();
    run(&conn, "SELECT * FROM gone").await;
    run(&conn, "DROP TABLE gone").await;
    assert_eq!(conn.tables().await, vec!["t"]);
}

/// A read-only connection reads the files registered before, keeps none of
/// its own, and with file roots reads none outside them.
#[tokio::test]
async fn registered_files_on_a_read_only_connection() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("db");
    for dir in ["in", "out"] {
        std::fs::create_dir(tmp.path().join(dir)).unwrap();
        std::fs::write(tmp.path().join(dir).join("a.csv"), "x\n1\n").unwrap();
    }
    let file = |dir: &str| {
        let file = tmp.path().join(dir).join("a.csv");
        file.to_str().unwrap().to_string()
    };
    let conn = open(&path);
    conn.register_csv("inside", &file("in")).await.unwrap();
    conn.register_csv("outside", &file("out")).await.unwrap();
    drop(conn);

    let options = || OpenOptions::default().with_read_only(true);
    let conn = Connection::open_with(&path, options()).unwrap();
    run(&conn, "SELECT * FROM outside").await;
    conn.register_csv("mine", &file("in")).await.unwrap();
    run(&conn, "SELECT * FROM mine").await;
    assert!(conn.sql("DROP TABLE inside").await.is_err());
    drop(conn);

    let root = tmp.path().join("in");
    let options = options().with_file_roots([root.to_str().unwrap()]);
    let conn = Connection::open_with(&path, options).unwrap();
    assert_eq!(conn.tables().await, vec!["inside", "outside"]);
    run(&conn, "SELECT * FROM inside").await;
    let err = conn.sql("SELECT * FROM outside").await.unwrap_err();
    assert!(err.to_string().contains("only under"), "{err}");
}
