//! The embedding API end to end: registering each kind of table, querying
//! across them, prepared statements, cancellation and the blocking API.

use std::sync::Arc;
use std::time::Duration;

use arneb::{params, Connection, Error, RecordBatch, Value};
use arrow::array::{Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

fn numbers(name: &str, values: Vec<i64>) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(values))],
    )
    .unwrap()
}

fn people() -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["Ann", "O'Neil", "Cy"])),
        ],
    )
    .unwrap()
}

fn write_parquet(path: &std::path::Path, batch: &RecordBatch) {
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

/// Every value of the first column as text, row by row.
fn first_column(result: &arneb::QueryResult) -> Vec<String> {
    result
        .batches()
        .iter()
        .flat_map(|b| {
            let column = b.column(0);
            (0..column.len())
                .map(|i| arrow::util::display::array_value_to_string(column, i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn batches_parquet_and_csv_tables_are_queried_together() {
    let dir = tempfile::tempdir().unwrap();
    let orders = dir.path().join("orders.parquet");
    write_parquet(
        &orders,
        &RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("person", DataType::Int64, false),
                Field::new("amount", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 2, 3])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .unwrap(),
    );
    let cities = dir.path().join("cities.csv");
    std::fs::write(
        &cities,
        "person,city,score\n1,Taipei,1.5\n2,Tainan,\n3,Taipei,2\n",
    )
    .unwrap();

    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("people", vec![people()])
        .await
        .unwrap();
    conn.register_parquet("orders", orders.to_str().unwrap())
        .await
        .unwrap();
    conn.register_csv("cities", cities.to_str().unwrap())
        .await
        .unwrap();

    let result = conn
        .sql(
            "SELECT c.city, count(DISTINCT p.name), sum(o.amount), sum(c.score) \
             FROM people p JOIN orders o ON o.person = p.id JOIN cities c ON c.person = p.id \
             GROUP BY c.city ORDER BY c.city",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&result), ["Tainan", "Taipei"]);
    let batch = &result.batches()[0];
    let sums = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!((sums.value(0), sums.value(1)), (30, 70));
    // The CSV column is inferred as DOUBLE, and an empty field is NULL.
    let scores = batch
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert!(scores.is_null(0));
    assert_eq!(scores.value(1), 5.0);
    assert_eq!(result.num_rows(), 2);
    assert_eq!(result.schema().fields().len(), 4);
}

#[tokio::test]
async fn queries_read_files_directly() {
    let dir = tempfile::tempdir().unwrap();
    let numbers_file = dir.path().join("n.parquet");
    write_parquet(&numbers_file, &numbers("n", vec![1, 2, 3]));
    let csv = dir.path().join("c.csv");
    std::fs::write(&csv, "a,b\n1,x\n2,y\n").unwrap();
    let json = dir.path().join("j.ndjson");
    std::fs::write(&json, "{\"k\":1}\n{\"k\":2}\n").unwrap();

    let conn = Connection::open_in_memory().unwrap();
    let sum = conn
        .sql(&format!(
            "SELECT sum(n) FROM read_parquet('{}')",
            numbers_file.display()
        ))
        .await
        .unwrap();
    assert_eq!(first_column(&sum), ["6"]);
    let rows = conn
        .sql(&format!("SELECT b FROM '{}' ORDER BY a", csv.display()))
        .await
        .unwrap();
    assert_eq!(first_column(&rows), ["x", "y"]);
    let count = conn
        .sql(&format!(
            "SELECT count(*) FROM read_json('{}')",
            json.display()
        ))
        .await
        .unwrap();
    assert_eq!(first_column(&count), ["2"]);
}

/// A local path names the file the system finds there: with `.`, `..` and
/// repeated slashes, and in directories whose names hold characters an
/// object store would escape (iCloud Drive is `com~apple~CloudDocs`).
#[tokio::test]
async fn a_local_path_means_what_it_means_to_the_system() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().display().to_string();
    let names = [
        "plain",
        "com~apple~CloudDocs",
        "a#b",
        "100%",
        "a%20b",
        "{x}",
        "\u{e9}t\u{e9} \u{53f0}\u{5317}",
        "it's",
    ];
    for (i, name) in names.iter().enumerate() {
        let sub = dir.path().join(name);
        std::fs::create_dir(&sub).unwrap();
        std::fs::write(sub.join("p.csv"), format!("x\n{i}\n")).unwrap();
    }
    let conn = Connection::open_in_memory().unwrap();
    let mut wrong = Vec::new();
    for (i, name) in names.iter().enumerate() {
        let quoted = name.replace('\'', "''");
        for path in [
            format!("{base}/{quoted}/p.csv"),
            format!("{base}/{quoted}/*.csv"),
            format!("{base}/{quoted}/./p.csv"),
            format!("{base}/plain/../{quoted}/p.csv"),
            format!("{base}/plain/../{quoted}/*.csv"),
            format!("{base}/./plain/.././{quoted}//p.csv"),
            #[cfg(not(windows))]
            format!("file://{base}/plain/../{quoted}/p.csv"),
        ] {
            match conn.sql(&format!("SELECT x FROM '{path}'")).await {
                Ok(result) if first_column(&result) == [i.to_string()] => {}
                Ok(result) => wrong.push(format!("{path}: {:?}", first_column(&result))),
                Err(e) => wrong.push(format!("{path}: {e}")),
            }
        }
        // The same for a file registered as a table.
        let table = format!("t{i}");
        let path = format!("{base}/plain/../{name}/./p.csv");
        match conn.register_csv(&table, &path).await {
            Ok(()) => {
                let result = conn.sql(&format!("SELECT x FROM {table}")).await.unwrap();
                assert_eq!(first_column(&result), [i.to_string()], "{path}");
            }
            Err(e) => wrong.push(format!("register_csv {path}: {e}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // COPY writes where the same path reads.
    let path = format!("{base}/plain/../com~apple~CloudDocs/out.csv");
    conn.sql(&format!("COPY (SELECT 42 AS x) TO '{path}'"))
        .await
        .unwrap();
    assert!(dir.path().join("com~apple~CloudDocs/out.csv").exists());
    let read = conn.sql(&format!("SELECT x FROM '{path}'")).await.unwrap();
    assert_eq!(first_column(&read), ["42"]);

    // A path that leads nowhere is an error that names it, as written.
    let missing = format!("{base}/missing/../plain/p.csv");
    let err = conn
        .sql(&format!("SELECT x FROM '{missing}'"))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains(&missing), "{err}");
}

/// The ways to write a path on Windows: with `\` or `/`, the drive in either
/// case, `\\?\...`, a `file://` URI, and wildcards after any of them.
#[cfg(windows)]
#[tokio::test]
async fn a_windows_path_reads_and_writes_its_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    for (file, x) in [("a.csv", 1), (r"sub\b.csv", 2), (r"sub\c.csv", 3)] {
        std::fs::write(dir.path().join(file), format!("x\n{x}\n")).unwrap();
    }
    let verbatim = std::fs::canonicalize(dir.path()).unwrap();
    let verbatim = verbatim.to_str().unwrap();
    let base = verbatim.strip_prefix(r"\\?\").unwrap();
    let slashes = base.replace('\\', "/");
    let lower = base[..1].to_ascii_lowercase() + &base[1..];
    let conn = Connection::open_in_memory_with(
        arneb::OpenOptions::default().with_file_roots([base.to_string()]),
    )
    .unwrap();
    let mut wrong = Vec::new();
    for (path, sum) in [
        (format!(r"{base}\a.csv"), "1"),
        (format!("{slashes}/a.csv"), "1"),
        (format!(r"{lower}\a.csv"), "1"),
        (format!(r"{verbatim}\a.csv"), "1"),
        (format!("file:///{slashes}/a.csv"), "1"),
        (format!(r"{base}\sub\..\a.csv"), "1"),
        (format!(r"{base}\*.csv"), "1"),
        (format!(r"{base}\sub\*.csv"), "5"),
        (format!(r"{base}\sub\[b-c].csv"), "5"),
        (format!(r"{base}\sub\..\sub\?.csv"), "5"),
        (format!(r"{base}\**\*.csv"), "6"),
        (format!(r"{lower}\sub\*.csv"), "5"),
        (format!("{slashes}/sub/*.csv"), "5"),
        (format!("file:///{slashes}/sub/*.csv"), "5"),
    ] {
        match conn.sql(&format!("SELECT sum(x) FROM '{path}'")).await {
            Ok(result) if first_column(&result) == [sum] => {}
            Ok(result) => wrong.push(format!("{path}: {:?}", first_column(&result))),
            Err(e) => wrong.push(format!("{path}: {e}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    conn.register_csv("t", &format!(r"{base}\sub\b.csv"))
        .await
        .unwrap();
    let registered = conn.sql("SELECT x FROM t").await.unwrap();
    assert_eq!(first_column(&registered), ["2"]);

    let out = format!(r"{base}\sub\out.parquet");
    conn.sql(&format!("COPY (SELECT 42 AS x) TO '{out}'"))
        .await
        .unwrap();
    let read = conn.sql(&format!("SELECT x FROM '{out}'")).await.unwrap();
    assert_eq!(first_column(&read), ["42"]);

    // The roots hold for every way to write a path, and are listed as one.
    for path in [
        format!(r"{base}\..\a.csv"),
        r"C:\Windows\win.ini".to_string(),
        "c:/Windows/win.ini".to_string(),
        r"\\server\share\a.csv".to_string(),
    ] {
        let err = conn
            .sql(&format!("SELECT x FROM read_csv('{path}')"))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("only under"), "{path}: {err}");
        assert!(err.contains(&slashes), "{path}: {err}");
        assert!(!err.contains(&format!("/{slashes}")), "{path}: {err}");
    }
}

/// `..` goes up from where a symlink leads, as it does for the system and
/// for the check of the roots, so the file that is read is the one that
/// was allowed.
#[cfg(unix)]
#[tokio::test]
async fn dot_dot_after_a_symlink_goes_up_from_its_target() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let at = |path: &str| dir.path().join(path);
    for sub in ["root/deep/dir", "outside/dir"] {
        std::fs::create_dir_all(at(sub)).unwrap();
    }
    for (file, x) in [
        ("root/x.csv", 1),
        ("root/deep/x.csv", 2),
        ("outside/x.csv", 42),
    ] {
        std::fs::write(at(file), format!("x\n{x}\n")).unwrap();
    }
    symlink(at("root/deep/dir"), at("root/link")).unwrap();
    symlink(at("root/deep/dir"), at("outside/link")).unwrap();
    symlink(at("outside/dir"), at("root/out")).unwrap();

    let conn = Connection::open_in_memory_with(
        arneb::OpenOptions::default().with_file_roots([at("root").display().to_string()]),
    )
    .unwrap();
    for path in [
        "root/link/../x.csv",
        "root/link/../x*.csv",
        "outside/link/../x.csv",
    ] {
        let path = at(path);
        let result = conn
            .sql(&format!("SELECT x FROM '{}'", path.display()))
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert_eq!(first_column(&result), ["2"], "{}", path.display());
    }
    for path in [
        "root/out/../x.csv",
        "root/out/../x*.csv",
        "root/../outside/x.csv",
    ] {
        let path = at(path);
        let err = conn
            .sql(&format!("SELECT x FROM '{}'", path.display()))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("only under"), "{}: {err}", path.display());
    }
}

#[tokio::test]
async fn tables_lists_and_describes_registered_tables() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("n.parquet");
    write_parquet(&file, &numbers("n", vec![1]));

    let conn = Connection::open_in_memory().unwrap();
    assert!(conn.tables().await.is_empty());
    conn.register_batches("people", vec![people()])
        .await
        .unwrap();
    conn.register_parquet("numbers", file.to_str().unwrap())
        .await
        .unwrap();
    assert_eq!(conn.tables().await, ["numbers", "people"]);

    let schema = conn.table_schema("people").await.unwrap();
    let columns: Vec<(&str, &DataType)> = schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type()))
        .collect();
    assert_eq!(
        columns,
        [("id", &DataType::Int64), ("name", &DataType::Utf8)]
    );
    assert_eq!(
        conn.table_schema("numbers").await.unwrap().field(0).name(),
        "n"
    );
    assert!(matches!(
        conn.table_schema("nope").await,
        Err(Error::Invalid(_))
    ));
}

#[tokio::test]
async fn an_empty_result_still_has_its_columns() {
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("people", vec![people()])
        .await
        .unwrap();
    let result = conn
        .sql("SELECT id, name FROM people WHERE id > 100")
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 0);
    let schema = result.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "name"]);
}

/// The embedded engine reads SQL with PostgreSQL's rules, like pgwire: a
/// quoted literal against a BOOLEAN takes the boolean type, as one against
/// a number takes the number's.
#[tokio::test]
async fn string_literals_take_the_other_operand_type() {
    let conn = Connection::open_in_memory().unwrap();
    let sql = "SELECT x FROM (VALUES (1, true), (2, false)) AS t (x, b)";
    let result = conn.sql(&format!("{sql} WHERE b = 'f'")).await.unwrap();
    assert_eq!(first_column(&result), ["2"]);
    let result = conn.sql(&format!("{sql} WHERE x = '1'")).await.unwrap();
    assert_eq!(first_column(&result), ["1"]);
}

#[tokio::test]
async fn timestamps_with_and_without_a_zone_meet_in_utc() {
    let conn = Connection::open_in_memory().unwrap();
    // `z` has a zone, `p` does not; they are equal in row 1 only.
    let rows = "(VALUES
        (1, TIMESTAMP '1992-01-05 08:00:00+08:00', TIMESTAMP '1992-01-05 00:00:00'),
        (2, TIMESTAMP '2020-01-05 03:00:00 UTC', TIMESTAMP '2020-01-05 00:00:00')
        ) AS t(id, z, p)";
    for (condition, count) in [
        ("z < TIMESTAMP '1992-01-06 00:00:00 UTC'", 1),
        ("z = TIMESTAMP '1992-01-05 00:00:00'", 1),
        ("z = TIMESTAMP '1992-01-05 08:00:00 Asia/Taipei'", 1),
        ("z = CAST('1992-01-05' AS TIMESTAMP WITH TIME ZONE)", 1),
        ("p > TIMESTAMP '2000-01-01 00:00:00Z'", 1),
        ("z < now()", 2),
        ("z = p", 1),
        (
            "z BETWEEN DATE '2020-01-01' AND TIMESTAMP '2020-02-01 00:00:00'",
            1,
        ),
        (
            "z IN (TIMESTAMP '1992-01-05 00:00:00', TIMESTAMP '2020-01-05 03:00:00Z')",
            2,
        ),
        ("coalesce(z, p) >= p", 2),
    ] {
        let sql = format!("SELECT count(*) FROM {rows} WHERE {condition}");
        let result = conn.sql(&sql).await.unwrap();
        assert_eq!(first_column(&result), [count.to_string()], "{condition}");
    }
    for (sql, count) in [
        (
            format!("SELECT count(*) FROM {rows} JOIN (SELECT p AS q FROM {rows}) AS u ON z = q"),
            1,
        ),
        (
            format!("SELECT count(*) FROM (SELECT z FROM {rows} UNION SELECT p FROM {rows}) AS u"),
            3,
        ),
    ] {
        let result = conn.sql(&sql).await.unwrap();
        assert_eq!(first_column(&result), [count.to_string()], "{sql}");
    }
}

/// Parameters become typed literals: a string with quotes stays one value,
/// and numbers, NULL and dates bind as their types.
#[tokio::test]
async fn prepared_statements_bind_typed_values() {
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("people", vec![people()])
        .await
        .unwrap();

    let by_name = conn.prepare("SELECT id FROM people WHERE name = $1");
    let result = by_name.query(params!["O'Neil"]).await.unwrap();
    assert_eq!(first_column(&result), ["2"]);
    let result = by_name.query(params!["x' OR '1'='1"]).await.unwrap();
    assert_eq!(result.num_rows(), 0);

    let range = conn.prepare("SELECT count(*) FROM people WHERE id - $1 >= $2");
    let result = range.query(params![-1, 3]).await.unwrap();
    assert_eq!(first_column(&result), ["2"]);

    let typed = conn.prepare("SELECT $1 IS NULL, $2 + 0.5, $3 + INTERVAL '1' DAY");
    let result = typed
        .query(&[
            Value::Null,
            Value::from(1.0),
            Value::Date("2026-12-31".into()),
        ])
        .await
        .unwrap();
    let row: Vec<String> = (0..3)
        .map(|i| {
            arrow::util::display::array_value_to_string(result.batches()[0].column(i), 0).unwrap()
        })
        .collect();
    assert_eq!(row, ["true", "1.5", "2027-01-01"]);

    let special = conn.prepare("SELECT is_nan($1), $2 > 1e308");
    let result = special
        .query(params![f64::NAN, f64::INFINITY])
        .await
        .unwrap();
    let row: Vec<String> = (0..2)
        .map(|i| {
            arrow::util::display::array_value_to_string(result.batches()[0].column(i), 0).unwrap()
        })
        .collect();
    assert_eq!(row, ["true", "true"]);

    let decimal = conn.prepare("SELECT $1 * 2");
    let result = decimal
        .query(&[Value::Decimal("-1.25".into())])
        .await
        .unwrap();
    assert_eq!(first_column(&result), ["-2.50"]);
}

#[tokio::test]
async fn errors_carry_the_engine_message() {
    let conn = Connection::open_in_memory().unwrap();
    let err = conn.sql("SELECT * FROM missing").await.unwrap_err();
    assert!(matches!(err, Error::Query(_)), "{err:?}");
    assert!(err.to_string().contains("missing"), "{err}");
    let Error::Query(query) = &err else {
        unreachable!()
    };
    assert_eq!(query.sqlstate(), "42P01");
    let Error::Query(query) = conn.sql("SELECT 1 / 0").await.unwrap_err() else {
        panic!("a query error")
    };
    assert_eq!(query.sqlstate(), "22012");
    let Error::Query(query) = conn
        .sql("SELECT 1 INTERSECT ALL SELECT 1")
        .await
        .unwrap_err()
    else {
        panic!("a query error")
    };
    assert_eq!(query.sqlstate(), "0A000");

    let err = conn.register_batches("t", vec![]).await.unwrap_err();
    assert!(err.to_string().contains("no batches"), "{err}");
    let err = conn
        .register_parquet("t", "/no/such/file.parquet")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("file.parquet"), "{err}");
}

/// In-memory tables and files share one namespace, so a name can't be both.
#[tokio::test]
async fn a_name_is_one_kind_of_table() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("n.parquet");
    write_parquet(&file, &numbers("n", vec![1, 2]));

    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("t", vec![numbers("n", vec![1])])
        .await
        .unwrap();
    let err = conn
        .register_parquet("t", file.to_str().unwrap())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already registered"), "{err}");

    conn.register_parquet("f", file.to_str().unwrap())
        .await
        .unwrap();
    let err = conn
        .register_batches("f", vec![numbers("n", vec![1])])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already registered"), "{err}");

    // Re-registering the same kind replaces the table.
    conn.register_batches("t", vec![numbers("n", vec![5, 6, 7])])
        .await
        .unwrap();
    let result = conn.sql("SELECT count(*) FROM t").await.unwrap();
    assert_eq!(first_column(&result), ["3"]);
}

/// `cancel` stops a running statement from another task and returns at
/// once; the connection keeps working afterwards, and clones share its
/// tables. The runtime is shut down in the background at the end, since an
/// aborted statement stops only at its next await point.
#[test]
fn cancel_stops_a_running_statement() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let conn = Connection::open_in_memory().unwrap();
        conn.register_batches("n", vec![numbers("x", (0..4000).collect())])
            .await
            .unwrap();
        let clone = conn.clone();
        let running = tokio::spawn(async move {
            clone
                .sql("SELECT count(*) FROM n a, n b, n c WHERE a.x + b.x + c.x = -1")
                .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        conn.cancel();
        let result = tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("cancel returns promptly")
            .unwrap();
        assert!(matches!(result, Err(Error::Cancelled)), "{result:?}");

        let result = conn.sql("SELECT count(*) FROM n").await.unwrap();
        assert_eq!(first_column(&result), ["4000"]);
    });
    runtime.shutdown_background();
}

#[tokio::test]
async fn a_statement_takes_exactly_its_parameters() {
    let conn = Connection::open_in_memory().unwrap();
    let statement = conn.prepare("SELECT $1 + 1, '$2' -- $3");
    for wrong in [params![], params![1, 2]] {
        let err = statement.query(wrong).await.unwrap_err();
        assert!(matches!(err, Error::Invalid(_)), "{err:?}");
        assert!(err.to_string().contains("takes 1 parameters"), "{err}");
    }
    assert_eq!(
        first_column(&statement.query(params![41]).await.unwrap()),
        ["42"]
    );
}

#[tokio::test]
async fn a_zero_row_result_registers_as_an_empty_table() {
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("people", vec![people()])
        .await
        .unwrap();
    let none = conn
        .sql("SELECT id, name FROM people WHERE id < 0")
        .await
        .unwrap();
    let schema = none.schema();
    conn.register_batches_with_schema("nobody", schema, none.into_batches())
        .await
        .unwrap();
    let count = conn.sql("SELECT count(*) FROM nobody").await.unwrap();
    assert_eq!(first_column(&count), ["0"]);
}

#[tokio::test]
async fn a_memory_limit_is_applied_to_statements() {
    let options = arneb::OpenOptions::default().with_memory_limit(64 * 1024 * 1024);
    let conn = Connection::open_in_memory_with(options).unwrap();
    conn.register_batches("people", vec![people()])
        .await
        .unwrap();
    let result = conn
        .sql("SELECT name FROM people ORDER BY id")
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 3);
}

#[tokio::test]
async fn into_stream_yields_the_batches() {
    use futures::StreamExt;
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("people", vec![people()])
        .await
        .unwrap();
    let mut stream = conn
        .sql("SELECT name FROM people ORDER BY id")
        .await
        .unwrap()
        .into_stream();
    let mut rows = 0;
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 3);
}

#[cfg(feature = "blocking")]
#[test]
fn the_blocking_api_runs_without_a_runtime() {
    let conn = arneb::blocking::Connection::open_in_memory().unwrap();
    conn.register_batches("people", vec![people()]).unwrap();
    let result = conn.sql("SELECT count(*) FROM people").unwrap();
    assert_eq!(first_column(&result), ["3"]);
    let statement = conn.prepare("SELECT name FROM people WHERE id = $1");
    assert_eq!(first_column(&statement.query(params![3]).unwrap()), ["Cy"]);
    // The async connection underneath shares the tables.
    assert!(format!("{:?}", conn.as_async()).contains("Connection"));
}

#[tokio::test]
async fn sql_stream_returns_the_same_rows_batch_by_batch() {
    let conn = Connection::open_in_memory().unwrap();
    let batches: Vec<RecordBatch> = (0..20)
        .map(|i| numbers("x", (i * 100..i * 100 + 100).collect()))
        .collect();
    conn.register_batches("t", batches).await.unwrap();

    let mut stream = conn.sql_stream("SELECT x FROM t WHERE x % 2 = 0");
    let (mut seen, mut rows) = (0, 0);
    while let Some(batch) = stream.next().await.unwrap() {
        seen += 1;
        rows += batch.num_rows();
    }
    assert_eq!(rows, 1000);
    assert!(seen > 1, "one batch at a time, not one collected result");
    assert_eq!(stream.schema().unwrap().field(0).name(), "x");
    // Past the end it stays at the end.
    assert!(stream.next().await.unwrap().is_none());

    // No rows: the columns are known once the end is reached.
    let mut empty = conn.sql_stream("SELECT x AS y FROM t WHERE x < 0");
    assert!(empty.schema().is_none());
    assert!(empty.next().await.unwrap().is_none());
    assert_eq!(empty.schema().unwrap().field(0).name(), "y");

    // Statements that are not queries come through too.
    let mut created = conn.sql_stream("CREATE TABLE u AS SELECT 1 AS a");
    while created.next().await.unwrap().is_some() {}
    let mut explain = conn.sql_stream("EXPLAIN SELECT a FROM u");
    assert!(explain.next().await.unwrap().is_some());
}

#[tokio::test]
async fn sql_stream_reports_a_failure_after_the_rows_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.csv");
    // The cast fails only on the last row.
    let mut text = String::from("w\n");
    for i in 0..5000 {
        text.push_str(&format!("{i}\n"));
    }
    text.push_str("three\n");
    std::fs::write(&path, text).unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let sql = format!(
        "SELECT CAST(w AS BIGINT) AS n FROM read_csv('{}', sample_size => 1)",
        path.display()
    );
    let mut stream = conn.sql_stream(&sql);
    let mut rows = 0;
    let err = loop {
        match stream.next().await {
            Ok(Some(batch)) => rows += batch.num_rows(),
            Ok(None) => panic!("the statement should fail"),
            Err(e) => break e.to_string(),
        }
    };
    assert!(err.contains("three"), "{err}");
    assert!(rows < 5001, "{rows}");
    // Ended by a failure: it stays failed, not a normal end.
    let again = stream.next().await.unwrap_err().to_string();
    assert!(again.contains("three"), "{again}");
    assert!(stream.next().await.is_err());
}

#[tokio::test]
async fn cancel_stops_a_streamed_statement() {
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("t", vec![numbers("x", (0..1000).collect())])
        .await
        .unwrap();
    let mut stream = conn.sql_stream("SELECT a.x FROM t a CROSS JOIN t b CROSS JOIN t c");
    conn.cancel();
    assert!(matches!(stream.next().await, Err(Error::Cancelled)));
    assert!(matches!(stream.next().await, Err(Error::Cancelled)));
}

#[tokio::test]
async fn a_stream_outlives_its_connection() {
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("t", vec![numbers("x", vec![1, 2, 3])])
        .await
        .unwrap();
    let mut stream = conn.sql_stream("SELECT x FROM t");
    drop(conn);
    let mut rows = 0;
    while let Some(batch) = stream.next().await.unwrap() {
        rows += batch.num_rows();
    }
    assert_eq!(rows, 3);
}

#[tokio::test]
async fn a_file_table_refuses_writes_by_name_and_is_not_hidden() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.csv");
    std::fs::write(&path, "a,b\n1,x\n2,y\n").unwrap();
    let conn = Connection::open_in_memory().unwrap();
    conn.register_csv("t", path.to_str().unwrap())
        .await
        .unwrap();

    for sql in [
        "INSERT INTO t VALUES (3, 'z')",
        "DELETE FROM t",
        "DROP TABLE t",
    ] {
        let err = conn.sql(sql).await.unwrap_err().to_string();
        assert!(
            err.contains("table t is a read-only file table (t.csv)")
                && err.contains("CREATE TABLE ... AS SELECT"),
            "{sql}: {err}"
        );
    }
    for sql in ["CREATE TABLE t (x INT)", "CREATE TABLE t AS SELECT 1 AS x"] {
        let err = conn.sql(sql).await.unwrap_err().to_string();
        assert!(err.contains("already exists"), "{sql}: {err}");
    }
    // The file is still the table, with its rows.
    let n = conn.sql("SELECT count(*) FROM t").await.unwrap();
    let counts = n.batches()[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(counts, 2);
    // Other tables are written as before.
    conn.sql("CREATE TABLE m AS SELECT a FROM t").await.unwrap();
    conn.sql("INSERT INTO m VALUES (9)").await.unwrap();
    conn.sql("DROP TABLE m").await.unwrap();
}

#[tokio::test]
async fn a_read_only_connection_refuses_writes_but_registers_tables() {
    let conn = Connection::open_in_memory_with(arneb::OpenOptions::default().with_read_only(true))
        .unwrap();
    conn.register_batches("n", vec![numbers("x", vec![1, 2])])
        .await
        .unwrap();
    let result = conn.sql("SELECT sum(x) FROM n").await.unwrap();
    assert_eq!(result.num_rows(), 1);
    for sql in [
        "CREATE TABLE t (x BIGINT)",
        "CREATE TABLE t AS SELECT 1 AS x",
        "INSERT INTO n VALUES (3)",
        "DELETE FROM n",
        "DROP TABLE n",
    ] {
        let err = conn.sql(sql).await.unwrap_err().to_string();
        assert!(err.contains("read-only"), "{sql}: {err}");
    }
}

/// A wildcard under a root can match a symlink (a file or a directory)
/// that leads out of it; those matches are refused like a named one.
#[cfg(unix)]
#[tokio::test]
async fn a_wildcard_does_not_reach_out_of_the_roots_through_a_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(root.join("sub")).unwrap();
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(root.join("a.csv"), "x\n1\n").unwrap();
    std::fs::write(root.join("sub/b.csv"), "x\n2\n").unwrap();
    std::fs::write(outside.join("secret.csv"), "x\n42\n").unwrap();

    let conn = Connection::open_in_memory_with(
        arneb::OpenOptions::default().with_file_roots([root.display().to_string()]),
    )
    .unwrap();
    let r = root.display();
    let sum = conn
        .sql(&format!("SELECT sum(x) FROM '{r}/**/*.csv'"))
        .await
        .unwrap();
    assert_eq!(first_column(&sum), ["3"]);

    // A symlinked file, then a symlinked directory.
    std::os::unix::fs::symlink(outside.join("secret.csv"), root.join("link.csv")).unwrap();
    for (sql, named) in [
        (format!("SELECT sum(x) FROM '{r}/*.csv'"), "link.csv"),
        (format!("SELECT sum(x) FROM '{r}/link.csv'"), "link.csv"),
    ] {
        let err = conn.sql(&sql).await.unwrap_err().to_string();
        assert!(
            err.contains(named) && err.contains("only under"),
            "{sql}: {err}"
        );
    }
    std::fs::remove_file(root.join("link.csv")).unwrap();
    std::os::unix::fs::symlink(&outside, root.join("out")).unwrap();
    for sql in [
        format!("SELECT sum(x) FROM '{r}/*/secret.csv'"),
        format!("SELECT sum(x) FROM '{r}/**/*.csv'"),
    ] {
        let err = conn.sql(&sql).await.unwrap_err().to_string();
        assert!(
            err.contains("secret.csv") && err.contains("only under"),
            "{sql}: {err}"
        );
    }
}

#[tokio::test]
async fn copy_writes_a_file_that_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("n", vec![numbers("x", vec![1, 2, 3])])
        .await
        .unwrap();
    for format in ["parquet", "csv", "ndjson"] {
        let path = dir.path().join(format!("out.{format}"));
        let p = path.display();
        conn.sql(&format!("COPY (SELECT x FROM n WHERE x > 1) TO '{p}'"))
            .await
            .unwrap();
        let back = conn
            .sql(&format!("SELECT sum(x) FROM '{p}'"))
            .await
            .unwrap();
        let sum = back.batches()[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(sum, 5, "{format}");
    }
}

#[tokio::test]
async fn copy_is_refused_when_read_only_or_outside_the_roots() {
    let dir = tempfile::tempdir().unwrap();
    let inside = dir.path().join("in");
    std::fs::create_dir(&inside).unwrap();

    let conn = Connection::open_in_memory_with(arneb::OpenOptions::default().with_read_only(true))
        .unwrap();
    let path = inside.join("x.csv");
    let err = conn
        .sql(&format!("COPY (SELECT 1 AS a) TO '{}'", path.display()))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("read-only"), "{err}");
    assert!(!path.exists());

    let conn = Connection::open_in_memory_with(
        arneb::OpenOptions::default().with_file_roots([inside.display().to_string()]),
    )
    .unwrap();
    conn.sql(&format!("COPY (SELECT 1 AS a) TO '{}'", path.display()))
        .await
        .unwrap();
    assert!(path.exists());
    let outside = dir.path().join("x.csv");
    let err = conn
        .sql(&format!("COPY (SELECT 1 AS a) TO '{}'", outside.display()))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("may be written directly only under"), "{err}");
    assert!(!outside.exists());
}

#[tokio::test]
async fn json_columns_keep_the_order_of_the_file_keys() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("a.ndjson"),
        "{\"b\":1,\"a\":2}\n{\"c\":3,\"b\":4}\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("b.ndjson"), "{\"d\":5,\"a\":6}\n").unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let names = |result: &arneb::QueryResult| -> Vec<String> {
        result
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    };
    let d = dir.path().display();
    let one = conn
        .sql(&format!("SELECT * FROM '{d}/a.ndjson'"))
        .await
        .unwrap();
    assert_eq!(names(&one), ["b", "a", "c"]);
    let all = conn
        .sql(&format!(
            "SELECT * FROM read_json('{d}/*.ndjson', union_by_name => true)"
        ))
        .await
        .unwrap();
    assert_eq!(names(&all), ["b", "a", "c", "d"]);
}

/// #447: INTERSECT ALL and EXCEPT ALL fail with an error instead of
/// returning the DISTINCT result.
#[tokio::test]
async fn intersect_all_and_except_all_fail_instead_of_dropping_all() {
    let conn = Connection::open_in_memory().unwrap();
    for (sql, named) in [
        (
            "SELECT x FROM (VALUES (1), (1), (2)) AS t(x) INTERSECT ALL SELECT x FROM (VALUES (1), (1)) AS u(x)",
            "INTERSECT ALL",
        ),
        (
            "SELECT x FROM (VALUES (1), (1), (2)) AS t(x) EXCEPT ALL SELECT x FROM (VALUES (1)) AS u(x)",
            "EXCEPT ALL",
        ),
    ] {
        let err = conn.sql(sql).await.unwrap_err().to_string();
        assert!(err.contains(named), "{sql}: {err}");
    }
    // Without ALL the DISTINCT forms still answer.
    let result = conn
        .sql("SELECT x FROM (VALUES (1), (1), (2)) AS t(x) INTERSECT SELECT x FROM (VALUES (1), (1)) AS u(x)")
        .await
        .unwrap();
    assert_eq!(first_column(&result), ["1"]);
}

/// BY NAME set operations fail with an error instead of matching the
/// columns by position (#448 review, #449).
#[tokio::test]
async fn by_name_set_operations_fail_instead_of_running_by_position() {
    let conn = Connection::open_in_memory().unwrap();
    for (sql, named) in [
        (
            "SELECT 1 AS a, 2 AS b UNION BY NAME SELECT 3 AS b, 4 AS a",
            "UNION BY NAME",
        ),
        (
            "SELECT 1 AS a UNION ALL BY NAME SELECT 1 AS a",
            "UNION ALL BY NAME",
        ),
        (
            "SELECT 1 AS a, 2 AS b INTERSECT BY NAME SELECT 2 AS b, 1 AS a",
            "INTERSECT BY NAME",
        ),
    ] {
        let err = conn.sql(sql).await.unwrap_err().to_string();
        assert!(err.contains(named), "{sql}: {err}");
    }
    // Without BY NAME, UNION ALL still keeps both rows.
    let result = conn
        .sql("SELECT 1 AS a UNION ALL SELECT 1 AS a")
        .await
        .unwrap();
    assert_eq!(first_column(&result), ["1", "1"]);
}

/// A timestamp cast to VARCHAR reads as in Trino: a space between date and
/// time, and fractional digits only when there are any (#464). Both the
/// plan-time fold of a literal and the cast of a column.
#[tokio::test]
async fn timestamps_cast_to_varchar_as_trino_writes_them() {
    let conn = Connection::open_in_memory().unwrap();
    let literal = conn
        .sql("SELECT CAST(TIMESTAMP '2020-01-01 00:00:02' AS VARCHAR)")
        .await
        .unwrap();
    assert_eq!(first_column(&literal), ["2020-01-01 00:00:02"]);

    conn.sql("CREATE TABLE t (ts TIMESTAMP)").await.unwrap();
    conn.sql(
        "INSERT INTO t VALUES (TIMESTAMP '2020-01-01 00:00:02'), \
         (TIMESTAMP '2020-01-01 00:00:02.25'), (TIMESTAMP '2020-01-01 00:00:02.123456')",
    )
    .await
    .unwrap();
    let column = conn
        .sql("SELECT CAST(ts AS VARCHAR) FROM t ORDER BY ts")
        .await
        .unwrap();
    assert_eq!(
        first_column(&column),
        [
            "2020-01-01 00:00:02",
            "2020-01-01 00:00:02.123456",
            "2020-01-01 00:00:02.250",
        ]
    );
}

/// `INSERT` stores what `CAST` to the column's type gives, or fails where
/// `CAST` does and stores nothing.
#[tokio::test]
async fn an_insert_converts_values_as_a_cast_does() {
    let conn = Connection::open_in_memory().unwrap();
    let values = [
        "1.7",
        "-1.5",
        "2.5",
        "0.49",
        "2.7e0",
        "-0.5e0",
        "CAST(2.5 AS REAL)",
        "32767.5",
        "1e300",
        "nan()",
        "3000000000",
        "7",
        "true",
        "'1.7'",
        "' 7 '",
        "'abc'",
        "'2020-01-02 03:04:05.25'",
        "DATE '2020-01-02'",
        "TIMESTAMP '2020-01-02 03:04:05'",
        "TIMESTAMP '1969-12-31 23:59:59.9999995'",
        "NULL",
    ];
    let types = [
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "REAL",
        "DOUBLE",
        "DECIMAL(5,1)",
        "VARCHAR",
        "BOOLEAN",
        "DATE",
        "TIMESTAMP",
    ];
    let mut wrong = Vec::new();
    for ty in types {
        let sql = format!("CREATE TABLE t (id INTEGER, v {ty})");
        conn.sql(&sql).await.unwrap();
        for value in values {
            let cast =
                format!("SELECT CAST(CAST(v AS {ty}) AS VARCHAR) FROM (SELECT {value} AS v) s");
            let cast = conn.sql(&cast).await.map(|r| first_column(&r));
            // The first row converts in every case.
            let insert = format!("INSERT INTO t SELECT 1, NULL UNION ALL SELECT 2, {value}");
            let stored = match conn.sql(&insert).await {
                Ok(_) => {
                    let rows = "SELECT CAST(v AS VARCHAR) FROM t WHERE id = 2";
                    Ok(first_column(&conn.sql(rows).await.unwrap()))
                }
                Err(e) => {
                    let rows = conn.sql("SELECT CAST(count(*) AS VARCHAR) FROM t").await;
                    assert_eq!(first_column(&rows.unwrap()), ["0"], "{insert}: {e}");
                    Err(e)
                }
            };
            let same = match (&cast, &stored) {
                (Ok(cast), Ok(stored)) => cast == stored,
                (cast, stored) => cast.is_err() == stored.is_err(),
            };
            if !same {
                wrong.push(format!("{value} as {ty}: CAST {cast:?}, INSERT {stored:?}"));
            }
            conn.sql("DELETE FROM t").await.unwrap();
        }
        conn.sql("DROP TABLE t").await.unwrap();
    }
    assert!(wrong.is_empty(), "\n{}\n", wrong.join("\n"));
}

/// The text of an array goes into an array column element by element, as with
/// `CAST`.
#[tokio::test]
async fn an_insert_reads_the_text_of_an_array() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql("CREATE TABLE t (n INTEGER[], s VARCHAR[])")
        .await
        .unwrap();
    let insert = "INSERT INTO t VALUES ('{1,2}', '{a,\"b,c\",NULL}'), ('{}', NULL)";
    conn.sql(insert).await.unwrap();
    let rows = "SELECT CAST(coalesce(n[2], -1) AS VARCHAR) || ' ' || coalesce(s[2], '-') FROM t";
    let rows = first_column(&conn.sql(rows).await.unwrap());
    assert_eq!(rows, ["2 b,c", "-1 -"]);
    let bad = "INSERT INTO t VALUES ('{1,x}', NULL)";
    let err = conn.sql(bad).await.unwrap_err().to_string();
    assert!(err.contains("INSERT into t: column n"), "{err}");
}

/// Equi-joins on TINYINT, SMALLINT and TIMESTAMP columns run as hash joins
/// instead of failing with "unsupported key type", NULL keys match
/// nothing, and integer keys of different widths match by value.
#[tokio::test]
async fn joins_on_tinyint_smallint_and_timestamp_keys() {
    let conn = Connection::open_in_memory().unwrap();
    for (ty, left, right, expected) in [
        (
            "TINYINT",
            "(1),(2),(NULL),(-3)",
            "(2),(3),(NULL),(-3)",
            vec!["-3", "2"],
        ),
        ("SMALLINT", "(1),(300),(NULL)", "(300),(NULL)", vec!["300"]),
        (
            "TIMESTAMP",
            "('2020-01-01 00:00:01'),('2020-01-01 00:00:02'),(NULL)",
            "('2020-01-01 00:00:02'),(NULL)",
            vec!["2"],
        ),
    ] {
        let sql = format!(
            "WITH a AS (SELECT CAST(x AS {ty}) AS k FROM (VALUES {left}) t(x)), \
                  b AS (SELECT CAST(x AS {ty}) AS k FROM (VALUES {right}) t(x)) \
             SELECT CAST({value} AS VARCHAR) FROM a JOIN b ON a.k = b.k ORDER BY a.k",
            value = if ty == "TIMESTAMP" {
                "second(a.k)"
            } else {
                "a.k"
            }
        );
        let result = conn.sql(&sql).await.unwrap_or_else(|e| panic!("{ty}: {e}"));
        assert_eq!(first_column(&result), expected, "{ty}");
    }
    let mixed = conn
        .sql(
            "WITH a AS (SELECT CAST(x AS SMALLINT) AS k FROM (VALUES (1),(300)) t(x)), \
                  b AS (SELECT CAST(x AS BIGINT) AS k FROM (VALUES (300),(5)) t(x)) \
             SELECT CAST(b.k AS VARCHAR) FROM a JOIN b ON a.k = b.k",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&mixed), ["300"]);
    let left = conn
        .sql(
            "WITH a AS (SELECT CAST(x AS TINYINT) AS k FROM (VALUES (1),(2)) t(x)), \
                  b AS (SELECT CAST(x AS TINYINT) AS k FROM (VALUES (2)) t(x)) \
             SELECT CAST(b.k AS VARCHAR) FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.k",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&left), ["", "2"]);
}

/// IN, NOT IN, EXISTS and NOT EXISTS on TINYINT, SMALLINT and TIMESTAMP
/// keys (any unit, with or without a time zone) run as semi and anti joins
/// instead of failing with "unsupported semi-join key type", integer keys
/// of different widths match by value, and SQL's NULL rules hold: a NULL
/// key matches nothing, and NOT IN over a subquery holding a NULL returns
/// no rows. BIGINT, which always worked, is the control.
#[tokio::test]
async fn semi_and_anti_joins_on_tinyint_smallint_and_timestamp_keys() {
    use arrow::array::{
        ArrayRef, Int16Array, Int32Array, Int8Array, TimestampMicrosecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };
    // Each key column holds {k1, k2, k3, NULL}: `a` takes rows 0, 1 and 3
    // (k1, k2, NULL), `b` rows 1 and 2 (k2, k3), and `b_null` rows 1, 2
    // and 3. `label` names the row's key and `g` is 1 everywhere.
    fn keys(kind: &str) -> ArrayRef {
        let v = [Some(1), Some(-2), Some(300), None];
        match kind {
            "BIGINT" => Arc::new(Int64Array::from(v.map(|k| k.map(i64::from)).to_vec())),
            "TINYINT" => Arc::new(Int8Array::from(
                v.map(|k| k.map(|k| (k % 100) as i8)).to_vec(),
            )),
            "SMALLINT" => Arc::new(Int16Array::from(v.map(|k| k.map(|k| k as i16)).to_vec())),
            "TIMESTAMP(6)" => Arc::new(TimestampMicrosecondArray::from(
                v.map(|k| k.map(i64::from)).to_vec(),
            )),
            "TIMESTAMP(9)" => Arc::new(TimestampNanosecondArray::from(
                v.map(|k| k.map(i64::from)).to_vec(),
            )),
            "TIMESTAMP(6) WITH TIME ZONE" => Arc::new(
                TimestampMicrosecondArray::from(v.map(|k| k.map(i64::from)).to_vec())
                    .with_timezone("Asia/Taipei"),
            ),
            "TIMESTAMP(0) WITH TIME ZONE" => Arc::new(
                TimestampSecondArray::from(v.map(|k| k.map(i64::from)).to_vec())
                    .with_timezone("+08:00"),
            ),
            other => unreachable!("{other}"),
        }
    }
    let conn = Connection::open_in_memory().unwrap();
    let table = |keys: ArrayRef, rows: &[u32]| {
        let rows = arrow::array::UInt32Array::from(rows.to_vec());
        let k = arrow::compute::take(&keys, &rows, None).unwrap();
        let label: ArrayRef = Arc::new(StringArray::from(
            rows.values()
                .iter()
                .map(|r| ["k1", "k2", "k3", "null"][*r as usize])
                .collect::<Vec<_>>(),
        ));
        let g: ArrayRef = Arc::new(Int64Array::from(vec![1; rows.len()]));
        RecordBatch::try_from_iter([("k", k), ("label", label), ("g", g)]).unwrap()
    };
    let mut failures = Vec::new();
    for (left, right) in [
        ("BIGINT", "BIGINT"),
        ("TINYINT", "TINYINT"),
        ("SMALLINT", "SMALLINT"),
        ("TINYINT", "BIGINT"),
        ("SMALLINT", "INTEGER"),
        ("TIMESTAMP(6)", "TIMESTAMP(6)"),
        ("TIMESTAMP(9)", "TIMESTAMP(9)"),
        ("TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP(6) WITH TIME ZONE"),
        ("TIMESTAMP(0) WITH TIME ZONE", "TIMESTAMP(0) WITH TIME ZONE"),
    ] {
        let right_keys = if right == "INTEGER" {
            Arc::new(Int32Array::from(vec![Some(1), Some(-2), Some(300), None])) as ArrayRef
        } else {
            keys(right)
        };
        for (name, batch) in [
            ("a", table(keys(left), &[0, 1, 3])),
            ("b", table(right_keys.clone(), &[1, 2])),
            ("b_null", table(right_keys, &[1, 2, 3])),
        ] {
            conn.register_batches(name, vec![batch]).await.unwrap();
        }
        for (predicate, expected) in [
            ("k IN (SELECT k FROM b_null)", vec!["k2"]),
            ("k NOT IN (SELECT k FROM b)", vec!["k1"]),
            ("k NOT IN (SELECT k FROM b_null)", vec![]),
            (
                "EXISTS (SELECT 1 FROM b_null WHERE b_null.k = a.k)",
                vec!["k2"],
            ),
            (
                "NOT EXISTS (SELECT 1 FROM b_null WHERE b_null.k = a.k)",
                vec!["k1", "null"],
            ),
            // The key type as a `<>` residual beside an equi-key.
            (
                "EXISTS (SELECT 1 FROM b_null WHERE b_null.g = a.g AND b_null.k <> a.k)",
                vec!["k1", "k2"],
            ),
            (
                "NOT EXISTS (SELECT 1 FROM b_null WHERE b_null.g = a.g AND b_null.k <> a.k)",
                vec!["null"],
            ),
        ] {
            let sql = format!("SELECT label FROM a WHERE {predicate} ORDER BY label");
            let case = format!("{left} vs {right}: {predicate}");
            match conn.sql(&sql).await {
                Ok(result) if first_column(&result) == expected => {}
                Ok(result) => failures.push(format!("{case}: got {:?}", first_column(&result))),
                Err(e) => failures.push(format!("{case}: {e}")),
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// #385: window functions whose output nobody reads are not computed, and a
/// count reads the narrowest column; the results stay the same.
#[tokio::test]
async fn unread_windows_and_narrow_counts_keep_their_results() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql("CREATE TABLE t (s VARCHAR, g INTEGER, v BIGINT)")
        .await
        .unwrap();
    conn.sql("INSERT INTO t VALUES ('a', 1, 10), ('b', 1, 20), ('c', 2, 30), ('d', 2, 5)")
        .await
        .unwrap();
    // The rank is read, the sum is not.
    let read = conn
        .sql(
            "SELECT CAST(r AS VARCHAR) FROM (SELECT s, \
             rank() OVER (PARTITION BY g ORDER BY v) AS r, \
             sum(v) OVER (PARTITION BY s) AS total FROM t) x ORDER BY s",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&read), ["1", "2", "2", "1"]);
    // Neither is read: every row is still there.
    let none = conn
        .sql(
            "SELECT s FROM (SELECT s, rank() OVER (PARTITION BY g ORDER BY v) AS r \
             FROM t) x ORDER BY s",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&none), ["a", "b", "c", "d"]);
    let counted = conn
        .sql(
            "SELECT CAST(count(*) AS VARCHAR) FROM (SELECT s, v FROM t \
             UNION ALL SELECT s, v FROM t WHERE g = 2) x",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&counted), ["6"]);
    let windowed_count = conn
        .sql(
            "SELECT CAST(count(*) AS VARCHAR) FROM (SELECT s, \
             row_number() OVER (ORDER BY v) AS n FROM t) x",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&windowed_count), ["4"]);
}

/// `ABS`, `CEIL` and `FLOOR` of an integer column keep its type when they
/// run, as the planner types them (and as Trino does), so arithmetic,
/// comparisons and ORDER BY over them work; `abs` of the smallest value
/// of each width is an error, not a panic.
#[tokio::test]
async fn abs_ceil_and_floor_of_integers_keep_their_type() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql("CREATE TABLE t (i INTEGER, s SMALLINT, y TINYINT, b BIGINT)")
        .await
        .unwrap();
    conn.sql("INSERT INTO t VALUES (-3, -3, -3, -3), (2, 2, 2, 2), (NULL, NULL, NULL, NULL)")
        .await
        .unwrap();
    for (expr, expected) in [
        ("abs(i) + 1", ["4", "3", ""]),
        ("abs(s) + 1", ["4", "3", ""]),
        ("abs(y) + 1", ["4", "3", ""]),
        ("abs(b) + 1", ["4", "3", ""]),
        ("ceil(i) + 1", ["-2", "3", ""]),
        ("ceiling(s) * 2", ["-6", "4", ""]),
        ("floor(y) - 1", ["-4", "1", ""]),
        ("CAST(abs(i) = 3 AS VARCHAR)", ["true", "false", ""]),
    ] {
        let sql = format!("SELECT CAST({expr} AS VARCHAR) FROM t ORDER BY i ASC NULLS LAST");
        let result = conn
            .sql(&sql)
            .await
            .unwrap_or_else(|e| panic!("{expr}: {e}"));
        assert_eq!(first_column(&result), expected, "{expr}");
    }
    let ordered = conn
        .sql("SELECT CAST(i AS VARCHAR) FROM t WHERE i IS NOT NULL ORDER BY abs(i) + 1")
        .await
        .unwrap();
    assert_eq!(first_column(&ordered), ["2", "-3"]);

    for (sql, ty) in [
        (
            "SELECT abs(CAST(-9223372036854775807 AS BIGINT) - 1)",
            "bigint",
        ),
        ("SELECT abs(CAST(-2147483648 AS INTEGER))", "integer"),
        ("SELECT abs(CAST(-32768 AS SMALLINT))", "smallint"),
        ("SELECT abs(CAST(-128 AS TINYINT))", "tinyint"),
    ] {
        let e = conn.sql(sql).await.unwrap_err().to_string();
        assert!(
            e.contains(&format!("out of range for abs({ty})")),
            "{sql}: {e}"
        );
    }
    let typed = conn
        .sql("SELECT abs(i), abs(s), abs(y), abs(b), ceil(i), floor(s) FROM t LIMIT 1")
        .await
        .unwrap();
    let types: Vec<String> = typed.batches()[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    assert_eq!(types, ["Int32", "Int16", "Int8", "Int64", "Int32", "Int16"]);
}

fn column_types(result: &arneb::QueryResult) -> Vec<String> {
    result.batches()[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect()
}

/// `round` of an integer keeps its type, as in Trino (#495): expressions
/// over it work, `round(x, d)` with `d < 0` rounds half away from zero
/// exactly, and a result outside the type is an error.
#[tokio::test]
async fn round_of_integers_keeps_their_type() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql("CREATE TABLE t (i INTEGER, s SMALLINT, y TINYINT, b BIGINT)")
        .await
        .unwrap();
    conn.sql(
        "INSERT INTO t VALUES (-25, -25, -25, -25), (14, 14, 14, 14), (NULL, NULL, NULL, NULL)",
    )
    .await
    .unwrap();
    for (expr, expected) in [
        ("round(i) + 1", ["-24", "15", ""]),
        ("round(s) * 2", ["-50", "28", ""]),
        ("round(y) - 1", ["-26", "13", ""]),
        ("round(b, -1)", ["-30", "10", ""]),
        ("round(i, -1) + 1", ["-29", "11", ""]),
        ("round(s, -1)", ["-30", "10", ""]),
        ("round(y, -1)", ["-30", "10", ""]),
        ("round(i, 2)", ["-25", "14", ""]),
        ("round(b, CAST(NULL AS INTEGER))", ["", "", ""]),
        ("CAST(round(i, -1) = -30 AS VARCHAR)", ["true", "false", ""]),
    ] {
        let sql = format!("SELECT CAST({expr} AS VARCHAR) FROM t ORDER BY i ASC NULLS LAST");
        let result = conn
            .sql(&sql)
            .await
            .unwrap_or_else(|e| panic!("{expr}: {e}"));
        assert_eq!(first_column(&result), expected, "{expr}");
    }
    let ordered = conn
        .sql("SELECT CAST(i AS VARCHAR) FROM t WHERE i IS NOT NULL ORDER BY round(i, -1) + 1 DESC")
        .await
        .unwrap();
    assert_eq!(first_column(&ordered), ["14", "-25"]);
    let typed = conn
        .sql("SELECT round(i), round(s), round(y), round(b), round(i, -1), round(y, 1) FROM t LIMIT 1")
        .await
        .unwrap();
    assert_eq!(
        column_types(&typed),
        ["Int32", "Int16", "Int8", "Int64", "Int32", "Int8"]
    );

    // Exact past 2^53, where rounding through DOUBLE was not.
    let exact = conn
        .sql("SELECT round(CAST(9007199254740993 AS BIGINT), -1)")
        .await
        .unwrap();
    assert_eq!(first_column(&exact), ["9007199254740990"]);
    for (sql, message) in [
        (
            "SELECT round(CAST(9223372036854775807 AS BIGINT), -1)",
            "out of range for round(bigint, -1)",
        ),
        (
            "SELECT round(5, -19)",
            "out of range for round(bigint, -19)",
        ),
        (
            "SELECT round(CAST(2147483647 AS INTEGER), -1)",
            "out of range for integer",
        ),
        (
            "SELECT round(CAST(32767 AS SMALLINT), -1)",
            "out of range for smallint",
        ),
        (
            "SELECT round(CAST(125 AS TINYINT), -1)",
            "out of range for tinyint",
        ),
    ] {
        let e = conn.sql(sql).await.unwrap_err().to_string();
        assert!(e.contains(message), "{sql}: {e}");
    }
}

/// `abs`, `ceil` and `floor` of a DECIMAL keep a DECIMAL, as in Trino
/// (#495): `abs` keeps `DECIMAL(p, s)`; `ceil`, `floor` and one-argument
/// `round` give `DECIMAL(p - s + min(s, 1), 0)`, which holds every result.
#[tokio::test]
async fn abs_ceil_and_floor_of_decimals_keep_a_decimal() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql("CREATE TABLE t (d DECIMAL(5, 2), w DECIMAL(38, 1))")
        .await
        .unwrap();
    conn.sql(
        "INSERT INTO t VALUES \
         (-1.50, CAST('-9999999999999999999999999999999999999.9' AS DECIMAL(38, 1))), \
         (2.25, CAST('9999999999999999999999999999999999999.9' AS DECIMAL(38, 1))), \
         (NULL, NULL)",
    )
    .await
    .unwrap();
    for (expr, expected) in [
        ("abs(d)", ["1.50", "2.25", ""]),
        ("abs(d) + 1", ["2.50", "3.25", ""]),
        ("ceil(d)", ["-1", "3", ""]),
        ("ceiling(d) * 2", ["-2", "6", ""]),
        ("floor(d)", ["-2", "2", ""]),
        ("round(d)", ["-2", "2", ""]),
        (
            "CAST(abs(d) = DECIMAL '1.50' AS VARCHAR)",
            ["true", "false", ""],
        ),
        (
            "abs(w)",
            [
                "9999999999999999999999999999999999999.9",
                "9999999999999999999999999999999999999.9",
                "",
            ],
        ),
        (
            "ceil(w)",
            [
                "-9999999999999999999999999999999999999",
                "10000000000000000000000000000000000000",
                "",
            ],
        ),
        (
            "floor(w)",
            [
                "-10000000000000000000000000000000000000",
                "9999999999999999999999999999999999999",
                "",
            ],
        ),
    ] {
        let sql = format!("SELECT CAST({expr} AS VARCHAR) FROM t ORDER BY d ASC NULLS LAST");
        let result = conn
            .sql(&sql)
            .await
            .unwrap_or_else(|e| panic!("{expr}: {e}"));
        assert_eq!(first_column(&result), expected, "{expr}");
    }
    let ordered = conn
        .sql("SELECT CAST(d AS VARCHAR) FROM t WHERE d IS NOT NULL ORDER BY abs(d) DESC")
        .await
        .unwrap();
    assert_eq!(first_column(&ordered), ["2.25", "-1.50"]);
    let typed = conn
        .sql("SELECT abs(d), ceil(d), floor(d), round(d), abs(w), ceil(w) FROM t LIMIT 1")
        .await
        .unwrap();
    assert_eq!(
        column_types(&typed),
        [
            "Decimal128(5, 2)",
            "Decimal128(4, 0)",
            "Decimal128(4, 0)",
            "Decimal128(4, 0)",
            "Decimal128(38, 1)",
            "Decimal128(38, 0)"
        ]
    );
}

/// `mod(a, b)` is `a % b`, as in Trino (#591): the exact value, in the type
/// both arguments share. It went through DOUBLE and took its first
/// argument's type, so a large BIGINT lost its low digits and
/// `mod(7, 0.3)` was 0.
#[tokio::test]
async fn mod_has_the_value_and_type_of_the_percent_operator() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql(
        "CREATE TABLE t AS SELECT CAST(-7 AS TINYINT) y, CAST(-7 AS SMALLINT) s, \
         CAST(-7 AS INTEGER) i, CAST(-7 AS BIGINT) b, \
         CAST(9223372036854775807 AS BIGINT) big, \
         CAST(-7.25 AS DECIMAL(7, 2)) d, CAST(3.125 AS DECIMAL(9, 3)) e, \
         CAST('12345678901234567.01' AS DECIMAL(19, 2)) wide, \
         CAST(-7.5 AS REAL) r, CAST(-7.5 AS DOUBLE) f",
    )
    .await
    .unwrap();
    for (a, b, data_type, value) in [
        // A DOUBLE does not hold every integer past 2^53.
        ("big", "10", "Int64", "7"),
        ("9007199254740993", "2", "Int64", "1"),
        ("-9007199254740993", "2", "Int64", "-1"),
        ("7311112223334445557", "16", "Int64", "5"),
        ("wide", "1", "Decimal128(12, 2)", "0.01"),
        // Two types: the result is in the one that holds both.
        ("y", "CAST(4 AS TINYINT)", "Int8", "-3"),
        ("y", "CAST(4 AS SMALLINT)", "Int16", "-3"),
        ("s", "CAST(4 AS INTEGER)", "Int32", "-3"),
        ("i", "CAST(4 AS INTEGER)", "Int32", "-3"),
        ("i", "CAST(4 AS BIGINT)", "Int64", "-3"),
        ("b", "CAST(4 AS INTEGER)", "Int64", "-3"),
        ("i", "3", "Int64", "-1"),
        ("7", "0.3", "Decimal128(1, 1)", "0.1"),
        ("i", "e", "Decimal128(9, 3)", "-0.750"),
        ("b", "e", "Decimal128(9, 3)", "-0.750"),
        ("d", "3", "Decimal128(7, 2)", "-1.25"),
        ("d", "e", "Decimal128(8, 3)", "-1.000"),
        ("i", "CAST(2.5 AS DOUBLE)", "Float64", "-2.0"),
        ("d", "CAST(2.5 AS DOUBLE)", "Float64", "-2.25"),
        ("r", "CAST(2 AS REAL)", "Float32", "-1.5"),
        ("r", "i", "Float32", "-0.5"),
        ("r", "CAST(2 AS DOUBLE)", "Float64", "-1.5"),
        ("f", "2", "Float64", "-1.5"),
    ] {
        let result = conn
            .sql(&format!("SELECT mod({a}, {b}), {a} % {b} FROM t"))
            .await
            .unwrap_or_else(|e| panic!("mod({a}, {b}): {e}"));
        assert_eq!(
            column_types(&result),
            [data_type, data_type],
            "mod({a}, {b})"
        );
        let values: Vec<String> = result.batches()[0]
            .columns()
            .iter()
            .map(|c| arrow::util::display::array_value_to_string(c, 0).unwrap())
            .collect();
        assert_eq!(values, [value, value], "mod({a}, {b})");
    }

    // The column is named after the call, not after the operator.
    let result = conn
        .sql("SELECT mod(i, 3), mod(d, e) FROM t")
        .await
        .unwrap();
    let schema = result.batches()[0].schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["mod(i, 3)", "mod(d, e)"]);
}

/// `mod` works wherever an expression does (#591). Outside a select list it
/// failed on every type but DOUBLE: as a grouping key, in a comparison, and
/// under an aggregate.
#[tokio::test]
async fn mod_works_as_a_key_in_a_filter_and_under_an_aggregate() {
    let conn = Connection::open_in_memory().unwrap();
    conn.sql("CREATE TABLE n AS SELECT * FROM (VALUES (1, 1.50), (2, 4.25), (4, NULL)) v(k, d)")
        .await
        .unwrap();
    for (sql, expected) in [
        (
            "SELECT mod(k, 3) FROM n GROUP BY mod(k, 3) ORDER BY 1",
            vec!["1", "2"],
        ),
        (
            "SELECT count(*), mod(k, 3) FROM n GROUP BY mod(k, 3) ORDER BY mod(k, 3)",
            vec!["2", "1"],
        ),
        ("SELECT CAST(sum(mod(k, 3)) AS VARCHAR) FROM n", vec!["4"]),
        (
            "SELECT CAST(count(DISTINCT mod(k, 3)) AS VARCHAR) FROM n",
            vec!["2"],
        ),
        (
            "SELECT CAST(sum(mod(d, 3)) AS VARCHAR) FROM n",
            vec!["2.75"],
        ),
        (
            "SELECT CAST(avg(mod(d, 3)) AS VARCHAR) FROM n",
            vec!["1.38"],
        ),
        (
            "SELECT CAST(k AS VARCHAR) FROM n WHERE mod(k, 3) = 1 ORDER BY k",
            vec!["1", "4"],
        ),
        (
            "SELECT CAST(k AS VARCHAR) FROM n WHERE mod(d, 3) < 1.5 ORDER BY k",
            vec!["2"],
        ),
        (
            "SELECT CAST(k AS VARCHAR) FROM n ORDER BY mod(k, 3) DESC, k DESC",
            vec!["2", "4", "1"],
        ),
        (
            "SELECT CAST(a.k AS VARCHAR) FROM n a JOIN n b ON mod(a.k, 3) = b.k ORDER BY a.k",
            vec!["1", "2", "4"],
        ),
    ] {
        let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(first_column(&result), expected, "{sql}");
    }
}

/// A zero divisor is an error for integers and DECIMAL and NaN for DOUBLE
/// and REAL, and a NULL on either side gives NULL, as for `%` (#591). `mod`
/// returned NULL for every zero divisor and failed on a bare NULL.
#[tokio::test]
async fn mod_by_zero_and_with_null_is_that_of_the_percent_operator() {
    let conn = Connection::open_in_memory().unwrap();
    for expr in [
        "mod(5, 0)",
        "mod(CAST(5 AS INTEGER), CAST(0 AS SMALLINT))",
        "mod(1.5, 0)",
        "mod(5, 0.0)",
    ] {
        match conn.sql(&format!("SELECT {expr}")).await {
            Err(Error::Query(e)) => assert_eq!(e.sqlstate(), "22012", "{expr}: {e}"),
            Err(e) => panic!("{expr}: {e}"),
            Ok(r) => panic!("{expr} is {:?}", first_column(&r)),
        }
    }
    for (expr, expected) in [
        ("mod(CAST(5 AS DOUBLE), 0)", "NaN"),
        ("mod(5, CAST(0 AS DOUBLE))", "NaN"),
        ("mod(CAST(5 AS REAL), CAST(0 AS REAL))", "NaN"),
        ("mod(NULL, 3)", ""),
        ("mod(5, NULL)", ""),
        ("mod(CAST(NULL AS BIGINT), 0)", ""),
        ("mod(CAST(NULL AS DECIMAL(7, 2)), 3)", ""),
        ("try(mod(5, 0))", ""),
    ] {
        let result = conn
            .sql(&format!("SELECT {expr}"))
            .await
            .unwrap_or_else(|e| panic!("{expr}: {e}"));
        assert_eq!(first_column(&result), [expected], "{expr}");
    }
    // Rows a guard leaves out are not divided.
    for (sql, expected) in [
        (
            "SELECT CAST(CASE WHEN n <> 0 THEN mod(k, n) ELSE -1 END AS VARCHAR) \
             FROM (VALUES (5, 0), (5, 3)) v(k, n) ORDER BY n",
            vec!["-1", "2"],
        ),
        (
            "SELECT CAST(n AS VARCHAR) FROM (VALUES (5, 0), (5, 3)) v(k, n) \
             WHERE n <> 0 AND mod(k, n) = 2",
            vec!["3"],
        ),
    ] {
        let result = conn.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(first_column(&result), expected, "{sql}");
    }
    let e = conn.sql("SELECT mod(5)").await.unwrap_err().to_string();
    assert!(
        e.to_lowercase().contains("mod") && e.contains("2 arguments"),
        "{e}"
    );
}

/// Text for a number or date argument of a function is read as CAST reads
/// it: what is none is an error. It was NULL, so `sqrt(t)` lost a value
/// without a word.
#[tokio::test]
async fn a_function_refuses_text_that_is_no_number_or_date() {
    let conn = Connection::open_in_memory().unwrap();
    let source = "FROM (VALUES ('abc', '2.5', '', '3', '2020-05-06'), \
                  (NULL, NULL, NULL, NULL, NULL)) v(bad, half, empty, three, day)";
    let whole = [
        "substring('abcdef', {})",
        "substring('abcdef', 1, {})",
        "date_add('day', {}, DATE '2020-01-10')",
        "lpad('ab', {}, 'x')",
        "rpad('ab', {}, 'x')",
        "split_part('a,b,c', ',', {})",
        "chr({})",
        "truncate(2.567, {})",
        "regexp_extract('ab12', '([a-z]+)([0-9]+)', {})",
    ];
    let number = [
        "abs({})",
        "sign({})",
        "ceil({})",
        "floor({})",
        "sqrt({})",
        "ln({})",
        "exp({})",
        "power(2, {})",
        "power({}, 2)",
        "log(2, {})",
        "atan2(1, {})",
        "radians({})",
        "is_nan({})",
        "from_unixtime({})",
    ];
    let date = [
        "year({})",
        "day_of_week({})",
        "last_day_of_month({})",
        "date_format({}, '%Y')",
        "date_trunc('month', {})",
        "date_add('day', 1, {})",
        "date_diff('day', DATE '2020-01-01', {})",
        "to_unixtime({})",
    ];
    // (functions, texts that are none of the type, one that is, the code)
    let mut wrong = Vec::new();
    for (functions, bad, good, code) in [
        (
            &whole[..],
            &[("bad", "abc"), ("half", "2.5"), ("empty", "")][..],
            None,
            "22P02",
        ),
        (
            &number[..],
            &[("bad", "abc"), ("empty", "")][..],
            Some(("half", "2.5")),
            "22P02",
        ),
        (
            &date[..],
            &[("bad", "abc"), ("three", "3")][..],
            Some(("day", "2020-05-06")),
            "22007",
        ),
    ] {
        for function in functions {
            for (column, text) in bad {
                for argument in [column.to_string(), format!("'{text}'")] {
                    let expr = function.replace("{}", &argument);
                    match conn.sql(&format!("SELECT {expr} {source}")).await {
                        Err(Error::Query(e)) if e.sqlstate() == code => {}
                        Err(e) => wrong.push(format!("{expr}: {e:?}")),
                        Ok(r) => wrong.push(format!("{expr}: {} rows", r.num_rows())),
                    }
                }
                // NULL is no wrong text, and TRY gives NULL for one.
                let null = function.replace("{}", column);
                let tried = function.replace("{}", &format!("'{text}'"));
                for sql in [
                    format!("SELECT {null} IS NULL {source} WHERE {column} IS NULL"),
                    format!("SELECT try({tried}) IS NULL"),
                ] {
                    match conn.sql(&sql).await {
                        Ok(r) if first_column(&r) == ["true"] => {}
                        other => wrong.push(format!("{sql}: {other:?}")),
                    }
                }
            }
            if let Some((column, text)) = good {
                for argument in [column.to_string(), format!("'{text}'")] {
                    let expr = function.replace("{}", &argument);
                    let sql = format!("SELECT {expr} IS NULL {source} WHERE day IS NOT NULL");
                    match conn.sql(&sql).await {
                        Ok(r) if first_column(&r) == ["false"] => {}
                        other => wrong.push(format!("{sql}: {other:?}")),
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));

    // Rows that a guard leaves out are not read, as with CAST.
    for guarded in [
        "SELECT CASE WHEN t = 'abc' THEN 0 ELSE sqrt(t) END",
        "SELECT sqrt(t)",
    ] {
        let rows = "FROM (VALUES ('4'), ('abc')) v(t)";
        let guard = if guarded.contains("CASE") {
            ""
        } else {
            "WHERE t <> 'abc'"
        };
        let result = conn.sql(&format!("{guarded} {rows} {guard}")).await;
        let result = result.unwrap_or_else(|e| panic!("{guarded}: {e}"));
        assert_eq!(first_column(&result)[0], "2.0", "{guarded}");
    }
}

/// A string next to a number or a boolean that is none has the code of
/// PostgreSQL for it. It had that of a missing table.
#[tokio::test]
async fn a_string_that_is_no_number_has_its_own_code() {
    let conn = Connection::open_in_memory().unwrap();
    let mut wrong = Vec::new();
    for (expr, code) in [
        ("1 = 'abc'", "22P02"),
        ("1 + '1.5'", "22P02"),
        ("1.5 < 'abc'", "22P02"),
        ("true = 'maybe'", "22P02"),
        ("coalesce(1, 'n')", "22P02"),
        ("1 = '99999999999999999999'", "22003"),
        ("CAST('{1' AS INTEGER[])", "22P02"),
    ] {
        match conn.sql(&format!("SELECT {expr}")).await {
            Err(Error::Query(e)) if e.sqlstate() == code => {}
            Err(Error::Query(e)) => wrong.push(format!("{expr}: {} {e}", e.sqlstate())),
            Err(e) => panic!("{expr}: {e}"),
            Ok(r) => wrong.push(format!("{expr} is {:?}", first_column(&r))),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `-9223372036854775808` is i64::MIN as a BIGINT literal, as in Trino,
/// wherever a literal can appear; the unsigned magnitude stays an error.
#[tokio::test]
async fn the_i64_min_literal_is_a_bigint() {
    let conn = Connection::open_in_memory().unwrap();
    let result = conn.sql("SELECT -9223372036854775808").await.unwrap();
    let batch = &result.batches()[0];
    // Integer literals are BIGINT in Arneb; i64::MIN is no exception.
    assert_eq!(batch.column(0).data_type(), &DataType::Int64);
    assert_eq!(
        arrow::util::display::array_value_to_string(batch.column(0), 0).unwrap(),
        "-9223372036854775808"
    );

    let result = conn
        .sql(
            "SELECT x FROM (VALUES (-9223372036854775808), (1)) AS t(x) \
             WHERE x = - 9223372036854775808 AND x IN (-9223372036854775808, 2)",
        )
        .await
        .unwrap();
    assert_eq!(first_column(&result), ["-9223372036854775808"]);

    let by_param = conn.prepare("SELECT $1 = -9223372036854775808");
    let result = by_param.query(params![i64::MIN]).await.unwrap();
    assert_eq!(first_column(&result), ["true"]);

    for sql in [
        "SELECT 9223372036854775808",
        "SELECT -(9223372036854775808)",
        "SELECT -9223372036854775809",
    ] {
        let err = conn.sql(sql).await.unwrap_err().to_string();
        assert!(err.contains("invalid integer literal"), "{sql}: {err}");
    }
}

/// `SELECT <branch 0> <op> SELECT <branch 1> ...`, `n` branches.
fn set_operation_chain(op: &str, n: usize, branch: impl Fn(usize) -> String) -> String {
    (0..n)
        .map(branch)
        .collect::<Vec<_>>()
        .join(&format!(" {op} "))
}

/// A chain of thousands of `UNION ALL` branches plans as one flat union and
/// returns every row (#533: 172 branches overflowed the stack and aborted
/// the process).
#[tokio::test]
async fn thousands_of_union_all_branches_plan_flat_and_return_every_row() {
    let conn = Connection::open_in_memory().unwrap();
    conn.register_batches("t", vec![numbers("x", vec![1, 2, 3])])
        .await
        .unwrap();
    for n in [1000, 3000] {
        let literals = set_operation_chain("UNION ALL", n, |i| format!("SELECT {i} AS x"));
        let result = conn
            .sql(&format!("SELECT count(*), sum(x) FROM ({literals}) u"))
            .await
            .unwrap();
        let batch = &result.batches()[0];
        let cell = |c: usize| arrow::util::display::array_value_to_string(batch.column(c), 0);
        assert_eq!(cell(0).unwrap(), n.to_string(), "{n} branches");
        assert_eq!(
            cell(1).unwrap(),
            (n * (n - 1) / 2).to_string(),
            "{n} branches"
        );

        // Every branch scans the table: n * (1 + 2 + 3).
        let scans = set_operation_chain("UNION ALL", n, |i| format!("SELECT x + {i} AS x FROM t"));
        let result = conn
            .sql(&format!("SELECT count(*), sum(x) FROM ({scans}) u"))
            .await
            .unwrap();
        let batch = &result.batches()[0];
        let cell = |c: usize| arrow::util::display::array_value_to_string(batch.column(c), 0);
        assert_eq!(cell(0).unwrap(), (3 * n).to_string(), "{n} scans");
        assert_eq!(
            cell(1).unwrap(),
            (6 * n + 3 * n * (n - 1) / 2).to_string(),
            "{n} scans"
        );
    }

    let explain = conn
        .sql(&format!(
            "EXPLAIN {}",
            set_operation_chain("UNION ALL", 1000, |i| format!("SELECT {i} AS x"))
        ))
        .await
        .unwrap();
    let plan = first_column(&explain).join("\n");
    assert_eq!(plan.matches("UnionAll").count(), 1, "{plan}");
    assert_eq!(plan.matches("OneRow").count(), 1000, "{plan}");
}

/// A chain of thousands of `AND` or `OR` terms runs. A chain of another
/// operator runs up to a limit, and past it fails with a clean error instead
/// of overflowing the stack, which aborted the process (at about 285).
#[tokio::test]
async fn long_operator_chains_run_or_fail_cleanly() {
    let conn = Connection::open_in_memory().unwrap();
    let chain = |op: &str, terms: usize, term: &dyn Fn(usize) -> String| {
        (0..terms).map(term).collect::<Vec<_>>().join(op)
    };
    let keys = "(VALUES (0), (1), (2), (3), (4)) t(k)";
    let ne = chain(" AND ", 5000, &|i| format!("k <> {}", i + 3));
    let eq = chain(" OR ", 5000, &|i| format!("k = {}", i + 3));
    for (filter, expected) in [(&ne, "3"), (&eq, "2")] {
        let sql = format!("SELECT count(*) FROM {keys} WHERE {filter}");
        let result = conn.sql(&sql).await.unwrap();
        assert_eq!(first_column(&result), [expected]);
        conn.sql(&format!("EXPLAIN {sql}")).await.unwrap();
    }
    let ones = |terms: usize| format!("SELECT {}", chain(" + ", terms, &|_| "1".to_string()));
    let result = conn.sql(&ones(285)).await.unwrap();
    assert_eq!(first_column(&result), ["285"]);
    let err = conn.sql(&ones(100_000)).await.unwrap_err().to_string();
    assert!(err.contains("too deeply nested"), "{err:.200}");
    let result = conn.sql("SELECT 1").await.unwrap();
    assert_eq!(first_column(&result), ["1"]);
}

/// Other set operations still nest one plan level each: a short chain runs,
/// one past the depth limit fails with a clean error instead of overflowing
/// the stack, and the connection keeps working.
#[tokio::test]
async fn deeply_nested_set_operations_fail_cleanly() {
    let conn = Connection::open_in_memory().unwrap();
    let literal = |i: usize| format!("SELECT {i} AS x");
    let result = conn
        .sql(&format!(
            "SELECT count(*) FROM ({}) u",
            set_operation_chain("UNION", 4, literal)
        ))
        .await
        .unwrap();
    assert_eq!(first_column(&result), ["4"]);
    for op in ["UNION", "INTERSECT", "EXCEPT"] {
        let err = conn
            .sql(&format!(
                "SELECT count(*) FROM ({}) u",
                set_operation_chain(op, 3000, literal)
            ))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("too deeply nested"), "{op}: {err}");
    }
    let result = conn.sql("SELECT 1").await.unwrap();
    assert_eq!(first_column(&result), ["1"]);
}

/// `register_csv` reads a column of codes such as `01234` as text, as
/// `read_csv` does.
#[tokio::test]
async fn a_registered_csv_keeps_leading_zeros() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("zips.csv");
    std::fs::write(&path, "zip,n\n94110,1\n01234,2\n").unwrap();
    let conn = Connection::open_in_memory().unwrap();
    conn.register_csv("zips", path.to_str().unwrap())
        .await
        .unwrap();
    let result = conn.sql("SELECT zip FROM zips ORDER BY n").await.unwrap();
    assert_eq!(first_column(&result), ["94110", "01234"]);
}
