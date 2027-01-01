//! Reading files directly: `read_parquet('glob')` and `FROM 'path'`, over
//! pgwire, with the files resolver on and off.

use std::path::Path;
use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::files::{FilesConnectorFactory, FilesResolver, FILES_CATALOG};
use arneb_connectors::{ConnectorRegistry, StorageRegistry};
use arneb_protocol::{ProtocolConfig, ProtocolServer};
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use tokio::net::TcpListener;
use tokio_postgres::{NoTls, SimpleQueryMessage};

/// Writes `ids` (with `name` = `n<id>`) to a Parquet file at `path`.
fn write_parquet(path: &Path, ids: &[i64]) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(
                ids.iter().map(|i| format!("n{i}")).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

async fn client(files: bool) -> tokio_postgres::Client {
    client_with(files, None).await
}

/// A client connected as `ann`; `users` is the `[files] users` list.
async fn client_with(files: bool, users: Option<&[&str]>) -> tokio_postgres::Client {
    let storage = Arc::new(StorageRegistry::new());
    let mut cm = CatalogManager::new("memory", "default");
    if files {
        cm = cm.with_file_resolver(
            Arc::new(FilesResolver::new(storage.clone())),
            users.map(|u| u.iter().map(|s| s.to_string()).collect()),
        );
    }
    let registry = ConnectorRegistry::new();
    registry.register(FILES_CATALOG, Arc::new(FilesConnectorFactory::new(storage)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        Arc::new(cm),
        Arc::new(registry),
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    let (client, conn) =
        tokio_postgres::connect(&format!("host=127.0.0.1 port={port} user=ann"), NoTls)
            .await
            .unwrap();
    tokio::spawn(conn);
    client
}

fn rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<String>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("NULL").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// A directory with `a.parquet` (ids 1-3), `b.parquet` (ids 4-5) and an
/// unrelated `notes.txt`.
fn dataset() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write_parquet(&dir.path().join("a.parquet"), &[1, 2, 3]);
    write_parquet(&dir.path().join("b.parquet"), &[4, 5]);
    std::fs::write(dir.path().join("notes.txt"), "not parquet").unwrap();
    dir
}

/// `[files] users` limits file reads to the users it lists; the pgwire
/// connection's user is the one checked.
#[tokio::test]
async fn only_listed_users_read_files() {
    let dir = dataset();
    let sql = format!(
        "SELECT count(*) FROM read_parquet('{}/*.parquet')",
        dir.path().display()
    );

    let listed = client_with(true, Some(&["ann"])).await;
    assert_eq!(rows(&listed.simple_query(&sql).await.unwrap()), [["5"]]);

    let unlisted = client_with(true, Some(&["bob"])).await;
    let err = unlisted.simple_query(&sql).await.unwrap_err();
    let db = err.as_db_error().expect("a server error");
    assert_eq!(db.code().code(), "42501", "{db:?}");
    assert!(db.message().contains("[files] users"), "{db:?}");
}

#[tokio::test]
async fn read_parquet_reads_every_file_a_glob_matches() {
    let dir = dataset();
    let client = client(true).await;
    let glob = format!("{}/*.parquet", dir.path().display());

    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(id), min(name), max(name) FROM read_parquet('{glob}')"
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["5", "15", "n1", "n5"]]);

    // Filters, an alias and its qualifier work as on any table.
    let got = client
        .simple_query(&format!(
            "SELECT f.name FROM read_parquet('{glob}') AS f WHERE f.id > 3 ORDER BY f.id"
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["n4"], ["n5"]]);
}

#[tokio::test]
async fn a_quoted_path_reads_one_file_by_its_extension() {
    let dir = dataset();
    let client = client(true).await;
    let file = dir.path().join("b.parquet");

    let got = client
        .simple_query(&format!(
            "SELECT b.id FROM '{}' ORDER BY b.id",
            file.display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["4"], ["5"]]);
}

/// Every column of a file, selected in an order that is not the file's or
/// more than once, comes back under its own name.
#[tokio::test]
async fn every_column_comes_back_under_its_own_name() {
    let dir = dataset();
    let client = client(true).await;
    let a = format!("'{}'", dir.path().join("a.parquet").display());
    let glob = format!("read_parquet('{}/*.parquet')", dir.path().display());
    let cases: Vec<(String, Vec<Vec<&str>>)> = vec![
        (
            format!("SELECT name, id FROM {a} ORDER BY id"),
            vec![vec!["n1", "1"], vec!["n2", "2"], vec!["n3", "3"]],
        ),
        (
            format!("SELECT name AS id, id AS name FROM {a} ORDER BY 2 LIMIT 1"),
            vec![vec!["n1", "1"]],
        ),
        (
            format!("SELECT id, name, id FROM {a} ORDER BY 1 LIMIT 1"),
            vec![vec!["1", "n1", "1"]],
        ),
        (
            format!("SELECT name, name, id FROM {a} ORDER BY id LIMIT 1"),
            vec![vec!["n1", "n1", "1"]],
        ),
        (
            format!("SELECT * FROM (SELECT name, id FROM {glob}) AS t ORDER BY id DESC LIMIT 1"),
            vec![vec!["n5", "5"]],
        ),
        (
            format!("SELECT name, id FROM {a} UNION ALL SELECT 'x', 0 ORDER BY 2 LIMIT 2"),
            vec![vec!["x", "0"], vec!["n1", "1"]],
        ),
        (
            format!("SELECT x.name, x.id, y.id FROM {a} AS x JOIN (SELECT name, id FROM {glob}) AS y ON x.id = y.id ORDER BY 2 LIMIT 1"),
            vec![vec!["n1", "1", "1"]],
        ),
        (
            format!("SELECT name, id FROM {a} WHERE id = 2"),
            vec![vec!["n2", "2"]],
        ),
    ];
    let mut wrong = Vec::new();
    for (sql, expected) in &cases {
        match client.simple_query(sql).await {
            Ok(messages) if rows(&messages) == *expected => {}
            Ok(messages) => wrong.push(format!("{sql}\n  got {:?}", rows(&messages))),
            Err(e) => wrong.push(format!("{sql}\n  failed: {e:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn file_reads_join_each_other() {
    let dir = dataset();
    let client = client(true).await;
    let (a, b) = (dir.path().join("a.parquet"), dir.path().join("b.parquet"));

    let got = client
        .simple_query(&format!(
            "SELECT count(*) FROM '{}' x CROSS JOIN '{}' y",
            a.display(),
            b.display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["6"]]);
}

#[tokio::test]
async fn reading_files_fails_clearly() {
    let dir = dataset();
    let on = client(true).await;
    let off = client(false).await;
    let glob = format!("{}/*.parquet", dir.path().display());
    let message = |result: Result<Vec<SimpleQueryMessage>, tokio_postgres::Error>| {
        result
            .unwrap_err()
            .as_db_error()
            .map(|e| e.message().to_string())
            .unwrap_or_default()
    };

    let disabled = message(
        off.simple_query(&format!("SELECT * FROM read_parquet('{glob}')"))
            .await,
    );
    assert!(disabled.contains("turned off"), "{disabled}");

    let none = message(
        on.simple_query(&format!(
            "SELECT * FROM read_parquet('{}/*.nothing')",
            dir.path().display()
        ))
        .await,
    );
    assert!(none.contains("no files match"), "{none}");

    let unknown = message(
        on.simple_query(&format!(
            "SELECT * FROM '{}/notes.txt'",
            dir.path().display()
        ))
        .await,
    );
    assert!(unknown.contains("extension"), "{unknown}");

    // `"$files"` names no catalog: files are reached only through read_* and
    // quoted paths.
    let hidden = message(
        on.simple_query(&format!("SELECT * FROM \"$files\".parquet.\"{glob}\""))
            .await,
    );
    assert!(!hidden.is_empty(), "{hidden}");
}

#[tokio::test]
async fn read_csv_infers_types_and_honors_its_options() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("2025.csv"),
        "id,city,amount,day\n1,Taipei,10.5,2025-01-02\n2,Tainan,,2025-01-03\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("2026.csv"),
        "id,city,amount,day\n3,\"Hsinchu, East\",4.25,2026-02-01\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("pipes.txt"), "7|a\n8|b\n").unwrap();
    let client = client(true).await;

    // Types come from the first file: amount is a DOUBLE, so it sums.
    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(amount), max(day), min(city) \
             FROM read_csv('{}/*.csv')",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["3", "14.75", "2026-02-01", "Hsinchu, East"]]);

    // Integers compare as integers, and an empty field is NULL.
    let got = client
        .simple_query(&format!(
            "SELECT id, amount FROM '{}/2025.csv' WHERE id > 1",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["2", "NULL"]]);

    // No header and another delimiter: the columns are numbered.
    let got = client
        .simple_query(&format!(
            "SELECT column_2 FROM read_csv('{}/pipes.txt', header => false, delim => '|') \
             WHERE column_1 = 8",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["b"]]);
}

/// A column of codes such as `01234` is text, so it keeps its zeros (#707).
#[tokio::test]
async fn read_csv_keeps_leading_zeros() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.csv"), "zip,n\n94110,1\n10001,2\n").unwrap();
    std::fs::write(dir.path().join("b.csv"), "ZIP,n\n01234,0\n1234,4\n").unwrap();
    let client = client(true).await;
    let dir = dir.path().display();

    for (sql, expected) in [
        (
            format!("SELECT zip FROM '{dir}/b.csv' ORDER BY n"),
            vec!["01234", "1234"],
        ),
        (
            format!("SELECT n FROM '{dir}/b.csv' WHERE zip = '01234'"),
            vec!["0"],
        ),
        (
            format!("SELECT sum(zip) FROM '{dir}/a.csv'"),
            vec!["104111"],
        ),
        // One file with a code makes the column text in every file.
        (
            format!("SELECT zip FROM read_csv('{dir}/*.csv', union_by_name => true) ORDER BY zip"),
            vec!["01234", "10001", "1234", "94110"],
        ),
    ] {
        let got = client.simple_query(&sql).await.unwrap();
        let expected: Vec<_> = expected.into_iter().map(|v| vec![v]).collect();
        assert_eq!(rows(&got), expected, "{sql}");
    }
}

/// A code in a later file makes the column text too, with a header or
/// without, among the first ten files; the types stay the first file's.
#[tokio::test]
async fn read_csv_finds_codes_in_later_files() {
    let dir = tempfile::tempdir().unwrap();
    for (sub, header) in [("header", "zip,n\n"), ("none", "")] {
        let sub = dir.path().join(sub);
        std::fs::create_dir(&sub).unwrap();
        for i in 1..=10 {
            let zip = if i == 10 { "01234" } else { "94110" };
            std::fs::write(
                sub.join(format!("{i:02}.csv")),
                format!("{header}{zip},{i}\n"),
            )
            .unwrap();
        }
    }
    let client = client(true).await;
    let dir = dir.path().display();
    for sql in [
        format!("SELECT zip, n + 1 FROM '{dir}/header/*.csv' WHERE zip <> '94110'"),
        format!(
            "SELECT column_1, column_2 + 1 FROM read_csv('{dir}/none/*.csv', header => false) \
             WHERE column_1 <> '94110'"
        ),
    ] {
        let got = client.simple_query(&sql).await.unwrap();
        assert_eq!(rows(&got), [["01234", "11"]], "{sql}");
    }

    // A later file that is no valid CSV fails only a query that reads it.
    std::fs::write(format!("{dir}/none/02.csv"), "1,2\n3\n").unwrap();
    let from = format!("read_csv('{dir}/none/*.csv', header => false)");
    let got = client
        .simple_query(&format!("SELECT column_1 FROM {from} LIMIT 0"))
        .await
        .unwrap();
    assert!(rows(&got).is_empty());
    let sql = format!("SELECT count(column_1) FROM {from}");
    assert!(client.simple_query(&sql).await.is_err());
}

/// `types` gives columns their type instead of the inferred one (#707).
#[tokio::test]
async fn read_csv_takes_column_types() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("a.csv"),
        "zip,Unit Price,n,empty,at\n94110,0.125,1,,2025-01-02 03:04:05\n10001,,2,,\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("b.csv"),
        "zip,Unit Price,n,empty,at\n01234,1e2,3,7,\n",
    )
    .unwrap();
    std::fs::create_dir(dir.path().join("more")).unwrap();
    std::fs::write(dir.path().join("more/a.csv"), "id\n1\n").unwrap();
    std::fs::write(dir.path().join("more/b.csv"), "Code,ID\n5,2\n").unwrap();
    let client = client(true).await;
    let dir = dir.path().display();
    let all = format!("{dir}/*.csv");
    let more = format!("{dir}/more/*.csv");

    for (sql, expected) in [
        // Exact decimals, rounded as CAST does; a column without a value in
        // the first file; and names in any case, quoted if they need it.
        (
            format!(
                "SELECT \"Unit Price\", empty + 1, typeof(n), typeof(at), typeof(zip) \
                 FROM read_csv('{all}', types => '\"unit price\" DECIMAL(10,2), EMPTY bigint, \
                 n SMALLINT, at VARCHAR') ORDER BY n"
            ),
            vec![
                vec!["0.13", "NULL", "smallint", "varchar", "varchar"],
                vec!["NULL", "NULL", "smallint", "varchar", "varchar"],
                vec!["100.00", "8", "smallint", "varchar", "varchar"],
            ],
        ),
        // Only some of the columns are read, and in another order.
        (
            format!(
                "SELECT n, zip FROM read_csv('{dir}/a.csv', types => 'zip VARCHAR, n DOUBLE') \
                 WHERE zip = '94110'"
            ),
            vec![vec!["1", "94110"]],
        ),
        // A number can be asked for where a code makes the column text.
        (
            format!("SELECT sum(zip) FROM read_csv('{all}', types => 'zip INTEGER')"),
            vec![vec!["105345"]],
        ),
        (
            format!(
                "SELECT column_2 FROM read_csv('{dir}/more/b.csv', header => false, \
                 types => 'column_1 VARCHAR, column_2 VARCHAR')"
            ),
            vec![vec!["ID"], vec!["2"]],
        ),
        // A column that only a later file has.
        (
            format!(
                "SELECT id, code FROM read_csv('{more}', union_by_name => true, \
                 types => 'code VARCHAR, id DECIMAL(5,1)') ORDER BY id"
            ),
            vec![vec!["1.0", "NULL"], vec!["2.0", "5"]],
        ),
    ] {
        let got = client.simple_query(&sql).await.expect(&sql);
        assert_eq!(rows(&got), expected, "{sql}");
    }

    for (options, message) in [
        ("types => 'zap VARCHAR'", "names the column zap"),
        (
            "types => 'code VARCHAR', union_by_name => true",
            "names the column code",
        ),
        ("types => 'zip'", "option types must be a list"),
        (
            "types => 'zip VARCHAR NOT NULL'",
            "option types must be a list",
        ),
        ("types => 'zip VARCHAR, ZIP BIGINT'", "given twice"),
        ("types => 'zip VARCHAR(3)'", "use VARCHAR"),
        ("types => 'zip DECIMAL(39,2)'", "precision"),
        ("types => 'zip VARBINARY'", "cannot be read as"),
        // A value that does not fit is an error, never NULL.
        ("types => 'zip SMALLINT'", "94110"),
    ] {
        let sql = format!("SELECT * FROM read_csv('{all}', {options})");
        let err = client.simple_query(&sql).await.expect_err(&sql);
        let err = err.as_db_error().expect("a server error").message();
        assert!(err.contains(message), "{sql}: {err}");
    }
}

/// Files are decoded by position, so CSV files whose headers name the
/// columns in another order are rejected at planning, naming both files.
#[tokio::test]
async fn csv_files_must_share_one_header() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.csv"), "x,y\n1,10\n").unwrap();
    std::fs::write(dir.path().join("b.csv"), "y,x\n20,2\n").unwrap();
    let client = client(true).await;

    let err = client
        .simple_query(&format!(
            "SELECT sum(x), sum(y) FROM read_csv('{}/*.csv')",
            dir.path().display()
        ))
        .await
        .unwrap_err();
    let message = err
        .as_db_error()
        .expect("a server error")
        .message()
        .to_string();
    assert!(message.contains("do not share one header"), "{message}");
    assert!(message.contains("a.csv has (x, y)"), "{message}");
    assert!(message.contains("b.csv has (y, x)"), "{message}");

    // Without headers there are no names to compare: columns are numbered.
    let got = client
        .simple_query(&format!(
            "SELECT count(*) FROM read_csv('{}/*.csv', header => false)",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["4"]]);
}

/// A CSV file is decoded as its bytes stream in, so rows that straddle the
/// store's read chunks still come back whole.
#[tokio::test]
async fn a_csv_file_larger_than_one_read_chunk_reads_every_row() {
    let dir = tempfile::tempdir().unwrap();
    let mut text = String::from("id,label\n");
    for i in 0..60_000 {
        text.push_str(&format!("{i},\"row {i}, quoted\"\n"));
    }
    std::fs::write(dir.path().join("big.csv"), &text).unwrap();
    let client = client(true).await;

    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(id), count(DISTINCT label) FROM '{}/big.csv'",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["60000", "1799970000", "60000"]]);
}

/// Newline-delimited JSON: types come from the first file's objects, every
/// file is read by key (another key order or a missing key is fine), and a
/// large file streams across read chunks.
#[tokio::test]
async fn read_json_reads_objects_by_key() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("a.ndjson"),
        "{\"id\": 1, \"city\": \"Taipei\", \"amount\": 10.5, \"vip\": true, \"note\": null}\n\
         {\"id\": 2, \"city\": \"Tainan\", \"amount\": 4, \"vip\": false}\n",
    )
    .unwrap();
    // Another key order, a missing key, and an extra key the first file's
    // sample lacks (not read).
    std::fs::write(
        dir.path().join("b.ndjson"),
        "{\"amount\": 1.25, \"id\": 3, \"city\": \"Hsinchu\", \"extra\": 9}\n",
    )
    .unwrap();
    let client = client(true).await;

    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(id), sum(amount), count(vip), min(city), max(note) \
             FROM read_json('{}/*.ndjson')",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["3", "6", "15.75", "2", "Hsinchu", "NULL"]]);

    // A quoted path with a JSON extension, a filter and a projection.
    let got = client
        .simple_query(&format!(
            "SELECT city FROM '{}/a.ndjson' WHERE vip ORDER BY id",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["Taipei"]]);

    let mut big = String::new();
    for i in 0..50_000 {
        big.push_str(&format!(
            "{{\"k\": {i}, \"s\": \"row {i}, with \\\"quotes\\\"\"}}\n"
        ));
    }
    std::fs::write(dir.path().join("big.json"), big).unwrap();
    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(k), count(DISTINCT s) FROM '{}/big.json'",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["50000", "1249975000", "50000"]]);

    // A line that is not an object fails the query, naming the file.
    std::fs::write(dir.path().join("bad.ndjson"), "{\"id\": 1}\nnot json\n").unwrap();
    let err = client
        .simple_query(&format!(
            "SELECT count(*) FROM '{}/bad.ndjson'",
            dir.path().display()
        ))
        .await
        .unwrap_err();
    let message = err
        .as_db_error()
        .expect("a server error")
        .message()
        .to_string();
    assert!(message.contains("bad.ndjson"), "{message}");
}

/// A column of a JSON file that a query names more than once has its values
/// each time.
#[tokio::test]
async fn read_json_returns_a_column_as_often_as_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("a.ndjson"),
        "{\"a\": 1, \"b\": \"x\"}\n{\"b\": \"y\", \"a\": 2}\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("b.ndjson"), "{\"b\": null, \"a\": 3}\n").unwrap();
    let client = client(true).await;
    let glob = format!("'{}/*.ndjson'", dir.path().display());
    let mut wrong = Vec::new();
    for source in [
        format!("read_json({glob})"),
        format!("read_json({glob}, union_by_name => true)"),
    ] {
        // Each list has every column of the file, so the scan returns it.
        for (columns, expected) in [
            ("a, b", ["1|x", "2|y", "3|NULL"]),
            ("b, a", ["NULL|3", "x|1", "y|2"]),
            ("a, a, b", ["1|1|x", "2|2|y", "3|3|NULL"]),
            ("b, a, b, a", ["NULL|3|NULL|3", "x|1|x|1", "y|2|y|2"]),
            ("a AS b, a, b AS a", ["1|1|x", "2|2|y", "3|3|NULL"]),
        ] {
            let sql = format!("SELECT {columns} FROM {source}");
            let messages = client.simple_query(&sql).await.unwrap();
            let mut got: Vec<String> = rows(&messages).iter().map(|r| r.join("|")).collect();
            got.sort();
            if got != expected {
                wrong.push(format!("{sql}\n  want {expected:?}\n  got  {got:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Writes one batch of `columns` to a Parquet file.
fn write_columns(path: &Path, columns: Vec<(&str, arrow::array::ArrayRef)>) {
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// `union_by_name => true` reads files whose columns differ: by name, with
/// a column a file lacks as NULL and integer types widened.
#[tokio::test]
async fn union_by_name_reads_files_with_different_columns() {
    let dir = tempfile::tempdir().unwrap();
    write_columns(
        &dir.path().join("a.parquet"),
        vec![
            (
                "id",
                Arc::new(arrow::array::Int32Array::from(vec![1, 2])) as _,
            ),
            ("name", Arc::new(StringArray::from(vec!["a", "b"])) as _),
        ],
    );
    write_columns(
        &dir.path().join("b.parquet"),
        vec![
            (
                "score",
                Arc::new(arrow::array::Float64Array::from(vec![0.5])) as _,
            ),
            ("id", Arc::new(Int64Array::from(vec![3_000_000_000])) as _),
        ],
    );
    std::fs::write(dir.path().join("a.csv"), "x,y\n1,10\n").unwrap();
    std::fs::write(dir.path().join("b.csv"), "y,z,x\n20,zz,2\n").unwrap();
    let client = client(true).await;
    let parquet = format!("{}/*.parquet", dir.path().display());
    let csv = format!("{}/*.csv", dir.path().display());

    // Without the option, different columns are an error that names it.
    let err = client
        .simple_query(&format!("SELECT count(*) FROM read_parquet('{parquet}')"))
        .await
        .unwrap_err();
    let message = err
        .as_db_error()
        .expect("a server error")
        .message()
        .to_string();
    assert!(message.contains("union_by_name"), "{message}");

    let got = client
        .simple_query(&format!(
            "SELECT id, name, score FROM read_parquet('{parquet}', union_by_name => true) \
             ORDER BY id"
        ))
        .await
        .unwrap();
    assert_eq!(
        rows(&got),
        [
            ["1", "a", "NULL"],
            ["2", "b", "NULL"],
            ["3000000000", "NULL", "0.5"]
        ]
    );
    // A filter and count(*) (no columns read) over the union.
    let got = client
        .simple_query(&format!(
            "SELECT count(*), count(name) FROM read_parquet('{parquet}', union_by_name => true) \
             WHERE id > 1"
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["2", "1"]]);

    let got = client
        .simple_query(&format!(
            "SELECT x, y, z FROM read_csv('{csv}', union_by_name => true) ORDER BY x"
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["1", "10", "NULL"], ["2", "20", "zz"]]);
    let got = client
        .simple_query(&format!(
            "SELECT count(*) FROM read_csv('{csv}', union_by_name => true)"
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["2"]]);

    let err = client
        .simple_query(&format!(
            "SELECT * FROM read_csv('{csv}', header => false, union_by_name => true)"
        ))
        .await
        .unwrap_err();
    let message = err
        .as_db_error()
        .expect("a server error")
        .message()
        .to_string();
    assert!(message.contains("needs header => true"), "{message}");
}

/// A key whose values mix numbers and strings is text, and every value
/// reads as text; a value that can't be read is a data error (22P02), not
/// an internal one.
#[tokio::test]
async fn read_json_reads_mixed_values_as_text_and_reports_bad_data() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("mixed.ndjson"),
        "{\"a\": 1}\n{\"a\": \"x\"}\n{\"a\": true}\n",
    )
    .unwrap();
    let client = client(true).await;
    let got = client
        .simple_query(&format!(
            "SELECT a FROM read_json('{}/mixed.ndjson')",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["1"], ["x"], ["true"]]);

    // The sample says `n` is a number; a later object holds an object.
    let mut lines: String = (0..10).map(|i| format!("{{\"n\": {i}}}\n")).collect();
    lines.push_str("{\"n\": {\"nested\": 1}}\n");
    std::fs::write(dir.path().join("bad.ndjson"), lines).unwrap();
    let err = client
        .simple_query(&format!(
            "SELECT sum(n) FROM read_json('{}/bad.ndjson', sample_size => 5)",
            dir.path().display()
        ))
        .await
        .unwrap_err();
    let db = err.as_db_error().expect("a server error");
    assert_eq!(db.code().code(), "22P02", "{}", db.message());
    assert!(db.message().contains("bad.ndjson"), "{}", db.message());
}

/// An error names the path as the statement wrote it, whether the file is
/// missing, has another schema or holds a value that cannot be read, and
/// however the path leads there. `..` after a wildcard, and a file's path
/// with a `/` after it, lead nowhere.
#[tokio::test]
async fn errors_name_the_path_as_it_was_written() {
    let dir = dataset();
    let d = format!("{}/sub/..", dir.path().display());
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("a.csv"), "x\n1\n").unwrap();
    std::fs::write(dir.path().join("b.csv"), "y\n1\n").unwrap();
    let mut lines: String = (0..10).map(|i| format!("{{\"n\": {i}}}\n")).collect();
    lines.push_str("{\"n\": {\"nested\": 1}}\n");
    std::fs::write(dir.path().join("bad.ndjson"), lines).unwrap();
    let client = client(true).await;
    for (scan, named, reason) in [
        ("read_csv('{d}/no.csv')", "{d}/no.csv", "No such file"),
        ("read_csv('{d}/n*.csv')", "{d}/n*.csv", "no files match"),
        ("read_csv('{d}/*.csv')", "{d}/b.csv", "share one header"),
        (
            "read_json('{d}/bad.ndjson', sample_size => 5)",
            "{d}/bad.ndjson",
            "",
        ),
        (
            "read_json('{d}/*.ndjson', sample_size => 5)",
            "{d}/bad.ndjson",
            "",
        ),
        (
            "read_parquet('{d}/*/../a.parquet')",
            "{d}/*/../a.parquet",
            "'..' cannot follow a wildcard",
        ),
        (
            "read_parquet('{d}/a.parquet/')",
            "{d}/a.parquet/",
            "Not a directory",
        ),
    ] {
        let sql = format!("SELECT * FROM {scan}").replace("{d}", &d);
        let err = client.simple_query(&sql).await.unwrap_err();
        let message = err.as_db_error().expect("a server error").message();
        let named = named.replace("{d}", &d);
        assert!(message.contains(&named), "{sql}: {message}");
        assert!(message.contains(reason), "{sql}: {message}");
    }
}

/// Files with no objects (empty, or blank lines only) are skipped when
/// the keys are inferred; only a glob where no file has any fails.
#[tokio::test]
async fn read_json_infers_keys_from_the_first_file_that_has_objects() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.ndjson"), "").unwrap();
    std::fs::write(dir.path().join("b.ndjson"), "\n\n").unwrap();
    std::fs::write(dir.path().join("c.ndjson"), "{\"x\": 1}\n{\"x\": 2}\n").unwrap();
    let client = client(true).await;
    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(x) FROM read_json('{}/*.ndjson')",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["2", "3"]]);

    let err = client
        .simple_query(&format!(
            "SELECT count(*) FROM read_json('{}/[ab].ndjson')",
            dir.path().display()
        ))
        .await
        .unwrap_err();
    let message = err
        .as_db_error()
        .expect("a server error")
        .message()
        .to_string();
    assert!(
        message.contains("none of the 2 files has keys"),
        "{message}"
    );
}

/// `union_by_name` on JSON merges every file's keys (not only the first
/// file's); a key with different types in two files reads as text.
#[tokio::test]
async fn union_by_name_merges_the_keys_of_every_json_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.ndjson"), "{\"x\": 1, \"k\": 5}\n").unwrap();
    std::fs::write(dir.path().join("b.ndjson"), "").unwrap();
    std::fs::write(
        dir.path().join("c.ndjson"),
        "{\"x\": 2, \"y\": 3, \"k\": \"five\"}\n",
    )
    .unwrap();
    let client = client(true).await;
    let glob = format!("{}/*.ndjson", dir.path().display());

    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(x), sum(y), min(k), max(k) \
             FROM read_json('{glob}', union_by_name => true)"
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["2", "3", "3", "5", "five"]]);

    // Without the option, `y` (only in c.ndjson) is not a column.
    let err = client
        .simple_query(&format!("SELECT sum(y) FROM read_json('{glob}')"))
        .await
        .unwrap_err();
    let message = err
        .as_db_error()
        .expect("a server error")
        .message()
        .to_string();
    assert!(message.contains("y"), "{message}");
}

/// A CSV column with no values in one file takes the other files' type,
/// and names match ignoring case, as the planner resolves them.
#[tokio::test]
async fn union_by_name_lets_empty_columns_and_case_differences_merge() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.csv"), "id,v\n1,x\n").unwrap();
    std::fs::write(dir.path().join("b.csv"), "id,v\n,y\n").unwrap();
    std::fs::write(dir.path().join("c.csv"), "ID,w\n7,z\n").unwrap();
    write_columns(
        &dir.path().join("a.parquet"),
        vec![("ID", Arc::new(Int64Array::from(vec![1, 2])) as _)],
    );
    write_columns(
        &dir.path().join("b.parquet"),
        vec![("id", Arc::new(Int64Array::from(vec![40])) as _)],
    );
    let client = client(true).await;

    let got = client
        .simple_query(&format!(
            "SELECT count(*), count(id), sum(id), max(v), max(w) \
             FROM read_csv('{}/*.csv', union_by_name => true)",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["3", "2", "8", "y", "z"]]);

    let got = client
        .simple_query(&format!(
            "SELECT count(*), sum(id) FROM read_parquet('{}/*.parquet', union_by_name => true)",
            dir.path().display()
        ))
        .await
        .unwrap();
    assert_eq!(rows(&got), [["3", "43"]]);

    // One file naming two columns that differ only in case is ambiguous.
    std::fs::write(dir.path().join("d.csv"), "id,ID\n1,2\n").unwrap();
    let err = client
        .simple_query(&format!(
            "SELECT count(*) FROM read_csv('{}/*.csv', union_by_name => true)",
            dir.path().display()
        ))
        .await
        .unwrap_err();
    let message = err
        .as_db_error()
        .expect("a server error")
        .message()
        .to_string();
    assert!(message.contains("has both id and ID"), "{message}");
}

/// Writes one `k` per row; `nullable` is what the file declares.
fn write_keys(path: &Path, rows: &[(i64, Option<i64>)], nullable: bool) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, nullable),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.1))),
        ],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// Writers declare a column NOT NULL when the rows at hand have no NULL, so
/// files of one table differ in it. The files are read in name order.
#[tokio::test]
async fn parquet_files_may_differ_in_which_columns_allow_null() {
    let strict: &[(i64, Option<i64>)] = &[(1, Some(50)), (2, Some(10))];
    let with_null: &[(i64, Option<i64>)] = &[(3, None), (4, Some(30))];
    let client = client(true).await;
    let mut wrong = Vec::new();
    for (case, files) in [
        ("NOT NULL first", vec![(strict, false), (with_null, true)]),
        ("NOT NULL last", vec![(with_null, true), (strict, false)]),
        (
            "NOT NULL twice, then a file without NULL that allows it",
            vec![(strict, false), (&[(5, Some(7))], false), (with_null, true)],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        for (i, (rows, nullable)) in files.iter().enumerate() {
            write_keys(&dir.path().join(format!("{i}.parquet")), rows, *nullable);
        }
        let extra = usize::from(files.len() == 3);
        let all = 4 + extra;
        for by_name in ["", ", union_by_name => true"] {
            let table = format!(
                "read_parquet('{}/*.parquet'{by_name})",
                dir.path().display()
            );
            for (sql, expected) in [
                (
                    "SELECT count(*), count(k) FROM t",
                    vec![vec![all.to_string(), (all - 1).to_string()]],
                ),
                (
                    "SELECT id FROM t WHERE k IS NULL",
                    vec![vec!["3".to_string()]],
                ),
                (
                    "SELECT id, k FROM t WHERE id IN (2, 3) ORDER BY id",
                    vec![
                        vec!["2".into(), "10".into()],
                        vec!["3".into(), "NULL".into()],
                    ],
                ),
                (
                    "SELECT id FROM t ORDER BY k DESC NULLS FIRST LIMIT 1",
                    vec![vec!["3".to_string()]],
                ),
                (
                    "SELECT count(*) FROM t WHERE id NOT IN (SELECT k FROM t)",
                    vec![vec!["0".to_string()]],
                ),
                (
                    "SELECT count(*) FROM t a JOIN t b ON a.id = b.id WHERE coalesce(b.k, -1) = -1",
                    vec![vec!["1".to_string()]],
                ),
            ] {
                let sql = sql
                    .replace("FROM t", &format!("FROM {table}"))
                    .replace("JOIN t ", &format!("JOIN {table} "));
                match client.simple_query(&sql).await {
                    Ok(messages) if rows(&messages) == expected => {}
                    Ok(messages) => wrong.push(format!(
                        "{case}{by_name}: {sql}\n  {:?}, expected {expected:?}",
                        rows(&messages)
                    )),
                    Err(e) => wrong.push(format!(
                        "{case}{by_name}: {sql}\n  {}",
                        e.as_db_error()
                            .map_or(e.to_string(), |d| d.message().to_string())
                    )),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
