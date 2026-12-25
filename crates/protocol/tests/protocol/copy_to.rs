//! `COPY ... TO 'path'` over pgwire: Parquet, CSV and JSON files written
//! and read back, the `[files]` switches, and a failed COPY leaving the
//! destination alone.

use std::path::Path;
use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::files::{FilesConnectorFactory, FilesResolver, FILES_CATALOG};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::{ConnectorRegistry, StorageRegistry};
use arneb_protocol::{ProtocolConfig, ProtocolServer};
use tokio::net::TcpListener;
use tokio_postgres::{NoTls, SimpleQueryMessage};

/// How the server's `[files]` section is set.
#[derive(Clone, Copy)]
enum Files {
    Off,
    ReadOnly,
    Writes,
}

/// A client connected as `ann`; `users` is the `[files] users` list.
async fn client_with(files: Files, users: Option<&[&str]>) -> tokio_postgres::Client {
    let storage = Arc::new(StorageRegistry::new());
    // `s3://mem/...` is an in-memory object store.
    storage.register_store("s3://mem", Arc::new(object_store::memory::InMemory::new()));
    let mut cm = CatalogManager::new("memory", "default");
    if !matches!(files, Files::Off) {
        cm = cm
            .with_file_resolver(
                Arc::new(FilesResolver::new(storage.clone())),
                users.map(|u| u.iter().map(|s| s.to_string()).collect()),
            )
            .with_file_writes(matches!(files, Files::Writes));
    }
    let mem_catalog = Arc::new(MemoryCatalog::new());
    mem_catalog.register_schema("default", Arc::new(MemorySchema::new()));
    cm.register_catalog("memory", mem_catalog.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(mem_catalog, "default")),
    );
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

async fn client() -> tokio_postgres::Client {
    client_with(Files::Writes, None).await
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

/// The row count of the statement's CommandComplete.
fn copied(messages: &[SimpleQueryMessage]) -> u64 {
    messages
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(*n),
            _ => None,
        })
        .expect("a CommandComplete")
}

async fn error(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
    let err = client.simple_query(sql).await.unwrap_err();
    let db = err.as_db_error().unwrap_or_else(|| panic!("{err:?}"));
    (db.code().code().to_string(), db.message().to_string())
}

const SOURCE: &str = "SELECT * FROM (VALUES (1, 'a', 1.5, true), (2, NULL, -2.5, false), \
                      (3, 'c, \"q\"', NULL, NULL)) AS t(id, name, price, flag)";

fn p(path: &Path) -> String {
    path.display().to_string()
}

#[tokio::test]
async fn copy_writes_every_format_and_reads_back_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = client().await;
    let expected = rows(
        &client
            .simple_query(&format!("{SOURCE} ORDER BY id"))
            .await
            .unwrap(),
    );
    for (file, options) in [
        ("out.parquet", ""),
        ("out.csv", ""),
        ("out.ndjson", ""),
        ("out.data", " (FORMAT parquet)"),
        ("semi.txt", " (FORMAT csv, DELIMITER ';')"),
        ("out.tsv", ""),
    ] {
        let path = dir.path().join(file);
        let written = client
            .simple_query(&format!("COPY ({SOURCE}) TO '{}'{options}", p(&path)))
            .await
            .unwrap_or_else(|e| panic!("{file}: {e:?}"));
        assert_eq!(copied(&written), 3, "{file}");
        if file == "out.ndjson" {
            // NULLs are written, so every object has every column.
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                "{\"id\":1,\"name\":\"a\",\"price\":1.5,\"flag\":true}\n\
                 {\"id\":2,\"name\":null,\"price\":-2.5,\"flag\":false}\n\
                 {\"id\":3,\"name\":\"c, \\\"q\\\"\",\"price\":null,\"flag\":null}\n"
            );
            continue;
        }
        let read = match file {
            "out.data" => format!("SELECT * FROM read_parquet('{}') ORDER BY id", p(&path)),
            "semi.txt" => format!(
                "SELECT * FROM read_csv('{}', delim => ';') ORDER BY id",
                p(&path)
            ),
            "out.tsv" => format!(
                "SELECT * FROM read_csv('{}', delim => '\\t') ORDER BY id",
                p(&path)
            ),
            _ => format!("SELECT * FROM '{}' ORDER BY id", p(&path)),
        };
        assert_eq!(
            rows(&client.simple_query(&read).await.unwrap()),
            expected,
            "{file}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(dir.path().join("out.csv")).unwrap(),
        "id,name,price,flag\n1,a,1.5,true\n2,,-2.5,false\n3,\"c, \"\"q\"\"\",,\n"
    );
}

#[tokio::test]
async fn copy_table_writes_its_rows_and_columns() {
    let dir = tempfile::tempdir().unwrap();
    let client = client().await;
    for sql in [
        "CREATE TABLE t (id BIGINT, name VARCHAR)",
        "INSERT INTO t VALUES (2, 'b'), (1, 'a')",
    ] {
        client.simple_query(sql).await.unwrap();
    }
    let all = dir.path().join("all.csv");
    let names = dir.path().join("names.csv");
    let empty = dir.path().join("empty.csv");
    client
        .simple_query(&format!("COPY t TO '{}'", p(&all)))
        .await
        .unwrap();
    client
        .simple_query(&format!("COPY t (name) TO '{}' (HEADER false)", p(&names)))
        .await
        .unwrap();
    let none = client
        .simple_query(&format!(
            "COPY (SELECT id FROM t WHERE id > 5) TO '{}'",
            p(&empty)
        ))
        .await
        .unwrap();
    assert_eq!(copied(&none), 0);
    let mut lines: Vec<_> = std::fs::read_to_string(&all)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    lines[1..].sort();
    assert_eq!(lines, ["id,name", "1,a", "2,b"]);
    let mut names: Vec<_> = std::fs::read_to_string(&names)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    names.sort();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(std::fs::read_to_string(&empty).unwrap(), "id\n");
}

#[tokio::test]
async fn writing_files_needs_writes_turned_on_and_a_listed_user() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("x.csv");
    let sql = format!("COPY (SELECT 1 AS x) TO '{}'", p(&path));

    for files in [Files::Off, Files::ReadOnly] {
        let (_, message) = error(&client_with(files, None).await, &sql).await;
        assert!(message.contains("writes = true"), "{message}");
    }
    let (code, message) = error(&client_with(Files::Writes, Some(&["bob"])).await, &sql).await;
    assert_eq!(code, "42501", "{message}");
    assert!(message.contains("[files] users"), "{message}");
    assert!(!path.exists());

    let listed = client_with(Files::Writes, Some(&["ann"])).await;
    listed.simple_query(&sql).await.unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "x\n1\n");
}

#[tokio::test]
async fn a_failed_copy_leaves_the_destination_alone() {
    let dir = tempfile::tempdir().unwrap();
    let client = client().await;
    let source = dir.path().join("words.csv");
    std::fs::write(&source, "word\n1\n2\nthree\n").unwrap();
    let out = dir.path().join("out.csv");
    std::fs::write(&out, "keep me\n").unwrap();
    let sql = format!(
        "COPY (SELECT CAST(word AS BIGINT) AS n FROM read_csv('{}', \
         sample_size => 1)) TO '{}'",
        p(&source),
        p(&out)
    );
    // The cast fails on the third row, after the file is open and rows
    // have been written.
    let (code, message) = error(&client, &sql).await;
    assert!(message.contains("three"), "{code}: {message}");
    assert_eq!(std::fs::read_to_string(&out).unwrap(), "keep me\n");
    let left: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".arneb-copy-"))
        .collect();
    assert!(left.is_empty(), "temporary files left: {left:?}");
}

/// COPY creates the file, or the object, by the name it was given, `%`
/// included, and it reads back by that name.
#[tokio::test]
async fn a_percent_sign_is_part_of_the_name() {
    let dir = tempfile::tempdir().unwrap();
    let client = client().await;
    std::fs::create_dir(dir.path().join("100%")).unwrap();
    let d = p(dir.path());
    for path in [
        format!("{d}/p%20q.csv"),
        format!("{d}/100%/x.csv"),
        "s3://mem/k=a%2Fb/x.csv".to_string(),
    ] {
        client
            .simple_query(&format!("COPY (SELECT 7 AS x) TO '{path}'"))
            .await
            .unwrap_or_else(|e| panic!("{path}: {e:?}"));
        let read = client
            .simple_query(&format!("SELECT x FROM '{path}'"))
            .await
            .unwrap_or_else(|e| panic!("{path}: {e:?}"));
        assert_eq!(rows(&read), [["7"]], "{path}");
    }
    assert!(dir.path().join("p%20q.csv").exists());
    assert!(dir.path().join("100%/x.csv").exists());
}

#[tokio::test]
async fn copy_reports_what_it_cannot_do() {
    let dir = tempfile::tempdir().unwrap();
    let client = client().await;
    let d = p(dir.path());
    for (sql, expected) in [
        (format!("COPY (SELECT 1) TO '{d}/*.csv'"), "no wildcards"),
        (
            format!("COPY (SELECT ARRAY[1, 2] AS a) TO '{d}/x.csv'"),
            "CSV cannot hold column a",
        ),
        (
            format!("COPY (SELECT 1) TO '{d}/x.unknown'"),
            "cannot tell the format",
        ),
        (
            format!("COPY (SELECT 1) TO '{d}/x.parquet' (HEADER)"),
            "only to FORMAT csv",
        ),
        (
            format!("COPY (SELECT 1) TO '{d}/x' (FORMAT avro)"),
            "unknown format avro",
        ),
        (
            format!("COPY (SELECT 1) TO '{d}/no/such/dir/x.csv'"),
            "directory",
        ),
        ("COPY t FROM '/tmp/x.csv'".to_string(), "INSERT INTO"),
        ("COPY (SELECT 1) TO STDOUT".to_string(), "file path"),
        (
            format!("COPY (SELECT 1) TO '{d}/x.csv' (NULL 'n')"),
            "FORMAT, HEADER and DELIMITER",
        ),
        (
            format!("EXPLAIN COPY (SELECT 1) TO '{d}/x.csv'"),
            "statement of its own",
        ),
    ] {
        let (code, message) = error(&client, &sql).await;
        assert!(message.contains(expected), "{sql}: {message}");
        assert!(!message.contains(".arneb-copy-"), "{sql}: {message}");
        if !sql.contains("FROM")
            && !sql.contains("STDOUT")
            && !sql.contains("NULL")
            && !sql.starts_with("EXPLAIN")
        {
            assert_eq!(code, "22023", "{sql}: {message}");
        }
    }
    // Nothing ran: the CSV check comes before the query.
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn a_new_file_gets_the_usual_mode_and_a_replaced_file_keeps_its_own() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let client = client().await;
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    // A file made the ordinary way shows what this process's umask gives.
    let probe = dir.path().join("probe");
    std::fs::write(&probe, "").unwrap();
    let new = dir.path().join("new.csv");
    client
        .simple_query(&format!("COPY (SELECT 1 AS x) TO '{}'", p(&new)))
        .await
        .unwrap();
    assert_eq!(mode(&new), mode(&probe));

    let old = dir.path().join("old.csv");
    std::fs::write(&old, "old\n").unwrap();
    std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o640)).unwrap();
    client
        .simple_query(&format!("COPY (SELECT 1 AS x) TO '{}'", p(&old)))
        .await
        .unwrap();
    assert_eq!(mode(&old), 0o640);
    assert_eq!(std::fs::read_to_string(&old).unwrap(), "x\n1\n");
}

#[tokio::test]
async fn copy_uploads_to_an_object_store() {
    let client = client().await;
    let written = client
        .simple_query(&format!("COPY ({SOURCE}) TO 's3://mem/out/x.parquet'"))
        .await
        .unwrap();
    assert_eq!(copied(&written), 3);
    assert_eq!(
        rows(
            &client
                .simple_query("SELECT id, name FROM 's3://mem/out/x.parquet' ORDER BY id")
                .await
                .unwrap()
        ),
        [["1", "a"], ["2", "NULL"], ["3", "c, \"q\""]]
    );
}
