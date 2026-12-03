//! `arneb sql` end to end: Parquet and CSV files opened as tables, a join,
//! output written to a file, and exit codes scripts can rely on.

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn arneb_sql(args: &[&str], stdin: Option<&str>) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .arg("sql")
        .args(args)
        .env("HOME", std::env::temp_dir())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start arneb sql");
    {
        use std::io::Write;
        let mut input = child.stdin.take().unwrap();
        input
            .write_all(stdin.unwrap_or_default().as_bytes())
            .unwrap();
    }
    child.wait_with_output().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn path(p: &Path) -> &str {
    p.to_str().unwrap()
}

/// `products.parquet` (written by `arneb sql` itself) and `orders.csv`.
fn data(dir: &Path) {
    let out = arneb_sql(
        &[
            "--format",
            "parquet",
            "-o",
            path(&dir.join("products.parquet")),
            "-c",
            "SELECT * FROM (VALUES (1, 'widget', 9.5), (2, 'gadget', 20.0), \
             (3, 'gizmo', 3.25)) AS t(id, name, price)",
        ],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    std::fs::write(
        dir.join("orders.csv"),
        "order_id,product_id,qty\n100,1,2\n101,2,1\n102,1,5\n103,3,4\n",
    )
    .unwrap();
}

#[test]
fn files_open_as_tables_and_a_join_writes_a_file() {
    let dir = tempfile::tempdir().unwrap();
    data(dir.path());
    let report = dir.path().join("report.csv");
    let out = arneb_sql(
        &[
            path(&dir.path().join("products.parquet")),
            path(&dir.path().join("orders.csv")),
            "--format",
            "csv",
            "-o",
            path(&report),
            "-c",
            "SELECT p.name, sum(o.qty) AS units FROM orders o \
             JOIN products p ON o.product_id = p.id GROUP BY p.name ORDER BY units DESC",
        ],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "");
    assert_eq!(
        std::fs::read_to_string(&report).unwrap(),
        "name,units\nwidget,7\ngizmo,4\ngadget,1\n"
    );
}

#[test]
fn ddl_and_dml_write_in_memory_tables() {
    let out = arneb_sql(
        &["--format", "csv"],
        Some(
            "CREATE TABLE t (id BIGINT NOT NULL, name VARCHAR);\n\
             INSERT INTO t VALUES (1, 'a'), (2, 'b');\n\
             DELETE FROM t WHERE id = 1;\n\
             SELECT * FROM t;\n\
             DROP TABLE t;\n\
             .tables\n",
        ),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    // CREATE and DROP print nothing; INSERT and DELETE print their counts.
    assert_eq!(text(&out.stdout), "rows\n2\nrows\n1\nid,name\n2,b\nname\n");
}

#[test]
fn stdin_runs_statements_and_meta_commands() {
    let dir = tempfile::tempdir().unwrap();
    data(dir.path());
    let script = "\
.tables
\\d orders
.mode json
SELECT count(*) AS n
  FROM orders; -- two statements on a line
SELECT name FROM products WHERE id = 2
";
    let out = arneb_sql(
        &[
            path(&dir.path().join("products.parquet")),
            path(&dir.path().join("orders.csv")),
        ],
        Some(script),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(stdout.contains("| orders   |\n| products |"), "{stdout}");
    assert!(stdout.contains("| product_id | bigint |"), "{stdout}");
    assert!(
        stdout.ends_with("[{\"n\":4}]\n[{\"name\":\"gadget\"}]\n"),
        "{stdout}"
    );
}

#[test]
fn a_failing_statement_stops_with_a_non_zero_exit() {
    let out = arneb_sql(
        &["-c", "SELECT 1 AS a; SELECT * FROM nowhere; SELECT 3 AS c"],
        None,
    );
    assert_eq!(out.status.code(), Some(1));
    let stdout = text(&out.stdout);
    assert!(stdout.contains("| a |"), "{stdout}");
    assert!(
        !stdout.contains("| c |"),
        "the statement after the error ran"
    );
    assert!(text(&out.stderr).contains("nowhere"));

    let unknown = arneb_sql(&[], Some(".nope\n"));
    assert_eq!(unknown.status.code(), Some(1));

    let missing = arneb_sql(&["/no/such/file.parquet", "-c", "SELECT 1"], None);
    assert_eq!(missing.status.code(), Some(1));

    let usage = arneb_sql(&["--format", "parquet", "-c", "SELECT 1"], None);
    assert_eq!(usage.status.code(), Some(2));
}
