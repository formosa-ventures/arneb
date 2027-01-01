//! `arneb sql` end to end: Parquet and CSV files opened as tables, a join,
//! output written to a file, and exit codes scripts can rely on.

use std::path::Path;
use std::process::{Command, Output, Stdio};

mod support;

use support::strip_ansi;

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

/// Relative paths start in the directory the command runs in, with `.` and
/// `..`, in SQL as in the arguments.
#[test]
fn relative_paths_start_in_the_working_directory() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    for (sub, x) in [("", 1), ("work", 2), ("data~1", 3)] {
        let sub = dir.path().join(sub);
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("p.csv"), format!("x\n{x}\n")).unwrap();
    }
    let run = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_arneb"))
            .args(["sql", "--format", "csv"])
            .args(args)
            .current_dir(&work)
            .env("HOME", dir.path())
            .stdin(Stdio::null())
            .output()
            .unwrap();
        match out.status.success() {
            true => Ok(text(&out.stdout)),
            false => Err(text(&out.stderr)),
        }
    };
    let mut wrong = Vec::new();
    for (path, x) in [
        ("p.csv", 2),
        ("./p.csv", 2),
        ("*.csv", 2),
        ("./*.csv", 2),
        ("../p.csv", 1),
        ("../*.csv", 1),
        ("../data~1/p.csv", 3),
        ("../data~1/*.csv", 3),
        (".././work/../data~1/p.csv", 3),
    ] {
        let expected = Ok(format!("x\n{x}\n"));
        for args in [
            vec!["-c".to_string(), format!("SELECT x FROM '{path}'")],
            vec![
                "-c".to_string(),
                format!("SELECT x FROM read_csv('{path}')"),
            ],
        ] {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            let got = run(&args);
            if got != expected {
                wrong.push(format!("{args:?}: {got:?}"));
            }
        }
        if !path.contains('*') {
            assert_eq!(run(&[path, "-c", "SELECT x FROM p"]), expected, "{path}");
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    let copy = "COPY (SELECT 7 AS x) TO '../data~1/out.csv'; SELECT x FROM '../data~1/out.csv'";
    let out = run(&["-c", copy]).unwrap();
    assert!(out.ends_with("x\n7\n"), "{out}");
}

#[test]
fn logs_the_sort_mode_without_running_a_query() {
    let output = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["sql", "--format", "csv"])
        .env("ARNEB_SORT_MODE", "merge")
        .env("RUST_LOG", "arneb::config=info")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(output.stdout.is_empty());
    let log = strip_ansi(&text(&output.stderr));
    assert!(
        log.lines().any(|line| {
            line.contains("arneb::config")
                && line.contains("ARNEB_SORT_MODE effective value")
                && line.contains("sort_mode=\"merge\"")
        }),
        "{log}"
    );
}

#[test]
fn full_order_by_uses_the_selected_sort_mode() {
    let dir = tempfile::tempdir().unwrap();
    for (name, rows) in [("part1", "(3), (1), (NULL)"), ("part2", "(2), (3), (0)")] {
        let file = dir.path().join(format!("{name}.parquet"));
        let sql = format!("SELECT * FROM (VALUES {rows}) AS t(id)");
        let output = arneb_sql(
            &["--format", "parquet", "-o", path(&file), "-c", &sql],
            None,
        );
        assert!(output.status.success(), "{}", text(&output.stderr));
    }
    let sql = format!(
        "SELECT id FROM read_parquet('{}/*.parquet') ORDER BY id DESC NULLS FIRST",
        dir.path().display()
    );
    for (mode, effective, operator) in [
        (None, "sort", "SortExec"),
        (Some("sort"), "sort", "SortExec"),
        (Some("merge"), "merge", "MergeExec"),
        (Some("invalid"), "sort", "SortExec"),
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_arneb"));
        command
            .args(["sql", "--format", "csv", "-c", &sql, "-c", &sql])
            .env_remove("ARNEB_SORT_MODE")
            .env("RUST_LOG", "warn,arneb::config=info,arneb::profile=info");
        if let Some(mode) = mode {
            command.env("ARNEB_SORT_MODE", mode);
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{}", text(&output.stderr));
        assert_eq!(text(&output.stdout), "id\n\"\"\n3\n3\n2\n1\n0\n".repeat(2));
        let log = strip_ansi(&text(&output.stderr));
        assert_eq!(
            log.lines()
                .filter(|line| line.contains("statement output complete")
                    && line.contains("engine_pool_peak_bytes="))
                .count(),
            2,
            "{log}"
        );
        let effective_setting = format!("sort_mode=\"{effective}\"");
        let setting_log = "ARNEB_SORT_MODE effective value";
        assert_eq!(log.matches(setting_log).count(), 1, "{log}");
        assert!(
            log.lines().any(|line| {
                line.contains("arneb::config")
                    && line.contains(setting_log)
                    && line.contains(&effective_setting)
            }),
            "{log}"
        );
        assert!(log.find(setting_log).unwrap() < log.find("global sort strategy").unwrap());
        assert_eq!(
            log.matches("Invalid ARNEB_SORT_MODE").count(),
            usize::from(mode == Some("invalid")),
            "{log}"
        );
        let expected_operator = format!("op=\"{operator}\"");
        assert_eq!(
            log.lines()
                .filter(|line| {
                    line.contains("global sort strategy")
                        && line
                            .split_whitespace()
                            .any(|field| field == expected_operator)
                })
                .count(),
            2,
            "expected {expected_operator} for sort mode {mode:?}:\n{log}"
        );
    }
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

/// Files and wildcards on the command line, as PowerShell and cmd.exe pass
/// them: with `\`, and not expanded.
#[cfg(windows)]
#[test]
fn windows_paths_open_as_tables() {
    let dir = tempfile::tempdir().unwrap();
    data(dir.path());
    let count = |file: &str| {
        let out = arneb_sql(
            &[
                "--format",
                "csv",
                "-c",
                &format!("SELECT count(*) AS n FROM '{file}'"),
            ],
            None,
        );
        assert!(out.status.success(), "{file}: {}", text(&out.stderr));
        text(&out.stdout)
    };
    assert_eq!(
        count(&format!(r"{}\orders.csv", dir.path().display())),
        "n\n4\n"
    );
    assert_eq!(
        count(&format!(r"{}\*.parquet", dir.path().display())),
        "n\n3\n"
    );
}

/// The home directory on Windows is `%USERPROFILE%`; `HOME` is not set there.
#[cfg(windows)]
#[test]
fn a_profile_is_found_in_the_windows_home_directory() {
    let home = tempfile::tempdir().unwrap();
    let config = home.path().join(".config").join("arneb");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join("config.toml"),
        "[profiles.work]\nserver = \"http://127.0.0.1:1\"\nuser = \"alice\"\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["sql", "--profile", "work", "-c", "SELECT 1"])
        .env_remove("HOME")
        .env_remove("XDG_CONFIG_HOME")
        .env("USERPROFILE", home.path())
        // Without it the password is asked for on the console, which a
        // Windows runner has.
        .env("ARNEB_PASSWORD", "x")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    // Nothing listens there, but the profile was read.
    let error = text(&out.stderr);
    assert!(!out.status.success());
    assert!(error.contains("127.0.0.1:1"), "{error}");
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
fn db_keeps_tables_across_runs() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("analytics.arneb");
    let out = arneb_sql(
        &["--db", path(&db), "--format", "csv"],
        Some(
            "CREATE TABLE t (id BIGINT, name VARCHAR);\n\
             INSERT INTO t VALUES (1, 'a'), (2, 'b');\n\
             CREATE TABLE s AS SELECT id * 10 AS v FROM t;\n",
        ),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let out = arneb_sql(
        &["--db", path(&db), "--format", "csv"],
        Some(".tables\nSELECT name FROM t ORDER BY id;\nSELECT sum(v) AS total FROM s;\n"),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "name\ns\nt\nname\na\nb\ntotal\n30\n");
}

/// A file named on the command line is a table of the database afterwards,
/// whatever directory the next run starts in.
#[test]
fn db_keeps_files_registered() {
    let dir = tempfile::tempdir().unwrap();
    data(dir.path());
    let db = dir.path().join("analytics.arneb");
    let orders = dir.path().join("orders.csv");
    let run = |args: &[&str], sql: &str| {
        let mut all = vec!["--db", path(&db), "--format", "csv"];
        all.extend(args);
        let out = arneb_sql(&all, Some(sql));
        assert!(out.status.success(), "{}", text(&out.stderr));
        text(&out.stdout).to_string()
    };
    let count = "SELECT count(*) AS n FROM orders;";
    let named = run(&[path(&orders)], count);
    assert_eq!(run(&[], count), named);
    assert_eq!(run(&[], "DROP TABLE orders;\n.tables\n"), "name\n");
    assert!(orders.exists());
}

/// Another file whose name gives the same table is refused: it would take
/// the kept one's place, and views over it would change their rows.
#[test]
fn db_refuses_another_file_for_a_kept_name() {
    let dir = tempfile::tempdir().unwrap();
    for (sub, row) in [("a", "1"), ("b", "5")] {
        std::fs::create_dir(dir.path().join(sub)).unwrap();
        std::fs::write(dir.path().join(sub).join("data.csv"), format!("x\n{row}\n")).unwrap();
    }
    let a = dir.path().join("a").join("data.csv");
    let b = dir.path().join("b").join("data.csv");
    let json = dir.path().join("b").join("data.json");
    std::fs::write(&json, "{\"x\": 9}\n").unwrap();
    let db = dir.path().join("db");
    let run = |file: Option<&Path>, sql: &str| {
        let mut args = vec!["--db", path(&db), "--format", "csv"];
        args.extend(file.map(path));
        arneb_sql(&args, Some(sql))
    };
    let view = "CREATE VIEW v AS SELECT sum(x) AS s FROM data;";
    let out = run(Some(&a), view);
    assert!(out.status.success(), "{}", text(&out.stderr));
    for other in [&b, &json] {
        let out = run(Some(other), "SELECT 1;");
        assert!(!out.status.success());
        let stderr = text(&out.stderr);
        assert!(stderr.contains("DROP TABLE data"), "{stderr}");
    }
    // The same file, written another way, is no other file.
    let same = dir.path().join("b").join("..").join("a").join("data.csv");
    let out = run(Some(&same), "SELECT s FROM v;");
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "s\n1\n");
    // Once dropped, the name is free for the other one.
    assert!(run(None, "DROP TABLE data;").status.success());
    let out = run(Some(&b), "SELECT s FROM v;");
    assert_eq!(text(&out.stdout), "s\n5\n", "{}", text(&out.stderr));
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

#[test]
fn two_files_with_one_table_name_is_a_usage_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("a")).unwrap();
    std::fs::create_dir(dir.path().join("b")).unwrap();
    std::fs::write(dir.path().join("a/sales.csv"), "x\n1\n").unwrap();
    std::fs::write(dir.path().join("b/sales.csv"), "x\n2\n").unwrap();
    let out = arneb_sql(
        &[
            path(&dir.path().join("a/sales.csv")),
            path(&dir.path().join("b/sales.csv")),
            "-c",
            "SELECT 1",
        ],
        None,
    );
    assert_eq!(out.status.code(), Some(2));
    assert!(
        text(&out.stderr).contains("would be table sales"),
        "{}",
        text(&out.stderr)
    );
}

#[test]
fn quit_stops_the_whole_run() {
    let out = arneb_sql(&["-c", ".quit", "-c", "SELECT 42"], None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "");

    let out = arneb_sql(&[], Some("SELECT 1;\n.quit\nSELECT 42;\n"));
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(!text(&out.stdout).contains("42"), "{}", text(&out.stdout));
}

#[test]
fn output_file_captures_meta_command_text() {
    let dir = tempfile::tempdir().unwrap();
    data(dir.path());
    let file = dir.path().join("schema.sql");
    let script = format!("\\o {}\n.schema orders\n.mode\n\\o\n", path(&file));
    let out = arneb_sql(&[path(&dir.path().join("orders.csv"))], Some(&script));
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "");
    let written = std::fs::read_to_string(&file).unwrap();
    assert!(written.starts_with("CREATE TABLE orders ("), "{written}");
    assert!(written.ends_with("table\n"), "{written}");
}

#[test]
fn memory_limit_takes_a_size() {
    let out = arneb_sql(&["--memory-limit", "512MiB", "-c", "SELECT 42 AS x"], None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stdout).contains("42"));

    let out = arneb_sql(&["--memory-limit", "lots", "-c", "SELECT 1"], None);
    assert_eq!(out.status.code(), Some(2));
}

/// #423: rows are written as they are produced. The result here is 10^12
/// rows, far more than could ever be collected, so any first row proves it
/// was streamed; a build that collected first would never print one, and
/// fails at the timeout instead of hanging.
#[test]
fn a_huge_result_starts_printing_at_once() {
    use std::io::{BufRead, Read};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("k.csv");
    let mut text = String::from("k\n");
    for i in 0..10_000 {
        text.push_str(&format!("{i}\n"));
    }
    std::fs::write(&file, text).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args([
            "sql",
            path(&file),
            "--format",
            "csv",
            "-c",
            // 10^12 rows; each join's build side is 10^4 of them.
            "SELECT a.k, b.k AS k2, c.k AS k3 FROM k a CROSS JOIN k b CROSS JOIN k c",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut stdout = std::io::BufReader::new(stdout);
        let first: Vec<String> = stdout
            .by_ref()
            .lines()
            .take(2)
            .map(|line| line.unwrap_or_default())
            .collect();
        let _ = tx.send((first, stdout));
    });
    // Holds the pipe open until the child is dead. Closing it first makes
    // the child exit by itself, and a kill during that exit can cut off the
    // coverage profile it is writing, which fails `cargo llvm-cov`.
    let received = rx.recv_timeout(Duration::from_secs(120));
    let _ = child.kill();
    let _ = child.wait();
    let (first, _stdout) = received.expect("no rows within 120 s: the result was not streamed");
    assert_eq!(first[0], "k,k2,k3");
    assert_eq!(first[1].split(',').count(), 3, "{first:?}");
}

/// A reader that stops early (`arneb sql ... | head`) ends the run
/// quietly, with status 0 and nothing on stderr, as other tools do.
#[test]
fn a_closed_stdout_ends_the_run_quietly() {
    use std::io::{BufRead, Read};
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("k.csv");
    let mut text = String::from("k\n");
    for i in 0..200_000 {
        text.push_str(&format!("{i}\n"));
    }
    std::fs::write(&file, text).unwrap();
    for format in ["csv", "table", "json"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_arneb"))
            .args(["sql", path(&file), "--format", format])
            .args(["-c", "SELECT * FROM k", "-c", "SELECT 1"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut first = String::new();
        stdout.read_line(&mut first).unwrap();
        assert!(!first.is_empty(), "{format}");
        drop(stdout);
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        let status = child.wait().unwrap();
        assert_eq!(status.code(), Some(0), "{format}: {stderr}");
        assert_eq!(stderr, "", "{format}");
    }
}

/// #473: with `--format parquet`, meta command rows go to stdout, not into
/// the Parquet file; a closed stdout ends that run quietly too.
#[test]
fn a_closed_stdout_ends_a_parquet_run_quietly() {
    use std::io::Read;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("k.csv");
    std::fs::write(&file, "k\n1\n").unwrap();
    let out = dir.path().join("o.parquet");
    let mut child = Command::new(env!("CARGO_BIN_EXE_arneb"))
        .args(["sql", path(&file), "--format", "parquet", "-o", path(&out)])
        .args(["-c", ".tables"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Closed before the first write: the process starts slower than this.
    drop(child.stdout.take());
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0), "{stderr}");
    assert_eq!(stderr, "");
}

/// #434: a file given on the command line is read-only, and says so.
#[test]
fn writing_a_file_table_names_it_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("t.csv");
    std::fs::write(&file, "a,b\n1,x\n2,y\n").unwrap();
    for sql in [
        "INSERT INTO t VALUES (3,'z')",
        "DELETE FROM t",
        "DROP TABLE t",
    ] {
        let out = arneb_sql(&[path(&file), "-c", sql], None);
        assert_eq!(out.status.code(), Some(1), "{sql}");
        let stderr = text(&out.stderr);
        assert!(
            stderr.contains("table t is a read-only file table (t.csv)"),
            "{sql}: {stderr}"
        );
    }
    let out = arneb_sql(
        &[path(&file), "--format", "csv"],
        Some("CREATE TABLE t (x INT);\nSELECT count(*) AS n FROM t;\n"),
    );
    assert!(
        text(&out.stderr).contains("already exists"),
        "{}",
        text(&out.stderr)
    );
}

/// A statement that fails part-way: the rows before the failure are out,
/// the run exits 1 with the error, and `-o` Parquet leaves an existing
/// file as it was (no truncated file without a footer).
#[test]
fn a_statement_failing_part_way_keeps_an_existing_parquet_file() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("w.csv");
    // The cast fails only on the last row, after several batches.
    let mut text_in = String::from("w\n");
    for i in 0..50_000 {
        text_in.push_str(&format!("{i}\n"));
    }
    text_in.push_str("three\n");
    std::fs::write(&csv, text_in).unwrap();
    let sql = format!(
        "SELECT CAST(w AS BIGINT) AS n FROM read_csv('{}', sample_size => 1)",
        path(&csv)
    );

    let out = arneb_sql(&["--format", "csv", "-c", &sql], None);
    assert_eq!(out.status.code(), Some(1));
    assert!(text(&out.stderr).contains("three"), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(
        stdout.starts_with("n\n0\n"),
        "{}",
        &stdout[..stdout.len().min(40)]
    );

    let target = dir.path().join("out.parquet");
    let ok = arneb_sql(
        &[
            "--format",
            "parquet",
            "-o",
            path(&target),
            "-c",
            "SELECT 7 AS kept",
        ],
        None,
    );
    assert!(ok.status.success(), "{}", text(&ok.stderr));
    let before = std::fs::read(&target).unwrap();
    let out = arneb_sql(
        &["--format", "parquet", "-o", path(&target), "-c", &sql],
        None,
    );
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        std::fs::read(&target).unwrap(),
        before,
        "the old file is kept"
    );
    let check = arneb_sql(
        &[
            path(&target),
            "--format",
            "csv",
            "-c",
            "SELECT kept FROM \"out\"",
        ],
        None,
    );
    assert_eq!(text(&check.stdout), "kept\n7\n", "{}", text(&check.stderr));
    // No temporary file is left beside it.
    let left: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(".arneb-sql-"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

/// Whether `op` ran, by the per-operator profile events of `log`.
fn ran(log: &str, op: &str) -> bool {
    let field = format!("op=\"{op}\"");
    log.lines()
        .any(|line| line.contains("arneb::profile") && line.split_whitespace().any(|f| f == field))
}

#[test]
fn order_by_with_limit_keeps_only_the_best_rows_in_every_form() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("t.parquet");
    let output = arneb_sql(
        &[
            "--format",
            "parquet",
            "-o",
            path(&file),
            "-c",
            "SELECT * FROM (VALUES (1, 50, 'e'), (2, 10, 'a'), (3, CAST(NULL AS INTEGER), 'n'), \
             (4, 30, 'c'), (5, 20, 'b'), (6, 40, 'd')) AS t(id, k, s)",
        ],
        None,
    );
    assert!(output.status.success(), "{}", text(&output.stderr));
    let table = format!("read_parquet('{}')", file.display());
    let run = |sql: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_arneb"))
            .args(["sql", "--format", "csv", "-c", sql])
            .env("HOME", std::env::temp_dir())
            .env_remove("ARNEB_SORT_MODE")
            .env("RUST_LOG", "warn,arneb::profile=info")
            .output()
            .unwrap();
        let log = strip_ansi(&text(&output.stderr));
        assert!(output.status.success(), "{sql}\n{log}");
        (text(&output.stdout), log)
    };

    // (statement, rows, whether it has to be the operator that keeps only
    // the best rows)
    let mut wrong = Vec::new();
    for (sql, rows, top) in [
        // The sort key is in the output: works today.
        (
            "SELECT id, k FROM t ORDER BY k LIMIT 2",
            "id,k\n2,10\n5,20\n",
            true,
        ),
        // The sort key is not in the output.
        ("SELECT id FROM t ORDER BY k LIMIT 2", "id\n2\n5\n", true),
        (
            "SELECT id * 10 AS x, s FROM t ORDER BY k DESC NULLS LAST LIMIT 2",
            "x,s\n10,e\n60,d\n",
            true,
        ),
        (
            "SELECT s FROM t ORDER BY k + id, id LIMIT 3",
            "s\na\nb\nc\n",
            true,
        ),
        (
            "SELECT x FROM (SELECT id AS x FROM t ORDER BY k LIMIT 3) q ORDER BY x",
            "x\n2\n4\n5\n",
            true,
        ),
        // Rows are skipped first.
        (
            "SELECT id, k FROM t ORDER BY k LIMIT 2 OFFSET 1",
            "id,k\n5,20\n4,30\n",
            true,
        ),
        (
            "SELECT id FROM t ORDER BY k LIMIT 2 OFFSET 3",
            "id\n6\n1\n",
            true,
        ),
        (
            "SELECT id FROM t ORDER BY k LIMIT 2 OFFSET 5",
            "id\n3\n",
            true,
        ),
        // Nothing is left, or nothing is asked for.
        ("SELECT id FROM t ORDER BY k LIMIT 2 OFFSET 6", "id\n", true),
        ("SELECT id FROM t ORDER BY k LIMIT 0", "id\n", false),
        // Limit and offset together do not fit into 64 bits.
        (
            "SELECT id FROM t ORDER BY k LIMIT 9223372036854775807 OFFSET 9223372036854775807",
            "id\n",
            false,
        ),
        (
            "SELECT id FROM t ORDER BY k LIMIT 9223372036854775807 OFFSET 4",
            "id\n1\n3\n",
            false,
        ),
        // Every row is wanted, or more rows come out than went in.
        ("SELECT id FROM t ORDER BY k OFFSET 4", "id\n1\n3\n", false),
        (
            "SELECT id, unnest(ARRAY[1, 2, 3]) AS u FROM t ORDER BY k LIMIT 4",
            "id,u\n2,1\n2,2\n2,3\n5,1\n",
            false,
        ),
    ] {
        let sql = sql.replace("FROM t ", &format!("FROM {table} "));
        let (got, log) = run(&sql);
        if got != rows {
            wrong.push(format!("{sql}\n  rows {got:?}, expected {rows:?}"));
        }
        if top && !ran(&log, "TopKExec") {
            wrong.push(format!("{sql}\n  sorted the whole input"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
