//! What a process that was killed left in the temporary directory goes away when another process spills there.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;

use arneb_execution::spill::SpillWriter;
use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

const ROWS: i64 = 100_000;

/// Not a test of its own: the body of the processes the tests below start. It writes one finished and one unfinished
/// spill file, says so, and reads the finished one for every line it is sent.
#[test]
fn child() {
    if std::env::var_os("SPILL_LEFTOVERS_CHILD").is_none() {
        return;
    }
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let values = Arc::new(Int64Array::from_iter_values(0..ROWS));
    let batch = RecordBatch::try_new(schema.clone(), vec![values]).unwrap();
    let mut finished = SpillWriter::new(schema.clone(), "leftover_a").unwrap();
    finished.write(&batch).unwrap();
    let finished = finished.finish().unwrap();
    let mut unfinished = SpillWriter::new(schema, "leftover_b").unwrap();
    unfinished.write(&batch).unwrap();
    println!("\nREADY");
    for line in std::io::stdin().lock().lines() {
        line.unwrap();
        let rows = finished.open_reader().unwrap();
        let rows: usize = rows.map(|b| b.unwrap().num_rows()).sum();
        println!("\nROWS {rows}");
    }
}

struct Process {
    child: Child,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
}

impl Process {
    fn spawn(dir: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child", "--nocapture"])
            .env("SPILL_LEFTOVERS_CHILD", "1")
            .env("TMPDIR", dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take();
        let output = BufReader::new(child.stdout.take().unwrap());
        Process {
            child,
            input,
            output,
        }
    }

    /// A process that has written its files.
    fn start(dir: &Path) -> Self {
        let mut process = Self::spawn(dir);
        process.answer("READY");
        process
    }

    fn answer(&mut self, prefix: &str) -> String {
        let mut line = String::new();
        loop {
            line.clear();
            let read = self.output.read_line(&mut line).unwrap();
            assert!(read > 0, "the process ended before it said {prefix}");
            if let Some(rest) = line.trim_end().strip_prefix(prefix) {
                return rest.trim().to_string();
            }
        }
    }

    fn read(&mut self) -> String {
        writeln!(self.input.as_mut().unwrap()).unwrap();
        self.answer("ROWS")
    }

    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    fn end(mut self) {
        drop(self.input.take());
        assert!(self.child.wait().unwrap().success());
    }
}

/// Every file below `dir`, in any depth, with its size.
fn files(dir: &Path) -> Vec<(PathBuf, u64)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap().map(Result::unwrap) {
        if entry.file_type().unwrap().is_dir() {
            found.extend(files(&entry.path()));
        } else {
            found.push((entry.path(), entry.metadata().unwrap().len()));
        }
    }
    found.sort();
    found
}

fn bytes(dir: &Path) -> u64 {
    files(dir).iter().map(|(_, size)| size).sum()
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("spill-leftovers-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn files_of_a_killed_process_are_removed_by_the_next_one() {
    let dir = temp_dir("killed");
    let first = Process::start(&dir);
    let own = bytes(&dir);
    assert!(own > 0, "the process has spilled");
    first.kill();
    // Several at once, as after a crash of a host that is shared.
    for _ in 0..3 {
        Process::start(&dir).kill();
    }

    let mut next = Process::start(&dir);
    assert_eq!(bytes(&dir), own, "only its own files: {:?}", files(&dir));
    assert_eq!(next.read(), ROWS.to_string());
    next.end();
    assert_eq!(bytes(&dir), 0, "{:?}", files(&dir));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn files_of_a_running_process_stay() {
    let dir = temp_dir("running");
    let mut first = Process::start(&dir);
    let own = bytes(&dir);
    let second = Process::start(&dir);
    assert_eq!(bytes(&dir), 2 * own, "{:?}", files(&dir));
    second.kill();
    let third = Process::start(&dir);
    assert_eq!(bytes(&dir), 2 * own, "{:?}", files(&dir));
    assert_eq!(first.read(), ROWS.to_string());
    third.end();
    assert_eq!(first.read(), ROWS.to_string());
    first.end();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn processes_that_start_together_leave_each_other_alone() {
    let dir = temp_dir("together");
    for _ in 0..5 {
        let mut all: Vec<_> = (0..8).map(|_| Process::spawn(&dir)).collect();
        for process in &mut all {
            process.answer("READY");
        }
        for process in &mut all {
            assert_eq!(process.read(), ROWS.to_string());
        }
        for process in all {
            process.kill();
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn files_that_are_not_ours_stay() {
    let dir = temp_dir("others");
    std::fs::write(dir.join("arneb-notes.txt"), "mine").unwrap();
    std::fs::write(dir.join("report.arrow"), "mine").unwrap();
    std::fs::create_dir(dir.join("arneb-data")).unwrap();
    std::fs::write(dir.join("arneb-data").join("t.arrow"), "mine").unwrap();
    let before = files(&dir);
    Process::start(&dir).kill();
    Process::start(&dir).end();
    assert_eq!(files(&dir), before);
    std::fs::remove_dir_all(dir).unwrap();
}
