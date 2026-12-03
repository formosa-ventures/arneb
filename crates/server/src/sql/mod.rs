//! `arneb sql`: SQL on the embedded engine, with no server and no config.
//!
//! Runs a REPL when stdin is a terminal, and otherwise the statements
//! from `-c`, `-f` or stdin. Data files named on the command line become
//! tables. Exits non-zero when a statement or command fails, so scripts
//! can rely on it.

mod format;
mod split;

use std::io::{IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use rustyline::error::ReadlineError;
use rustyline::validate::{ValidationContext, ValidationResult, Validator};
use rustyline::{Completer, Helper, Highlighter, Hinter};

pub(crate) use format::OutputFormat;
use split::{split, Item};

/// `arneb sql` options.
#[derive(clap::Args, Clone, Debug)]
pub(crate) struct SqlArgs {
    /// Data files to open as tables, each named after its file
    /// (`data/trips.parquet` is `trips`): Parquet, CSV with a header, or
    /// NDJSON (`.json`, `.ndjson`, `.jsonl`; loaded into memory).
    files: Vec<String>,

    /// Run these statements and exit (may be given more than once).
    #[arg(short = 'c', long = "command", value_name = "SQL")]
    commands: Vec<String>,

    /// Run the statements in this file and exit (may be given more than
    /// once; runs before any -c).
    #[arg(short = 'f', long = "file", value_name = "PATH")]
    scripts: Vec<PathBuf>,

    /// How results are written.
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,

    /// Write results to this file instead of stdout (required for
    /// --format parquet).
    #[arg(short = 'o', long, value_name = "PATH")]
    output: Option<PathBuf>,

    /// Print each statement's run time.
    #[arg(long)]
    timing: bool,
}

/// Exit status after a failed statement or command.
const EXIT_ERROR: i32 = 1;
/// Exit status for a command line that cannot run.
const EXIT_USAGE: i32 = 2;

const HELP: &str = "\
SQL statements end with ';' and may span lines. Meta commands:
  .tables, \\dt          list tables
  \\d [TABLE]            list tables, or describe TABLE's columns
  .schema [TABLE]       CREATE TABLE statements for every table, or TABLE
  .mode [FORMAT]        show or set the output format:
                        table, csv, tsv, json, ndjson, markdown, parquet
  \\o [FILE], .output    write results to FILE; without one, to stdout
  \\timing [on|off]      show or toggle statement run times (also .timer)
  .help, \\?             this help
  .quit, \\q             exit (or Ctrl-D)
Ctrl-C cancels a running statement.";

/// Runs `arneb sql` and returns the process exit status.
pub(crate) fn run(args: SqlArgs) -> i32 {
    if args.format == OutputFormat::Parquet && args.output.is_none() {
        eprintln!("Error: --format parquet writes a file: name it with -o PATH");
        return EXIT_USAGE;
    }
    let mut session = match Session::open(&args) {
        Ok(session) => session,
        Err(e) => {
            eprintln!("Error: {e}");
            return EXIT_USAGE;
        }
    };
    for file in &args.files {
        if let Err(e) = session.open_file(file) {
            eprintln!("Error: {e}");
            return EXIT_ERROR;
        }
    }

    if !args.commands.is_empty() || !args.scripts.is_empty() {
        for script in &args.scripts {
            let text = match std::fs::read_to_string(script) {
                Ok(text) => text,
                Err(e) => {
                    eprintln!("Error: cannot read {}: {e}", script.display());
                    return EXIT_ERROR;
                }
            };
            if let Err(code) = session.run_script(&text) {
                return code;
            }
        }
        for command in &args.commands {
            if let Err(code) = session.run_script(command) {
                return code;
            }
        }
        return 0;
    }

    if !std::io::stdin().is_terminal() {
        let mut text = String::new();
        if let Err(e) = std::io::stdin().read_to_string(&mut text) {
            eprintln!("Error: cannot read stdin: {e}");
            return EXIT_ERROR;
        }
        return match session.run_script(&text) {
            Ok(()) => 0,
            Err(code) => code,
        };
    }

    session.repl();
    0
}

/// Where text results go.
enum Output {
    Stdout,
    /// A file named by `-o` or `\o`, opened when the first text result is
    /// written (Parquet results replace the file instead).
    File {
        path: PathBuf,
        writer: Option<std::io::BufWriter<std::fs::File>>,
    },
}

/// What a meta command asks of the loop running it.
enum Flow {
    Continue,
    Quit,
}

struct Session {
    conn: arneb::Connection,
    /// Always `Some` until the session is dropped.
    runtime: Option<tokio::runtime::Runtime>,
    format: OutputFormat,
    output: Output,
    timing: bool,
}

impl Session {
    fn open(args: &SqlArgs) -> Result<Self, String> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name("arneb-sql")
            .enable_all()
            .build()
            .map_err(|e| format!("cannot start a runtime: {e}"))?;
        // The connection's statements run as tasks on this runtime.
        let conn = {
            let _guard = runtime.enter();
            arneb::Connection::open_in_memory().map_err(|e| e.to_string())?
        };
        Ok(Self {
            conn,
            runtime: Some(runtime),
            format: args.format,
            output: match &args.output {
                Some(path) => Output::File {
                    path: path.clone(),
                    writer: None,
                },
                None => Output::Stdout,
            },
            timing: args.timing,
        })
    }

    fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
        self.runtime
            .as_ref()
            .expect("the runtime lives as long as the session")
            .block_on(future)
    }

    /// Registers the data file `path` as a table named after the file.
    fn open_file(&mut self, path: &str) -> Result<(), String> {
        let remote = path.contains("://");
        let resolved = if remote {
            path.to_string()
        } else {
            std::fs::canonicalize(path)
                .map_err(|e| format!("cannot open {path}: {e}"))?
                .to_string_lossy()
                .into_owned()
        };
        let name = table_name(path);
        let extension = Path::new(path)
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        let conn = self.conn.clone();
        let result = match extension.as_str() {
            "parquet" | "parq" => self.block_on(conn.register_parquet(&name, &resolved)),
            "csv" => self.block_on(conn.register_csv(&name, &resolved)),
            "json" | "ndjson" | "jsonl" => self.block_on(async {
                let sql = format!(
                    "SELECT * FROM read_json('{}')",
                    resolved.replace('\'', "''")
                );
                let result = conn.sql(&sql).await?;
                let schema = result.schema();
                conn.register_batches_with_schema(&name, schema, result.into_batches())
                    .await
            }),
            _ => {
                return Err(format!(
                    "cannot open {path}: use a .parquet, .csv, .json, .ndjson or .jsonl file \
                     (or query it with read_parquet / read_csv / read_json)"
                ))
            }
        };
        result.map_err(|e| format!("cannot open {path}: {e}"))
    }

    /// Runs every statement and command in `text`, stopping at the first
    /// failure with the exit status to return.
    fn run_script(&mut self, text: &str) -> Result<(), i32> {
        let mut parts = split(text);
        if let Some(rest) = parts.rest.take() {
            // The last statement may leave out its `;`.
            parts.items.push(Item::Sql(rest));
        }
        for item in parts.items {
            match self.run_item(&item) {
                Ok(Flow::Continue) => {}
                Ok(Flow::Quit) => return Ok(()),
                Err(e) => {
                    eprintln!("Error: {e}");
                    return Err(EXIT_ERROR);
                }
            }
        }
        self.flush().map_err(|e| {
            eprintln!("Error: {e}");
            EXIT_ERROR
        })
    }

    fn run_item(&mut self, item: &Item) -> Result<Flow, String> {
        match item {
            Item::Sql(sql) => self.run_sql(sql).map(|()| Flow::Continue),
            Item::Meta(command) => self.run_meta(command),
        }
    }

    fn run_sql(&mut self, sql: &str) -> Result<(), String> {
        let started = Instant::now();
        let conn = self.conn.clone();
        let sql = sql.to_string();
        let result = self.block_on(async move {
            tokio::select! {
                result = conn.sql(&sql) => result.map_err(|e| e.to_string()),
                // Dropping the statement's future stops it.
                _ = tokio::signal::ctrl_c() => Err("statement cancelled".to_string()),
            }
        })?;
        let elapsed = started.elapsed();
        self.emit(&result.schema(), result.batches())?;
        if self.timing {
            eprintln!("Time: {:.3} ms", elapsed.as_secs_f64() * 1000.0);
        }
        Ok(())
    }

    /// Writes a result in the current format to the current output.
    fn emit(&mut self, schema: &SchemaRef, batches: &[RecordBatch]) -> Result<(), String> {
        // A statement with no result columns (`CREATE TABLE`, `DROP TABLE`)
        // has nothing to show.
        if schema.fields().is_empty() {
            return Ok(());
        }
        if self.format == OutputFormat::Parquet {
            return match &self.output {
                Output::File { path, .. } => {
                    let path = path.clone();
                    format::write_parquet(&path, schema, batches)
                }
                Output::Stdout => Err(
                    "parquet output writes a file: name it with \\o FILE, or pick a text \
                     format with .mode"
                        .to_string(),
                ),
            };
        }
        self.emit_text(self.format, schema, batches)
    }

    fn emit_text(
        &mut self,
        format: OutputFormat,
        schema: &SchemaRef,
        batches: &[RecordBatch],
    ) -> Result<(), String> {
        match &mut self.output {
            Output::Stdout => {
                let stdout = std::io::stdout();
                let mut out = stdout.lock();
                format::write_text(format, schema, batches, &mut out)?;
                out.flush().map_err(|e| e.to_string())
            }
            Output::File { path, writer } => {
                if writer.is_none() {
                    let file = std::fs::File::create(&*path)
                        .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
                    *writer = Some(std::io::BufWriter::new(file));
                }
                let out = writer.as_mut().expect("opened above");
                format::write_text(format, schema, batches, out)
            }
        }
    }

    /// Writes a meta command's rows: in the current format, or as a table
    /// when that format is Parquet.
    fn emit_rows(&mut self, columns: &[&str], rows: Vec<Vec<String>>) -> Result<(), String> {
        let (schema, batch) = format::text_result(columns, rows);
        let format = match self.format {
            OutputFormat::Parquet => OutputFormat::Table,
            other => other,
        };
        if self.format == OutputFormat::Parquet {
            let stdout = std::io::stdout();
            let mut out = stdout.lock();
            return format::write_text(format, &schema, &[batch], &mut out);
        }
        self.emit_text(format, &schema, &[batch])
    }

    fn flush(&mut self) -> Result<(), String> {
        if let Output::File {
            path,
            writer: Some(writer),
        } = &mut self.output
        {
            writer
                .flush()
                .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        }
        Ok(())
    }

    fn run_meta(&mut self, line: &str) -> Result<Flow, String> {
        let mut words = line.split_whitespace();
        let command = words.next().unwrap_or_default();
        let argument = words.next();
        if words.next().is_some() {
            return Err(format!("{command}: too many arguments"));
        }
        match command {
            ".quit" | ".exit" | "\\q" => return Ok(Flow::Quit),
            ".help" | "\\?" | "\\h" => println!("{HELP}"),
            ".tables" | "\\dt" => self.list_tables()?,
            "\\d" => match argument {
                None => self.list_tables()?,
                Some(table) => self.describe(table)?,
            },
            ".schema" => self.show_schema(argument)?,
            ".mode" => match argument {
                None => println!("{}", self.format.name()),
                Some(name) => {
                    self.format = OutputFormat::parse(name).ok_or_else(|| {
                        format!(
                            "unknown format {name}: use table, csv, tsv, json, ndjson, \
                             markdown or parquet"
                        )
                    })?;
                }
            },
            "\\o" | ".output" => {
                self.flush()?;
                self.output = match argument {
                    None => Output::Stdout,
                    Some(path) => Output::File {
                        path: PathBuf::from(path),
                        writer: None,
                    },
                };
            }
            "\\timing" | ".timer" => {
                self.timing = match argument {
                    None => !self.timing,
                    Some("on") => true,
                    Some("off") => false,
                    Some(other) => {
                        return Err(format!("{command}: expected on or off, not {other}"))
                    }
                };
                eprintln!("Timing is {}.", if self.timing { "on" } else { "off" });
            }
            _ => return Err(format!("unknown command {command}: try .help")),
        }
        Ok(Flow::Continue)
    }

    fn list_tables(&mut self) -> Result<(), String> {
        let tables = self.block_on(self.conn.tables());
        self.emit_rows(&["name"], tables.into_iter().map(|t| vec![t]).collect())
    }

    fn table_schema(&self, table: &str) -> Result<SchemaRef, String> {
        self.block_on(self.conn.table_schema(table))
            .map_err(|e| e.to_string())
    }

    fn describe(&mut self, table: &str) -> Result<(), String> {
        let schema = self.table_schema(table)?;
        let rows = schema
            .fields()
            .iter()
            .map(|f| {
                vec![
                    f.name().clone(),
                    format::sql_type(f.data_type()),
                    format::nullable(f).to_string(),
                ]
            })
            .collect();
        self.emit_rows(&["column", "type", "nullable"], rows)
    }

    fn show_schema(&mut self, table: Option<&str>) -> Result<(), String> {
        let tables = match table {
            Some(table) => vec![table.to_string()],
            None => self.block_on(self.conn.tables()),
        };
        let mut text = String::new();
        for table in tables {
            let schema = self.table_schema(&table)?;
            let columns: Vec<String> = schema
                .fields()
                .iter()
                .map(|f| {
                    let not_null = if f.is_nullable() { "" } else { " NOT NULL" };
                    format!(
                        "  {} {}{not_null}",
                        format::quote_ident(f.name()),
                        format::sql_type(f.data_type())
                    )
                })
                .collect();
            text.push_str(&format!(
                "CREATE TABLE {} (\n{}\n);\n",
                format::quote_ident(&table),
                columns.join(",\n")
            ));
        }
        print!("{text}");
        std::io::stdout().flush().map_err(|e| e.to_string())
    }

    /// The interactive loop: reads statements until `.quit` or Ctrl-D.
    fn repl(&mut self) {
        let tables = self.block_on(self.conn.tables());
        println!(
            "arneb {} (embedded, in memory). Enter .help for help.",
            env!("CARGO_PKG_VERSION")
        );
        if !tables.is_empty() {
            println!("Tables: {}", tables.join(", "));
        }

        let mut editor = match rustyline::Editor::<InputHelper, _>::new() {
            Ok(editor) => editor,
            Err(e) => {
                eprintln!("Error: cannot start the line editor: {e}");
                return;
            }
        };
        editor.set_helper(Some(InputHelper));
        let history = history_path();
        if let Some(path) = &history {
            // A missing history file is the first run.
            let _ = editor.load_history(path);
        }

        loop {
            match editor.readline("arneb> ") {
                Ok(input) => {
                    if input.trim().is_empty() {
                        continue;
                    }
                    let _ = editor.add_history_entry(input.trim_end());
                    let mut parts = split(&input);
                    if let Some(rest) = parts.rest.take() {
                        // Only an unclosed string or comment gets here: the
                        // validator waits for a `;` otherwise.
                        parts.items.push(Item::Sql(rest));
                    }
                    let mut quit = false;
                    for item in parts.items {
                        match self.run_item(&item) {
                            Ok(Flow::Continue) => {}
                            Ok(Flow::Quit) => {
                                quit = true;
                                break;
                            }
                            Err(e) => {
                                eprintln!("Error: {e}");
                                break;
                            }
                        }
                    }
                    if let Err(e) = self.flush() {
                        eprintln!("Error: {e}");
                    }
                    if quit {
                        break;
                    }
                }
                // Ctrl-C at the prompt drops the line being typed.
                Err(ReadlineError::Interrupted) => continue,
                Err(ReadlineError::Eof) => break,
                Err(e) => {
                    eprintln!("Error: {e}");
                    break;
                }
            }
        }
        if let Some(path) = &history {
            let _ = editor.save_history(path);
        }
    }
}

impl Drop for Session {
    /// Doesn't wait for a cancelled statement whose operator has not
    /// reached an await point yet: the process is about to exit.
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Lets the editor keep reading lines until a statement ends with `;`.
#[derive(Completer, Helper, Highlighter, Hinter)]
struct InputHelper;

impl Validator for InputHelper {
    fn validate(&self, ctx: &mut ValidationContext) -> rustyline::Result<ValidationResult> {
        let parts = split(ctx.input());
        Ok(match parts.rest {
            Some(_) => ValidationResult::Incomplete,
            None => ValidationResult::Valid(None),
        })
    }
}

/// `~/.arneb_history`, when there is a home directory.
fn history_path() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(|home| PathBuf::from(home).join(".arneb_history"))
}

/// The table name for a data file: its file name without extensions, with
/// anything but letters, digits and `_` turned into `_`.
fn table_name(path: &str) -> String {
    let file = path.rsplit(['/', '\\']).next().unwrap_or(path);
    let stem = file.split('.').next().unwrap_or(file);
    let mut name: String = stem
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
        name.insert(0, '_');
    }
    name
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_are_named_after_their_files() {
        assert_eq!(table_name("data/trips.parquet"), "trips");
        assert_eq!(table_name("s3://bucket/x/Sales-2024.csv"), "sales_2024");
        assert_eq!(table_name("2024.events.ndjson"), "_2024");
        assert_eq!(table_name("C:\\data\\orders.json"), "orders");
    }
}
