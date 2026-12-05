//! How `arneb sql` writes a result: an aligned table, CSV, TSV, JSON,
//! NDJSON, markdown, or a Parquet file.

use std::io::Write;
use std::path::Path;

use arrow::array::{Array, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use arrow::util::display::{ArrayFormatter, FormatOptions};

/// An output format, as `--format` and `.mode` name it.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OutputFormat {
    /// An aligned table with a row count.
    Table,
    /// Comma-separated values with a header line.
    Csv,
    /// Tab-separated values with a header line.
    Tsv,
    /// One JSON array of row objects.
    Json,
    /// One JSON object per line.
    Ndjson,
    /// A GitHub-flavored markdown table.
    Markdown,
    /// A Parquet file (needs an output file: `-o` or `\o`).
    Parquet,
}

impl OutputFormat {
    /// The format named `name`, as `.mode` takes it.
    pub(crate) fn parse(name: &str) -> Option<Self> {
        <Self as clap::ValueEnum>::from_str(name, true).ok()
    }

    /// The format's name, as `.mode` shows it.
    pub(crate) fn name(self) -> String {
        <Self as clap::ValueEnum>::to_possible_value(&self)
            .map(|v| v.get_name().to_string())
            .unwrap_or_default()
    }
}

const NULL: &str = "NULL";

/// Writes a result in a text format. `format` must not be
/// [`OutputFormat::Parquet`]; see [`write_parquet`].
pub(crate) fn write_text(
    format: OutputFormat,
    schema: &SchemaRef,
    batches: &[RecordBatch],
    out: &mut dyn Write,
) -> Result<(), String> {
    let err = |e: &dyn std::fmt::Display| e.to_string();
    // Writers take the header from a batch, so a result with no rows
    // still gets one.
    let empty;
    let batches = if batches.is_empty() {
        empty = [RecordBatch::new_empty(schema.clone())];
        &empty[..]
    } else {
        batches
    };
    match format {
        OutputFormat::Table => {
            let options = FormatOptions::default()
                .with_null(NULL)
                .with_display_error(true);
            let table = arrow::util::pretty::pretty_format_batches_with_options(batches, &options)
                .map_err(|e| err(&e))?;
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            let noun = if rows == 1 { "row" } else { "rows" };
            writeln!(out, "{table}\n({rows} {noun})").map_err(|e| err(&e))
        }
        OutputFormat::Csv | OutputFormat::Tsv => {
            let delimiter = if format == OutputFormat::Csv {
                b','
            } else {
                b'\t'
            };
            let mut writer = arrow_csv::WriterBuilder::new()
                .with_header(true)
                .with_delimiter(delimiter)
                .build(out);
            for batch in batches {
                writer.write(batch).map_err(|e| err(&e))?;
            }
            Ok(())
        }
        OutputFormat::Json => {
            let mut writer = arrow_json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow_json::writer::JsonArray>(&mut *out);
            for batch in batches {
                writer.write(batch).map_err(|e| err(&e))?;
            }
            writer.finish().map_err(|e| err(&e))?;
            drop(writer);
            writeln!(out).map_err(|e| err(&e))
        }
        OutputFormat::Ndjson => {
            let mut writer = arrow_json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow_json::writer::LineDelimited>(out);
            for batch in batches {
                writer.write(batch).map_err(|e| err(&e))?;
            }
            writer.finish().map_err(|e| err(&e))
        }
        OutputFormat::Markdown => write_markdown(schema, batches, out),
        OutputFormat::Parquet => Err("Parquet output goes to a file".to_string()),
    }
}

/// Writes one result as its batches arrive. Every format but
/// [`OutputFormat::Table`] (whose column widths depend on every row) writes
/// each batch at once, so a large result is never held whole.
pub(crate) struct ResultWriter {
    format: OutputFormat,
    /// Batches written so far.
    batches: usize,
    /// Rows written so far.
    rows: usize,
    /// [`OutputFormat::Json`]: whether an object (and so the `[`) has been
    /// written.
    json_objects: bool,
    /// [`OutputFormat::Table`]: the rows, until the end.
    held: Vec<RecordBatch>,
    /// [`OutputFormat::Parquet`]: the file, and once opened, the
    /// temporary file beside it that replaces it in [`Self::finish`] and
    /// the writer into that.
    parquet: Option<(std::path::PathBuf, Option<ParquetOut>)>,
}

/// A Parquet result being written: into a temporary file in the
/// destination's directory, renamed over the destination only once the
/// whole result is written, so a statement that fails or is stopped
/// part-way leaves an existing file as it was (and no file with no
/// footer). Dropped unfinished, the temporary file is removed.
struct ParquetOut {
    temp: tempfile::NamedTempFile,
    writer: parquet::arrow::ArrowWriter<std::fs::File>,
}

impl ResultWriter {
    /// A writer for `format`; Parquet needs `parquet_path`, the file to
    /// replace.
    pub(crate) fn new(format: OutputFormat, parquet_path: Option<&Path>) -> Self {
        Self {
            format,
            batches: 0,
            rows: 0,
            json_objects: false,
            held: Vec::new(),
            parquet: parquet_path.map(|p| (p.to_path_buf(), None)),
        }
    }

    /// Whether this writer writes its own file (Parquet) rather than text.
    pub(crate) fn writes_file(&self) -> bool {
        self.format == OutputFormat::Parquet
    }

    /// Writes the next batch (text formats to `out`).
    pub(crate) fn write(&mut self, batch: &RecordBatch, out: &mut dyn Write) -> Result<(), String> {
        let first = self.batches == 0;
        self.batches += 1;
        self.rows += batch.num_rows();
        match self.format {
            OutputFormat::Table => {
                self.held.push(batch.clone());
                Ok(())
            }
            OutputFormat::Parquet => self.write_parquet(&batch.schema(), Some(batch)),
            OutputFormat::Csv | OutputFormat::Tsv => write_csv(self.format, batch, first, out),
            OutputFormat::Ndjson => {
                let mut writer = arrow_json::WriterBuilder::new()
                    .with_explicit_nulls(true)
                    .build::<_, arrow_json::writer::LineDelimited>(&mut *out);
                writer.write(batch).map_err(|e| e.to_string())?;
                writer.finish().map_err(|e| e.to_string())
            }
            OutputFormat::Json => {
                // One array across batches: each batch's objects, joined.
                let mut buffer = Vec::new();
                {
                    let mut writer = arrow_json::WriterBuilder::new()
                        .with_explicit_nulls(true)
                        .build::<_, arrow_json::writer::JsonArray>(&mut buffer);
                    writer.write(batch).map_err(|e| e.to_string())?;
                    writer.finish().map_err(|e| e.to_string())?;
                }
                let objects = buffer
                    .strip_prefix(b"[")
                    .and_then(|b| b.strip_suffix(b"]"))
                    .unwrap_or(&buffer);
                if objects.is_empty() {
                    return Ok(());
                }
                let lead: &[u8] = if self.json_objects { b"," } else { b"[" };
                self.json_objects = true;
                out.write_all(lead).map_err(|e| e.to_string())?;
                out.write_all(objects).map_err(|e| e.to_string())
            }
            OutputFormat::Markdown => {
                if first {
                    write_markdown_header(&batch.schema(), out)?;
                }
                write_markdown_rows(batch, out)
            }
        }
    }

    /// Ends the result; `schema` gives the header of a result with no rows.
    pub(crate) fn finish(mut self, schema: &SchemaRef, out: &mut dyn Write) -> Result<(), String> {
        let none = self.batches == 0;
        match self.format {
            OutputFormat::Table => write_text(OutputFormat::Table, schema, &self.held, out),
            OutputFormat::Parquet => {
                self.write_parquet(schema, None)?;
                let (path, out) = self.parquet.take().expect("opened by write_parquet");
                let out = out.expect("opened by write_parquet");
                let err =
                    |e: &dyn std::fmt::Display| format!("cannot write {}: {e}", path.display());
                out.writer.close().map_err(|e| err(&e))?;
                // An existing file keeps its permissions.
                if let Ok(existing) = std::fs::metadata(&path) {
                    std::fs::set_permissions(out.temp.path(), existing.permissions())
                        .map_err(|e| err(&e))?;
                }
                out.temp.persist(&path).map_err(|e| err(&e.error))?;
                Ok(())
            }
            OutputFormat::Csv | OutputFormat::Tsv if none => write_csv(
                self.format,
                &RecordBatch::new_empty(schema.clone()),
                true,
                out,
            ),
            OutputFormat::Csv | OutputFormat::Tsv | OutputFormat::Ndjson => Ok(()),
            OutputFormat::Json => {
                let text: &[u8] = if self.json_objects { b"]\n" } else { b"[]\n" };
                out.write_all(text).map_err(|e| e.to_string())
            }
            OutputFormat::Markdown if none => write_markdown_header(schema, out),
            OutputFormat::Markdown => Ok(()),
        }
    }

    /// Opens the temporary Parquet file on first use, then writes `batch`.
    fn write_parquet(
        &mut self,
        schema: &SchemaRef,
        batch: Option<&RecordBatch>,
    ) -> Result<(), String> {
        let Some((path, out)) = &mut self.parquet else {
            return Err("Parquet output goes to a file".to_string());
        };
        let err = |e: &dyn std::fmt::Display| format!("cannot write {}: {e}", path.display());
        if out.is_none() {
            let dir = match path.parent() {
                Some(dir) if !dir.as_os_str().is_empty() => dir,
                _ => Path::new("."),
            };
            let mut builder = tempfile::Builder::new();
            builder.prefix(".arneb-sql-");
            // The mode a new file gets (0666 less the umask), not 0600: it
            // becomes the destination.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                builder.permissions(std::fs::Permissions::from_mode(0o666));
            }
            let temp = builder.tempfile_in(dir).map_err(|e| err(&e))?;
            let file = temp.reopen().map_err(|e| err(&e))?;
            let writer = parquet::arrow::ArrowWriter::try_new(file, schema.clone(), None)
                .map_err(|e| err(&e))?;
            *out = Some(ParquetOut { temp, writer });
        }
        if let Some(batch) = batch {
            let out = out.as_mut().expect("opened above");
            out.writer.write(batch).map_err(|e| err(&e))?;
        }
        Ok(())
    }
}

/// One batch of CSV (or TSV), with the header line when `header`.
fn write_csv(
    format: OutputFormat,
    batch: &RecordBatch,
    header: bool,
    out: &mut dyn Write,
) -> Result<(), String> {
    let delimiter = if format == OutputFormat::Csv {
        b','
    } else {
        b'\t'
    };
    let mut writer = arrow_csv::WriterBuilder::new()
        .with_header(header)
        .with_delimiter(delimiter)
        .build(out);
    writer.write(batch).map_err(|e| e.to_string())
}

fn write_markdown(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    out: &mut dyn Write,
) -> Result<(), String> {
    write_markdown_header(schema, out)?;
    for batch in batches {
        write_markdown_rows(batch, out)?;
    }
    Ok(())
}

fn markdown_cell(s: &str) -> String {
    s.replace('|', "\\|").replace('\n', " ")
}

/// The header and alignment lines of a markdown table.
fn write_markdown_header(schema: &SchemaRef, out: &mut dyn Write) -> Result<(), String> {
    let mut text = String::from("|");
    for field in schema.fields() {
        text.push_str(&format!(" {} |", markdown_cell(field.name())));
    }
    text.push_str("\n|");
    for field in schema.fields() {
        let numeric = field.data_type().is_numeric();
        text.push_str(if numeric { " ---: |" } else { " --- |" });
    }
    text.push('\n');
    out.write_all(text.as_bytes()).map_err(|e| e.to_string())
}

/// One batch's rows of a markdown table.
fn write_markdown_rows(batch: &RecordBatch, out: &mut dyn Write) -> Result<(), String> {
    let options = FormatOptions::default().with_null(NULL);
    let formatters = batch
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let mut text = String::new();
    for row in 0..batch.num_rows() {
        text.push('|');
        for formatter in &formatters {
            let value = formatter
                .value(row)
                .try_to_string()
                .map_err(|e| e.to_string())?;
            text.push_str(&format!(" {} |", markdown_cell(&value)));
        }
        text.push('\n');
    }
    out.write_all(text.as_bytes()).map_err(|e| e.to_string())
}

/// The SQL (Trino) name of an Arrow type, as `\d` and `.schema` show it.
pub(crate) fn sql_type(dt: &DataType) -> String {
    match dt {
        DataType::Null => "unknown".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Int8 => "tinyint".into(),
        DataType::Int16 => "smallint".into(),
        DataType::Int32 => "integer".into(),
        DataType::Int64 => "bigint".into(),
        DataType::UInt8 => "smallint".into(),
        DataType::UInt16 => "integer".into(),
        DataType::UInt32 | DataType::UInt64 => "bigint".into(),
        DataType::Float16 | DataType::Float32 => "real".into(),
        DataType::Float64 => "double".into(),
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            format!("decimal({p}, {s})")
        }
        DataType::Decimal256(p, s) => format!("decimal({p}, {s})"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "varchar".into(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "varbinary".into(),
        DataType::Date32 | DataType::Date64 => "date".into(),
        DataType::Time32(unit) | DataType::Time64(unit) => format!("time({})", precision(unit)),
        DataType::Timestamp(unit, None) => format!("timestamp({})", precision(unit)),
        DataType::Timestamp(unit, Some(_)) => {
            format!("timestamp({}) with time zone", precision(unit))
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _) => format!("array({})", sql_type(f.data_type())),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!(
                "map({}, {})",
                sql_type(kv[0].data_type()),
                sql_type(kv[1].data_type())
            ),
            other => format!("{other}"),
        },
        DataType::Struct(fields) => {
            let fields: Vec<String> = fields
                .iter()
                .map(|f| format!("{} {}", quote_ident(f.name()), sql_type(f.data_type())))
                .collect();
            format!("row({})", fields.join(", "))
        }
        DataType::Dictionary(_, value) => sql_type(value),
        other => format!("{other}"),
    }
}

fn precision(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    }
}

/// `name` as a SQL identifier: bare when it is a lower-case word, quoted
/// otherwise.
pub(crate) fn quote_ident(name: &str) -> String {
    let bare = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if bare {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// Whether a column of this type can hold NULL, as `\d` shows it.
pub(crate) fn nullable(field: &arrow::datatypes::Field) -> &'static str {
    if field.is_nullable() {
        "YES"
    } else {
        "NO"
    }
}

/// Makes an all-`varchar` result from rows of text, for meta commands.
pub(crate) fn text_result(columns: &[&str], rows: Vec<Vec<String>>) -> (SchemaRef, RecordBatch) {
    use std::sync::Arc;
    let schema: SchemaRef = Arc::new(arrow::datatypes::Schema::new(
        columns
            .iter()
            .map(|c| arrow::datatypes::Field::new(*c, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let arrays: Vec<Arc<dyn Array>> = (0..columns.len())
        .map(|i| {
            Arc::new(arrow::array::StringArray::from_iter_values(
                rows.iter().map(|r| r[i].as_str()),
            )) as Arc<dyn Array>
        })
        .collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).expect("columns match the schema");
    (schema, batch)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{Field, Schema};

    use super::*;

    /// Streaming a result batch by batch writes exactly what writing it
    /// whole does, in every text format, with empty batches in between and
    /// for a result with no rows.
    #[test]
    fn writing_batch_by_batch_matches_writing_the_whole_result() {
        let (schema, batches) = sample();
        let empty = RecordBatch::new_empty(schema.clone());
        let mut split: Vec<RecordBatch> = vec![empty.clone()];
        for batch in &batches {
            for row in 0..batch.num_rows() {
                split.push(batch.slice(row, 1));
                split.push(empty.clone());
            }
        }
        for format in [
            OutputFormat::Table,
            OutputFormat::Csv,
            OutputFormat::Tsv,
            OutputFormat::Json,
            OutputFormat::Ndjson,
            OutputFormat::Markdown,
        ] {
            for (whole, pieces) in [(&batches[..], &split[..]), (&[][..], &[empty.clone()][..])] {
                let mut expected = Vec::new();
                write_text(format, &schema, whole, &mut expected).unwrap();
                let mut streamed = Vec::new();
                let mut writer = ResultWriter::new(format, None);
                for piece in pieces {
                    writer.write(piece, &mut streamed).unwrap();
                }
                writer.finish(&schema, &mut streamed).unwrap();
                assert_eq!(
                    String::from_utf8(streamed).unwrap(),
                    String::from_utf8(expected).unwrap(),
                    "{format:?} with {} rows",
                    whole.iter().map(RecordBatch::num_rows).sum::<usize>()
                );
            }
        }
    }

    fn sample() -> (SchemaRef, Vec<RecordBatch>) {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a|b"), None])),
            ],
        )
        .unwrap();
        (schema, vec![batch])
    }

    fn text(format: OutputFormat, schema: &SchemaRef, batches: &[RecordBatch]) -> String {
        let mut out = Vec::new();
        write_text(format, schema, batches, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn every_text_format_writes_the_rows() {
        let (schema, batches) = sample();
        assert_eq!(
            text(OutputFormat::Table, &schema, &batches),
            "+----+------+\n| id | name |\n+----+------+\n| 1  | a|b  |\n| 2  | NULL |\n+----+------+\n(2 rows)\n"
        );
        assert_eq!(
            text(OutputFormat::Csv, &schema, &batches),
            "id,name\n1,a|b\n2,\n"
        );
        assert_eq!(
            text(OutputFormat::Tsv, &schema, &batches),
            "id\tname\n1\ta|b\n2\t\n"
        );
        assert_eq!(
            text(OutputFormat::Json, &schema, &batches),
            "[{\"id\":1,\"name\":\"a|b\"},{\"id\":2,\"name\":null}]\n"
        );
        assert_eq!(
            text(OutputFormat::Ndjson, &schema, &batches),
            "{\"id\":1,\"name\":\"a|b\"}\n{\"id\":2,\"name\":null}\n"
        );
        assert_eq!(
            text(OutputFormat::Markdown, &schema, &batches),
            "| id | name |\n| ---: | --- |\n| 1 | a\\|b |\n| 2 | NULL |\n"
        );
    }

    #[test]
    fn an_empty_result_keeps_its_header() {
        let (schema, _) = sample();
        assert!(text(OutputFormat::Table, &schema, &[]).contains("| id | name |"));
        assert!(text(OutputFormat::Table, &schema, &[]).ends_with("(0 rows)\n"));
        assert_eq!(text(OutputFormat::Csv, &schema, &[]), "id,name\n");
        assert_eq!(text(OutputFormat::Json, &schema, &[]), "[]\n");
        assert_eq!(text(OutputFormat::Ndjson, &schema, &[]), "");
        assert_eq!(
            text(OutputFormat::Markdown, &schema, &[]),
            "| id | name |\n| ---: | --- |\n"
        );
    }

    #[test]
    fn parquet_round_trips() {
        let (schema, batches) = sample();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.parquet");
        let mut writer = ResultWriter::new(OutputFormat::Parquet, Some(&path));
        for batch in &batches {
            writer.write(batch, &mut std::io::sink()).unwrap();
        }
        writer.finish(&schema, &mut std::io::sink()).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(&path).unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
        let read: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
        assert_eq!(read, batches);
    }

    #[test]
    fn sql_type_names() {
        assert_eq!(sql_type(&DataType::Int64), "bigint");
        assert_eq!(sql_type(&DataType::Decimal128(12, 2)), "decimal(12, 2)");
        assert_eq!(
            sql_type(&DataType::Timestamp(TimeUnit::Microsecond, None)),
            "timestamp(6)"
        );
        assert_eq!(
            sql_type(&DataType::List(Arc::new(Field::new(
                "item",
                DataType::Utf8,
                true
            )))),
            "array(varchar)"
        );
        assert_eq!(quote_ident("order_id"), "order_id");
        assert_eq!(quote_ident("Order Id"), "\"Order Id\"");
    }

    #[test]
    fn formats_parse_by_name() {
        assert_eq!(OutputFormat::parse("NDJSON"), Some(OutputFormat::Ndjson));
        assert_eq!(OutputFormat::parse("xml"), None);
        assert_eq!(OutputFormat::Markdown.name(), "markdown");
    }
}
