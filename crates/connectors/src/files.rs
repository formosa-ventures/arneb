//! Files a query reads directly: `read_parquet('data/*.parquet')` and
//! `FROM 'data/*.parquet'`.
//!
//! [`FilesResolver`] runs on the planning node. It expands the path's
//! wildcards through the [`StorageRegistry`] (local, S3, GCS, Azure), reads
//! each file's schema, and returns a table whose properties list the files.
//! [`FilesConnectorFactory`], registered on every node under
//! [`FILES_CATALOG`], builds the data source from those properties, so a
//! worker reads exactly the files the coordinator planned without listing
//! them again.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Component, Path};
use std::sync::Arc;

use arneb_catalog::{FileResolver, FileScanRequest, TableProvider, TableStatistics};
use arneb_common::error::{CatalogError, ConnectorError, ExecutionError};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_execution::{DataSource, DynamicFilterDomain, ScanContext};
use arneb_planner::PlanExpr;
use arrow::array::AsArray;
use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::parquet_scan::{self, FileSplit, FileSplits, ParquetBatchStream};
use crate::scan_adapter::{adapt_batch, literal_types_match, remap_filter, ColumnSource};
use crate::storage::{local_path, split_uri, StorageRegistry, StorageScheme, StorageUri};
use crate::ConnectorFactory;

/// The catalog name a file scan's [`TableReference`] carries. Only the
/// connector is registered under it, never a catalog, so SQL cannot name
/// it: files are reached through `read_*` and quoted paths alone.
pub const FILES_CATALOG: &str = "$files";

/// Table property: the files to read, as a JSON array of URIs (any
/// character but a control character may be in a path).
const PATHS_PROPERTY: &str = "files.paths";
/// Table property: what errors call each of those files, as a JSON array:
/// its path as the statement wrote it. Left out when that is its URI.
const NAMES_PROPERTY: &str = "files.names";

/// Scan property with the sizes of the files in bytes, as a JSON array.
const SIZES_PROPERTY: &str = "files.sizes";
/// Table property: the files' format.
const FORMAT_PROPERTY: &str = "files.format";
/// Table property: `true` when the files' columns are matched by name
/// (`union_by_name => true`).
const UNION_PROPERTY: &str = "files.union_by_name";

/// The table properties under which [`FilesConnectorFactory`] reads the
/// Parquet files `uris` (local paths or object-store URIs) as one table
/// whose columns every file has, in order. For a connector that keeps its
/// own list of Parquet files and hands the scan to this factory.
pub fn parquet_files_properties(uris: &[String]) -> HashMap<String, String> {
    let mut properties = HashMap::from([
        (PATHS_PROPERTY.to_string(), encode_paths(uris)),
        (
            parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
            parquet_scan::local_scan_parallelism().to_string(),
        ),
    ]);
    properties.extend(FilesFormat::Parquet.properties());
    properties
}

/// [`PATHS_PROPERTY`]'s value for `paths`.
fn encode_paths(paths: &[String]) -> String {
    serde_json::to_string(paths).expect("a list of strings serializes")
}

/// How many file footers are read at once while resolving a glob.
const FOOTER_CONCURRENCY: usize = 16;

/// Table properties carrying the CSV options.
const CSV_HEADER_PROPERTY: &str = "files.csv.header";
const CSV_DELIMITER_PROPERTY: &str = "files.csv.delimiter";
const CSV_QUOTE_PROPERTY: &str = "files.csv.quote";
const CSV_ESCAPE_PROPERTY: &str = "files.csv.escape";

/// How much of the first CSV or JSON file schema inference reads at most.
const TEXT_SAMPLE_BYTES: u64 = 8 * 1024 * 1024;

/// A format files can be read in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilesFormat {
    /// Apache Parquet.
    Parquet,
    /// Delimited text.
    Csv(CsvOptions),
    /// Newline-delimited JSON: one object per line.
    Json(JsonOptions),
}

impl FilesFormat {
    fn name(&self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv(_) => "csv",
            Self::Json(_) => "json",
        }
    }

    /// The format a request reads, with its options checked.
    fn with_options(name: &str, request: &FileScanRequest) -> Result<Self, CatalogError> {
        match name {
            "parquet" => match request.options.first() {
                Some((option, _)) => Err(CatalogError::Files(format!(
                    "{}: unknown option {option}; Parquet files take no options",
                    request_name(request)
                ))),
                None => Ok(Self::Parquet),
            },
            "csv" => CsvOptions::from_request(request).map(Self::Csv),
            "json" => JsonOptions::from_request(request).map(Self::Json),
            "delta" => Err(CatalogError::Files(
                "read_delta: Delta Lake tables can only be read on a server".to_string(),
            )),
            other => Err(CatalogError::Files(format!(
                "cannot read {other} files; read_parquet, read_csv and read_json can"
            ))),
        }
    }

    fn properties(&self) -> Vec<(String, String)> {
        let mut out = vec![(FORMAT_PROPERTY.to_string(), self.name().to_string())];
        if let Self::Csv(csv) = self {
            out.push((CSV_HEADER_PROPERTY.to_string(), csv.header.to_string()));
            out.push((
                CSV_DELIMITER_PROPERTY.to_string(),
                char::from(csv.delimiter).to_string(),
            ));
            out.push((
                CSV_QUOTE_PROPERTY.to_string(),
                char::from(csv.quote).to_string(),
            ));
            if let Some(escape) = csv.escape {
                out.push((
                    CSV_ESCAPE_PROPERTY.to_string(),
                    char::from(escape).to_string(),
                ));
            }
        }
        out
    }

    fn from_properties(properties: &HashMap<String, String>) -> Option<Self> {
        match properties.get(FORMAT_PROPERTY)?.as_str() {
            "parquet" => Some(Self::Parquet),
            "csv" => {
                let byte = |key: &str| properties.get(key).and_then(|v| single_byte(v));
                Some(Self::Csv(CsvOptions {
                    header: properties.get(CSV_HEADER_PROPERTY)? == "true",
                    delimiter: byte(CSV_DELIMITER_PROPERTY)?,
                    quote: byte(CSV_QUOTE_PROPERTY)?,
                    escape: byte(CSV_ESCAPE_PROPERTY),
                    sample_rows: 0,
                    // Already in the planned columns.
                    types: Vec::new(),
                }))
            }
            "json" => Some(Self::Json(JsonOptions { sample_rows: 0 })),
            _ => None,
        }
    }
}

/// How CSV files are parsed: `read_csv(path, header => true, delim => ',',
/// quote => '"', escape => '\\', sample_size => 20480, types => 'code VARCHAR')`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvOptions {
    /// The first line names the columns (default `true`); without one the
    /// columns are `column_1`, `column_2`, ...
    pub header: bool,
    /// The field separator (`delim` or `sep`; default `,`).
    pub delimiter: u8,
    /// The quote character (default `"`).
    pub quote: u8,
    /// The escape character inside quotes (default: none; a quote is
    /// escaped by doubling it).
    pub escape: Option<u8>,
    /// Rows of the first file the column types are inferred from
    /// (`sample_size`; default 20480). Only used while planning.
    pub sample_rows: usize,
    /// The types of these columns, instead of the inferred ones (`types`).
    /// Names match ignoring case. Only used while planning.
    pub types: Vec<(String, DataType)>,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            header: true,
            delimiter: b',',
            quote: b'"',
            escape: None,
            sample_rows: 20_480,
            types: Vec::new(),
        }
    }
}

impl CsvOptions {
    fn from_request(request: &FileScanRequest) -> Result<Self, CatalogError> {
        let name = request_name(request);
        let invalid = |option: &str, value: &str, expected: &str| {
            CatalogError::Files(format!(
                "{name}: option {option} must be {expected}, got '{value}'"
            ))
        };
        let mut options = Self::default();
        for (option, value) in &request.options {
            match option.as_str() {
                "header" => {
                    options.header = match value.to_ascii_lowercase().as_str() {
                        "true" => true,
                        "false" => false,
                        _ => return Err(invalid(option, value, "true or false")),
                    }
                }
                "delim" | "sep" | "delimiter" => {
                    options.delimiter =
                        single_byte(value).ok_or_else(|| invalid(option, value, "one character"))?
                }
                "quote" => {
                    options.quote =
                        single_byte(value).ok_or_else(|| invalid(option, value, "one character"))?
                }
                "escape" => {
                    options.escape = Some(
                        single_byte(value)
                            .ok_or_else(|| invalid(option, value, "one character"))?,
                    )
                }
                "sample_size" => {
                    options.sample_rows = value
                        .parse::<usize>()
                        .ok()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| invalid(option, value, "a positive number of rows"))?
                }
                "types" => {
                    let failed = |e: String| {
                        CatalogError::Files(format!(
                            "{name}: option types must be a list such as \
                             'code VARCHAR, price DECIMAL(10,2)': {e}"
                        ))
                    };
                    options.types = arneb_sql_parser::parse_column_types(value)
                        .map_err(|e| failed(e.to_string()))?;
                    if let Some((column, other)) =
                        options.types.iter().find(|(_, t)| !read_from_csv(t))
                    {
                        return Err(failed(format!(
                            "column {column} cannot be read as {}",
                            other.sql_name()
                        )));
                    }
                }
                _ => {
                    return Err(CatalogError::Files(format!(
                        "{name}: unknown option {option}; read_csv takes header, delim (sep), \
                         quote, escape, sample_size, types and union_by_name"
                    )))
                }
            }
        }
        Ok(options)
    }

    fn format(&self) -> arrow_csv::reader::Format {
        let format = arrow_csv::reader::Format::default()
            .with_header(self.header)
            .with_delimiter(self.delimiter)
            .with_quote(self.quote);
        match self.escape {
            Some(escape) => format.with_escape(escape),
            None => format,
        }
    }
}

/// Whether the CSV decoder reads values of `data_type`.
fn read_from_csv(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128 { .. }
            | DataType::Utf8
            | DataType::Date32
            | DataType::Timestamp { .. }
    )
}

/// How newline-delimited JSON files are read: `read_json(path,
/// sample_size => 20480)`. Each line is one object; keys name the columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonOptions {
    /// Objects of the first file the column types are inferred from
    /// (`sample_size`; default 20480). Only used while planning.
    pub sample_rows: usize,
}

impl Default for JsonOptions {
    fn default() -> Self {
        Self {
            sample_rows: 20_480,
        }
    }
}

impl JsonOptions {
    fn from_request(request: &FileScanRequest) -> Result<Self, CatalogError> {
        let name = request_name(request);
        let mut options = Self::default();
        for (option, value) in &request.options {
            match option.as_str() {
                "sample_size" => {
                    options.sample_rows = value
                        .parse::<usize>()
                        .ok()
                        .filter(|n| *n > 0)
                        .ok_or_else(|| {
                            CatalogError::Files(format!(
                                "{name}: option {option} must be a positive number of rows, \
                                 got '{value}'"
                            ))
                        })?
                }
                _ => {
                    return Err(CatalogError::Files(format!(
                        "{name}: unknown option {option}; read_json takes sample_size"
                    )))
                }
            }
        }
        Ok(options)
    }
}

/// `value` as one ASCII byte; `\t` is a tab.
fn single_byte(value: &str) -> Option<u8> {
    match value {
        "\\t" => Some(b'\t'),
        _ => match value.as_bytes() {
            [byte] if byte.is_ascii() => Some(*byte),
            _ => None,
        },
    }
}

/// The format a request reads: the table function's, else the path's
/// extension.
fn requested_format(request: &FileScanRequest) -> Result<FilesFormat, CatalogError> {
    let named = match &request.format {
        Some(format) => format.clone(),
        None => {
            let last = request.path.rsplit('/').next().unwrap_or(&request.path);
            let extension = last
                .rsplit_once('.')
                .map(|(_, e)| e.to_ascii_lowercase())
                .unwrap_or_default();
            match extension.as_str() {
                "parquet" | "parq" => "parquet".to_string(),
                "csv" | "tsv" => "csv".to_string(),
                "json" | "jsonl" | "ndjson" => "json".to_string(),
                _ => {
                    return Err(CatalogError::Files(format!(
                        "cannot tell the format of '{}' from its extension: use \
                         read_parquet('{}') (or read_csv / read_json)",
                        request.path, request.path
                    )))
                }
            }
        }
    };
    FilesFormat::with_options(&named, request)
}

/// Decides whether a statement may `read` or `write` (the second argument)
/// the file at a path, taken literally. Answers with where the path leads
/// ([`StorageUri::follow_symlinks`]): that is opened, not the path, so what
/// is opened is what was allowed. An error refuses the whole statement.
pub type FileCheck = Arc<dyn Fn(&str, &str) -> Result<StorageUri, CatalogError> + Send + Sync>;

/// Resolves file scans on the planning node.
pub struct FilesResolver {
    storage: Arc<StorageRegistry>,
    check: Option<FileCheck>,
}

impl std::fmt::Debug for FilesResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilesResolver")
            .field("check", &self.check.is_some())
            .finish_non_exhaustive()
    }
}

impl FilesResolver {
    /// A resolver that reads files through `storage`.
    pub fn new(storage: Arc<StorageRegistry>) -> Self {
        Self {
            storage,
            check: None,
        }
    }

    /// Runs `check` on the path of every scan and `COPY ... TO`, before
    /// anything is looked for there, and on every file a wildcard matches,
    /// so a match reached through a symlinked file or directory is checked
    /// like a named file.
    pub fn with_file_check(mut self, check: FileCheck) -> Self {
        self.check = Some(check);
        self
    }
}

#[async_trait]
impl FileResolver for FilesResolver {
    async fn resolve(
        &self,
        request: &FileScanRequest,
    ) -> Result<(TableReference, Arc<dyn TableProvider>), CatalogError> {
        if let Some(check) = &self.check {
            check(&request.path, "read")?;
            // The directory its wildcards search may be refused even if a
            // symlink with the name of the whole path leads to a file that
            // is allowed.
            if let Some((directory, _)) = split_wildcards(&request.path) {
                check(&absolute(directory), "read")?;
            }
        }
        let (union_by_name, rest) = split_union_option(request)?;
        let format = requested_format(&rest)?;
        if union_by_name {
            if let FilesFormat::Csv(CsvOptions { header: false, .. }) = format {
                return Err(CatalogError::Files(format!(
                    "{}: union_by_name needs header => true: without a header the \
                     columns have no names to match",
                    request_name(request)
                )));
            }
        }
        let mut files = list_files(&self.storage, &request.path).await?;
        if let Some(check) = &self.check {
            for file in &mut files {
                let allowed = check(&file.name, "read")?;
                file.uri = file_uri(&allowed, &allowed.object_path());
            }
        }
        let mut table = match &format {
            FilesFormat::Parquet => {
                parquet_table(&self.storage, &request.path, files, union_by_name).await?
            }
            FilesFormat::Csv(options) => {
                csv_table(&self.storage, options, files, union_by_name).await?
            }
            FilesFormat::Json(options) => {
                json_table(&self.storage, options, files, union_by_name).await?
            }
        };
        // JSON is always read by key, so only its columns depend on the
        // option, not how a file is scanned.
        table.union_by_name = union_by_name && !matches!(format, FilesFormat::Json(_));
        // The options are part of the name, so two reads of one path with
        // different options are two scans.
        let table_name = if request.options.is_empty() {
            request.path.clone()
        } else {
            let options: Vec<String> = request
                .options
                .iter()
                .map(|(option, value)| format!("{option}={value}"))
                .collect();
            format!("{} ({})", request.path, options.join(", "))
        };
        let reference = TableReference {
            catalog: Some(FILES_CATALOG.to_string()),
            schema: Some(format.name().to_string()),
            table: table_name,
        };
        Ok((reference, Arc::new(table)))
    }

    async fn create(
        &self,
        request: &arneb_catalog::FileWriteRequest,
    ) -> Result<Box<dyn arneb_catalog::FileSink>, CatalogError> {
        crate::copy::create(&self.storage, request, self.check.as_ref())
    }
}

/// The request without its `union_by_name` option, and that option's value
/// (default `false`). Every format takes it.
fn split_union_option(request: &FileScanRequest) -> Result<(bool, FileScanRequest), CatalogError> {
    let mut union_by_name = false;
    let mut rest = FileScanRequest {
        options: Vec::with_capacity(request.options.len()),
        ..request.clone()
    };
    for (option, value) in &request.options {
        if option != "union_by_name" {
            rest.options.push((option.clone(), value.clone()));
            continue;
        }
        union_by_name = match value.to_ascii_lowercase().as_str() {
            "true" => true,
            "false" => false,
            _ => {
                return Err(CatalogError::Files(format!(
                    "{}: option union_by_name must be true or false, got '{value}'",
                    request_name(request)
                )))
            }
        };
    }
    Ok((union_by_name, rest))
}

/// How [`merge_columns`] matches and combines columns.
#[derive(Clone, Copy)]
struct MergeRules {
    /// Match names ignoring case, as the planner resolves them (Parquet,
    /// CSV). JSON keys are matched exactly: the decoder reads them so.
    fold_case: bool,
    /// Types with no wider common type read as VARCHAR instead of failing
    /// (JSON, whose decoder reads any scalar as text).
    text_fallback: bool,
}

/// Whether two column names are the same name under `rules`.
fn same_name(a: &str, b: &str, rules: MergeRules) -> bool {
    if rules.fold_case {
        a.to_lowercase() == b.to_lowercase()
    } else {
        a == b
    }
}

/// The columns of every file merged by name: the first file's columns in
/// order (with the first spelling of each name), then each column a later
/// file adds, in the order it first appears. A column some file lacks, or
/// that is nullable in any file, is nullable. A column with no values in a
/// file (type NULL) takes the other files' type, and one with no values in
/// any file is VARCHAR. A name with different types in two files takes the
/// wider numeric type (integers widen, and integers with floats become
/// DOUBLE); other differences are VARCHAR with `text_fallback`, and an
/// error naming both files otherwise.
fn merge_columns(
    files: &[(&str, Vec<ColumnInfo>)],
    rules: MergeRules,
) -> Result<Vec<ColumnInfo>, CatalogError> {
    let mut merged: Vec<ColumnInfo> = Vec::new();
    let mut origin: Vec<&str> = Vec::new();
    for (file_idx, (uri, columns)) in files.iter().enumerate() {
        for (i, column) in columns.iter().enumerate() {
            if let Some(twin) = columns[..i]
                .iter()
                .find(|c| same_name(&c.name, &column.name, rules))
            {
                return Err(CatalogError::Files(format!(
                    "union_by_name: {uri} has both {} and {}, which match one column name",
                    twin.name, column.name
                )));
            }
        }
        for column in columns {
            match merged
                .iter()
                .position(|c| same_name(&c.name, &column.name, rules))
            {
                Some(i) => {
                    let widened = wider_type(&merged[i].data_type, &column.data_type)
                        .or_else(|| rules.text_fallback.then_some(DataType::Utf8))
                        .ok_or_else(|| {
                            CatalogError::Files(format!(
                                "union_by_name: column {} is {} in {} but {} in {uri}",
                                column.name, merged[i].data_type, origin[i], column.data_type
                            ))
                        })?;
                    merged[i].data_type = widened;
                    merged[i].nullable |= column.nullable;
                }
                None => {
                    merged.push(ColumnInfo {
                        nullable: column.nullable || file_idx > 0,
                        ..column.clone()
                    });
                    origin.push(uri);
                }
            }
        }
        // A column of the union this file lacks reads as NULL here.
        for c in merged.iter_mut() {
            if !columns.iter().any(|f| same_name(&f.name, &c.name, rules)) {
                c.nullable = true;
            }
        }
    }
    for c in merged.iter_mut() {
        if c.data_type == DataType::Null {
            c.data_type = DataType::Utf8;
        }
    }
    Ok(merged)
}

/// The type both `a` and `b` read as without loss of range, if any.
fn wider_type(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    fn int_rank(t: &DataType) -> Option<u8> {
        match t {
            Int8 => Some(1),
            Int16 => Some(2),
            Int32 => Some(3),
            Int64 => Some(4),
            _ => None,
        }
    }
    if a == b {
        return Some(a.clone());
    }
    match (a, b) {
        // No values in one file: the other file's type.
        (Null, other) | (other, Null) => Some(other.clone()),
        _ if int_rank(a).is_some() && int_rank(b).is_some() => Some(if int_rank(a) > int_rank(b) {
            a.clone()
        } else {
            b.clone()
        }),
        (Float32 | Float64, Float32 | Float64) => Some(Float64),
        _ if (int_rank(a).is_some() && matches!(b, Float32 | Float64))
            || (int_rank(b).is_some() && matches!(a, Float32 | Float64)) =>
        {
            Some(Float64)
        }
        _ => None,
    }
}

fn request_name(request: &FileScanRequest) -> String {
    match &request.format {
        Some(format) => format!("read_{format}"),
        None => format!("'{}'", request.path),
    }
}

/// A file found for a scan: its URI, its path as the statement wrote it
/// (for errors) and its size.
#[derive(Debug, Clone)]
struct FoundFile {
    uri: String,
    name: String,
    size: u64,
}

/// The files `path` names: the file itself, or every file its wildcards
/// match, in path order. Relative local paths are taken from the current
/// directory.
async fn list_files(storage: &StorageRegistry, path: &str) -> Result<Vec<FoundFile>, CatalogError> {
    let Some((directory, pattern)) = split_wildcards(path) else {
        let uri = StorageUri::parse(path).map_err(files_error)?;
        let store = storage.get_store(&uri).map_err(files_error)?;
        let meta = store
            .head(&uri.object_path())
            .await
            .map_err(|e| CatalogError::Files(format!("cannot read '{path}': {e}")))?;
        return Ok(vec![FoundFile {
            uri: file_uri(&uri, &meta.location),
            name: path.to_string(),
            size: meta.size,
        }]);
    };
    let uri = StorageUri::parse(&absolute(directory))
        .map_err(|e| CatalogError::Files(format!("cannot list '{path}': {e}")))?;
    if uri.is_drive() {
        return Err(CatalogError::Files(format!(
            "cannot list '{path}': a wildcard cannot follow a drive: put the files in a \
             directory, or name each of them"
        )));
    }
    let pattern = clean_pattern(&uri.scheme, pattern)
        .map_err(|e| CatalogError::Files(format!("cannot list '{path}': {e}")))?;
    let store = storage.get_store(&uri).map_err(files_error)?;
    let prefix = uri.object_path();
    // On Windows a match is named `C:/dir/file`, however the path was written.
    let directory = match uri.scheme {
        StorageScheme::Local if cfg!(windows) => split_uri(directory).2.replace('\\', "/"),
        _ => directory.to_string(),
    };
    let listed: Vec<object_store::ObjectMeta> = store
        .list(Some(&prefix))
        .try_collect()
        .await
        .map_err(|e| CatalogError::Files(format!("cannot list '{path}': {e}")))?;
    let mut found: Vec<FoundFile> = listed
        .iter()
        .filter_map(|meta| {
            // Only what is under the directory is matched: its own path is
            // literal, and may hold the characters of a wildcard.
            let location = meta.location.as_ref();
            let under = match prefix.as_ref() {
                "" => location,
                prefix => location.strip_prefix(prefix)?.strip_prefix('/')?,
            };
            glob_matches(&pattern, under).then(|| FoundFile {
                uri: file_uri(&uri, &meta.location),
                name: format!("{directory}{under}"),
                size: meta.size,
            })
        })
        .collect();
    if found.is_empty() {
        return Err(CatalogError::Files(format!("no files match '{path}'")));
    }
    found.sort_by(|a, b| a.uri.cmp(&b.uri));
    Ok(found)
}

/// Splits `path` before its first name with a wildcard: the directory to
/// search, with its `/` (nothing for the current directory), and the pattern
/// for what is under it. `None` when `path` has no wildcard.
fn split_wildcards(path: &str) -> Option<(&str, &str)> {
    let (scheme, _, within) = split_uri(path);
    let wildcard = within.find(['*', '?', '['])?;
    let start = within[..wildcard]
        .rfind(|c| scheme.separates(c))
        .map_or(0, |slash| slash + 1);
    Some(path.split_at(path.len() - within.len() + start))
}

/// `pattern` as listed files are named: without the empty segments, and in a
/// local path the `.` segments, before its last name.
fn clean_pattern(scheme: &StorageScheme, pattern: &str) -> Result<String, &'static str> {
    let mut segments: Vec<&str> = pattern.split(|c| scheme.separates(c)).collect();
    if segments.contains(&"..") {
        return Err("'..' cannot follow a wildcard");
    }
    let file = segments.pop();
    segments.retain(|s| !s.is_empty() && (*s != "." || *scheme != StorageScheme::Local));
    segments.extend(file);
    Ok(segments.join("/"))
}

/// `path` with a relative local path made absolute against the current
/// directory, which an empty path is; URIs and absolute paths are unchanged.
fn absolute(path: &str) -> String {
    let first = Path::new(path).components().next();
    if path.contains("://") || matches!(first, Some(Component::Prefix(_) | Component::RootDir)) {
        return path.to_string();
    }
    match std::env::current_dir() {
        Ok(dir) => format!("{}/{path}", dir.display()),
        Err(_) => path.to_string(),
    }
}

/// The URI of `location` in the store `uri` points into.
pub fn file_uri(uri: &StorageUri, location: &ObjectPath) -> String {
    match uri.scheme {
        StorageScheme::Local => local_path(location),
        StorageScheme::S3 => format!("s3://{}/{location}", uri.bucket),
        StorageScheme::Gcs => format!("gs://{}/{location}", uri.bucket),
        StorageScheme::Azure => format!("az://{}/{location}", uri.bucket),
    }
}

/// Whether `path` matches the glob `pattern`: `*` matches within one path
/// segment, `?` one character in a segment, `[abc]` / `[a-z]` one character
/// of a set (`[!abc]` or `[^abc]` one character outside it), and a `**`
/// segment any number of segments.
///
/// Both levels match by dynamic programming, so the time is the product of
/// the pattern and path lengths however many wildcards the pattern has.
fn glob_matches(pattern: &str, path: &str) -> bool {
    let pattern: Vec<GlobSegment> = pattern.split('/').map(GlobSegment::parse).collect();
    let path: Vec<Vec<char>> = path.split('/').map(|s| s.chars().collect()).collect();
    // matched[j]: pattern[..i] matches path[..j].
    let mut matched = vec![false; path.len() + 1];
    matched[0] = true;
    for segment in &pattern {
        let mut next = vec![false; path.len() + 1];
        match segment {
            GlobSegment::AnyDepth => {
                let mut reachable = false;
                for j in 0..=path.len() {
                    reachable |= matched[j];
                    next[j] = reachable;
                }
            }
            GlobSegment::Name(tokens) => {
                for j in 1..=path.len() {
                    next[j] = matched[j - 1] && tokens_match(tokens, &path[j - 1]);
                }
            }
        }
        matched = next;
    }
    matched[path.len()]
}

enum GlobSegment {
    /// `**`: any number of segments, including none.
    AnyDepth,
    Name(Vec<GlobToken>),
}

enum GlobToken {
    Char(char),
    /// `?`
    AnyChar,
    /// `*`
    AnyRun,
    /// `[...]`: inclusive character ranges (a single character is `(c, c)`).
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
}

impl GlobSegment {
    fn parse(segment: &str) -> Self {
        if segment == "**" {
            return Self::AnyDepth;
        }
        let chars: Vec<char> = segment.chars().collect();
        let mut tokens = Vec::with_capacity(chars.len());
        let mut i = 0;
        while i < chars.len() {
            match chars[i] {
                '*' => tokens.push(GlobToken::AnyRun),
                '?' => tokens.push(GlobToken::AnyChar),
                '[' => match parse_class(&chars[i + 1..]) {
                    Some((token, used)) => {
                        tokens.push(token);
                        i += used;
                    }
                    // No closing bracket: a literal `[`.
                    None => tokens.push(GlobToken::Char('[')),
                },
                c => tokens.push(GlobToken::Char(c)),
            }
            i += 1;
        }
        Self::Name(tokens)
    }
}

/// Parse the class after a `[`. Returns the token and how many characters it
/// used, including the closing `]`. A `]` right after `[` or `[!` is a member,
/// and so is a `-` at either end.
fn parse_class(chars: &[char]) -> Option<(GlobToken, usize)> {
    let mut i = 0;
    let negated = matches!(chars.first(), Some('!' | '^'));
    if negated {
        i += 1;
    }
    let first = i;
    let mut ranges = Vec::new();
    loop {
        let c = *chars.get(i)?;
        if c == ']' && i > first {
            return Some((GlobToken::Class { negated, ranges }, i + 1));
        }
        match (chars.get(i + 1), chars.get(i + 2)) {
            (Some('-'), Some(&end)) if end != ']' => {
                ranges.push((c, end));
                i += 3;
            }
            _ => {
                ranges.push((c, c));
                i += 1;
            }
        }
    }
}

fn tokens_match(tokens: &[GlobToken], name: &[char]) -> bool {
    // matched[j]: tokens[..i] match name[..j].
    let mut matched = vec![false; name.len() + 1];
    matched[0] = true;
    for token in tokens {
        let mut next = vec![false; name.len() + 1];
        if let GlobToken::AnyRun = token {
            let mut reachable = false;
            for j in 0..=name.len() {
                reachable |= matched[j];
                next[j] = reachable;
            }
        } else {
            for j in 1..=name.len() {
                let c = name[j - 1];
                next[j] = matched[j - 1]
                    && match token {
                        GlobToken::Char(p) => *p == c,
                        GlobToken::AnyChar => true,
                        GlobToken::Class { negated, ranges } => {
                            ranges.iter().any(|&(lo, hi)| (lo..=hi).contains(&c)) != *negated
                        }
                        GlobToken::AnyRun => unreachable!("handled above"),
                    };
            }
        }
        matched = next;
    }
    matched[name.len()]
}

fn files_error(e: ConnectorError) -> CatalogError {
    CatalogError::Files(e.to_string())
}

/// The table over Parquet `files`: their common schema and summed row
/// counts and sizes. Every file must have the same columns.
async fn parquet_table(
    storage: &StorageRegistry,
    path: &str,
    files: Vec<FoundFile>,
    union_by_name: bool,
) -> Result<FilesTable, CatalogError> {
    let opened = files
        .iter()
        .map(|file| ScanFile::open(storage, &file.uri, &file.name).map_err(files_error))
        .collect::<Result<Vec<_>, _>>()?;
    let mut footers: Vec<(Vec<ColumnInfo>, u64)> = Vec::with_capacity(opened.len());
    for chunk in opened.chunks(FOOTER_CONCURRENCY) {
        let reads: Vec<BoxFuture<'static, FooterResult>> = chunk
            .iter()
            .cloned()
            .map(|file| parquet_footer(file).boxed())
            .collect();
        footers.extend(futures::future::try_join_all(reads).await?);
    }
    let mut schema = if union_by_name {
        let per_file: Vec<(&str, Vec<ColumnInfo>)> = files
            .iter()
            .zip(&footers)
            .map(|(f, (columns, _))| (f.name.as_str(), columns.clone()))
            .collect();
        merge_columns(
            &per_file,
            MergeRules {
                fold_case: true,
                text_fallback: false,
            },
        )?
    } else {
        footers[0].0.clone()
    };
    if let Some((i, (other, _))) = footers
        .iter()
        .enumerate()
        .find(|(_, (s, _))| !union_by_name && !same_columns(s, &schema))
    {
        return Err(CatalogError::Files(format!(
            "the files '{path}' matches do not share one schema: {} has ({}), {} has ({}); \
             union_by_name => true reads them by column name",
            files[0].name,
            describe(&schema),
            files[i].name,
            describe(other)
        )));
    }
    if !union_by_name {
        // A file may declare a column NOT NULL only because its own rows
        // have no NULL, so one file that allows NULL makes it nullable.
        for (columns, _) in &footers {
            for (column, other) in schema.iter_mut().zip(columns) {
                column.nullable |= other.nullable;
            }
        }
    }
    Ok(FilesTable {
        schema,
        format: FilesFormat::Parquet,
        union_by_name,
        row_count: Some(footers.iter().map(|(_, rows)| rows).sum()),
        files,
    })
}

type FooterResult = Result<(Vec<ColumnInfo>, u64), CatalogError>;

/// A Parquet file's columns and row count, from its footer.
async fn parquet_footer(file: ScanFile) -> FooterResult {
    let builder = parquet_scan::open_named_parquet_builder(&file.store, &file.path, &file.name)
        .await
        .map_err(|e| CatalogError::Files(e.to_string()))?;
    let schema = crate::file::parquet_columns(builder.schema());
    let rows: i64 = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .sum();
    Ok((schema, rows.max(0) as u64))
}

/// Same names and types; nullability may differ between files.
fn same_columns(a: &[ColumnInfo], b: &[ColumnInfo]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| x.name == y.name && x.data_type == y.data_type)
}

fn describe(columns: &[ColumnInfo]) -> String {
    columns
        .iter()
        .map(|c| format!("{} {}", c.name, c.data_type))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The store holding `uri` and the file's path in it.
fn open(
    storage: &StorageRegistry,
    uri: &str,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath), ConnectorError> {
    let parsed = StorageUri::parse(uri)?;
    Ok((storage.get_store(&parsed)?, parsed.object_path()))
}

/// Files resolved for one scan.
#[derive(Debug)]
struct FilesTable {
    schema: Vec<ColumnInfo>,
    format: FilesFormat,
    /// Each file's columns are matched to the table's by name.
    union_by_name: bool,
    files: Vec<FoundFile>,
    /// Known for Parquet (from the footers), not for CSV.
    row_count: Option<u64>,
}

impl TableProvider for FilesTable {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn properties(&self) -> HashMap<String, String> {
        let uris: Vec<String> = self.files.iter().map(|f| f.uri.clone()).collect();
        let names: Vec<String> = self.files.iter().map(|f| f.name.clone()).collect();
        let mut properties = HashMap::from([
            (PATHS_PROPERTY.to_string(), encode_paths(&uris)),
            (
                parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
                parquet_scan::local_scan_parallelism().to_string(),
            ),
        ]);
        properties.extend(self.format.properties());
        if matches!(self.format, FilesFormat::Parquet) {
            let sizes: Vec<u64> = self.files.iter().map(|f| f.size).collect();
            let sizes = serde_json::to_string(&sizes).expect("numbers serialize to JSON");
            properties.insert(SIZES_PROPERTY.to_string(), sizes);
        }
        if names != uris {
            properties.insert(NAMES_PROPERTY.to_string(), encode_paths(&names));
        }
        if self.union_by_name {
            properties.insert(UNION_PROPERTY.to_string(), "true".to_string());
        }
        properties
    }

    fn statistics(&self) -> Option<TableStatistics> {
        Some(TableStatistics {
            row_count: self.row_count,
            size_bytes: Some(self.files.iter().map(|f| f.size).sum()),
            columns: Default::default(),
        })
    }

    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}

/// Builds the data source of a file scan, on any node, from the files its
/// planned properties list.
pub struct FilesConnectorFactory {
    storage: Arc<StorageRegistry>,
}

impl FilesConnectorFactory {
    /// A factory that reads files through `storage`.
    pub fn new(storage: Arc<StorageRegistry>) -> Self {
        Self { storage }
    }
}

impl fmt::Debug for FilesConnectorFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilesConnectorFactory").finish()
    }
}

#[async_trait]
impl ConnectorFactory for FilesConnectorFactory {
    fn name(&self) -> &str {
        FILES_CATALOG
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let missing = |what: &str| {
            ConnectorError::ReadError(format!("file scan {table} has no {what} property"))
        };
        let format =
            FilesFormat::from_properties(properties).ok_or_else(|| missing(FORMAT_PROPERTY))?;
        let decode = |property: &str| -> Result<Option<Vec<String>>, ConnectorError> {
            let Some(paths) = properties.get(property) else {
                return Ok(None);
            };
            serde_json::from_str(paths).map(Some).map_err(|e| {
                ConnectorError::ReadError(format!(
                    "file scan {table}: {property} is not a JSON array of paths: {e}"
                ))
            })
        };
        let uris = decode(PATHS_PROPERTY)?.ok_or_else(|| missing(PATHS_PROPERTY))?;
        let names = decode(NAMES_PROPERTY)?.unwrap_or_default();
        let files = uris
            .iter()
            .enumerate()
            .map(|(i, uri)| ScanFile::open(&self.storage, uri, names.get(i).unwrap_or(uri)))
            .collect::<Result<Vec<_>, _>>()?;
        let union_by_name = properties.get(UNION_PROPERTY).is_some_and(|v| v == "true");
        match format {
            FilesFormat::Parquet => {
                let target = parquet_scan::scan_parallelism(properties);
                let sizes: Option<Vec<u64>> = match properties.get(SIZES_PROPERTY) {
                    Some(sizes) => Some(serde_json::from_str(sizes).map_err(|e| {
                        ConnectorError::ReadError(format!(
                            "file scan {table}: {SIZES_PROPERTY} is not a JSON array of sizes: {e}"
                        ))
                    })?),
                    None => None,
                };
                let splits = match sizes {
                    Some(sizes) if sizes.len() == files.len() => {
                        FileSplits::by_size(&sizes, target)
                    }
                    _ => FileSplits::even(files.len(), target),
                };
                Ok(Arc::new(ParquetFilesDataSource {
                    schema: schema.to_vec(),
                    files,
                    splits,
                    union_by_name,
                }))
            }
            format @ (FilesFormat::Csv(_) | FilesFormat::Json(_)) => {
                Ok(Arc::new(TextFilesDataSource {
                    schema: schema.to_vec(),
                    files,
                    format,
                    union_by_name,
                }))
            }
        }
    }
}

/// A file a scan reads, and what errors call it.
#[derive(Clone)]
struct ScanFile {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    name: String,
}

impl ScanFile {
    fn open(storage: &StorageRegistry, uri: &str, name: &str) -> Result<Self, ConnectorError> {
        let (store, path) = open(storage, uri)?;
        let name = name.to_string();
        Ok(Self { store, path, name })
    }
}

/// Reads Parquet files with one schema, each as one or more
/// partitions.
struct ParquetFilesDataSource {
    schema: Vec<ColumnInfo>,
    files: Vec<ScanFile>,
    splits: FileSplits,
    /// Match each file's columns to the table's by name.
    union_by_name: bool,
}

impl fmt::Debug for ParquetFilesDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetFilesDataSource")
            .field("files", &self.files.len())
            .field("partitions", &self.splits.partition_count())
            .finish()
    }
}

#[async_trait]
impl DataSource for ParquetFilesDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.splits.partition_count()
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let full_schema = arneb_execution::column_info_to_arrow_schema(&self.schema);
        let output_schema = match &ctx.projection {
            Some(projection) => Arc::new(full_schema.project(projection).map_err(|e| {
                ExecutionError::InvalidOperation(format!("file scan projection: {e}"))
            })?),
            None => full_schema,
        };
        if self.files.is_empty() {
            return Ok(stream_from_batches(output_schema, vec![]));
        }
        let at = self.splits.locate("ParquetFilesDataSource", partition)?;
        let ScanFile { store, path, name } = &self.files[at.file];
        let builder = parquet_scan::open_named_parquet_builder(store, path, name).await?;
        if self.union_by_name {
            return self
                .scan_by_name(ctx, builder, name, output_schema, at)
                .await;
        }
        // The file has the table's columns, but a table can say `LargeUtf8`
        // or `Decimal64` for one that is read as `Utf8` or `Decimal128`: a
        // database on disk keeps the types it was created with. Such a
        // column is cast, and filters on it stay above the scan.
        let file_schema = builder.schema().clone();
        parquet_scan::check_columns_read(&file_schema, name, ctx, self.schema.len(), &Some)?;
        let same_type = |i: usize| -> Option<usize> {
            let file = parquet_scan::sql_type(file_schema.fields().get(i)?.data_type());
            let file = DataType::try_from(file).ok()?;
            (file == self.schema.get(i)?.data_type).then_some(i)
        };
        let casts = (0..self.schema.len()).any(|i| same_type(i).is_none());
        let (filters, domains): (Cow<[PlanExpr]>, Cow<[DynamicFilterDomain]>) = if casts {
            let filters = ctx
                .filters
                .iter()
                .filter_map(|f| remap_filter(f, &same_type));
            let domains = ctx
                .dynamic_filter_domains
                .iter()
                .filter(|d| same_type(d.column_index).is_some());
            (filters.collect(), domains.cloned().collect())
        } else {
            (
                Cow::from(&ctx.filters),
                Cow::from(&ctx.dynamic_filter_domains),
            )
        };
        let buffer_bytes = parquet_scan::split_buffer_bytes(
            builder.metadata(),
            ctx.projection.as_deref(),
            at.split,
            at.splits,
        ) + crate::parquet_pushdown::row_filter_set_bytes(&filters);
        let stream = parquet_scan::build_split_stream(
            builder,
            name,
            &filters,
            &domains,
            ctx.projection.as_deref(),
            ctx.batch_size,
            at.split,
            at.splits,
        )?;
        let schema = output_schema.clone();
        let file = name.clone();
        let sources: Vec<ColumnSource> =
            (0..schema.fields().len()).map(ColumnSource::File).collect();
        let stream = ParquetBatchStream::new(output_schema, stream, name.clone()).with_adapter(
            Box::new(move |batch| {
                if casts {
                    adapt_batch(&schema, &sources, &file, batch)
                } else {
                    allow_nulls_of(&schema, batch)
                }
            }),
        );
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}

/// `batch` with each column that is nullable in `table` declared nullable.
/// A batch carries its own file's declaration, and an operator that combines
/// batches gives the result the first one's schema.
fn allow_nulls_of(
    table: &arrow::datatypes::Schema,
    batch: arrow::array::RecordBatch,
) -> Result<arrow::array::RecordBatch, arneb_common::error::ArnebError> {
    let schema = batch.schema();
    let raised = |(file, table): (&arrow::datatypes::FieldRef, &arrow::datatypes::FieldRef)| {
        table.is_nullable() && !file.is_nullable()
    };
    if !schema.fields().iter().zip(table.fields()).any(raised) {
        return Ok(batch);
    }
    let fields: Vec<arrow::datatypes::FieldRef> = schema
        .fields()
        .iter()
        .zip(table.fields())
        .map(|pair| {
            if raised(pair) {
                Arc::new(pair.0.as_ref().clone().with_nullable(true))
            } else {
                Arc::clone(pair.0)
            }
        })
        .collect();
    let schema = arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone());
    batch
        .with_schema(Arc::new(schema))
        .map_err(|e| ExecutionError::from(e).into())
}

impl ParquetFilesDataSource {
    /// One split of a file whose columns are matched to the table's by
    /// name: the file columns the projection needs are read, cast to the
    /// table's (possibly wider) types, and a column the file lacks is NULL.
    /// Filters are pushed only on columns whose file type is the table's.
    async fn scan_by_name(
        &self,
        ctx: &ScanContext,
        builder: parquet::arrow::ParquetRecordBatchStreamBuilder<parquet_scan::ParquetObjectReader>,
        name: &str,
        output_schema: arrow::datatypes::SchemaRef,
        at: FileSplit,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let file_schema = builder.schema().clone();
        let projection: Vec<usize> = match &ctx.projection {
            Some(p) => p.clone(),
            None => (0..self.schema.len()).collect(),
        };
        // Names match ignoring case, as the columns were merged.
        let file_root_of = |table_idx: usize| {
            let name = self.schema.get(table_idx)?.name.to_lowercase();
            file_schema
                .fields()
                .iter()
                .position(|f| f.name().to_lowercase() == name)
        };
        parquet_scan::check_columns_read(
            &file_schema,
            &name,
            ctx,
            self.schema.len(),
            &file_root_of,
        )?;
        let roots: Vec<usize> = projection
            .iter()
            .filter_map(|&i| file_root_of(i))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let sources: Vec<ColumnSource> = projection
            .iter()
            .map(|&i| match file_root_of(i) {
                Some(root) => ColumnSource::File(roots.binary_search(&root).unwrap_or_default()),
                None => ColumnSource::Null,
            })
            .collect();
        let root_for = |table_idx: usize| -> Option<usize> {
            let root = file_root_of(table_idx)?;
            let target: arrow::datatypes::DataType =
                self.schema.get(table_idx)?.data_type.clone().into();
            (file_schema.field(root).data_type() == &target).then_some(root)
        };
        let filters: Vec<arneb_planner::PlanExpr> = ctx
            .filters
            .iter()
            .filter(|f| literal_types_match(f, &self.schema))
            .filter_map(|f| remap_filter(f, &root_for))
            .collect();
        let buffer_bytes =
            parquet_scan::split_buffer_bytes(builder.metadata(), Some(&roots), at.split, at.splits)
                + crate::parquet_pushdown::row_filter_set_bytes(&filters);
        let stream = parquet_scan::build_split_stream(
            builder,
            &name,
            &filters,
            // Domains are indexed by table column; not applied here.
            &[],
            Some(&roots),
            ctx.batch_size,
            at.split,
            at.splits,
        )?;
        let schema = output_schema.clone();
        let file = name.to_string();
        let stream = ParquetBatchStream::new(output_schema, stream, file.clone()).with_adapter(
            Box::new(move |batch| adapt_batch(&schema, &sources, &file, batch)),
        );
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}

/// How many CSV files are searched for columns of codes such as `01234` when
/// the first one gives the columns. DuckDB looks at as many.
const CSV_SAMPLED_FILES: usize = 10;

/// How much of each of those files after the first is read.
const CSV_CODES_SAMPLE_BYTES: u64 = 1024 * 1024;

/// The table over CSV `files`: the column names and types inferred from
/// up to `sample_rows` rows of the first file. The other files are read
/// with that schema; a row that does not fit fails the query. A number read
/// from a code would only lose its zeros, so the first
/// [`CSV_SAMPLED_FILES`] files decide which columns are codes.
async fn csv_table(
    storage: &StorageRegistry,
    options: &CsvOptions,
    files: Vec<FoundFile>,
    union_by_name: bool,
) -> Result<FilesTable, CatalogError> {
    let first = &files[0];
    let inferred = csv_inferred(storage, options, first).await?;
    if union_by_name {
        // Every file's columns and types, merged by name.
        let mut per_file: Vec<CsvColumns> = vec![inferred];
        for chunk in files[1..].chunks(FOOTER_CONCURRENCY) {
            let reads = chunk
                .iter()
                .map(|file| csv_inferred(storage, options, file));
            per_file.extend(futures::future::try_join_all(reads).await?);
        }
        // A column of codes such as `01234` in one file is text in all of
        // them, also in a file whose values all look like numbers.
        let codes: HashSet<String> = per_file
            .iter()
            .flat_map(|file| &file.codes)
            .map(|name| name.to_lowercase())
            .collect();
        let per_file: Vec<arrow::datatypes::Schema> = per_file
            .into_iter()
            .map(|file| numbers_as_text(&file.schema, |name| codes.contains(&name.to_lowercase())))
            .map(|schema| with_given_types(&schema, &options.types))
            .collect();
        check_given_columns(options, per_file.iter().flat_map(|schema| schema.fields()))?;
        // Merged before an all-empty column turns into text, so it takes
        // the other files' type.
        let columns = per_file
            .iter()
            .zip(&files)
            .map(|(schema, file)| {
                crate::file::arrow_schema_to_column_info(schema)
                    .map(|columns| (file.name.as_str(), columns))
                    .map_err(files_error)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema = merge_columns(
            &columns,
            MergeRules {
                fold_case: true,
                text_fallback: false,
            },
        )?;
        return Ok(FilesTable {
            schema,
            format: FilesFormat::Csv(options.clone()),
            union_by_name: true,
            row_count: None,
            files,
        });
    }
    let mut inferred = inferred.schema;
    if inferred.fields().iter().any(|f| f.data_type().is_numeric()) {
        let others = &files[1..files.len().min(CSV_SAMPLED_FILES)];
        let samples = others
            .iter()
            .map(|file| sample_lines(storage, file, CSV_CODES_SAMPLE_BYTES));
        for sample in futures::future::try_join_all(samples).await? {
            // A sample that is no valid CSV has no say: a query that reads
            // the file fails.
            let columns = infer_csv_columns(&options.format(), &sample, Some(options.sample_rows));
            if let Ok(CsvColumns { codes, .. }) = columns {
                inferred = numbers_as_text(&inferred, |name| codes.iter().any(|c| c == name));
            }
        }
    }
    let inferred = with_given_types(&inferred, &options.types);
    let schema = crate::file::arrow_schema_to_column_info(&null_columns_as_text(&inferred))
        .map_err(files_error)?;
    if schema.is_empty() {
        return Err(CatalogError::Files(format!(
            "'{}' has no columns",
            first.name
        )));
    }
    check_given_columns(options, inferred.fields())?;
    // Every file is decoded by position against the first file's columns,
    // so with headers, every file must name the same columns in the same
    // order.
    if options.header && files.len() > 1 {
        let names: Vec<String> = inferred.fields().iter().map(|f| f.name().clone()).collect();
        let mut headers: Vec<Vec<String>> = Vec::with_capacity(files.len() - 1);
        for chunk in files[1..].chunks(FOOTER_CONCURRENCY) {
            let reads: Vec<BoxFuture<'static, Result<Vec<String>, CatalogError>>> = chunk
                .iter()
                .map(|file| {
                    let opened = open(storage, &file.uri).map_err(files_error);
                    let (file, options) = (file.clone(), options.clone());
                    async move { csv_header(opened?, &file, &options).await }.boxed()
                })
                .collect();
            headers.extend(futures::future::try_join_all(reads).await?);
        }
        if let Some((i, other)) = headers.iter().enumerate().find(|(_, h)| **h != names) {
            return Err(CatalogError::Files(format!(
                "the CSV files do not share one header: {} has ({}), {} has ({}); \
                 union_by_name => true reads them by column name",
                first.name,
                names.join(", "),
                files[i + 1].name,
                other.join(", ")
            )));
        }
    }
    Ok(FilesTable {
        schema,
        format: FilesFormat::Csv(options.clone()),
        union_by_name: false,
        row_count: None,
        files,
    })
}

/// `schema` with the columns that the `types` option names as those types.
fn with_given_types(
    schema: &arrow::datatypes::Schema,
    types: &[(String, DataType)],
) -> arrow::datatypes::Schema {
    let fields = schema.fields().iter().map(|field| {
        let given = types
            .iter()
            .find(|(name, _)| name.to_lowercase() == field.name().to_lowercase());
        match given {
            Some((_, data_type)) => field
                .as_ref()
                .clone()
                .with_data_type(data_type.clone().into()),
            None => field.as_ref().clone(),
        }
    });
    arrow::datatypes::Schema::new(fields.collect::<Vec<_>>())
}

/// Fails when the `types` option names a column that is not in `fields`.
fn check_given_columns<'a>(
    options: &CsvOptions,
    fields: impl IntoIterator<Item = &'a arrow::datatypes::FieldRef>,
) -> Result<(), CatalogError> {
    let mut names: Vec<&str> = Vec::new();
    for field in fields {
        if !names.contains(&field.name().as_str()) {
            names.push(field.name());
        }
    }
    for (given, _) in &options.types {
        if !names
            .iter()
            .any(|name| name.to_lowercase() == given.to_lowercase())
        {
            return Err(CatalogError::Files(format!(
                "read_csv: option types names the column {given}, which the files do not have; \
                 their columns are {}",
                names.join(", ")
            )));
        }
    }
    Ok(())
}

/// A CSV file's columns and types, inferred from its start.
async fn csv_inferred(
    storage: &StorageRegistry,
    options: &CsvOptions,
    file: &FoundFile,
) -> Result<CsvColumns, CatalogError> {
    let sample = sample_lines(storage, file, TEXT_SAMPLE_BYTES).await?;
    infer_csv_columns(&options.format(), &sample, Some(options.sample_rows))
        .map_err(|e| CatalogError::Files(format!("cannot read CSV '{}': {e}", file.name)))
}

/// The columns [`infer_csv_columns`] finds in a CSV sample.
#[derive(Debug, Clone)]
pub struct CsvColumns {
    /// The column names and types. A column without a value is `Null`.
    pub schema: arrow::datatypes::Schema,
    /// The names of the columns that are text only because a number in them
    /// starts with a zero.
    pub codes: Vec<String>,
}

/// The columns and types of a CSV file, inferred from up to `max_rows` rows
/// of its start, `sample`.
///
/// As Arrow infers them, but for a column of numbers where one starts with a
/// zero that another digit follows: a postal code, phone number or product
/// code such as `01234`. It is text, because a number would lose the zeros.
/// `0`, `0.5` and `-0.25` are numbers.
pub fn infer_csv_columns(
    format: &arrow_csv::reader::Format,
    sample: &[u8],
    max_rows: Option<usize>,
) -> Result<CsvColumns, arrow::error::ArrowError> {
    let (schema, rows) = format.infer_schema(sample, max_rows)?;
    let numbers: Vec<usize> = (0..schema.fields().len())
        .filter(|&i| schema.field(i).data_type().is_numeric())
        .collect();
    let mut codes = Vec::new();
    if !numbers.is_empty() {
        let text = numbers_as_text(&schema, |_| true);
        let reader = arrow_csv::ReaderBuilder::new(Arc::new(text))
            .with_format(format.clone())
            .with_bounds(0, rows)
            .with_projection(numbers.clone())
            .build(sample)?;
        let mut is_code = vec![false; numbers.len()];
        for batch in reader {
            for (column, is_code) in batch?.columns().iter().zip(&mut is_code) {
                *is_code |= column
                    .as_string::<i32>()
                    .iter()
                    .flatten()
                    .any(has_leading_zero);
            }
        }
        codes = numbers
            .iter()
            .zip(is_code)
            .filter(|(_, is_code)| *is_code)
            .map(|(&i, _)| schema.field(i).name().clone())
            .collect();
    }
    Ok(CsvColumns {
        schema: numbers_as_text(&schema, |name| codes.iter().any(|c| c == name)),
        codes,
    })
}

/// Whether the number `text` starts with a zero that another digit follows.
fn has_leading_zero(text: &str) -> bool {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text).as_bytes();
    matches!(digits, [b'0', second, ..] if second.is_ascii_digit())
}

/// `schema` with the numeric columns that `chosen` picks by name as text.
fn numbers_as_text(
    schema: &arrow::datatypes::Schema,
    chosen: impl Fn(&str) -> bool,
) -> arrow::datatypes::Schema {
    arrow::datatypes::Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| {
                if f.data_type().is_numeric() && chosen(f.name()) {
                    f.as_ref()
                        .clone()
                        .with_data_type(arrow::datatypes::DataType::Utf8)
                } else {
                    f.as_ref().clone()
                }
            })
            .collect::<Vec<_>>(),
    )
}

/// The start of `file`, up to `max_bytes`, ending at the last
/// complete line, for inferring a text format's columns.
async fn sample_lines(
    storage: &StorageRegistry,
    file: &FoundFile,
    max_bytes: u64,
) -> Result<bytes::Bytes, CatalogError> {
    let (store, location) = open(storage, &file.uri).map_err(files_error)?;
    let read =
        |e: object_store::Error| CatalogError::Files(format!("cannot read '{}': {e}", file.name));
    if file.size <= max_bytes {
        return store
            .get(&location)
            .await
            .map_err(read)?
            .bytes()
            .await
            .map_err(read);
    }
    // A cut-off last line would infer wrong types: end at the last
    // complete one.
    let head = store
        .get_range(&location, 0..max_bytes)
        .await
        .map_err(read)?;
    let end = head
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(head.len(), |i| i + 1);
    Ok(head.slice(..end))
}

/// A column with no values in the sample reads as text.
fn null_columns_as_text(schema: &arrow::datatypes::Schema) -> arrow::datatypes::Schema {
    arrow::datatypes::Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                arrow::datatypes::DataType::Null => f
                    .as_ref()
                    .clone()
                    .with_data_type(arrow::datatypes::DataType::Utf8),
                _ => f.as_ref().clone(),
            })
            .collect::<Vec<_>>(),
    )
}

/// The table over newline-delimited JSON `files`: the keys and value types
/// of up to `sample_rows` objects of the first file that has any (files
/// with no objects, such as empty ones, are skipped), or with
/// `union_by_name`, of every file's sample merged by key. Every file is
/// read by key, so key order may differ between files and a missing key is
/// NULL; keys no sample has are not read.
async fn json_table(
    storage: &StorageRegistry,
    options: &JsonOptions,
    files: Vec<FoundFile>,
    union_by_name: bool,
) -> Result<FilesTable, CatalogError> {
    let schema = if union_by_name {
        let mut per_file: Vec<Vec<ColumnInfo>> = Vec::with_capacity(files.len());
        for chunk in files.chunks(FOOTER_CONCURRENCY) {
            let reads = chunk.iter().map(|file| json_keys(storage, options, file));
            per_file.extend(futures::future::try_join_all(reads).await?);
        }
        let with_keys: Vec<(&str, Vec<ColumnInfo>)> = files
            .iter()
            .zip(per_file)
            .filter(|(_, keys)| !keys.is_empty())
            .map(|(file, keys)| (file.name.as_str(), keys))
            .collect();
        merge_columns(
            &with_keys,
            MergeRules {
                fold_case: false,
                text_fallback: true,
            },
        )?
    } else {
        let mut schema = Vec::new();
        for file in &files {
            schema = json_keys(storage, options, file).await?;
            if !schema.is_empty() {
                break;
            }
        }
        schema
            .into_iter()
            .map(|c| match c.data_type {
                DataType::Null => ColumnInfo {
                    data_type: DataType::Utf8,
                    ..c
                },
                _ => c,
            })
            .collect()
    };
    if schema.is_empty() {
        let which = match files.len() {
            1 => format!("'{}' has", files[0].name),
            n => format!("none of the {n} files has"),
        };
        return Err(CatalogError::Files(format!(
            "{which} keys in its first {} objects",
            options.sample_rows
        )));
    }
    Ok(FilesTable {
        schema,
        format: FilesFormat::Json(options.clone()),
        union_by_name: false,
        row_count: None,
        files,
    })
}

/// The keys and value types in the sample of one JSON file; a key that is
/// only ever `null` there is type NULL. Empty when the file has no objects.
async fn json_keys(
    storage: &StorageRegistry,
    options: &JsonOptions,
    file: &FoundFile,
) -> Result<Vec<ColumnInfo>, CatalogError> {
    let failed = |e: &dyn std::fmt::Display| {
        CatalogError::Files(format!("cannot read JSON '{}': {e}", file.name))
    };
    let sample = sample_lines(storage, file, TEXT_SAMPLE_BYTES).await?;
    let (inferred, _) = arrow_json::reader::infer_json_schema(
        std::io::Cursor::new(sample.clone()),
        Some(options.sample_rows),
    )
    .map_err(|e| failed(&e))?;
    let mut columns =
        crate::file::arrow_schema_to_column_info(&inferred).map_err(|e| failed(&e))?;
    // Inference sorts the keys by name; a table has them in the order the
    // file first has them, as `SELECT *` from the file wrote them.
    let order = json_key_order(&sample, options.sample_rows);
    columns.sort_by_key(|c| {
        order
            .iter()
            .position(|k| *k == c.name)
            .unwrap_or(usize::MAX)
    });
    Ok(columns)
}

/// The top-level keys of the first `rows` objects in `sample`, in the
/// order they first appear. Lines that are not objects are skipped
/// (inference reports them).
fn json_key_order(sample: &[u8], rows: usize) -> Vec<String> {
    struct Keys<'a>(&'a mut Vec<String>);
    impl<'de> serde::de::Visitor<'de> for Keys<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("an object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some(key) = map.next_key::<String>()? {
                map.next_value::<serde::de::IgnoredAny>()?;
                if !self.0.contains(&key) {
                    self.0.push(key);
                }
            }
            Ok(())
        }
    }
    let mut keys = Vec::new();
    for line in sample
        .split(|&b| b == b'\n')
        .filter(|l| !l.iter().all(u8::is_ascii_whitespace))
        .take(rows)
    {
        let mut de = serde_json::Deserializer::from_slice(line);
        let _ = serde::Deserializer::deserialize_map(&mut de, Keys(&mut keys));
    }
    keys
}

/// The longest header line [`csv_header`] reads.
const CSV_HEADER_MAX_BYTES: u64 = 1024 * 1024;

/// The column names in `file`'s header line, read with a small range read.
async fn csv_header(
    (store, location): (Arc<dyn ObjectStore>, ObjectPath),
    file: &FoundFile,
    options: &CsvOptions,
) -> Result<Vec<String>, CatalogError> {
    let read =
        |e: object_store::Error| CatalogError::Files(format!("cannot read '{}': {e}", file.name));
    let mut want = 64 * 1024;
    loop {
        let end = want.min(file.size);
        let head = store.get_range(&location, 0..end).await.map_err(read)?;
        let line = match head.iter().position(|&b| b == b'\n') {
            Some(i) => head.slice(..=i),
            None if end == file.size => head,
            None if want >= CSV_HEADER_MAX_BYTES => {
                return Err(CatalogError::Files(format!(
                    "the header line of '{}' is longer than {CSV_HEADER_MAX_BYTES} bytes",
                    file.name
                )))
            }
            None => {
                want *= 4;
                continue;
            }
        };
        let (header, _) = options
            .format()
            .infer_schema(std::io::Cursor::new(line), Some(0))
            .map_err(|e| CatalogError::Files(format!("cannot read CSV '{}': {e}", file.name)))?;
        return Ok(header.fields().iter().map(|f| f.name().clone()).collect());
    }
}

/// Reads CSV or newline-delimited JSON files with one schema, one file per
/// partition, each streamed through its format's decoder.
struct TextFilesDataSource {
    schema: Vec<ColumnInfo>,
    files: Vec<ScanFile>,
    format: FilesFormat,
    /// CSV only: match each file's header to the table's columns by name.
    union_by_name: bool,
}

impl fmt::Debug for TextFilesDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TextFilesDataSource")
            .field("format", &self.format.name())
            .field("files", &self.files.len())
            .finish()
    }
}

#[async_trait]
impl DataSource for TextFilesDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.files.len().max(1)
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let full_schema = arneb_execution::column_info_to_arrow_schema(&self.schema);
        let output_schema = match &ctx.projection {
            Some(projection) => Arc::new(full_schema.project(projection).map_err(|e| {
                ExecutionError::InvalidOperation(format!("file scan projection: {e}"))
            })?),
            None => full_schema.clone(),
        };
        let Some(file) = self.files.get(partition) else {
            if self.files.is_empty() {
                return Ok(stream_from_batches(output_schema, vec![]));
            }
            return Err(ExecutionError::InvalidOperation(format!(
                "TextFilesDataSource: partition {partition} out of range"
            )));
        };
        let batch_size = ctx
            .batch_size
            .unwrap_or_else(crate::file::scan_default_batch_size);
        let decoder_error =
            |e: arrow::error::ArrowError| ExecutionError::InvalidOperation(e.to_string());
        // CSV read by name, and JSON with a column projected more than once:
        // how each output column comes from the file.
        let mut adapter: Option<Vec<ColumnSource>> = None;
        let (label, decoder) = match &self.format {
            FilesFormat::Csv(options) if self.union_by_name => {
                let (decoder, sources) = self.csv_by_name(file, options, ctx, batch_size).await?;
                adapter = Some(sources);
                ("CSV", decoder)
            }
            FilesFormat::Csv(options) => {
                let mut builder = arrow_csv::ReaderBuilder::new(full_schema)
                    .with_header(options.header)
                    .with_delimiter(options.delimiter)
                    .with_quote(options.quote)
                    // Planning checked that every header matches; this
                    // catches a file rewritten since.
                    .with_header_validation(options.header)
                    .with_batch_size(batch_size);
                if let Some(escape) = options.escape {
                    builder = builder.with_escape(escape);
                }
                if let Some(projection) = &ctx.projection {
                    builder = builder.with_projection(projection.clone());
                }
                ("CSV", TextDecoder::Csv(Box::new(builder.build_decoder())))
            }
            FilesFormat::Json(_) => {
                // Objects are read by key: decoding into the projected
                // schema reads only those keys, and others are skipped.
                // A key inferred as text because its values mix numbers,
                // booleans and strings reads them all as text (`1` as '1').
                let mut read_schema = output_schema.clone();
                if let Some(projection) = &ctx.projection {
                    let mut read = projection.clone();
                    read.sort_unstable();
                    read.dedup();
                    // The decoder fills only the first field of a name, so a
                    // column projected more than once is decoded once and
                    // repeated from there.
                    if read.len() < projection.len() {
                        read_schema = Arc::new(full_schema.project(&read).map_err(decoder_error)?);
                        adapter = Some(
                            projection
                                .iter()
                                .map(|i| ColumnSource::File(read.partition_point(|r| r < i)))
                                .collect(),
                        );
                    }
                }
                let decoder = arrow_json::ReaderBuilder::new(read_schema)
                    .with_batch_size(batch_size)
                    .with_strict_mode(false)
                    .with_coerce_primitive(true)
                    .build_decoder()
                    .map_err(decoder_error)?;
                ("JSON", TextDecoder::Json(Box::new(decoder)))
            }
            FilesFormat::Parquet => {
                return Err(ExecutionError::InvalidOperation(
                    "TextFilesDataSource cannot read Parquet".to_string(),
                ))
            }
        };
        let path_name = file.name.clone();
        let bytes = file
            .store
            .get(&file.path)
            .await
            .map_err(|e| {
                ExecutionError::InvalidOperation(format!(
                    "failed to read {label} '{path_name}': {e}"
                ))
            })?
            .into_stream();
        let state = TextDecodeState {
            bytes,
            buffered: bytes::Bytes::new(),
            eof: false,
            decoder,
        };
        let batches = futures::stream::try_unfold(state, decode_next_batch).map_err(
            move |e| -> arneb_common::error::ArnebError {
                let message = format!("cannot read {label} '{path_name}': {}", e.message());
                match e {
                    TextReadError::Fetch(_) => ExecutionError::InvalidOperation(message),
                    // Bad content is the data's fault, not the server's.
                    TextReadError::Decode(_) => ExecutionError::Data {
                        kind: arneb_common::error::DataErrorKind::InvalidTextRepresentation,
                        message,
                    },
                }
                .into()
            },
        );
        let inner = match adapter {
            Some(sources) => {
                let (schema, file) = (output_schema.clone(), file.name.clone());
                batches
                    .and_then(move |batch| {
                        futures::future::ready(adapt_batch(&schema, &sources, &file, batch))
                    })
                    .boxed()
            }
            None => batches.boxed(),
        };
        Ok(Box::pin(TextBatchStream {
            schema: output_schema,
            inner,
        }))
    }
}

impl TextFilesDataSource {
    /// A decoder for a CSV file read by name: its own header names the
    /// columns it has, each read as the table's type (others as text and
    /// not projected), and how each output column comes from the decoded
    /// batch (a column the file lacks is NULL).
    async fn csv_by_name(
        &self,
        file: &ScanFile,
        options: &CsvOptions,
        ctx: &ScanContext,
        batch_size: usize,
    ) -> Result<(TextDecoder, Vec<ColumnSource>), ExecutionError> {
        let ScanFile { store, path, name } = file;
        let failed = |e: String| ExecutionError::InvalidOperation(format!("CSV '{name}': {e}"));
        let size = store
            .head(path)
            .await
            .map_err(|e| failed(e.to_string()))?
            .size;
        let file = FoundFile {
            uri: path.to_string(),
            name: name.clone(),
            size,
        };
        let header = csv_header((Arc::clone(store), path.clone()), &file, options)
            .await
            .map_err(|e| failed(e.to_string()))?;
        let file_fields: Vec<arrow::datatypes::Field> = header
            .iter()
            .map(|name| {
                match self
                    .schema
                    .iter()
                    .find(|c| c.name.to_lowercase() == name.to_lowercase())
                {
                    // The file's own spelling, which the header check
                    // compares against.
                    Some(column) => arrow::datatypes::Field::from(column.clone())
                        .with_name(name.clone())
                        .with_nullable(true),
                    None => {
                        arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true)
                    }
                }
            })
            .collect();
        let projection: Vec<usize> = match &ctx.projection {
            Some(p) => p.clone(),
            None => (0..self.schema.len()).collect(),
        };
        let file_col_of = |table_idx: usize| {
            let name = self.schema.get(table_idx)?.name.to_lowercase();
            header.iter().position(|h| h.to_lowercase() == name)
        };
        let read: Vec<usize> = projection
            .iter()
            .filter_map(|&i| file_col_of(i))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let sources = projection
            .iter()
            .map(|&i| match file_col_of(i) {
                Some(col) => ColumnSource::File(read.binary_search(&col).unwrap_or_default()),
                None => ColumnSource::Null,
            })
            .collect();
        let mut builder =
            arrow_csv::ReaderBuilder::new(Arc::new(arrow::datatypes::Schema::new(file_fields)))
                .with_header(true)
                .with_delimiter(options.delimiter)
                .with_quote(options.quote)
                .with_header_validation(true)
                .with_batch_size(batch_size)
                .with_projection(read);
        if let Some(escape) = options.escape {
            builder = builder.with_escape(escape);
        }
        Ok((TextDecoder::Csv(Box::new(builder.build_decoder())), sources))
    }
}

/// A streaming decoder for one text format.
enum TextDecoder {
    Csv(Box<arrow_csv::reader::Decoder>),
    Json(Box<arrow_json::reader::Decoder>),
}

impl TextDecoder {
    fn decode(&mut self, buf: &[u8]) -> Result<usize, arrow::error::ArrowError> {
        match self {
            Self::Csv(d) => d.decode(buf),
            Self::Json(d) => d.decode(buf),
        }
    }

    /// Whether a full batch is buffered and must be flushed before more
    /// bytes are decoded. Both decoders stop consuming once full.
    fn is_full(&self, decoded: usize, offered: usize) -> bool {
        match self {
            Self::Csv(d) => d.capacity() == 0,
            Self::Json(_) => decoded < offered,
        }
    }

    fn flush(&mut self) -> Result<Option<arrow::array::RecordBatch>, arrow::error::ArrowError> {
        match self {
            Self::Csv(d) => d.flush(),
            Self::Json(d) => d.flush(),
        }
    }
}

/// Why reading a text file stopped.
enum TextReadError {
    /// Its bytes could not be fetched.
    Fetch(String),
    /// Its bytes do not decode as the format and columns planned.
    Decode(String),
}

impl TextReadError {
    fn message(&self) -> &str {
        match self {
            Self::Fetch(m) | Self::Decode(m) => m,
        }
    }
}

/// A text file being decoded as its bytes arrive.
struct TextDecodeState {
    bytes: futures::stream::BoxStream<'static, object_store::Result<bytes::Bytes>>,
    /// Bytes fetched but not yet consumed by the decoder.
    buffered: bytes::Bytes,
    eof: bool,
    decoder: TextDecoder,
}

/// The next batch of the file, fetching only as many bytes as it needs:
/// memory stays at one fetched chunk plus one batch, whatever the file size.
async fn decode_next_batch(
    mut state: TextDecodeState,
) -> Result<Option<(arrow::array::RecordBatch, TextDecodeState)>, TextReadError> {
    loop {
        while state.buffered.is_empty() && !state.eof {
            match state.bytes.next().await {
                Some(chunk) => {
                    state.buffered = chunk.map_err(|e| TextReadError::Fetch(e.to_string()))?
                }
                None => state.eof = true,
            }
        }
        let offered = state.buffered.len();
        let decoded = state
            .decoder
            .decode(&state.buffered)
            .map_err(|e| TextReadError::Decode(e.to_string()))?;
        state.buffered = state.buffered.slice(decoded..);
        if state.decoder.is_full(decoded, offered) || (state.eof && decoded == 0) {
            break;
        }
    }
    Ok(state
        .decoder
        .flush()
        .map_err(|e| TextReadError::Decode(e.to_string()))?
        .map(|batch| (batch, state)))
}

/// Decodes a text file's batches one at a time as they are polled.
struct TextBatchStream {
    schema: arrow::datatypes::SchemaRef,
    inner: futures::stream::BoxStream<
        'static,
        Result<arrow::array::RecordBatch, arneb_common::error::ArnebError>,
    >,
}

impl futures::Stream for TextBatchStream {
    type Item = Result<arrow::array::RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl arneb_common::stream::RecordBatchStream for TextBatchStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_csv_column_with_a_leading_zero_is_text() {
        use arrow::datatypes::DataType::{Float64, Int64, Null, Utf8};
        let csv = "zip,signed,quoted,late,n,f,code_f,empty\n\
                   94110,7,1,5,0,0.5,1.5,\n\
                   01234,-07,\"007\",6,-0,-0.25,01.5,\n\
                   1,+3,,08,10,0,2,\n";
        let infer = |max_rows| {
            let format = arrow_csv::reader::Format::default().with_header(true);
            let columns = infer_csv_columns(&format, csv.as_bytes(), max_rows).unwrap();
            let types: Vec<_> = columns
                .schema
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            (types, columns.codes)
        };
        let (types, codes) = infer(None);
        assert_eq!(types, [Utf8, Utf8, Utf8, Utf8, Int64, Float64, Utf8, Null]);
        assert_eq!(codes, ["zip", "signed", "quoted", "late", "code_f"]);
        // Only the rows of the sample count.
        let (types, codes) = infer(Some(2));
        assert_eq!(types, [Utf8, Utf8, Utf8, Int64, Int64, Float64, Utf8, Null]);
        assert_eq!(codes, ["zip", "signed", "quoted", "code_f"]);
    }

    #[test]
    fn globs_match_within_and_across_segments() {
        assert!(glob_matches("data/*.parquet", "data/a.parquet"));
        assert!(!glob_matches("data/*.parquet", "data/sub/a.parquet"));
        assert!(!glob_matches("data/*.parquet", "data/a.csv"));
        assert!(glob_matches("data/**/*.parquet", "data/a.parquet"));
        assert!(glob_matches("data/**/*.parquet", "data/x/y/a.parquet"));
        assert!(glob_matches("data/part-?.parquet", "data/part-1.parquet"));
        assert!(!glob_matches("data/part-?.parquet", "data/part-10.parquet"));
        assert!(glob_matches("data/[ab].parquet", "data/b.parquet"));
        assert!(!glob_matches("data/[ab].parquet", "data/c.parquet"));
        assert!(glob_matches(
            "data/part-[0-9].parquet",
            "data/part-5.parquet"
        ));
        assert!(!glob_matches(
            "data/part-[0-9].parquet",
            "data/part--.parquet"
        ));
        assert!(!glob_matches(
            "data/part-[0-9].parquet",
            "data/part-a.parquet"
        ));
        assert!(glob_matches(
            "data/part-[!0-9].parquet",
            "data/part-a.parquet"
        ));
        assert!(!glob_matches(
            "data/part-[^0-9].parquet",
            "data/part-5.parquet"
        ));
        assert!(glob_matches("data/[a-].parquet", "data/-.parquet"));
        assert!(glob_matches("data/[]].parquet", "data/].parquet"));
        assert!(glob_matches("data/[x.parquet", "data/[x.parquet"));
        assert!(glob_matches("data/caf?.parquet", "data/café.parquet"));
        assert!(glob_matches("**", "a/b/c"));
        assert!(glob_matches("a/**/**/c", "a/c"));
    }

    #[test]
    fn many_stars_against_a_long_name_return_quickly() {
        let pattern = format!("{}b", "*a".repeat(30));
        let name = "a".repeat(200);
        assert!(!glob_matches(&pattern, &name));
        let deep = format!("{}x", "**/".repeat(30));
        let path = vec!["d"; 200].join("/");
        assert!(!glob_matches(&deep, &path));
    }

    #[test]
    fn the_format_comes_from_the_function_or_the_extension() {
        let request = |path: &str, format: Option<&str>| FileScanRequest {
            path: path.to_string(),
            format: format.map(str::to_string),
            options: Vec::new(),
        };
        assert_eq!(
            requested_format(&request("x/*.PARQUET", None)).unwrap(),
            FilesFormat::Parquet
        );
        assert_eq!(
            requested_format(&request("x/data", Some("parquet"))).unwrap(),
            FilesFormat::Parquet
        );
        let unknown = requested_format(&request("x/data.bin", None)).unwrap_err();
        assert!(unknown.to_string().contains("read_parquet"), "{unknown}");
        assert_eq!(
            requested_format(&request("x.csv", None)).unwrap(),
            FilesFormat::Csv(CsvOptions::default())
        );
        for path in ["x.json", "x.jsonl", "x.NDJSON"] {
            assert_eq!(
                requested_format(&request(path, None)).unwrap(),
                FilesFormat::Json(JsonOptions::default()),
                "{path}"
            );
        }
    }

    fn column(name: &str, data_type: DataType, nullable: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable,
        }
    }

    const STRICT: MergeRules = MergeRules {
        fold_case: true,
        text_fallback: false,
    };

    #[test]
    fn union_by_name_merges_columns_by_name() {
        let merged = merge_columns(
            &[
                (
                    "a",
                    vec![
                        column("id", DataType::Int32, false),
                        column("name", DataType::Utf8, false),
                    ],
                ),
                (
                    "b",
                    vec![
                        column("score", DataType::Float32, false),
                        column("id", DataType::Int64, false),
                    ],
                ),
            ],
            STRICT,
        )
        .unwrap();
        assert_eq!(
            merged,
            vec![
                // Widened to the wider integer; present in both files.
                column("id", DataType::Int64, false),
                // Missing from b, and score from a: nullable.
                column("name", DataType::Utf8, true),
                column("score", DataType::Float32, true),
            ]
        );

        let err = merge_columns(
            &[
                ("a.parquet", vec![column("k", DataType::Utf8, false)]),
                ("b.parquet", vec![column("k", DataType::Int64, false)]),
            ],
            STRICT,
        )
        .unwrap_err();
        let message = err.to_string();
        assert!(message.contains("column k is"), "{message}");
        assert!(message.contains("in a.parquet but"), "{message}");
        assert!(message.ends_with("in b.parquet"), "{message}");

        assert_eq!(
            wider_type(&DataType::Int16, &DataType::Float64),
            Some(DataType::Float64)
        );
        assert_eq!(
            wider_type(&DataType::Float32, &DataType::Float64),
            Some(DataType::Float64)
        );
        assert_eq!(wider_type(&DataType::Boolean, &DataType::Int64), None);
        assert_eq!(
            wider_type(&DataType::Null, &DataType::Int64),
            Some(DataType::Int64)
        );
    }

    #[test]
    fn merging_lets_empty_columns_case_and_json_types_give_way() {
        // An all-empty column takes the other file's type; one empty in
        // every file is text. Names fold case; the first spelling wins.
        let merged = merge_columns(
            &[
                (
                    "a",
                    vec![
                        column("ID", DataType::Null, true),
                        column("e", DataType::Null, true),
                    ],
                ),
                ("b", vec![column("id", DataType::Int64, false)]),
            ],
            STRICT,
        )
        .unwrap();
        assert_eq!(
            merged,
            vec![
                column("ID", DataType::Int64, true),
                column("e", DataType::Utf8, true),
            ]
        );

        // JSON: exact names, and a type clash reads as text.
        let json = MergeRules {
            fold_case: false,
            text_fallback: true,
        };
        let merged = merge_columns(
            &[
                ("a", vec![column("k", DataType::Int64, false)]),
                (
                    "b",
                    vec![
                        column("k", DataType::Boolean, false),
                        column("K", DataType::Int64, false),
                    ],
                ),
            ],
            json,
        )
        .unwrap();
        assert_eq!(
            merged,
            vec![
                column("k", DataType::Utf8, false),
                column("K", DataType::Int64, true),
            ]
        );

        let err = merge_columns(
            &[(
                "x.csv",
                vec![
                    column("id", DataType::Int64, false),
                    column("Id", DataType::Int64, false),
                ],
            )],
            STRICT,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("x.csv has both id and Id"),
            "{err}"
        );
    }

    #[test]
    fn union_by_name_is_an_option_of_every_format() {
        let request = |options: &[(&str, &str)]| FileScanRequest {
            path: "x/*.parquet".to_string(),
            format: Some("parquet".to_string()),
            options: options
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        let (union, rest) = split_union_option(&request(&[("union_by_name", "TRUE")])).unwrap();
        assert!(union);
        assert!(rest.options.is_empty());
        assert_eq!(requested_format(&rest).unwrap(), FilesFormat::Parquet);

        let (union, _) = split_union_option(&request(&[])).unwrap();
        assert!(!union);
        let err = split_union_option(&request(&[("union_by_name", "yes")])).unwrap_err();
        assert!(err.to_string().contains("true or false"), "{err}");
    }

    #[test]
    fn json_keys_keep_the_order_the_file_has_them() {
        let sample =
            b"{\"b\":1,\"a\":{\"z\":1,\"y\":2}}\n\n{\"c\":3,\"a\":4}\nnot json\n{\"d\":5}\n";
        assert_eq!(json_key_order(sample, 10), ["b", "a", "c", "d"]);
        // Only the sampled objects count.
        assert_eq!(json_key_order(sample, 2), ["b", "a", "c"]);
    }

    #[test]
    fn json_options_are_checked_and_carried_to_every_node() {
        let request = |options: &[(&str, &str)]| FileScanRequest {
            path: "x/*.ndjson".to_string(),
            format: Some("json".to_string()),
            options: options
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        assert_eq!(
            requested_format(&request(&[("sample_size", "10")])).unwrap(),
            FilesFormat::Json(JsonOptions { sample_rows: 10 })
        );
        let zero = requested_format(&request(&[("sample_size", "0")])).unwrap_err();
        assert!(zero.to_string().contains("positive"), "{zero}");
        let unknown = requested_format(&request(&[("header", "true")])).unwrap_err();
        assert!(
            unknown.to_string().contains("read_json takes sample_size"),
            "{unknown}"
        );

        // Only the format travels: sample_size is a planning setting.
        let properties: HashMap<String, String> = FilesFormat::Json(JsonOptions::default())
            .properties()
            .into_iter()
            .collect();
        assert_eq!(
            FilesFormat::from_properties(&properties),
            Some(FilesFormat::Json(JsonOptions { sample_rows: 0 }))
        );
    }

    #[test]
    fn csv_options_are_checked_and_carried_to_every_node() {
        let request = |options: &[(&str, &str)]| FileScanRequest {
            path: "x.csv".to_string(),
            format: Some("csv".to_string()),
            options: options
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        };
        let format = requested_format(&request(&[
            ("header", "false"),
            ("sep", "|"),
            ("quote", "'"),
            ("escape", "\\"),
            ("sample_size", "10"),
        ]))
        .unwrap();
        let FilesFormat::Csv(csv) = &format else {
            panic!("{format:?}");
        };
        assert_eq!(
            (
                csv.header,
                csv.delimiter,
                csv.quote,
                csv.escape,
                csv.sample_rows
            ),
            (false, b'|', b'\'', Some(b'\\'), 10)
        );
        // The parsing options survive the trip through the plan; the sample
        // size is only used while planning.
        let carried = FilesFormat::from_properties(&format.properties().into_iter().collect());
        let Some(FilesFormat::Csv(carried)) = carried else {
            panic!("{carried:?}");
        };
        assert_eq!((carried.header, carried.delimiter), (false, b'|'));
        assert_eq!((carried.quote, carried.escape), (b'\'', Some(b'\\')));

        let tab = requested_format(&request(&[("delim", "\\t")])).unwrap();
        assert_eq!(
            tab,
            FilesFormat::Csv(CsvOptions {
                delimiter: b'\t',
                ..Default::default()
            })
        );
        for (options, message) in [
            (&[("header", "yes")][..], "true or false"),
            (&[("delim", "ab")][..], "one character"),
            (&[("sample_size", "0")][..], "positive"),
            (&[("bogus", "1")][..], "unknown option bogus"),
        ] {
            let err = requested_format(&request(options)).unwrap_err().to_string();
            assert!(err.contains(message), "{options:?}: {err}");
        }
        let parquet = FileScanRequest {
            format: Some("parquet".to_string()),
            ..request(&[("header", "true")])
        };
        let err = requested_format(&parquet).unwrap_err().to_string();
        assert!(err.contains("take no options"), "{err}");
    }

    #[test]
    fn local_files_get_absolute_uris() {
        let uri = StorageUri::parse("/tmp/x/a.parquet").unwrap();
        // On Windows, where the location starts with a drive, it is the path.
        let (location, path) = match cfg!(windows) {
            true => ("C:/x/a.parquet", "C:/x/a.parquet"),
            false => ("tmp/x/a.parquet", "/tmp/x/a.parquet"),
        };
        assert_eq!(file_uri(&uri, &ObjectPath::from(location)), path);
        let uri = StorageUri::parse("s3://bucket/x/*.parquet").unwrap();
        assert_eq!(
            file_uri(&uri, &ObjectPath::from("x/a.parquet")),
            "s3://bucket/x/a.parquet"
        );
        assert!(Path::new(&absolute("data/a.parquet")).is_absolute());
        assert_eq!(absolute("s3://b/a"), "s3://b/a");
    }

    #[tokio::test]
    async fn a_column_is_not_null_only_when_no_file_allows_null() {
        use arrow::array::{Int64Array, RecordBatch};
        use arrow::datatypes::{DataType as ArrowType, Field, Schema};

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let storage = Arc::new(StorageRegistry::new());
        storage.register_store("s3://b", Arc::clone(&store));
        // (nullable, value) of columns a, b and c in each file.
        for (key, columns) in [
            (
                "t/0.parquet",
                [(false, Some(1)), (false, Some(2)), (true, None)],
            ),
            (
                "t/1.parquet",
                [(false, Some(4)), (true, None), (false, Some(6))],
            ),
        ] {
            let schema = Arc::new(Schema::new(
                ["a", "b", "c"]
                    .iter()
                    .zip(columns)
                    .map(|(name, (nullable, _))| Field::new(*name, ArrowType::Int64, nullable))
                    .collect::<Vec<_>>(),
            ));
            let arrays = columns
                .iter()
                .map(|(_, v)| Arc::new(Int64Array::from(vec![*v])) as arrow::array::ArrayRef)
                .collect();
            let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
            let mut file = Vec::new();
            let mut writer = parquet::arrow::ArrowWriter::try_new(&mut file, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            store
                .put(&ObjectPath::from(key), file.into())
                .await
                .unwrap();
        }

        let files = list_files(&storage, "s3://b/t/*.parquet").await.unwrap();
        let table = parquet_table(&storage, "s3://b/t/*.parquet", files, false)
            .await
            .unwrap();
        let expected = vec![
            column("a", DataType::Int64, false),
            column("b", DataType::Int64, true),
            column("c", DataType::Int64, true),
        ];
        assert_eq!(table.schema(), expected);

        // The batches of both files declare it so too, in the order asked
        // for, and with no column at all they keep their row count.
        let reference = TableReference {
            catalog: None,
            schema: None,
            table: "t".to_string(),
        };
        let source = FilesConnectorFactory::new(Arc::clone(&storage))
            .create_data_source(&reference, &expected, &table.properties())
            .await
            .unwrap();
        for (projection, nullable) in [
            (None, vec![false, true, true]),
            (Some(vec![1, 0]), vec![true, false]),
            (Some(vec![]), vec![]),
        ] {
            let ctx = ScanContext {
                projection: projection.clone(),
                ..Default::default()
            };
            let mut rows = 0;
            for partition in 0..source.partition_count() {
                let mut stream = source.scan(&ctx, partition).await.unwrap();
                while let Some(batch) = stream.next().await {
                    let batch = batch.unwrap();
                    let declared: Vec<bool> = batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.is_nullable())
                        .collect();
                    assert_eq!(declared, nullable, "{projection:?}");
                    rows += batch.num_rows();
                }
            }
            assert_eq!(rows, 2, "{projection:?}");
        }
    }

    #[tokio::test]
    async fn a_large_file_is_cut_finer_than_the_others() {
        use arrow::array::{Int64Array, RecordBatch};
        use arrow::datatypes::{DataType as ArrowType, Field, Schema};

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let storage = Arc::new(StorageRegistry::new());
        storage.register_store("s3://b", Arc::clone(&store));
        let schema = Arc::new(Schema::new(vec![Field::new("a", ArrowType::Int64, true)]));
        for (key, rows) in [("t/0.parquet", 20_000), ("t/1.parquet", 1)] {
            let column = Arc::new(Int64Array::from_iter_values(0..rows));
            let batch = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
            let mut file = Vec::new();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(&mut file, schema.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let key = ObjectPath::from(key);
            store.put(&key, file.into()).await.unwrap();
        }
        let files = list_files(&storage, "s3://b/t/*.parquet").await.unwrap();
        let table = parquet_table(&storage, "s3://b/t/*.parquet", files, false)
            .await
            .unwrap();
        let reference = TableReference {
            catalog: None,
            schema: None,
            table: "t".to_string(),
        };
        let parallelism = parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string();
        let mut properties = table.properties();
        properties.insert(parallelism, "10".to_string());
        // A plan of a table that is not listed has no sizes.
        let mut unsized_files = properties.clone();
        unsized_files.remove(SIZES_PROPERTY).unwrap();
        let factory = FilesConnectorFactory::new(Arc::clone(&storage));
        for (properties, partitions, most_rows) in
            [(properties, 10 + 1, 2_000), (unsized_files, 5 + 5, 4_000)]
        {
            let source = factory
                .create_data_source(&reference, &table.schema(), &properties)
                .await
                .unwrap();
            assert_eq!(source.partition_count(), partitions);
            let mut rows = 0;
            for partition in 0..partitions {
                let mut stream = source
                    .scan(&ScanContext::default(), partition)
                    .await
                    .unwrap();
                let mut read = 0;
                while let Some(batch) = stream.next().await {
                    read += batch.unwrap().num_rows();
                }
                assert!(read <= most_rows, "partition {partition} has {read} rows");
                rows += read;
            }
            assert_eq!(rows, 20_001);
        }
    }

    /// Wildcards search the directory literally named before them: the `%`
    /// of a Hive partition directory is part of its name.
    #[tokio::test]
    async fn wildcards_search_a_directory_by_its_literal_name() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let storage = StorageRegistry::new();
        storage.register_store("s3://b", Arc::clone(&store));
        for key in [
            "t/ts=2026-12-24 10%3A00/a.csv",
            "t/ts=2026-12-24 10%3A00/b.csv",
            "t/ts=2026-12-24 11%3A00/c.csv",
        ] {
            let key = ObjectPath::parse(key).unwrap();
            store.put(&key, "x\n1\n".into()).await.unwrap();
        }
        let found = list_files(&storage, "s3://b/t/ts=2026-12-24 10%3A00/*.csv")
            .await
            .unwrap();
        let uris: Vec<&str> = found.iter().map(|f| f.uri.as_str()).collect();
        assert_eq!(
            uris,
            [
                "s3://b/t/ts=2026-12-24 10%3A00/a.csv",
                "s3://b/t/ts=2026-12-24 10%3A00/b.csv",
            ]
        );
        for file in &found {
            let (store, path) = open(&storage, &file.uri).unwrap();
            assert_eq!(store.head(&path).await.unwrap().size, 4, "{}", file.uri);
        }
    }
}
