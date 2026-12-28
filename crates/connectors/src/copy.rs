//! `COPY ... TO`: a query's rows written to a Parquet, CSV or
//! newline-delimited JSON file, local or in an object store.
//!
//! Rows go to a temporary file as they arrive, so a large result is never
//! held in memory. A local file is written next to its destination and
//! renamed into place when the query finishes; an object-store file is
//! uploaded then. Either way the destination is untouched until the whole
//! result has been written, and a failed query leaves it as it was.
//!
//! Batches are encoded on the thread that drives the query, as rows sent
//! to a client are; only reading the finished file for an upload is moved
//! off the async threads.

use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom};
use std::sync::Arc;

use arneb_catalog::{FileSink, FileWriteRequest};
use arneb_common::error::CatalogError;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tempfile::NamedTempFile;

use crate::files::FileCheck;
use crate::storage::{split_uri, StorageRegistry, StorageUri};

/// The format a `COPY ... TO` writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Parquet,
    Csv { header: bool, delimiter: u8 },
    Json,
}

impl Format {
    fn of(request: &FileWriteRequest) -> Result<Self, CatalogError> {
        let extension = request
            .path
            .rsplit('/')
            .next()
            .and_then(|name| name.rsplit_once('.'))
            .map(|(_, e)| e.to_ascii_lowercase())
            .unwrap_or_default();
        let name = match &request.format {
            Some(format) => format.to_ascii_lowercase(),
            None => match extension.as_str() {
                "parquet" | "parq" => "parquet".to_string(),
                "csv" | "tsv" => "csv".to_string(),
                "json" | "jsonl" | "ndjson" => "json".to_string(),
                _ => {
                    return Err(CatalogError::Files(format!(
                        "cannot tell the format of '{}' from its extension: add \
                         (FORMAT parquet), (FORMAT csv) or (FORMAT json)",
                        request.path
                    )))
                }
            },
        };
        let format = match name.as_str() {
            "parquet" => Format::Parquet,
            "csv" => {
                let delimiter = match request.delimiter {
                    Some(c) if c.is_ascii() => c as u8,
                    Some(c) => {
                        return Err(CatalogError::Files(format!(
                            "COPY: DELIMITER must be one ASCII character, not '{c}'"
                        )))
                    }
                    None if extension == "tsv" => b'\t',
                    None => b',',
                };
                Format::Csv {
                    header: request.header.unwrap_or(true),
                    delimiter,
                }
            }
            "json" | "ndjson" => Format::Json,
            other => {
                return Err(CatalogError::Files(format!(
                    "COPY: unknown format {other}: use parquet, csv or json"
                )))
            }
        };
        let csv_options = request.header.is_some() || request.delimiter.is_some();
        if csv_options && !matches!(format, Format::Csv { .. }) {
            return Err(CatalogError::Files(
                "COPY: HEADER and DELIMITER apply only to FORMAT csv".to_string(),
            ));
        }
        if matches!(format, Format::Csv { .. }) {
            let nested = request.schema.fields().iter().find(|f| {
                let data_type = match f.data_type() {
                    DataType::Dictionary(_, value) => value.as_ref(),
                    other => other,
                };
                data_type.is_nested()
            });
            if let Some(field) = nested {
                return Err(CatalogError::Files(format!(
                    "COPY: CSV cannot hold column {} of type {}: write Parquet or JSON, \
                     or turn the column into text in the query",
                    field.name(),
                    field.data_type()
                )));
            }
        }
        Ok(format)
    }
}

/// Where the finished file goes.
enum Destination {
    /// A local file, renamed into place from a temporary file beside it.
    Local(std::path::PathBuf),
    /// An object, uploaded from a local temporary file.
    Object {
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    },
}

/// Opens the sink for one `COPY ... TO`. With `check`, the file written is
/// the one it answers with.
pub(crate) fn create(
    storage: &StorageRegistry,
    request: &FileWriteRequest,
    check: Option<&FileCheck>,
) -> Result<Box<dyn FileSink>, CatalogError> {
    let allowed = check
        .map(|check| check(&request.path, "write"))
        .transpose()?;
    let (scheme, bucket, path) = split_uri(&request.path);
    if bucket.contains(['*', '?', '[']) || path.contains(['*', '?', '[']) {
        return Err(CatalogError::Files(format!(
            "cannot write '{}': COPY writes one file, so its path has no wildcards",
            request.path
        )));
    }
    let format = Format::of(request)?;
    let uri = match allowed {
        Some(uri) => uri,
        // A symlink is written through, as by the system, not replaced.
        None => StorageUri::parse(&request.path)
            .and_then(StorageUri::follow_symlinks)
            .map_err(|e| CatalogError::Files(format!("cannot write '{}': {e}", request.path)))?,
    };
    let local = uri.local_file();
    // Refused before the query runs, and before a temporary file is made
    // beside it: beside a directory that is a root is outside the root.
    let last_name = request.path.rsplit(|c| scheme.separates(c)).next();
    if matches!(last_name, Some("" | ".")) || local.as_ref().is_some_and(|file| file.is_dir()) {
        return Err(CatalogError::Files(format!(
            "cannot write '{}': it names a directory",
            request.path
        )));
    }
    let destination = match local {
        Some(file) => Destination::Local(file),
        None => Destination::Object {
            store: storage
                .get_store(&uri)
                .map_err(|e| CatalogError::Files(e.to_string()))?,
            path: uri.object_path(),
        },
    };
    let display = request.path.clone();
    let temp = temp_file(&destination, &display)?;
    Ok(Box::new(CopySink {
        display,
        format,
        destination,
        temp,
        writer: None,
    }))
}

/// A temporary file for `destination`: beside a local file (so it can be
/// renamed into place), in the temporary directory for an object.
fn temp_file(destination: &Destination, display: &str) -> Result<NamedTempFile, CatalogError> {
    let made = match destination {
        Destination::Local(path) => {
            let dir = match path.parent() {
                Some(dir) if !dir.as_os_str().is_empty() => dir.to_path_buf(),
                _ => std::path::PathBuf::from("."),
            };
            let made = new_file_builder().tempfile_in(&dir);
            if let Err(e) = &made {
                if e.kind() == std::io::ErrorKind::NotFound {
                    // The path is wrong, not the disk: the user's to fix.
                    return Err(CatalogError::Files(format!(
                        "cannot write '{display}': directory '{}' does not exist",
                        dir.display()
                    )));
                }
            }
            made
        }
        // Private to the server until it is uploaded.
        Destination::Object { .. } => tempfile::Builder::new().prefix("arneb-copy-").tempfile(),
    };
    // The error's own text names the temporary file, not the destination.
    made.map_err(|e| {
        CatalogError::FileWrite(format!(
            "cannot write '{display}': {}",
            std::io::Error::from(e.kind())
        ))
    })
}

/// A builder for the temporary file a local destination is renamed from:
/// created with the mode any new file gets (`0666` less the umask), not
/// the `0600` of a private temporary file, as it becomes the destination.
fn new_file_builder() -> tempfile::Builder<'static, 'static> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(".arneb-copy-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    builder
}

/// Parquet row groups are closed once their encoded data reaches this, so
/// a wide result does not hold a whole row group of rows in memory.
const PARQUET_ROW_GROUP_BYTES: usize = 64 * 1024 * 1024;

/// The open writer of one format.
enum Writer {
    Parquet(ArrowWriter<BufWriter<File>>),
    Csv(arrow_csv::Writer<BufWriter<File>>),
    Json(arrow_json::Writer<BufWriter<File>, arrow_json::writer::LineDelimited>),
}

struct CopySink {
    display: String,
    format: Format,
    destination: Destination,
    temp: NamedTempFile,
    /// Opened on the first batch, from that batch's schema.
    writer: Option<Writer>,
}

impl CopySink {
    fn error(&self, e: impl std::fmt::Display) -> CatalogError {
        CatalogError::FileWrite(format!("cannot write '{}': {e}", self.display))
    }

    fn open(&mut self, schema: SchemaRef) -> Result<(), CatalogError> {
        let file = self.temp.reopen().map_err(|e| self.error(e))?;
        file.set_len(0).map_err(|e| self.error(e))?;
        let out = BufWriter::new(file);
        self.writer = Some(match self.format {
            Format::Parquet => {
                let properties = WriterProperties::builder()
                    .set_compression(Compression::SNAPPY)
                    .build();
                Writer::Parquet(
                    ArrowWriter::try_new(out, schema, Some(properties))
                        .map_err(|e| self.error(e))?,
                )
            }
            Format::Csv { header, delimiter } => Writer::Csv(
                arrow_csv::WriterBuilder::new()
                    .with_header(header)
                    .with_delimiter(delimiter)
                    .build(out),
            ),
            // `null`s are written, so every object has every column.
            Format::Json => Writer::Json(
                arrow_json::WriterBuilder::new()
                    .with_explicit_nulls(true)
                    .build::<_, arrow_json::writer::LineDelimited>(out),
            ),
        });
        Ok(())
    }

    /// Closes the writer, leaving the whole file in the temporary file.
    fn close(&mut self, schema: SchemaRef) -> Result<(), CatalogError> {
        if self.writer.is_none() {
            // No rows: the file still gets its columns (a Parquet schema,
            // a CSV header).
            self.open(Arc::clone(&schema))?;
            if let Some(Writer::Csv(writer)) = &mut self.writer {
                writer
                    .write(&RecordBatch::new_empty(schema))
                    .map_err(|e| self.error(e))?;
            }
        }
        let out = match self.writer.take().expect("opened above") {
            Writer::Parquet(writer) => writer.into_inner().map_err(|e| self.error(e))?,
            Writer::Csv(writer) => writer.into_inner(),
            Writer::Json(mut writer) => {
                writer.finish().map_err(|e| self.error(e))?;
                writer.into_inner()
            }
        };
        let file = out.into_inner().map_err(|e| self.error(e.error()))?;
        file.sync_all().map_err(|e| self.error(e))
    }
}

#[async_trait]
impl FileSink for CopySink {
    fn write(&mut self, batch: &RecordBatch) -> Result<(), CatalogError> {
        if self.writer.is_none() {
            self.open(batch.schema())?;
        }
        let result = match self.writer.as_mut().expect("opened above") {
            Writer::Parquet(writer) => writer
                .write(batch)
                .and_then(|()| {
                    if writer.in_progress_size() >= PARQUET_ROW_GROUP_BYTES {
                        writer.flush()
                    } else {
                        Ok(())
                    }
                })
                .map_err(|e| e.to_string()),
            Writer::Csv(writer) => writer.write(batch).map_err(|e| e.to_string()),
            Writer::Json(writer) => writer.write(batch).map_err(|e| e.to_string()),
        };
        result.map_err(|e| self.error(e))
    }

    fn reset(&mut self) -> Result<(), CatalogError> {
        self.writer = None;
        let file = self.temp.reopen().map_err(|e| self.error(e))?;
        file.set_len(0).map_err(|e| self.error(e))
    }

    async fn finish(mut self: Box<Self>, schema: SchemaRef) -> Result<(), CatalogError> {
        self.close(schema)?;
        let CopySink {
            display,
            destination,
            temp,
            ..
        } = *self;
        let error = |e: &dyn std::fmt::Display| {
            CatalogError::FileWrite(format!("cannot write '{display}': {e}"))
        };
        match destination {
            Destination::Local(path) => {
                // A replaced file keeps its mode; a new one has the mode it
                // was created with.
                if let Ok(existing) = std::fs::metadata(&path) {
                    std::fs::set_permissions(temp.path(), existing.permissions())
                        .map_err(|e| error(&e))?;
                }
                temp.persist(&path).map_err(|e| error(&e.error))?;
            }
            Destination::Object { store, path } => {
                let mut file = temp.reopen().map_err(|e| error(&e))?;
                file.seek(SeekFrom::Start(0)).map_err(|e| error(&e))?;
                let mut upload = object_store::buffered::BufWriter::new(store, path);
                loop {
                    // Read the next chunk off the async threads.
                    let (back, chunk) = tokio::task::spawn_blocking(move || {
                        let mut chunk = vec![0u8; 8 * 1024 * 1024];
                        let read = file.read(&mut chunk).map(|n| {
                            chunk.truncate(n);
                            chunk
                        });
                        (file, read)
                    })
                    .await
                    .map_err(|e| error(&e))?;
                    file = back;
                    let chunk = chunk.map_err(|e| error(&e))?;
                    if chunk.is_empty() {
                        break;
                    }
                    if let Err(e) = upload.put(Bytes::from(chunk)).await {
                        let _ = upload.abort().await;
                        return Err(error(&e));
                    }
                }
                use tokio::io::AsyncWriteExt;
                upload.shutdown().await.map_err(|e| error(&e))?;
                // The temporary file is removed when `temp` drops.
                drop(temp);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};

    /// Copies a result with the column `x` and no rows to `path`, as CSV.
    async fn copy(path: &std::path::Path) -> Result<(), CatalogError> {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let request = FileWriteRequest {
            path: path.to_str().unwrap().to_string(),
            format: Some("csv".to_string()),
            header: None,
            delimiter: None,
            schema: Arc::clone(&schema),
        };
        create(&StorageRegistry::new(), &request, None)?
            .finish(schema)
            .await
    }

    /// The names in the directory `dir`, in order.
    fn names(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    /// As when the system opens it, a symlink is written through: the file
    /// it leads to is replaced, or made, and the symlink stays.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_symlink_is_written_through() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let at = |path: &str| dir.path().join(path);
        std::fs::create_dir_all(at("data/deep")).unwrap();
        std::fs::write(at("data/old.csv"), "old").unwrap();
        symlink("data/old.csv", at("old.csv")).unwrap();
        symlink("data/new.csv", at("new.csv")).unwrap();
        symlink("data/deep", at("deep")).unwrap();
        for (path, file) in [
            ("old.csv", "data/old.csv"),
            ("new.csv", "data/new.csv"),
            ("deep/../up.csv", "data/up.csv"),
        ] {
            copy(&at(path)).await.unwrap();
            assert_eq!(std::fs::read_to_string(at(file)).unwrap(), "x\n", "{path}");
        }
        assert!(at("old.csv").is_symlink() && at("new.csv").is_symlink());
        assert_eq!(names(&at("data")), ["deep", "new.csv", "old.csv", "up.csv"]);
        assert_eq!(names(dir.path()), ["data", "deep", "new.csv", "old.csv"]);

        symlink("b.csv", at("a.csv")).unwrap();
        symlink("a.csv", at("b.csv")).unwrap();
        let err = copy(&at("a.csv")).await.unwrap_err().to_string();
        assert!(err.contains("cannot write"), "{err}");
    }

    /// A path of a directory is refused before the query runs, and is not
    /// taken for a file of that name.
    #[tokio::test]
    async fn a_directory_is_not_written_to() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        for path in ["sub", "sub/", "sub/..", "new/", "new/."] {
            let err = copy(&dir.path().join(path)).await.unwrap_err();
            assert!(matches!(err, CatalogError::Files(_)), "{path}: {err}");
            assert!(err.to_string().contains("names a directory"), "{err}");
        }
        assert_eq!(names(dir.path()), ["sub"]);
    }
}
