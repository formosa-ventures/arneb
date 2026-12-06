//! `arneb.Result`: a statement's result, embedded or remote. It holds the
//! result's Arrow batches; `to_arrow()`, `df()`, `pl()` and
//! `__arrow_c_stream__` hand them over without copying, and the `fetch`
//! methods read rows as Python values from a cursor that only they move.

use std::sync::Mutex;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, SchemaRef};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict, PyList, PyTuple};

use crate::to_python::Converter;
use crate::{arrow_capsule, types};

/// The result of a statement.
#[pyclass(module = "arneb", name = "Result", frozen)]
pub(crate) struct QueryResult {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    num_rows: usize,
    /// Where `fetch*` reads next: (batch, row in batch).
    position: Mutex<(usize, usize)>,
    /// Whether the server dropped rows (remote results only).
    truncated: bool,
}

impl QueryResult {
    pub(crate) fn new(schema: SchemaRef, batches: Vec<RecordBatch>, truncated: bool) -> Self {
        let num_rows = batches.iter().map(RecordBatch::num_rows).sum();
        Self {
            schema,
            batches,
            num_rows,
            position: Mutex::new((0, 0)),
            truncated,
        }
    }

    /// Up to `limit` rows from the cursor, as tuples.
    fn take<'py>(&self, py: Python<'py>, limit: usize) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        let mut position = self.position.lock().unwrap_or_else(|e| e.into_inner());
        let mut converter = Converter::new(py)?;
        let mut rows = Vec::new();
        while rows.len() < limit {
            let (b, r) = *position;
            let Some(batch) = self.batches.get(b) else {
                break;
            };
            if r >= batch.num_rows() {
                *position = (b + 1, 0);
                continue;
            }
            rows.push(converter.row(batch.columns(), r)?);
            *position = (b, r + 1);
        }
        Ok(rows)
    }

    fn dtype(&self, i: usize) -> &DataType {
        self.schema.field(i).data_type()
    }
}

#[pymethods]
impl QueryResult {
    /// The column names.
    #[getter]
    fn columns(&self) -> Vec<String> {
        self.schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// The column types, as Trino spells them (`bigint`, `decimal(12,2)`).
    #[getter]
    fn types(&self) -> Vec<String> {
        (0..self.schema.fields().len())
            .map(|i| types::sql_name(self.dtype(i)))
            .collect()
    }

    /// DB-API `description`: per column `(name, type_code, display_size,
    /// internal_size, precision, scale, null_ok)`. `type_code` is the type
    /// name (`types`), equal to one of the module's type objects (`NUMBER`,
    /// `STRING`, `DATETIME`, `BINARY`).
    #[getter]
    fn description<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        self.schema
            .fields()
            .iter()
            .map(|field| {
                let (precision, scale) = match field.data_type() {
                    DataType::Decimal32(p, s)
                    | DataType::Decimal64(p, s)
                    | DataType::Decimal128(p, s)
                    | DataType::Decimal256(p, s) => (Some(*p), Some(*s)),
                    _ => (None, None),
                };
                let tuple = (
                    field.name().as_str(),
                    types::sql_name(field.data_type()),
                    None::<i64>,
                    None::<i64>,
                    precision,
                    scale,
                    field.is_nullable(),
                );
                tuple.into_pyobject(py)
            })
            .collect()
    }

    /// How many rows the result has.
    #[getter]
    fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Whether the server dropped rows beyond its `max_rows` or byte
    /// limits, or cut values longer than its `max_cell_bytes` (a remote
    /// result); always `False` embedded.
    #[getter]
    fn truncated(&self) -> bool {
        self.truncated
    }

    fn __len__(&self) -> usize {
        self.num_rows
    }

    /// The next row as a tuple, or `None` after the last.
    fn fetchone<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        Ok(self.take(py, 1)?.pop())
    }

    /// The next `size` rows (default 1), fewer at the end.
    #[pyo3(signature = (size = 1))]
    fn fetchmany<'py>(&self, py: Python<'py>, size: usize) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, self.take(py, size)?)
    }

    /// The rows not fetched yet.
    fn fetchall<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, self.take(py, usize::MAX)?)
    }

    fn __iter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyTuple>>> {
        self.fetchone(py)
    }

    /// The Arrow PyCapsule stream interface: the whole result (whatever
    /// was fetched), shared without copying. `requested_schema` is
    /// ignored, as the interface allows.
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        arrow_capsule::export(py, self.schema.clone(), self.batches.clone())
    }

    /// The whole result as a `pyarrow.Table`, zero-copy.
    fn to_arrow<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let pyarrow = import_optional(py, "pyarrow", "to_arrow()", "pyarrow")?;
        pyarrow
            .getattr("RecordBatchReader")?
            .call_method1("from_stream", (slf,))?
            .call_method0("read_all")
    }

    /// The whole result as a `pyarrow.RecordBatchReader`.
    fn arrow_reader<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let pyarrow = import_optional(py, "pyarrow", "arrow_reader()", "pyarrow")?;
        pyarrow
            .getattr("RecordBatchReader")?
            .call_method1("from_stream", (slf,))
    }

    /// The whole result as a pandas DataFrame (through pyarrow). Integer
    /// columns become pandas' nullable integer dtypes (`Int64`, ...), so a
    /// column with NULLs stays exact instead of turning into `float64`.
    fn df<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let pandas = import_optional(py, "pandas", "df()", "pandas")?;
        let table = Self::to_arrow(slf)?;
        let pyarrow = py.import("pyarrow")?;
        let mapping = PyDict::new(py);
        for (arrow, dtype) in [
            ("int8", "Int8Dtype"),
            ("int16", "Int16Dtype"),
            ("int32", "Int32Dtype"),
            ("int64", "Int64Dtype"),
            ("uint8", "UInt8Dtype"),
            ("uint16", "UInt16Dtype"),
            ("uint32", "UInt32Dtype"),
            ("uint64", "UInt64Dtype"),
        ] {
            mapping.set_item(
                pyarrow.getattr(arrow)?.call0()?,
                pandas.getattr(dtype)?.call0()?,
            )?;
        }
        let kwargs = PyDict::new(py);
        kwargs.set_item("types_mapper", mapping.getattr("get")?)?;
        table.call_method("to_pandas", (), Some(&kwargs))
    }

    /// The whole result as a polars DataFrame, zero-copy.
    fn pl<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let polars = import_optional(slf.py(), "polars", "pl()", "polars")?;
        match polars.getattr("DataFrame")?.call1((slf,)) {
            Ok(df) => Ok(df),
            // A polars that does not read `__arrow_c_stream__` yet: through
            // pyarrow, still without copying.
            Err(_) => polars.getattr("from_arrow")?.call1((Self::to_arrow(slf)?,)),
        }
    }

    fn __repr__(&self) -> String {
        let columns: Vec<String> = self
            .schema
            .fields()
            .iter()
            .map(|f| format!("{} {}", f.name(), types::sql_name(f.data_type())))
            .collect();
        format!(
            "<arneb.Result: {} row{}, columns ({})>",
            self.num_rows,
            if self.num_rows == 1 { "" } else { "s" },
            columns.join(", ")
        )
    }
}

/// `module`, or an ImportError saying which extra installs it.
fn import_optional<'py>(
    py: Python<'py>,
    module: &str,
    method: &str,
    extra: &str,
) -> PyResult<Bound<'py, PyModule>> {
    py.import(module).map_err(|e| {
        let err = pyo3::exceptions::PyImportError::new_err(format!(
            "{method} needs {module}: pip install 'arneb[{extra}]'"
        ));
        err.set_cause(py, Some(e));
        err
    })
}
