use std::{sync::Mutex, time::Duration};

use fsspec_data::sink::{DataSink, DataWriter, RecoveryAction, WriteMode};
use fsspec_db::{
    ipc_to_arrow, PostgresTableSink, SqliteSinkOptions, SqliteTableSink, SqliteTableWriter,
};
use fsspec_rs::{ErrorKind, OperationError};
use pyo3::{
    exceptions::{
        PyFileExistsError, PyFileNotFoundError, PyNotImplementedError, PyOSError,
        PyPermissionError, PyValueError,
    },
    prelude::*,
};
use serde::Serialize;

fn py_error(error: OperationError) -> PyErr {
    let message = error.to_string();
    let exception = match error.kind() {
        ErrorKind::Invalid => PyValueError::new_err(message),
        ErrorKind::NotFound => PyFileNotFoundError::new_err(message),
        ErrorKind::AlreadyExists => PyFileExistsError::new_err(message),
        ErrorKind::PermissionDenied => PyPermissionError::new_err(message),
        ErrorKind::NotSupported => PyNotImplementedError::new_err(message),
        _ => PyOSError::new_err(message),
    };
    Python::attach(|py| {
        let value = exception.value(py);
        let _ = value.setattr("kind", error.kind().as_str());
        let _ = value.setattr("retry_safe", error.retry_safe());
    });
    exception
}
fn json(value: impl Serialize) -> PyResult<String> {
    serde_json::to_string(&value).map_err(|e| PyValueError::new_err(e.to_string()))
}

#[pyclass(name = "RustSqliteSink")]
pub struct PySqliteSink {
    inner: SqliteTableSink,
}
#[pymethods]
impl PySqliteSink {
    #[new]
    fn new(database: &str, table: &str) -> PyResult<Self> {
        Ok(Self {
            inner: SqliteTableSink::new(database, table).map_err(py_error)?,
        })
    }
    fn open_writer(
        &self,
        py: Python<'_>,
        schema: Vec<u8>,
        mode: &str,
        max_batch_bytes: usize,
        busy_timeout: f64,
    ) -> PyResult<PySqliteWriter> {
        open_writer(&self.inner, py, schema, mode, max_batch_bytes, busy_timeout)
    }
    fn resolve(&self, py: Python<'_>, token: &str) -> PyResult<String> {
        let token =
            serde_json::from_str(token).map_err(|e| PyValueError::new_err(e.to_string()))?;
        py.detach(|| json(self.inner.resolve(&token).map_err(py_error)?))
    }
}
#[pyclass(name = "RustPostgresSink")]
pub struct PyPostgresSink {
    inner: PostgresTableSink,
}
#[pymethods]
impl PyPostgresSink {
    #[new]
    fn new(dsn: &str, schema: &str, table: &str) -> PyResult<Self> {
        Ok(Self {
            inner: PostgresTableSink::new(dsn, schema, table).map_err(py_error)?,
        })
    }
    fn open_writer(
        &self,
        py: Python<'_>,
        schema: Vec<u8>,
        mode: &str,
        max_batch_bytes: usize,
        busy_timeout: f64,
    ) -> PyResult<PySqliteWriter> {
        open_writer(&self.inner, py, schema, mode, max_batch_bytes, busy_timeout)
    }
    fn resolve(&self, py: Python<'_>, token: &str) -> PyResult<String> {
        let token =
            serde_json::from_str(token).map_err(|e| PyValueError::new_err(e.to_string()))?;
        py.detach(|| json(self.inner.resolve(&token).map_err(py_error)?))
    }
}
fn open_writer(
    sink: &(impl DataSink<Options = SqliteSinkOptions, Writer = SqliteTableWriter> + Sync),
    py: Python<'_>,
    schema: Vec<u8>,
    mode: &str,
    max_batch_bytes: usize,
    busy_timeout: f64,
) -> PyResult<PySqliteWriter> {
    let mode = match mode {
        "create" => WriteMode::Create,
        "append" => WriteMode::Append,
        "replace" => WriteMode::Replace,
        _ => {
            return Err(PyValueError::new_err(
                "mode must be create, append, or replace",
            ))
        }
    };
    let timeout = Duration::try_from_secs_f64(busy_timeout)
        .map_err(|_| PyValueError::new_err("busy_timeout must be finite and nonnegative"))?;
    py.detach(|| {
        let reader = ipc_to_arrow(schema).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let writer = sink
            .open_writer(
                reader.schema(),
                mode,
                SqliteSinkOptions {
                    max_batch_bytes,
                    busy_timeout: timeout,
                },
            )
            .map_err(py_error)?;
        Ok(PySqliteWriter {
            inner: Mutex::new(writer),
        })
    })
}
#[pyclass(name = "RustSqliteWriter")]
pub struct PySqliteWriter {
    inner: Mutex<SqliteTableWriter>,
}
impl PySqliteWriter {
    fn with<T: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut SqliteTableWriter) -> PyResult<T> + Send,
    ) -> PyResult<T> {
        py.detach(|| {
            let mut writer = self
                .inner
                .lock()
                .map_err(|_| PyOSError::new_err("writer lock poisoned"))?;
            f(&mut writer)
        })
    }
}
#[pymethods]
impl PySqliteWriter {
    #[getter]
    fn position(&self, py: Python<'_>) -> PyResult<u64> {
        self.with(py, |w| Ok(w.position()))
    }
    #[getter]
    fn recovery_token(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |w| json(w.recovery_token()))
    }
    fn write_batch(
        &self,
        py: Python<'_>,
        data: Vec<u8>,
        expected_position: u64,
        key: &str,
    ) -> PyResult<String> {
        self.with(py, |w| {
            let mut batches =
                ipc_to_arrow(data).map_err(|e| PyValueError::new_err(e.to_string()))?;
            let batch = batches
                .next()
                .ok_or_else(|| PyValueError::new_err("expected one batch"))?
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
            if batches.next().is_some() {
                return Err(PyValueError::new_err("expected one batch"));
            }
            json(
                w.write_batch(expected_position, key, &batch)
                    .map_err(py_error)?,
            )
        })
    }
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.flush().map_err(py_error))
    }
    fn commit(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |w| json(w.commit().map_err(py_error)?))
    }
    fn finish(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |w| json(w.finish().map_err(py_error)?))
    }
    fn abort(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.abort().map_err(py_error))
    }
    fn resolve(&self, py: Python<'_>, retry: bool) -> PyResult<String> {
        self.with(py, |w| {
            json(
                w.resolve(if retry {
                    RecoveryAction::Retry
                } else {
                    RecoveryAction::Observe
                })
                .map_err(py_error)?,
            )
        })
    }
}
