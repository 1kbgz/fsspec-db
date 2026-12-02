use super::database::db_error_to_pyerr;
use fsspec_db::{Dialect, DialectRegistry, SqlDialect, DEFAULT_DIALECTS};
use pyo3::{prelude::*, types::PyModule};
use std::sync::Arc;

fn callback_error(e: PyErr) -> fsspec_db::DbError {
    fsspec_db::DbError::Other(format!("dialect callback failed: {e}"))
}
struct PythonDialect {
    object: Py<PyAny>,
    parser: String,
}
impl SqlDialect for PythonDialect {
    fn parser(&self) -> Box<dyn sqlparser::dialect::Dialect> {
        // Validated when registered; parser selection is immutable.
        sqlparser::dialect::dialect_from_str(&self.parser).unwrap()
    }
    fn quote_identifier(&self, identifier: &str) -> fsspec_db::Result<String> {
        Python::attach(|py| {
            self.object
                .bind(py)
                .call_method1("quote_identifier", (identifier,))?
                .extract()
        })
        .map_err(callback_error)
    }
    fn placeholder(&self, index: usize) -> fsspec_db::Result<String> {
        Python::attach(|py| {
            self.object
                .bind(py)
                .call_method1("placeholder", (index,))?
                .extract()
        })
        .map_err(callback_error)
    }
    fn paginate(
        &self,
        sql: String,
        limit: Option<u64>,
        offset: Option<u64>,
    ) -> fsspec_db::Result<String> {
        Python::attach(|py| {
            self.object
                .bind(py)
                .call_method1("paginate", (sql, limit, offset))?
                .extract()
        })
        .map_err(callback_error)
    }
}
#[pyclass]
struct NativeDialectRegistry(Option<DialectRegistry>);
impl NativeDialectRegistry {
    fn registry(&self) -> &DialectRegistry {
        self.0.as_ref().unwrap_or(&DEFAULT_DIALECTS)
    }
}
#[pymethods]
impl NativeDialectRegistry {
    #[new]
    fn new(shared: bool) -> Self {
        Self((!shared).then(DialectRegistry::new))
    }
    fn register(
        &self,
        name: &str,
        implementation: &Bound<'_, PyAny>,
        replace: bool,
    ) -> PyResult<()> {
        let protocols: Vec<String> = implementation.getattr("protocols")?.extract()?;
        let parser: String = implementation.getattr("parser")?.extract()?;
        if sqlparser::dialect::dialect_from_str(&parser).is_none() {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "unknown SQL parser dialect: {parser}"
            )));
        }
        for method in ["quote_identifier", "placeholder", "paginate"] {
            if !implementation.getattr(method)?.is_callable() {
                return Err(pyo3::exceptions::PyTypeError::new_err(format!(
                    "{method} must be callable"
                )));
            }
        }
        self.registry()
            .register(
                name,
                protocols,
                Arc::new(PythonDialect {
                    object: implementation.clone().unbind(),
                    parser,
                }),
                replace,
            )
            .map_err(db_error_to_pyerr)
    }
    fn registered(&self, name: &str) -> PyResult<bool> {
        self.registry().registered(name).map_err(db_error_to_pyerr)
    }
    fn names(&self) -> Vec<String> {
        self.registry().names()
    }
    fn get(&self, name: &str) -> PyResult<NativeDialect> {
        self.registry()
            .get(name)
            .map(NativeDialect)
            .map_err(db_error_to_pyerr)
    }
}
#[pyclass]
pub(super) struct NativeDialect(pub(super) Dialect);
#[pymethods]
impl NativeDialect {
    #[getter]
    fn name(&self) -> &str {
        self.0.as_str()
    }
    #[getter]
    fn protocols(&self) -> Vec<String> {
        self.0.protocols().iter().map(|s| s.to_string()).collect()
    }
    fn quote_identifier(&self, identifier: &str) -> PyResult<String> {
        fsspec_db::quote_identifier(&self.0, identifier).map_err(db_error_to_pyerr)
    }
    fn placeholder(&self, index: usize) -> PyResult<String> {
        fsspec_db::sql::placeholder(&self.0, index).map_err(db_error_to_pyerr)
    }
    fn validate_predicate(&self, predicate: &str) -> PyResult<String> {
        fsspec_db::sql::validate_predicate(&self.0, predicate).map_err(db_error_to_pyerr)
    }
    #[pyo3(signature=(schema, relation, *, columns=Vec::new(), limit=None, offset=None, where_clause=None))]
    fn select_sql(
        &self,
        schema: &str,
        relation: &str,
        columns: Vec<String>,
        limit: Option<u64>,
        offset: Option<u64>,
        where_clause: Option<String>,
    ) -> PyResult<String> {
        fsspec_db::select_sql(
            &self.0,
            schema,
            relation,
            &fsspec_db::SelectOptions {
                columns,
                limit,
                offset,
                where_clause,
            },
        )
        .map_err(db_error_to_pyerr)
    }
    fn _select_query(
        &self,
        schema: &str,
        relation: &str,
        query: Vec<(String, String)>,
    ) -> PyResult<String> {
        let options = fsspec_db::SelectOptions::from_query(&query).map_err(db_error_to_pyerr)?;
        fsspec_db::select_sql(&self.0, schema, relation, &options).map_err(db_error_to_pyerr)
    }
    fn insert_sql(
        &self,
        schema: &str,
        relation: &str,
        columns: Vec<String>,
        rows: usize,
    ) -> PyResult<String> {
        fsspec_db::insert_sql(&self.0, schema, relation, &columns, rows).map_err(db_error_to_pyerr)
    }
    fn paginate(&self, sql: String, limit: Option<u64>, offset: Option<u64>) -> PyResult<String> {
        fsspec_db::sql::paginate_sql(&self.0, sql, limit, offset).map_err(db_error_to_pyerr)
    }
}
pub(super) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeDialectRegistry>()?;
    DEFAULT_DIALECTS.set_discovery(Arc::new(|name| {
        Python::attach(|py| {
            py.import("fsspec_db.dialects")?
                .getattr("DEFAULT_DIALECTS")?
                .call_method1("_discover", (name,))
                .map(|_| ())
        })
        .map_err(callback_error)
    }));
    Ok(())
}
