use pyo3::prelude::*;

mod database;
mod dialect;
mod registry;
mod sink;
mod types;

#[pymodule]
fn fsspec_db(m: &Bound<PyModule>) -> PyResult<()> {
    dialect::register(m)?;
    registry::register(m.py())?;
    m.add_class::<sink::PySqliteSink>()?;
    m.add_class::<sink::PyPostgresSink>()?;
    m.add_class::<sink::PySqliteWriter>()?;
    m.add_function(wrap_pyfunction!(registry::linked_to_libfsspec, m)?)?;
    m.add_class::<database::PyDatabaseFs>()?;
    m.add_class::<database::PyDbFile>()?;
    m.add_class::<database::PySqliteDatabaseFs>()?;
    m.add_class::<database::PyPostgresDatabaseFs>()?;
    m.add_class::<database::PyMySqlDatabaseFs>()?;
    m.add_class::<types::PySchemaInfo>()?;
    m.add_class::<types::PyRelationInfo>()?;
    m.add_class::<types::PyColumnInfo>()?;
    m.add_class::<types::PyIndexInfo>()?;
    m.add_class::<types::PyConstraintInfo>()?;
    Ok(())
}
