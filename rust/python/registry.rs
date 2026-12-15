//! Puts this extension's protocols in the registry every extension in the process shares.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
#[cfg(not(feature = "capi"))]
use pyo3::types::PyCapsule;

/// Whether the protocols went into the shared `libfsspec` rather than a registry
/// compiled into this extension.
pub const LINKED_TO_LIBFSSPEC: bool = cfg!(feature = "capi");

// Direct builds have no shared library. Use the Python registry capsule there.
#[cfg(not(feature = "capi"))]
fn install_data_registry(py: Python<'_>) -> PyResult<()> {
    let module = py.import("fsspec_data.fsspec_data")?;
    let capsule = module.getattr("_registry_v1")?;
    let handle = capsule
        .cast::<PyCapsule>()?
        .pointer_checked(Some(c"fsspec_data.registry.v1"))?
        .cast::<fsspec_data::registry_abi::Handle>();
    // The named capsule owns a v1 handle. Installation retains it in this module.
    unsafe { fsspec_data::registry_abi::install_shared_registry(handle.as_ref()) }
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

pub fn register(_py: Python<'_>) -> PyResult<()> {
    #[cfg(feature = "capi")]
    {
        fsspec_sys::use_shared_registry();
        fsspec_data_sys::use_shared_registry()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    }
    #[cfg(not(feature = "capi"))]
    install_data_registry(_py)?;
    ::fsspec_db::factories()
        .into_iter()
        .try_for_each(|(protocol, factory)| fsspec_rs::try_register_filesystem(protocol, factory))
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

/// Whether this extension registered its protocols in the shared `libfsspec`.
#[pyfunction]
pub fn linked_to_libfsspec() -> bool {
    LINKED_TO_LIBFSSPEC
}
