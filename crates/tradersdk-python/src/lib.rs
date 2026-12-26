//! The native module of the Python package `tradersdk`: texts in, texts out.
//!
//! `bindings/python` turns the texts into types. Nothing else imports this module.

use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::{future_into_py, get_runtime};
use std::sync::Arc;
use tradersdk_core::ExchangeError;

pyo3::create_exception!(
    _native,
    Failure,
    PyException,
    "An error of the library. Its argument is the ErrorInfo as JSON."
);

fn failure(error: ExchangeError) -> PyErr {
    Failure::new_err(tradersdk_bindings::error_json(&error))
}

/// One market of one exchange.
#[pyclass(frozen, module = "tradersdk._native")]
struct Client(Arc<tradersdk_bindings::Client>);

#[pymethods]
impl Client {
    #[new]
    fn new(settings: &str) -> PyResult<Self> {
        let _runtime = get_runtime().enter();
        let client = tradersdk_bindings::Client::open(settings).map_err(failure)?;
        Ok(Self(Arc::new(client)))
    }

    /// The ExchangeInfo as JSON.
    #[getter]
    fn info(&self) -> &str {
        self.0.info()
    }

    /// Make a call. Cancelling the future stops a call that only reads.
    fn call<'py>(
        &self,
        py: Python<'py>,
        method: String,
        params: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.0.clone();
        future_into_py(py, async move {
            client.call(&method, &params).await.map_err(failure)
        })
    }

    /// Open a stream.
    fn subscribe<'py>(
        &self,
        py: Python<'py>,
        stream: String,
        params: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.0.clone();
        future_into_py(py, async move {
            let events = client.subscribe(&stream, &params).await;
            Ok(Events(Arc::new(events.map_err(failure)?)))
        })
    }

    fn close(&self) {
        // The connections end inside of the runtime they live in.
        let _runtime = get_runtime().enter();
        self.0.close();
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.close();
    }
}

/// An open stream.
#[pyclass(frozen, module = "tradersdk._native")]
struct Events(Arc<tradersdk_bindings::Events>);

#[pymethods]
impl Events {
    /// The next event as JSON, or None at the end.
    fn next<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let events = self.0.clone();
        future_into_py(py, async move { Ok(events.next().await) })
    }

    fn close(&self) {
        self.0.close();
    }
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.enable_all().thread_name("tradersdk");
    pyo3_async_runtimes::tokio::init(runtime);
    module.add("version", tradersdk_bindings::VERSION)?;
    module.add("exchanges", tradersdk_bindings::exchanges())?;
    module.add("Failure", module.py().get_type::<Failure>())?;
    module.add_class::<Client>()?;
    module.add_class::<Events>()
}
