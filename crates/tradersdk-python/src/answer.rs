//! Futures of asyncio for the calls.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyCFunction;
use pyo3::IntoPyObjectExt;
use std::future::Future;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::OnceLock;
use tokio::runtime::{Builder, Runtime};
use tokio::task::AbortHandle;

/// The threads that the calls run on.
pub fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        let mut threads = Builder::new_multi_thread();
        threads.enable_all().thread_name("tradersdk");
        threads.build().expect("the system starts threads")
    })
}

/// Start the work and return a future for the running loop. Cancelling the future
/// drops the work. Without a running loop nothing starts.
pub fn future<'py, T, W>(py: Python<'py>, start: impl FnOnce() -> W) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
    W: Future<Output = PyResult<T>> + Send + 'static,
{
    static LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let event_loop = LOOP.import(py, "asyncio", "get_running_loop")?.call0()?;
    let future = event_loop.call_method0(pyo3::intern!(py, "create_future"))?;
    let waiting = Waiting(Some((event_loop.unbind(), future.clone().unbind())));
    let _runtime = runtime().enter();
    let work = start();
    let work = tokio::spawn(async move {
        let value = work.await;
        waiting.answer(Box::new(|py| value?.into_py_any(py)));
    });
    let cancel = Cancel(work.abort_handle());
    future.call_method1(pyo3::intern!(py, "add_done_callback"), (cancel,))?;
    Ok(future)
}

type Value = Box<dyn FnOnce(Python<'_>) -> PyResult<Py<PyAny>> + Send>;

/// The loop and the future of a call that has no answer yet.
struct Waiting(Option<(Py<PyAny>, Py<PyAny>)>);

impl Waiting {
    fn answer(mut self, value: Value) {
        self.send(value);
    }

    fn send(&mut self, value: Value) {
        if let Some((event_loop, future)) = self.0.take() {
            let answer = Answer {
                event_loop,
                future,
                value,
            };
            // The thread that reads the answers has ended with Python.
            let _ = answers().send(answer);
        }
    }
}

/// The work was cancelled or has panicked. A reader must not wait for ever.
impl Drop for Waiting {
    fn drop(&mut self) {
        self.send(Box::new(|_| {
            Err(PyRuntimeError::new_err("the call ended without an answer"))
        }));
    }
}

struct Answer {
    event_loop: Py<PyAny>,
    future: Py<PyAny>,
    value: Value,
}

impl Answer {
    /// Hand the answer to the thread of the loop.
    fn deliver(self, py: Python<'_>) -> PyResult<()> {
        static SETTLE: PyOnceLock<Py<PyCFunction>> = PyOnceLock::new();
        let settle = SETTLE.get_or_try_init(py, || {
            wrap_pyfunction!(settle, py).map(|settle| settle.unbind())
        })?;
        let (value, failed) = match (self.value)(py) {
            Ok(value) => (value, false),
            Err(error) => (error.into_value(py).into_any(), true),
        };
        let deliver = pyo3::intern!(py, "call_soon_threadsafe");
        let arguments = (settle, self.future, value, failed);
        self.event_loop.call_method1(py, deliver, arguments)?;
        Ok(())
    }
}

#[pyfunction]
fn settle(future: &Bound<'_, PyAny>, value: &Bound<'_, PyAny>, failed: bool) -> PyResult<()> {
    if !future.call_method0("done")?.is_truthy()? {
        let settle = if failed {
            "set_exception"
        } else {
            "set_result"
        };
        future.call_method1(settle, (value,))?;
    }
    Ok(())
}

/// One thread hands out all answers. The threads of the calls never wait for the
/// lock of the interpreter.
fn answers() -> &'static Sender<Answer> {
    static ANSWERS: OnceLock<Sender<Answer>> = OnceLock::new();
    ANSWERS.get_or_init(|| {
        let (sender, answers) = channel();
        let thread = std::thread::Builder::new().name("tradersdk-answers".to_owned());
        let started = thread.spawn(move || hand_out(&answers));
        started.expect("the system starts threads");
        sender
    })
}

fn hand_out(answers: &Receiver<Answer>) {
    while let Ok(first) = answers.recv() {
        let done = Python::try_attach(|py| {
            for answer in std::iter::once(first).chain(answers.try_iter()) {
                // It fails when the loop is closed, and then nobody waits.
                let _ = answer.deliver(py);
            }
        });
        if done.is_none() {
            // Python has ended, and the process is about to.
            return;
        }
    }
}

/// Called when the future is done, which it also is when it was cancelled.
#[pyclass(frozen)]
struct Cancel(AbortHandle);

#[pymethods]
impl Cancel {
    fn __call__(&self, _future: &Bound<'_, PyAny>) {
        self.0.abort();
    }
}
