//! The C library of tradersdk. `include/tradersdk.h` documents its functions.
//!
//! The functions here only translate: texts and numbers of C on one side,
//! [`tradersdk_bindings`] on the other. No panic leaves the library.

#![deny(unsafe_op_in_unsafe_fn)]

use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::oneshot;
use tradersdk_bindings::{Client, Events, METHODS};
use tradersdk_core::{ErrorKind, ExchangeError};

pub const OK: i32 = 0;
pub const ERROR: i32 = 1;
pub const TIMEOUT: i32 = 2;
pub const ENDED: i32 = 3;
pub const CANCELLED: i32 = 4;

/// Gets the result of a call that was started.
pub type Done = unsafe extern "C" fn(context: *mut c_void, status: i32, text: *const c_char);

/// How a function ended: a status and its text.
struct Outcome(i32, Option<String>);

impl Outcome {
    fn new(result: Result<String, ExchangeError>) -> Self {
        match result {
            Ok(answer) => Self(OK, Some(answer)),
            Err(error) => Self::error(&error),
        }
    }

    fn error(error: &ExchangeError) -> Self {
        Self(ERROR, Some(tradersdk_bindings::error_json(error)))
    }

    fn wrong(message: impl Into<String>) -> Self {
        let kind = ErrorKind::InvalidRequest;
        Self::error(&ExchangeError::new(
            kind,
            tradersdk_bindings::LIBRARY,
            message,
        ))
    }

    /// A panic of the library.
    fn broken() -> Self {
        let message = "the call broke off inside the library";
        let kind = ErrorKind::Other;
        Self::error(&ExchangeError::new(
            kind,
            tradersdk_bindings::LIBRARY,
            message,
        ))
    }

    /// The text for C. JSON writes a zero byte as `\u0000`, so it has none.
    fn text(self) -> (i32, Option<CString>) {
        (self.0, self.1.and_then(|text| CString::new(text).ok()))
    }
}

/// Things that C knows by a number.
struct Numbered<T>(Mutex<HashMap<u64, T>>);

impl<T> Numbered<T> {
    fn all(&self) -> MutexGuard<'_, HashMap<u64, T>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, thing: T) -> u64 {
        let number = next_number();
        self.all().insert(number, thing);
        number
    }

    fn remove(&self, number: u64) -> Option<T> {
        self.all().remove(&number)
    }
}

impl<T> Default for Numbered<T> {
    fn default() -> Self {
        Self(Mutex::new(HashMap::new()))
    }
}

/// One count for everything, so that a stream is never taken for a client.
fn next_number() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    LAST.fetch_add(1, Ordering::Relaxed) + 1
}

static CLIENTS: LazyLock<Numbered<Arc<Client>>> = LazyLock::new(Numbered::default);
static STREAMS: LazyLock<Numbered<Arc<Events>>> = LazyLock::new(Numbered::default);
/// The calls that can still be cancelled.
static STARTED: LazyLock<Numbered<oneshot::Sender<()>>> = LazyLock::new(Numbered::default);

/// The threads that the calls run on. It is an error when the system starts none,
/// and the next call tries again.
fn runtime() -> Result<&'static Runtime, Outcome> {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let mut threads = Builder::new_multi_thread();
    threads.enable_all().thread_name("tradersdk");
    // It returns an error for some reasons and panics for others.
    match catch_unwind(AssertUnwindSafe(|| threads.build())) {
        Ok(Ok(runtime)) => Ok(RUNTIME.get_or_init(|| runtime)),
        _ => Err(no_threads()),
    }
}

fn no_threads() -> Outcome {
    let message = "the system has no threads for the library";
    let library = tradersdk_bindings::LIBRARY;
    Outcome::error(&ExchangeError::new(ErrorKind::Other, library, message))
}

/// Close something inside of the runtime that its connections live in. A panic
/// ends here.
fn close(work: impl FnOnce()) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // Without a runtime nothing was ever connected.
        let _runtime = runtime().ok().map(Runtime::enter);
        work();
    }));
}

fn client(number: u64) -> Result<Arc<Client>, Outcome> {
    let client = CLIENTS.all().get(&number).cloned();
    client.ok_or_else(|| Outcome::wrong("this client is closed"))
}

/// Read a text of C.
///
/// # Safety
///
/// `text` is null or a text that ends with a zero byte.
unsafe fn read(name: &str, text: *const c_char) -> Result<String, Outcome> {
    if text.is_null() {
        return Err(Outcome::wrong(format!("{name} is NULL")));
    }
    // SAFETY: the caller promises it.
    let text = unsafe { CStr::from_ptr(text) }.to_str();
    let text = text.map_err(|_| Outcome::wrong(format!("{name} is not UTF-8")))?;
    Ok(text.to_owned())
}

/// Read the parameters of a call, which may be left out.
///
/// # Safety
///
/// As for [`read`].
unsafe fn read_params(params: *const c_char) -> Result<String, Outcome> {
    match params.is_null() {
        true => Ok(String::new()),
        // SAFETY: the caller promises it.
        false => unsafe { read("params", params) },
    }
}

/// Write the result to `text` and return its status. A panic is an error too.
///
/// # Safety
///
/// `text` is null or can be written.
unsafe fn finish(text: *mut *mut c_char, work: impl FnOnce() -> Outcome) -> i32 {
    let outcome = catch_unwind(AssertUnwindSafe(work));
    let outcome = outcome.unwrap_or_else(|_| Outcome::broken());
    let (status, answer) = outcome.text();
    if !text.is_null() {
        // SAFETY: the caller promises it.
        unsafe { *text = answer.map_or(std::ptr::null_mut(), CString::into_raw) };
    }
    status
}

/// Wait for work of the library. A thread of the library may not wait: the work
/// could need it.
fn wait(work: impl Future<Output = Outcome>) -> Outcome {
    if Handle::try_current().is_ok() {
        return Outcome::wrong("this function waits, it cannot be used inside of `done`");
    }
    match runtime() {
        Ok(runtime) => runtime.block_on(work),
        Err(outcome) => outcome,
    }
}

/// Make a call. It is under way when this returns: the client may be closed then.
fn call(
    client: u64,
    method: &str,
    params: &str,
) -> Result<impl Future<Output = Outcome> + Send + 'static, Outcome> {
    let call = self::client(client)?.call(method, params);
    Ok(async move { Outcome::new(call.await) })
}

/// Open a stream, as [`call`] makes a call. The answer is its number.
fn subscribe(
    client: u64,
    stream: &str,
    params: &str,
) -> Result<impl Future<Output = Result<u64, Outcome>> + Send + 'static, Outcome> {
    let events = self::client(client)?.subscribe(stream, params);
    Ok(async move {
        let events = events.await.map_err(|error| Outcome::error(&error))?;
        Ok(STREAMS.add(Arc::new(events)))
    })
}

async fn next(events: u64) -> Outcome {
    let stream = STREAMS.all().get(&events).cloned();
    let event = match stream {
        Some(stream) => stream.next().await,
        None => None,
    };
    match event {
        Some(event) => Outcome(OK, Some(event)),
        None => Outcome(ENDED, None),
    }
}

fn close_events(events: u64) {
    if let Some(events) = STREAMS.remove(events) {
        events.close();
    }
}

/// The function that gets a result, and what it gets with it.
struct Callback {
    done: Done,
    context: *mut c_void,
}

// SAFETY: the header says that `done` is called on a thread of the library, with
// the context that belongs to it.
unsafe impl Send for Callback {}

impl Callback {
    fn finish(self, outcome: Outcome) {
        let (status, text) = outcome.text();
        let text = text.as_deref().map_or(std::ptr::null(), CStr::as_ptr);
        // SAFETY: the caller gave this function for this call, and the text lives
        // until it returns.
        unsafe { (self.done)(self.context, status, text) }
    }
}

/// Start `work` and give its result to `callback`. Unless it `finishes` in any
/// case, it can be cancelled. What could not be read is a result as well.
fn start<W: Future<Output = Outcome> + Send + 'static>(
    callback: Callback,
    finishes: bool,
    work: impl FnOnce() -> Result<W, Outcome>,
) -> u64 {
    let runtime = match runtime() {
        Ok(runtime) => runtime,
        Err(outcome) => {
            callback.finish(outcome);
            return 0;
        }
    };
    let _runtime = runtime.enter();
    let work = catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|_| Err(Outcome::broken()));
    let work = async move {
        match work {
            Ok(work) => work.await,
            Err(outcome) => outcome,
        }
    };
    let (cancel, cancelled) = oneshot::channel();
    let number = STARTED.add(cancel);
    runtime.spawn(async move {
        // A task of its own, so that `done` is called after a panic too.
        let mut work = tokio::spawn(work);
        let outcome = tokio::select! {
            biased;
            outcome = &mut work => outcome.ok(),
            Ok(()) = cancelled, if !finishes => {
                work.abort();
                match work.await {
                    // It ended at the same moment, and it is not too late.
                    Ok(outcome) => Some(outcome),
                    Err(_) => Some(Outcome(CANCELLED, None)),
                }
            }
        };
        STARTED.remove(number);
        callback.finish(outcome.unwrap_or_else(Outcome::broken));
    });
    number
}

/// Documented in the header.
#[no_mangle]
pub extern "C" fn tradersdk_version() -> *const c_char {
    static VERSION: LazyLock<CString> =
        LazyLock::new(|| CString::new(tradersdk_bindings::VERSION).unwrap_or_default());
    VERSION.as_ptr()
}

/// Documented in the header.
#[no_mangle]
pub extern "C" fn tradersdk_exchanges() -> *const c_char {
    static NAMES: LazyLock<CString> = LazyLock::new(|| {
        let names = serde_json::json!(tradersdk_bindings::exchanges());
        CString::new(names.to_string()).unwrap_or_default()
    });
    NAMES.as_ptr()
}

/// Documented in the header.
///
/// # Safety
///
/// `config` is null or a text, the other pointers are null or can be written.
#[no_mangle]
pub unsafe extern "C" fn tradersdk_open(
    config: *const c_char,
    client: *mut u64,
    answer: *mut *mut c_char,
) -> i32 {
    let mut number = 0;
    // SAFETY: the caller promises it.
    let status = unsafe {
        finish(answer, || {
            let opened = read("config", config).map(|config| Client::open(&config));
            match opened {
                Ok(Ok(opened)) => {
                    let info = opened.info().to_owned();
                    // Without a place for its number nobody could close it.
                    match client.is_null() {
                        true => close(|| drop(opened)),
                        false => number = CLIENTS.add(Arc::new(opened)),
                    }
                    Outcome(OK, Some(info))
                }
                Ok(Err(error)) => Outcome::error(&error),
                Err(outcome) => outcome,
            }
        })
    };
    if !client.is_null() {
        // SAFETY: the caller promises it.
        unsafe { *client = number };
    }
    status
}

/// Documented in the header.
#[no_mangle]
pub extern "C" fn tradersdk_close(client: u64) {
    close(|| {
        if let Some(client) = CLIENTS.remove(client) {
            client.close();
        }
    });
}

/// Documented in the header.
///
/// # Safety
///
/// `method` and `params` are null or texts, `answer` is null or can be written.
#[no_mangle]
pub unsafe extern "C" fn tradersdk_call(
    client: u64,
    method: *const c_char,
    params: *const c_char,
    answer: *mut *mut c_char,
) -> i32 {
    // SAFETY: the caller promises it.
    unsafe {
        finish(answer, || {
            let read = read("method", method).and_then(|name| Ok((name, read_params(params)?)));
            wait(async {
                match read.and_then(|(method, params)| call(client, &method, &params)) {
                    Ok(call) => call.await,
                    Err(outcome) => outcome,
                }
            })
        })
    }
}

/// Documented in the header.
///
/// # Safety
///
/// `stream` and `params` are null or texts, the other pointers are null or can
/// be written.
#[no_mangle]
pub unsafe extern "C" fn tradersdk_subscribe(
    client: u64,
    stream: *const c_char,
    params: *const c_char,
    events: *mut u64,
    error: *mut *mut c_char,
) -> i32 {
    let mut number = 0;
    // SAFETY: the caller promises it.
    let status = unsafe {
        finish(error, || {
            let read = read("stream", stream).and_then(|name| Ok((name, read_params(params)?)));
            wait(async {
                let opened = match read.and_then(|(name, params)| subscribe(client, &name, &params))
                {
                    Ok(events) => events.await,
                    Err(outcome) => Err(outcome),
                };
                match opened {
                    Ok(events) => {
                        number = events;
                        Outcome(OK, None)
                    }
                    Err(outcome) => outcome,
                }
            })
        })
    };
    if events.is_null() {
        close(|| close_events(number));
    } else {
        // SAFETY: the caller promises it.
        unsafe { *events = number };
    }
    status
}

/// Documented in the header.
///
/// # Safety
///
/// `event` is null or can be written.
#[no_mangle]
pub unsafe extern "C" fn tradersdk_next(
    events: u64,
    timeout_us: i64,
    event: *mut *mut c_char,
) -> i32 {
    // SAFETY: the caller promises it.
    unsafe {
        finish(event, || {
            wait(async {
                let Ok(timeout) = u64::try_from(timeout_us) else {
                    return next(events).await;
                };
                let timeout = Duration::from_micros(timeout);
                let event = tokio::time::timeout(timeout, next(events)).await;
                event.unwrap_or(Outcome(TIMEOUT, None))
            })
        })
    }
}

/// Documented in the header.
#[no_mangle]
pub extern "C" fn tradersdk_close_events(events: u64) {
    close(|| close_events(events));
}

/// Documented in the header.
///
/// # Safety
///
/// `method` and `params` are null or texts, and `done` can be called with
/// `context` on another thread.
#[no_mangle]
pub unsafe extern "C" fn tradersdk_start_call(
    client: u64,
    method: *const c_char,
    params: *const c_char,
    done: Done,
    context: *mut c_void,
) -> u64 {
    // SAFETY: the caller promises it.
    let (method, params) = unsafe { (read("method", method), read_params(params)) };
    let is_method = |name| matches!(&method, Ok(method) if method == name);
    let writes = METHODS
        .iter()
        .any(|known| known.writes && is_method(known.name));
    start(Callback { done, context }, writes, || {
        call(client, &method?, &params?)
    })
}

/// Documented in the header.
///
/// # Safety
///
/// As for [`tradersdk_start_call`].
#[no_mangle]
pub unsafe extern "C" fn tradersdk_start_subscribe(
    client: u64,
    stream: *const c_char,
    params: *const c_char,
    done: Done,
    context: *mut c_void,
) -> u64 {
    // SAFETY: the caller promises it.
    let (stream, params) = unsafe { (read("stream", stream), read_params(params)) };
    start(Callback { done, context }, false, || {
        let events = subscribe(client, &stream?, &params?)?;
        Ok(async move {
            match events.await {
                Ok(events) => Outcome(OK, Some(events.to_string())),
                Err(outcome) => outcome,
            }
        })
    })
}

/// Documented in the header.
///
/// # Safety
///
/// `done` can be called with `context` on another thread.
#[no_mangle]
pub unsafe extern "C" fn tradersdk_start_next(
    events: u64,
    done: Done,
    context: *mut c_void,
) -> u64 {
    start(Callback { done, context }, false, || Ok(next(events)))
}

/// Documented in the header.
#[no_mangle]
pub extern "C" fn tradersdk_cancel(started: u64) {
    if let Some(cancel) = STARTED.remove(started) {
        let _ = cancel.send(());
    }
}

/// Documented in the header.
///
/// # Safety
///
/// `text` is null or a text that a function of this library wrote, and it is
/// freed once.
#[no_mangle]
pub unsafe extern "C" fn tradersdk_free(text: *mut c_char) {
    if !text.is_null() {
        // SAFETY: the caller promises it.
        drop(unsafe { CString::from_raw(text) });
    }
}

#[cfg(test)]
mod tests;
