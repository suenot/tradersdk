//! One market of one exchange, for a package of another language.

use serde_json::Value;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::task::JoinHandle;
use tradersdk_core::exchange::{Exchange, ExchangeConfig};
use tradersdk_core::{ErrorKind, ExchangeError, ExchangeResult};

use crate::events::{self, Events};
use crate::methods::{self, METHODS};
use crate::{invalid_request, json, params, parse, wire, LIBRARY};

/// One market of one exchange.
///
/// Its calls and its streams run on the tokio runtime that they are made in.
pub struct Client {
    name: &'static str,
    info: String,
    config: ExchangeConfig,
    exchange: Mutex<Option<Arc<dyn Exchange>>>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("name", &self.name)
            .field("market_type", &self.config.market_type)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Set up an exchange with [`params::ExchangeConfig`] as JSON. It connects to
    /// nothing yet.
    pub fn open(config: &str) -> ExchangeResult<Self> {
        let config: params::ExchangeConfig = parse(LIBRARY, "settings", config)?;
        let name = config.name.clone();
        let config = config.into_core();
        let exchange = tradersdk_providers::create_exchange(&name, config.clone())?;
        Ok(Self {
            name: exchange.name(),
            info: json(&wire::ExchangeInfo::of(exchange.as_ref())),
            config,
            exchange: Mutex::new(Some(exchange)),
        })
    }

    /// Name of the exchange.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// What the exchange can do: [`wire::ExchangeInfo`] as JSON.
    pub fn info(&self) -> &str {
        &self.info
    }

    /// Make a call of [`METHODS`] with its parameters as JSON. Returns the answer
    /// as JSON.
    ///
    /// The call starts at once, not when its future is first polled. Dropping the
    /// future stops a call that only reads. A call that changes something runs to its
    /// end: a half-sent order would have no known result.
    ///
    /// # Panics
    ///
    /// Outside of a tokio runtime.
    pub fn call(
        &self,
        method: &str,
        params: &str,
    ) -> impl Future<Output = ExchangeResult<String>> + Send + 'static {
        let name = self.name;
        let known = METHODS.iter().find(|known| known.name == method);
        let known = known
            .ok_or_else(|| invalid_request(name, format!("there is no call {method:?}")))
            .and_then(|known| Ok((known, self.exchange()?)));
        let params = params.to_owned();
        let call = known.map(|(known, exchange)| {
            let call = methods::run(exchange, known.name, params.clone());
            supervise(call, known.writes, move || match known.writes {
                true => maybe_done(name, &params),
                false => broken(name),
            })
        });
        async move { call?.await }
    }

    /// Open a stream of [`STREAMS`](crate::STREAMS) with its parameters as JSON.
    ///
    /// It starts at once, and dropping the future stops it.
    ///
    /// # Panics
    ///
    /// Outside of a tokio runtime.
    pub fn subscribe(
        &self,
        stream: &str,
        params: &str,
    ) -> impl Future<Output = ExchangeResult<Events>> + Send + 'static {
        let name = self.name;
        let known = events::STREAMS.iter().find(|known| known.name == stream);
        let known = known
            .ok_or_else(|| invalid_request(name, format!("there is no stream {stream:?}")))
            .and_then(|known| Ok((known, self.exchange()?)));
        let open = known.map(|(known, exchange)| {
            let config = self.config.clone();
            let open = events::open(exchange, config, known.name, params.to_owned());
            supervise(open, false, move || broken(name))
        });
        async move { open?.await }
    }

    /// Close the connections. Later calls are refused, a call made before still
    /// gets its answer, and open streams stay open until they are closed.
    pub fn close(&self) {
        self.slot().take();
    }

    fn slot(&self) -> std::sync::MutexGuard<'_, Option<Arc<dyn Exchange>>> {
        self.exchange.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn exchange(&self) -> ExchangeResult<Arc<dyn Exchange>> {
        let closed = || invalid_request(self.name, "this client is closed");
        self.slot().clone().ok_or_else(closed)
    }
}

/// Stops its task when nobody waits for it any more, unless it must finish.
struct Task<T> {
    handle: JoinHandle<T>,
    finishes: bool,
}

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        if !self.finishes {
            self.handle.abort();
        }
    }
}

/// Start a call as a task of its own, so that a panic becomes an error and a call
/// that changes something outlives its caller.
fn supervise<T: Send + 'static>(
    call: impl Future<Output = ExchangeResult<T>> + Send + 'static,
    finishes: bool,
    broken: impl FnOnce() -> ExchangeError + Send + 'static,
) -> impl Future<Output = ExchangeResult<T>> + Send + 'static {
    let mut task = Task {
        handle: tokio::spawn(call),
        finishes,
    };
    async move {
        let answer = (&mut task.handle).await;
        answer.unwrap_or_else(|_| Err(broken()))
    }
}

/// The error of a call that panicked and only reads.
fn broken(exchange: &'static str) -> ExchangeError {
    let message = "the call broke off inside the library";
    ExchangeError::new(ErrorKind::Other, exchange, message)
}

/// The error of a call that panicked and may have changed something. It names the
/// order when the caller has named it.
fn maybe_done(exchange: &'static str, params: &str) -> ExchangeError {
    let message = "the call broke off inside the library, it may have changed something";
    let error = ExchangeError::new(ErrorKind::OutcomeUnknown, exchange, message);
    match client_order_id(params) {
        Some(id) => error.with_client_order_id(id),
        None => error,
    }
}

fn client_order_id(params: &str) -> Option<String> {
    let params: Value = serde_json::from_str(params).ok()?;
    let order = ["order", "entry"].iter().find_map(|name| params.get(name));
    let id = order.unwrap_or(&params).get("client_order_id")?;
    id.as_str().map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn a_panic_is_an_error() {
        async fn panics() -> ExchangeResult<()> {
            tokio::task::yield_now().await;
            panic!("a test")
        }
        let read = supervise(panics(), false, || broken("bybit")).await;
        assert_eq!(read.unwrap_err().kind(), ErrorKind::Other);
        // The order may be out: never an error that invites a repeat.
        let params = r#"{"order": {"client_order_id": "mine"}}"#;
        let write = supervise(panics(), true, || maybe_done("bybit", params)).await;
        let write = write.unwrap_err();
        assert_eq!(write.kind(), ErrorKind::OutcomeUnknown);
        assert_eq!(write.client_order_id(), Some("mine"));
        assert!(!write.is_retryable());
    }

    #[test]
    fn the_order_is_named_as_the_caller_named_it() {
        for (params, id) in [
            (r#"{"entry": {"client_order_id": "mine"}}"#, Some("mine")),
            (
                r#"{"symbol": "X", "client_order_id": "mine"}"#,
                Some("mine"),
            ),
            (r#"{"order": {"client_order_id": null}}"#, None),
            (r#"{"symbol": "X"}"#, None),
            ("", None),
        ] {
            assert_eq!(client_order_id(params).as_deref(), id, "{params}");
        }
    }

    #[tokio::test]
    async fn only_a_call_that_changes_something_outlives_its_caller() {
        // A caller that waits a moment, and one that never does.
        for (finishes, wait_ms) in [(false, 5), (true, 5), (false, 0), (true, 0)] {
            let finished = Arc::new(AtomicBool::new(false));
            let call = {
                let finished = finished.clone();
                let work = async move {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    finished.store(true, Ordering::SeqCst);
                    Ok(())
                };
                supervise(work, finishes, || broken("bybit"))
            };
            match wait_ms {
                0 => drop(call),
                _ => {
                    let wait = Duration::from_millis(wait_ms);
                    assert!(tokio::time::timeout(wait, call).await.is_err());
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(finished.load(Ordering::SeqCst), finishes);
        }
    }
}
