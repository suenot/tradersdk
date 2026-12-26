//! One market of one exchange, for a package of another language.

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
/// Its calls and its streams run on the tokio runtime they are awaited in.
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
    /// Dropping the future stops a call that only reads. A call that changes
    /// something runs to its end: a half-sent order would have no known result.
    pub async fn call(&self, method: &str, params: &str) -> ExchangeResult<String> {
        let exchange = self.exchange()?;
        let known = METHODS.iter().find(|known| known.name == method);
        let known = known
            .ok_or_else(|| invalid_request(self.name, format!("there is no call {method:?}")))?;
        let call = methods::run(exchange, known.name, params.to_owned());
        supervise(self.name, known.writes, call).await
    }

    /// Open a stream of [`STREAMS`](crate::STREAMS) with its parameters as JSON.
    pub async fn subscribe(&self, stream: &str, params: &str) -> ExchangeResult<Events> {
        let exchange = self.exchange()?;
        let known = events::STREAMS.iter().find(|known| known.name == stream);
        let known = known
            .ok_or_else(|| invalid_request(self.name, format!("there is no stream {stream:?}")))?;
        let open = events::open(exchange, self.config.clone(), known.name, params.to_owned());
        supervise(self.name, false, open).await
    }

    /// Close the connections. Later calls are refused, a call under way still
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

/// Run a call as a task of its own, so that a panic becomes an error and a call
/// that changes something outlives its caller.
async fn supervise<T: Send + 'static>(
    exchange: &'static str,
    writes: bool,
    call: impl Future<Output = ExchangeResult<T>> + Send + 'static,
) -> ExchangeResult<T> {
    let mut task = Task {
        handle: tokio::spawn(call),
        finishes: writes,
    };
    (&mut task.handle).await.unwrap_or_else(|_| {
        let (kind, message) = match writes {
            true => (
                ErrorKind::OutcomeUnknown,
                "the call broke off inside the library, it may have changed something",
            ),
            false => (ErrorKind::Other, "the call broke off inside the library"),
        };
        Err(ExchangeError::new(kind, exchange, message))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn a_panic_is_an_error() {
        let broken = |writes| {
            supervise::<()>("bybit", writes, async {
                tokio::task::yield_now().await;
                panic!("a test")
            })
        };
        let read = broken(false).await.unwrap_err();
        assert_eq!(read.kind(), ErrorKind::Other);
        // The order may be out: never an error that invites a repeat.
        let write = broken(true).await.unwrap_err();
        assert_eq!(write.kind(), ErrorKind::OutcomeUnknown);
        assert!(!write.is_retryable());
    }

    #[tokio::test]
    async fn only_a_call_that_changes_something_outlives_its_caller() {
        for writes in [false, true] {
            let finished = Arc::new(AtomicBool::new(false));
            let call = {
                let finished = finished.clone();
                supervise("bybit", writes, async move {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    finished.store(true, Ordering::SeqCst);
                    Ok(())
                })
            };
            let waited = tokio::time::timeout(Duration::from_millis(5), call).await;
            assert!(waited.is_err());
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(finished.load(Ordering::SeqCst), writes);
        }
    }
}
