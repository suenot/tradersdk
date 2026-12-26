//! The native module of the npm package `tradersdk`: texts in, texts out.
//!
//! `bindings/node` turns the texts into types. Nothing else loads this module.

use napi::bindgen_prelude::{within_runtime_if_available, PromiseRaw};
use napi::{Env, Error, Result};
use napi_derive::napi;
use std::sync::Arc;
use tokio::runtime::Handle;
use tradersdk_core::ExchangeError;

/// The text of the error is the ErrorInfo as JSON.
fn failure(error: ExchangeError) -> Error {
    Error::from_reason(tradersdk_bindings::error_json(&error))
}

#[napi]
pub const VERSION: &str = tradersdk_bindings::VERSION;

/// Names of the exchanges.
#[napi]
pub fn exchanges() -> Vec<&'static str> {
    tradersdk_bindings::exchanges()
}

/// One market of one exchange.
#[napi]
pub struct Client {
    client: Arc<tradersdk_bindings::Client>,
    /// Where the connections live. They must also end there.
    runtime: Handle,
}

#[napi]
impl Client {
    #[napi(constructor)]
    pub fn new(settings: String) -> Result<Self> {
        within_runtime_if_available(|| {
            let client = tradersdk_bindings::Client::open(&settings).map_err(failure)?;
            Ok(Self {
                client: Arc::new(client),
                runtime: Handle::current(),
            })
        })
    }

    /// The ExchangeInfo as JSON.
    #[napi(getter)]
    pub fn info(&self) -> &str {
        self.client.info()
    }

    /// Make a call.
    #[napi]
    pub fn call<'env>(
        &self,
        env: &'env Env,
        method: String,
        params: String,
    ) -> Result<PromiseRaw<'env, String>> {
        let client = self.client.clone();
        env.spawn_future(async move { client.call(&method, &params).await.map_err(failure) })
    }

    /// Open a stream.
    #[napi]
    pub fn subscribe<'env>(
        &self,
        env: &'env Env,
        stream: String,
        params: String,
    ) -> Result<PromiseRaw<'env, Events>> {
        let client = self.client.clone();
        env.spawn_future(async move {
            let events = client.subscribe(&stream, &params).await;
            Ok(Events(Arc::new(events.map_err(failure)?)))
        })
    }

    #[napi]
    pub fn close(&self) {
        let _runtime = self.runtime.enter();
        self.client.close();
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.close();
    }
}

/// An open stream.
#[napi]
pub struct Events(Arc<tradersdk_bindings::Events>);

#[napi]
impl Events {
    /// The next event as JSON, or null when there is none now.
    #[napi]
    pub fn take(&self) -> Option<String> {
        self.0.take()
    }

    /// Wait for the next event. False at the end.
    #[napi]
    pub fn ready<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, bool>> {
        let events = self.0.clone();
        env.spawn_future(async move { Ok(events.ready().await) })
    }

    #[napi]
    pub fn close(&self) {
        self.0.close();
    }
}
