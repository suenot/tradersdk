//! What the packages of every language share.
//!
//! A package of another language needs four things: a [`Client`] for one market
//! of one exchange, [`Client::call`] for each call of the
//! [`Exchange`](tradersdk_core::exchange::Exchange) trait,
//! [`Client::subscribe`] for its streams and [`Events::next`] to read them.
//! Everything that crosses the boundary is JSON.
//!
//! The calls are listed once, in [`METHODS`] and [`STREAMS`]. The same table
//! runs them and describes them in the contract that the packages are generated
//! from, so the two cannot disagree.
//!
//! - A price or a size is a decimal as text. As a parameter it may also be a
//!   number.
//! - A time is a whole number of microseconds.
//! - Symbols are unified in both directions.
//! - A parameter, a field of an order or a setting with an unknown name is an
//!   error: a typo in `stop_loss` must not send an order without a stop.
//! - A call that changes something runs to its end when its caller goes away.
//!
//! ```no_run
//! # async fn read() -> Result<(), tradersdk_core::ExchangeError> {
//! use tradersdk_bindings::Client;
//!
//! let client = Client::open(r#"{"name": "bybit", "market_type": "swap"}"#)?;
//! let ticker = client.call("ticker", r#"{"symbol": "BTC/USDT:USDT"}"#).await?;
//! println!("{ticker}");
//! # Ok(())
//! # }
//! ```

mod client;
#[cfg(feature = "contract")]
pub mod contract;
mod events;
mod methods;
mod number;
pub mod params;
pub mod wire;

pub use client::Client;
pub use events::{Events, StreamInfo, STREAMS};
pub use methods::{MethodInfo, METHODS};

use tradersdk_core::error::{ErrorKind, ExchangeError, ExchangeResult};

/// Version of the library, the same for every package.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Names of the exchanges, sorted.
pub fn exchanges() -> Vec<&'static str> {
    let mut names = tradersdk_providers::supported_exchanges();
    names.sort_unstable();
    names
}

/// An error as JSON, see [`wire::ErrorInfo`].
pub fn error_json(error: &ExchangeError) -> String {
    json(&wire::ErrorInfo::from(error))
}

/// The library's own name in errors that no exchange is part of.
pub const LIBRARY: &str = "tradersdk";

fn invalid_request(exchange: &'static str, message: impl Into<String>) -> ExchangeError {
    ExchangeError::new(ErrorKind::InvalidRequest, exchange, message)
}

/// Read parameters. Empty text stands for none.
fn parse<T: serde::de::DeserializeOwned>(
    exchange: &'static str,
    what: &str,
    text: &str,
) -> ExchangeResult<T> {
    let text = match text.trim() {
        "" | "null" => "{}",
        text => text,
    };
    serde_json::from_str(text)
        .map_err(|error| invalid_request(exchange, format!("{what}: {}", reason(&error))))
}

/// The message of a JSON error without its place in a text the caller has not
/// written himself.
fn reason(error: &serde_json::Error) -> String {
    let text = error.to_string();
    let place = format!(" at line {} column {}", error.line(), error.column());
    text.strip_suffix(&place).unwrap_or(&text).to_owned()
}

/// Every type of [`wire`] has text keys and finite numbers, so this cannot fail.
fn json<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_string(value).expect("a wire type is always valid JSON")
}
