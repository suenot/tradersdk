//! MEXC adapter: spot, linear and inverse perpetuals.
//!
//! [`MexcTrader`] implements [`tradersdk_core::exchange::Exchange`].
//! [`MarketStreamService`] streams public trades and order books.
//!
//! MEXC takes no orders over WebSocket, on spot or on futures, so orders go
//! over HTTP and their statuses come from the private stream. It has no test
//! environment either.
//!
//! Keep the stream of `account_events` open while you trade perpetuals: it also
//! tells the adapter about the open positions, and an order that closes one then
//! goes out without a request before it.

mod account;
mod api;
mod config;
mod held;
mod history;
mod market_stream;
mod proto;
mod trader;
mod wire;

pub use market_stream::MarketStreamService;
pub use trader::MexcTrader;
