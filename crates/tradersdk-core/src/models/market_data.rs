//! Continuous public market data: raw trades and L2 order book deltas.
//!
//! Built for recording and on-line detection (manipulator fingerprints), so it
//! keeps what aggregated feeds lose: per-fill trade ids, exchange sequence
//! numbers for gap detection, and both exchange and local receive timestamps.

use serde::{Deserialize, Serialize};

use super::orderbook::OrderbookLevel;

/// Aggressor (taker) side of a public trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum TakerSide {
    Buy,
    Sell,
    Unknown,
}

/// One public fill. Never aggregated: one exchange trade id per event.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct PublicTrade {
    /// Exchange name as returned by `MarketDataStream::exchange_name`.
    pub exchange: String,
    /// Exchange-native symbol (e.g. `BTCUSDT`, `BTC-USDT-SWAP`).
    pub symbol: String,
    /// Exchange trade id, unique per symbol.
    pub trade_id: String,
    pub price: f64,
    /// Base-asset quantity (contracts converted to base when the venue quotes contracts).
    pub quantity: f64,
    pub taker_side: TakerSide,
    /// Exchange matching-engine time, ms since epoch.
    pub ts_exchange_ms: i64,
    /// Local receive time, ns since epoch (taken when the frame is read, before parsing).
    pub ts_local_ns: i64,
}

/// Whether a book message replaces the book or patches it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum BookUpdateKind {
    /// Full replacement of the local book (initial sync or venue resend).
    Snapshot,
    /// Incremental change. A level with `quantity == 0.0` is removed.
    Delta,
}

/// L2 order book update (snapshot or delta) with venue sequence numbers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct BookUpdate {
    pub exchange: String,
    pub symbol: String,
    pub kind: BookUpdateKind,
    /// Changed bid levels (absolute quantity, not a difference).
    pub bids: Vec<OrderbookLevel>,
    /// Changed ask levels (absolute quantity, not a difference).
    pub asks: Vec<OrderbookLevel>,
    /// Sequence of the first change in this message, when the venue provides it
    /// (Binance `U`). Equals `last_seq` for venues with one id per message.
    pub first_seq: Option<u64>,
    /// Sequence of the last change in this message (Binance `u`, Bybit `u`, OKX `seqId`).
    pub last_seq: Option<u64>,
    /// Sequence of the previous message, when the venue provides it
    /// (Binance futures `pu`, OKX `prevSeqId`). Used for exact gap checks.
    pub prev_seq: Option<u64>,
    /// Exchange time, ms since epoch.
    pub ts_exchange_ms: i64,
    /// Local receive time, ns since epoch.
    pub ts_local_ns: i64,
}

/// Event emitted by a market data stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MarketDataEvent {
    Trade(PublicTrade),
    Book(BookUpdate),
    /// Sequence break detected on a symbol's book. The stream resyncs on its own
    /// and the next book event for that symbol is a `Snapshot`; consumers must
    /// treat their local book as invalid until then.
    Gap {
        exchange: String,
        symbol: String,
        expected: Option<u64>,
        got: Option<u64>,
    },
    /// Connection was re-established. Trades in between may be missing.
    Reconnected {
        exchange: String,
        ts_local_ns: i64,
    },
}

/// What to subscribe to.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "json-schema", derive(schemars::JsonSchema))]
pub struct MarketDataSubscription {
    /// Exchange-native symbols.
    pub symbols: Vec<String>,
    pub trades: bool,
    pub book: bool,
    /// Requested book depth; adapters pick the nearest depth the venue supports
    /// for its incremental channel. `None` = adapter default.
    pub book_depth: Option<u32>,
}

impl MarketDataSubscription {
    pub fn trades_and_book(symbols: &[&str]) -> Self {
        Self {
            symbols: symbols.iter().map(|s| s.to_string()).collect(),
            trades: true,
            book: true,
            book_depth: None,
        }
    }
}

/// Current wall-clock time in ns since epoch, for `ts_local_ns`.
pub fn now_ns() -> i64 {
    chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
}
