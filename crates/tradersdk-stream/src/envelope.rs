//! Stream wire format v1.
//!
//! Subject of a channel: `md.v1.<venue>.<market>.<symbol>.<kind>`, kind one of
//! `trade`, `book`, `ticker`, `status`. Book snapshot request (request-reply,
//! free): `mdsnap.v1.<venue>.<market>.<symbol>`. Every token is 1..=128 characters
//! of `[A-Za-z0-9_-]`, so a subject can never carry a NATS wildcard.
//!
//! Prices and sizes are decimal strings, sequences and clocks are decimal strings of
//! integers (lossless in JavaScript), clocks are microseconds since the Unix epoch.
//!
//! `seq` counts the messages of one subject within one `epoch` (one run of the edge
//! collector), starting at 1, without holes. A hole means the message was lost on the
//! way; a new epoch means the edge restarted and the reader must resync.

use serde::{Deserialize, Serialize};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, OrderbookLevel, PublicTrade, TakerSide,
};

/// Format version carried in every envelope.
pub const VERSION: u8 = 1;

/// Channel kind, the last token of the subject.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Trade,
    Book,
    Ticker,
    Status,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Trade => "trade",
            Kind::Book => "book",
            Kind::Ticker => "ticker",
            Kind::Status => "status",
        }
    }
}

/// True when `s` is a valid subject token.
pub fn valid_token(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn check(tokens: &[&str]) -> anyhow::Result<()> {
    match tokens.iter().find(|t| !valid_token(t)) {
        Some(bad) => anyhow::bail!("invalid subject token {bad:?}"),
        None => Ok(()),
    }
}

/// Subject of one channel.
pub fn subject(venue: &str, market: &str, symbol: &str, kind: Kind) -> anyhow::Result<String> {
    check(&[venue, market, symbol])?;
    Ok(format!("md.v1.{venue}.{market}.{symbol}.{}", kind.as_str()))
}

/// Subject of the book snapshot request of one instrument.
pub fn snapshot_subject(venue: &str, market: &str, symbol: &str) -> anyhow::Result<String> {
    check(&[venue, market, symbol])?;
    Ok(format!("mdsnap.v1.{venue}.{market}.{symbol}"))
}

/// One public fill.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradeData {
    pub trade_id: String,
    pub price: String,
    pub qty: String,
    pub side: TakerSide,
}

/// Book snapshot or delta. A level is `[price, qty]`; qty `"0"` removes the level.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BookData {
    pub update: BookUpdateKind,
    pub bids: Vec<[String; 2]>,
    pub asks: Vec<[String; 2]>,
    /// Exchange sequence numbers as the venue sent them, when it sends them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_seq: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seq: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_seq: Option<String>,
}

/// Best bid and ask, last price.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TickerData {
    pub bid: Option<String>,
    pub bid_qty: Option<String>,
    pub ask: Option<String>,
    pub ask_qty: Option<String>,
    pub last: Option<String>,
}

/// What the edge saw on the exchange connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusState {
    /// The exchange skipped a sequence number; a book snapshot follows.
    Gap,
    /// The edge reconnected to the exchange; trades in between may be missing.
    Reconnected,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatusData {
    pub state: StatusState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub got: Option<String>,
}

/// Payload, tagged by `kind`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "lowercase")]
pub enum Payload {
    Trade(TradeData),
    Book(BookData),
    Ticker(TickerData),
    Status(StatusData),
}

impl Payload {
    pub fn kind(&self) -> Kind {
        match self {
            Payload::Trade(_) => Kind::Trade,
            Payload::Book(_) => Kind::Book,
            Payload::Ticker(_) => Kind::Ticker,
            Payload::Status(_) => Kind::Status,
        }
    }
}

/// One Stream message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub v: u8,
    pub venue: String,
    pub market: String,
    pub symbol: String,
    /// Run of the edge collector that produced `seq`.
    pub epoch: String,
    /// Message number within the subject and epoch, from 1, no holes.
    pub seq: String,
    /// When the edge read the exchange frame, µs since epoch.
    pub observed_at_us: String,
    /// Exchange matching-engine time, µs since epoch, when the venue sends it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_ts_us: Option<String>,
    #[serde(flatten)]
    pub payload: Payload,
}

fn int(s: &str, what: &str) -> anyhow::Result<u64> {
    s.parse::<u64>()
        .map_err(|_| anyhow::anyhow!("{what} is not an unsigned integer: {s:?}"))
}

fn dec(s: &str, what: &str) -> anyhow::Result<f64> {
    match s.parse::<f64>() {
        Ok(x) if x.is_finite() && x >= 0.0 => Ok(x),
        _ => anyhow::bail!("{what} is not a decimal: {s:?}"),
    }
}

fn opt_int(s: &Option<String>, what: &str) -> anyhow::Result<Option<u64>> {
    s.as_deref().map(|v| int(v, what)).transpose()
}

fn level(l: &[String; 2]) -> anyhow::Result<OrderbookLevel> {
    Ok(OrderbookLevel {
        price: dec(&l[0], "level price")?,
        quantity: dec(&l[1], "level qty")?,
    })
}

/// Shortest decimal that reads back as the same f64.
fn num(x: f64) -> String {
    format!("{x}")
}

impl Envelope {
    pub fn kind(&self) -> Kind {
        self.payload.kind()
    }

    pub fn seq(&self) -> anyhow::Result<u64> {
        int(&self.seq, "seq")
    }

    /// Subject this envelope belongs to.
    pub fn subject(&self) -> anyhow::Result<String> {
        subject(&self.venue, &self.market, &self.symbol, self.kind())
    }

    /// Parse and validate one message body.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let e: Envelope = serde_json::from_slice(bytes)?;
        if e.v != VERSION {
            anyhow::bail!("unsupported envelope version {}", e.v);
        }
        check(&[&e.venue, &e.market, &e.symbol])?;
        if e.epoch.is_empty() || e.epoch.len() > 128 || e.seq()? == 0 {
            anyhow::bail!("invalid epoch or seq");
        }
        int(&e.observed_at_us, "observed_at_us")?;
        opt_int(&e.exchange_ts_us, "exchange_ts_us")?;
        Ok(e)
    }

    /// The TraderSDK event this envelope carries. `ts_local_ns` is the reader's
    /// receive time. Tickers have no `MarketDataEvent` and return `None`.
    pub fn to_event(&self, ts_local_ns: i64) -> anyhow::Result<Option<MarketDataEvent>> {
        let ts_exchange_ms = match &self.exchange_ts_us {
            Some(us) => (int(us, "exchange_ts_us")? / 1000) as i64,
            None => (int(&self.observed_at_us, "observed_at_us")? / 1000) as i64,
        };
        let exchange = self.venue.clone();
        let symbol = self.symbol.clone();
        Ok(match &self.payload {
            Payload::Trade(t) => Some(MarketDataEvent::Trade(PublicTrade {
                exchange,
                symbol,
                trade_id: t.trade_id.clone(),
                price: dec(&t.price, "price")?,
                quantity: dec(&t.qty, "qty")?,
                taker_side: t.side,
                ts_exchange_ms,
                ts_local_ns,
            })),
            Payload::Book(b) => Some(MarketDataEvent::Book(BookUpdate {
                exchange,
                symbol,
                kind: b.update,
                bids: b.bids.iter().map(level).collect::<anyhow::Result<_>>()?,
                asks: b.asks.iter().map(level).collect::<anyhow::Result<_>>()?,
                first_seq: opt_int(&b.first_seq, "first_seq")?,
                last_seq: opt_int(&b.last_seq, "last_seq")?,
                prev_seq: opt_int(&b.prev_seq, "prev_seq")?,
                ts_exchange_ms,
                ts_local_ns,
            })),
            Payload::Ticker(_) => None,
            Payload::Status(s) => Some(match s.state {
                StatusState::Gap => MarketDataEvent::Gap {
                    exchange,
                    symbol,
                    expected: opt_int(&s.expected, "expected")?,
                    got: opt_int(&s.got, "got")?,
                },
                StatusState::Reconnected => MarketDataEvent::Reconnected {
                    exchange,
                    ts_local_ns,
                },
            }),
        })
    }

    /// Envelope of an event read by a TraderSDK adapter. Used by the Stream edge.
    /// `Reconnected` carries no symbol and must be sent per subscribed symbol, so it
    /// takes `symbol` from the caller.
    pub fn from_event(
        market: &str,
        symbol: &str,
        epoch: &str,
        seq: u64,
        observed_at_us: u64,
        event: &MarketDataEvent,
    ) -> anyhow::Result<Self> {
        let ex_us = |ms: i64| (ms > 0).then(|| (ms as u64 * 1000).to_string());
        let (venue, exchange_ts_us, payload) = match event {
            MarketDataEvent::Trade(t) => (
                &t.exchange,
                ex_us(t.ts_exchange_ms),
                Payload::Trade(TradeData {
                    trade_id: t.trade_id.clone(),
                    price: num(t.price),
                    qty: num(t.quantity),
                    side: t.taker_side,
                }),
            ),
            MarketDataEvent::Book(b) => {
                let lv = |l: &OrderbookLevel| [num(l.price), num(l.quantity)];
                (
                    &b.exchange,
                    ex_us(b.ts_exchange_ms),
                    Payload::Book(BookData {
                        update: b.kind,
                        bids: b.bids.iter().map(lv).collect(),
                        asks: b.asks.iter().map(lv).collect(),
                        first_seq: b.first_seq.map(|x| x.to_string()),
                        last_seq: b.last_seq.map(|x| x.to_string()),
                        prev_seq: b.prev_seq.map(|x| x.to_string()),
                    }),
                )
            }
            MarketDataEvent::Gap {
                exchange,
                expected,
                got,
                ..
            } => (
                exchange,
                None,
                Payload::Status(StatusData {
                    state: StatusState::Gap,
                    expected: expected.map(|x| x.to_string()),
                    got: got.map(|x| x.to_string()),
                }),
            ),
            MarketDataEvent::Reconnected { exchange, .. } => (
                exchange,
                None,
                Payload::Status(StatusData {
                    state: StatusState::Reconnected,
                    expected: None,
                    got: None,
                }),
            ),
        };
        let event_symbol = match event {
            MarketDataEvent::Trade(t) => Some(&t.symbol),
            MarketDataEvent::Book(b) => Some(&b.symbol),
            MarketDataEvent::Gap { symbol, .. } => Some(symbol),
            MarketDataEvent::Reconnected { .. } => None,
        };
        if event_symbol.is_some_and(|s| s != symbol) {
            anyhow::bail!("event symbol does not match {symbol:?}");
        }
        if seq == 0 || epoch.is_empty() || epoch.len() > 128 {
            anyhow::bail!("invalid epoch or seq");
        }
        check(&[venue, market, symbol])?;
        Ok(Envelope {
            v: VERSION,
            venue: venue.clone(),
            market: market.to_string(),
            symbol: symbol.to_string(),
            epoch: epoch.to_string(),
            seq: seq.to_string(),
            observed_at_us: observed_at_us.to_string(),
            exchange_ts_us,
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trade() -> MarketDataEvent {
        MarketDataEvent::Trade(PublicTrade {
            exchange: "binance".into(),
            symbol: "BTCUSDT".into(),
            trade_id: "9007199254740993".into(),
            price: 97123.45,
            quantity: 0.00012,
            taker_side: TakerSide::Sell,
            ts_exchange_ms: 1_796_157_232_123,
            ts_local_ns: 1,
        })
    }

    #[test]
    fn subjects_reject_wildcards() {
        assert_eq!(
            subject("binance", "spot", "BTCUSDT", Kind::Book).unwrap(),
            "md.v1.binance.spot.BTCUSDT.book"
        );
        assert_eq!(
            snapshot_subject("binance", "spot", "BTCUSDT").unwrap(),
            "mdsnap.v1.binance.spot.BTCUSDT"
        );
        for bad in ["*", ">", "BTC.USDT", "", "a b"] {
            assert!(subject("binance", "spot", bad, Kind::Trade).is_err());
        }
    }

    #[test]
    fn trade_round_trip_keeps_values_and_us_clock() {
        let e = Envelope::from_event(
            "spot",
            "BTCUSDT",
            "e1",
            9007199254740993,
            1_796_157_232_123_456,
            &trade(),
        )
        .unwrap();
        let wire = serde_json::to_string(&e).unwrap();
        assert!(wire.contains("\"kind\":\"trade\""));
        assert!(wire.contains("\"seq\":\"9007199254740993\""));
        assert!(wire.contains("\"price\":\"97123.45\""));
        assert!(wire.contains("\"exchange_ts_us\":\"1796157232123000\""));
        let back = Envelope::decode(wire.as_bytes()).unwrap();
        assert_eq!(back, e);
        assert_eq!(back.subject().unwrap(), "md.v1.binance.spot.BTCUSDT.trade");
        match back.to_event(7).unwrap().unwrap() {
            MarketDataEvent::Trade(t) => {
                assert_eq!(t.price, 97123.45);
                assert_eq!(t.quantity, 0.00012);
                assert_eq!(t.ts_exchange_ms, 1_796_157_232_123);
                assert_eq!(t.ts_local_ns, 7);
                assert_eq!(t.taker_side, TakerSide::Sell);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn book_and_status_map_to_sdk_events() {
        let book = MarketDataEvent::Book(BookUpdate {
            exchange: "bybit".into(),
            symbol: "ETHUSDT".into(),
            kind: BookUpdateKind::Snapshot,
            bids: vec![OrderbookLevel {
                price: 3000.5,
                quantity: 1.25,
            }],
            asks: vec![OrderbookLevel {
                price: 3001.0,
                quantity: 0.0,
            }],
            first_seq: Some(10),
            last_seq: Some(u64::MAX),
            prev_seq: None,
            ts_exchange_ms: 0,
            ts_local_ns: 1,
        });
        let e = Envelope::from_event("swap", "ETHUSDT", "e1", 1, 5, &book).unwrap();
        assert_eq!(e.exchange_ts_us, None);
        let back = Envelope::decode(&serde_json::to_vec(&e).unwrap()).unwrap();
        match back.to_event(1).unwrap().unwrap() {
            MarketDataEvent::Book(b) => {
                assert_eq!(b.kind, BookUpdateKind::Snapshot);
                assert_eq!(b.last_seq, Some(u64::MAX));
                assert_eq!(b.asks[0].quantity, 0.0);
            }
            other => panic!("{other:?}"),
        }
        let gap = MarketDataEvent::Gap {
            exchange: "bybit".into(),
            symbol: "ETHUSDT".into(),
            expected: Some(4),
            got: Some(9),
        };
        let g = Envelope::from_event("swap", "ETHUSDT", "e1", 2, 5, &gap).unwrap();
        assert_eq!(g.kind(), Kind::Status);
        assert!(matches!(
            g.to_event(1).unwrap(),
            Some(MarketDataEvent::Gap {
                expected: Some(4),
                got: Some(9),
                ..
            })
        ));
    }

    #[test]
    fn decode_rejects_bad_messages() {
        let good = serde_json::to_value(
            Envelope::from_event("spot", "BTCUSDT", "e1", 1, 5, &trade()).unwrap(),
        )
        .unwrap();
        let mutate = |k: &str, v: serde_json::Value| {
            let mut x = good.clone();
            x[k] = v;
            Envelope::decode(&serde_json::to_vec(&x).unwrap())
        };
        assert!(mutate("v", 2.into()).is_err());
        assert!(mutate("seq", "0".into()).is_err());
        assert!(mutate("seq", 5.into()).is_err());
        assert!(mutate("symbol", "BTC.*".into()).is_err());
        assert!(mutate("observed_at_us", "-1".into()).is_err());
        let mut x = good.clone();
        x["data"]["price"] = "NaN".into();
        let e = Envelope::decode(&serde_json::to_vec(&x).unwrap()).unwrap();
        assert!(e.to_event(1).is_err());
        assert!(Envelope::from_event("spot", "ETHUSDT", "e1", 1, 5, &trade()).is_err());
    }
}
