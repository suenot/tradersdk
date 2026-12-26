//! The streams of an exchange, one event at a time.

use rust_decimal::Decimal;
use std::collections::HashMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use tokio::sync::{mpsc, watch, Mutex};
use tokio::task::JoinHandle;
use tradersdk_core::exchange::{
    AccountEvent, AccountStream, BookLevel, Capability, Exchange, ExchangeConfig,
};
use tradersdk_core::models::{MarketDataEvent, MarketDataSubscription, OrderbookLevel};
use tradersdk_core::{ErrorKind, ExchangeError, ExchangeResult};

use crate::params::{AccountEventsParams, MarketEventsParams};
use crate::{invalid_request, json, parse, wire};

/// A stream of the library.
#[derive(Debug, Clone, Copy)]
pub struct StreamInfo {
    /// Its name.
    pub name: &'static str,
    /// What it sends.
    pub doc: &'static str,
    /// What the exchange must support for it. `None` when every one has it.
    pub capability: Option<Capability>,
}

/// Every stream of [`Client::subscribe`](crate::Client::subscribe).
pub const STREAMS: &[StreamInfo] = &[
    StreamInfo {
        name: "account_events",
        doc: " Order changes and executions of the account as they happen.\n",
        capability: Some(Capability::AccountEvents),
    },
    StreamInfo {
        name: "market_events",
        doc: " Trades and order book changes as they happen. The stream connects after this\n call returns, and again by itself. When the reader is slower than the market,\n events wait and none is dropped. Prices and sizes are exact up to 15 digits.\n",
        capability: None,
    },
];

/// An open stream.
#[derive(Debug)]
pub struct Events {
    state: Mutex<State>,
    closed: watch::Sender<bool>,
}

#[derive(Debug)]
struct State {
    /// `None` when the stream has ended.
    source: Option<Source>,
    /// An event that [`Events::ready`] has seen and nobody has taken yet.
    seen: Option<String>,
}

impl State {
    /// The next event as JSON. Dropping the future loses no event.
    async fn read(&mut self) -> Option<String> {
        if let Some(event) = self.seen.take() {
            return Some(event);
        }
        let event = match self.source.as_mut()? {
            Source::Account(stream) => stream.recv().await.map(|event| json(&account(event))),
            Source::Market(market) => {
                let event = market.events.recv().await;
                event.map(|event| json(&market_event(event, &market.symbols)))
            }
        };
        if event.is_none() {
            self.source = None;
        }
        event
    }
}

#[derive(Debug)]
enum Source {
    Account(AccountStream),
    Market(Market),
}

#[derive(Debug)]
struct Market {
    events: mpsc::Receiver<MarketDataEvent>,
    task: JoinHandle<()>,
    /// Unified symbols by the symbols of the exchange.
    symbols: HashMap<String, String>,
}

impl Drop for Market {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Events {
    fn new(source: Source) -> Self {
        Self {
            state: Mutex::new(State {
                source: Some(source),
                seen: None,
            }),
            closed: watch::Sender::new(false),
        }
    }

    /// The next event as JSON: [`wire::AccountEvent`] or [`wire::MarketEvent`].
    /// `None` when the stream has ended or was closed.
    ///
    /// Dropping the future loses no event. Of two readers each event goes to one.
    pub async fn next(&self) -> Option<String> {
        self.until_closed(async { self.state.lock().await.read().await })
            .await
    }

    /// Wait until [`Events::take`] has an event. False when the stream has ended or
    /// was closed.
    ///
    /// With several readers another one may take the event first: then wait again.
    pub async fn ready(&self) -> bool {
        let see = async {
            let mut state = self.state.lock().await;
            state.seen = state.read().await;
            state.seen.is_some().then_some(())
        };
        self.until_closed(see).await.is_some()
    }

    /// The next event if there is one now, as [`Events::next`] has it.
    ///
    /// A reader that takes events until there is none, and only then waits in
    /// [`Events::ready`], waits once for many events. It also loses none when its wait
    /// is given up at the moment an event arrives.
    pub fn take(&self) -> Option<String> {
        // Another reader waits, so there is none.
        let mut state = self.state.try_lock().ok()?;
        let event = match pin!(state.read()).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(event) => event,
            Poll::Pending => None,
        };
        drop(state);
        self.release_if_closed();
        event
    }

    async fn until_closed<T>(&self, read: impl Future<Output = Option<T>>) -> Option<T> {
        let mut closed = self.closed.subscribe();
        let answer = tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => None,
            answer = read => answer,
        };
        self.release_if_closed();
        answer
    }

    /// Every reader ends with this: `close` could not drop the connection while the
    /// reader held it.
    fn release_if_closed(&self) {
        if *self.closed.borrow() {
            self.release();
        }
    }

    /// Close the stream. A reader that waits is told that it has ended.
    pub fn close(&self) {
        self.closed.send_replace(true);
        self.release();
    }

    /// Drop the connection, unless a reader holds it: that one does it then.
    fn release(&self) {
        if let Ok(mut state) = self.state.try_lock() {
            state.source = None;
            state.seen = None;
        }
    }
}

/// Open a stream of [`STREAMS`].
pub(crate) async fn open(
    exchange: Arc<dyn Exchange>,
    config: ExchangeConfig,
    stream: &'static str,
    params: String,
) -> ExchangeResult<Events> {
    let name = exchange.name();
    match stream {
        "account_events" => {
            let params: AccountEventsParams = parse(name, stream, &params)?;
            let buffer = buffer(name, params.buffer)?;
            let events = exchange.account_events(buffer).await?;
            Ok(Events::new(Source::Account(events)))
        }
        "market_events" => {
            let params: MarketEventsParams = parse(name, stream, &params)?;
            let market = open_market(exchange, config, params).await?;
            Ok(Events::new(Source::Market(market)))
        }
        _ => Err(invalid_request(
            name,
            format!("there is no stream {stream}"),
        )),
    }
}

/// Most events that can wait for a reader.
const MOST: u32 = 1 << 20;

fn buffer(exchange: &'static str, buffer: u32) -> ExchangeResult<usize> {
    match buffer {
        1..=MOST => Ok(buffer as usize),
        _ => Err(invalid_request(
            exchange,
            format!("buffer must be from 1 to {MOST}"),
        )),
    }
}

async fn open_market(
    exchange: Arc<dyn Exchange>,
    config: ExchangeConfig,
    params: MarketEventsParams,
) -> ExchangeResult<Market> {
    let name = exchange.name();
    let buffer = buffer(name, params.buffer)?;
    if params.symbols.is_empty() {
        return Err(invalid_request(name, "market_events: symbols is empty"));
    }
    if !params.trades && !params.book {
        return Err(invalid_request(
            name,
            "market_events: ask for trades, for the book or for both",
        ));
    }
    let mut symbols = HashMap::new();
    let mut native = Vec::new();
    for symbol in &params.symbols {
        let instrument = exchange.instrument(symbol).await?;
        let known = symbols.insert(instrument.native.clone(), instrument.symbol.clone());
        if known.is_none() {
            native.push(instrument.native.clone());
        }
    }
    let stream = tradersdk_providers::create_market_stream(name, config)?;
    let subscription = MarketDataSubscription {
        symbols: native,
        trades: params.trades,
        book: params.book,
        book_depth: params.book_depth,
    };
    let (events, task) = stream
        .subscribe(subscription, buffer)
        .await
        .map_err(|error| {
            error.downcast::<ExchangeError>().unwrap_or_else(|error| {
                ExchangeError::new(ErrorKind::WebSocket, name, format!("{error:#}"))
            })
        })?;
    Ok(Market {
        events,
        task,
        symbols,
    })
}

fn account(event: AccountEvent) -> wire::AccountEvent {
    use wire::AccountEvent as Wire;
    match event {
        AccountEvent::Order(order) => Wire::Order { order },
        AccountEvent::Fill(fill) => Wire::Fill { fill },
        AccountEvent::Reconnected => Wire::Reconnected,
        AccountEvent::Unreadable(error) => Wire::Unreadable {
            error: (&error).into(),
        },
        AccountEvent::Closed(error) => Wire::Closed {
            error: (&error).into(),
        },
        // The enum may grow. Say that something was not passed on.
        other => Wire::Unreadable {
            error: (&ExchangeError::new(
                ErrorKind::InvalidResponse,
                crate::LIBRARY,
                format!("an event this version cannot pass on: {other:?}"),
            ))
                .into(),
        },
    }
}

/// The market streams read prices as floats. Their shortest text is what the
/// exchange sent.
fn decimal(number: f64) -> Option<Decimal> {
    Decimal::from_str_exact(&number.to_string()).ok()
}

fn levels(levels: &[OrderbookLevel]) -> Option<Vec<BookLevel>> {
    let level = |level: &OrderbookLevel| {
        Some(BookLevel {
            price: decimal(level.price)?,
            quantity: decimal(level.quantity)?,
        })
    };
    levels.iter().map(level).collect()
}

fn market_event(event: MarketDataEvent, symbols: &HashMap<String, String>) -> wire::MarketEvent {
    use wire::MarketEvent as Wire;
    let unified = |native: String| symbols.get(&native).cloned().unwrap_or(native);
    match event {
        MarketDataEvent::Trade(trade) => {
            let symbol = unified(trade.symbol);
            match (decimal(trade.price), decimal(trade.quantity)) {
                (Some(price), Some(quantity)) => Wire::Trade {
                    symbol,
                    trade_id: trade.trade_id,
                    price,
                    quantity,
                    taker_side: trade.taker_side,
                    ts_us: trade.ts_exchange_ms.saturating_mul(1000),
                    received_us: trade.ts_local_ns / 1000,
                },
                _ => Wire::Gap { symbol },
            }
        }
        MarketDataEvent::Book(update) => {
            let symbol = unified(update.symbol);
            match (levels(&update.bids), levels(&update.asks)) {
                (Some(bids), Some(asks)) => Wire::Book {
                    symbol,
                    kind: update.kind,
                    bids,
                    asks,
                    first_sequence: update.first_seq,
                    last_sequence: update.last_seq,
                    previous_sequence: update.prev_seq,
                    ts_us: update.ts_exchange_ms.saturating_mul(1000),
                    received_us: update.ts_local_ns / 1000,
                },
                _ => Wire::Gap { symbol },
            }
        }
        MarketDataEvent::Gap { symbol, .. } => Wire::Gap {
            symbol: unified(symbol),
        },
        MarketDataEvent::Reconnected { ts_local_ns, .. } => Wire::Reconnected {
            received_us: ts_local_ns / 1000,
        },
    }
}

/// Parameters and event of every stream, in the order of [`STREAMS`].
#[cfg(feature = "contract")]
pub(crate) fn schemas(
    types: &mut schemars::gen::SchemaGenerator,
) -> Vec<(schemars::schema::Schema, schemars::schema::Schema)> {
    use schemars::JsonSchema;
    vec![
        (
            AccountEventsParams::json_schema(types),
            types.subschema_for::<wire::AccountEvent>(),
        ),
        (
            MarketEventsParams::json_schema(types),
            types.subschema_for::<wire::MarketEvent>(),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reader holds the connection when the stream is closed, and an event
    /// arrives at that moment.
    #[tokio::test]
    async fn a_reader_with_an_event_also_releases_a_closed_stream() {
        let (_sender, events) = mpsc::channel(1);
        let events = Events::new(Source::Market(Market {
            events,
            task: tokio::spawn(std::future::pending()),
            symbols: HashMap::new(),
        }));
        let read = events.until_closed(async {
            let _held = events.state.lock().await;
            events.close();
            Some("an event")
        });
        assert_eq!(read.await, Some("an event"));
        assert!(events.state.lock().await.source.is_none());
        assert_eq!(events.next().await, None);
    }

    #[test]
    fn a_float_of_a_stream_keeps_its_digits() {
        for text in ["47000.5", "0.00000001", "0.1", "123456.789", "0"] {
            let number: f64 = text.parse().unwrap();
            assert_eq!(decimal(number).unwrap().to_string(), text);
        }
        assert_eq!(decimal(f64::NAN), None);
        assert_eq!(decimal(f64::INFINITY), None);
    }
}
