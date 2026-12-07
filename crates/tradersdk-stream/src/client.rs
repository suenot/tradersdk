//! Live client on the regional Stream broker.

use crate::envelope::{self, Envelope, Kind, Payload};
use crate::pricing::{Bill, Channel, Meter, PRICE_V1};
use crate::sequencer::{Sequencer, Verdict};
use async_trait::async_trait;
use futures_util::stream::{select_all, SelectAll};
use futures_util::StreamExt;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tradersdk_core::models::{
    now_ns, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
};
use tradersdk_core::MarketDataStream;

/// Inbox prefix of an API key: `_INBOX.` plus the first 16 hex characters of
/// sha256(key). A plain NATS client must set the same prefix
/// (`custom_inbox_prefix`, `inbox_prefix` in nats.go/nats.py) to receive snapshot replies.
pub fn inbox_prefix(token: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(token.as_bytes());
    let hex: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("_INBOX.{hex}")
}

/// Connection to one Stream region.
///
/// ```no_run
/// use tradersdk_core::{MarketDataStream, models::{MarketDataSubscription, MarketType}};
/// # async fn run() -> anyhow::Result<()> {
/// let stream = tradersdk_stream::Stream::connect("tls://broker.example:4222", "mk_live_...").await?;
/// let binance = stream.market("binance", MarketType::Spot);
/// let (mut rx, _task) = binance
///     .subscribe(MarketDataSubscription::trades_and_book(&["BTCUSDT"]), 4096)
///     .await?;
/// while let Some(event) = rx.recv().await {
///     println!("{event:?}");
/// }
/// println!("this month so far: ${:.4}", stream.bill().accrued_usd);
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Stream {
    client: async_nats::Client,
    meter: Arc<Meter>,
}

impl Stream {
    /// Connect with an auth.marketmaker.cc API key or session token. The broker checks it
    /// and allows exactly the channels of the account's grant.
    ///
    /// Replies to snapshot requests arrive under the key's own inbox prefix
    /// ([`inbox_prefix`]); the broker lets a connection subscribe only there.
    pub async fn connect(url: &str, token: &str) -> anyhow::Result<Self> {
        let client = async_nats::ConnectOptions::with_token(token.to_string())
            .custom_inbox_prefix(inbox_prefix(token))
            .name(concat!("tradersdk-stream/", env!("CARGO_PKG_VERSION")))
            .connect(url)
            .await?;
        Ok(Self::from_client(client))
    }

    /// Use an existing NATS client (tests, custom TLS or options).
    pub fn from_client(client: async_nats::Client) -> Self {
        Self {
            client,
            meter: Arc::new(Meter::new(PRICE_V1)),
        }
    }

    /// One venue and market of this region, as a TraderSDK `MarketDataStream`.
    pub fn market(&self, venue: &str, market: MarketType) -> StreamMarket {
        StreamMarket {
            client: self.client.clone(),
            meter: self.meter.clone(),
            venue: venue.to_string(),
            market,
            snapshot_timeout: Duration::from_secs(5),
        }
    }

    /// What the channels opened through this connection cost this month.
    pub fn bill(&self) -> Bill {
        self.meter.bill()
    }

    pub fn meter(&self) -> Arc<Meter> {
        self.meter.clone()
    }
}

/// One venue and market on Stream. Implements the same trait as a direct exchange
/// stream, with the same contract: the book starts with a `Snapshot`, a lost message
/// is reported as `MarketDataEvent::Gap` (expected and got are Stream sequence numbers)
/// and the book is rebuilt from a fresh snapshot before deltas continue.
/// `book_depth` is ignored: Stream carries one book depth per instrument.
pub struct StreamMarket {
    client: async_nats::Client,
    meter: Arc<Meter>,
    venue: String,
    market: MarketType,
    snapshot_timeout: Duration,
}

impl StreamMarket {
    pub fn with_snapshot_timeout(mut self, t: Duration) -> Self {
        self.snapshot_timeout = t;
        self
    }
}

/// Closes the metered channels when the task ends or is aborted.
struct Metered {
    meter: Arc<Meter>,
    channels: Vec<Channel>,
}

impl Drop for Metered {
    fn drop(&mut self) {
        for c in &self.channels {
            self.meter.close(c);
        }
    }
}

struct Task {
    client: async_nats::Client,
    venue: String,
    market: String,
    books: BTreeSet<String>,
    snapshot_timeout: Duration,
    seq: Sequencer,
    _metered: Metered,
}

#[async_trait]
impl MarketDataStream for StreamMarket {
    fn exchange_name(&self) -> &str {
        &self.venue
    }

    fn market_type(&self) -> MarketType {
        self.market
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> anyhow::Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let market = self.market.to_string();
        let symbols: BTreeSet<String> = subscription.symbols.iter().cloned().collect();
        if symbols.is_empty() || !(subscription.trades || subscription.book) {
            anyhow::bail!("nothing to subscribe to");
        }
        let mut channels = Vec::new();
        let mut subjects = Vec::new();
        for s in &symbols {
            for (on, kind) in [
                (subscription.trades, Kind::Trade),
                (subscription.book, Kind::Book),
            ] {
                if on {
                    channels.push(Channel::new(&self.venue, &market, s, kind));
                    subjects.push(envelope::subject(&self.venue, &market, s, kind)?);
                }
            }
            // Edge notices (exchange gaps, reconnects): free.
            subjects.push(envelope::subject(&self.venue, &market, s, Kind::Status)?);
        }
        // Subscribe to everything before asking for book snapshots, so no delta
        // published in between is missed.
        let mut subs = Vec::with_capacity(subjects.len());
        for s in subjects {
            subs.push(self.client.subscribe(s).await?);
        }
        self.client.flush().await?;
        for c in &channels {
            self.meter.open(c);
        }
        let task = Task {
            client: self.client.clone(),
            venue: self.venue.clone(),
            market,
            books: if subscription.book {
                symbols
            } else {
                BTreeSet::new()
            },
            snapshot_timeout: self.snapshot_timeout,
            seq: Sequencer::new(),
            _metered: Metered {
                meter: self.meter.clone(),
                channels,
            },
        };
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let handle = tokio::spawn(task.run(select_all(subs), tx));
        Ok((rx, handle))
    }
}

impl Task {
    async fn run(
        mut self,
        mut msgs: SelectAll<async_nats::Subscriber>,
        tx: mpsc::Sender<MarketDataEvent>,
    ) {
        for symbol in self.books.clone() {
            if !self.resync(&symbol, &tx).await {
                return;
            }
        }
        while let Some(msg) = msgs.next().await {
            let Ok(env) = Envelope::decode(&msg.payload) else {
                continue;
            };
            let subject = msg.subject.to_string();
            if env.subject().ok().as_deref() != Some(subject.as_str())
                || env.venue != self.venue
                || env.market != self.market
            {
                continue;
            }
            let Ok(n) = env.seq() else { continue };
            let mut verdict = self.seq.check(&subject, &env.epoch, n);
            for _ in 0..3 {
                let Verdict::Gap { expected, got } = verdict else {
                    break;
                };
                let gap = MarketDataEvent::Gap {
                    exchange: self.venue.clone(),
                    symbol: env.symbol.clone(),
                    expected,
                    got: Some(got),
                };
                if tx.send(gap).await.is_err() {
                    return;
                }
                if !self.books.contains(&env.symbol) {
                    verdict = Verdict::Accept;
                    break;
                }
                if !self.resync(&env.symbol, &tx).await {
                    return;
                }
                verdict = if env.kind() == Kind::Book {
                    self.seq.check(&subject, &env.epoch, n)
                } else {
                    Verdict::Accept
                };
            }
            if verdict != Verdict::Accept {
                continue;
            }
            if let Ok(Some(event)) = env.to_event(now_ns()) {
                if tx.send(event).await.is_err() {
                    return;
                }
            }
        }
    }

    /// Fetch a book snapshot and restart the book from it. Retries with backoff
    /// (1 s doubling to 30 s) until it succeeds or the reader goes away.
    async fn resync(&mut self, symbol: &str, tx: &mpsc::Sender<MarketDataEvent>) -> bool {
        let (Ok(req), Ok(book_subject)) = (
            envelope::snapshot_subject(&self.venue, &self.market, symbol),
            envelope::subject(&self.venue, &self.market, symbol, Kind::Book),
        ) else {
            return false;
        };
        let mut wait = Duration::from_secs(1);
        loop {
            if tx.is_closed() {
                return false;
            }
            let reply = tokio::time::timeout(
                self.snapshot_timeout,
                self.client.request(req.clone(), bytes::Bytes::new()),
            )
            .await;
            if let Ok(Ok(msg)) = reply {
                if let Ok(env) = Envelope::decode(&msg.payload) {
                    let fits = env.venue == self.venue
                        && env.market == self.market
                        && env.symbol == symbol;
                    if let (true, Payload::Book(b), Ok(n)) = (fits, &env.payload, env.seq()) {
                        if b.update == BookUpdateKind::Snapshot {
                            if let Ok(Some(event)) = env.to_event(now_ns()) {
                                self.seq.reset(&book_subject, &env.epoch, n);
                                return tx.send(event).await.is_ok();
                            }
                        }
                    }
                }
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(30));
        }
    }
}

#[cfg(test)]
mod inbox_tests {
    #[test]
    fn inbox_prefix_is_sha256_of_the_key() {
        // The broker (stream-gate) grants _INBOX.<first 16 hex of sha256(key)>.>
        let p = super::inbox_prefix("mk_live_abc");
        assert_eq!(p, "_INBOX.d62daefb50662cf2");
        assert_eq!(p, super::inbox_prefix("mk_live_abc"));
        assert_ne!(p, super::inbox_prefix("mk_live_abd"));
    }
}
