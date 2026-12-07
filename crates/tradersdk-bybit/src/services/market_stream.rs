//! Continuous public trade and order book stream for Bybit.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use tracing::warn;
use tradersdk_core::models::{
    now_ns, BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    ObservedMarketDataEvent, OrderbookLevel, PublicTrade, StreamObservation, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;

use super::ws_stream::MarketStreamService;

const INITIAL_RECONNECT_SECS: u64 = 1;
const MAX_RECONNECT_SECS: u64 = 30;
const PING_INTERVAL: Duration = Duration::from_secs(20);

async fn wait_before_reconnect(delay: u64, tx: &StreamOutput) -> bool {
    tokio::select! {
        _ = tx.closed() => false,
        _ = tokio::time::sleep(Duration::from_secs(delay)) => true,
    }
}

fn next_reconnect_delay(delay: u64) -> u64 {
    delay.saturating_mul(2).min(MAX_RECONNECT_SECS)
}

enum StreamOutput {
    Legacy(mpsc::Sender<MarketDataEvent>),
    Observed {
        tx: mpsc::Sender<ObservedMarketDataEvent>,
        attempt: String,
        sequence: u64,
    },
}

impl StreamOutput {
    fn is_closed(&self) -> bool {
        match self {
            Self::Legacy(tx) => tx.is_closed(),
            Self::Observed { tx, .. } => tx.is_closed(),
        }
    }
    async fn closed(&self) {
        match self {
            Self::Legacy(tx) => tx.closed().await,
            Self::Observed { tx, .. } => tx.closed().await,
        }
    }
    fn begin_attempt(&mut self) {
        if let Self::Observed {
            attempt, sequence, ..
        } = self
        {
            *attempt = uuid::Uuid::new_v4().to_string();
            *sequence = 0;
        }
    }
    async fn observe(&mut self, payload: StreamObservation, ns: i64) -> Result<(), ()> {
        match self {
            Self::Legacy(_) => Ok(()),
            Self::Observed {
                tx,
                attempt,
                sequence,
            } => {
                *sequence = sequence.checked_add(1).ok_or(())?;
                tokio::time::timeout(
                    Duration::from_secs(5),
                    tx.send(ObservedMarketDataEvent {
                        attempt_id: attempt.clone(),
                        sequence: *sequence,
                        observed_ns: ns.to_string(),
                        payload,
                    }),
                )
                .await
                .map_err(|_| ())?
                .map_err(|_| ())
            }
        }
    }
    async fn send(&mut self, event: MarketDataEvent) -> Result<(), ()> {
        match self {
            Self::Legacy(tx) => tx.send(event).await.map_err(|_| ()),
            Self::Observed { .. } => {
                let ns = match &event {
                    MarketDataEvent::Trade(t) => t.ts_local_ns,
                    MarketDataEvent::Book(b) => b.ts_local_ns,
                    MarketDataEvent::Reconnected { ts_local_ns, .. } => *ts_local_ns,
                    _ => now_ns(),
                };
                self.observe(StreamObservation::Data(event), ns).await
            }
        }
    }
    fn observed(&self) -> bool {
        matches!(self, Self::Observed { .. })
    }
}

impl MarketStreamService {
    fn topics(&self, sub: &MarketDataSubscription) -> Vec<String> {
        let depth = selected_depth(self.market_type, sub.book_depth);
        let mut topics = Vec::new();
        for symbol in &sub.symbols {
            let symbol = self.format_symbol(symbol);
            if sub.trades {
                topics.push(format!("publicTrade.{symbol}"));
            }
            if sub.book {
                topics.push(format!("orderbook.{depth}.{symbol}"));
            }
        }
        topics
    }

    fn book_symbols(&self, sub: &MarketDataSubscription) -> Vec<String> {
        if sub.book {
            sub.symbols
                .iter()
                .map(|symbol| self.format_symbol(symbol))
                .collect()
        } else {
            Vec::new()
        }
    }
}

#[async_trait]
impl MarketDataStream for MarketStreamService {
    fn exchange_name(&self) -> &str {
        "bybit"
    }

    fn market_type(&self) -> MarketType {
        self.market_type
    }

    async fn subscribe(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<MarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let handle = self.spawn_stream(subscription, StreamOutput::Legacy(tx));
        Ok((rx, handle))
    }
}

impl MarketStreamService {
    /// Opt-in single ordered channel; no changes to MarketDataStream consumers.
    /// Missing terminal records (abort/crash) leave the connection unqualified.
    pub async fn subscribe_observed(
        &self,
        subscription: MarketDataSubscription,
        buffer: usize,
    ) -> Result<(mpsc::Receiver<ObservedMarketDataEvent>, JoinHandle<()>)> {
        let (tx, rx) = mpsc::channel(buffer.max(1));
        let handle = self.spawn_stream(
            subscription,
            StreamOutput::Observed {
                tx,
                attempt: String::new(),
                sequence: 0,
            },
        );
        Ok((rx, handle))
    }

    fn spawn_stream(
        &self,
        subscription: MarketDataSubscription,
        mut tx: StreamOutput,
    ) -> JoinHandle<()> {
        let service = Self::new(self.testnet, self.market_type).with_ws_url(self.get_ws_url());
        let topics = service.topics(&subscription);
        let book_symbols = service.book_symbols(&subscription);
        tokio::spawn(async move {
            let mut delay = INITIAL_RECONNECT_SECS;
            let mut connected_before = false;
            loop {
                if tx.is_closed() {
                    break;
                }
                tx.begin_attempt();
                if tx
                    .observe(StreamObservation::ConnectAttempt, now_ns())
                    .await
                    .is_err()
                {
                    return;
                }
                let connection = tokio::select! {
                    _ = tx.closed() => return,
                    result = connect_async(service.get_ws_url()) => result,
                };
                let (mut socket, _) = match connection {
                    Ok(pair) => pair,
                    Err(err) => {
                        warn!("Bybit market data connection failed: {err}");
                        if tx
                            .observe(StreamObservation::ConnectFailed, now_ns())
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if !wait_before_reconnect(delay, &tx).await {
                            return;
                        }
                        delay = next_reconnect_delay(delay);
                        continue;
                    }
                };
                if tx
                    .observe(StreamObservation::Connected, now_ns())
                    .await
                    .is_err()
                {
                    return;
                }
                let mut pending: HashMap<String, Vec<String>> = HashMap::new();
                let mut send_failed = false;
                for (i, batch) in topics.chunks(10).enumerate() {
                    let request_id = format!("initial-{i}");
                    let mut msg = serde_json::json!({"op":"subscribe", "args":batch});
                    if tx.observed() {
                        msg["req_id"] = serde_json::json!(request_id);
                    }
                    if socket.send(Message::Text(msg.to_string())).await.is_err() {
                        send_failed = true;
                        break;
                    }
                    if tx.observed() {
                        pending.insert(request_id.clone(), batch.to_vec());
                        if tx
                            .observe(
                                StreamObservation::SubscriptionSent {
                                    request_id,
                                    topics: batch.to_vec(),
                                },
                                now_ns(),
                            )
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                if send_failed {
                    // Drop the socket before waiting for a potentially blocked consumer.
                    let disconnected_ns = now_ns();
                    drop(socket);
                    if tx
                        .observe(
                            StreamObservation::Disconnected {
                                reason: "subscribe_send_failed".into(),
                            },
                            disconnected_ns,
                        )
                        .await
                        .is_err()
                    {
                        return;
                    }
                    if !wait_before_reconnect(delay, &tx).await {
                        return;
                    }
                    delay = next_reconnect_delay(delay);
                    continue;
                }
                delay = INITIAL_RECONNECT_SECS;
                if connected_before
                    && tx
                        .send(MarketDataEvent::Reconnected {
                            exchange: "bybit".into(),
                            ts_local_ns: now_ns(),
                        })
                        .await
                        .is_err()
                {
                    return;
                }
                connected_before = true;
                let mut last_seq: HashMap<String, u64> = HashMap::new();
                let mut awaiting_snapshot: HashSet<String> = book_symbols.iter().cloned().collect();
                let mut ping = tokio::time::interval(PING_INTERVAL);
                ping.tick().await;
                loop {
                    tokio::select! {
                        _ = tx.closed() => { let _ = socket.close(None).await; return; }
                        _ = ping.tick() => {
                            if socket.send(Message::Text(r#"{"op":"ping"}"#.to_owned())).await.is_err() { break; }
                        }
                        frame = socket.next() => {
                            let local_ns = now_ns();
                            match frame {
                                Some(Ok(Message::Text(text))) => {
                                    if let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) {
                                        if tx.observed() && value.get("op").and_then(|v| v.as_str()) == Some("subscribe") {
                                            let response = match (value.get("req_id").and_then(|v| v.as_str()), value.get("success").and_then(|v| v.as_bool())) {
                                                (Some(id), Some(success)) => match pending.remove(id) {
                                                    Some(topics) => StreamObservation::SubscriptionResponse { request_id: id.to_owned(), topics, success },
                                                    None => StreamObservation::UncorrelatedSubscriptionResponse,
                                                },
                                                _ => StreamObservation::UncorrelatedSubscriptionResponse,
                                            };
                                            if tx.observe(response, local_ns).await.is_err() { return; }
                                        }
                                        if let Some(topic) = value.get("topic").and_then(|v| v.as_str()) {
                                            if topic.starts_with("publicTrade.") {
                                                if let Some(data) = value.get("data").and_then(|v| v.as_array()) {
                                                    if data.is_empty() && tx.observe(StreamObservation::TradeParseRejected { topic: topic.to_owned() }, local_ns).await.is_err() { return; }
                                                    for row in data {
                                                        if let Some(event) = parse_trade(topic, row, local_ns).filter(|event| !tx.observed() || valid_observed_trade(topic, event)) {
                                                            if tx.send(MarketDataEvent::Trade(event)).await.is_err() { return; }
                                                        } else if tx.observe(StreamObservation::TradeParseRejected { topic: topic.to_owned() }, local_ns).await.is_err() { return; }
                                                    }
                                                } else if tx.observe(StreamObservation::TradeParseRejected { topic: topic.to_owned() }, local_ns).await.is_err() { return; }
                                            } else if topic.starts_with("orderbook.") {
                                                if let Some(book) = parse_book(topic, &value, local_ns) {
                                                    let symbol = book.symbol.clone();
                                                    if book.kind == BookUpdateKind::Snapshot {
                                                        awaiting_snapshot.remove(&symbol);
                                                        if let Some(seq) = book.last_seq { last_seq.insert(symbol, seq); }
                                                    } else {
                                                        // The trait contract requires an initial Snapshot.
                                                        // Do not expose a delta that raced ahead of it.
                                                        if awaiting_snapshot.contains(&symbol) || !last_seq.contains_key(&symbol) { continue; }
                                                        if let Some(got) = book.last_seq {
                                                            if let Some(prev) = last_seq.get(&symbol).copied() {
                                                                let expected = prev.saturating_add(1);
                                                                if sequence_gap(Some(prev), got) {
                                                                    if tx.send(MarketDataEvent::Gap { exchange: "bybit".into(), symbol: symbol.clone(), expected: Some(expected), got: Some(got) }).await.is_err() { return; }
                                                                    awaiting_snapshot.insert(symbol.clone());
                                                                    let args = vec![topic.to_owned()];
                                                                    let unsub = serde_json::json!({"op":"unsubscribe", "args":args});
                                                                    let sub = serde_json::json!({"op":"subscribe", "args":[topic]});
                                                                    if socket.send(Message::Text(unsub.to_string())).await.is_err() || socket.send(Message::Text(sub.to_string())).await.is_err() { break; }
                                                                    continue;
                                                                }
                                                            }
                                                            last_seq.insert(symbol, got);
                                                        }
                                                    }
                                                    if tx.send(MarketDataEvent::Book(book)).await.is_err() { return; }
                                                }
                                            }
                                        }
                                    } else if tx.observe(StreamObservation::MalformedText, local_ns).await.is_err() { return; }
                                }
                                Some(Ok(Message::Ping(data))) => { if socket.send(Message::Pong(data)).await.is_err() { break; } }
                                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                                _ => {}
                            }
                        }
                    }
                }
                let disconnected_ns = now_ns();
                drop(socket);
                if tx
                    .observe(
                        StreamObservation::Disconnected {
                            reason: "read_or_write_loop_ended".into(),
                        },
                        disconnected_ns,
                    )
                    .await
                    .is_err()
                {
                    return;
                }
                if tx.is_closed() {
                    break;
                }
                if !wait_before_reconnect(delay, &tx).await {
                    return;
                }
                delay = next_reconnect_delay(delay);
            }
        })
    }
}

fn selected_depth(market: MarketType, requested: Option<u32>) -> u32 {
    let (supported, default) = match market {
        MarketType::Spot => (&[1_u32, 50, 200][..], 50),
        MarketType::Swap => (&[1_u32, 50, 200, 500][..], 50),
    };
    let value = requested.unwrap_or(default);
    *supported
        .iter()
        .min_by_key(|d| (**d).abs_diff(value))
        .unwrap_or(&default)
}

fn sequence_gap(previous: Option<u64>, got: u64) -> bool {
    previous.is_some_and(|previous| got != previous.saturating_add(1))
}

fn valid_observed_trade(topic: &str, trade: &PublicTrade) -> bool {
    topic.strip_prefix("publicTrade.") == Some(trade.symbol.as_str())
        && !trade.trade_id.trim().is_empty()
        && trade.price.is_finite()
        && trade.price > 0.0
        && trade.quantity.is_finite()
        && trade.quantity > 0.0
        && trade.ts_exchange_ms > 0
        && !matches!(trade.taker_side, TakerSide::Unknown)
}

fn parse_trade(topic: &str, row: &serde_json::Value, local_ns: i64) -> Option<PublicTrade> {
    let symbol = row.get("s")?.as_str()?.to_owned();
    let side = match row.get("S")?.as_str()? {
        "Buy" => TakerSide::Buy,
        "Sell" => TakerSide::Sell,
        _ => TakerSide::Unknown,
    };
    Some(PublicTrade {
        exchange: "bybit".into(),
        symbol: if symbol.is_empty() {
            topic.rsplit('.').next()?.into()
        } else {
            symbol
        },
        trade_id: row.get("i")?.as_str()?.to_owned(),
        price: parse_num(row.get("p")?)?,
        quantity: parse_num(row.get("v")?)?,
        taker_side: side,
        ts_exchange_ms: row.get("T")?.as_i64()?,
        ts_local_ns: local_ns,
    })
}

fn parse_book(topic: &str, value: &serde_json::Value, local_ns: i64) -> Option<BookUpdate> {
    let data = value.get("data")?;
    let symbol = data.get("s")?.as_str()?.to_owned();
    let seq = data.get("u").and_then(|v| v.as_u64());
    let kind = if value.get("type").and_then(|v| v.as_str()) == Some("snapshot") || seq == Some(1) {
        BookUpdateKind::Snapshot
    } else {
        BookUpdateKind::Delta
    };
    Some(BookUpdate {
        exchange: "bybit".into(),
        symbol: if symbol.is_empty() {
            topic.rsplit('.').next()?.into()
        } else {
            symbol
        },
        kind,
        bids: parse_levels(data.get("b")?)?,
        asks: parse_levels(data.get("a")?)?,
        first_seq: seq,
        last_seq: seq,
        prev_seq: None,
        ts_exchange_ms: value
            .get("ts")
            .and_then(|v| v.as_i64())
            .or_else(|| data.get("ts").and_then(|v| v.as_i64()))
            .unwrap_or(0),
        ts_local_ns: local_ns,
    })
}

fn parse_levels(value: &serde_json::Value) -> Option<Vec<OrderbookLevel>> {
    value
        .as_array()?
        .iter()
        .map(|level| {
            Some(OrderbookLevel::new(
                parse_num(level.get(0)?)?,
                parse_num(level.get(1)?)?,
            ))
        })
        .collect()
}

fn parse_num(value: &serde_json::Value) -> Option<f64> {
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::protocol::Message};
    use tradersdk_core::models::LocalBook;

    #[test]
    fn parses_recorded_trade_and_book_snapshot_delta() {
        let trade: serde_json::Value = serde_json::from_str(r#"{"topic":"publicTrade.BTCUSDT","data":[{"T":1672304486868,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"16578.50","i":"trade-id"}]}"#).unwrap();
        let parsed = parse_trade("publicTrade.BTCUSDT", &trade["data"][0], 123).unwrap();
        assert_eq!(parsed.trade_id, "trade-id");
        assert_eq!(parsed.taker_side, TakerSide::Buy);
        assert_eq!(parsed.ts_local_ns, 123);

        let snapshot: serde_json::Value = serde_json::from_str(r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1672304486868,"data":{"s":"BTCUSDT","u":100,"b":[["16578.50","1"]],"a":[["16579.00","2"]]}}"#).unwrap();
        assert_eq!(
            parse_book("orderbook.50.BTCUSDT", &snapshot, 1)
                .unwrap()
                .kind,
            BookUpdateKind::Snapshot
        );
        let resend: serde_json::Value = serde_json::from_str(r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1672304486869,"data":{"s":"BTCUSDT","u":1,"b":[],"a":[]}}"#).unwrap();
        assert_eq!(
            parse_book("orderbook.50.BTCUSDT", &resend, 2).unwrap().kind,
            BookUpdateKind::Snapshot
        );
        let delta: serde_json::Value = serde_json::from_str(r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1672304486870,"data":{"s":"BTCUSDT","u":101,"b":[["16578.50","0"]],"a":[]}}"#).unwrap();
        let parsed = parse_book("orderbook.50.BTCUSDT", &delta, 3).unwrap();
        assert_eq!(parsed.kind, BookUpdateKind::Delta);
        assert_eq!(parsed.bids[0].quantity, 0.0);
        assert_eq!(selected_depth(MarketType::Spot, Some(123)), 50);
        assert!(!sequence_gap(Some(100), 101));
        assert!(sequence_gap(Some(100), 103));
    }

    #[test]
    fn reconnect_backoff_starts_at_one_second_and_caps_at_thirty_seconds() {
        assert_eq!(INITIAL_RECONNECT_SECS, 1);
        assert_eq!(MAX_RECONNECT_SECS, 30);
        assert_eq!(next_reconnect_delay(1), 2);
        assert_eq!(next_reconnect_delay(2), 4);
        assert_eq!(next_reconnect_delay(4), 8);
        assert_eq!(next_reconnect_delay(8), 16);
        assert_eq!(next_reconnect_delay(16), 30);
        assert_eq!(next_reconnect_delay(30), 30);
    }

    async fn next_text<S>(socket: &mut tokio_tungstenite::WebSocketStream<S>) -> String
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        loop {
            match socket
                .next()
                .await
                .expect("client websocket closed")
                .expect("websocket read")
            {
                Message::Text(text) => return text,
                Message::Ping(payload) => socket.send(Message::Pong(payload)).await.expect("pong"),
                _ => {}
            }
        }
    }

    async fn next_event(rx: &mut mpsc::Receiver<MarketDataEvent>) -> MarketDataEvent {
        tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("timed out waiting for market data")
            .expect("market stream ended early")
    }

    async fn send_json<S>(socket: &mut tokio_tungstenite::WebSocketStream<S>, value: &str)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        socket
            .send(Message::Text(value.to_owned()))
            .await
            .expect("send fixture frame");
    }

    #[tokio::test]
    async fn reconnect_resyncs_books_gap_isolated_and_trades_continue() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let endpoint = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("first connection");
            let mut first = accept_async(stream).await.expect("first websocket");
            let request: serde_json::Value =
                serde_json::from_str(&next_text(&mut first).await).unwrap();
            assert_eq!(request["op"], "subscribe");
            assert_eq!(request["args"][0], "publicTrade.BTCUSDT");
            assert_eq!(request["args"][1], "orderbook.50.BTCUSDT");

            send_json(&mut first, r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1672304486868,"data":{"s":"BTCUSDT","b":[["100.00","1"]],"a":[["101.00","2"]],"u":100,"seq":123}}"#).await;
            send_json(&mut first, r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1672304486869,"data":{"s":"BTCUSDT","b":[["100.00","3"]],"a":[],"u":101,"seq":124}}"#).await;
            send_json(&mut first, r#"{"topic":"publicTrade.BTCUSDT","data":[{"T":1672304486870,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"100.50","i":"trade-before-gap"}]}"#).await;
            send_json(&mut first, r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1672304486871,"data":{"s":"BTCUSDT","b":[["100.25","1"]],"a":[],"u":103,"seq":125}}"#).await;

            let unsubscribe: serde_json::Value =
                serde_json::from_str(&next_text(&mut first).await).unwrap();
            assert_eq!(unsubscribe["op"], "unsubscribe");
            assert_eq!(unsubscribe["args"][0], "orderbook.50.BTCUSDT");
            let resubscribe: serde_json::Value =
                serde_json::from_str(&next_text(&mut first).await).unwrap();
            assert_eq!(resubscribe["op"], "subscribe");
            assert_eq!(resubscribe["args"][0], "orderbook.50.BTCUSDT");

            send_json(&mut first, r#"{"topic":"publicTrade.BTCUSDT","data":[{"T":1672304486872,"s":"BTCUSDT","S":"Sell","v":"0.002","p":"100.75","i":"trade-during-resync"}]}"#).await;
            send_json(&mut first, r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1672304486873,"data":{"s":"BTCUSDT","b":[["100.50","2"]],"a":[["101.00","3"]],"u":1,"seq":126}}"#).await;
            send_json(&mut first, r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1672304486874,"data":{"s":"BTCUSDT","b":[["100.75","1"]],"a":[],"u":2,"seq":127}}"#).await;
            // Drop the TCP stream without a WebSocket Close frame so the
            // subscriber has to take its disconnect/reconnect path.
            drop(first);

            let (stream, _) = listener.accept().await.expect("reconnected client");
            let mut second = accept_async(stream).await.expect("second websocket");
            let request: serde_json::Value =
                serde_json::from_str(&next_text(&mut second).await).unwrap();
            assert_eq!(request["op"], "subscribe");
            assert!(request["args"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!("publicTrade.BTCUSDT")));
            assert!(request["args"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!("orderbook.50.BTCUSDT")));
            send_json(&mut second, r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot","ts":1672304486875,"data":{"s":"BTCUSDT","b":[["100.50","2"]],"a":[["101.00","4"]],"u":200,"seq":128}}"#).await;
            send_json(&mut second, r#"{"topic":"orderbook.50.BTCUSDT","type":"delta","ts":1672304486876,"data":{"s":"BTCUSDT","b":[["100.75","1"]],"a":[],"u":201,"seq":129}}"#).await;
            send_json(&mut second, r#"{"topic":"publicTrade.BTCUSDT","data":[{"T":1672304486877,"s":"BTCUSDT","S":"Buy","v":"0.003","p":"100.80","i":"trade-after-reconnect"}]}"#).await;
            match second.next().await {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {}
                other => panic!("expected clean client termination, got {other:?}"),
            }
        });

        let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(endpoint);
        let (mut rx, handle) = service
            .subscribe(MarketDataSubscription::trades_and_book(&["BTC"]), 32)
            .await
            .expect("subscribe");
        let mut book = LocalBook::new();
        let mut observed = Vec::new();
        loop {
            let event = next_event(&mut rx).await;
            match &event {
                MarketDataEvent::Book(update) => {
                    book.apply(update).expect("book sequence and levels");
                    if let (Some(best_bid), Some(best_ask)) = (book.best_bid(), book.best_ask()) {
                        assert!(best_bid < best_ask, "local book must remain uncrossed");
                    }
                    observed.push(("book", update.last_seq));
                }
                MarketDataEvent::Trade(trade) => {
                    observed.push(("trade", Some(trade.ts_exchange_ms as u64)))
                }
                MarketDataEvent::Gap { expected, got, .. } => {
                    assert_eq!((*expected, *got), (Some(102), Some(103)));
                    book.clear();
                    observed.push(("gap", *got));
                }
                MarketDataEvent::Reconnected { .. } => observed.push(("reconnected", None)),
            }
            if observed.iter().filter(|(kind, _)| *kind == "trade").count() == 3
                && observed.iter().filter(|(kind, _)| *kind == "book").count() == 6
                && observed.iter().any(|(kind, _)| *kind == "reconnected")
            {
                assert_eq!(book.best_bid(), Some(100.75));
                assert_eq!(book.best_ask(), Some(101.0));
                assert!(book.best_bid().unwrap() < book.best_ask().unwrap());
                break;
            }
        }

        let books: Vec<_> = observed
            .iter()
            .filter(|(kind, _)| *kind == "book")
            .map(|(_, seq)| *seq)
            .collect();
        assert_eq!(
            books,
            vec![Some(100), Some(101), Some(1), Some(2), Some(200), Some(201)]
        );
        let trades: Vec<_> = observed
            .iter()
            .filter(|(kind, _)| *kind == "trade")
            .map(|(_, ts)| *ts)
            .collect();
        assert_eq!(
            trades,
            vec![
                Some(1672304486870),
                Some(1672304486872),
                Some(1672304486877)
            ]
        );
        assert!(
            !books.contains(&Some(103)),
            "gap update must not be applied"
        );
        let event_index = |kind, value| {
            observed
                .iter()
                .position(|(observed_kind, observed_value)| {
                    *observed_kind == kind && *observed_value == value
                })
                .unwrap_or_else(|| panic!("missing {kind} event with value {value:?}"))
        };
        let initial_snapshot = event_index("book", Some(100));
        let initial_delta = event_index("book", Some(101));
        let gap = event_index("gap", Some(103));
        let gap_snapshot = event_index("book", Some(1));
        let gap_delta = event_index("book", Some(2));
        let reconnected = event_index("reconnected", None);
        let reconnect_snapshot = event_index("book", Some(200));
        let reconnect_delta = event_index("book", Some(201));
        assert!(initial_snapshot < initial_delta);
        assert!(initial_delta < gap);
        assert!(gap < gap_snapshot && gap_snapshot < gap_delta);
        assert!(
            gap_delta < reconnected
                && reconnected < reconnect_snapshot
                && reconnect_snapshot < reconnect_delta,
            "reconnect must emit Snapshot -> Delta before Reconnected -> Snapshot -> Delta"
        );
        drop(rx);
        tokio::time::timeout(Duration::from_secs(3), handle)
            .await
            .expect("stream task should terminate when receiver is dropped")
            .expect("stream task panicked");
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("mock server should observe clean termination")
            .expect("mock server task panicked");
    }
    #[tokio::test]
    async fn observed_stream_correlates_requests_and_restarts_attempt_sequence() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut first = accept_async(stream).await.unwrap();
            let request: serde_json::Value =
                serde_json::from_str(&next_text(&mut first).await).unwrap();
            assert_eq!(request["req_id"], "initial-0");
            send_json(
                &mut first,
                r#"{"op":"subscribe","req_id":"unknown","success":true}"#,
            )
            .await;
            send_json(
                &mut first,
                r#"{"op":"subscribe","req_id":"initial-0","success":false}"#,
            )
            .await;
            send_json(
                &mut first,
                r#"{"op":"subscribe","req_id":"initial-0","success":true}"#,
            )
            .await;
            send_json(&mut first, "{").await;
            send_json(&mut first, r#"{"topic":"publicTrade.BTCUSDT","data":[{},{"T":1672304486870,"s":"BTCUSDT","S":"Buy","v":"1","p":"100","i":"first"}]}"#).await;
            drop(first);
            let (stream, _) = listener.accept().await.unwrap();
            let mut second = accept_async(stream).await.unwrap();
            let _: serde_json::Value = serde_json::from_str(&next_text(&mut second).await).unwrap();
            send_json(
                &mut second,
                r#"{"op":"subscribe","req_id":"initial-0","success":true}"#,
            )
            .await;
            send_json(&mut second, r#"{"topic":"publicTrade.BTCUSDT","data":[{"T":1672304486871,"s":"BTCUSDT","S":"Sell","v":"1","p":"101","i":"second"}]}"#).await;
            drop(second);
        });
        let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(endpoint);
        let (mut rx, handle) = service
            .subscribe_observed(
                MarketDataSubscription {
                    symbols: vec!["BTC".into()],
                    trades: true,
                    book: false,
                    book_depth: None,
                },
                1,
            )
            .await
            .unwrap();
        let mut rows = Vec::new();
        loop {
            let e = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap();
            let done = matches!(&e.payload, StreamObservation::Data(MarketDataEvent::Trade(t)) if t.trade_id=="second");
            rows.push(e);
            if done {
                break;
            }
        }
        let first_id = rows[0].attempt_id.clone();
        let second_id = rows.last().unwrap().attempt_id.clone();
        assert_ne!(first_id, second_id);
        assert!(rows.iter().any(|r| matches!(&r.payload, StreamObservation::Data(MarketDataEvent::Trade(t)) if t.trade_id == "first")));
        let first_trade = rows.iter().position(|r| matches!(&r.payload, StreamObservation::Data(MarketDataEvent::Trade(t)) if t.trade_id == "first")).unwrap();
        let first_disconnect = rows
            .iter()
            .position(|r| matches!(&r.payload, StreamObservation::Disconnected { .. }))
            .unwrap();
        let second_attempt = rows.iter().position(|r| r.attempt_id == second_id).unwrap();
        assert!(first_trade < first_disconnect && first_disconnect < second_attempt);
        assert!(uuid::Uuid::parse_str(&first_id).is_ok());
        for id in [first_id, second_id] {
            let same: Vec<_> = rows.iter().filter(|r| r.attempt_id == id).collect();
            assert!(matches!(same[0].payload, StreamObservation::ConnectAttempt));
            assert!(matches!(same[1].payload, StreamObservation::Connected));
            assert!(matches!(
                same[2].payload,
                StreamObservation::SubscriptionSent { .. }
            ));
            for (i, r) in same.iter().enumerate() {
                assert_eq!(r.sequence, i as u64 + 1);
                assert!(r.observed_ns.parse::<i64>().unwrap() > 0);
            }
        }
        assert_eq!(
            rows.iter()
                .filter(|r| matches!(
                    &r.payload,
                    StreamObservation::UncorrelatedSubscriptionResponse
                ))
                .count(),
            2
        );
        assert_eq!(rows.iter().filter(|r| matches!(&r.payload, StreamObservation::SubscriptionResponse { success:false, topics, .. } if topics==&vec!["publicTrade.BTCUSDT".to_string()])).count(),1);
        assert_eq!(
            rows.iter()
                .filter(|r| matches!(
                    &r.payload,
                    StreamObservation::SubscriptionResponse { success: true, .. }
                ))
                .count(),
            1
        );
        assert_eq!(
            rows.iter()
                .filter(|r| matches!(&r.payload, StreamObservation::TradeParseRejected { .. }))
                .count(),
            1
        );
        assert_eq!(
            rows.iter()
                .filter(|r| matches!(&r.payload, StreamObservation::MalformedText))
                .count(),
            1
        );
        assert!(rows
            .iter()
            .any(|r| matches!(&r.payload, StreamObservation::Disconnected { .. })));
        drop(rx);
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap();
        server.await.unwrap();
    }
    #[test]
    fn observed_trade_rejects_nonfinite_wrong_symbol_and_invalid_timestamp() {
        let mut row = serde_json::json!({"T":1672304486870_i64,"s":"BTCUSDT","S":"Buy","v":"1","p":"100","i":"first"});
        let topic = "publicTrade.BTCUSDT";
        assert!(valid_observed_trade(
            topic,
            &parse_trade(topic, &row, 123).unwrap()
        ));
        for (k, v) in [
            ("p", serde_json::json!("NaN")),
            ("s", serde_json::json!("ETHUSDT")),
            ("T", serde_json::json!(0)),
            ("S", serde_json::json!("?")),
        ] {
            let original = row[k].clone();
            row[k] = v;
            assert!(!valid_observed_trade(
                topic,
                &parse_trade(topic, &row, 123).unwrap()
            ));
            row[k] = original;
        }
    }
    #[tokio::test]
    async fn observed_receiver_closure_cancels_stalled_handshake() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}", listener.local_addr().unwrap());
        let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(endpoint);
        let (mut rx, handle) = service
            .subscribe_observed(MarketDataSubscription::trades_and_book(&["BTC"]), 1)
            .await
            .unwrap();
        assert!(matches!(
            rx.recv().await.unwrap().payload,
            StreamObservation::ConnectAttempt
        ));
        let (_socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        drop(rx);
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .unwrap()
            .unwrap();
    }
}
