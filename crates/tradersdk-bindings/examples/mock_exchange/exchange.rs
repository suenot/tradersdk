//! A Bybit on this computer. Its public answers were recorded on 2026-12-24, the
//! others follow the documentation of its API. It keeps the orders it is given,
//! so that a test can place one and read it back.
//!
//! Two orders are special:
//!
//! - a size of 100 or more is refused, there is no money for it;
//! - an order whose client id begins with `lost` is taken, and the connection
//!   closes before the answer.

use serde_json::{json, Value};
use std::sync::{Arc, Mutex, OnceLock};
use tradersdk_core::utils::timestamp_ms;
use tradersdk_testkit::{Answer, MockHttp, MockWs, Request, Say};

macro_rules! recorded {
    ($name:literal) => {
        serde_json::from_str::<Value>(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../tradersdk-bybit/tests/data/",
            $name,
            ".json"
        )))
        .expect("a recorded answer is JSON")
    };
}

/// The mock exchange. It runs until it is dropped.
pub struct MockExchange {
    pub http: MockHttp,
    pub ws: MockWs,
}

/// Orders, newest last, and the socket that tells about them.
#[derive(Default)]
struct Orders {
    rows: Mutex<Vec<Value>>,
    socket: OnceLock<MockWs>,
}

impl MockExchange {
    pub async fn start() -> Self {
        let orders = Arc::new(Orders::default());
        let http = MockHttp::start().await;
        public(&http);
        account(&http, &orders);
        let ws = {
            let orders = orders.clone();
            MockWs::saying(None, move |frame| orders.answer(frame)).await
        };
        let _ = orders.socket.set(ws.clone());
        Self { http, ws }
    }
}

fn envelope(code: i64, message: &str, result: Value) -> Value {
    json!({
        "retCode": code, "retMsg": message, "result": result, "retExtInfo": {},
        "time": timestamp_ms(),
    })
}

fn ok(result: Value) -> Answer {
    Answer::json(envelope(0, "OK", result))
}

fn list(rows: Value) -> Answer {
    ok(json!({"list": rows, "nextPageCursor": ""}))
}

fn spot(request: &Request) -> bool {
    request.field("category").as_deref() == Some("spot")
}

/// Market data.
fn public(http: &MockHttp) {
    http.on_fn("GET", "/v5/market/instruments-info", |request| {
        Answer::json(match spot(request) {
            true => recorded!("instruments_spot"),
            false => recorded!("instruments_linear"),
        })
    });
    http.on_fn("GET", "/v5/market/tickers", |request| {
        Answer::json(match spot(request) {
            true => recorded!("ticker_spot"),
            false => recorded!("ticker_linear"),
        })
    });
    for (path, answer) in [
        ("time", recorded!("time")),
        ("orderbook", recorded!("order_book")),
        ("kline", recorded!("candles")),
        ("recent-trade", recorded!("trades")),
        ("funding/history", recorded!("funding")),
        ("open-interest", recorded!("open_interest")),
    ] {
        http.on("GET", &format!("/v5/market/{path}"), Answer::json(answer));
    }
}

/// The account: money, one long position, and the orders that were placed.
fn account(http: &MockHttp, orders: &Arc<Orders>) {
    let wallet = json!([{
        "accountType": "UNIFIED", "totalEquity": "24556.5", "totalAvailableBalance": "24000.25",
        "coin": [
            {
                "coin": "USDT", "equity": "990", "walletBalance": "1000", "locked": "0",
                "totalOrderIM": "50", "totalPositionIM": "150", "bonus": "0",
                "unrealisedPnl": "-10", "availableToWithdraw": "",
            },
            {
                "coin": "BTC", "equity": "0.5", "walletBalance": "0.5", "locked": "0.1",
                "totalOrderIM": "0", "totalPositionIM": "0", "bonus": "",
                "unrealisedPnl": "0", "availableToWithdraw": "",
            },
        ],
    }]);
    http.on("GET", "/v5/account/wallet-balance", list(wallet));
    let modes = json!({"marginMode": "REGULAR_MARGIN", "unifiedMarginStatus": 5});
    http.on("GET", "/v5/account/info", ok(modes));
    http.on_fn("GET", "/v5/position/list", |request| {
        let other = request
            .field("settleCoin")
            .is_some_and(|coin| coin != "USDT");
        list(match other {
            true => json!([]),
            false => json!([{
                "positionIdx": 0, "symbol": "BTCUSDT", "side": "Buy", "size": "0.05",
                "avgPrice": "47000", "leverage": "10", "markPrice": "47112.9", "liqPrice": "",
                "positionIM": "235", "unrealisedPnl": "5.645", "updatedTime": "1798085000000",
                "tradeMode": 0, "positionStatus": "Normal",
            }]),
        })
    });
    for path in [
        "/v5/position/set-leverage",
        "/v5/position/switch-mode",
        "/v5/account/set-margin-mode",
    ] {
        http.on("POST", path, ok(json!({})));
    }
    for (path, op) in [
        ("create", "order.create"),
        ("amend", "order.amend"),
        ("cancel", "order.cancel"),
        ("cancel-all", "order.cancel-all"),
    ] {
        let orders = orders.clone();
        http.on_fn(
            "POST",
            &format!("/v5/order/{path}"),
            move |request| match orders.write(op, &request.json()) {
                Ok(_) if lost(&request.json()) => Answer::Drop,
                Ok(result) => ok(result),
                Err((code, message)) => Answer::json(envelope(code, message, json!({}))),
            },
        );
    }
    let open = orders.clone();
    http.on_fn("GET", "/v5/order/realtime", move |request| {
        let rows = open.found(request);
        // Asked for one order, the list has it for a while after it ended.
        let one = request.field("orderId").or(request.field("orderLinkId"));
        let rows = rows
            .into_iter()
            .filter(|row| one.is_some() || row["orderStatus"] == "New");
        list(rows.collect())
    });
    let ended = orders.clone();
    http.on_fn("GET", "/v5/order/history", move |request| {
        let rows = ended.found(request);
        list(
            rows.into_iter()
                .filter(|row| row["orderStatus"] != "New")
                .collect(),
        )
    });
    let filled = orders.clone();
    http.on_fn("GET", "/v5/execution/list", move |request| {
        let rows = filled.found(request);
        let rows = rows.iter().filter(|row| row["orderStatus"] == "Filled");
        list(rows.map(execution).collect())
    });
}

/// Whether the answer to this order goes missing.
fn lost(order: &Value) -> bool {
    order["orderLinkId"]
        .as_str()
        .is_some_and(|id| id.starts_with("lost"))
}

/// The execution of a filled order.
fn execution(order: &Value) -> Value {
    json!({
        "symbol": order["symbol"], "orderId": order["orderId"],
        "orderLinkId": order["orderLinkId"], "side": order["side"], "execFee": "0.0259",
        "execId": format!("fill-{}", order["orderId"].as_str().unwrap_or_default()),
        "execPrice": order["avgPrice"], "execQty": order["cumExecQty"], "execType": "Trade",
        "execTime": order["updatedTime"], "feeCurrency": "", "isMaker": false,
    })
}

impl Orders {
    /// The orders a list asks for, newest first.
    fn found(&self, request: &Request) -> Vec<Value> {
        // The coins are asked for one by one. All the orders are in USDT.
        if request
            .field("settleCoin")
            .is_some_and(|coin| coin != "USDT")
        {
            return Vec::new();
        }
        let fits = |row: &Value| {
            ["symbol", "orderId", "orderLinkId"].iter().all(|name| {
                let wanted = request.field(name);
                wanted.is_none_or(|wanted| row[*name] == wanted.as_str())
            })
        };
        let rows = self.rows.lock().unwrap();
        rows.iter().rev().filter(|row| fits(row)).cloned().collect()
    }

    /// Change the orders as a request asks and tell the account stream.
    fn write(&self, op: &str, order: &Value) -> Result<Value, (i64, &'static str)> {
        let now = timestamp_ms().to_string();
        let mut rows = self.rows.lock().unwrap();
        let changed = match op {
            "order.create" => {
                let size: f64 = text(&order["qty"]).parse().unwrap_or(0.0);
                if size >= 100.0 {
                    return Err((110_007, "ab not enough for new order"));
                }
                let place = rows.len();
                rows.push(new_order(1001 + place, order, &now));
                place..place + 1
            }
            "order.cancel-all" => 0..rows.len(),
            _ => {
                let same = |row: &Value| {
                    let named = |name: &str| order[name].is_string() && row[name] == order[name];
                    named("orderId") || named("orderLinkId")
                };
                let place = rows
                    .iter()
                    .position(|row| same(row) && row["orderStatus"] == "New");
                let place = place.ok_or((110_001, "order not exists or too late to cancel"))?;
                place..place + 1
            }
        };
        let mut news = Vec::new();
        for row in &mut rows[changed] {
            match op {
                "order.create" => {}
                "order.amend" => {
                    for name in ["qty", "price"] {
                        if order[name].is_string() {
                            row[name] = order[name].clone();
                        }
                    }
                }
                _ if row["orderStatus"] == "New" => row["orderStatus"] = json!("Cancelled"),
                _ => continue,
            }
            row["updatedTime"] = json!(now);
            news.push(row.clone());
        }
        drop(rows);
        news.iter().for_each(|order| self.tell(order));
        Ok(match (op, news.first()) {
            ("order.cancel-all", _) | (_, None) => json!({"list": [], "success": "1"}),
            (_, Some(row)) => {
                json!({"orderId": row["orderId"], "orderLinkId": row["orderLinkId"]})
            }
        })
    }

    /// Send an order, and its execution when it has one, to the account stream.
    fn tell(&self, order: &Value) {
        let Some(socket) = self.socket.get() else {
            return;
        };
        let news = |topic: &str, row: Value| {
            let time = timestamp_ms();
            json!({"id": "1", "topic": topic, "creationTime": time, "data": [row]})
        };
        if order["orderStatus"] == "Filled" {
            let mut row = execution(order);
            row["category"] = json!("linear");
            socket.push_to("/v5/private", news("execution.linear", row));
        }
        let mut row = order.clone();
        row["category"] = json!("linear");
        socket.push_to("/v5/private", news("order.linear", row));
    }

    /// The answer to a frame of any of the sockets.
    fn answer(&self, frame: &Value) -> Vec<Say> {
        let op = text(&frame["op"]);
        let args = frame["args"].as_array().cloned().unwrap_or_default();
        match op.as_str() {
            "order.create" | "order.amend" | "order.cancel" => {
                let order = args.into_iter().next().unwrap_or_default();
                let (code, message, data) = match self.write(&op, &order) {
                    Ok(_) if lost(&order) => return vec![Say::Close],
                    Ok(data) => (0, "OK", data),
                    Err((code, message)) => (code, message, json!({})),
                };
                vec![Say::Frame(json!({
                    "reqId": frame["reqId"], "op": op, "header": {}, "retCode": code,
                    "retMsg": message, "data": data, "connId": "c-1",
                }))]
            }
            "auth" => vec![Say::Frame(json!({
                "success": true, "ret_msg": "", "op": op, "conn_id": "c-1",
            }))],
            "ping" => vec![Say::Frame(json!({
                "success": true, "ret_msg": "pong", "op": "pong", "conn_id": "c-1",
            }))],
            _ => {
                let taken = json!({
                    "success": true, "ret_msg": "", "conn_id": "c-1", "op": op,
                    "req_id": frame["req_id"],
                });
                let news = args.iter().filter_map(Value::as_str).flat_map(market_news);
                std::iter::once(taken).chain(news).map(Say::Frame).collect()
            }
        }
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// A row of the order lists. A market order fills at once.
fn new_order(id: usize, order: &Value, now: &str) -> Value {
    let market = order["orderType"] == "Market";
    let text = |name: &str| text(&order[name]);
    let (status, price, filled) = match market {
        true => ("Filled", "47110.5".to_owned(), text("qty")),
        false => ("New", String::new(), "0".to_owned()),
    };
    json!({
        "orderId": id.to_string(), "orderLinkId": text("orderLinkId"), "symbol": text("symbol"),
        "price": if market { "0".to_owned() } else { text("price") }, "qty": text("qty"),
        "side": text("side"), "positionIdx": 0, "orderStatus": status, "avgPrice": price,
        "cumExecQty": filled, "cumExecFee": "0", "cumFeeDetail": {},
        "timeInForce": if market { "IOC" } else { "GTC" }, "orderType": text("orderType"),
        "stopOrderType": "", "marketUnit": "", "triggerPrice": "0.0", "triggerDirection": 0,
        "reduceOnly": order["reduceOnly"] == true, "createdTime": now, "updatedTime": now,
    })
}

/// What a market stream sends after a subscription: one trade, and the book with
/// one change.
fn market_news(topic: &str) -> Vec<Value> {
    let now = timestamp_ms();
    let symbol = topic.rsplit('.').next().unwrap_or_default();
    if topic.starts_with("publicTrade.") {
        return vec![
            json!({"topic": topic, "type": "snapshot", "ts": now, "data": [{
                "T": now, "s": symbol, "S": "Buy", "v": "0.001", "p": "47110.5", "i": "t-1",
            }]}),
        ];
    }
    if !topic.starts_with("orderbook.") {
        return Vec::new();
    }
    let book = |kind: &str, update: u64, bids: Value, asks: Value| {
        json!({"topic": topic, "type": kind, "ts": now, "data": {
            "s": symbol, "b": bids, "a": asks, "u": update, "seq": update,
        }})
    };
    // More than a double holds, so that a binding that reads it as one is caught.
    let first = 9_007_199_254_740_992;
    vec![
        book(
            "snapshot",
            first,
            json!([["47110.4", "1.5"], ["47110.3", "0.25"]]),
            json!([["47110.5", "2"]]),
        ),
        book("delta", first + 1, json!([["47110.3", "0"]]), json!([])),
    ]
}
