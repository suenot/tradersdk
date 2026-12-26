//! Every call and every stream against the mock exchange, over the JSON that the
//! packages use.

#[path = "../examples/mock_exchange/exchange.rs"]
mod exchange;

use exchange::MockExchange;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tradersdk_bindings::{Client, Events, METHODS};
use tradersdk_core::{ErrorKind, ExchangeError};

const SYMBOL: &str = "BTC/USDT:USDT";

fn settings(exchange: &MockExchange) -> Value {
    json!({
        "name": "bybit", "market_type": "swap",
        "credentials": {"key": "test-key", "secret": "test-secret"},
        "http_host": exchange.http.url(), "ws_host": exchange.ws.url(),
    })
}

async fn open() -> (MockExchange, Client) {
    let exchange = MockExchange::start().await;
    let client = Client::open(&settings(&exchange).to_string()).unwrap();
    (exchange, client)
}

async fn call(client: &Client, method: &str, params: Value) -> Value {
    let answer = client.call(method, &params.to_string()).await;
    let answer = answer.unwrap_or_else(|error| panic!("{method}: {error}"));
    serde_json::from_str(&answer).unwrap()
}

async fn refusal(client: &Client, method: &str, params: Value) -> ExchangeError {
    client.call(method, &params.to_string()).await.unwrap_err()
}

/// The next event. A stream that sends none fails the test.
async fn next(events: &Events) -> Value {
    let event = tokio::time::timeout(Duration::from_secs(5), events.next()).await;
    let event = event.expect("no event came").expect("the stream ended");
    serde_json::from_str(&event).unwrap()
}

/// Parameters for every call, in an order that works on an account.
fn every_call() -> Vec<(&'static str, Value)> {
    let limit = json!({"symbol": "BTC/USDT:USDT", "quantity": "0.05", "price": 47000.1,
        "side": "buy", "order_type": "limit", "client_order_id": "mine-1"});
    let symbol = json!({"symbol": SYMBOL});
    vec![
        ("server_time", json!({})),
        ("ping", json!({})),
        ("instruments", json!({})),
        ("instrument", symbol.clone()),
        ("ticker", symbol.clone()),
        ("best_prices", symbol.clone()),
        ("order_book", json!({"symbol": SYMBOL, "depth": 5})),
        (
            "candles",
            json!({"symbol": SYMBOL, "interval": "1h", "limit": 2}),
        ),
        ("public_trades", symbol.clone()),
        ("funding_rate", symbol.clone()),
        ("funding_history", symbol.clone()),
        ("open_interest", symbol.clone()),
        (
            "open_interest_history",
            json!({"symbol": SYMBOL, "interval": "1h"}),
        ),
        ("balances", json!({})),
        ("positions", json!({})),
        ("set_leverage", json!({"symbol": SYMBOL, "leverage": 10})),
        (
            "set_margin_mode",
            json!({"symbol": SYMBOL, "margin_mode": "cross"}),
        ),
        ("position_mode", symbol.clone()),
        (
            "set_position_mode",
            json!({"symbol": SYMBOL, "position_mode": "one_way"}),
        ),
        ("connect_orders", json!({})),
        ("prepare_order", json!({"order": limit})),
        ("place_order", json!({"order": limit})),
        (
            "order",
            json!({"symbol": SYMBOL, "client_order_id": "mine-1"}),
        ),
        (
            "edit_order",
            json!({"symbol": SYMBOL, "order_id": "1001", "price": "46000"}),
        ),
        ("open_orders", symbol.clone()),
        (
            "cancel_order",
            json!({"symbol": SYMBOL, "order_id": "1001"}),
        ),
        ("cancel_all_orders", symbol.clone()),
        (
            "open_position",
            json!({"entry": {
                "symbol": SYMBOL, "side": "long", "margin": 100, "leverage": 10,
                "take_profit_percent": "10", "stop_loss_percent": 5,
            }}),
        ),
        ("close_position", symbol.clone()),
        ("order_history", symbol.clone()),
        ("fills", symbol),
    ]
}

#[tokio::test]
async fn every_call_answers() {
    let (exchange, client) = open().await;
    let calls = every_call();
    let mut called: Vec<&str> = calls.iter().map(|(method, _)| *method).collect();
    let mut known: Vec<&str> = METHODS.iter().map(|method| method.name).collect();
    called.sort_unstable();
    known.sort_unstable();
    assert_eq!(called, known);

    let mut answers = Vec::new();
    for (method, params) in calls {
        answers.push((method, call(&client, method, params).await));
    }
    assert!(exchange.http.unexpected().is_empty());
    #[cfg(feature = "contract")]
    contract::check(&answers);

    let answer = |name: &str| {
        &answers
            .iter()
            .find(|(method, _)| *method == name)
            .unwrap()
            .1
    };
    // Exact numbers are text and times are microseconds.
    assert_eq!(answer("ticker")["symbol"], SYMBOL);
    assert!(answer("ticker")["last"].is_string());
    assert!(answer("server_time").as_i64().unwrap() > 1_700_000_000_000_000);
    assert_eq!(answer("instrument")["price_rule"]["type"], "tick");
    assert!(answer("order_book")["sequence"].is_string());
    assert_eq!(answer("candles").as_array().unwrap().len(), 2);
    assert_eq!(answer("set_leverage"), &Value::Null);
    assert_eq!(answer("position_mode"), "one_way");
    assert_eq!(answer("prepare_order")["price"], "47000.1");
    assert_eq!(answer("prepare_order")["quote_quantity"], Value::Null);
    let placed = answer("place_order");
    assert_eq!(
        (
            &placed["order_id"],
            &placed["client_order_id"],
            &placed["take_profit"]["type"]
        ),
        (&json!("1001"), &json!("mine-1"), &json!("not_requested"))
    );
    assert_eq!(answer("order")["status"], "new");
    assert_eq!(answer("open_orders")[0]["price"], "46000");
    assert_eq!(answer("open_position")["stop_loss"]["type"], "attached");
    let closed = &answer("close_position")[0];
    assert_eq!(
        (&closed["side"], &closed["error"]),
        (&json!("long"), &Value::Null)
    );
    assert_eq!(closed["order"]["side"], "sell");
    let ended = answer("order_history").as_array().unwrap();
    let statuses: Vec<&Value> = ended.iter().map(|order| &order["status"]).collect();
    assert_eq!(statuses, ["cancelled", "filled", "filled"]);
    assert_eq!(answer("fills").as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn a_wrong_call_sends_nothing() {
    let (exchange, client) = open().await;
    let order = |extra: Value| {
        let mut order = json!({"symbol": SYMBOL, "side": "buy", "order_type": "market"});
        for (name, value) in extra.as_object().unwrap() {
            order[name] = value.clone();
        }
        json!({"order": order})
    };
    for (method, params, message) in [
        // A typo must not send an order without its stop.
        (
            "place_order",
            order(json!({"quantity": "1", "stop_los": {"trigger_price": "1"}})),
            "stop_los",
        ),
        (
            "place_order",
            order(json!({})),
            "either quantity or quote_quantity",
        ),
        (
            "place_order",
            order(json!({"quantity": "1", "quote_quantity": "1"})),
            "either quantity or quote_quantity",
        ),
        ("place_order", order(json!({"quantity": "a lot"})), "a lot"),
        ("place_order", json!({}), "order"),
        ("ticker", json!({"symbol": SYMBOL, "depth": 5}), "depth"),
        ("ticker", json!({}), "symbol"),
        ("ping", json!({"symbol": SYMBOL}), "symbol"),
        (
            "cancel_order",
            json!({"symbol": SYMBOL}),
            "either order_id or client_order_id",
        ),
        (
            "order",
            json!({"symbol": SYMBOL, "order_id": "1", "client_order_id": "2"}),
            "either order_id or client_order_id",
        ),
        ("candles", json!({"symbol": SYMBOL, "interval": "7m"}), "7m"),
        ("withdraw", json!({}), "withdraw"),
    ] {
        let error = refusal(&client, method, params).await;
        assert_eq!(error.kind(), ErrorKind::InvalidRequest, "{method}: {error}");
        assert!(error.message().contains(message), "{method}: {error}");
        assert!(!error.message().contains("line 1"), "{method}: {error}");
        assert!(!error.is_retryable());
    }
    assert!(client.call("ticker", "{").await.is_err());
    assert!(exchange.http.requests().is_empty());
}

#[tokio::test]
async fn errors_carry_what_a_caller_needs() {
    let (exchange, client) = open().await;
    call(&client, "connect_orders", json!({})).await;
    let info = |error: &ExchangeError| -> Value {
        serde_json::from_str(&tradersdk_bindings::error_json(error)).unwrap()
    };
    let order = |quantity: &str, id: &str| {
        json!({"order": {"symbol": SYMBOL, "side": "buy", "order_type": "market",
            "quantity": quantity, "client_order_id": id}})
    };
    // The rules of the instrument allow the size, the money does not.
    let error = refusal(&client, "place_order", order("100", "rich")).await;
    let refused = info(&error);
    assert_eq!(refused["kind"], "insufficient_funds");
    assert_eq!(
        (&refused["exchange"], &refused["code"]),
        (&json!("bybit"), &json!("110007"))
    );
    assert_eq!(refused["retryable"], false);

    // The answer went missing. The order is found by the id in the error.
    let error = refusal(&client, "place_order", order("0.001", "lost-1")).await;
    let lost = info(&error);
    assert_eq!(
        (&lost["kind"], &lost["retryable"]),
        (&json!("outcome_unknown"), &json!(false))
    );
    let id = &lost["client_order_id"];
    assert_eq!(id, "lost-1");
    let found = call(
        &client,
        "order",
        json!({"symbol": SYMBOL, "client_order_id": id}),
    )
    .await;
    assert_eq!(found["status"], "filled");

    let error = refusal(&client, "ticker", json!({"symbol": "NOPE/USDT:USDT"})).await;
    assert_eq!(info(&error)["kind"], "symbol_not_found");
    drop(exchange);
}

#[tokio::test]
async fn account_events_follow_the_orders() {
    let (_exchange, client) = open().await;
    let events = client.subscribe("account_events", "").await.unwrap();
    let order = json!({"order": {"symbol": SYMBOL, "side": "sell", "order_type": "market",
        "quantity": "0.002", "client_order_id": "mine-7"}});
    call(&client, "place_order", order).await;
    let mut seen = [next(&events).await, next(&events).await];
    #[cfg(feature = "contract")]
    contract::check_events("account_events", &seen);
    seen.sort_by_key(|event| event["type"].to_string());
    assert_eq!(
        (&seen[0]["type"], &seen[1]["type"]),
        (&json!("fill"), &json!("order"))
    );
    assert_eq!(seen[0]["fill"]["quantity"], "0.002");
    assert_eq!(seen[1]["order"]["client_order_id"], "mine-7");
    assert_eq!(seen[1]["order"]["status"], "filled");
}

#[tokio::test]
async fn market_events_have_unified_symbols_and_exact_numbers() {
    let (exchange, client) = open().await;
    let params = json!({"symbols": [SYMBOL, "BTCUSDT"]});
    let events = client
        .subscribe("market_events", &params.to_string())
        .await
        .unwrap();
    let mut seen = [
        next(&events).await,
        next(&events).await,
        next(&events).await,
    ];
    #[cfg(feature = "contract")]
    contract::check_events("market_events", &seen);
    seen.sort_by_key(|event| {
        (
            event["type"].to_string(),
            event["last_sequence"].to_string(),
        )
    });
    assert!(seen.iter().all(|event| event["symbol"] == SYMBOL));
    let kinds: Vec<&Value> = seen.iter().map(|event| &event["kind"]).collect();
    assert_eq!(kinds, [&json!("snapshot"), &json!("delta"), &Value::Null]);
    assert_eq!(
        seen[0]["bids"][0],
        json!({"price": "47110.4", "quantity": "1.5"})
    );
    assert_eq!(seen[1]["bids"][0]["quantity"], "0");
    assert_eq!(
        (&seen[2]["price"], &seen[2]["taker_side"]),
        (&json!("47110.5"), &json!("buy"))
    );
    let received = seen[2]["received_us"].as_i64().unwrap();
    assert!((received - seen[2]["ts_us"].as_i64().unwrap()).abs() < 5_000_000);

    exchange.ws.disconnect();
    assert_eq!(next(&events).await["type"], "reconnected");
    // The book starts again from a snapshot.
    assert_eq!(next(&events).await["type"], "trade");
    assert_eq!(next(&events).await["kind"], "snapshot");

    for (params, message) in [
        (json!({"symbols": []}), "symbols"),
        (
            json!({"symbols": [SYMBOL], "trades": false, "book": false}),
            "for the book",
        ),
        (json!({"symbols": [SYMBOL], "buffer": 0}), "buffer"),
    ] {
        let error = client
            .subscribe("market_events", &params.to_string())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidRequest);
        assert!(error.message().contains(message), "{error}");
    }
    let error = client.subscribe("news", "").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidRequest);
}

#[tokio::test]
async fn closing_a_stream_wakes_its_reader() {
    let (_exchange, client) = open().await;
    let events = Arc::new(client.subscribe("account_events", "").await.unwrap());
    let reader = tokio::spawn({
        let events = events.clone();
        async move { events.next().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!reader.is_finished());
    events.close();
    let read = tokio::time::timeout(Duration::from_secs(1), reader).await;
    assert_eq!(read.unwrap().unwrap(), None);
    assert_eq!(events.next().await, None);
}

#[tokio::test]
async fn a_reader_takes_what_is_there_and_waits_for_the_rest() {
    let (_exchange, client) = open().await;
    let events = client.subscribe("account_events", "").await.unwrap();
    assert_eq!(events.take(), None);
    let wait = Duration::from_millis(20);
    assert!(tokio::time::timeout(wait, events.ready()).await.is_err());

    let order = json!({"order": {"symbol": SYMBOL, "side": "buy", "order_type": "market",
        "quantity": "0.001"}});
    call(&client, "place_order", order).await;
    let wait = Duration::from_secs(5);
    let mut types = Vec::new();
    while types.len() < 2 {
        // Asking twice takes nothing.
        assert!(tokio::time::timeout(wait, events.ready()).await.unwrap());
        assert!(tokio::time::timeout(wait, events.ready()).await.unwrap());
        while let Some(event) = events.take() {
            let event: Value = serde_json::from_str(&event).unwrap();
            types.push(event["type"].as_str().unwrap().to_owned());
        }
    }
    types.sort();
    assert_eq!(types, ["fill", "order"]);

    events.close();
    assert_eq!(events.take(), None);
    assert!(!events.ready().await);
}

#[tokio::test]
async fn a_closed_client_refuses_calls() {
    let (exchange, client) = open().await;
    client.close();
    client.close();
    let error = refusal(&client, "ticker", json!({"symbol": SYMBOL})).await;
    assert_eq!(error.kind(), ErrorKind::InvalidRequest);
    assert!(client.subscribe("account_events", "").await.is_err());
    assert!(exchange.http.requests().is_empty());
}

#[test]
fn settings_are_checked_and_never_quoted() {
    let open = |settings: Value| Client::open(&settings.to_string());
    let client = open(json!({"name": "Bybit", "market_type": "spot"})).unwrap();
    let info: Value = serde_json::from_str(client.info()).unwrap();
    assert_eq!((client.name(), &info["name"]), ("bybit", &json!("bybit")));
    assert_eq!(info["market_type"], "spot");
    assert!(info["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("place_order")));
    assert!(info["order_rules"]["client_id"]["max_len"].is_number());

    for (settings, message) in [
        (json!({"market_type": "swap"}), "name"),
        (json!({"name": "bybit"}), "market_type"),
        (json!({"name": "nowhere", "market_type": "swap"}), "nowhere"),
        (
            json!({"name": "bybit", "market_type": "swap", "test_net": true}),
            "test_net",
        ),
    ] {
        let error = open(settings).unwrap_err();
        assert!(error.message().contains(message), "{error}");
    }
    // A key in the wrong place or of the wrong type stays out of the message.
    for credentials in [
        json!("SECRET-VALUE"),
        json!({"key": "SECRET-VALUE"}),
        json!({"key": "a", "secret": "b", "SECRET-VALUE": "c"}),
        json!({"key": "a", "secret": ["SECRET-VALUE"]}),
    ] {
        for field in ["credentials", "partner"] {
            let mut settings = json!({"name": "bybit", "market_type": "swap"});
            settings[field] = credentials.clone();
            let error = open(settings).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidRequest);
            assert!(!error.to_string().contains("SECRET"), "{error}");
            assert!(!format!("{error:?}").contains("SECRET"));
        }
    }
}

#[test]
fn every_exchange_opens() {
    let names = tradersdk_bindings::exchanges();
    assert_eq!(names.len(), 24);
    for name in names {
        let opens = ["spot", "swap"].iter().any(|market| {
            Client::open(&json!({"name": name, "market_type": market}).to_string()).is_ok()
        });
        assert!(opens, "{name}");
    }
}

/// The answers against the contract that the packages read them with.
#[cfg(feature = "contract")]
mod contract {
    use serde_json::Value;

    pub fn check(answers: &[(&str, Value)]) {
        let contract = tradersdk_bindings::contract::contract();
        for method in contract["methods"].as_array().unwrap() {
            let name = method["name"].as_str().unwrap();
            for (_, answer) in answers.iter().filter(|(method, _)| *method == name) {
                let result = fits(&contract, &method["returns"], answer);
                assert_eq!(result, Ok(()), "{name}: {answer}");
            }
        }
    }

    pub fn check_events(stream: &str, events: &[Value]) {
        let contract = tradersdk_bindings::contract::contract();
        let streams = contract["streams"].as_array().unwrap();
        let schema = streams
            .iter()
            .find(|known| known["name"] == stream)
            .unwrap();
        for event in events {
            assert_eq!(fits(&contract, &schema["event"], event), Ok(()), "{event}");
        }
    }

    /// The part of JSON Schema that the contract uses, and no field that it
    /// does not name.
    fn fits(contract: &Value, schema: &Value, value: &Value) -> Result<(), String> {
        if let Some(target) = schema["$ref"].as_str() {
            let name = target.strip_prefix("#/definitions/").unwrap();
            return fits(contract, &contract["definitions"][name], value)
                .map_err(|error| format!("{name}: {error}"));
        }
        for any in ["anyOf", "oneOf"] {
            if let Some(options) = schema[any].as_array() {
                let mut errors = Vec::new();
                for option in options {
                    match fits(contract, option, value) {
                        Ok(()) => return Ok(()),
                        Err(error) => errors.push(error),
                    }
                }
                return Err(errors.join(" | "));
            }
        }
        let types = match &schema["type"] {
            Value::Array(types) => types.clone(),
            one => vec![one.clone()],
        };
        let kind = match value {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Number(number) if number.is_i64() || number.is_u64() => "integer",
            Value::Number(_) => "number",
            Value::String(_) => "string",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        };
        if !types.iter().any(|known| known == kind) {
            return Err(format!("{value} is not {types:?}"));
        }
        if let Some(known) = schema["enum"].as_array() {
            if !known.contains(value) {
                return Err(format!("{value} is not in {known:?}"));
            }
        }
        if let (Some(format), Some(text)) = (schema["format"].as_str(), value.as_str()) {
            let good = match format {
                "decimal" => rust_decimal::Decimal::from_str_exact(text).is_ok(),
                "uint64" => text.parse::<u64>().is_ok(),
                other => panic!("the test does not know the format {other}"),
            };
            if !good {
                return Err(format!("{text:?} is not a {format}"));
            }
        }
        for item in value.as_array().into_iter().flatten() {
            fits(contract, &schema["items"], item)?;
        }
        if let Some(fields) = value.as_object() {
            for name in schema["required"].as_array().into_iter().flatten() {
                if !fields.contains_key(name.as_str().unwrap()) {
                    return Err(format!("{name} is missing"));
                }
            }
            for (name, field) in fields {
                let known = schema["properties"].get(name);
                let known = known.ok_or_else(|| format!("{name} is not in the contract"))?;
                fits(contract, known, field).map_err(|error| format!("{name}: {error}"))?;
            }
        }
        Ok(())
    }
}
