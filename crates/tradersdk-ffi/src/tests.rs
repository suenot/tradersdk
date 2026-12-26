//! The functions as a program in another language uses them.

#[path = "../../tradersdk-bindings/examples/mock_exchange/exchange.rs"]
mod exchange;

use super::*;
use exchange::MockExchange;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::ptr::{null, null_mut};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};

const SYMBOL: &str = "BTC/USDT:USDT";
const SOON: Duration = Duration::from_millis(100);
const LONG: Duration = Duration::from_secs(5);

fn c(text: &str) -> CString {
    CString::new(text).unwrap()
}

/// Take a text of the library and free it.
fn take(text: *mut c_char) -> Option<String> {
    if text.is_null() {
        return None;
    }
    let copy = unsafe { CStr::from_ptr(text) }.to_str().unwrap().to_owned();
    unsafe { tradersdk_free(text) };
    Some(copy)
}

fn kind(error: Option<String>) -> Value {
    let error: Value = serde_json::from_str(&error.expect("an error has a text")).unwrap();
    error["kind"].clone()
}

fn open(exchange: &MockExchange) -> u64 {
    let config = json!({
        "name": "bybit", "market_type": "swap",
        "credentials": {"key": "test-key", "secret": "test-secret"},
        "http_host": exchange.http.url(), "ws_host": exchange.ws.url(),
    });
    let (mut client, mut answer) = (0, null_mut());
    let status =
        unsafe { tradersdk_open(c(&config.to_string()).as_ptr(), &mut client, &mut answer) };
    let answer = take(answer).unwrap();
    assert_eq!(status, OK, "{answer}");
    assert!(answer.contains("\"capabilities\""));
    assert_ne!(client, 0);
    client
}

/// The mock exchange runs in the runtime of the library.
fn mock() -> (MockExchange, u64) {
    let Ok(runtime) = runtime() else {
        panic!("the system starts threads")
    };
    let exchange = runtime.block_on(MockExchange::start());
    let client = open(&exchange);
    (exchange, client)
}

fn call(client: u64, method: &str, params: Value) -> (i32, Option<String>) {
    let mut answer = null_mut();
    let (method, params) = (c(method), c(&params.to_string()));
    let status = unsafe { tradersdk_call(client, method.as_ptr(), params.as_ptr(), &mut answer) };
    (status, take(answer))
}

fn next_event(events: u64, timeout_us: i64) -> (i32, Option<String>) {
    let mut event = null_mut();
    let status = unsafe { tradersdk_next(events, timeout_us, &mut event) };
    (status, take(event))
}

type Result3 = (i32, Option<String>);

/// Send the result to the channel in `context`.
unsafe extern "C" fn done(context: *mut c_void, status: i32, text: *const c_char) {
    let results = unsafe { Box::from_raw(context.cast::<Sender<Result3>>()) };
    let text = (!text.is_null()).then(|| unsafe { CStr::from_ptr(text) });
    let text = text.map(|text| text.to_str().unwrap().to_owned());
    results.send((status, text)).unwrap();
}

fn results() -> (*mut c_void, Receiver<Result3>) {
    let (sender, receiver) = channel::<Result3>();
    (Box::into_raw(Box::new(sender)).cast(), receiver)
}

fn start_call(client: u64, method: &str, params: Value) -> (u64, Receiver<Result3>) {
    let (context, results) = results();
    let (method, params) = (c(method), c(&params.to_string()));
    let (method, params) = (method.as_ptr(), params.as_ptr());
    let started = unsafe { tradersdk_start_call(client, method, params, done, context) };
    (started, results)
}

fn start_next(events: u64) -> (u64, Receiver<Result3>) {
    let (context, results) = results();
    (
        unsafe { tradersdk_start_next(events, done, context) },
        results,
    )
}

fn market_order(id: &str) -> Value {
    json!({"order": {"symbol": SYMBOL, "side": "buy", "order_type": "market",
        "quantity": "0.001", "client_order_id": id}})
}

#[test]
fn a_program_that_waits() {
    let (_exchange, client) = mock();
    let (status, answer) = call(client, "ticker", json!({"symbol": SYMBOL}));
    let ticker: Value = serde_json::from_str(&answer.unwrap()).unwrap();
    assert_eq!((status, &ticker["symbol"]), (OK, &json!(SYMBOL)));

    let stream = c("account_events");
    let (mut events, mut error) = (0, null_mut());
    let status =
        unsafe { tradersdk_subscribe(client, stream.as_ptr(), null(), &mut events, &mut error) };
    assert_eq!((status, take(error)), (OK, None));
    assert_eq!(next_event(events, 0), (TIMEOUT, None));
    assert_eq!(next_event(events, 1_000), (TIMEOUT, None));
    assert_eq!(call(client, "place_order", market_order("a")).0, OK);
    let (status, event) = next_event(events, -1);
    assert_eq!(status, OK);
    assert!(event.unwrap().contains(SYMBOL));

    // A closed client does not close its streams, and a number is not used again.
    tradersdk_close(client);
    tradersdk_close(client);
    let (status, error) = call(client, "ping", json!({}));
    assert_eq!((status, kind(error)), (ERROR, json!("invalid_request")));
    assert_eq!(next_event(events, -1).0, OK);
    tradersdk_close_events(events);
    tradersdk_close_events(events);
    assert_eq!(next_event(events, -1), (ENDED, None));
}

#[test]
fn a_program_that_does_not_wait() {
    let (_exchange, client) = mock();
    let (_, ticker) = start_call(client, "ticker", json!({"symbol": SYMBOL}));
    let (status, answer) = ticker.recv_timeout(LONG).unwrap();
    assert_eq!(status, OK);
    assert!(answer.unwrap().contains(SYMBOL));
    let (_, refused) = start_call(client, "ticker", json!({"symbol": 5}));
    let (status, error) = refused.recv_timeout(LONG).unwrap();
    assert_eq!((status, kind(error)), (ERROR, json!("invalid_request")));

    let (context, opened) = results();
    let stream = c("account_events");
    unsafe { tradersdk_start_subscribe(client, stream.as_ptr(), null(), done, context) };
    let (status, events) = opened.recv_timeout(LONG).unwrap();
    assert_eq!(status, OK);
    let events: u64 = events.unwrap().parse().unwrap();

    // A wait that was cancelled takes no event with it.
    let (waiting, cancelled) = start_next(events);
    assert_eq!(cancelled.recv_timeout(SOON), Err(RecvTimeoutError::Timeout));
    tradersdk_cancel(waiting);
    tradersdk_cancel(waiting);
    assert_eq!(cancelled.recv_timeout(LONG), Ok((CANCELLED, None)));
    // An order cannot be cancelled this way: its result still comes.
    let (order, placed) = start_call(client, "place_order", market_order("b"));
    tradersdk_cancel(order);
    assert_eq!(placed.recv_timeout(LONG).unwrap().0, OK);
    for _ in 0..2 {
        assert_eq!(start_next(events).1.recv_timeout(LONG).unwrap().0, OK);
    }

    let (_, last) = start_next(events);
    assert_eq!(last.recv_timeout(SOON), Err(RecvTimeoutError::Timeout));
    tradersdk_close_events(events);
    assert_eq!(last.recv_timeout(LONG), Ok((ENDED, None)));
    assert_eq!(start_next(events).1.recv_timeout(LONG), Ok((ENDED, None)));
    tradersdk_close(client);
}

#[test]
fn wrong_arguments_are_errors() {
    let refused = |status: i32, error: *mut c_char, message: &str| {
        let error = take(error).unwrap();
        assert!(error.contains(message), "{error}");
        assert_eq!(
            (status, kind(Some(error))),
            (ERROR, json!("invalid_request"))
        );
    };
    let mut error = null_mut();
    let mut client = 7;
    refused(
        unsafe { tradersdk_open(null(), &mut client, &mut error) },
        error,
        "config is NULL",
    );
    assert_eq!(client, 0);
    let latin = [0x22_u8, 0xe9, 0x22, 0];
    let status = unsafe { tradersdk_open(latin.as_ptr().cast(), &mut client, &mut error) };
    refused(status, error, "config is not UTF-8");
    refused(
        unsafe { tradersdk_call(0, null(), null(), &mut error) },
        error,
        "method is NULL",
    );
    let ping = c("ping");
    let status = unsafe { tradersdk_call(0, ping.as_ptr(), null(), &mut error) };
    refused(status, error, "closed");
    let mut events = 7;
    let status = unsafe { tradersdk_subscribe(0, ping.as_ptr(), null(), &mut events, &mut error) };
    refused(status, error, "closed");
    assert_eq!(events, 0);
    // Nobody has to look at the results, and what nobody can close is not kept.
    let config = c(r#"{"name": "bybit", "market_type": "spot"}"#);
    let mut info = null_mut();
    let status = unsafe { tradersdk_open(config.as_ptr(), null_mut(), &mut info) };
    let info = take(info).unwrap();
    assert_eq!(status, OK);
    let kept = |client: &Arc<Client>| client.info() == info;
    assert!(!CLIENTS.all().values().any(kept));
    assert_eq!(
        unsafe { tradersdk_open(null(), null_mut(), null_mut()) },
        ERROR
    );
    assert_eq!(
        unsafe { tradersdk_call(0, null(), null(), null_mut()) },
        ERROR
    );
    let (context, results) = results();
    unsafe { tradersdk_start_call(0, null(), null(), done, context) };
    assert_eq!(results.recv_timeout(LONG).unwrap().0, ERROR);
    unsafe { tradersdk_free(null_mut()) };
    tradersdk_cancel(0);
}

/// Waiting on a thread of the library could stop everything for good.
#[test]
fn a_callback_may_not_wait() {
    unsafe extern "C" fn waits(context: *mut c_void, _: i32, _: *const c_char) {
        let answer = call(0, "ping", json!({}));
        let results = unsafe { Box::from_raw(context.cast::<Sender<Result3>>()) };
        results.send(answer).unwrap();
    }
    let (context, results) = results();
    unsafe { tradersdk_start_next(0, waits, context) };
    let (status, error) = results.recv_timeout(LONG).unwrap();
    assert_eq!(status, ERROR);
    assert!(error.unwrap().contains("inside of"));
}

#[test]
fn a_panic_does_not_leave_the_library() {
    let mut error = null_mut();
    assert_eq!(unsafe { finish(&mut error, || panic!("a test")) }, ERROR);
    assert_eq!(kind(take(error)), "other");
    let (context, results) = results();
    let callback = Callback { done, context };
    start(callback, false, || Ok(async { panic!("a test") }));
    let (status, error) = results.recv_timeout(LONG).unwrap();
    assert_eq!((status, kind(error)), (ERROR, json!("other")));

    let (context, results) = self::results();
    let callback = Callback { done, context };
    start::<std::future::Ready<Outcome>>(callback, false, || panic!("a test"));
    let (status, error) = results.recv_timeout(LONG).unwrap();
    assert_eq!((status, kind(error)), (ERROR, json!("other")));
    close(|| panic!("a test"));
}

/// A call that was started is under way, whatever happens to its client.
#[test]
fn a_call_outlives_its_client() {
    for _ in 0..50 {
        let (_exchange, client) = mock();
        let (_, placed) = start_call(client, "place_order", market_order("c"));
        tradersdk_close(client);
        assert_eq!(placed.recv_timeout(LONG).unwrap().0, OK);
    }
}

#[test]
fn the_header_has_every_function() {
    let names = |text: &str, before: &str, after: &str| -> BTreeSet<String> {
        let parts = text.split(before).skip(1);
        let names = parts.filter_map(|part| part.split(after).next());
        names.map(|name| name.trim().to_owned()).collect()
    };
    let code = names(include_str!("lib.rs"), "extern \"C\" fn tradersdk_", "(");
    let header = include_str!("../include/tradersdk.h");
    let declared: BTreeSet<String> = header
        .lines()
        .filter(|line| !line.starts_with([' ', '*', '/', '#']))
        .filter(|line| !line.starts_with("typedef"))
        .filter_map(|line| line.split_once("tradersdk_")?.1.split_once('('))
        .map(|(name, _)| name.to_owned())
        .collect();
    assert_eq!(code, declared);
    assert_eq!(code.len(), 13);
    for (name, value) in [
        ("OK", OK),
        ("ERROR", ERROR),
        ("TIMEOUT", TIMEOUT),
        ("ENDED", ENDED),
        ("CANCELLED", CANCELLED),
    ] {
        assert!(header.contains(&format!("#define TRADERSDK_{name} {value}\n")));
    }
    let version = unsafe { CStr::from_ptr(tradersdk_version()) }
        .to_str()
        .unwrap();
    assert_eq!(version, env!("CARGO_PKG_VERSION"));
    let names = unsafe { CStr::from_ptr(tradersdk_exchanges()) }
        .to_str()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Vec<String>>(names).unwrap().len(),
        24
    );
}
