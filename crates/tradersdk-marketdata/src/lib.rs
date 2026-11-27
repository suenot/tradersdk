//! All tickers of an exchange market with ONE HTTP call, driven by declarative JSON specs.
//!
//! A spec file (see `schemas/market-spec.schema.json` and the README) says which URL to call
//! and where in the JSON answer the symbol, last price and 24h volumes live. The same code
//! then covers any exchange whose public "all tickers" endpoint is a single response.
//!
//! * [`parse_tickers`] is pure (bytes in, tickers out) and unit tested on fixtures.
//! * [`fetch_all_tickers`] / [`fetch_market`] do the HTTP call and parse.
//! * [`builtin_specs`] returns the specs embedded at compile time, [`load_specs_dir`] reads a folder.
//!
//! Time is integer microseconds (`ts_us` is the moment the response was received).

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod capture;
pub use capture::*;

include!(concat!(env!("OUT_DIR"), "/builtin_specs.rs"));

/// Browser-like User-Agent: several exchanges answer 403 to the default reqwest agent.
pub const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36";

/// Library error.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Transport failure (connect, TLS, timeout, body read).
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    /// Non-2xx HTTP status; `snippet` is the start of the body.
    #[error("HTTP {status}: {snippet}")]
    Status { status: u16, snippet: String },
    /// The body is not JSON.
    #[error("not JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// The JSON does not have the shape the spec describes.
    #[error("{0}")]
    Shape(String),
    /// Spec file problem.
    #[error("spec: {0}")]
    Spec(String),
}

/// Result alias of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Market kind of one spec entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MarketKind {
    Spot,
    Swap,
}

impl MarketKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MarketKind::Spot => "spot",
            MarketKind::Swap => "swap",
        }
    }
}

impl fmt::Display for MarketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How the answer is laid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    /// `root` is an array of objects.
    Objects,
    /// `root` is an object: key = symbol (path `$key`), value = object with the fields.
    Map,
    /// `root` is an array of arrays; paths are column indexes ("7").
    Arrays,
    /// Hyperliquid `metaAndAssetCtxs`: `[ {universe:[{name}..]}, [ctx..] ]`. The `symbol` path is
    /// read from `universe[i]`, the other paths from `ctxs[i]` (same index). Delisted entries are dropped.
    HlCtx,
}

/// One market (spot or swap) of one exchange: one URL, one answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketSpec {
    pub market: MarketKind,
    pub url: String,
    /// `GET` (default) or `POST`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// POST body (a JSON string); sent with `Content-Type: application/json` unless overridden.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// Dot path to the array / object with the rows; default: the whole document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    pub shape: Shape,
    pub symbol: String,
    pub last: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_vol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_vol: Option<String>,
    /// Suggested polling period in seconds (default 30).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_s: Option<f64>,
    /// Free text for humans (quirks, geo-blocks, why a field is chosen).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl MarketSpec {
    pub fn poll_s(&self) -> f64 {
        self.poll_s.unwrap_or(30.0)
    }
}

/// One exchange: a name and its markets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExchangeSpec {
    pub exchange: String,
    /// CoinMarketCap exchange slug, to join with other data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmc: Option<String>,
    pub markets: Vec<MarketSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// One instrument at one moment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ticker {
    pub exchange: String,
    pub market: MarketKind,
    pub symbol: String,
    pub last: f64,
    /// 24h volume in base currency.
    pub base_vol: f64,
    /// 24h volume in quote currency.
    pub quote_vol: f64,
    /// Fetch time, microseconds since the Unix epoch.
    pub ts_us: i64,
}

/// Result of one fetch with the numbers a monitor needs.
#[derive(Debug, Clone)]
pub struct Fetched {
    pub tickers: Vec<Ticker>,
    /// Rows dropped because symbol or last price could not be read.
    pub skipped_rows: usize,
    /// Request start to body fully read, microseconds.
    pub latency_us: u64,
}

// ---------------------------------------------------------------- spec loading

/// Specs embedded at compile time from `specs/*.json` (sorted by file name).
///
/// Panics when an embedded file is not valid; the unit test `builtin_specs_parse` guards this.
pub fn builtin_specs() -> Vec<ExchangeSpec> {
    BUILTIN_FILES
        .iter()
        .map(|(name, text)| {
            parse_spec_text(text).unwrap_or_else(|e| panic!("builtin spec {name}: {e}"))
        })
        .collect()
}

/// Loads every `*.json` of a directory (sorted by file name).
pub fn load_specs_dir(path: impl AsRef<Path>) -> Result<Vec<ExchangeSpec>> {
    let path = path.as_ref();
    let io = |e: std::io::Error| Error::Spec(format!("{}: {e}", path.display()));
    let mut files: Vec<_> = std::fs::read_dir(path)
        .map_err(io)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|p| {
            let text = std::fs::read_to_string(p)
                .map_err(|e| Error::Spec(format!("{}: {e}", p.display())))?;
            parse_spec_text(&text).map_err(|e| Error::Spec(format!("{}: {e}", p.display())))
        })
        .collect()
}

/// Parses and validates one spec file text.
pub fn parse_spec_text(text: &str) -> Result<ExchangeSpec> {
    let spec: ExchangeSpec = serde_json::from_str(text)?;
    if spec.exchange.trim().is_empty() {
        return Err(Error::Spec("empty exchange name".into()));
    }
    if spec.markets.is_empty() {
        return Err(Error::Spec(format!("{}: no markets", spec.exchange)));
    }
    for m in &spec.markets {
        if m.symbol.is_empty() || m.last.is_empty() {
            return Err(Error::Spec(format!(
                "{} {}: empty symbol or last path",
                spec.exchange, m.market
            )));
        }
        if let Some(method) = &m.method {
            if !matches!(method.to_ascii_uppercase().as_str(), "GET" | "POST") {
                return Err(Error::Spec(format!(
                    "{} {}: method must be GET or POST",
                    spec.exchange, m.market
                )));
            }
        }
    }
    Ok(spec)
}

// ---------------------------------------------------------------- parsing

fn get_path<'a>(v: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = v;
    if path.is_empty() {
        return Some(cur);
    }
    for seg in path.split('.') {
        cur = match cur {
            Value::Object(m) => m.get(seg)?,
            Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn as_f64(v: &Value) -> Option<f64> {
    let x = match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }?;
    x.is_finite().then_some(x)
}

fn as_symbol(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn snippet(body: &[u8]) -> String {
    String::from_utf8_lossy(&body[..body.len().min(120)])
        .replace(['\n', '\r'], " ")
        .trim()
        .to_owned()
}

/// Builds a ticker from a symbol and the row that holds the numbers.
fn make_ticker(
    spec: &MarketSpec,
    exchange: &str,
    ts_us: i64,
    symbol: Option<String>,
    row: &Value,
) -> Option<Ticker> {
    let symbol = symbol?;
    let last = get_path(row, &spec.last).and_then(as_f64)?;
    let read = |p: &Option<String>| p.as_deref().and_then(|p| get_path(row, p)).and_then(as_f64);
    let (base_vol, quote_vol) = match (read(&spec.base_vol), read(&spec.quote_vol)) {
        (Some(b), Some(q)) => (b, q),
        (Some(b), None) => (b, b * last),
        (None, Some(q)) => (if last != 0.0 { q / last } else { 0.0 }, q),
        (None, None) => (0.0, 0.0),
    };
    Some(Ticker {
        exchange: exchange.to_owned(),
        market: spec.market,
        symbol,
        last,
        base_vol,
        quote_vol,
        ts_us,
    })
}

/// Row symbol: `$key` takes the map key, any other path is read from the row.
fn symbol_of(spec: &MarketSpec, key: Option<&str>, row: &Value) -> Option<String> {
    if spec.symbol == "$key" {
        key.map(str::trim)
            .filter(|k| !k.is_empty())
            .map(str::to_owned)
    } else {
        get_path(row, &spec.symbol).and_then(as_symbol)
    }
}

/// Parses one answer body into tickers. Pure: no IO.
///
/// Returns the tickers and the number of skipped rows (symbol or last price unreadable).
/// An answer without a single readable row is an error: it means the spec does not match the API.
pub fn parse_tickers(
    spec: &MarketSpec,
    exchange: &str,
    body: &[u8],
    ts_us: i64,
) -> Result<(Vec<Ticker>, usize)> {
    let doc: Value = serde_json::from_slice(body)?;
    let root_path = spec.root.as_deref().unwrap_or("");
    let root = get_path(&doc, root_path).ok_or_else(|| {
        Error::Shape(format!(
            "root '{root_path}' not found in: {}",
            snippet(body)
        ))
    })?;

    let mut out = Vec::new();
    let mut skipped = 0usize;
    let bad_root = |want: &str| {
        Error::Shape(format!(
            "root '{root_path}' is not {want}; body: {}",
            snippet(body)
        ))
    };

    match spec.shape {
        Shape::Objects => {
            for row in root.as_array().ok_or_else(|| bad_root("an array"))? {
                let t = row
                    .is_object()
                    .then(|| make_ticker(spec, exchange, ts_us, symbol_of(spec, None, row), row))
                    .flatten();
                match t {
                    Some(t) => out.push(t),
                    None => skipped += 1,
                }
            }
        }
        Shape::Arrays => {
            for row in root.as_array().ok_or_else(|| bad_root("an array"))? {
                let t = row
                    .is_array()
                    .then(|| make_ticker(spec, exchange, ts_us, symbol_of(spec, None, row), row))
                    .flatten();
                match t {
                    Some(t) => out.push(t),
                    None => skipped += 1,
                }
            }
        }
        Shape::Map => {
            for (key, row) in root.as_object().ok_or_else(|| bad_root("an object"))? {
                if !row.is_object() {
                    continue; // metadata entries such as "date": "..."
                }
                match make_ticker(spec, exchange, ts_us, symbol_of(spec, Some(key), row), row) {
                    Some(t) => out.push(t),
                    None => skipped += 1,
                }
            }
        }
        Shape::HlCtx => {
            let pair = root
                .as_array()
                .filter(|a| a.len() == 2)
                .ok_or_else(|| bad_root("a [meta, ctxs] pair"))?;
            let universe = get_path(&pair[0], "universe")
                .and_then(Value::as_array)
                .ok_or_else(|| bad_root("a pair with meta.universe"))?;
            let ctxs = pair[1]
                .as_array()
                .ok_or_else(|| bad_root("a pair with a ctx array"))?;
            for (u, ctx) in universe.iter().zip(ctxs) {
                if u.get("isDelisted").and_then(Value::as_bool) == Some(true) {
                    continue;
                }
                match make_ticker(spec, exchange, ts_us, symbol_of(spec, None, u), ctx) {
                    Some(t) => out.push(t),
                    None => skipped += 1,
                }
            }
        }
    }

    if out.is_empty() {
        return Err(Error::Shape(format!(
            "0 rows parsed (skipped {skipped}); check root/symbol/last paths; body: {}",
            snippet(body)
        )));
    }
    Ok((out, skipped))
}

// ---------------------------------------------------------------- fetching

/// A reqwest client with browser-like User-Agent, gzip and a per-call timeout.
pub fn default_client(timeout: Duration) -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .user_agent(DEFAULT_USER_AGENT)
        .timeout(timeout)
        .connect_timeout(timeout)
        .build()?)
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// One HTTP call plus parse, with skipped-row count and latency.
pub async fn fetch_market(
    client: &reqwest::Client,
    exchange: &str,
    spec: &MarketSpec,
) -> Result<Fetched> {
    let method = match spec
        .method
        .as_deref()
        .map(str::to_ascii_uppercase)
        .as_deref()
    {
        None | Some("GET") => reqwest::Method::GET,
        Some("POST") => reqwest::Method::POST,
        Some(m) => return Err(Error::Spec(format!("unsupported method {m}"))),
    };
    let mut req = client.request(method, &spec.url);
    let mut has_content_type = false;
    for (k, v) in &spec.headers {
        has_content_type |= k.eq_ignore_ascii_case("content-type");
        req = req.header(k.as_str(), v.as_str());
    }
    if let Some(body) = &spec.body {
        if !has_content_type {
            req = req.header("Content-Type", "application/json");
        }
        req = req.body(body.clone());
    }

    let started = Instant::now();
    let resp = req.send().await?;
    let status = resp.status();
    let bytes = resp.bytes().await?;
    let latency_us = started.elapsed().as_micros() as u64;
    let ts_us = now_us();

    if !status.is_success() {
        return Err(Error::Status {
            status: status.as_u16(),
            snippet: snippet(&bytes),
        });
    }
    let (tickers, skipped_rows) = parse_tickers(spec, exchange, &bytes, ts_us)?;
    Ok(Fetched {
        tickers,
        skipped_rows,
        latency_us,
    })
}

/// Fetches all tickers of one market with ONE HTTP call.
pub async fn fetch_all_tickers(
    client: &reqwest::Client,
    exchange: &str,
    spec: &MarketSpec,
) -> Result<Vec<Ticker>> {
    Ok(fetch_market(client, exchange, spec).await?.tickers)
}

// ---------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(json: &str) -> MarketSpec {
        serde_json::from_str(json).expect("spec json")
    }

    const TS: i64 = 1_700_000_000_123_456;

    #[test]
    fn objects_with_nested_root_and_string_numbers() {
        let s = spec(
            r#"{"market":"spot","url":"u","root":"result.list","shape":"objects",
            "symbol":"symbol","last":"lastPrice","base_vol":"volume24h","quote_vol":"turnover24h"}"#,
        );
        let body = br#"{"retCode":0,"result":{"list":[
            {"symbol":"BTCUSDT","lastPrice":"60000.5","volume24h":"10","turnover24h":"600005"},
            {"symbol":"ETHUSDT","lastPrice":3000,"volume24h":100,"turnover24h":300000}]}}"#;
        let (t, skipped) = parse_tickers(&s, "bybit", body, TS).unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].symbol, "BTCUSDT");
        assert_eq!(t[0].exchange, "bybit");
        assert_eq!(t[0].market, MarketKind::Spot);
        assert_eq!(t[0].last, 60000.5);
        assert_eq!(t[0].base_vol, 10.0);
        assert_eq!(t[0].quote_vol, 600005.0);
        assert_eq!(t[0].ts_us, TS);
        assert_eq!(t[1].last, 3000.0);
    }

    #[test]
    fn objects_root_is_the_document_and_bad_rows_are_counted() {
        let s = spec(
            r#"{"market":"swap","url":"u","shape":"objects","symbol":"s","last":"c","quote_vol":"qv"}"#,
        );
        let body = br#"[{"s":"A","c":"1","qv":"5"},{"s":"","c":"1"},{"s":"B","c":"x"},{"c":"2"},7,{"s":"C","c":null}]"#;
        let (t, skipped) = parse_tickers(&s, "x", body, TS).unwrap();
        assert_eq!(t.len(), 1);
        assert_eq!(skipped, 5);
    }

    #[test]
    fn map_with_key_symbol_and_array_index_paths() {
        let s = spec(
            r#"{"market":"spot","url":"u","root":"result","shape":"map",
            "symbol":"$key","last":"c.0","base_vol":"v.1"}"#,
        );
        let body = br#"{"error":[],"result":{"XBTUSD":{"c":["60000.0","0.1"],"v":["1","12.5"]},
            "ETHUSD":{"c":["3000","1"],"v":["2","40"]},"junk":"not an object"}}"#;
        let (mut t, skipped) = parse_tickers(&s, "kraken", body, TS).unwrap();
        t.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        assert_eq!(
            skipped, 0,
            "non-object map entries are ignored, not counted"
        );
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].symbol, "ETHUSD");
        assert_eq!(t[0].last, 3000.0);
        assert_eq!(t[0].base_vol, 40.0);
        assert_eq!(t[1].symbol, "XBTUSD");
        assert_eq!(t[1].quote_vol, 12.5 * 60000.0);
    }

    #[test]
    fn map_symbol_can_also_be_a_field() {
        let s = spec(r#"{"market":"swap","url":"u","shape":"map","symbol":"ticker","last":"p"}"#);
        let body = br#"{"k1":{"ticker":"AAA-PERP","p":"2"}}"#;
        let (t, _) = parse_tickers(&s, "x", body, TS).unwrap();
        assert_eq!(t[0].symbol, "AAA-PERP");
    }

    #[test]
    fn arrays_by_column_index() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"arrays","symbol":"0","last":"7","base_vol":"8"}"#,
        );
        let body = br#"[["tBTCUSD",1,2,3,4,5,6,60000.0,12.5,60100,59000],
                       ["tETHUSD",1,2,3,4,5,6,3000,80,3100,2900],
                       ["short"], "oops"]"#;
        let (t, skipped) = parse_tickers(&s, "bitfinex", body, TS).unwrap();
        assert_eq!(skipped, 2);
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].symbol, "tBTCUSD");
        assert_eq!(t[0].last, 60000.0);
        assert_eq!(t[1].base_vol, 80.0);
        assert_eq!(t[1].quote_vol, 80.0 * 3000.0);
    }

    #[test]
    fn missing_quote_vol_is_base_times_last() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","base_vol":"v"}"#,
        );
        let (t, _) = parse_tickers(&s, "x", br#"[{"s":"A","p":"2.5","v":"4"}]"#, TS).unwrap();
        assert_eq!(t[0].base_vol, 4.0);
        assert_eq!(t[0].quote_vol, 10.0);
    }

    #[test]
    fn missing_base_vol_is_quote_over_last() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","quote_vol":"q"}"#,
        );
        let (t, _) = parse_tickers(
            &s,
            "x",
            br#"[{"s":"A","p":"2","q":"10"},{"s":"Z","p":"0","q":"10"}]"#,
            TS,
        )
        .unwrap();
        assert_eq!(t[0].base_vol, 5.0);
        assert_eq!(t[0].quote_vol, 10.0);
        assert_eq!(t[1].base_vol, 0.0, "no division by a zero price");
    }

    #[test]
    fn unreadable_volume_value_falls_back_to_the_other_one() {
        let s = spec(
            r#"{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","base_vol":"v","quote_vol":"q"}"#,
        );
        let (t, _) = parse_tickers(
            &s,
            "x",
            br#"[{"s":"A","p":"2","v":"","q":"10"},{"s":"B","p":"2","v":null,"q":"nan"}]"#,
            TS,
        )
        .unwrap();
        assert_eq!(t[0].base_vol, 5.0);
        assert_eq!((t[1].base_vol, t[1].quote_vol), (0.0, 0.0));
    }

    #[test]
    fn numeric_symbol_is_stringified() {
        let s = spec(r#"{"market":"spot","url":"u","shape":"objects","symbol":"id","last":"p"}"#);
        let (t, _) = parse_tickers(&s, "x", br#"[{"id":42,"p":1}]"#, TS).unwrap();
        assert_eq!(t[0].symbol, "42");
    }

    #[test]
    fn hl_ctx_pairs_universe_with_ctx_and_drops_delisted() {
        let s = spec(
            r#"{"market":"swap","url":"u","method":"POST","body":"{}","shape":"hl_ctx",
            "symbol":"name","last":"markPx","base_vol":"dayBaseVlm","quote_vol":"dayNtlVlm"}"#,
        );
        let body =
            br#"[{"universe":[{"name":"BTC"},{"name":"OLD","isDelisted":true},{"name":"ETH"}]},
            [{"markPx":"60000","dayBaseVlm":"10","dayNtlVlm":"600000"},
             {"markPx":"1","dayBaseVlm":"0","dayNtlVlm":"0"},
             {"markPx":"3000","dayBaseVlm":"100","dayNtlVlm":"300000"}]]"#;
        let (t, skipped) = parse_tickers(&s, "hyperliquid", body, TS).unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(
            t.iter().map(|x| x.symbol.as_str()).collect::<Vec<_>>(),
            ["BTC", "ETH"]
        );
        assert_eq!(t[1].quote_vol, 300000.0);
    }

    #[test]
    fn errors_are_loud() {
        let s = spec(
            r#"{"market":"spot","url":"u","root":"data","shape":"objects","symbol":"s","last":"p"}"#,
        );
        assert!(matches!(
            parse_tickers(&s, "x", b"<html>", TS),
            Err(Error::Json(_))
        ));
        let e = parse_tickers(&s, "x", br#"{"code":1,"msg":"banned"}"#, TS)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("root 'data' not found") && e.contains("banned"),
            "{e}"
        );
        let e = parse_tickers(&s, "x", br#"{"data":{"a":1}}"#, TS)
            .unwrap_err()
            .to_string();
        assert!(e.contains("not an array"), "{e}");
        let e = parse_tickers(&s, "x", br#"{"data":[{"s":"A"}]}"#, TS)
            .unwrap_err()
            .to_string();
        assert!(e.contains("0 rows parsed (skipped 1)"), "{e}");
    }

    #[test]
    fn spec_defaults_and_validation() {
        let s = spec(r#"{"market":"swap","url":"u","shape":"map","symbol":"$key","last":"p"}"#);
        assert_eq!(s.poll_s(), 30.0);
        assert!(s.method.is_none() && s.headers.is_empty());
        assert!(parse_spec_text(r#"{"exchange":"x","markets":[{"market":"spot","url":"u","shape":"objects","symbol":"","last":"p"}]}"#).is_err());
        assert!(parse_spec_text(r#"{"exchange":"x","markets":[]}"#).is_err());
        assert!(parse_spec_text(r#"{"exchange":"x","markets":[{"market":"spot","url":"u","shape":"objects","symbol":"s","last":"p","typo":1}]}"#).is_err());
    }

    #[test]
    fn builtin_specs_parse() {
        let specs = builtin_specs();
        assert!(!specs.is_empty());
        let mut names: Vec<_> = specs.iter().map(|s| s.exchange.as_str()).collect();
        let n = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), n, "duplicate exchange in specs/");
    }

    #[test]
    fn schema_file_is_valid_json() {
        let text = include_str!("../schemas/market-spec.schema.json");
        let v: Value = serde_json::from_str(text).unwrap();
        assert_eq!(v["title"], "tradersdk-marketdata exchange spec");
    }
}
