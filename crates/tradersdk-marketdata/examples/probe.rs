//! Fetches every market of every spec concurrently and prints one line per market.
//!
//! cargo run --release -p tradersdk-marketdata --example probe [-- [--dir specs_dir] [exchange ...]]
//!
//! OK line:  exchange market OK rows=N skipped=S sum_quote_vol=... latency_ms=...
//! ERR line: exchange market ERR <short reason>
//!
//! --check appends a sanity view to OK lines: median of quote_vol / (base_vol * last) over rows
//! (about 1 when both volume paths are in the same units; far from 1 means a swapped or contract-count
//! field) and the biggest row by quote_vol as SYMBOL:last:base_vol:quote_vol.

use std::time::Duration;
use tradersdk_marketdata::{builtin_specs, default_client, fetch_market, load_specs_dir, Error};

fn short(e: &Error) -> String {
    let s = match e {
        Error::Http(re) if re.is_timeout() => "timeout (15 s)".to_string(),
        Error::Http(re) if re.is_connect() => {
            format!("connect: {}", re.to_string().replace('\n', " "))
        }
        other => other.to_string().replace(['\n', '\r'], " "),
    };
    s.chars().take(160).collect()
}

fn sanity(tickers: &[tradersdk_marketdata::Ticker]) -> String {
    let mut ratios: Vec<f64> = tickers
        .iter()
        .filter(|t| t.last > 0.0 && t.base_vol > 0.0 && t.quote_vol > 0.0)
        .map(|t| t.quote_vol / (t.base_vol * t.last))
        .collect();
    ratios.sort_by(|a, b| a.total_cmp(b));
    let median = ratios.get(ratios.len() / 2).copied().unwrap_or(f64::NAN);
    let top = tickers
        .iter()
        .max_by(|a, b| a.quote_vol.total_cmp(&b.quote_vol));
    match top {
        Some(t) => format!(
            " ratio={median:.3} top={}:{}:{}:{:.0}",
            t.symbol, t.last, t.base_vol, t.quote_vol
        ),
        None => String::new(),
    }
}

#[tokio::main]
async fn main() {
    let mut dir: Option<String> = None;
    let mut only: Vec<String> = Vec::new();
    let mut check = false;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--dir" {
            dir = args.next();
        } else if a == "--check" {
            check = true;
        } else {
            only.push(a);
        }
    }
    let specs = match dir {
        Some(d) => load_specs_dir(&d).unwrap_or_else(|e| {
            eprintln!("cannot load {d}: {e}");
            std::process::exit(2)
        }),
        None => builtin_specs(),
    };
    let client = default_client(Duration::from_secs(15)).expect("client");

    let mut set = tokio::task::JoinSet::new();
    for ex in specs
        .into_iter()
        .filter(|e| only.is_empty() || only.contains(&e.exchange))
    {
        for m in ex.markets {
            let (client, name) = (client.clone(), ex.exchange.clone());
            set.spawn(async move {
                let res = fetch_market(&client, &name, &m).await;
                (name, m.market, res)
            });
        }
    }

    let mut lines: Vec<(String, String)> = Vec::new();
    let (mut ok, mut err) = (0usize, 0usize);
    while let Some(joined) = set.join_next().await {
        let (name, market, res) = joined.expect("task");
        let line = match res {
            Ok(f) => {
                ok += 1;
                let sum: f64 = f.tickers.iter().map(|t| t.quote_vol).sum();
                let mut line = format!(
                    "{name} {market} OK rows={} skipped={} sum_quote_vol={sum:.0} latency_ms={}",
                    f.tickers.len(),
                    f.skipped_rows,
                    f.latency_us / 1000
                );
                if check {
                    line.push_str(&sanity(&f.tickers));
                }
                line
            }
            Err(e) => {
                err += 1;
                format!("{name} {market} ERR {}", short(&e))
            }
        };
        lines.push((format!("{name} {market}"), line));
    }
    lines.sort();
    for (_, l) in &lines {
        println!("{l}");
    }
    eprintln!("ok={ok} err={err}");
}
