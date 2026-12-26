//! A mock exchange for the tests of the packages in other languages.
//!
//! It prints one line of JSON, `{"http_host": "..", "ws_host": ".."}`, and works
//! until its input is closed. Send it a line to change what it does:
//!
//! - `disconnect`: close the WebSocket connections;
//! - `requests`: print the HTTP requests so far, as one line of JSON.

mod exchange;

use exchange::MockExchange;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let exchange = MockExchange::start().await;
    println!(
        "{}",
        json!({"http_host": exchange.http.url(), "ws_host": exchange.ws.url()})
    );
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        match line.trim() {
            "disconnect" => exchange.ws.disconnect(),
            "requests" => {
                let requests: Vec<Value> = exchange
                    .http
                    .requests()
                    .iter()
                    .map(|request| json!({"method": request.method, "path": request.path}))
                    .collect();
                println!("{}", json!(requests));
            }
            other => eprintln!("mock_exchange does not know {other:?}"),
        }
    }
    Ok(())
}
