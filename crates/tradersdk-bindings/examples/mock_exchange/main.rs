//! A mock exchange for the tests of the packages in other languages:
//!
//! ```text
//! mock_exchange COMMAND [ARGUMENT...]
//! ```
//!
//! It runs the command with its addresses in `MOCK_HTTP_HOST` and `MOCK_WS_HOST` and
//! ends with the exit code of the command.

mod exchange;

use exchange::MockExchange;
use std::process::{exit, Command};

#[tokio::main]
async fn main() {
    let mut arguments = std::env::args_os().skip(1);
    let Some(program) = arguments.next() else {
        eprintln!("usage: mock_exchange COMMAND [ARGUMENT...]");
        exit(2);
    };
    let exchange = MockExchange::start().await;
    let mut command = Command::new(&program);
    command
        .args(arguments)
        .env("MOCK_HTTP_HOST", exchange.http.url())
        .env("MOCK_WS_HOST", exchange.ws.url());
    let ended = tokio::task::spawn_blocking(move || command.status())
        .await
        .expect("the thread that waits for the command");
    match ended {
        // There is no code when a signal ended the command.
        Ok(status) => exit(status.code().unwrap_or(1)),
        Err(error) => {
            eprintln!("cannot run {}: {error}", program.to_string_lossy());
            exit(127);
        }
    }
}
