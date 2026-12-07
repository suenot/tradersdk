//! Read trades and the book of one pair from Stream and print the running bill.
//!
//! STREAM_URL=tls://<region broker>:4222 MM_TOKEN=<auth.marketmaker.cc token> \
//!   cargo run -p tradersdk-stream --example read_stream -- binance BTCUSDT

use tradersdk_core::models::{MarketDataEvent, MarketDataSubscription, MarketType};
use tradersdk_core::MarketDataStream;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("STREAM_URL")?;
    let token = std::env::var("MM_TOKEN")?;
    let mut args = std::env::args().skip(1);
    let venue = args.next().unwrap_or_else(|| "binance".into());
    let symbol = args.next().unwrap_or_else(|| "BTCUSDT".into());

    let stream = tradersdk_stream::Stream::connect(&url, &token).await?;
    let (mut rx, _task) = stream
        .market(&venue, MarketType::Spot)
        .subscribe(MarketDataSubscription::trades_and_book(&[&symbol]), 4096)
        .await?;
    let mut n = 0u64;
    while let Some(event) = rx.recv().await {
        n += 1;
        if let MarketDataEvent::Gap { expected, got, .. } = &event {
            println!("gap: expected {expected:?}, got {got:?}; the book restarts from a snapshot");
        }
        if n.is_multiple_of(1000) {
            let bill = stream.bill();
            println!(
                "{n} events, {} channels open, ${:.6}/h, this month ${:.4}, projected ${:.2}",
                bill.open.len(),
                bill.usd_per_hour,
                bill.accrued_usd,
                bill.projected_month_usd
            );
        }
    }
    Ok(())
}
