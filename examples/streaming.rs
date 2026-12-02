//! Prints live EURUSD prices for 30 seconds, or until Ctrl+C. Sends no orders. Run: cargo run --example streaming

pub mod common;

use std::time::Duration;

use common::{say, Stop};
use metarpc_tradelocker::{to_decimal, EventStream, TradeLockerAccount, TradeLockerService};

async fn read(mut events: EventStream) -> common::Result<()> {
    while let Some(event) = events.next().await {
        if let Some(quote) = event?.quote {
            let (bid, ask) = (to_decimal(&quote.bid)?, to_decimal(&quote.ask)?);
            say(format!("{bid:?} / {ask:?} at {}", quote.timestamp_ms));
        }
    }
    Ok(())
}

pub async fn run(account: &TradeLockerAccount, stop: &Stop) -> common::Result<()> {
    stream(account, stop, Duration::from_secs(30)).await
}

pub async fn stream(
    account: &TradeLockerAccount,
    stop: &Stop,
    limit: Duration,
) -> common::Result<()> {
    let service = TradeLockerService::new(account.clone());
    let symbol = service.symbol("EURUSD").await?;
    let events = account
        .on_quotes([symbol.id])
        .on_reconnect(|lost| say(format!("{} reconnects: {}", lost.stream, lost.reason.code)));
    // Ctrl+C or the time limit drops the stream, which ends it.
    if let Some(Ok(result)) = stop.or(tokio::time::timeout(limit, read(events))).await {
        result?;
    }
    say("stream ended");
    Ok(())
}

#[tokio::main]
async fn main() {
    common::start(run).await;
}
