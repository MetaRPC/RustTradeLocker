//! Prints live EURUSD prices for 30 seconds. Sends no orders. Run: cargo run --example streaming

mod common;

use std::time::Duration;

use metarpc_tradelocker::{to_decimal, TradeLockerAccount, TradeLockerService};

pub async fn run(account: &TradeLockerAccount) -> common::Result<()> {
    read(account, Duration::from_secs(30)).await
}

pub async fn read(account: &TradeLockerAccount, limit: Duration) -> common::Result<()> {
    let service = TradeLockerService::new(account.clone());
    let symbol = service.symbol("EURUSD").await?;
    let mut events = account
        .on_quotes([symbol.id])
        .on_reconnect(|lost| println!("{} reconnects: {}", lost.stream, lost.reason.code));
    let read = async {
        while let Some(event) = events.next().await {
            if let Some(quote) = event?.quote {
                let (bid, ask) = (to_decimal(&quote.bid)?, to_decimal(&quote.ask)?);
                println!("{bid:?} / {ask:?}");
            }
        }
        common::Result::Ok(())
    };
    // The time limit ends the reading; that is not an error.
    if let Ok(result) = tokio::time::timeout(limit, read).await {
        result?;
    }
    println!("stream ended");
    Ok(())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    common::start(run).await
}
