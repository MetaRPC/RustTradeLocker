//! Raw requests and replies, without the service layer. Sends no orders. Run: cargo run --example low_level

mod common;

use std::time::{SystemTime, UNIX_EPOCH};

use metarpc_tradelocker::proto::{BarsRequest, HistoryRequest};
use metarpc_tradelocker::TradeLockerAccount;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

pub async fn run(account: &TradeLockerAccount) -> common::Result<()> {
    let capabilities = account.get_capabilities().await?;
    let types = capabilities.order_types.join(", ");
    println!("{}: order types {types}", capabilities.provider);

    let symbols = account.symbols().await?.instruments;
    println!("{} instruments", symbols.len());

    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
    if let Some(first) = symbols.first() {
        let request = BarsRequest {
            symbol_id: first.id.clone(),
            period: "H1".into(),
            from_ms: now - DAY_MS,
            to_ms: now,
            limit: 10,
        };
        let bars = account.bars(request).await?.bars;
        println!("{} bars of {}", bars.len(), first.name);
    }

    let last_week = HistoryRequest {
        from_ms: now - 7 * DAY_MS,
        to_ms: now,
        limit: 100,
    };
    let deals = account.history(last_week).await?.deals;
    println!("{} deals in the last 7 days", deals.len());

    for entry in account.journal().await?.entries {
        println!("{} {} {}", entry.timestamp_ms, entry.kind, entry.message);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    common::start(run).await
}
