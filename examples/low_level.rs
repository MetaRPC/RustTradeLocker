//! Raw requests and replies, without the service layer. Sends no orders. Run: cargo run --example low_level

pub mod common;

use std::time::{SystemTime, UNIX_EPOCH};

use common::{say, Stop};
use metarpc_tradelocker::proto::{BarsRequest, HistoryRequest};
use metarpc_tradelocker::TradeLockerAccount;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

async fn read(account: &TradeLockerAccount) -> common::Result<()> {
    let capabilities = account.get_capabilities().await?;
    let types = capabilities.order_types.join(", ");
    say(format!("{}: order types {types}", capabilities.provider));

    let symbols = account.symbols().await?.instruments;
    say(format!("{} instruments", symbols.len()));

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
        say(format!("{} bars of {}", bars.len(), first.name));
    }

    let last_week = HistoryRequest {
        from_ms: now - 7 * DAY_MS,
        to_ms: now,
        limit: 100,
    };
    let deals = account.history(last_week).await?.deals;
    say(format!("{} deals in the last 7 days", deals.len()));

    for entry in account.journal().await?.entries {
        say(format!(
            "{} {} {}",
            entry.timestamp_ms, entry.kind, entry.message
        ));
    }
    Ok(())
}

pub async fn run(account: &TradeLockerAccount, stop: &Stop) -> common::Result<()> {
    match stop.or(read(account)).await {
        Some(result) => result,
        None => Err("Stopped.".into()),
    }
}

#[tokio::main]
async fn main() {
    common::start(run).await;
}
