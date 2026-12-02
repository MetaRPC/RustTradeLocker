//! Buys the smallest EURUSD position on a DEMO account, protects it and closes it. Run: cargo run --example trading

mod common;

use metarpc_tradelocker::proto::{Command, CommandState, Position};
use metarpc_tradelocker::{
    to_decimal, Decimal, Error, Result, TradeLockerAccount, TradeLockerService, TradeLockerSugar,
};

const CHECK: &str = "Check your open positions: one may be open.";

/// Waits for the result of a command and says it.
async fn settle(sugar: &TradeLockerSugar, what: &str, command: Command) -> Result<CommandState> {
    let last = sugar.service().wait_for_result(&command).await?;
    println!("{what}: {} {}", last.state().as_str_name(), last.error_code);
    Ok(last.state())
}

async fn buy(sugar: &TradeLockerSugar) -> Result<Option<Position>> {
    let symbol = sugar.service().symbol("EURUSD").await?;
    let units = to_decimal(&symbol.min_quantity)?.unwrap_or(Decimal::from(1000));
    let fill = sugar.buy_market_and_wait("EURUSD", units).await?;
    let state = fill.command.state();
    println!("buy: {} {}", state.as_str_name(), fill.command.error_code);
    if fill.position.is_none() && state != CommandState::Rejected {
        println!("No position was found. {CHECK}");
    }
    Ok(fill.position)
}

async fn protect_and_close(sugar: &TradeLockerSugar, position: &Position) -> Result<()> {
    if let Some(price) = to_decimal(&position.price)? {
        let stop = (price * Decimal::new(98, 2)).round_dp(4);
        let command = sugar.protect(&position.id, Some(stop), None).await?;
        settle(sugar, "stop loss", command).await?;
    }
    let command = sugar.close(&position.id, None).await?;
    settle(sugar, "close", command).await?;
    let left = sugar.service().positions(None).await?;
    if left.iter().any(|p| p.id == position.id) {
        println!("The position is still open. {CHECK}");
    }
    Ok(())
}

async fn trade(sugar: &TradeLockerSugar) -> Result<()> {
    match buy(sugar).await? {
        Some(position) => protect_and_close(sugar, &position).await,
        None => Ok(()),
    }
}

pub async fn run(account: &TradeLockerAccount) -> common::Result<()> {
    if account.is_trial() {
        println!("Trial: the connection closes by itself after about 15 minutes. Do not trade unattended.");
    }
    let service = TradeLockerService::new(account.clone());
    let sugar = TradeLockerSugar::new(service.clone());
    match trade(&sugar).await {
        Err(Error::TradeOutcomeUnknown(lost)) => {
            // The answer was lost. Ask what happened. Never send the order again blindly.
            let found = service.resolve_outcome(&lost).await?;
            let state = found.map_or("no record", |c| c.state().as_str_name());
            println!("outcome of {}: {state}. {CHECK}", lost.operation);
            Ok(())
        }
        Err(error) => {
            println!("{CHECK}");
            Err(error.into())
        }
        Ok(()) => Ok(()),
    }
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    common::start(run).await
}
