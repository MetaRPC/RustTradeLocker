//! Buys the smallest EURUSD position on a DEMO account, protects it and closes it. Run: cargo run --example trading
//!
//! It needs an account without a position in EURUSD. Ctrl+C before the buy is sent stops it. After that it closes the position first.

pub mod common;

use std::time::Duration;

use common::Stop;
use metarpc_tradelocker::proto::{CommandState, Position};
use metarpc_tradelocker::{
    to_decimal, Decimal, Error, OrderOptions, PreparedOrder, Result, SentCommand, Side,
    TradeLockerAccount, TradeLockerService, TradeLockerSugar,
};

const SYMBOL: &str = "EURUSD";

/// Says that a position may be open, on EVERY way out of this example (also a panic), until it is confirmed closed.
struct MayBeOpen<'a> {
    say: &'a dyn Fn(String),
    stop: &'a Stop,
    what: String,
    closed: bool,
}

impl<'a> MayBeOpen<'a> {
    fn new(say: &'a dyn Fn(String), stop: &'a Stop) -> Self {
        let mut open = MayBeOpen {
            say,
            stop,
            what: String::new(),
            closed: false,
        };
        open.is("a position may be open".to_string());
        open
    }

    fn is(&mut self, what: String) {
        self.stop.may_be_open(Some(what.clone()));
        self.what = what;
    }
}

impl Drop for MayBeOpen<'_> {
    fn drop(&mut self) {
        if self.closed {
            self.stop.may_be_open(None);
            return;
        }
        (self.say)(format!("WARNING: {}. Check your account.", self.what));
    }
}

/// Waits for the result of a command, and not for long.
async fn settle(sugar: &TradeLockerSugar, sent: SentCommand) -> Result<SentCommand> {
    let limit = Duration::from_secs(15);
    sugar.service().wait_for_result_with(&sent, limit).await
}

async fn protect(sugar: &TradeLockerSugar, position: &Position) -> Result<CommandState> {
    let Some(price) = to_decimal(&position.price)? else {
        return Ok(CommandState::Unspecified);
    };
    let stop_loss = (price * Decimal::new(98, 2)).round_dp(4);
    let sent = sugar.protect(&position.id, Some(stop_loss), None).await?;
    Ok(settle(sugar, sent).await?.state())
}

/// Closes the units this order bought, once, and looks whether they are gone.
async fn close(
    sugar: &TradeLockerSugar,
    position: &Position,
    units: Decimal,
    stop: &Stop,
) -> Result<bool> {
    let close = sugar.close_units(&position.id, units);
    stop.close_is_sent();
    let answer = close.await;
    stop.close_is_over();
    match answer {
        Ok(sent) => {
            settle(sugar, sent).await?;
        }
        // Nobody knows whether it was closed. It is never sent again; the list of positions shows what happened.
        Err(Error::TradeOutcomeUnknown(_)) => {}
        Err(error) => return Err(error),
    }
    for _ in 0..10 {
        let positions = sugar.service().positions(None).await?;
        if !positions.iter().any(|p| p.id == position.id) {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Ok(false)
}

/// Reads everything the buy needs. It sends nothing, so it can be stopped at any time.
async fn prepare(sugar: &TradeLockerSugar) -> common::Result<PreparedOrder> {
    let service = sugar.service();
    let symbol = service.symbol(SYMBOL).await?;
    let units = to_decimal(&symbol.min_quantity)?.unwrap_or(Decimal::from(1000));
    let options = OrderOptions::default();
    let order = service
        .prepare_order(SYMBOL, Side::Buy, units, options)
        .await?;
    // A netting account would add the order to your own position.
    let older = order.positions().iter();
    if older.clone().any(|p| p.symbol_id == order.symbol_id()) {
        return Err("This example needs an account without a position in EURUSD.".into());
    }
    Ok(order)
}

async fn trade(sugar: &TradeLockerSugar, stop: &Stop, say: &dyn Fn(String)) -> common::Result<()> {
    let order = match stop.or(prepare(sugar)).await {
        Some(order) => order?,
        None => return Err("Stopped before the buy.".into()),
    };
    if stop.is_set() {
        return Err("Stopped before the buy.".into());
    }

    let mut open = MayBeOpen::new(say, stop);
    // It is sent now, and never broken off: its answer names the position.
    let fill = match order.send_and_wait().await {
        Ok(fill) => fill,
        Err(Error::TradeOutcomeUnknown(lost)) => {
            // The answer was lost. Ask what happened. Never send the order again blindly, and touch no position: a new one can belong to
            // another program.
            let found = sugar.service().resolve_outcome(&lost).await?;
            let state = found.map_or("no record", |c| c.state().as_str_name());
            say(format!("outcome of {}: {state}", lost.operation));
            return Err(lost.into());
        }
        Err(error) => {
            open.closed = true; // refused, or not even sent
            return Err(error.into());
        }
    };
    let state = fill.command.state();
    say(format!(
        "buy: {} {}",
        state.as_str_name(),
        fill.command.error_code
    ));
    if matches!(
        state,
        CommandState::Rejected | CommandState::ExpiredBeforeDispatch
    ) {
        open.closed = true;
        return Ok(());
    }
    let Some(position) = &fill.position else {
        // Never guess: another program can have opened a position of the same size.
        for other in fill.candidates.iter().chain(&fill.older_changed) {
            say(format!(
                "new or changed, but not proven to be yours: position {}",
                other.id
            ));
        }
        return Err("The command names no position. Nothing is closed.".into());
    };
    open.is(format!("position {} may still be open", position.id));
    let Some(units) = fill.filled.filter(|_| !fill.existed_before) else {
        return Err("Nobody can tell which units are yours. The position is not touched.".into());
    };
    say(format!("position {} with {units} units", position.id));

    // When the stop loss fails, or you stop it, the position is closed all the same.
    match stop.or(protect(sugar, position)).await {
        Some(Ok(state)) => say(format!("stop loss: {}", state.as_str_name())),
        Some(Err(error)) => say(format!("stop loss failed: {error}")),
        None => say("Stopped. Closing the position first.".to_string()),
    }

    open.closed = close(sugar, position, units, stop).await?;
    if !open.closed {
        return Err("The position was not confirmed closed.".into());
    }
    say("closed".to_string());
    Ok(())
}

pub async fn run(
    account: &TradeLockerAccount,
    stop: &Stop,
    say: &dyn Fn(String),
) -> common::Result<()> {
    if account.is_trial() {
        say("Trial: the connection closes by itself after about 15 minutes.".to_string());
    }
    let sugar = TradeLockerSugar::new(TradeLockerService::new(account.clone()));
    trade(&sugar, stop, say).await
}

#[tokio::main]
async fn main() {
    common::start(async |account, stop| run(account, stop, &|line| common::say(line)).await).await;
}
