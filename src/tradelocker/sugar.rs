//! Top layer: one line per trade.

use std::future::Future;

use rust_decimal::Decimal;
use tonic::Code;

use super::account::{new_request_id, SentCommand, TradeLockerAccount};
use super::service::{is_final, Fill, OrderOptions, OrderType, Side, TradeLockerService};
use crate::helpers::error::{ApiException, Error, Result, TradeOutcomeUnknown};
use crate::helpers::values::dec;
use crate::proto::protection_change::Change;
use crate::proto::{
    ClosePositionRequest, CommandState, DecimalValue, ModifyPositionRequest, ProtectionChange,
};

/// Top layer: one line per trade. Quantities are UNITS, not lots. Every trading call is sent exactly once, on the connection that is in
/// use when you call it. Cloning is cheap.
///
/// An answer can say `SUBMITTED`: then the result is not known yet (TradeLocker always answers this way). The `_and_wait` methods and
/// [`TradeLockerService::wait_for_result`] wait for it.
#[derive(Debug, Clone)]
pub struct TradeLockerSugar {
    service: TradeLockerService,
}

/// What became of one position in [`TradeLockerSugar::close_all`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CloseResult {
    /// The position.
    pub position_id: String,
    /// The request id of its close. Empty when nothing was sent for it.
    pub client_request_id: String,
    /// What happened.
    pub outcome: CloseOutcome,
}

/// See [`CloseResult`].
#[derive(Debug, Clone)]
pub enum CloseOutcome {
    /// The service answered. Look at the state: the close can be rejected, or only submitted so far.
    Answered(Box<SentCommand>),
    /// The close failed. With [`Error::TradeOutcomeUnknown`] nobody knows whether it was executed.
    Failed(Error),
    /// Not sent, because the outcome of a close before it is unknown, or because the account was closed.
    NotAttempted,
}

impl From<TradeLockerAccount> for TradeLockerSugar {
    fn from(account: TradeLockerAccount) -> Self {
        TradeLockerSugar::new(TradeLockerService::new(account))
    }
}

impl TradeLockerSugar {
    /// Helpers on top of this service.
    pub fn new(service: TradeLockerService) -> Self {
        TradeLockerSugar { service }
    }

    /// The service below.
    pub fn service(&self) -> &TradeLockerService {
        &self.service
    }

    /// A copy that always uses this connection, also after another `connect`.
    pub fn at_connection(&self, connection_id: impl Into<String>) -> Self {
        TradeLockerSugar {
            service: self.service.at_connection(connection_id),
        }
    }

    /// Buys at market.
    pub fn buy_market(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        self.market(symbol, Side::Buy, units.into())
    }

    /// Sells at market.
    pub fn sell_market(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        self.market(symbol, Side::Sell, units.into())
    }

    /// Buys at market, waits for the result and finds the position with its real size.
    pub fn buy_market_and_wait(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
    ) -> impl Future<Output = Result<Fill>> + Send + 'static {
        let options = OrderOptions::default();
        self.service
            .order_and_wait(symbol, Side::Buy, units, options)
    }

    /// Sells at market, waits for the result and finds the position with its real size.
    pub fn sell_market_and_wait(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
    ) -> impl Future<Output = Result<Fill>> + Send + 'static {
        let options = OrderOptions::default();
        self.service
            .order_and_wait(symbol, Side::Sell, units, options)
    }

    /// Places a buy limit. `stop_loss` and `take_profit` are absolute prices.
    pub fn buy_limit(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
        price: Decimal,
        stop_loss: Option<Decimal>,
        take_profit: Option<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let options = at(price, stop_loss, take_profit);
        self.service
            .order(symbol, Side::Buy, OrderType::Limit, units, options)
    }

    /// Places a sell limit. `stop_loss` and `take_profit` are absolute prices.
    pub fn sell_limit(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
        price: Decimal,
        stop_loss: Option<Decimal>,
        take_profit: Option<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let options = at(price, stop_loss, take_profit);
        self.service
            .order(symbol, Side::Sell, OrderType::Limit, units, options)
    }

    /// Places a buy stop. `stop_loss` and `take_profit` are absolute prices.
    pub fn buy_stop(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
        price: Decimal,
        stop_loss: Option<Decimal>,
        take_profit: Option<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let options = at(price, stop_loss, take_profit);
        self.service
            .order(symbol, Side::Buy, OrderType::Stop, units, options)
    }

    /// Places a sell stop. `stop_loss` and `take_profit` are absolute prices.
    pub fn sell_stop(
        &self,
        symbol: &str,
        units: impl Into<Decimal>,
        price: Decimal,
        stop_loss: Option<Decimal>,
        take_profit: Option<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let options = at(price, stop_loss, take_profit);
        self.service
            .order(symbol, Side::Sell, OrderType::Stop, units, options)
    }

    /// Sets the stop loss and/or take profit of a position. `None` leaves a value as it is.
    pub fn protect(
        &self,
        position_id: &str,
        stop_loss: Option<Decimal>,
        take_profit: Option<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let change = |price: Decimal| ProtectionChange {
            change: Some(Change::Value(dec(price))),
        };
        let nothing = stop_loss.is_none() && take_profit.is_none();
        let (sl, tp) = (stop_loss.map(change), take_profit.map(change));
        self.modify(position_id, nothing, sl, tp)
    }

    /// Removes the stop loss and/or the take profit of a position.
    pub fn clear_protection(
        &self,
        position_id: &str,
        stop_loss: bool,
        take_profit: bool,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let clear = ProtectionChange {
            change: Some(Change::Clear(true)),
        };
        let nothing = !stop_loss && !take_profit;
        let (sl, tp) = (
            stop_loss.then(|| clear.clone()),
            take_profit.then_some(clear),
        );
        self.modify(position_id, nothing, sl, tp)
    }

    fn modify(
        &self,
        position_id: &str,
        nothing: bool,
        stop_loss: Option<ProtectionChange>,
        take_profit: Option<ProtectionChange>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let answer = self
            .service
            .account()
            .position_modify(ModifyPositionRequest {
                position_id: position_id.into(),
                stop_loss,
                take_profit,
                ..Default::default()
            });
        async move {
            if nothing {
                return Err(Error::InvalidArgument(
                    "give a stop loss or a take profit".into(),
                ));
            }
            answer.await
        }
    }

    /// Closes this many units of a position.
    pub fn close_units(
        &self,
        position_id: &str,
        units: impl Into<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        self.close_some(position_id, Some(units.into()))
    }

    /// Closes ALL units of a position, on a netting account also the ones that were there before. It first reads the size of the position.
    /// An unknown position is the error `POSITION_NOT_FOUND`; nothing is sent then.
    pub fn close(
        &self,
        position_id: &str,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        self.close_some(position_id, None)
    }

    fn close_some(
        &self,
        position_id: &str,
        units: Option<Decimal>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let here = self.service.here();
        let request = ClosePositionRequest {
            position_id: position_id.into(),
            client_request_id: new_request_id(),
            quantity: units.map(dec),
        };
        async move {
            let id = request.client_request_id.clone();
            close(&here, request).await.map_err(|e| e.about(&id))
        }
    }

    /// Closes every open position (of one symbol when given), one after another, and reports every one of them.
    ///
    /// It stops after a close whose outcome is unknown, and reports the positions after it as not attempted. A refused close does not
    /// stop it. It returns an error only when the positions could not be read; then nothing was sent.
    ///
    /// On a netting account it also closes units that were there before. When you drop the future, nothing more is sent. The closes that
    /// were sent are in [`sent_trades`](TradeLockerAccount::sent_trades) with their answers. The ones without a final answer (the one on its way,
    /// and the ones answered with, for example, `SUBMITTED`) are in [`take_dropped_trades`](TradeLockerAccount::take_dropped_trades).
    pub fn close_all(
        &self,
        symbol: Option<&str>,
    ) -> impl Future<Output = Result<Vec<CloseResult>>> + Send + 'static {
        let here = self.service.here();
        let positions = here.positions(symbol);
        // On the heap, so that the future of the caller stays small.
        Box::pin(async move {
            let mut results = Vec::new();
            let mut stop = false;
            let mut not_final = NotFinal {
                account: here.account(),
                trades: Vec::new(),
            };
            for position in positions.await? {
                let mut result = CloseResult {
                    position_id: position.id,
                    client_request_id: String::new(),
                    outcome: CloseOutcome::NotAttempted,
                };
                if !stop {
                    result.client_request_id = new_request_id();
                    let request = ClosePositionRequest {
                        position_id: result.position_id.clone(),
                        client_request_id: result.client_request_id.clone(),
                        quantity: position.quantity,
                    };
                    result.outcome = match here.account().position_close(request).await {
                        Ok(command) => {
                            stop = command.state() == CommandState::ExecutionUnknown;
                            not_final.add(&command);
                            CloseOutcome::Answered(Box::new(command))
                        }
                        Err(error) => {
                            stop = matches!(error, Error::TradeOutcomeUnknown(_) | Error::Closed)
                                || error.code() == "CONNECTION_REUSED";
                            if matches!(error, Error::InvalidArgument(_) | Error::Closed) {
                                result.client_request_id.clear(); // nothing was sent
                            }
                            CloseOutcome::Failed(error)
                        }
                    };
                }
                results.push(result);
            }
            not_final.trades.clear(); // the caller gets them in the results
            Ok(results)
        })
    }

    fn market(
        &self,
        symbol: &str,
        side: Side,
        units: Decimal,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let options = OrderOptions::default();
        self.service
            .order(symbol, side, OrderType::Market, units, options)
    }
}

/// The trades of one call that have an answer, but not a final one. Nobody may lose them when the future of the call is dropped.
struct NotFinal<'a> {
    account: &'a TradeLockerAccount,
    trades: Vec<TradeOutcomeUnknown>,
}

impl NotFinal<'_> {
    fn add(&mut self, command: &SentCommand) {
        if !is_final(command) {
            let (operation, id) = (&*command.operation, &*command.client_request_id);
            let mut lost = TradeOutcomeUnknown::new(operation, id, &*command.connection_id);
            lost.status_code = Code::Cancelled;
            self.trades.push(lost);
        }
    }
}

impl Drop for NotFinal<'_> {
    fn drop(&mut self) {
        for lost in self.trades.drain(..) {
            self.account.remember_dropped(lost);
        }
    }
}

async fn close(
    service: &TradeLockerService,
    mut request: ClosePositionRequest,
) -> Result<SentCommand> {
    if request.position_id.trim().is_empty() {
        return Err(Error::InvalidArgument("the position id is empty".into()));
    }
    if request.quantity.is_none() {
        request.quantity = Some(quantity_of(service, &request.position_id).await?);
    }
    service.account().position_close(request).await
}

/// The quantity text of an open position, as it is.
async fn quantity_of(service: &TradeLockerService, position_id: &str) -> Result<DecimalValue> {
    let positions = service.positions(None).await?;
    let found = positions.into_iter().find(|p| p.id == position_id);
    found.and_then(|p| p.quantity).ok_or_else(|| {
        let message = format!("POSITION_NOT_FOUND: {position_id}");
        ApiException::new("POSITION_NOT_FOUND", message, Code::NotFound).into()
    })
}

fn at(price: Decimal, stop_loss: Option<Decimal>, take_profit: Option<Decimal>) -> OrderOptions {
    OrderOptions {
        price: Some(price),
        stop_loss,
        take_profit,
        client_request_id: None,
    }
}
