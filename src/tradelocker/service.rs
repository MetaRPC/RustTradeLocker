//! Middle layer: plain decimals and symbol names instead of raw messages.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rust_decimal::Decimal;
use tonic::Code;

use super::account::{canonical, request_id, SentCommand, TradeLockerAccount, Where};
use crate::helpers::error::{ApiException, Error, Result, TradeOutcomeUnknown};
use crate::helpers::values::{above_zero, dec, to_decimal};
use crate::proto::{
    BarsReply, BarsRequest, Command, CommandState, HistoryReply, HistoryRequest, Instrument,
    PlaceOrderRequest, Position,
};

/// How long [`TradeLockerService::wait_for_result`] and [`TradeLockerService::resolve_outcome`] ask.
pub const WAIT_FOR_RESULT: Duration = Duration::from_secs(45);
/// How long the service may say "no such command" before that is believed: the request may still be on its way.
const NO_RECORD_AFTER: Duration = Duration::from_secs(10);
const SYMBOL_LISTS_KEPT: usize = 32;
const LONGEST_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// Prices of a symbol. `None` means "not available".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BidAsk {
    /// The price to sell at.
    pub bid: Option<Decimal>,
    /// The price to buy at.
    pub ask: Option<Decimal>,
}

/// Buy or sell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    /// `buy`
    Buy,
    /// `sell`
    Sell,
}

impl Side {
    /// `buy` or `sell`.
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Buy => "buy",
            Side::Sell => "sell",
        }
    }
}

impl FromStr for Side {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        match text {
            "buy" => Ok(Side::Buy),
            "sell" => Ok(Side::Sell),
            _ => Err(Error::InvalidArgument("side must be buy or sell".into())),
        }
    }
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Market, limit or stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrderType {
    /// `market`
    Market,
    /// `limit`
    Limit,
    /// `stop`
    Stop,
}

impl OrderType {
    /// `market`, `limit` or `stop`.
    pub fn as_str(self) -> &'static str {
        match self {
            OrderType::Market => "market",
            OrderType::Limit => "limit",
            OrderType::Stop => "stop",
        }
    }
}

impl FromStr for OrderType {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        match text {
            "market" => Ok(OrderType::Market),
            "limit" => Ok(OrderType::Limit),
            "stop" => Ok(OrderType::Stop),
            _ => Err(Error::InvalidArgument(
                "type must be market, limit or stop".into(),
            )),
        }
    }
}

impl fmt::Display for OrderType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What an order can have besides symbol, side, type and quantity.
#[derive(Debug, Clone, Default)]
pub struct OrderOptions {
    /// Needed for limit and stop orders. A market order has none.
    pub price: Option<Decimal>,
    /// Absolute price.
    pub stop_loss: Option<Decimal>,
    /// Absolute price.
    pub take_profit: Option<Decimal>,
    /// 8 to 100 characters of `A-Z a-z 0-9 _ -`. `None` makes one. See [`new_request_id`](crate::new_request_id).
    pub client_request_id: Option<String>,
}

/// A market order and what really became of it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Fill {
    /// The last state of the command. `COMPLETED` means that the processing finished, not that the order was filled.
    pub command: SentCommand,
    /// The position this order opened or changed: only the one that the command names. Its quantity is what is really there now.
    /// `None` means that nobody can tell. Unless the command was rejected, look at [`candidates`](Self::candidates) and at your open
    /// positions before you decide anything.
    pub position: Option<Position>,
    /// The position was there before this order (a netting account). Then it also holds units that this order did not buy: do not change
    /// its stop loss, and close only [`filled`](Self::filled) units.
    pub existed_before: bool,
    /// The units this order added. `None` means that nobody can tell, for example because the order went against an older position, or
    /// because more units were added than it ordered.
    pub filled: Option<Decimal>,
    /// Filled when the command names no position: the positions of this symbol that are new or have changed. Another trade may have done
    /// that, also when the size is the same. Never close or change one of them without looking.
    pub candidates: Vec<Position>,
    /// The positions of this symbol that were there before and are gone, smaller or turned around now, as they were before. This order may
    /// have done that (a netting account), or something else.
    pub older_changed: Vec<Position>,
}

/// The positions after an order.
#[derive(Default)]
struct Found {
    own: Option<Position>,
    candidates: Vec<Position>,
    older_changed: Vec<Position>,
}

impl Fill {
    /// The whole size of the position, with units that were there before.
    pub fn quantity(&self) -> Result<Option<Decimal>> {
        match &self.position {
            Some(position) => to_decimal(&position.quantity),
            None => Ok(None),
        }
    }

    fn new(
        command: SentCommand,
        found: Found,
        before: &[Position],
        side: Side,
        ordered: Option<Decimal>,
    ) -> Result<Self> {
        let mut fill = Fill {
            command,
            position: None,
            existed_before: false,
            filled: None,
            candidates: found.candidates,
            older_changed: found.older_changed,
        };
        let Some(position) = found.own else {
            return Ok(fill);
        };
        let older = before.iter().find(|p| p.id == position.id);
        fill.existed_before = older.is_some();
        let now = to_decimal(&position.quantity)?;
        let was = match older {
            Some(p) if p.side == position.side => to_decimal(&p.quantity)?,
            Some(_) => None,
            None => Some(Decimal::ZERO),
        };
        if let (Some(now), Some(was), true) = (now, was, position.side == side.as_str()) {
            let possible = |units: &Decimal| {
                *units > Decimal::ZERO && ordered.is_none_or(|most| *units <= most)
            };
            fill.filled = now.checked_sub(was).filter(possible);
        }
        fill.position = Some(position);
        Ok(fill)
    }
}

/// A market order that is ready to be sent. See [`TradeLockerService::prepare_order`].
#[derive(Debug)]
#[must_use = "nothing is sent before send_and_wait"]
pub struct PreparedOrder {
    service: TradeLockerService,
    request: PlaceOrderRequest,
    before: Vec<Position>,
    side: Side,
}

impl PreparedOrder {
    /// The positions that were open when it was prepared.
    pub fn positions(&self) -> &[Position] {
        &self.before
    }

    /// The id of the symbol, on the connection of this order.
    pub fn symbol_id(&self) -> &str {
        &self.request.symbol_id
    }

    /// Sends the order exactly once, waits for its result and finds the position. Nothing is read before it is sent. Everything that goes
    /// wrong after that is the error [`TradeOutcomeUnknown`].
    pub fn send_and_wait(self) -> impl Future<Output = Result<Fill>> + Send + 'static {
        let PreparedOrder {
            service: here,
            request,
            before,
            side,
        } = self;
        Box::pin(async move {
            let id = request.client_request_id.clone();
            let symbol_id = request.symbol_id.clone();
            let ordered = to_decimal(&request.quantity)?;
            let sent = here.account.order_send(request).await?;
            let mut waiting = Waiting {
                account: &here.account,
                lost: TradeOutcomeUnknown::new(
                    sent.operation.as_str(),
                    id,
                    sent.connection_id.as_str(),
                ),
                done: false,
            };
            let result = here
                .find_fill(sent, &before, &symbol_id, side, ordered)
                .await;
            waiting.done = true;
            // The order was sent, so every error leaves its result open.
            result.map_err(|error| match error {
                Error::TradeOutcomeUnknown(lost) => lost.into(),
                error => unknown_because(&waiting.lost, error),
            })
        })
    }
}

/// The position that a command names.
fn position_id(command: &Command) -> Option<&str> {
    let confirmed = command.confirmed_position.as_ref().map(|p| p.id.as_str());
    let ids = [Some(command.position_id.as_str()), confirmed];
    ids.into_iter().flatten().find(|id| !id.is_empty())
}

/// The positions of a symbol that are gone, smaller or turned around.
fn smaller(before: &[Position], now: &[Position], symbol_id: &str) -> Result<Vec<Position>> {
    let mut found = Vec::new();
    for old in before.iter().filter(|p| p.symbol_id == symbol_id) {
        let less = match now.iter().find(|p| p.id == old.id) {
            Some(p) => p.side != old.side || to_decimal(&p.quantity)? < to_decimal(&old.quantity)?,
            None => true,
        };
        if less {
            found.push(old.clone());
        }
    }
    Ok(found)
}

/// The trade is as unknown as before. The error says why nobody could tell.
fn unknown_because(lost: &TradeOutcomeUnknown, error: Error) -> Error {
    let mut lost = lost.clone();
    lost.status_code = error.status_code().unwrap_or(lost.status_code);
    lost.cause = Some(Arc::new(error));
    lost.into()
}

/// A trade to ask about: a [`TradeOutcomeUnknown`], or a [`SentCommand`] or [`Command`] that has no final state yet.
#[derive(Debug, Clone)]
pub struct Unresolved {
    lost: TradeOutcomeUnknown,
    last: Option<Command>,
}

impl Unresolved {
    /// Says which connection the trade was sent on. A plain [`Command`] does not know it.
    pub fn at_connection(mut self, connection_id: impl Into<String>) -> Self {
        self.lost.connection_id = connection_id.into();
        self
    }
}

impl From<&TradeOutcomeUnknown> for Unresolved {
    fn from(lost: &TradeOutcomeUnknown) -> Self {
        Unresolved {
            lost: lost.clone(),
            last: None,
        }
    }
}

impl From<&SentCommand> for Unresolved {
    fn from(sent: &SentCommand) -> Self {
        Unresolved::from(&sent.command).at_connection(sent.connection_id.as_str())
    }
}

impl From<&Command> for Unresolved {
    fn from(command: &Command) -> Self {
        let (operation, id) = (
            command.operation.as_str(),
            command.client_request_id.as_str(),
        );
        Unresolved {
            lost: TradeOutcomeUnknown::new(operation, id, ""),
            last: Some(command.clone()),
        }
    }
}

/// Middle layer: plain decimals and symbol names. Cloning is cheap.
///
/// Like the account, every method takes the connection at the moment you call it and uses it for all its steps.
#[derive(Clone)]
pub struct TradeLockerService {
    account: TradeLockerAccount,
    symbols: Arc<Mutex<HashMap<(String, u64), SymbolSlot>>>,
}

/// The symbol list of one connection, between one connect and the next connect or disconnect.
type SymbolSlot = Arc<tokio::sync::Mutex<Option<Arc<SymbolList>>>>;

struct SymbolList {
    by_name: HashMap<String, Vec<Instrument>>,
    by_any_case: HashMap<String, Vec<Instrument>>,
    by_id: HashMap<String, Instrument>,
}

impl SymbolList {
    fn new(all: Vec<Instrument>) -> Self {
        let mut list = SymbolList {
            by_name: HashMap::new(),
            by_any_case: HashMap::new(),
            by_id: HashMap::new(),
        };
        for i in all {
            let any_case = i.name.to_lowercase();
            list.by_any_case
                .entry(any_case)
                .or_default()
                .push(i.clone());
            list.by_name
                .entry(i.name.clone())
                .or_default()
                .push(i.clone());
            list.by_id.insert(i.id.clone(), i);
        }
        list
    }

    /// The exact name, else a name in any case, else the id.
    fn find(&self, name_or_id: &str) -> Result<Option<Instrument>> {
        let by_name = self.by_name.get(name_or_id);
        let by_name = by_name.or_else(|| self.by_any_case.get(&name_or_id.to_lowercase()));
        match by_name.map(Vec::as_slice) {
            None => Ok(self.by_id.get(name_or_id).cloned()),
            Some([one]) => Ok(Some(one.clone())),
            Some(many) => {
                let found: Vec<String> = many
                    .iter()
                    .map(|i| format!("{}={}", i.name, i.id))
                    .collect();
                let message = format!(
                    "SYMBOL_AMBIGUOUS: {name_or_id} can be {}; use the exact name or the id",
                    found.join(", ")
                );
                Err(ApiException::new("SYMBOL_AMBIGUOUS", message, Code::FailedPrecondition).into())
            }
        }
    }
}

impl TradeLockerService {
    /// A service on top of this account.
    pub fn new(account: TradeLockerAccount) -> Self {
        TradeLockerService {
            account,
            symbols: Arc::default(),
        }
    }

    /// The low-level account.
    pub fn account(&self) -> &TradeLockerAccount {
        &self.account
    }

    /// A copy that always uses this connection, also after another `connect`.
    pub fn at_connection(&self, connection_id: impl Into<String>) -> Self {
        TradeLockerService {
            account: self.account.at_connection(connection_id),
            symbols: self.symbols.clone(),
        }
    }

    /// A copy that stays on the connection in use now.
    pub(crate) fn here(&self) -> Self {
        TradeLockerService {
            account: self.account.here(),
            symbols: self.symbols.clone(),
        }
    }

    /// Account balance, or `None` when not available.
    pub fn balance(&self) -> impl Future<Output = Result<Option<Decimal>>> + Send + 'static {
        let summary = self.account.account_summary();
        async move { to_decimal(&summary.await?.balance) }
    }

    /// Account equity, or `None` when not available.
    pub fn equity(&self) -> impl Future<Output = Result<Option<Decimal>>> + Send + 'static {
        let summary = self.account.account_summary();
        async move { to_decimal(&summary.await?.equity) }
    }

    /// Finds an instrument of this connection by name (for example EURUSD) or id.
    ///
    /// The exact name comes first, then a name in any case, then the id. When several names fit in any case it is the error
    /// `SYMBOL_AMBIGUOUS`. The list is kept for one connection until the next connect or disconnect of it, and read once more when the
    /// symbol is not in it.
    pub fn symbol(
        &self,
        name_or_id: &str,
    ) -> impl Future<Output = Result<Instrument>> + Send + 'static {
        let here = self.here();
        let wanted = name_or_id.to_string();
        async move { here.find_symbol(&wanted).await }
    }

    async fn find_symbol(&self, wanted: &str) -> Result<Instrument> {
        let missing = || -> Error {
            let message = format!("SYMBOL_NOT_FOUND: {wanted}");
            ApiException::new("SYMBOL_NOT_FOUND", message, Code::NotFound).into()
        };
        if wanted.trim().is_empty() {
            return Err(missing());
        }
        self.account.still_the_same()?;
        let slot = {
            let mut lists = self.symbols.lock().unwrap_or_else(|e| e.into_inner());
            let id = self.account.id();
            let key = (self.account.generation(&id), id);
            let key = (key.1, key.0);
            lists.retain(|(id, generation), _| *id != key.0 || *generation == key.1);
            if lists.len() >= SYMBOL_LISTS_KEPT && !lists.contains_key(&key) {
                lists.clear();
            }
            lists.entry(key).or_default().clone()
        };
        let mut list = slot.lock().await;
        if let Some(list) = list.as_ref() {
            if let Some(found) = list.find(wanted)? {
                return Ok(found);
            }
        }
        let all = self.account.symbols().await?.instruments;
        if all.is_empty() {
            *list = None;
            return Err(missing());
        }
        let fresh = Arc::new(SymbolList::new(all));
        *list = Some(fresh.clone());
        fresh.find(wanted)?.ok_or_else(missing)
    }

    /// Bid and ask of a symbol.
    pub fn quote(&self, symbol: &str) -> impl Future<Output = Result<BidAsk>> + Send + 'static {
        let here = self.here();
        let symbol = symbol.to_string();
        async move {
            let id = here.find_symbol(&symbol).await?.id;
            let quote = here.account.quote(id).await?;
            Ok(BidAsk {
                bid: to_decimal(&quote.bid)?,
                ask: to_decimal(&quote.ask)?,
            })
        }
    }

    /// Open positions, of one symbol or (`None`) all.
    pub fn positions(
        &self,
        symbol: Option<&str>,
    ) -> impl Future<Output = Result<Vec<Position>>> + Send + 'static {
        let here = self.here();
        let symbol = symbol.map(str::to_string);
        async move {
            let id = match symbol {
                Some(symbol) => Some(here.find_symbol(&symbol).await?.id),
                None => None,
            };
            let mut positions = here.account.opened_orders().await?.positions;
            if let Some(id) = id {
                positions.retain(|p| p.symbol_id == id);
            }
            Ok(positions)
        }
    }

    /// Deals between two unix times in milliseconds, at most 31 days apart and at most 1000 deals. `has_more` means there are more.
    /// TradeLocker usually returns only the current session of the broker: look at `coverage`.
    pub fn history(
        &self,
        from_ms: i64,
        to_ms: i64,
    ) -> impl Future<Output = Result<HistoryReply>> + Send + 'static {
        let request = HistoryRequest {
            from_ms,
            to_ms,
            limit: 1000,
        };
        self.account.history(request)
    }

    /// Price bars between two unix times in milliseconds, at most 31 days apart and at most 1000 bars. `has_more` means there are more.
    /// Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1.
    pub fn bars(
        &self,
        symbol: &str,
        period: &str,
        from_ms: i64,
        to_ms: i64,
    ) -> impl Future<Output = Result<BarsReply>> + Send + 'static {
        let here = self.here();
        let (symbol, period) = (symbol.to_string(), period.to_string());
        async move {
            let symbol_id = here.find_symbol(&symbol).await?.id;
            let request = BarsRequest {
                symbol_id,
                period,
                from_ms,
                to_ms,
                limit: 1000,
            };
            here.account.bars(request).await
        }
    }

    /// Places an order. `quantity` is in UNITS, not lots. Sent exactly once, on the connection that is in use when you call it.
    ///
    /// The answer can say `SUBMITTED` without a position id (TradeLocker always does). Use
    /// [`wait_for_result`](Self::wait_for_result), or [`order_and_wait`](Self::order_and_wait) for a market order.
    pub fn order(
        &self,
        symbol: &str,
        side: Side,
        order_type: OrderType,
        quantity: impl Into<Decimal>,
        options: OrderOptions,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let here = self.here();
        let request = prepare(side, order_type, quantity.into(), options);
        let symbol = symbol.to_string();
        async move {
            let request = request?;
            let found = here.find_symbol(&symbol).await;
            here.send(request, found).await
        }
    }

    async fn send(
        &self,
        mut request: PlaceOrderRequest,
        symbol: Result<Instrument>,
    ) -> Result<SentCommand> {
        // Every error of a trade names its request id, also when the symbol could not be read.
        request.symbol_id = symbol.map_err(|e| e.about(&request.client_request_id))?.id;
        self.account.order_send(request).await
    }

    /// Places a market order, waits for its result and finds the position.
    ///
    /// The order is sent exactly once. Everything after that only reads, and everything that goes wrong after it (also closing the account)
    /// is the error [`TradeOutcomeUnknown`] with the request id. When you drop the future after the order was sent, the trade is in
    /// [`take_dropped_trades`](TradeLockerAccount::take_dropped_trades). `options.price` must be `None`.
    ///
    /// A position is this order's only when the command names it. A netting account can add the order to an older position, or close one:
    /// look at [`Fill::existed_before`], [`Fill::filled`] and [`Fill::older_changed`].
    ///
    /// It reads the symbol and the positions before it sends. When you may still want to stop in that time, use
    /// [`prepare_order`](Self::prepare_order).
    pub fn order_and_wait(
        &self,
        symbol: &str,
        side: Side,
        quantity: impl Into<Decimal>,
        options: OrderOptions,
    ) -> impl Future<Output = Result<Fill>> + Send + 'static {
        let prepared = self.prepare_order(symbol, side, quantity, options);
        // On the heap, so that the future of the caller stays small.
        Box::pin(async move { prepared.await?.send_and_wait().await })
    }

    /// Reads everything a market order needs, and sends nothing. [`PreparedOrder::send_and_wait`] then sends it at once. Until then you can
    /// drop it, and nothing has happened.
    pub fn prepare_order(
        &self,
        symbol: &str,
        side: Side,
        quantity: impl Into<Decimal>,
        options: OrderOptions,
    ) -> impl Future<Output = Result<PreparedOrder>> + Send + 'static {
        let here = self.here();
        let request = prepare(side, OrderType::Market, quantity.into(), options);
        let symbol = symbol.to_string();
        Box::pin(async move {
            let mut request = request?;
            let found = here.find_symbol(&symbol).await;
            let id = request.client_request_id.clone();
            request.symbol_id = found.map_err(|e| e.about(&id))?.id;
            let before = here.positions(None).await.map_err(|e| e.about(&id))?;
            Ok(PreparedOrder {
                service: here,
                request,
                before,
                side,
            })
        })
    }
    async fn find_fill(
        &self,
        sent: SentCommand,
        before: &[Position],
        symbol_id: &str,
        side: Side,
        ordered: Option<Decimal>,
    ) -> Result<Fill> {
        let command = self.wait_for_result(&sent).await?;
        // Every answer of this command can name its position.
        let id = [&command, &sent].into_iter().find_map(|c| position_id(c));
        let found = self
            .find_position(&command, id, before, symbol_id, side)
            .await?;
        Fill::new(command, found, before, side, ordered)
    }

    /// The position of a market order: only the one that the command names. Another trade can have the same symbol, side and size.
    async fn find_position(
        &self,
        command: &Command,
        id: Option<&str>,
        before: &[Position],
        symbol_id: &str,
        side: Side,
    ) -> Result<Found> {
        if matches!(
            command.state(),
            CommandState::Rejected | CommandState::ExpiredBeforeDispatch
        ) {
            return Ok(Found::default());
        }
        let is_changed = |p: &Position| match before.iter().find(|b| b.id == p.id) {
            Some(b) => p.symbol_id == symbol_id && (b.quantity != p.quantity || b.side != p.side),
            None => p.symbol_id == symbol_id && p.side == side.as_str(),
        };
        let mut found = Found::default();
        // The list can be a moment behind the command.
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            match self.positions(None).await {
                Ok(now) => {
                    found.own = now.iter().find(|p| Some(p.id.as_str()) == id).cloned();
                    found.older_changed = smaller(before, &now, symbol_id)?;
                    found.candidates = match id {
                        Some(_) => Vec::new(),
                        None => now.into_iter().filter(is_changed).collect(),
                    };
                    let seen = !found.candidates.is_empty() || !found.older_changed.is_empty();
                    if found.own.is_some() || (id.is_none() && seen) {
                        return Ok(found);
                    }
                }
                Err(e) if e.is_passing() => {}
                Err(e) => return Err(e),
            }
            if Instant::now() >= end {
                return Ok(found);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Asks until the command has a final state, for at most 45 seconds. Only reads; it never sends a trade.
    ///
    /// Final are `COMPLETED` (the processing finished; it does not say that everything was filled), `REJECTED` and
    /// `EXPIRED_BEFORE_DISPATCH`. A waiting limit or stop order stays `SUBMITTED`, so for those it stops as soon as there is an order id.
    /// When the time is over it returns the last answer, whatever its state: then nobody knows yet.
    pub fn wait_for_result(
        &self,
        trade: impl Into<Unresolved>,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        self.wait_for_result_with(trade, WAIT_FOR_RESULT)
    }

    /// [`wait_for_result`](Self::wait_for_result) with a time limit of your own.
    pub fn wait_for_result_with(
        &self,
        trade: impl Into<Unresolved>,
        timeout: Duration,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let trade = trade.into();
        let lost = trade.lost.clone();
        let waiting = self.waiting(trade, timeout);
        async move { waiting.await?.ok_or_else(|| lost.into()) }
    }

    /// Asks what became of a trade whose answer was lost, or of a command without a final state, for at most 45 seconds.
    /// It only reads; it never sends the trade again.
    ///
    /// It asks the connection the trade was sent on, also after another `connect`. `None` means that this connection has no record of
    /// the trade. That alone does not prove that nothing happened: check the positions too. A state that is not final
    /// (see [`wait_for_result`](Self::wait_for_result)) is neither success nor failure. When the service cannot be reached in time, refuses
    /// the question, or the account is closed, it returns [`TradeOutcomeUnknown`] again, with the reason as its cause: the question failed,
    /// not the trade.
    ///
    /// A plain [`Command`] does not know its connection. When its request id was used on several connections, you get the error
    /// `AMBIGUOUS_REQUEST_ID`: say which one with [`Unresolved::at_connection`].
    pub fn resolve_outcome(
        &self,
        trade: impl Into<Unresolved>,
    ) -> impl Future<Output = Result<Option<SentCommand>>> + Send + 'static {
        self.waiting(trade.into(), WAIT_FOR_RESULT)
    }

    /// [`resolve_outcome`](Self::resolve_outcome) with a time limit of your own.
    pub fn resolve_outcome_with(
        &self,
        trade: impl Into<Unresolved>,
        timeout: Duration,
    ) -> impl Future<Output = Result<Option<SentCommand>>> + Send + 'static {
        self.waiting(trade.into(), timeout)
    }

    fn waiting(
        &self,
        trade: Unresolved,
        timeout: Duration,
    ) -> impl Future<Output = Result<Option<SentCommand>>> + Send + 'static {
        let Unresolved { mut lost, last } = trade;
        lost.connection_id = canonical(&lost.connection_id);
        let (operation, id) = (lost.operation.as_str(), lost.client_request_id.as_str());
        let place = match self.account.where_sent(operation, id, &lost.connection_id) {
            Where::At(account, resting) => Some((*account, resting)),
            Where::Unknown if lost.connection_id.is_empty() => Some((self.account.here(), false)),
            Where::Unknown => {
                let account = self.account.at_connection(lost.connection_id.as_str());
                Some((account, false))
            }
            Where::Ambiguous => None,
        };
        if let (Some((account, _)), "") = (&place, lost.connection_id.as_str()) {
            lost.connection_id = account.id();
        }
        async move {
            let Some((account, resting)) = place else {
                let text = "AMBIGUOUS_REQUEST_ID: this request id was used on several connections; say which one";
                let code = Code::FailedPrecondition;
                let error = Error::from(ApiException::new("AMBIGUOUS_REQUEST_ID", text, code));
                return Err(error.about(&lost.client_request_id));
            };
            let connection_id = lost.connection_id.clone();
            let asked = ask(account, lost, resting, last, timeout.min(LONGEST_WAIT)).await?;
            Ok(asked.map(|command| SentCommand {
                connection_id,
                command,
            }))
        }
    }
}

/// Asks until there is a final state or the time is over.
async fn ask(
    account: TradeLockerAccount,
    lost: TradeOutcomeUnknown,
    resting: bool,
    mut last: Option<Command>,
    timeout: Duration,
) -> Result<Option<Command>> {
    let (operation, id) = (lost.operation.as_str(), lost.client_request_id.as_str());
    if tokio::runtime::Handle::try_current().is_err() {
        return Err(Error::NoRuntime);
    }
    let start = Instant::now();
    let mut pause = Duration::from_millis(250);
    let mut missing_since = None;
    loop {
        if let Some(command) = &last {
            if is_final(command) || (resting && is_waiting_at_the_broker(command)) {
                return Ok(last);
            }
        }
        let left = timeout.saturating_sub(start.elapsed());
        let ask = account.get_command(operation, id);
        match tokio::time::timeout(left, ask).await {
            Ok(Ok(command)) => {
                missing_since = None;
                last = Some(command);
            }
            Ok(Err(e)) if is_missing(&e) => {
                let since = *missing_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= NO_RECORD_AFTER.min(timeout) {
                    return Ok(last);
                }
            }
            Ok(Err(e)) if e.is_passing() => {}
            Ok(Err(e @ (Error::InvalidArgument(_) | Error::NoRuntime))) => return Err(e),
            // The question was refused, or the account is closed. That says nothing about the trade.
            Ok(Err(e)) => return Err(unknown_because(&lost, e)),
            Err(_) => {}
        }
        if start.elapsed() + pause >= timeout {
            let finished = last.as_ref().is_some_and(is_final);
            let known = last.is_some() || missing_since.is_some();
            return if finished || known {
                Ok(last)
            } else {
                Err(lost.into())
            };
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(1));
    }
}

/// Remembers a sent order when nobody waits for its result any more.
struct Waiting<'a> {
    account: &'a TradeLockerAccount,
    lost: TradeOutcomeUnknown,
    done: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if !self.done {
            let mut lost = self.lost.clone();
            lost.status_code = Code::Cancelled;
            self.account.remember_dropped(lost);
        }
    }
}

impl fmt::Debug for TradeLockerService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TradeLockerService")
            .field(&self.account)
            .finish()
    }
}

/// Checks an order before anything is read or sent, and gives it a request id.
fn prepare(
    side: Side,
    order_type: OrderType,
    quantity: Decimal,
    options: OrderOptions,
) -> Result<PlaceOrderRequest> {
    let wrong = |text: &str| Err(Error::InvalidArgument(text.into()));
    let is_market = order_type == OrderType::Market;
    if is_market && options.price.is_some() {
        return wrong("a market order has no price");
    }
    if !is_market && options.price.is_none() {
        return wrong("price is required for limit and stop orders");
    }
    if options.client_request_id.as_deref() == Some("") {
        return wrong("client_request_id must not be empty");
    }
    let mut request = PlaceOrderRequest {
        client_request_id: options.client_request_id.unwrap_or_default(),
        symbol_id: String::new(),
        side: side.to_string(),
        r#type: order_type.to_string(),
        quantity: Some(dec(quantity)),
        price: options.price.map(dec),
        stop_loss: options.stop_loss.map(dec),
        take_profit: options.take_profit.map(dec),
    };
    above_zero("quantity", request.quantity.as_ref())?;
    above_zero("price", request.price.as_ref())?;
    above_zero("stop loss", request.stop_loss.as_ref())?;
    above_zero("take profit", request.take_profit.as_ref())?;
    request_id(&mut request.client_request_id)?;
    Ok(request)
}

pub(crate) fn is_final(command: &Command) -> bool {
    matches!(
        command.state(),
        CommandState::Completed | CommandState::Rejected | CommandState::ExpiredBeforeDispatch
    )
}

/// A limit or stop order the broker has accepted.
fn is_waiting_at_the_broker(command: &Command) -> bool {
    command.state() == CommandState::Submitted && !command.order_id.is_empty()
}

/// The connection has no record of the command. Any other "not found" is something else.
fn is_missing(error: &Error) -> bool {
    matches!(error, Error::Api(e) if e.status_code == Code::NotFound && e.message.starts_with("Command not found"))
}
