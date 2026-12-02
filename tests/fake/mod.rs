//! An in-process fake of the TradeLocker service. No test talks to the network.
#![allow(clippy::result_large_err)]

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use tokio::sync::Notify;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::Stream;
use tonic::codegen::http;
use tonic::{Code, Request, Response, Status};

use crate::pb::*;
use crate::server::account_helper_server::{AccountHelper, AccountHelperServer};
use crate::server::authentication_server::{Authentication, AuthenticationServer};
use crate::server::capabilities_server::{Capabilities, CapabilitiesServer};
use crate::server::connection_server::{Connection, ConnectionServer};
use crate::server::market_info_server::{MarketInfo, MarketInfoServer};
use crate::server::quote_history_server::{QuoteHistory, QuoteHistoryServer};
use crate::server::subscription_service_server::{SubscriptionService, SubscriptionServiceServer};
use crate::server::trading_helper_server::{TradingHelper, TradingHelperServer};

type Reply<T> = Result<Response<T>, Status>;
type Events = Pin<Box<dyn Stream<Item = Result<StreamEvent, Status>> + Send>>;

/// What the fake service saw and how it should answer.
pub struct State {
    calls: HashMap<String, u32>,
    metadata: HashMap<String, http::HeaderMap>,
    requests: HashMap<String, Box<dyn Any + Send>>,
    pub fail_reads: u32,
    pub fail_streams: u32,
    pub end_streams: u32,
    pub stream_failures: VecDeque<(Code, &'static str)>,
    pub silent_streams: u32,
    pub fail_all: Option<Code>,
    pub connect_failures: u32,
    pub connect_refusals: u32,
    /// The next Connect takes effect at once, and answers after this.
    pub connect_delay: Duration,
    /// The next Connect loses its answer, and takes effect this long after that.
    pub opens_late: Option<Duration>,
    /// "connect" for every Connect that came to its end, "disconnect" for every Disconnect that began.
    pub order: Vec<&'static str>,
    pub connection_in_use: bool,
    pub disconnect_delay: Duration,
    /// Events the next stream sends at once: for OnQuotes pairs of symbol and bid, for OnAccount a number.
    pub quote_burst: Vec<(&'static str, &'static str)>,
    pub account_burst: u64,
    /// Quotes that follow the burst a little later.
    pub quote_rounds: Vec<(&'static str, &'static str)>,
    pub positions_delay: Duration,
    /// Holds OpenedOrders, Symbols and GetCommand until it is notified.
    pub hold_reads: HashMap<&'static str, Arc<Notify>>,
    /// What the next trades do, one per trade. Without one a trade is not held.
    pub hold_trades: VecDeque<Hold>,
    /// States of the next trades, one per trade; then `trade_state`.
    pub trade_states: VecDeque<CommandState>,
    pub no_connection: bool,
    /// The id a trial connection gets whatever was asked for.
    pub own_connection_id: Option<&'static str>,
    pub trade_failure: Option<Code>,
    pub trade_detail: &'static str,
    /// Failures of the next trades, one per trade.
    pub trade_script: VecDeque<Option<(Code, &'static str)>>,
    pub trade_delay: Duration,
    /// A PositionModify keeps the account busy for this long, also when its caller goes away. A close waits behind it, and is refused when
    /// its connection is closed by then.
    pub modify_is_busy: Duration,
    busy_until: Option<tokio::time::Instant>,
    pub trade_state: CommandState,
    pub trade_position_id: &'static str,
    /// States of the next GetCommand answers; then `command_state`.
    pub command_states: VecDeque<CommandState>,
    pub command_state: CommandState,
    pub command_position_id: &'static str,
    /// The position that a command confirms.
    pub confirmed_position: Option<Position>,
    pub command_missing: u32,
    pub command_missing_reason: &'static str,
    pub command_failures: VecDeque<(Code, &'static str)>,
    /// Account id and its symbols: id and name.
    pub symbols: HashMap<String, Vec<(&'static str, &'static str)>>,
    pub symbols_delay: Duration,
    pub summary_failure: Option<(Code, &'static str)>,
    pub positions: Vec<Position>,
    /// A close takes its position away, also when its answer is lost.
    pub close_works: bool,
    /// Positions that appear, change or (with the quantity 0) go away when an order is sent.
    pub new_positions: Vec<Position>,
    /// Connections that Disconnect got through to, and ones it answers are gone.
    pub closed: Vec<String>,
    pub gone: Vec<String>,
    accounts: HashMap<String, String>,
    trades: HashMap<String, String>,
}

/// Where a trade waits until it is notified.
#[derive(Clone)]
pub enum Hold {
    Nowhere,
    /// It has arrived, and nothing has happened.
    AtTheServer(Arc<Notify>),
    /// It is done, and the answer has not left.
    AnswerOnItsWay(Arc<Notify>),
}

pub fn position(id: &str, symbol_id: &str, side: &str, quantity: &str) -> Position {
    Position {
        id: id.into(),
        symbol_id: symbol_id.into(),
        side: side.into(),
        quantity: decimal(quantity),
        price: decimal("1.1"),
        ..Default::default()
    }
}

impl State {
    pub fn count(&self, method: &str) -> u32 {
        self.calls.get(method).copied().unwrap_or(0)
    }

    pub fn calls(&self) -> HashMap<String, u32> {
        self.calls.clone()
    }

    pub fn forget_calls(&mut self) {
        self.calls.clear();
    }

    /// A header of the last call of this method.
    pub fn header(&self, method: &str, name: &str) -> Option<String> {
        let value = self.metadata[method].get(name)?;
        Some(value.to_str().unwrap().to_string())
    }

    /// How often the last call of this method carried this header.
    pub fn header_count(&self, method: &str, name: &str) -> usize {
        self.metadata[method].get_all(name).iter().count()
    }

    /// The last request of this method.
    pub fn request<T: Clone + 'static>(&self, method: &str) -> T {
        self.requests[method].downcast_ref::<T>().unwrap().clone()
    }
}

#[derive(Clone)]
pub struct Fake {
    state: Arc<Mutex<State>>,
    pub started: Arc<Notify>,
}

impl Fake {
    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn note<T: Any + Send>(&self, method: &str, request: Request<T>) {
        let (metadata, _, message) = request.into_parts();
        let mut s = self.state();
        *s.calls.entry(method.to_string()).or_default() += 1;
        s.metadata
            .insert(method.to_string(), metadata.into_headers());
        s.requests.insert(method.to_string(), Box::new(message));
    }

    fn saw<T: Any + Send + Clone>(&self, method: &str, request: Request<T>) -> Result<T, Status> {
        let message = request.get_ref().clone();
        self.note(method, request);
        match self.state().fail_all {
            Some(code) => Err(Status::new(code, "SERVICE_STARTING: wait")),
            None => Ok(message),
        }
    }

    async fn held(&self, method: &'static str) {
        let hold = self.state().hold_reads.get(method).cloned();
        if let Some(hold) = hold {
            self.started.notify_one();
            hold.notified().await;
        }
    }

    async fn trade<T: Any + Send>(
        &self,
        operation: &str,
        id: String,
        request: Request<T>,
    ) -> Reply<Command> {
        let hold = self.state().hold_trades.pop_front();
        let answer = self.execute(operation, id, request, &hold).await;
        if let Some(Hold::AnswerOnItsWay(hold)) = hold {
            self.started.notify_one();
            hold.notified().await;
        }
        answer
    }

    async fn execute<T: Any + Send>(
        &self,
        operation: &str,
        id: String,
        request: Request<T>,
        hold: &Option<Hold>,
    ) -> Reply<Command> {
        let connection = connection(&request);
        let body: &dyn Any = request.get_ref();
        let closing = body.downcast_ref::<ClosePositionRequest>();
        let closing = closing.map(|r| r.position_id.clone());
        self.note(operation, request);
        if !matches!(hold, Some(Hold::AnswerOnItsWay(_) | Hold::Nowhere)) {
            self.started.notify_one();
        }
        if let Some(Hold::AtTheServer(hold)) = hold {
            hold.notified().await;
        }
        let delay = self.state().trade_delay;
        if operation == "PositionModify" {
            let mut s = self.state();
            s.busy_until = Some(tokio::time::Instant::now() + s.modify_is_busy);
        }
        tokio::time::sleep(delay).await;
        let busy = self.state().busy_until;
        if let Some(until) = busy {
            tokio::time::sleep_until(until).await;
            let mut s = self.state();
            if operation == "PositionClose" {
                if s.closed.contains(&connection) {
                    return Err(Status::not_found("TERMINAL_INSTANCE_NOT_FOUND: gone"));
                }
                s.order.push("close");
            }
        }
        let mut s = self.state();
        s.trades.insert(format!("{operation}:{id}"), connection);
        let failure = s.trade_script.pop_front().flatten();
        let refused = failure.is_some_and(|(code, _)| code == Code::FailedPrecondition);
        if let (Some(id), true, false) = (closing, s.close_works, refused) {
            s.positions.retain(|p| p.id != id);
        }
        if let Some((code, detail)) = failure {
            return Err(Status::new(code, detail));
        }
        if let Some(code) = s.trade_failure {
            return Err(Status::new(code, s.trade_detail));
        }
        if operation == "OrderSend" {
            for new in std::mem::take(&mut s.new_positions) {
                s.positions.retain(|p| p.id != new.id);
                if new.quantity.as_ref().is_some_and(|q| q.value != "0") {
                    s.positions.push(new);
                }
            }
        }
        let state = s.trade_states.pop_front().unwrap_or(s.trade_state);
        Ok(Response::new(Command {
            client_request_id: id,
            operation: operation.into(),
            state: state.into(),
            position_id: s.trade_position_id.into(),
            confirmed_position: s.confirmed_position.clone(),
            order_id: "o9".into(),
            ..Default::default()
        }))
    }

    fn stream_state(&self) -> Result<bool, Status> {
        let mut s = self.state();
        if let Some((code, detail)) = s.stream_failures.pop_front() {
            return Err(Status::new(code, detail));
        }
        let silent = s.silent_streams > 0;
        s.silent_streams = s.silent_streams.saturating_sub(1);
        Ok(silent)
    }
}

/// The connection id in the spelling of the service: lower case with dashes.
fn connection<T>(request: &Request<T>) -> String {
    let id = request.metadata().get("id");
    let id = id.map_or(String::new(), |id| id.to_str().unwrap().to_string());
    let hex = id.replace('-', "").to_ascii_lowercase();
    if hex.len() != 32 {
        return id;
    }
    let parts = [
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..],
    ];
    parts.join("-")
}

fn decimal(text: &str) -> Option<DecimalValue> {
    Some(DecimalValue { value: text.into() })
}

#[tonic::async_trait]
impl Authentication for Fake {
    async fn authenticate(&self, r: Request<AuthenticationRequest>) -> Reply<AuthenticationReply> {
        self.saw("Authenticate", r)?;
        Ok(Response::new(AuthenticationReply {
            grant_id: "grant-1".into(),
            accounts: ["42", "43"]
                .map(|id| ProviderAccount {
                    account_id: id.into(),
                    account_number: format!("10{id}"),
                    currency: "USD".into(),
                    ..Default::default()
                })
                .into(),
        }))
    }
}

#[tonic::async_trait]
impl Connection for Fake {
    async fn connect(&self, r: Request<ConnectRequest>) -> Reply<ConnectionReply> {
        let asked = connection(&r);
        let request = self.saw("Connect", r)?;
        if request.grant_id != "grant-1" {
            return Err(Status::not_found("GRANT_NOT_FOUND: sign in again"));
        }
        let delay = std::mem::take(&mut self.state().connect_delay);
        if !delay.is_zero() {
            let id = asked.clone();
            let account = request.account_id.clone();
            self.state().accounts.insert(id, account);
            self.started.notify_one();
            tokio::time::sleep(delay).await;
        }
        self.state().order.push("connect");
        let late = self.state().opens_late.take();
        if let Some(late) = late {
            self.state().gone.push(asked.clone());
            let fake = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(late).await;
                fake.state().gone.retain(|id| *id != asked);
            });
            return Err(Status::unavailable("the answer was lost"));
        }
        let mut s = self.state();
        if s.connection_in_use {
            return Err(Status::already_exists("CONNECTION_ID_IN_USE: another"));
        }
        if s.connect_refusals > 0 {
            s.connect_refusals -= 1;
            return Err(Status::resource_exhausted("AUTHORITY_BUSY: wait"));
        }
        let id = s.own_connection_id.unwrap_or(&asked).to_string();
        s.accounts.insert(id.clone(), request.account_id.clone());
        if s.connect_failures > 0 {
            s.connect_failures -= 1;
            return Err(Status::unavailable("the answer was lost"));
        }
        let data = ConnectionData {
            id,
            account_id: request.account_id,
            environment: "demo".into(),
            ..Default::default()
        };
        Ok(Response::new(ConnectionReply {
            data: (!s.no_connection).then_some(data),
        }))
    }

    async fn connect_by_token(&self, r: Request<Empty>) -> Reply<ConnectionReply> {
        let id = connection(&r);
        self.saw("ConnectByToken", r)?;
        let account_id = self.state().accounts.get(&id).cloned();
        let data = ConnectionData {
            id,
            account_id: account_id.unwrap_or_default(),
            ..Default::default()
        };
        Ok(Response::new(ConnectionReply { data: Some(data) }))
    }

    async fn reconnect(&self, r: Request<ReconnectRequest>) -> Reply<ReconnectReply> {
        let id = connection(&r);
        let request = self.saw("Reconnect", r)?;
        let account_id = self.state().accounts.get(&id).cloned();
        let data = ReconnectData {
            id,
            account_id: account_id.unwrap_or_default(),
            link_was_recreated: request.force_reconnection(),
            ..Default::default()
        };
        Ok(Response::new(ReconnectReply { data: Some(data) }))
    }

    async fn disconnect(&self, r: Request<Empty>) -> Reply<Empty> {
        let id = connection(&r);
        self.saw("Disconnect", r)?;
        self.state().order.push("disconnect");
        self.started.notify_one();
        let delay = self.state().disconnect_delay;
        tokio::time::sleep(delay).await;
        self.state().closed.push(id.clone());
        if self.state().gone.contains(&id) {
            return Err(Status::not_found("TERMINAL_INSTANCE_NOT_FOUND: gone"));
        }
        Ok(Response::new(Empty {}))
    }
}

#[tonic::async_trait]
impl AccountHelper for Fake {
    async fn account_summary(&self, r: Request<Empty>) -> Reply<AccountSummaryReply> {
        let id = connection(&r);
        self.saw("AccountSummary", r)?;
        let s = self.state();
        if let Some((code, detail)) = s.summary_failure {
            return Err(Status::new(code, detail));
        }
        Ok(Response::new(AccountSummaryReply {
            account_id: s.accounts.get(&id).cloned().unwrap_or_default(),
            currency: "USD".into(),
            balance: decimal("10000.12345678"),
            ..Default::default()
        }))
    }

    async fn opened_orders(&self, r: Request<Empty>) -> Reply<Snapshot> {
        self.saw("OpenedOrders", r)?;
        self.held("OpenedOrders").await;
        let delay = self.state().positions_delay;
        tokio::time::sleep(delay).await;
        Ok(Response::new(Snapshot {
            positions: self.state().positions.clone(),
            ..Default::default()
        }))
    }

    async fn history(&self, r: Request<HistoryRequest>) -> Reply<HistoryReply> {
        self.saw("History", r)?;
        let deal = Deal {
            id: "d1".into(),
            ..Default::default()
        };
        Ok(Response::new(HistoryReply {
            deals: vec![deal],
            ..Default::default()
        }))
    }

    async fn journal(&self, r: Request<Empty>) -> Reply<JournalReply> {
        self.saw("Journal", r)?;
        let entry = JournalEntry {
            kind: "connection".into(),
            ..Default::default()
        };
        Ok(Response::new(JournalReply {
            entries: vec![entry],
        }))
    }
}

#[tonic::async_trait]
impl MarketInfo for Fake {
    async fn symbols(&self, r: Request<Empty>) -> Reply<InstrumentsReply> {
        let id = connection(&r);
        self.saw("Symbols", r)?;
        self.held("Symbols").await;
        let delay = self.state().symbols_delay;
        tokio::time::sleep(delay).await;
        let mut s = self.state();
        if s.fail_reads > 0 {
            s.fail_reads -= 1;
            return Err(Status::unavailable("SERVICE_STARTING: wait"));
        }
        let account = s.accounts.get(&id).cloned().unwrap_or("42".into());
        let symbols = s.symbols.get(&account).cloned().unwrap_or_default();
        let instrument = |(id, name): (&str, &str)| Instrument {
            id: id.into(),
            name: name.into(),
            min_quantity: decimal("1000"),
            ..Default::default()
        };
        Ok(Response::new(InstrumentsReply {
            instruments: symbols.into_iter().map(instrument).collect(),
        }))
    }

    async fn symbol_info(&self, r: Request<SymbolRequest>) -> Reply<Instrument> {
        let request = self.saw("SymbolInfo", r)?;
        Ok(Response::new(Instrument {
            id: request.symbol_id,
            ..Default::default()
        }))
    }

    async fn quote(&self, r: Request<SymbolRequest>) -> Reply<Quote> {
        let request = self.saw("Quote", r)?;
        Ok(Response::new(Quote {
            symbol_id: request.symbol_id,
            bid: decimal("1.10001"),
            ..Default::default()
        }))
    }

    async fn required_margin(
        &self,
        r: Request<RequiredMarginRequest>,
    ) -> Reply<RequiredMarginReply> {
        self.saw("RequiredMargin", r)?;
        Ok(Response::new(RequiredMarginReply {
            currency: "USD".into(),
            margin: decimal("33.30"),
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl TradingHelper for Fake {
    async fn order_send(&self, r: Request<PlaceOrderRequest>) -> Reply<Command> {
        let id = r.get_ref().client_request_id.clone();
        self.trade("OrderSend", id, r).await
    }

    async fn order_cancel(&self, r: Request<CancelOrderRequest>) -> Reply<Command> {
        let id = r.get_ref().client_request_id.clone();
        self.trade("OrderCancel", id, r).await
    }

    async fn order_modify(&self, r: Request<ModifyOrderRequest>) -> Reply<Command> {
        let id = r.get_ref().client_request_id.clone();
        self.trade("OrderModify", id, r).await
    }

    async fn position_close(&self, r: Request<ClosePositionRequest>) -> Reply<Command> {
        let id = r.get_ref().client_request_id.clone();
        self.trade("PositionClose", id, r).await
    }

    async fn position_modify(&self, r: Request<ModifyPositionRequest>) -> Reply<Command> {
        let id = r.get_ref().client_request_id.clone();
        self.trade("PositionModify", id, r).await
    }

    async fn get_command(&self, r: Request<GetCommandRequest>) -> Reply<Command> {
        let connection = connection(&r);
        let request = self.saw("GetCommand", r)?;
        self.held("GetCommand").await;
        let mut s = self.state();
        if let Some((code, detail)) = s.command_failures.pop_front() {
            return Err(Status::new(code, detail));
        }
        let sent = format!("{}:{}", request.operation, request.client_request_id);
        if s.trades.get(&sent).is_some_and(|c| *c != connection) {
            return Err(Status::not_found("Command not found."));
        }
        if s.command_missing > 0 {
            s.command_missing -= 1;
            return Err(Status::not_found(s.command_missing_reason));
        }
        let state = s.command_states.pop_front();
        let state = state.unwrap_or(s.command_state);
        Ok(Response::new(Command {
            client_request_id: request.client_request_id,
            operation: request.operation,
            state: state.into(),
            position_id: s.command_position_id.into(),
            order_id: "o9".into(),
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl QuoteHistory for Fake {
    async fn bars(&self, r: Request<BarsRequest>) -> Reply<BarsReply> {
        self.saw("Bars", r)?;
        let bar = Bar {
            timestamp_ms: 1,
            ..Default::default()
        };
        Ok(Response::new(BarsReply {
            bars: vec![bar],
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl SubscriptionService for Fake {
    type OnQuotesStream = Events;
    type OnTradeStream = Events;
    type OnAccountStream = Events;

    async fn on_quotes(&self, r: Request<SubscribeRequest>) -> Reply<Events> {
        let request = self.saw("OnQuotes", r)?;
        let silent = self.stream_state()?;
        if silent {
            return Ok(Response::new(Box::pin(futures_util::stream::pending())));
        }
        let burst = std::mem::take(&mut self.state().quote_burst);
        if !burst.is_empty() {
            let event = |(sequence, (symbol, bid)): (usize, (&str, &str))| StreamEvent {
                sequence: sequence as u64,
                quote: Some(Quote {
                    symbol_id: symbol.into(),
                    bid: decimal(bid),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let events = |list: Vec<_>| -> Vec<_> {
                list.into_iter().enumerate().map(event).map(Ok).collect()
            };
            let later = std::mem::take(&mut self.state().quote_rounds);
            let wait = futures_util::stream::once(async {
                tokio::time::sleep(Duration::from_millis(100)).await;
            });
            let later = events(later);
            let later = wait.flat_map(move |()| tokio_stream::iter(later.clone()));
            let open = futures_util::stream::pending();
            let all = tokio_stream::iter(events(burst)).chain(later).chain(open);
            return Ok(Response::new(Box::pin(all)));
        }
        let quote = Quote {
            symbol_id: request.symbol_ids[0].clone(),
            ..Default::default()
        };
        let mut events = vec![Ok(StreamEvent {
            sequence: 1,
            kind: "quote".into(),
            quote: Some(quote),
            ..Default::default()
        })];
        let mut s = self.state();
        if s.fail_streams > 0 {
            s.fail_streams -= 1;
            events.push(Err(Status::unavailable("SERVICE_STARTING: wait")));
        } else if s.end_streams > 0 {
            s.end_streams -= 1;
        } else {
            let open = futures_util::stream::pending();
            let events = tokio_stream::iter(events).chain(open);
            return Ok(Response::new(Box::pin(events)));
        }
        Ok(Response::new(Box::pin(tokio_stream::iter(events))))
    }

    async fn on_trade(&self, r: Request<Empty>) -> Reply<Events> {
        self.saw("OnTrade", r)?;
        Err(Status::permission_denied("INSUFFICIENT_FUNDS: top up"))
    }

    async fn on_account(&self, r: Request<Empty>) -> Reply<Events> {
        let id = connection(&r);
        self.saw("OnAccount", r)?;
        self.stream_state()?;
        let burst = std::mem::take(&mut self.state().account_burst);
        if burst > 0 {
            let event = |sequence| StreamEvent {
                sequence,
                ..Default::default()
            };
            let events: Vec<_> = (1..=burst).map(event).map(Ok).collect();
            let end = Err(Status::unavailable("SERVICE_STARTING: wait"));
            let events = tokio_stream::iter(events).chain(tokio_stream::iter([end]));
            return Ok(Response::new(Box::pin(events)));
        }
        let account = AccountSummaryReply {
            account_id: self.state().accounts.get(&id).cloned().unwrap_or_default(),
            ..Default::default()
        };
        let events = futures_util::stream::unfold((1, account), |(sequence, account)| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let event = StreamEvent {
                sequence,
                kind: "account".into(),
                account: Some(account.clone()),
                ..Default::default()
            };
            Some((Ok(event), (sequence + 1, account)))
        });
        Ok(Response::new(Box::pin(events)))
    }
}

#[tonic::async_trait]
impl Capabilities for Fake {
    async fn get_capabilities(&self, r: Request<Empty>) -> Reply<CapabilitiesReply> {
        self.saw("GetCapabilities", r)?;
        Ok(Response::new(CapabilitiesReply {
            provider: "fake".into(),
            ..Default::default()
        }))
    }
}

/// A running server. Dropping it cuts every connection at once.
pub struct Server {
    runtime: Option<tokio::runtime::Runtime>,
    pub address: String,
}

impl Server {
    fn start<F, Fut>(serve: F) -> Server
    where
        F: FnOnce(tokio::net::TcpListener) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        // A runtime of its own, so that it can be stopped in the middle of a call.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let listener = {
            let _in_runtime = runtime.enter();
            tokio::net::TcpListener::from_std(listener).unwrap()
        };
        runtime.spawn(serve(listener));
        Server {
            runtime: Some(runtime),
            address,
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Starts the fake service.
pub fn start() -> (Fake, Server) {
    let fake = Fake {
        state: Arc::new(Mutex::new(State {
            calls: HashMap::new(),
            metadata: HashMap::new(),
            requests: HashMap::new(),
            fail_reads: 0,
            fail_streams: 0,
            end_streams: 0,
            stream_failures: VecDeque::new(),
            silent_streams: 0,
            fail_all: None,
            connect_failures: 0,
            connect_refusals: 0,
            connect_delay: Duration::ZERO,
            opens_late: None,
            order: Vec::new(),
            connection_in_use: false,
            disconnect_delay: Duration::ZERO,
            quote_burst: Vec::new(),
            account_burst: 0,
            quote_rounds: Vec::new(),
            positions_delay: Duration::ZERO,
            hold_reads: HashMap::new(),
            hold_trades: VecDeque::new(),
            trade_states: VecDeque::new(),
            no_connection: false,
            own_connection_id: None,
            trade_failure: None,
            trade_detail: "",
            trade_script: VecDeque::new(),
            trade_delay: Duration::ZERO,
            modify_is_busy: Duration::ZERO,
            busy_until: None,
            trade_state: CommandState::Submitted,
            trade_position_id: "p9",
            command_states: VecDeque::new(),
            command_state: CommandState::Completed,
            command_position_id: "",
            confirmed_position: None,
            command_missing: 0,
            command_missing_reason: "Command not found.",
            command_failures: VecDeque::new(),
            symbols: HashMap::from([
                ("42".into(), vec![("7", "EURUSD"), ("8", "XAUUSD")]),
                ("43".into(), vec![("41", "EURUSD"), ("7", "XAUUSD")]),
            ]),
            symbols_delay: Duration::ZERO,
            summary_failure: None,
            positions: vec![
                position("p1", "7", "buy", "1000.50"),
                position("p2", "8", "buy", "2000"),
                position("p9", "7", "buy", "3000"),
            ],
            new_positions: Vec::new(),
            close_works: false,
            closed: Vec::new(),
            gone: Vec::new(),
            accounts: HashMap::new(),
            trades: HashMap::new(),
        })),
        started: Arc::new(Notify::new()),
    };
    let router = tonic::transport::Server::builder()
        .add_service(AuthenticationServer::new(fake.clone()))
        .add_service(ConnectionServer::new(fake.clone()))
        .add_service(AccountHelperServer::new(fake.clone()))
        .add_service(MarketInfoServer::new(fake.clone()))
        .add_service(TradingHelperServer::new(fake.clone()))
        .add_service(QuoteHistoryServer::new(fake.clone()))
        .add_service(SubscriptionServiceServer::new(fake.clone()))
        .add_service(CapabilitiesServer::new(fake.clone()));
    let server = Server::start(|listener| async move {
        let incoming = TcpListenerStream::new(listener);
        let _ = router.serve_with_incoming(incoming).await;
    });
    (fake, server)
}

/// Ways to lose an answer below gRPC.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Wire {
    /// The stream is reset with REFUSED_STREAM, which many libraries answer with a silent second try.
    Refused,
    /// The stream is reset with ENHANCE_YOUR_CALM.
    Calm,
    /// The whole connection is told to go away.
    GoAway,
    /// The connection is cut after the request arrived.
    Cut,
    /// Status OK without a message.
    NoMessage,
    /// A message without a status.
    NoStatus,
    /// Bytes nobody can read.
    Garbage,
    /// An error page of a proxy.
    BadGateway,
    /// A refusal page of a proxy.
    Forbidden,
    /// A redirect. Following it would send the call again.
    Redirect,
    /// The stream is reset with INADEQUATE_SECURITY.
    Insecure,
    /// The whole connection is told to go away with ENHANCE_YOUR_CALM.
    GoAwayCalm,
    /// Answer headers that are too big to read.
    BigHeaders,
    /// A sign-in page of a proxy.
    Unauthorized,
    /// A page that is not there.
    NotFound,
}

/// A bare HTTP/2 server that loses every answer. It records the path of each request it got.
pub fn start_wire(wire: Wire) -> (Arc<Mutex<Vec<String>>>, Server) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let paths = seen.clone();
    let server = Server::start(move |listener| async move {
        while let Ok((socket, _)) = listener.accept().await {
            let paths = paths.clone();
            tokio::spawn(async move {
                let Ok(mut connection) = h2::server::handshake(socket).await else {
                    return;
                };
                while let Some(Ok((request, mut respond))) = connection.accept().await {
                    let path = request.uri().path().to_string();
                    paths.lock().unwrap().push(path);
                    match wire {
                        Wire::Refused => respond.send_reset(h2::Reason::REFUSED_STREAM),
                        Wire::Calm => respond.send_reset(h2::Reason::ENHANCE_YOUR_CALM),
                        Wire::Insecure => respond.send_reset(h2::Reason::INADEQUATE_SECURITY),
                        Wire::GoAway => connection.abrupt_shutdown(h2::Reason::NO_ERROR),
                        Wire::GoAwayCalm => {
                            connection.abrupt_shutdown(h2::Reason::ENHANCE_YOUR_CALM);
                        }
                        Wire::Cut => return,
                        _ => answer(wire, respond),
                    }
                }
            });
        }
    });
    (seen, server)
}

fn answer(wire: Wire, mut respond: h2::server::SendResponse<Bytes>) {
    let (status, content) = match wire {
        Wire::BadGateway => (502, "text/html"),
        Wire::Forbidden => (403, "text/html"),
        Wire::Unauthorized => (401, "text/html"),
        Wire::NotFound => (404, "text/html"),
        Wire::Redirect => (307, "text/html"),
        _ => (200, "application/grpc"),
    };
    let head = http::Response::builder()
        .status(status)
        .header("content-type", content)
        .header("location", "/stolen")
        .header(
            "x-big",
            "x".repeat(if wire == Wire::BigHeaders { 40_000 } else { 1 }),
        )
        .body(())
        .unwrap();
    let mut stream = respond.send_response(head, false).unwrap();
    let mut body = vec![0, 0, 0, 0, 0]; // a gRPC message: flag, length, bytes
    match wire {
        Wire::NoStatus => {}
        Wire::Garbage => body = vec![0, 0, 0, 0, 3, 0xff, 0xff, 0xff],
        _ => body.clear(),
    }
    let with_status = wire == Wire::NoMessage || wire == Wire::Garbage;
    stream.send_data(body.into(), !with_status).unwrap();
    if with_status {
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        stream.send_trailers(trailers).unwrap();
    }
}
