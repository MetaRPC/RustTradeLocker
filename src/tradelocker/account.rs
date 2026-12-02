//! Low layer: one method per call of the MetaRPC TradeLocker API.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use tonic::metadata::AsciiMetadataValue;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::helpers::channel::Checked;
use crate::helpers::error::{
    is_refusal, is_worth_resubscribing, normalise, ApiException, Error, Result, TradeOutcomeUnknown,
};
use crate::helpers::stream::{EventStream, Watcher, FIRST_WAIT, LONGEST_WAIT};
use crate::helpers::values;
use crate::proto::account_helper_client::AccountHelperClient;
use crate::proto::authentication_client::AuthenticationClient;
use crate::proto::capabilities_client::CapabilitiesClient;
use crate::proto::connection_client::ConnectionClient;
use crate::proto::market_info_client::MarketInfoClient;
use crate::proto::quote_history_client::QuoteHistoryClient;
use crate::proto::subscription_service_client::SubscriptionServiceClient;
use crate::proto::trading_helper_client::TradingHelperClient;
use crate::proto::*;

const READ_TRIES: u32 = 3;
const MAX_MESSAGE_BYTES: usize = 100 * 1024 * 1024;
const SENT_TRADES_KEPT: usize = 10_000;

/// One gRPC call as a closure over a channel and a request.
macro_rules! rpc {
    ($client:ident . $method:ident) => {
        |channel: Checked, request| async move {
            $client::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .$method(request)
                .await
        }
    };
}

/// One TradeLocker account on the MetaRPC cloud: one method per API call.
///
/// **An open connection is billed until [`disconnect`](Self::disconnect).** Dropping or closing this object, or ending the program,
/// does not stop it.
///
/// Reads are tried up to three times when the service is briefly unavailable. Trading calls are sent exactly once
/// (see [`TradeOutcomeUnknown`]).
///
/// Cloning is cheap; the clones share one state. Use an account inside one tokio runtime.
///
/// # One operation, one connection
///
/// Every method takes the connection id at the moment you call it, and stays on it, also when it retries. A later
/// [`connect`](Self::connect) never moves it. With [`at_connection`](Self::at_connection) you get a copy that always uses one connection.
///
/// # Dropping a trade
///
/// A future can be dropped at any time in Rust (`tokio::time::timeout`, `select!`, an aborted task), and then it cannot return an
/// error. So a trade whose future is dropped while it is on its way is kept in [`take_dropped_trades`](Self::take_dropped_trades)
/// with its request id. You can also choose the request id yourself before you send: see [`new_request_id`].
#[derive(Clone)]
pub struct TradeLockerAccount {
    inner: Arc<Inner>,
    /// Set on a copy that always uses one connection.
    fixed: Option<Arc<str>>,
}

struct Inner {
    api_key: String,
    api_key_value: AsciiMetadataValue,
    grpc_server: String,
    secure: bool,
    target: String,
    given_id: Option<String>,
    call_timeout: Duration,
    stream_silence: Duration,
    state: Mutex<State>,
    link: Mutex<Link>,
    closed: tokio::sync::watch::Sender<bool>,
}

/// The network channel. A new one gets a new number.
#[derive(Default)]
struct Link {
    channel: Option<Checked>,
    number: u64,
}

#[derive(Default)]
struct State {
    id: String,
    grant_id: String,
    accounts: Vec<ProviderAccount>,
    connection_ids: Vec<String>,
    /// The account and the connection id of a Connect whose answer was lost.
    unanswered: Option<(String, String)>,
    dropped: Vec<TradeOutcomeUnknown>,
    sent: VecDeque<SentTrade>,
}

/// A trade this object sent.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SentTrade {
    /// The trading call, for example `OrderSend`.
    pub operation: String,
    /// The request id that went with it.
    pub client_request_id: String,
    /// The connection it was sent on.
    pub connection_id: String,
    /// True for a limit or stop order: it can wait at the broker for long.
    pub resting: bool,
}

/// Settings of a [`TradeLockerAccount`].
#[derive(Clone, Default)]
pub struct TradeLockerAccountBuilder {
    api_key: Option<String>,
    grpc_server: Option<String>,
    id: Option<String>,
    call_timeout: Option<Duration>,
    stream_silence: Option<Duration>,
}

impl TradeLockerAccountBuilder {
    /// Your key from <https://mrpc.pro/my>. Without one the environment variable `MRPC_API_KEY` is used, and without that the trial
    /// key `TRIAL` (see [`is_trial`](TradeLockerAccount::is_trial)).
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Another endpoint, `host:port` (TLS). `http://host:port` means no TLS; only `localhost`, `127.0.0.1` and `[::1]` may use it.
    pub fn grpc_server(mut self, grpc_server: impl Into<String>) -> Self {
        self.grpc_server = Some(grpc_server.into());
        self
    }

    /// A GUID of your own, to keep the same connection id on every run. The trial ignores it.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Time limit of one ordinary call, with its retries. 30 seconds when not set.
    pub fn call_timeout(mut self, call_timeout: Duration) -> Self {
        self.call_timeout = Some(call_timeout);
        self
    }

    /// A stream without an event for this long subscribes again. 45 seconds when not set.
    pub fn stream_silence(mut self, stream_silence: Duration) -> Self {
        self.stream_silence = Some(stream_silence);
        self
    }

    /// Creates the account. No network call is made.
    pub fn build(self) -> Result<TradeLockerAccount> {
        let api_key = resolve_key(
            self.api_key.as_deref(),
            std::env::var("MRPC_API_KEY").ok().as_deref(),
        );
        let wrong_key = || invalid("The API key may only hold printable ASCII characters.");
        if !api_key.bytes().all(|b| (0x20..0x7f).contains(&b)) {
            return Err(wrong_key());
        }
        let mut api_key_value: AsciiMetadataValue = api_key.parse().map_err(|_| wrong_key())?;
        api_key_value.set_sensitive(true);
        let grpc_server = self.grpc_server.as_deref().map(str::trim);
        let grpc_server = grpc_server
            .filter(|s| !s.is_empty())
            .unwrap_or(TradeLockerAccount::DEFAULT_SERVER)
            .to_string();
        let (secure, target) = parse_server(&grpc_server)?;
        let given_id = self.id.filter(|id| !id.is_empty());
        if given_id.as_deref().is_some_and(|id| !is_guid(id)) {
            return Err(invalid("The connection id must be a GUID."));
        }
        let call_timeout = self.call_timeout.unwrap_or(Duration::from_secs(30));
        let stream_silence = self.stream_silence.unwrap_or(Duration::from_secs(45));
        if call_timeout.is_zero() || stream_silence.is_zero() {
            return Err(invalid("A time limit must be above zero."));
        }
        let state = State {
            id: given_id.clone().unwrap_or_default(),
            ..State::default()
        };
        Ok(TradeLockerAccount {
            inner: Arc::new(Inner {
                api_key,
                api_key_value,
                grpc_server,
                secure,
                target,
                given_id,
                call_timeout,
                stream_silence,
                state: Mutex::new(state),
                link: Mutex::default(),
                closed: tokio::sync::watch::Sender::new(false),
            }),
            fixed: None,
        })
    }
}

impl TradeLockerAccount {
    /// Production gRPC endpoint.
    pub const DEFAULT_SERVER: &'static str = "tl.mrpc.pro:443";

    /// An account on the production endpoint with this key. A blank key means `MRPC_API_KEY`, else `TRIAL`. No network call is made.
    pub fn new(api_key: impl Into<String>) -> Result<Self> {
        Self::builder().api_key(api_key).build()
    }

    /// An account on the production endpoint with the key from `MRPC_API_KEY`, else `TRIAL`. No network call is made.
    pub fn from_env() -> Result<Self> {
        Self::builder().build()
    }

    /// All settings.
    pub fn builder() -> TradeLockerAccountBuilder {
        TradeLockerAccountBuilder::default()
    }

    /// The MetaRPC API key in use. Keep it private.
    pub fn api_key(&self) -> &str {
        &self.inner.api_key
    }

    /// True without a key of your own. A trial connection lives about 15 minutes, there are 3 per sign-in, and the service chooses its
    /// id. Never trade unattended with it: it closes by itself while positions stay open at the broker.
    pub fn is_trial(&self) -> bool {
        self.inner.api_key.eq_ignore_ascii_case("TRIAL")
    }

    /// The gRPC endpoint.
    pub fn grpc_server(&self) -> &str {
        &self.inner.grpc_server
    }

    /// The connection id this object uses now. Empty before [`connect`](Self::connect), unless one was given to the builder.
    /// Keep it private.
    pub fn id(&self) -> String {
        match &self.fixed {
            Some(id) => id.to_string(),
            None => self.state().id.clone(),
        }
    }

    /// The connections this object opened and did not disconnect, oldest first. Each of them is billed.
    ///
    /// It also holds the id of a [`connect`](Self::connect) whose answer was lost, because that connection may be open.
    pub fn connection_ids(&self) -> Vec<String> {
        self.state().connection_ids.clone()
    }

    /// A copy that always uses this connection, also after another [`connect`](Self::connect).
    pub fn at_connection(&self, connection_id: impl Into<String>) -> Self {
        TradeLockerAccount {
            inner: self.inner.clone(),
            fixed: Some(connection_id.into().into()),
        }
    }

    /// A copy that stays on the connection in use now.
    pub(crate) fn here(&self) -> Self {
        self.at_connection(self.id())
    }

    /// The grant of the last sign-in, or an empty text. Keep it private. You can store it and use
    /// [`connect_with_grant`](Self::connect_with_grant) on the next run.
    pub fn grant_id(&self) -> String {
        self.state().grant_id.clone()
    }

    /// The broker accounts of the last sign-in. Let the user choose one.
    pub fn accounts(&self) -> Vec<ProviderAccount> {
        self.state().accounts.clone()
    }

    /// Time limit of one ordinary call.
    pub fn call_timeout(&self) -> Duration {
        self.inner.call_timeout
    }

    /// Closes the network channel and ends the streams, also those of the clones. **It does not disconnect the account, so the
    /// connection stays billed;** call [`disconnect`](Self::disconnect) for that. A call that is already on its way still finishes.
    pub fn close(&self) {
        self.inner.closed.send_replace(true);
        self.link().channel = None;
    }

    /// The trades whose futures were dropped while they were on their way. Nobody knows yet whether they were executed.
    ///
    /// Ask [`TradeLockerService::resolve_outcome`](crate::TradeLockerService::resolve_outcome) for each of them. They are kept until you take them.
    pub fn take_dropped_trades(&self) -> Vec<TradeOutcomeUnknown> {
        std::mem::take(&mut self.state().dropped)
    }

    /// The trades this object sent, oldest first (the last 10000). No request id is ever lost, whatever happened to its answer.
    pub fn sent_trades(&self) -> Vec<SentTrade> {
        self.state().sent.iter().cloned().collect()
    }

    pub(crate) fn sent_trade(&self, operation: &str, client_request_id: &str) -> Option<SentTrade> {
        let state = self.state();
        let mut newest_first = state.sent.iter().rev();
        newest_first
            .find(|t| t.operation == operation && t.client_request_id == client_request_id)
            .cloned()
    }

    // ---------------------------------------------------------------- sign-in

    /// Signs in with the TradeLocker e-mail, password and broker server. The password is sent once and not kept. Not retried.
    pub fn authenticate_with_password(
        &self,
        email: impl Into<String>,
        password: impl Into<String>,
        server: impl Into<String>,
    ) -> impl Future<Output = Result<AuthenticationReply>> + Send + 'static {
        self.authenticate(AuthenticationRequest {
            email: email.into(),
            password: password.into(),
            server: server.into(),
            ..Default::default()
        })
    }

    /// The raw sign-in call. Fills [`grant_id`](Self::grant_id) and [`accounts`](Self::accounts). Not retried.
    pub fn authenticate(
        &self,
        request: AuthenticationRequest,
    ) -> impl Future<Output = Result<AuthenticationReply>> + Send + 'static {
        let account = self.clone();
        let reply = self.once(request, None, rpc!(AuthenticationClient.authenticate));
        async move {
            let reply = reply.await?;
            account.signed_in(reply.grant_id.clone(), reply.accounts.clone());
            Ok(reply)
        }
    }

    /// Opens one account of the last sign-in and fills [`id`](Self::id). **The connection is billed until you disconnect it; the first
    /// hour is the minimum.** Not retried.
    ///
    /// Connecting again does not close the earlier connection: it stays in [`connection_ids`](Self::connection_ids). The SDK chooses a new
    /// GUID for each connection. When the answer of Connect is lost, calling this again for the same account uses the same GUID, so
    /// no second connection is opened. The trial chooses its own ids.
    pub fn connect(
        &self,
        account_id: impl Into<String>,
    ) -> impl Future<Output = Result<ConnectionData>> + Send + 'static {
        self.connect_with_grant(account_id, self.grant_id())
    }

    /// Opens one account of a grant from an earlier run. Like [`connect`](Self::connect).
    pub fn connect_with_grant(
        &self,
        account_id: impl Into<String>,
        grant_id: impl Into<String>,
    ) -> impl Future<Output = Result<ConnectionData>> + Send + 'static {
        let account = self.clone();
        let request = ConnectRequest {
            grant_id: grant_id.into(),
            account_id: account_id.into(),
        };
        async move {
            need("account id", &request.account_id)?;
            let deadline = account.deadline();
            let (id, is_new) = account.choose_connection_id(&request.account_id);
            let call = rpc!(ConnectionClient.connect);
            let grant_id = request.grant_id.clone();
            let sent = account.request(request, Some(&id))?;
            let answer = account.attempt(sent, deadline, &call).await;
            let mut state = account.state();
            let data = match answer {
                Ok(reply) => reply.data.filter(|d| !d.id.is_empty()),
                Err(failed) => {
                    if failed.is_refusal() {
                        state.unanswered = None;
                        if is_new {
                            state.forget_connection(&id);
                        }
                    }
                    return Err(failed.into_error());
                }
            };
            let Some(data) = data else {
                let none = "the answer names no connection";
                return Err(ApiException::new("INTERNAL", none, Code::Internal).into());
            };
            state.unanswered = None;
            if data.id != id && is_new {
                state.forget_connection(&id); // the trial chooses its own
            }
            state.remember_connection(&data.id);
            state.grant_id = grant_id;
            state.id = data.id.clone();
            Ok(data)
        }
    }

    /// Checks the connection named by [`id`](Self::id) without opening a new one.
    pub fn connect_by_token(
        &self,
    ) -> impl Future<Output = Result<ConnectionReply>> + Send + 'static {
        self.read(Ok(()), Empty {}, rpc!(ConnectionClient.connect_by_token))
    }

    /// Repairs the broker link of the connection; `force` rebuilds it even when it is alive. Nothing is sent to the market. Not retried.
    pub fn reconnect(
        &self,
        force: bool,
    ) -> impl Future<Output = Result<ReconnectReply>> + Send + 'static {
        let request = ReconnectRequest {
            force_reconnection: force.then_some(true),
        };
        let id = self.id();
        self.once(request, Some(id), rpc!(ConnectionClient.reconnect))
    }

    /// Closes the connection in use and ends its billing. Open positions and orders stay at the broker. Not retried.
    pub fn disconnect(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        self.disconnect_from(self.id())
    }

    /// Closes one connection, for example one of [`connection_ids`](Self::connection_ids). Not retried.
    pub fn disconnect_from(
        &self,
        connection_id: impl Into<String>,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let account = self.clone();
        let id = connection_id.into();
        let call = rpc!(ConnectionClient.disconnect);
        let answer = self.once(Empty {}, Some(id.clone()), call);
        async move {
            let answer = answer.await;
            let gone = matches!(&answer, Err(e) if e.code() == "TERMINAL_INSTANCE_NOT_FOUND");
            if answer.is_ok() || gone {
                account.state().forget_connection(&id);
            }
            answer.map(|_| ())
        }
    }

    /// Closes every connection of [`connection_ids`](Self::connection_ids). It tries all of them and returns the first error.
    pub async fn disconnect_all(&self) -> Result<()> {
        let mut result = Ok(());
        for id in self.connection_ids() {
            match self.disconnect_from(id).await {
                // A connection that is not there is what we want.
                Err(e) if e.code() != "TERMINAL_INSTANCE_NOT_FOUND" => result = result.and(Err(e)),
                _ => {}
            }
        }
        result
    }

    // ---------------------------------------------------------------- reads

    /// What this deployment supports. Needs no connection.
    pub fn get_capabilities(
        &self,
    ) -> impl Future<Output = Result<CapabilitiesReply>> + Send + 'static {
        self.read(Ok(()), Empty {}, rpc!(CapabilitiesClient.get_capabilities))
    }

    /// Balance, equity, margin and profit. A missing value means "not available", never zero.
    pub fn account_summary(
        &self,
    ) -> impl Future<Output = Result<AccountSummaryReply>> + Send + 'static {
        self.read(Ok(()), Empty {}, rpc!(AccountHelperClient.account_summary))
    }

    /// Open positions and pending orders.
    pub fn opened_orders(&self) -> impl Future<Output = Result<Snapshot>> + Send + 'static {
        self.read(Ok(()), Empty {}, rpc!(AccountHelperClient.opened_orders))
    }

    /// Deals in a time range of at most 31 days. `limit` is required, 1 to 1000. `has_more` means there are more deals.
    /// TradeLocker usually returns only the current session of the broker: look at `coverage`.
    pub fn history(
        &self,
        request: HistoryRequest,
    ) -> impl Future<Output = Result<HistoryReply>> + Send + 'static {
        self.read(Ok(()), request, rpc!(AccountHelperClient.history))
    }

    /// Recent events and commands of this connection.
    pub fn journal(&self) -> impl Future<Output = Result<JournalReply>> + Send + 'static {
        self.read(Ok(()), Empty {}, rpc!(AccountHelperClient.journal))
    }

    /// All instruments. Their ids belong to this connection: another account can have other ids.
    pub fn symbols(&self) -> impl Future<Output = Result<InstrumentsReply>> + Send + 'static {
        self.read(Ok(()), Empty {}, rpc!(MarketInfoClient.symbols))
    }

    /// One instrument.
    pub fn symbol_info(
        &self,
        symbol_id: impl Into<String>,
    ) -> impl Future<Output = Result<Instrument>> + Send + 'static {
        let request = SymbolRequest {
            symbol_id: symbol_id.into(),
        };
        let checked = need("symbol id", &request.symbol_id);
        self.read(checked, request, rpc!(MarketInfoClient.symbol_info))
    }

    /// Current bid and ask.
    pub fn quote(
        &self,
        symbol_id: impl Into<String>,
    ) -> impl Future<Output = Result<Quote>> + Send + 'static {
        let request = SymbolRequest {
            symbol_id: symbol_id.into(),
        };
        let checked = need("symbol id", &request.symbol_id);
        self.read(checked, request, rpc!(MarketInfoClient.quote))
    }

    /// Margin an order would need. TradeLocker answers `REQUIRED_MARGIN_UNSUPPORTED`.
    pub fn required_margin(
        &self,
        request: RequiredMarginRequest,
    ) -> impl Future<Output = Result<RequiredMarginReply>> + Send + 'static {
        let checked = need("symbol id", &request.symbol_id)
            .and_then(|()| check_side(&request.side))
            .and_then(|()| values::above_zero("quantity", request.quantity.as_ref()));
        self.read(checked, request, rpc!(MarketInfoClient.required_margin))
    }

    /// Price bars in a time range of at most 31 days. `limit` is required, 1 to 1000. Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1.
    pub fn bars(
        &self,
        request: BarsRequest,
    ) -> impl Future<Output = Result<BarsReply>> + Send + 'static {
        let checked = need("symbol id", &request.symbol_id);
        self.read(checked, request, rpc!(QuoteHistoryClient.bars))
    }

    /// The stored state of a trading command. Only the connection that sent the trade knows it: use
    /// [`at_connection`](Self::at_connection) for a trade of another connection.
    ///
    /// [`TradeLockerService::wait_for_result`](crate::TradeLockerService::wait_for_result) and
    /// [`TradeLockerService::resolve_outcome`](crate::TradeLockerService::resolve_outcome) ask until there is a final state.
    pub fn get_command(
        &self,
        operation: impl Into<String>,
        client_request_id: impl Into<String>,
    ) -> impl Future<Output = Result<Command>> + Send + 'static {
        let request = GetCommandRequest {
            operation: operation.into(),
            client_request_id: client_request_id.into(),
        };
        let checked = need("operation", &request.operation)
            .and_then(|()| need("client_request_id", &request.client_request_id));
        let id = request.client_request_id.clone();
        let answer = self.read(checked, request, rpc!(TradingHelperClient.get_command));
        async move { answer.await.map_err(|e| e.about(&id)) }
    }

    // ---------------------------------------------------------------- trading: sent exactly once, never replayed

    /// Places an order. Quantities are UNITS, not lots. Sent exactly once.
    pub fn order_send(
        &self,
        mut request: PlaceOrderRequest,
    ) -> impl Future<Output = Result<Command>> + Send + 'static {
        let id = check_order(&request).and_then(|()| request_id(&mut request.client_request_id));
        let resting = request.r#type != "market";
        let call = rpc!(TradingHelperClient.order_send);
        self.trade("OrderSend", id, resting, request, call)
    }

    /// Cancels a pending order. Sent exactly once.
    pub fn order_cancel(
        &self,
        mut request: CancelOrderRequest,
    ) -> impl Future<Output = Result<Command>> + Send + 'static {
        let id = need("order id", &request.order_id)
            .and_then(|()| request_id(&mut request.client_request_id));
        let call = rpc!(TradingHelperClient.order_cancel);
        self.trade("OrderCancel", id, false, request, call)
    }

    /// Changes a pending order. Sent exactly once.
    pub fn order_modify(
        &self,
        mut request: ModifyOrderRequest,
    ) -> impl Future<Output = Result<Command>> + Send + 'static {
        let id = need("order id", &request.order_id)
            .and_then(|()| values::above_zero("quantity", request.quantity.as_ref()))
            .and_then(|()| values::above_zero("price", request.price.as_ref()))
            .and_then(|()| values::above_zero("stop loss", changed(&request.stop_loss)))
            .and_then(|()| values::above_zero("take profit", changed(&request.take_profit)))
            .and_then(|()| request_id(&mut request.client_request_id));
        let call = rpc!(TradingHelperClient.order_modify);
        self.trade("OrderModify", id, false, request, call)
    }

    /// Closes a position or part of it. The quantity is required;
    /// [`TradeLockerSugar::close`](crate::TradeLockerSugar::close) can look it up. Sent exactly once.
    pub fn position_close(
        &self,
        mut request: ClosePositionRequest,
    ) -> impl Future<Output = Result<Command>> + Send + 'static {
        let id = need("position id", &request.position_id)
            .and_then(|()| given("quantity", &request.quantity))
            .and_then(|()| values::above_zero("quantity", request.quantity.as_ref()))
            .and_then(|()| request_id(&mut request.client_request_id));
        let call = rpc!(TradingHelperClient.position_close);
        self.trade("PositionClose", id, false, request, call)
    }

    /// Changes the stop loss or take profit of a position. Sent exactly once.
    pub fn position_modify(
        &self,
        mut request: ModifyPositionRequest,
    ) -> impl Future<Output = Result<Command>> + Send + 'static {
        let id = need("position id", &request.position_id)
            .and_then(|()| values::above_zero("stop loss", changed(&request.stop_loss)))
            .and_then(|()| values::above_zero("take profit", changed(&request.take_profit)))
            .and_then(|()| request_id(&mut request.client_request_id));
        let call = rpc!(TradingHelperClient.position_modify);
        self.trade("PositionModify", id, false, request, call)
    }

    // ---------------------------------------------------------------- streams

    /// Live quotes of 1 to 20 symbol ids. Nothing is sent before the first event is asked for.
    ///
    /// With no symbol, more than 20 or an empty one the stream only returns [`Error::InvalidArgument`].
    pub fn on_quotes<S: Into<String>>(
        &self,
        symbol_ids: impl IntoIterator<Item = S>,
    ) -> EventStream {
        let request = SubscribeRequest {
            symbol_ids: symbol_ids.into_iter().map(Into::into).collect(),
        };
        let refused = if !(1..=20).contains(&request.symbol_ids.len()) {
            Some(invalid("subscribe to 1 to 20 symbols"))
        } else {
            let mut ids = request.symbol_ids.iter();
            ids.find_map(|id| need("symbol id", id).err())
        };
        let call = rpc!(SubscriptionServiceClient.on_quotes);
        self.stream("OnQuotes", request, refused, call)
    }

    /// Positions and orders. Every event is the full list. The service also repeats the list when nothing changed (about ten times a
    /// second on TradeLocker, about once a second on cTrader), so compare it with the one before.
    pub fn on_trade(&self) -> EventStream {
        let call = rpc!(SubscriptionServiceClient.on_trade);
        self.stream("OnTrade", Empty {}, None, call)
    }

    /// Account figures, at least once a second.
    pub fn on_account(&self) -> EventStream {
        let call = rpc!(SubscriptionServiceClient.on_account);
        self.stream("OnAccount", Empty {}, None, call)
    }

    // ---------------------------------------------------------------- plumbing

    fn state(&self) -> MutexGuard<'_, State> {
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn link(&self) -> MutexGuard<'_, Link> {
        self.inner.link.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn deadline(&self) -> Instant {
        Instant::now() + self.inner.call_timeout
    }

    pub(crate) fn signed_in(&self, grant_id: String, accounts: Vec<ProviderAccount>) {
        let mut state = self.state();
        state.grant_id = grant_id;
        state.accounts = accounts;
    }

    /// The connection id to send with Connect, and whether it is a new one. It counts as open from now on.
    fn choose_connection_id(&self, account_id: &str) -> (String, bool) {
        let mut state = self.state();
        if let Some(id) = &self.inner.given_id {
            return (id.clone(), state.remember_connection(id));
        }
        if let Some((account, id)) = &state.unanswered {
            if account == account_id {
                return (id.clone(), true);
            }
        }
        let id = guid();
        state.unanswered = Some((account_id.to_string(), id.clone()));
        state.remember_connection(&id);
        (id, true)
    }

    fn channel(&self) -> Result<(Checked, u64)> {
        let mut link = self.link();
        if *self.inner.closed.borrow() {
            return Err(Error::Closed);
        }
        if link.channel.is_none() {
            // Made here, not in build(), so that it belongs to the runtime that uses it.
            link.channel = Some(Checked::new(self.inner.secure, &self.inner.target)?);
            link.number += 1;
        }
        match &link.channel {
            Some(channel) => Ok((channel.clone(), link.number)),
            None => Err(Error::Closed),
        }
    }

    /// The link may be dead: the next call opens a new one. Calls on the old one are not disturbed.
    fn leave_link(&self, number: u64) {
        let mut link = self.link();
        if link.number == number {
            link.channel = None;
        }
    }

    fn request<T>(&self, message: T, id: Option<&str>) -> Result<Request<T>> {
        let mut request = Request::new(message);
        let metadata = request.metadata_mut();
        metadata.insert("apikey", self.inner.api_key_value.clone());
        if let Some(id) = id.filter(|id| !id.is_empty()) {
            let wrong = |_| invalid("The connection id cannot be sent.");
            metadata.insert("id", id.parse().map_err(wrong)?);
        }
        Ok(request)
    }

    /// One attempt with a time limit.
    async fn attempt<T, R, F, Fut>(
        &self,
        mut request: Request<T>,
        deadline: Instant,
        send: &F,
    ) -> Result<R, Failed>
    where
        F: Fn(Checked, Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let (channel, number) = self.channel().map_err(Failed::Here)?;
        let too_long = || Status::deadline_exceeded("the call took too long");
        let limit = deadline.saturating_duration_since(Instant::now());
        request.set_timeout(limit);
        let status = match tokio::time::timeout(limit, send(channel, request)).await {
            Ok(Ok(response)) => return Ok(response.into_inner()),
            // The other side and tonic also watch the limit and may report it first, under another name.
            Ok(Err(s)) if s.code() == Code::Cancelled && Instant::now() >= deadline => too_long(),
            Ok(Err(status)) => normalise(status),
            Err(_) => too_long(),
        };
        if status.code() == Code::DeadlineExceeded {
            self.leave_link(number);
        }
        Err(Failed::Call(status))
    }

    fn once<T, R, F, Fut>(
        &self,
        message: T,
        id: Option<String>,
        send: F,
    ) -> impl Future<Output = Result<R>> + Send + 'static
    where
        T: Send + 'static,
        R: Send + 'static,
        F: Fn(Checked, Request<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Response<R>, Status>> + Send + 'static,
    {
        let account = self.clone();
        async move {
            let request = account.request(message, id.as_deref())?;
            let answer = account.attempt(request, account.deadline(), &send).await;
            answer.map_err(Failed::into_error)
        }
    }

    /// A call that changes nothing. It stays on the connection that is in use now.
    fn read<T, R, F, Fut>(
        &self,
        checked: Result<()>,
        message: T,
        send: F,
    ) -> impl Future<Output = Result<R>> + Send + 'static
    where
        T: Clone + Send + Sync + 'static,
        R: Send + 'static,
        F: Fn(Checked, Request<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Response<R>, Status>> + Send + 'static,
    {
        let account = self.clone();
        let id = self.id();
        async move {
            checked?;
            let deadline = account.deadline();
            let mut tries = 1;
            loop {
                let request = account.request(message.clone(), Some(&id))?;
                let failed = match account.attempt(request, deadline, &send).await {
                    Ok(reply) => return Ok(reply),
                    Err(failed) => failed,
                };
                let wait = Duration::from_millis(250) * tries;
                let in_time = Instant::now() + wait < deadline;
                if tries >= READ_TRIES || !in_time || !failed.is_unavailable() {
                    return Err(failed.into_error());
                }
                tokio::time::sleep(wait).await;
                tries += 1;
            }
        }
    }

    /// Sends a trade on the connection that is in use now. One attempt only: a lost answer may mean an executed trade.
    fn trade<T, F, Fut>(
        &self,
        operation: &'static str,
        client_request_id: Result<String>,
        resting: bool,
        message: T,
        send: F,
    ) -> impl Future<Output = Result<Command>> + Send + 'static
    where
        T: Send + 'static,
        F: Fn(Checked, Request<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Response<Command>, Status>> + Send + 'static,
    {
        let account = self.clone();
        let connection_id = self.id();
        async move {
            let client_request_id = client_request_id?;
            let request = account.request(message, Some(&connection_id))?;
            account.channel()?;
            let mut on_its_way = OnItsWay {
                account: &account,
                trade: SentTrade {
                    operation: operation.to_string(),
                    client_request_id,
                    connection_id,
                    resting,
                },
                answered: false,
            };
            account.state().remember_trade(&on_its_way.trade);
            // From here on the request may be on its way. Whatever goes wrong, it is never sent again.
            let answer = account.attempt(request, account.deadline(), &send).await;
            on_its_way.answered = true;
            match answer {
                Ok(command) => Ok(command),
                Err(Failed::Here(error)) => Err(error),
                Err(Failed::Call(status)) if is_refusal(&status) => {
                    let error = Error::from(ApiException::from_status(&status));
                    Err(error.about(&on_its_way.trade.client_request_id))
                }
                Err(Failed::Call(status)) => {
                    let mut lost = on_its_way.lost(status.code());
                    lost.cause = Some(Arc::new(status));
                    Err(lost.into())
                }
            }
        }
    }

    fn stream<T, F, Fut>(
        &self,
        name: &'static str,
        message: T,
        refused: Option<Error>,
        open: F,
    ) -> EventStream
    where
        T: Clone + Send + Sync + 'static,
        F: Fn(Checked, Request<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Response<Streaming<StreamEvent>>, Status>> + Send + 'static,
    {
        let watcher = Watcher::default();
        let closed = self.inner.closed.subscribe();
        let live = Live {
            name,
            account: self.here(),
            message,
            open,
            watcher: watcher.clone(),
            refused,
            source: None,
            link: None,
            wait: FIRST_WAIT,
            ended: false,
        };
        let events =
            futures_util::stream::unfold((live, closed), |(mut live, mut closed)| async move {
                if live.ended {
                    return None;
                }
                let next = tokio::select! {
                    biased;
                    _ = closed.wait_for(|closed| *closed) => Ok(None),
                    next = live.next() => next.map(Some),
                };
                live.ended = !matches!(next, Ok(Some(_)));
                next.transpose().map(|event| (event, (live, closed)))
            });
        EventStream::new(Box::pin(events.fuse()), watcher)
    }
}

impl State {
    /// Returns whether it was not known before.
    fn remember_connection(&mut self, id: &str) -> bool {
        let is_new = !self.connection_ids.iter().any(|known| known == id);
        if is_new {
            self.connection_ids.push(id.to_string());
        }
        is_new
    }

    fn forget_connection(&mut self, id: &str) {
        self.connection_ids.retain(|known| known != id);
    }

    fn remember_trade(&mut self, trade: &SentTrade) {
        if self.sent.len() >= SENT_TRADES_KEPT {
            self.sent.pop_front();
        }
        self.sent.push_back(trade.clone());
    }
}

/// Why an attempt gave no answer.
enum Failed {
    /// Nothing was sent.
    Here(Error),
    /// It was sent, or may have been.
    Call(Status),
}

impl Failed {
    fn is_refusal(&self) -> bool {
        match self {
            Failed::Here(_) => true,
            Failed::Call(status) => is_refusal(status),
        }
    }

    fn is_unavailable(&self) -> bool {
        matches!(self, Failed::Call(status) if status.code() == Code::Unavailable)
    }

    fn into_error(self) -> Error {
        match self {
            Failed::Here(error) => error,
            Failed::Call(status) => ApiException::from_status(&status).into(),
        }
    }
}

/// A subscription that is opened again when the service is briefly unavailable or ends it.
struct Live<T, F> {
    name: &'static str,
    account: TradeLockerAccount,
    message: T,
    open: F,
    watcher: Watcher,
    refused: Option<Error>,
    source: Option<Streaming<StreamEvent>>,
    /// The channel of the open subscription and its number. It must stay here: without it hyper takes the link for idle and sends no pings.
    link: Option<(Checked, u64)>,
    wait: Duration,
    ended: bool,
}

impl<T, F, Fut> Live<T, F>
where
    T: Clone,
    F: Fn(Checked, Request<T>) -> Fut,
    Fut: Future<Output = Result<Response<Streaming<StreamEvent>>, Status>>,
{
    async fn next(&mut self) -> Result<StreamEvent> {
        if let Some(error) = self.refused.take() {
            return Err(error);
        }
        loop {
            let silence = self.account.inner.stream_silence;
            let lost = match tokio::time::timeout(silence, self.step()).await {
                Ok(step) => match step? {
                    Ok(Some(event)) => {
                        self.wait = FIRST_WAIT;
                        return Ok(event);
                    }
                    // The service ends streams normally when it is updated, and expects the client to subscribe again.
                    Ok(None) => {
                        let text = "STREAM_ENDED: the service ended the stream; subscribing again";
                        ApiException::new("STREAM_ENDED", text, Code::Ok)
                    }
                    Err(status) => {
                        let status = normalise(status);
                        let lost = ApiException::from_status(&status);
                        if !is_worth_resubscribing(&status) {
                            return Err(lost.into());
                        }
                        lost
                    }
                },
                // The service sends something more often than this. The link may be dead.
                Err(_) => {
                    if let Some((_, number)) = self.link {
                        self.account.leave_link(number);
                    }
                    let text = "STREAM_SILENT: no event came for too long; subscribing again";
                    ApiException::new("STREAM_SILENT", text, Code::DeadlineExceeded)
                }
            };
            self.source = None;
            self.watcher.lost(self.name, lost);
            tokio::time::sleep(self.wait).await;
            self.wait = (self.wait * 2).min(LONGEST_WAIT);
        }
    }

    /// Opens the subscription when it is not open, and reads one event.
    async fn step(&mut self) -> Result<Result<Option<StreamEvent>, Status>> {
        if self.source.is_none() {
            let id = self.account.id();
            let request = self.account.request(self.message.clone(), Some(&id))?;
            let (channel, number) = self.account.channel()?;
            self.link = Some((channel.clone(), number));
            match (self.open)(channel, request).await {
                Ok(response) => self.source = Some(response.into_inner()),
                Err(status) => return Ok(Err(status)),
            }
        }
        match self.source.as_mut() {
            Some(source) => Ok(source.message().await),
            None => Ok(Ok(None)),
        }
    }
}

impl fmt::Debug for TradeLockerAccount {
    /// Without the key, the ids and the accounts.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TradeLockerAccount")
            .field("grpc_server", &self.inner.grpc_server)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for TradeLockerAccountBuilder {
    /// Without the key and the id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TradeLockerAccountBuilder")
            .field("grpc_server", &self.grpc_server)
            .finish_non_exhaustive()
    }
}

/// Remembers a trade whose future is dropped before the answer came.
struct OnItsWay<'a> {
    account: &'a TradeLockerAccount,
    trade: SentTrade,
    answered: bool,
}

impl OnItsWay<'_> {
    fn lost(&self, status_code: Code) -> TradeOutcomeUnknown {
        let t = &self.trade;
        let (operation, id) = (t.operation.as_str(), t.client_request_id.as_str());
        let mut lost = TradeOutcomeUnknown::new(operation, id, t.connection_id.as_str());
        lost.status_code = status_code;
        lost
    }
}

impl Drop for OnItsWay<'_> {
    fn drop(&mut self) {
        if !self.answered {
            let lost = self.lost(Code::Cancelled);
            self.account.state().dropped.push(lost);
        }
    }
}

/// A new request id. Put it into `client_request_id` when you want to know it before the trade is sent.
pub fn new_request_id() -> String {
    guid().replace('-', "")
}

/// A random (version 4) GUID.
fn guid() -> String {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("the system gives no random bytes");
    let mut number = u128::from_be_bytes(bytes);
    number = number & !(0xf000 << 64) | 0x4000 << 64;
    number = number & !(0xc000 << 48) | 0x8000 << 48;
    let hex = format!("{number:032x}");
    let parts = [
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..],
    ];
    parts.join("-")
}

fn invalid(text: &str) -> Error {
    Error::InvalidArgument(text.to_string())
}

/// Refuses an empty id.
fn need(name: &str, id: &str) -> Result<()> {
    if id.trim().is_empty() {
        return Err(invalid(&format!("the {name} is empty")));
    }
    Ok(())
}

fn given(name: &str, value: &Option<DecimalValue>) -> Result<()> {
    match value {
        Some(_) => Ok(()),
        None => Err(invalid(&format!("the {name} is missing"))),
    }
}

fn check_side(side: &str) -> Result<()> {
    match side {
        "buy" | "sell" => Ok(()),
        _ => Err(invalid("side must be buy or sell")),
    }
}

fn check_order(request: &PlaceOrderRequest) -> Result<()> {
    need("symbol id", &request.symbol_id)?;
    check_side(&request.side)?;
    match (request.r#type.as_str(), &request.price) {
        ("market", None) | ("limit" | "stop", Some(_)) => {}
        ("market", Some(_)) => return Err(invalid("a market order has no price")),
        ("limit" | "stop", None) => {
            return Err(invalid("price is required for limit and stop orders"));
        }
        _ => return Err(invalid("type must be market, limit or stop")),
    }
    given("quantity", &request.quantity)?;
    values::above_zero("quantity", request.quantity.as_ref())?;
    values::above_zero("price", request.price.as_ref())?;
    values::above_zero("stop loss", request.stop_loss.as_ref())?;
    values::above_zero("take profit", request.take_profit.as_ref())
}

/// Checks the given request id, or makes one when it is empty.
pub(crate) fn request_id(given: &mut String) -> Result<String> {
    if given.is_empty() {
        *given = new_request_id();
    }
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
    if !(8..=100).contains(&given.len()) || !given.bytes().all(allowed) {
        return Err(invalid(
            "client_request_id must be 8 to 100 characters of A-Z a-z 0-9 _ -",
        ));
    }
    Ok(given.clone())
}

fn changed(change: &Option<ProtectionChange>) -> Option<&DecimalValue> {
    match change.as_ref()?.change.as_ref()? {
        protection_change::Change::Value(value) => Some(value),
        protection_change::Change::Clear(_) => None,
    }
}

/// Argument, else environment, else TRIAL. A blank value never reaches the service.
fn resolve_key(given: Option<&str>, from_environment: Option<&str>) -> String {
    [given, from_environment]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|key| !key.is_empty())
        .unwrap_or("TRIAL")
        .to_string()
}

/// Whether to use TLS, and `host:port`.
fn parse_server(server: &str) -> Result<(bool, String)> {
    let (secure, rest) = match (
        server.strip_prefix("https://"),
        server.strip_prefix("http://"),
    ) {
        (Some(rest), _) => (true, rest),
        (_, Some(rest)) => (false, rest),
        _ => (true, server),
    };
    let target = rest.trim_end_matches('/');
    let wrong = || invalid("grpc_server must look like host:port");
    let authority: http::uri::Authority = target.parse().map_err(|_| wrong())?;
    let host = authority.host();
    if host.is_empty() || target.contains('@') {
        return Err(wrong());
    }
    let local = host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]";
    if !secure && !local {
        return Err(invalid(
            "http:// would send the key and passwords unencrypted; it is only allowed for localhost, 127.0.0.1 and [::1]",
        ));
    }
    match authority.port_u16() {
        Some(_) => Ok((secure, target.to_string())),
        None if target.len() > host.len() => Err(wrong()),
        None => Ok((
            secure,
            format!("{target}:{}", if secure { 443 } else { 80 }),
        )),
    }
}

/// `8-4-4-4-12` hex digits, or 32 of them without dashes.
fn is_guid(id: &str) -> bool {
    let hex = |s: &str, len: usize| s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit());
    let parts: Vec<&str> = id.split('-').collect();
    let sizes = [8, 4, 4, 4, 12];
    hex(id, 32) || (parts.len() == 5 && parts.iter().zip(sizes).all(|(part, len)| hex(part, len)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blank_key_never_reaches_the_service() {
        assert_eq!(resolve_key(Some("  "), None), "TRIAL");
        assert_eq!(resolve_key(None, Some(" ")), "TRIAL");
        assert_eq!(resolve_key(Some(""), Some(" from-env ")), "from-env");
        assert_eq!(resolve_key(Some(" given "), Some("from-env")), "given");
        for bad in ["a\nb", "a\tb", "k\u{e9}y"] {
            assert!(matches!(
                TradeLockerAccount::new(bad),
                Err(Error::InvalidArgument(_))
            ));
        }
    }

    #[test]
    fn the_server_address_is_checked() {
        for (given, secure, target) in [
            ("h:1", true, "h:1"),
            ("https://h", true, "h:443"),
            ("h", true, "h:443"),
            ("[::1]:7", true, "[::1]:7"),
            ("http://localhost:5/", false, "localhost:5"),
            ("http://127.0.0.1", false, "127.0.0.1:80"),
            ("http://[::1]:5", false, "[::1]:5"),
        ] {
            let expected = (secure, target.to_string());
            assert_eq!(parse_server(given).unwrap(), expected, "{given}");
        }
        for bad in [
            "",
            "https://",
            "h/path",
            "user@h:1",
            "h:",
            "h:99999",
            "h o:1",
            "ftp://h:1",
            ":1",
            "http://h:5",
            "http://127.0.0.1.example:5",
            "http://localhost.example",
            "http://tl.mrpc.pro:443",
        ] {
            assert!(parse_server(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_connection_id_must_be_a_guid() {
        assert!(is_guid("0f8fad5b-d9cb-469f-a165-70867728950e"));
        assert!(is_guid("0F8FAD5BD9CB469FA16570867728950E"));
        for bad in [
            "not-a-guid",
            "",
            "{0f8fad5b-d9cb-469f-a165-70867728950e}",
            "0f8fad5b-d9cb-469f-a165-70867728950",
            "0f8fad5bd9cb-469f-a165-70867728950e",
            "0f8fad5b-d9cb-469f-a165-7086772895\u{e9}",
        ] {
            assert!(!is_guid(bad), "{bad}");
        }
    }

    #[test]
    fn request_ids_are_checked_and_made() {
        let mut empty = String::new();
        let made = request_id(&mut empty).unwrap();
        assert_eq!((made.len(), &made), (32, &empty));
        assert_ne!(new_request_id(), new_request_id());
        let digits: Vec<char> = made.chars().collect();
        assert!(digits[12] == '4' && "89ab".contains(digits[16]), "{made}");
        assert!(is_guid(&guid()));
        for good in ["12345678", "my_request-1", &"x".repeat(100)] {
            assert_eq!(request_id(&mut good.to_string()).unwrap(), good);
        }
        for bad in [
            "short",
            "has spaces in it",
            "line\nbreak1",
            &"x".repeat(101),
        ] {
            assert!(request_id(&mut bad.to_string()).is_err(), "{bad}");
        }
    }

    #[test]
    fn sent_trades_do_not_grow_for_ever() {
        let mut state = State::default();
        for i in 0..SENT_TRADES_KEPT + 5 {
            state.remember_trade(&SentTrade {
                operation: "OrderSend".into(),
                client_request_id: i.to_string(),
                connection_id: String::new(),
                resting: false,
            });
        }
        assert_eq!(state.sent.len(), SENT_TRADES_KEPT);
        assert_eq!(state.sent[0].client_request_id, "5");
    }
}
