//! Low layer: one method per call of the MetaRPC TradeLocker API.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::io::Write;
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_util::{FutureExt, StreamExt};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch};
use tonic::metadata::AsciiMetadataValue;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::helpers::channel::Checked;
use crate::helpers::error::{
    is_refusal, is_worth_resubscribing, masked, normalise, ApiException, Error, Result,
    TradeOutcomeUnknown,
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
const SENT_TRADES_KEPT: usize = 2_000;
const LONGEST_LIMIT: Duration = Duration::from_secs(24 * 60 * 60);
/// How long a disconnect may take.
const DISCONNECT_LIMIT: Duration = Duration::from_secs(10);
/// After a Connect without a clear answer, "no such connection" must stay the answer for this long: that Connect can still take effect.
const SETTLE_TIME: Duration = Duration::from_secs(5);
const SETTLE_PAUSE: Duration = Duration::from_millis(500);
/// How many waiting events a slow reader may skip at once.
const MOST_SKIPPED: usize = 100_000;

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
///
/// # Runtimes
///
/// Every call needs a tokio runtime with its timer and network on (`#[tokio::main]` has them). Without a runtime a call returns
/// [`Error::NoRuntime`] and sends nothing. You may use one account from several runtimes, for example from several `block_on` calls: each
/// runtime gets its own network channel.
#[derive(Clone)]
pub struct TradeLockerAccount {
    inner: Arc<Inner>,
    /// Set on a copy that always uses one connection.
    fixed: Option<Arc<Fixed>>,
}

/// One connection, as it was when a call was made.
struct Fixed {
    id: String,
    /// See [`Bound::owner`].
    owner: u64,
}

/// What this object knows about a connection id it has used. The same id can be used for another account after a disconnect.
#[derive(Default, Clone)]
struct Bound {
    /// The broker account behind the id, as far as this object knows.
    account_id: Option<String>,
    /// Grows when the id gets, or may have got, another broker account.
    owner: u64,
    /// Grows with every connect and disconnect of this id.
    generation: u64,
    /// Connects for another broker account that have no answer yet.
    being_reused: u32,
    closed: bool,
    /// A call was sent on it after the last disconnect. So it may be open, also when this object did not open it.
    used: bool,
    /// A Connect got no clear answer. It can still take effect later.
    unclear: bool,
    /// The id the service opened instead of this one.
    became: Option<String>,
}

/// Whether a connection id still has the broker account it had.
#[derive(PartialEq)]
enum Owner {
    Same,
    /// A Connect for another account is on its way.
    Unsure,
    Other,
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
    closed: watch::Sender<bool>,
    /// Changes when a connection id gets another broker account.
    reused: watch::Sender<u64>,
    /// Changes when a Connect has ended.
    connect_ended: watch::Sender<u64>,
}

/// The network channel. A new one gets a new number.
#[derive(Default)]
struct Link {
    channel: Option<Checked>,
    number: u64,
    /// The runtime the channel belongs to.
    runtime: Option<tokio::runtime::Id>,
}

#[derive(Default)]
struct State {
    id: String,
    grant_id: String,
    accounts: Vec<ProviderAccount>,
    connection_ids: Vec<String>,
    /// Broker account id and connection id of every Connect without an answer so far.
    unanswered: HashMap<String, String>,
    /// The id of every Connect that is running now.
    connecting: Vec<String>,
    bound: HashMap<String, Bound>,
    dropped: Vec<TradeOutcomeUnknown>,
    sent: VecDeque<SentTrade>,
}

/// The answer to a trading call. It knows the connection it was sent on.
///
/// You can use it like a [`Command`].
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub struct SentCommand {
    /// The connection the trade was sent on. Only this connection knows it. Keep it private.
    pub connection_id: String,
    /// The answer.
    pub command: Command,
}

impl Deref for SentCommand {
    type Target = Command;

    fn deref(&self) -> &Command {
        &self.command
    }
}

impl From<SentCommand> for Command {
    fn from(sent: SentCommand) -> Self {
        sent.command
    }
}

impl fmt::Debug for SentCommand {
    /// The connection id is shortened.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SentCommand")
            .field("connection_id", &masked(&self.connection_id))
            .field("command", &self.command)
            .finish()
    }
}

/// A connection that could not be closed. It is probably still billed.
#[derive(Clone)]
#[non_exhaustive]
pub struct FailedDisconnect {
    /// The connection. Keep it private.
    pub connection_id: String,
    /// Why.
    pub error: Error,
}

impl fmt::Debug for FailedDisconnect {
    /// The connection id is shortened.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FailedDisconnect")
            .field("connection_id", &masked(&self.connection_id))
            .field("error", &self.error)
            .finish()
    }
}

/// A trade this object sent.
#[derive(Clone, PartialEq)]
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
    /// The first answer, when there was one.
    pub answer: Option<Box<Command>>,
    owner: u64,
}

impl fmt::Debug for SentTrade {
    /// The connection id is shortened.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SentTrade")
            .field("operation", &self.operation)
            .field("client_request_id", &self.client_request_id)
            .field("connection_id", &masked(&self.connection_id))
            .field("answer", &self.answer)
            .finish_non_exhaustive()
    }
}

/// Where to ask about a trade.
pub(crate) enum Where {
    /// This object never sent it.
    Unknown,
    /// Asking this copy of the account is right. The flag says that the order can wait at the broker.
    At(Box<TradeLockerAccount>, bool),
    /// The request id was used more than once.
    Ambiguous,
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

    /// A GUID of your own, to keep the same connection id on every run. The trial ignores it. Every spelling of a GUID means the same:
    /// the SDK uses lower case with dashes, as the service does.
    ///
    /// As soon as any call is sent with it, [`disconnect_all`](TradeLockerAccount::disconnect_all) closes it, also in a program that was
    /// started again and did not connect.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Time limit of one ordinary call, with its retries. 30 seconds when not set. At most a day.
    pub fn call_timeout(mut self, call_timeout: Duration) -> Self {
        self.call_timeout = Some(call_timeout);
        self
    }

    /// A stream without an event for this long subscribes again. 45 seconds when not set. At most a day.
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
        let given_id = given_id.as_deref().map(canonical);
        if given_id.as_deref().is_some_and(|id| !is_guid(id)) {
            return Err(invalid("The connection id must be a GUID."));
        }
        let call_timeout = self.call_timeout.unwrap_or(Duration::from_secs(30));
        let stream_silence = self.stream_silence.unwrap_or(Duration::from_secs(45));
        for limit in [call_timeout, stream_silence] {
            if limit < Duration::from_millis(1) || limit > LONGEST_LIMIT {
                return Err(invalid(
                    "A time limit must be between a millisecond and a day.",
                ));
            }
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
                closed: watch::Sender::new(false),
                reused: watch::Sender::new(0),
                connect_ended: watch::Sender::new(0),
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
            Some(fixed) => fixed.id.clone(),
            None => self.state().id.clone(),
        }
    }

    /// The connections this object opened or confirmed ([`connect_by_token`](Self::connect_by_token)) and did not disconnect, oldest
    /// first. Each of them is billed.
    ///
    /// It also holds the id of a [`connect`](Self::connect) whose answer was lost, or that you broke off, because that connection may be
    /// open.
    pub fn connection_ids(&self) -> Vec<String> {
        self.state().connection_ids.clone()
    }

    /// A copy that always uses this connection, also after another [`connect`](Self::connect).
    ///
    /// When the same connection id is later used for another broker account, its calls return the error `CONNECTION_REUSED`.
    pub fn at_connection(&self, connection_id: impl Into<String>) -> Self {
        let id = canonical(&connection_id.into());
        let owner = self.state().bound.get(&id).map_or(0, |b| b.owner);
        TradeLockerAccount {
            inner: self.inner.clone(),
            fixed: Some(Arc::new(Fixed { id, owner })),
        }
    }

    /// A copy that stays on the connection in use now.
    pub(crate) fn here(&self) -> Self {
        match self.fixed {
            Some(_) => self.clone(),
            None => self.at_connection(self.id()),
        }
    }

    fn was_used(&self, id: &str) -> bool {
        self.state().bound.get(id).is_some_and(|b| b.used)
    }

    /// Changes with every connect and disconnect of this id. What was read before is not valid any more.
    pub(crate) fn generation(&self, id: &str) -> u64 {
        self.state().bound.get(id).map_or(0, |b| b.generation)
    }

    fn owner(&self) -> Owner {
        let Some(fixed) = &self.fixed else {
            return Owner::Same;
        };
        let state = self.state();
        let now = state.bound.get(&fixed.id);
        match now.map_or((0, 0), |b| (b.owner, b.being_reused)) {
            (owner, _) if owner != fixed.owner => Owner::Other,
            (_, 0) => Owner::Same,
            _ => Owner::Unsure,
        }
    }

    /// Refuses to go on when the connection id belongs, or may belong, to another broker account now.
    pub(crate) fn still_the_same(&self) -> Result<()> {
        if self.owner() == Owner::Same {
            return Ok(());
        }
        let text = "CONNECTION_REUSED: since this was started, the connection id was used for another account; this call was not sent";
        let error = ApiException::new("CONNECTION_REUSED", text, Code::FailedPrecondition);
        Err(Error::from(error).at(&self.id()))
    }

    /// The service says which broker account is behind an id.
    fn confirmed(&self, id: &str, account_id: &str) {
        if id.is_empty() || account_id.is_empty() {
            return;
        }
        let mut state = self.state();
        state.remember_connection(id);
        let bound = state.bound.entry(id.to_string()).or_default();
        let known = bound.account_id.replace(account_id.to_string());
        bound.closed = false;
        if known.is_some_and(|known| known != account_id) {
            bound.owner += 1;
            bound.generation += 1;
            drop(state);
            self.inner.reused.send_modify(|n| *n += 1);
        }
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

    /// The trades whose futures were dropped while they were on their way, or while `order_and_wait` waited for their result. Nobody
    /// knows yet what became of them.
    ///
    /// Ask [`TradeLockerService::resolve_outcome`](crate::TradeLockerService::resolve_outcome) for each of them. They are kept until you take them.
    pub fn take_dropped_trades(&self) -> Vec<TradeOutcomeUnknown> {
        std::mem::take(&mut self.state().dropped)
    }

    /// The trades this object sent, oldest first (the last 2000), with their first answers. So no request id is ever lost, whatever
    /// happened to its answer, for example when `close_all` was dropped half way.
    pub fn sent_trades(&self) -> Vec<SentTrade> {
        self.state().sent.iter().cloned().collect()
    }

    /// Where to ask about a trade. An empty connection id means that the caller did not say.
    pub(crate) fn where_sent(&self, operation: &str, id: &str, connection_id: &str) -> Where {
        let connection_id = canonical(connection_id);
        let found: Vec<SentTrade> = {
            let state = self.state();
            let fits = |t: &&SentTrade| {
                t.operation == operation
                    && t.client_request_id == id
                    && (connection_id.is_empty() || t.connection_id == connection_id)
            };
            state.sent.iter().filter(fits).cloned().collect()
        };
        let Some(last) = found.last() else {
            return Where::Unknown;
        };
        let same = |t: &SentTrade| t.connection_id == last.connection_id && t.owner == last.owner;
        if !found.iter().all(same) {
            return Where::Ambiguous;
        }
        let account = TradeLockerAccount {
            inner: self.inner.clone(),
            fixed: Some(Arc::new(Fixed {
                id: last.connection_id.clone(),
                owner: last.owner,
            })),
        };
        Where::At(Box::new(account), last.resting)
    }

    /// Remembers a trade whose result nobody waits for any more.
    pub(crate) fn remember_dropped(&self, lost: TradeOutcomeUnknown) {
        self.state().dropped.push(lost);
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
    /// no second connection is opened. The trial chooses its own ids. An error of this call carries the id it tried
    /// ([`Error::connection_id`]).
    ///
    /// Once it is sent it goes on in the background, also when you drop the future, because the service may have opened the connection
    /// already. The connection in use does not change then. [`disconnect_all`](Self::disconnect_all) waits for it and closes it.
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
            account.channel()?;
            let deadline = account.deadline();
            let (id, created) = account.choose_connection_id(&request.account_id);
            let (grant_id, account_id) = (request.grant_id.clone(), request.account_id.clone());
            let was_used = account.was_used(&id); // a refused Connect uses nothing, and a lost one is remembered
            let sent = account.request(request, Some(&id))?;
            let running = account.start_connect(&id, &account_id);
            account.state().bound.entry(id.clone()).or_default().used = was_used;
            let (answered, answer) = oneshot::channel();
            let in_background = account.clone();
            // In a thread and a runtime of its own: a Connect that was sent is never taken back, also when this future is dropped or its
            // runtime ends. Disconnect waits for it.
            let work = move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                let Ok(runtime) = runtime else { return };
                let connect = in_background.connect_now(sent, deadline, running, created);
                let _ = answered.send(runtime.block_on(connect));
                runtime.shutdown_background();
            };
            let started = std::thread::Builder::new().spawn(work);
            let data = match (started, answer.await) {
                (Ok(_), Ok(data)) => data.map_err(|e| e.at(&id))?,
                _ => {
                    let text = "the connect did not finish";
                    let error = ApiException::new("INTERNAL", text, Code::Internal);
                    return Err(Error::from(error).at(&id));
                }
            };
            // Only for a caller who still waits: a late answer never changes the connection in use.
            let mut state = account.state();
            state.unanswered.retain(|_, unanswered| *unanswered != id);
            state.grant_id = grant_id;
            state.id = data.id.clone();
            Ok(data)
        }
    }

    /// Sends Connect and remembers what it opened.
    async fn connect_now(
        &self,
        sent: Request<ConnectRequest>,
        deadline: Instant,
        mut running: Connecting,
        created: bool,
    ) -> Result<ConnectionData> {
        let call = rpc!(ConnectionClient.connect);
        let answer = match Checked::new(self.inner.secure, &self.inner.target) {
            Ok(own) => self.attempt_on(own, sent, deadline, &call).await,
            Err(error) => Err(Failed::Here(error)),
        };
        let data = match answer {
            Ok(mut reply) => {
                if let Some(data) = &mut reply.data {
                    data.id = canonical(&data.id);
                }
                reply.data.filter(|d| !d.id.is_empty())
            }
            Err(failed) => {
                if failed.is_refusal() {
                    running.refused();
                    // A refusal is about this call. An id from before it can still be open.
                    if created {
                        self.state().forget_connection(&running.id);
                    }
                }
                return Err(failed.into_error());
            }
        };
        let Some(data) = data else {
            let none = "the answer names no connection";
            return Err(ApiException::new("INTERNAL", none, Code::Internal).into());
        };
        running.opened(&data.id);
        let mut state = self.state();
        if data.id != running.id {
            // The trial chooses its own.
            if created {
                state.forget_connection(&running.id);
            }
            let tried = state.bound.entry(running.id.clone()).or_default();
            tried.became = Some(data.id.clone());
        }
        state.remember_connection(&data.id);
        let bound = state.bound.entry(data.id.clone()).or_default();
        bound.account_id = Some(running.account_id.clone());
        bound.closed = false;
        bound.generation += 1;
        drop(state); // before `running` ends, which needs it too
        Ok(data)
    }

    /// Checks the connection named by [`id`](Self::id) without opening a new one.
    pub fn connect_by_token(
        &self,
    ) -> impl Future<Output = Result<ConnectionReply>> + Send + 'static {
        let account = self.clone();
        let id = self.id();
        let reply = self.read(Ok(()), Empty {}, rpc!(ConnectionClient.connect_by_token));
        async move {
            let reply = reply.await?;
            if let Some(data) = &reply.data {
                account.confirmed(&id, &data.account_id);
            }
            Ok(reply)
        }
    }

    /// Repairs the broker link of the connection; `force` rebuilds it even when it is alive. Nothing is sent to the market. Not retried.
    pub fn reconnect(
        &self,
        force: bool,
    ) -> impl Future<Output = Result<ReconnectReply>> + Send + 'static {
        let request = ReconnectRequest {
            force_reconnection: force.then_some(true),
        };
        let here = self.here();
        let id = here.id();
        let call = rpc!(ConnectionClient.reconnect);
        let answer = self.once(request, Some(id.clone()), call);
        async move {
            here.still_the_same()?;
            let reply = answer.await?;
            if let Some(data) = &reply.data {
                here.confirmed(&id, &data.account_id);
            }
            Ok(reply)
        }
    }

    /// Closes the connection in use and ends its billing. Open positions and orders stay at the broker. Not retried.
    ///
    /// When nothing is in use because you broke off the [`connect`](Self::connect), it closes what that connect opened.
    ///
    /// It first waits for a connect that is still running, and then takes 10 seconds at most. After a connect without a clear answer it
    /// takes up to 5 seconds more: until then `TERMINAL_INSTANCE_NOT_FOUND` can mean that the connection is not open *yet*.
    /// Once it has started it goes on in the background, also when you drop the future. When your whole task can be aborted, use a
    /// [`disconnect_guard`](Self::disconnect_guard).
    pub fn disconnect(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        let mut id = self.id();
        if id.is_empty() {
            id = self.connection_ids().pop().unwrap_or_default();
        }
        self.disconnect_from(id)
    }

    /// Closes one connection, for example one of [`connection_ids`](Self::connection_ids). Like [`disconnect`](Self::disconnect).
    pub fn disconnect_from(
        &self,
        connection_id: impl Into<String>,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        let account = self.clone();
        let id = canonical(&connection_id.into());
        async move {
            account.channel()?;
            // In a task of its own, so that dropping this future does not take it back.
            let task = tokio::spawn(async move { account.disconnect_now(id).await });
            match task.await {
                Ok(result) => result,
                Err(e) => {
                    let text = format!("the disconnect did not finish: {e}");
                    Err(ApiException::new("CANCELLED", text, Code::Cancelled).into())
                }
            }
        }
    }

    async fn disconnect_now(&self, tried: String) -> Result<()> {
        self.connect_is_over(&tried).await;
        let (id, unclear) = {
            let state = self.state();
            let known = state.bound.get(&tried);
            let id = known.and_then(|b| b.became.clone()).unwrap_or(tried);
            let unclear = state.bound.get(&id).is_some_and(|b| b.unclear);
            (id, unclear)
        };
        let limit = self.inner.call_timeout.min(DISCONNECT_LIMIT);
        let settle = if unclear { SETTLE_TIME } else { Duration::ZERO };
        let deadline = Instant::now() + limit + settle;
        let call = rpc!(ConnectionClient.disconnect);
        let mut first_gone = None;
        loop {
            let request = self.request(Empty {}, Some(&id))?;
            let one = deadline.min(Instant::now() + limit);
            let answer = self.attempt(request, one, &call).await;
            let answer = answer.map_err(|failed| failed.into_error().at(&id));
            let gone = matches!(&answer, Err(e) if e.code() == "TERMINAL_INSTANCE_NOT_FOUND");
            if gone && first_gone.get_or_insert_with(Instant::now).elapsed() < settle {
                tokio::time::sleep(SETTLE_PAUSE).await;
                continue;
            }
            if answer.is_ok() || gone {
                let mut state = self.state();
                let connecting = state.connecting.contains(&id);
                if !connecting {
                    state.forget_connection(&id);
                }
                let bound = state.bound.entry(id).or_default();
                bound.generation += 1;
                bound.closed = true;
                bound.used = false;
                bound.unclear &= connecting;
            }
            return answer.map(|_| ());
        }
    }

    /// Waits until no Connect of this id is running.
    async fn connect_is_over(&self, id: &str) {
        let mut ended = self.inner.connect_ended.subscribe();
        let over = |_: &u64| !self.state().connecting.iter().any(|running| running == id);
        let _ = ended.wait_for(over).await;
    }

    /// Closes every connection of [`connection_ids`](Self::connection_ids) and the one in use ([`id`](Self::id)), all at the same time,
    /// and returns the ones that could not be closed. Like [`disconnect`](Self::disconnect) it waits for a connect that is still running.
    ///
    /// A connection that is already gone counts as closed. An empty list means that nothing this object used is billed any more.
    #[must_use = "a connection that could not be closed stays billed"]
    pub async fn disconnect_all(&self) -> Vec<FailedDisconnect> {
        let mut tried: Vec<String> = Vec::new();
        let mut failed = Vec::new();
        // Twice: a Connect that was running can have opened another id.
        for _ in 0..2 {
            let mut ids = self.to_close();
            ids.retain(|id| !tried.contains(id));
            tried.extend(ids.iter().cloned());
            let all = ids.into_iter().map(|connection_id| async move {
                match self.disconnect_from(connection_id.as_str()).await {
                    Err(error) if error.code() != "TERMINAL_INSTANCE_NOT_FOUND" => {
                        Some(FailedDisconnect {
                            connection_id,
                            error,
                        })
                    }
                    _ => None,
                }
            });
            let results = futures_util::future::join_all(all).await;
            failed.extend(results.into_iter().flatten());
        }
        failed
    }

    /// Everything that can be open: also the connection in use, when this object has not opened it but used it.
    fn to_close(&self) -> Vec<String> {
        let state = self.state();
        let mut ids = state.connection_ids.clone();
        let given = self.inner.given_id.iter().chain([&state.id]);
        let used = given.filter(|id| state.bound.get(*id).is_some_and(|b| b.used));
        for id in state.connecting.iter().chain(used) {
            if !ids.contains(id) {
                ids.push(id.clone());
            }
        }
        ids
    }

    /// Closes every connection when it is dropped: also when your task is aborted, when it panics, or when its runtime shuts down.
    ///
    /// Call [`finish`](DisconnectGuard::finish) at the normal end. Only when that did not happen, dropping it disconnects, and that blocks
    /// the thread for about 10 seconds at most (longer after a connect that is still running or got no clear answer, see
    /// [`disconnect`](Self::disconnect)), and prints a warning to stderr when something could not be closed. It cannot help when
    /// the process is killed, ends with `std::process::exit`, is built with `panic = "abort"`, or when the guard is in a `static`.
    pub fn disconnect_guard(&self) -> DisconnectGuard {
        DisconnectGuard {
            account: Some(self.clone()),
        }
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
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let id = check_order(&request).and_then(|()| request_id(&mut request.client_request_id));
        let resting = request.r#type != "market";
        let call = rpc!(TradingHelperClient.order_send);
        self.trade("OrderSend", id, resting, request, call)
    }

    /// Cancels a pending order. Sent exactly once.
    pub fn order_cancel(
        &self,
        mut request: CancelOrderRequest,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let id = need("order id", &request.order_id)
            .and_then(|()| request_id(&mut request.client_request_id));
        let call = rpc!(TradingHelperClient.order_cancel);
        self.trade("OrderCancel", id, false, request, call)
    }

    /// Changes a pending order. Sent exactly once.
    pub fn order_modify(
        &self,
        mut request: ModifyOrderRequest,
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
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
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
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
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static {
        let id = need("position id", &request.position_id)
            .and_then(|()| values::above_zero("stop loss", changed(&request.stop_loss)))
            .and_then(|()| values::above_zero("take profit", changed(&request.take_profit)))
            .and_then(|()| request_id(&mut request.client_request_id));
        let call = rpc!(TradingHelperClient.position_modify);
        self.trade("PositionModify", id, false, request, call)
    }

    // ---------------------------------------------------------------- streams

    /// Live quotes of 1 to 20 symbol ids. Nothing is sent before the first event is asked for. A slow loop gets the newest price of each
    /// symbol.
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

    /// The connection id to send with Connect, and whether this call made it. It counts as open from now on.
    fn choose_connection_id(&self, account_id: &str) -> (String, bool) {
        let mut state = self.state();
        if let Some(id) = &self.inner.given_id {
            return (id.clone(), state.remember_connection(id));
        }
        if let Some(id) = state.unanswered.get(account_id) {
            return (id.clone(), false);
        }
        let id = guid();
        state.unanswered.insert(account_id.to_string(), id.clone());
        state.remember_connection(&id);
        (id, true)
    }

    /// Marks an id as being connected. When it had another broker account, nothing that was started before is sent on it from now on:
    /// the service changes the account of the id before its answer is here, and the answer can be lost.
    fn start_connect(&self, id: &str, account_id: &str) -> Connecting {
        let mut state = self.state();
        state.connecting.push(id.to_string());
        let bound = state.bound.entry(id.to_string()).or_default();
        bound.became = None;
        let is_reuse = match &bound.account_id {
            Some(known) => known != account_id,
            // Not known, but closed: this Connect opens something new.
            None => bound.closed,
        };
        if is_reuse {
            bound.being_reused += 1;
            bound.generation += 1;
        }
        drop(state);
        if is_reuse {
            self.inner.reused.send_modify(|n| *n += 1);
        }
        Connecting {
            account: self.clone(),
            id: id.to_string(),
            account_id: account_id.to_string(),
            is_reuse,
            is_clear: false,
        }
    }

    fn channel(&self) -> Result<(Checked, u64)> {
        let runtime = Handle::try_current().map_err(|_| Error::NoRuntime)?.id();
        let mut link = self.link();
        if *self.inner.closed.borrow() {
            return Err(Error::Closed);
        }
        if link.channel.is_none() || link.runtime != Some(runtime) {
            // A channel works only in the runtime it was made in, and that runtime can be gone.
            link.channel = Some(Checked::new(self.inner.secure, &self.inner.target)?);
            link.number += 1;
            link.runtime = Some(runtime);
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
            let mut value: AsciiMetadataValue = id.parse().map_err(wrong)?;
            value.set_sensitive(true);
            metadata.insert("id", value);
            self.state().bound.entry(id.to_string()).or_default().used = true;
        }
        Ok(request)
    }

    /// One attempt with a time limit.
    async fn attempt<T, R, F, Fut>(
        &self,
        request: Request<T>,
        deadline: Instant,
        send: &F,
    ) -> Result<R, Failed>
    where
        F: Fn(Checked, Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let (channel, number) = self.channel().map_err(Failed::Here)?;
        let answer = self.attempt_on(channel, request, deadline, send).await;
        if matches!(&answer, Err(Failed::Call(s)) if s.code() == Code::DeadlineExceeded) {
            self.leave_link(number);
        }
        answer
    }

    async fn attempt_on<T, R, F, Fut>(
        &self,
        channel: Checked,
        mut request: Request<T>,
        deadline: Instant,
        send: &F,
    ) -> Result<R, Failed>
    where
        F: Fn(Checked, Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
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
        let account = self.here();
        let id = account.id();
        async move {
            checked?;
            let deadline = account.deadline();
            let mut tries = 1;
            loop {
                account.still_the_same()?;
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
    ) -> impl Future<Output = Result<SentCommand>> + Send + 'static
    where
        T: Send + 'static,
        F: Fn(Checked, Request<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Response<Command>, Status>> + Send + 'static,
    {
        let account = self.here();
        let connection_id = account.id();
        async move {
            let client_request_id = client_request_id?;
            let request = account.request(message, Some(&connection_id))?;
            account.channel()?;
            account
                .still_the_same()
                .map_err(|e| e.about(&client_request_id))?;
            let owner = account.fixed.as_ref().map_or(0, |f| f.owner);
            let mut on_its_way = OnItsWay {
                account: &account,
                trade: SentTrade {
                    operation: operation.to_string(),
                    client_request_id,
                    connection_id,
                    resting,
                    answer: None,
                    owner,
                },
                answered: false,
            };
            account.state().remember_trade(&on_its_way.trade);
            // From here on the request may be on its way. Whatever goes wrong, it is never sent again.
            let answer = account.attempt(request, account.deadline(), &send).await;
            on_its_way.answered = true;
            let trade = &on_its_way.trade;
            match answer {
                Ok(command) => {
                    account.state().remember_answer(trade, &command);
                    Ok(SentCommand {
                        connection_id: trade.connection_id.clone(),
                        command,
                    })
                }
                Err(Failed::Here(error)) => Err(error),
                Err(Failed::Call(status)) if is_refusal(&status) => {
                    let error = Error::from(ApiException::from_status(&status));
                    Err(error
                        .about(&trade.client_request_id)
                        .at(&trade.connection_id))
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
        let stop = watch::Sender::new(false);
        let stopped = stop.subscribe();
        let reused = self.inner.reused.subscribe();
        let live = Live {
            name,
            account: self.here(),
            message,
            open,
            watcher: watcher.clone(),
            refused,
            source: None,
            waiting: VecDeque::new(),
            after: None,
            link: None,
            wait: FIRST_WAIT,
            ended: false,
        };
        let start = (live, closed, stopped, reused);
        let events = futures_util::stream::unfold(start, |start| async move {
            let (mut live, mut closed, mut stopped, mut reused) = start;
            if live.ended {
                return None;
            }
            let next = loop {
                let owner = live.account.owner();
                if owner == Owner::Other {
                    break live.account.still_the_same().map(|()| None);
                }
                let next = tokio::select! {
                    biased;
                    _ = closed.wait_for(|closed| *closed) => break Ok(None),
                    Ok(_) = stopped.wait_for(|stopped| *stopped) => break Ok(None),
                    Ok(()) = reused.changed() => continue,
                    next = live.next(), if owner == Owner::Same => next,
                };
                // The service can keep a stream alive on an id that has another account now.
                match (next, live.account.owner()) {
                    (Ok(event), Owner::Same) => break Ok(Some(event)),
                    (Ok(event), _) => live.waiting.push_front(event),
                    (Err(error), _) => break Err(error),
                }
            };
            live.ended = !matches!(next, Ok(Some(_)));
            let next = next.transpose()?;
            Some((next, (live, closed, stopped, reused)))
        });
        EventStream::new(Box::pin(events.fuse()), watcher, stop)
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
        self.unanswered.retain(|_, unanswered| unanswered != id);
    }

    fn remember_answer(&mut self, trade: &SentTrade, command: &Command) {
        let mut newest_first = self.sent.iter_mut().rev();
        if let Some(sent) = newest_first.find(|t| *t == trade) {
            sent.answer = Some(Box::new(command.clone()));
        }
    }

    fn remember_trade(&mut self, trade: &SentTrade) {
        if self.sent.len() >= SENT_TRADES_KEPT {
            self.sent.pop_front();
        }
        self.sent.push_back(trade.clone());
    }
}

/// A Connect that is running. When its id had another broker account, nobody knows which account is behind the id until it has a clear
/// answer.
struct Connecting {
    account: TradeLockerAccount,
    id: String,
    account_id: String,
    is_reuse: bool,
    is_clear: bool,
}

impl Connecting {
    fn refused(&mut self) {
        self.is_clear = true;
        self.end_reuse(false);
    }

    fn opened(&mut self, id: &str) {
        self.is_clear = true;
        if let Some(bound) = self.account.state().bound.get_mut(&self.id) {
            bound.unclear = false;
        }
        self.end_reuse(id == self.id);
    }

    /// `changed` says whether the id has, or may have, the new account now.
    fn end_reuse(&mut self, changed: bool) {
        if !std::mem::take(&mut self.is_reuse) {
            return;
        }
        let mut state = self.account.state();
        if let Some(bound) = state.bound.get_mut(&self.id) {
            bound.being_reused -= 1;
            if changed {
                bound.owner += 1;
                bound.generation += 1;
                bound.closed = false;
                bound.account_id = Some(self.account_id.clone());
            }
        }
        drop(state);
        self.account.inner.reused.send_modify(|n| *n += 1);
    }
}

impl Drop for Connecting {
    fn drop(&mut self) {
        self.end_reuse(true); // no clear answer, or nothing is left to end
        let mut state = self.account.state();
        if !self.is_clear {
            // It may be open, or open later.
            state.remember_connection(&self.id);
            state.bound.entry(self.id.clone()).or_default().unclear = true;
        }
        if let Some(at) = state.connecting.iter().position(|id| *id == self.id) {
            state.connecting.remove(at);
        }
        drop(state);
        self.account.inner.connect_ended.send_modify(|n| *n += 1);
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
    /// Events that were read together with an older one.
    waiting: VecDeque<StreamEvent>,
    /// How the subscription ended while the waiting events were read.
    after: Option<Result<Option<StreamEvent>, Status>>,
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
        // Before the first timer, which would panic without a runtime.
        Handle::try_current().map_err(|_| Error::NoRuntime)?;
        loop {
            if !self.waiting.is_empty() {
                self.keep_newest();
            }
            if let Some(event) = self.waiting.pop_front() {
                return Ok(event);
            }
            let silence = self.account.inner.stream_silence;
            let lost = match tokio::time::timeout(silence, self.step()).await {
                Ok(step) => match step? {
                    Ok(Some(event)) => {
                        self.wait = FIRST_WAIT;
                        self.waiting.push_back(event);
                        continue;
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
            self.after = None;
            self.watcher.lost(self.name, lost);
            tokio::time::sleep(self.wait).await;
            self.wait = (self.wait * 2).min(LONGEST_WAIT);
        }
    }

    /// Opens the subscription when it is not open, and reads one event.
    async fn step(&mut self) -> Result<Result<Option<StreamEvent>, Status>> {
        if let Some(end) = self.after.take() {
            return Ok(end);
        }
        if self.source.is_none() {
            self.account.still_the_same()?;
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

    /// Reads everything that has already arrived, and keeps only the newest of each kind, at the place of the older one.
    fn keep_newest(&mut self) {
        let kind = |e: &StreamEvent| e.quote.as_ref().map(|q| q.symbol_id.clone());
        let Some(source) = self.source.as_mut().filter(|_| self.after.is_none()) else {
            return;
        };
        for _ in 0..MOST_SKIPPED {
            match source.message().now_or_never() {
                Some(Ok(Some(event))) => {
                    let same = kind(&event);
                    match self.waiting.iter_mut().find(|older| kind(older) == same) {
                        Some(older) => *older = event,
                        None => self.waiting.push_back(event),
                    }
                }
                Some(end) => {
                    self.after = Some(end);
                    return;
                }
                None => return,
            }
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

/// Closes every connection of an account when it is dropped. See [`disconnect_guard`](TradeLockerAccount::disconnect_guard).
#[derive(Debug)]
#[must_use = "it disconnects when it is dropped"]
pub struct DisconnectGuard {
    account: Option<TradeLockerAccount>,
}

impl DisconnectGuard {
    /// The normal end: disconnects now and returns the connections that could not be closed.
    pub async fn finish(mut self) -> Vec<FailedDisconnect> {
        let Some(account) = &self.account else {
            return Vec::new();
        };
        let failed = account.disconnect_all().await;
        self.account = None;
        failed
    }
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        let Some(account) = self.account.take() else {
            return;
        };
        if account.to_close().is_empty() {
            return;
        }
        // A thread and a runtime of its own: the runtime of this task can be shutting down.
        let work = move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            if let Ok(runtime) = runtime {
                // Every step of it has its own time limit. What could not be closed is read below.
                let _ = runtime.block_on(account.disconnect_all());
                runtime.shutdown_background();
            }
            let left = account.to_close();
            if !left.is_empty() {
                let left: Vec<String> = left.iter().map(|id| masked(id)).collect();
                // Not eprintln: it panics when nobody reads stderr any more.
                let _ = writeln!(
                    std::io::stderr(),
                    "WARNING: these connections may still be open and billed: {}",
                    left.join(", ")
                );
            }
        };
        if let Ok(thread) = std::thread::Builder::new().spawn(work) {
            let _ = thread.join();
        }
    }
}

/// A new request id. Put it into `client_request_id` when you want to know it before the trade is sent.
pub fn new_request_id() -> String {
    guid().replace('-', "")
}

/// The spelling of a connection id that the service uses: lower case, with dashes.
pub(crate) fn canonical(id: &str) -> String {
    if !is_guid(id) {
        return id.to_string();
    }
    let hex = id.replace('-', "").to_ascii_lowercase();
    dashed(&hex)
}

fn dashed(hex: &str) -> String {
    let parts = [
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..],
    ];
    parts.join("-")
}

/// A random (version 4) GUID.
fn guid() -> String {
    let mut bytes = [0; 16];
    if getrandom::fill(&mut bytes).is_err() {
        // Never a panic in the middle of a trade: the hash seeds of the standard library are random too.
        let now = std::time::SystemTime::now();
        let (a, b) = (
            RandomState::new().hash_one(now),
            RandomState::new().hash_one(now),
        );
        bytes = ((u128::from(a) << 64) | u128::from(b)).to_be_bytes();
    }
    let mut number = u128::from_be_bytes(bytes);
    number = number & !(0xf000 << 64) | 0x4000 << 64;
    number = number & !(0xc000 << 48) | 0x8000 << 48;
    dashed(&format!("{number:032x}"))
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
    fn the_key_and_the_connection_id_are_marked_as_secret() {
        let account = TradeLockerAccount::new("key-1").unwrap();
        let request = account.request(Empty {}, Some("id-1")).unwrap();
        for (name, value) in [("apikey", "key-1"), ("id", "id-1")] {
            let sent = request.metadata().get(name).unwrap();
            assert_eq!(sent.to_str().unwrap(), value);
            assert!(sent.is_sensitive(), "{name}"); // logs and header tables leave it out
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
                answer: None,
                owner: 0,
            });
        }
        assert_eq!(state.sent.len(), SENT_TRADES_KEPT);
        assert_eq!(state.sent[0].client_request_id, "5");
    }
}
