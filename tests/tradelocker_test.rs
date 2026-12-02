//! Tests against an in-process fake service. Run: cargo test
#![allow(clippy::duplicate_mod)] // every example brings examples/common with it

use std::collections::HashMap;
use std::error::Error as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use metarpc_tradelocker::{
    dec, to_decimal, ApiException, BidAsk, CloseOutcome, Decimal, Error, OrderOptions, OrderType,
    SentCommand, Side, StatusCode, TradeLockerAccount, TradeLockerService, TradeLockerSugar,
    TradeOutcomeUnknown,
};
use pb::*;

mod fake;

/// The messages, where the generated server code looks for them.
mod pb {
    pub use metarpc_tradelocker::proto::*;
}

/// The generated server side. Only the tests need it.
#[allow(dead_code, clippy::all)]
mod server {
    include!("stubs/tradelocker_server.rs");
}

#[allow(dead_code)]
#[path = "../examples/low_level.rs"]
mod low_level;
#[allow(dead_code)]
#[path = "../examples/quickstart.rs"]
mod quickstart;
#[allow(dead_code)]
#[path = "../examples/streaming.rs"]
mod streaming;
#[allow(dead_code)]
#[path = "../examples/trading.rs"]
mod trading;

const GUID: &str = "0f8fad5b-d9cb-469f-a165-708677289511";
const TRADES: [&str; 5] = [
    "OrderSend",
    "OrderCancel",
    "OrderModify",
    "PositionClose",
    "PositionModify",
];
/// Answers that the service never gave.
const MADE_UP: [fake::Wire; 10] = [
    fake::Wire::Calm,
    fake::Wire::Insecure,
    fake::Wire::GoAwayCalm,
    fake::Wire::Cut,
    fake::Wire::Unauthorized,
    fake::Wire::Forbidden,
    fake::Wire::NotFound,
    fake::Wire::Redirect,
    fake::Wire::BigHeaders,
    fake::Wire::NoMessage,
];
/// After these nobody can tell whether a trade was executed.
const LOST: [StatusCode; 5] = [
    StatusCode::Unavailable,
    StatusCode::DeadlineExceeded,
    StatusCode::Unknown,
    StatusCode::Internal,
    StatusCode::Cancelled,
];
/// Enough time for a few questions.
const SOME: Duration = Duration::from_millis(2500);

struct Bench {
    fake: fake::Fake,
    server: fake::Server,
    account: TradeLockerAccount,
    service: TradeLockerService,
    sugar: TradeLockerSugar,
}

fn bench() -> Bench {
    let (fake, server) = fake::start();
    let account = account_at(&server.address);
    let service = TradeLockerService::new(account.clone());
    let sugar = TradeLockerSugar::new(service.clone());
    Bench {
        fake,
        server,
        account,
        service,
        sugar,
    }
}

fn account_at(address: &str) -> TradeLockerAccount {
    let builder = TradeLockerAccount::builder().api_key("key-1");
    builder.grpc_server(address).build().unwrap()
}

async fn sign_in(account: &TradeLockerAccount) {
    let signed = account.authenticate_with_password("me@example.com", "secret", "SERVER");
    signed.await.unwrap();
    let chosen = account.accounts()[0].account_id.clone();
    account.connect(chosen).await.unwrap();
}

fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

/// One of the five trading calls.
async fn trade(account: &TradeLockerAccount, operation: &str) -> Result<SentCommand, Error> {
    match operation {
        "OrderSend" => {
            let request = market();
            account.order_send(request).await
        }
        "OrderCancel" => account.order_cancel(cancel()).await,
        "OrderModify" => account.order_modify(modify()).await,
        "PositionClose" => account.position_close(close()).await,
        "PositionModify" => account.position_modify(protect()).await,
        other => panic!("{other}"),
    }
}

fn market() -> PlaceOrderRequest {
    PlaceOrderRequest {
        symbol_id: "7".into(),
        side: "buy".into(),
        r#type: "market".into(),
        quantity: Some(dec(1)),
        ..Default::default()
    }
}

fn cancel() -> CancelOrderRequest {
    CancelOrderRequest {
        order_id: "o1".into(),
        ..Default::default()
    }
}

fn modify() -> ModifyOrderRequest {
    ModifyOrderRequest {
        order_id: "o1".into(),
        ..Default::default()
    }
}

fn close() -> ClosePositionRequest {
    ClosePositionRequest {
        position_id: "p1".into(),
        quantity: Some(dec(1)),
        ..Default::default()
    }
}

fn protect() -> ModifyPositionRequest {
    ModifyPositionRequest {
        position_id: "p1".into(),
        ..Default::default()
    }
}

fn lost(result: Result<SentCommand, Error>) -> TradeOutcomeUnknown {
    match result {
        Err(Error::TradeOutcomeUnknown(lost)) => lost,
        other => panic!("expected TradeOutcomeUnknown, got {other:?}"),
    }
}

fn refused<T: std::fmt::Debug>(result: Result<T, Error>) -> ApiException {
    match result {
        Err(Error::Api(e)) => e,
        other => panic!("expected ApiException, got {other:?}"),
    }
}

/// A trade this object knows nothing about.
fn stored() -> TradeOutcomeUnknown {
    TradeOutcomeUnknown::new("OrderSend", "request-1", "")
}

fn is_invalid<T>(result: Result<T, Error>) -> bool {
    matches!(result, Err(Error::InvalidArgument(_)))
}

// -------------------------------------------------------------------- sign-in

#[tokio::test]
async fn sign_in_sends_the_key_without_an_id_and_connect_sets_the_id() {
    let b = bench();
    sign_in(&b.account).await;
    {
        let s = b.fake.state();
        assert_eq!(s.header("Authenticate", "apikey").unwrap(), "key-1");
        assert_eq!(s.header("Authenticate", "id"), None);
        // The SDK chooses a GUID for the new connection.
        let id = s.header("Connect", "id").unwrap();
        assert_eq!((id.len(), id.split('-').count()), (36, 5));
        assert_eq!(b.account.id(), id);
        let sent: AuthenticationRequest = s.request("Authenticate");
        assert_eq!(sent.email, "me@example.com");
        assert_eq!((&*sent.password, &*sent.server), ("secret", "SERVER"));
        assert_eq!(sent.access_token, "");
    }
    assert_eq!(b.account.grant_id(), "grant-1");
    assert_eq!(b.account.connection_ids(), [b.account.id()]);
    assert_eq!(
        b.service.balance().await.unwrap(),
        Some(d("10000.12345678"))
    );
    assert_eq!(b.service.equity().await.unwrap(), None);
    let s = b.fake.state();
    assert_eq!(s.header("AccountSummary", "id"), Some(b.account.id()));
    assert_eq!(s.header("AccountSummary", "apikey").unwrap(), "key-1");
    assert_eq!(s.header_count("AccountSummary", "apikey"), 1);
}

#[tokio::test]
async fn the_id_goes_with_trades_and_streams_but_never_with_a_sign_in_or_a_new_connect() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    b.sugar.buy_market("EURUSD", 1000).await.unwrap();
    let mut events = b.account.on_quotes(["7"]);
    events.next().await.unwrap().unwrap();
    sign_in(&b.account).await;
    let s = b.fake.state();
    assert_eq!(s.header("OrderSend", "id").unwrap(), first);
    assert_eq!(s.header("OnQuotes", "id").unwrap(), first);
    assert_eq!(s.header("OnQuotes", "apikey").unwrap(), "key-1");
    assert_eq!(s.header("Authenticate", "id"), None);
    assert_ne!(s.header("Connect", "id").unwrap(), first);
    assert_eq!(s.count("Connect"), 2);
    // Connecting again does not close the first connection.
    assert_eq!(b.account.connection_ids(), [first, b.account.id()]);
}

#[tokio::test]
async fn a_lost_connect_is_repeated_with_the_same_id() {
    let b = bench();
    b.fake.state().connect_failures = 2;
    let e = refused(b.account.connect_with_grant("42", "grant-1").await);
    assert_eq!(e.status_code, StatusCode::Unavailable);
    let first = b.fake.state().header("Connect", "id").unwrap();
    // It may be open, so it can be closed.
    assert_eq!(b.account.connection_ids(), std::slice::from_ref(&first));
    assert_eq!(b.account.id(), "");
    refused(b.account.connect_with_grant("42", "grant-1").await);
    let data = b.account.connect_with_grant("42", "grant-1").await.unwrap();
    assert_eq!(data.id, first);
    assert_eq!(b.account.connection_ids(), std::slice::from_ref(&first));
    let again = b.account.connect_with_grant("42", "grant-1").await.unwrap();
    assert_ne!(again.id, first);
    assert_eq!(b.fake.state().count("Connect"), 4);
}

#[tokio::test]
async fn a_lost_connect_of_another_account_gets_an_id_of_its_own() {
    let b = bench();
    b.fake.state().connect_failures = 1;
    refused(b.account.connect_with_grant("42", "grant-1").await);
    let first = b.fake.state().header("Connect", "id").unwrap();
    b.account.connect_with_grant("43", "grant-1").await.unwrap();
    assert_ne!(b.account.id(), first);
    assert_eq!(b.account.connection_ids(), [first, b.account.id()]);
}

#[tokio::test]
async fn a_dropped_connect_is_repeated_with_the_same_id() {
    let b = bench();
    drop(b.account.connect_with_grant("42", "grant-1")); // never started
    assert!(b.account.connection_ids().is_empty());
    b.fake.state().connect_failures = 1;
    refused(b.account.connect_with_grant("42", "grant-1").await);
    let first = b.account.connection_ids();
    b.account.connect_with_grant("42", "grant-1").await.unwrap();
    assert_eq!(b.account.connection_ids(), first);
}

#[tokio::test]
async fn the_trial_chooses_its_own_connection_id() {
    let b = bench();
    b.fake.state().own_connection_id = Some(GUID);
    sign_in(&b.account).await;
    assert_eq!(b.account.id(), GUID);
    assert_eq!(b.account.connection_ids(), [GUID]);
    assert!(!b.account.is_trial());
    let trial = TradeLockerAccount::new("TRIAL").unwrap();
    assert!(trial.is_trial());
}

#[tokio::test]
async fn every_open_connection_can_be_closed() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    b.account.connect("43").await.unwrap();
    b.account.disconnect_from(first.as_str()).await.unwrap();
    assert_eq!(b.fake.state().header("Disconnect", "id").unwrap(), first);
    assert_eq!(b.account.connection_ids(), [b.account.id()]);
    b.account.connect("42").await.unwrap();
    assert!(b.account.disconnect_all().await.is_empty());
    assert!(b.account.connection_ids().is_empty());
    assert_eq!(b.fake.state().count("Disconnect"), 3);
    // One that fails stays in the list, and the others are tried too.
    b.account.connect("42").await.unwrap();
    b.account.connect("43").await.unwrap();
    b.fake.state().fail_all = Some(StatusCode::Unavailable);
    let failed = b.account.disconnect_all().await;
    let ids: Vec<String> = failed.iter().map(|f| f.connection_id.clone()).collect();
    assert_eq!(ids, b.account.connection_ids());
    assert_eq!(failed.len(), 2);
    assert_eq!(failed[0].error.code(), "SERVICE_STARTING");
    assert_eq!(failed[0].error.connection_id(), Some(&*ids[0]));
    assert_eq!(b.fake.state().count("Disconnect"), 5);
}

#[tokio::test]
async fn a_connection_that_is_gone_counts_as_closed() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    b.account.connect("43").await.unwrap();
    b.fake.state().gone.push(first.clone());
    assert!(b.account.disconnect_all().await.is_empty());
    assert!(b.account.connection_ids().is_empty());
    assert_eq!(b.fake.state().closed.len(), 2);
}

#[tokio::test]
async fn a_disconnect_goes_on_when_its_future_is_dropped() {
    let b = bench();
    sign_in(&b.account).await;
    b.fake.state().disconnect_delay = Duration::from_millis(300);
    let account = b.account.clone();
    let task = tokio::spawn(async move { account.disconnect().await });
    b.fake.started.notified().await;
    task.abort();
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(b.fake.state().closed, [b.account.id()]);
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn a_disconnect_takes_at_most_its_short_limit() {
    let b = bench();
    sign_in(&b.account).await;
    b.fake.state().disconnect_delay = Duration::from_secs(60);
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    let limit = Duration::from_millis(300);
    let account = builder.call_timeout(limit).build().unwrap();
    let e = refused(account.disconnect_from(b.account.id()).await);
    assert_eq!(e.status_code, StatusCode::DeadlineExceeded);
}

#[tokio::test]
async fn a_guard_disconnects_when_the_task_is_aborted_or_panics() {
    for panics in [false, true] {
        let b = bench();
        sign_in(&b.account).await;
        let account = b.account.clone();
        let task = tokio::spawn(async move {
            let _guard = account.disconnect_guard();
            assert!(!panics, "a mistake of the caller");
            std::future::pending::<()>().await;
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        task.abort();
        assert!(task.await.is_err());
        assert_eq!(b.fake.state().closed, [b.account.id()], "{panics}");
        assert!(b.account.connection_ids().is_empty());
    }
}

#[test]
fn a_guard_disconnects_when_the_runtime_shuts_down() {
    let (fake, server) = fake::start();
    let account = account_at(&server.address);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(sign_in(&account));
    let in_task = account.clone();
    runtime.spawn(async move {
        let _guard = in_task.disconnect_guard();
        std::future::pending::<()>().await;
    });
    std::thread::sleep(Duration::from_millis(100));
    drop(runtime);
    assert_eq!(fake.state().closed, [account.id()]);
}

#[tokio::test]
async fn a_finished_guard_does_nothing_more() {
    let b = bench();
    sign_in(&b.account).await;
    assert!(b.account.disconnect_guard().finish().await.is_empty());
    assert_eq!(b.fake.state().count("Disconnect"), 1);
    drop(b.account.disconnect_guard()); // nothing is open
    assert_eq!(b.fake.state().count("Disconnect"), 1);
}

/// Breaks off a Connect that the service is working on.
async fn break_off(b: &Bench, account_id: &str) {
    b.fake.state().connect_delay = Duration::from_millis(700);
    let connect = b.account.connect_with_grant(account_id, "grant-1");
    tokio::select! {
        _ = connect => panic!("not broken off"),
        () = b.fake.started.notified() => {}
    }
}

#[tokio::test]
async fn disconnect_waits_for_a_connect_that_was_broken_off() {
    let b = bench();
    break_off(&b, "42").await;
    let tried = b.account.connection_ids();
    assert_eq!(tried.len(), 1);
    assert!(b.account.disconnect_all().await.is_empty());
    assert_eq!(b.fake.state().order, ["connect", "disconnect"]);
    assert_eq!(b.fake.state().closed, tried);
    assert!(b.account.connection_ids().is_empty());
    // The same for the plain disconnect, and for a time limit of the caller.
    let b = bench();
    b.fake.state().connect_delay = Duration::from_millis(700);
    let connect = b.account.connect_with_grant("42", "grant-1");
    let limit = Duration::from_millis(250);
    assert!(tokio::time::timeout(limit, connect).await.is_err());
    b.account.disconnect().await.unwrap();
    assert_eq!(b.fake.state().order, ["connect", "disconnect"]);
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn the_id_that_the_trial_chose_is_closed_after_a_connect_that_was_broken_off() {
    for all in [true, false] {
        let b = bench();
        b.fake.state().own_connection_id = Some(GUID);
        break_off(&b, "42").await;
        if all {
            assert!(b.account.disconnect_all().await.is_empty());
        } else {
            b.account.disconnect().await.unwrap();
        }
        assert!(b.fake.state().closed.iter().any(|id| id == GUID));
        assert_eq!(b.fake.state().order[0], "connect");
        assert!(b.account.connection_ids().is_empty());
    }
}

#[tokio::test]
async fn a_guard_waits_for_a_connect_that_was_broken_off() {
    let b = bench();
    let account = b.account.clone();
    b.fake.state().connect_delay = Duration::from_millis(700);
    let task = tokio::spawn(async move {
        let _guard = account.disconnect_guard();
        account.connect_with_grant("42", "grant-1").await
    });
    b.fake.started.notified().await;
    task.abort();
    assert!(task.await.is_err());
    assert_eq!(b.fake.state().order, ["connect", "disconnect"]);
    assert!(b.account.connection_ids().is_empty());
}

#[test]
fn a_connect_goes_on_when_its_runtime_shuts_down() {
    let (fake, server) = fake::start();
    let account = account_at(&server.address);
    fake.state().connect_delay = Duration::from_millis(700);
    let in_task = account.clone();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let guard = runtime.block_on(async {
        let guard = account.disconnect_guard();
        tokio::spawn(in_task.connect_with_grant("42", "grant-1"));
        fake.started.notified().await;
        guard
    });
    drop(runtime);
    drop(guard);
    assert_eq!(fake.state().order, ["connect", "disconnect"]);
    assert!(account.connection_ids().is_empty());
}

#[tokio::test]
async fn a_connect_that_was_broken_off_does_not_change_the_connection_in_use() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    break_off(&b, "43").await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(b.fake.state().order, ["connect", "connect"]);
    assert_eq!(b.account.id(), first);
    let ids = b.account.connection_ids();
    assert_eq!(ids.len(), 2);
    // The same account again: no second connection.
    assert_eq!(b.account.connect("43").await.unwrap().id, ids[1]);
    assert_eq!(b.account.connection_ids(), ids);
}

#[tokio::test]
async fn a_connect_that_takes_effect_late_is_closed() {
    let b = bench();
    b.fake.state().opens_late = Some(Duration::from_millis(1500));
    refused(b.account.connect_with_grant("42", "grant-1").await);
    let tried = b.account.connection_ids();
    assert!(b.account.disconnect_all().await.is_empty());
    assert!(b.fake.state().gone.is_empty()); // it closed the open one
    assert_eq!(b.fake.state().closed.last(), tried.last());
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn gone_is_believed_five_seconds_after_an_unclear_connect() {
    let b = bench();
    b.fake.state().opens_late = Some(Duration::from_secs(60));
    refused(b.account.connect_with_grant("42", "grant-1").await);
    let tried = b.account.connection_ids();
    let account = b.account.clone();
    let begin = std::time::Instant::now();
    let all = tokio::spawn(async move { account.disconnect_all().await });
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(b.account.connection_ids(), tried);
    assert!(all.await.unwrap().is_empty());
    assert!(begin.elapsed() >= Duration::from_secs(5));
    assert!(b.account.connection_ids().is_empty());
    // The service goes away meanwhile: it stays in the list.
    b.fake.state().opens_late = Some(Duration::from_secs(60));
    refused(b.account.connect_with_grant("42", "grant-1").await);
    let account = b.account.clone();
    let all = tokio::spawn(async move { account.disconnect_all().await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    b.fake.state().fail_all = Some(StatusCode::Unavailable);
    let failed = all.await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(b.account.connection_ids(), [&*failed[0].connection_id]);
    // After a clear answer it is believed at once.
    b.fake.state().fail_all = None;
    let data = b.account.connect_with_grant("42", "grant-1").await.unwrap();
    assert_eq!(data.id, failed[0].connection_id);
    assert!(b.fake.state().gone.contains(&data.id));
    let begin = std::time::Instant::now();
    assert!(b.account.disconnect_all().await.is_empty());
    assert!(begin.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn a_refusal_does_not_clear_an_earlier_lost_connect() {
    let b = bench();
    b.fake.state().opens_late = Some(Duration::from_millis(1500));
    refused(b.account.connect_with_grant("42", "grant-1").await);
    b.fake.state().connect_refusals = 1;
    refused(b.account.connect_with_grant("42", "grant-1").await);
    assert!(b.account.disconnect_all().await.is_empty());
    assert!(b.fake.state().gone.is_empty());
}

#[tokio::test]
async fn a_refused_connect_forgets_only_an_id_it_made() {
    let b = bench();
    // It made the id: forgotten.
    b.fake.state().connect_refusals = 1;
    let e = b.account.connect_with_grant("42", "grant-1").await;
    let e = e.unwrap_err();
    assert_eq!(e.code(), "AUTHORITY_BUSY");
    let tried = b.fake.state().header("Connect", "id").unwrap();
    assert_eq!(e.connection_id(), Some(&*tried));
    assert!(b.account.connection_ids().is_empty());
    // The id comes from a lost Connect, which may be open: kept, and used again.
    b.fake.state().connect_failures = 1;
    let e = b.account.connect_with_grant("42", "grant-1").await;
    let lost = e.unwrap_err().connection_id().unwrap().to_string();
    b.fake.state().connect_refusals = 1;
    let e = b.account.connect_with_grant("42", "grant-1").await;
    assert_eq!(e.unwrap_err().connection_id(), Some(&*lost));
    assert_eq!(b.account.connection_ids(), std::slice::from_ref(&lost));
    let data = b.account.connect_with_grant("42", "grant-1").await.unwrap();
    assert_eq!(data.id, lost);
    // An id of the caller that is open already: kept.
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    let account = builder.id(GUID).build().unwrap();
    account.connect_with_grant("42", "grant-1").await.unwrap();
    b.fake.state().connect_refusals = 1;
    let e = account.connect_with_grant("43", "grant-1").await;
    assert_eq!(e.unwrap_err().connection_id(), Some(GUID));
    assert_eq!(account.connection_ids(), [GUID]);
    assert!(account.disconnect_all().await.is_empty());
    assert_eq!(b.fake.state().closed, [GUID]);
}

#[tokio::test]
async fn lost_connects_of_several_accounts_are_all_remembered() {
    let b = bench();
    b.fake.state().connect_failures = 2;
    for account in ["42", "43"] {
        refused(b.account.connect_with_grant(account, "grant-1").await);
    }
    let ids = b.account.connection_ids();
    assert_eq!(ids.len(), 2);
    for (account, id) in ["42", "43"].iter().zip(&ids) {
        let data = b.account.connect_with_grant(*account, "grant-1").await;
        assert_eq!(data.unwrap().id, *id);
    }
    assert_eq!(b.account.connection_ids(), ids);
    // A lost id that was disconnected is not used again.
    b.fake.state().connect_failures = 1;
    refused(b.account.connect_with_grant("42", "grant-1").await);
    let lost = b.account.connection_ids().pop().unwrap();
    b.account.disconnect_from(lost.as_str()).await.unwrap();
    let data = b.account.connect_with_grant("42", "grant-1").await.unwrap();
    assert_ne!(data.id, lost);
}

// -------------------------------------------------------------------- one id, two broker accounts

/// An account with a fixed id, connected to broker account 42.
async fn reusable(b: &Bench) -> TradeLockerAccount {
    reusable_as(b, GUID).await
}

/// The same GUID in upper case and without dashes.
fn spellings() -> [String; 3] {
    let upper = GUID.to_ascii_uppercase();
    assert_ne!(upper, GUID);
    [GUID.to_string(), upper.replace('-', ""), upper]
}

async fn reusable_as(b: &Bench, guid: &str) -> TradeLockerAccount {
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    let account = builder.id(guid).build().unwrap();
    account.connect_with_grant("42", "grant-1").await.unwrap();
    account
}

#[tokio::test]
async fn every_spelling_of_an_id_is_the_same_connection() {
    for spelling in spellings() {
        // A Connect for another account whose answer is late or lost.
        for lost in [false, true] {
            let b = bench();
            let account = reusable_as(&b, &spelling).await;
            assert_eq!(account.id(), GUID);
            assert_eq!(b.fake.state().header("Connect", "id").unwrap(), GUID);
            let sugar = TradeLockerSugar::from(account.at_connection(spelling.as_str()));
            sugar.service().symbol("EURUSD").await.unwrap();
            let mut quotes = account.at_connection(spelling.as_str()).on_quotes(["7"]);
            quotes.next().await.unwrap().unwrap();
            account.disconnect_from(spelling.as_str()).await.unwrap();
            assert!(account.connection_ids().is_empty());
            b.fake.started.notified().await; // of the disconnect
            if lost {
                b.fake.state().connect_failures = 1;
            }
            b.fake.state().connect_delay = Duration::from_millis(500);
            let connect = tokio::spawn(account.connect_with_grant("43", "grant-1"));
            b.fake.started.notified().await;
            for _ in 0..2 {
                let order = sugar.buy_market("EURUSD", 1).await;
                assert_eq!(order.unwrap_err().code(), "CONNECTION_REUSED", "{spelling}");
                while !connect.is_finished() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            assert_eq!(connect.await.unwrap().is_ok(), !lost);
            let e = quotes.next().await.unwrap().unwrap_err();
            assert_eq!(e.code(), "CONNECTION_REUSED");
            assert_eq!(b.fake.state().count("OrderSend"), 0);
            assert_eq!(account.connection_ids(), [GUID]);
        }
        // A trade is found under every spelling.
        let b = bench();
        let account = reusable_as(&b, &spelling).await;
        let sent = trade(&account, "OrderSend").await.unwrap();
        let service = TradeLockerService::new(account.clone());
        let id = sent.client_request_id.as_str();
        let lost = TradeOutcomeUnknown::new("OrderSend", id, spelling.as_str());
        let found = service.resolve_outcome(&lost).await.unwrap().unwrap();
        assert_eq!(found.connection_id, GUID);
        use_again(&account, "43").await;
        for question in [
            metarpc_tradelocker::Unresolved::from(&lost),
            metarpc_tradelocker::Unresolved::from(&sent.command).at_connection(spelling.as_str()),
        ] {
            // The id belongs to another account now, so nothing is asked.
            let e = service.resolve_outcome(question).await.unwrap_err();
            let Error::TradeOutcomeUnknown(e) = e else {
                panic!("{e:?}");
            };
            let cause = e.cause.unwrap();
            let cause = cause.downcast_ref::<Error>().unwrap();
            assert_eq!(cause.code(), "CONNECTION_REUSED", "{spelling}");
        }
    }
}

#[tokio::test]
async fn request_ids_keep_their_spelling() {
    let b = bench();
    sign_in(&b.account).await;
    for id in ["ABCDEF12-aaaa", "abcdef12-AAAA"] {
        let mut order = market();
        order.client_request_id = id.into();
        b.account.order_send(order).await.unwrap();
        let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
        assert_eq!(sent.client_request_id, id);
    }
}

async fn use_again(account: &TradeLockerAccount, broker_account: &str) {
    account.disconnect().await.unwrap();
    let again = account.connect_with_grant(broker_account, "grant-1");
    assert_eq!(again.await.unwrap().id, GUID);
}

#[tokio::test]
async fn a_reused_id_does_not_keep_the_symbols_of_the_old_account() {
    let b = bench();
    let account = reusable(&b).await;
    let sugar = TradeLockerSugar::from(account.clone());
    let symbol_id = || {
        b.fake
            .state()
            .request::<PlaceOrderRequest>("OrderSend")
            .symbol_id
    };
    sugar.buy_market("EURUSD", 1).await.unwrap();
    assert_eq!(symbol_id(), "7");
    use_again(&account, "43").await;
    sugar.buy_market("EURUSD", 1).await.unwrap();
    assert_eq!(symbol_id(), "41");
    assert_eq!(
        sugar.service().quote("XAUUSD").await.unwrap().bid,
        Some(d("1.10001"))
    );
    let sent: SymbolRequest = b.fake.state().request("Quote");
    assert_eq!(sent.symbol_id, "7");
}

#[tokio::test]
async fn what_was_started_on_a_reused_id_ends_with_a_clear_error() {
    let b = bench();
    let account = reusable(&b).await;
    let sugar = TradeLockerSugar::from(account.clone());
    let first = sugar.buy_market("EURUSD", 1).await.unwrap();
    b.fake.state().end_streams = 1;
    let mut quotes = account.on_quotes(["7"]);
    quotes.next().await.unwrap().unwrap();
    let order = sugar.buy_market("EURUSD", 1);
    let close = sugar.close("p1");
    let read = account.account_summary();
    let repair = account.reconnect(true);
    let copy = account.at_connection(GUID);
    use_again(&account, "43").await;
    b.fake.state().forget_calls();
    assert_eq!(order.await.unwrap_err().code(), "CONNECTION_REUSED");
    assert_eq!(close.await.unwrap_err().code(), "CONNECTION_REUSED");
    assert_eq!(read.await.unwrap_err().code(), "CONNECTION_REUSED");
    assert_eq!(repair.await.unwrap_err().code(), "CONNECTION_REUSED");
    let e = copy.order_cancel(cancel()).await.unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
    assert!(e.client_request_id().is_some());
    let e = quotes.next().await.unwrap().unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
    assert!(quotes.next().await.is_none());
    let e = still_lost(sugar.service().wait_for_result(&first).await);
    assert_eq!(cause(&e).code(), "CONNECTION_REUSED");
    assert_eq!(e.client_request_id, first.client_request_id);
    assert!(b.fake.state().calls().is_empty());
    // A stream that the service keeps alive on the reused id ends too, at once.
    let account = reusable(&b).await;
    let mut kept = account.on_quotes(["7"]);
    kept.next().await.unwrap().unwrap();
    let again = account.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        use_again(&again, "43").await;
    });
    let limit = Duration::from_secs(5);
    let end = tokio::time::timeout(limit, kept.next()).await;
    let e = end.expect("it went on").unwrap().unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
    assert!(kept.next().await.is_none());
    let mut kept = account.on_account();
    kept.next().await.unwrap().unwrap();
    use_again(&account, "42").await;
    assert_eq!(
        kept.next().await.unwrap().unwrap_err().code(),
        "CONNECTION_REUSED"
    );
    let sugar = TradeLockerSugar::from(account.clone());
    use_again(&account, "43").await;
    // The same account again is no reuse.
    let order = sugar.buy_market("EURUSD", 1);
    use_again(&account, "43").await;
    order.await.unwrap();
}

#[tokio::test]
async fn a_late_or_lost_connect_moves_nothing_to_the_other_account() {
    for lost in [false, true] {
        let b = bench();
        let account = reusable(&b).await;
        let copy = account.at_connection(GUID);
        let sugar = TradeLockerSugar::from(copy.clone());
        sugar.service().symbol("EURUSD").await.unwrap();
        let mut quotes = account.on_quotes(["7"]);
        quotes.next().await.unwrap().unwrap();
        account.disconnect().await.unwrap();
        b.fake.started.notified().await; // of the disconnect
        b.fake.state().forget_calls();
        if lost {
            b.fake.state().connect_failures = 1;
        }
        b.fake.state().connect_delay = Duration::from_millis(500);
        let connect = tokio::spawn(account.connect_with_grant("43", "grant-1"));
        b.fake.started.notified().await;
        // The service has switched, its answer is not here.
        for late in [true, false] {
            let raw = trade(&copy, "OrderSend").await;
            assert_eq!(
                raw.unwrap_err().code(),
                "CONNECTION_REUSED",
                "{lost} {late}"
            );
            let order = sugar.buy_market("EURUSD", 1).await;
            assert_eq!(order.unwrap_err().code(), "CONNECTION_REUSED");
            let read = copy.account_summary().await;
            assert_eq!(read.unwrap_err().code(), "CONNECTION_REUSED");
            if late {
                while !connect.is_finished() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        assert_eq!(connect.await.unwrap().is_ok(), !lost);
        let e = quotes.next().await.unwrap().unwrap_err();
        assert_eq!(e.code(), "CONNECTION_REUSED");
        assert_eq!(b.fake.state().count("OrderSend"), 0);
        // Then the new account, with its own symbols.
        account.connect_with_grant("43", "grant-1").await.unwrap();
        let sugar = TradeLockerSugar::from(account.clone());
        sugar.buy_market("EURUSD", 1).await.unwrap();
        let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
        assert_eq!(sent.symbol_id, "41");
    }
}

#[tokio::test]
async fn a_dropped_connect_moves_nothing_to_the_other_account() {
    let b = bench();
    let account = reusable(&b).await;
    let copy = account.at_connection(GUID);
    account.disconnect().await.unwrap();
    b.fake.started.notified().await; // of the disconnect
    b.fake.state().connect_delay = Duration::from_secs(5);
    let connect = tokio::spawn(account.connect_with_grant("43", "grant-1"));
    b.fake.started.notified().await;
    connect.abort();
    let _ = connect.await;
    let e = trade(&copy, "OrderSend").await.unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
    assert_eq!(b.fake.state().count("OrderSend"), 0);
    assert_eq!(account.connection_ids(), [GUID]); // it may be open
}

#[tokio::test]
async fn a_refused_connect_changes_nothing() {
    let b = bench();
    let account = reusable(&b).await;
    let copy = account.at_connection(GUID);
    let mut events = account.on_account();
    events.next().await.unwrap().unwrap();
    b.fake.state().connection_in_use = true;
    let e = account.connect_with_grant("43", "grant-1").await;
    assert_eq!(e.unwrap_err().code(), "CONNECTION_ID_IN_USE");
    // The id still has its account: everything goes on.
    trade(&copy, "OrderSend").await.unwrap();
    for _ in 0..3 {
        let event = events.next().await.unwrap().unwrap();
        assert_eq!(event.account.unwrap().account_id, "42");
    }
    assert_eq!(b.fake.state().count("OnAccount"), 1);
}

/// A second run of a program with a fixed id. The connection of the first run is still open.
async fn second_run(b: &Bench) -> TradeLockerAccount {
    reusable(b).await;
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    builder.id(GUID).build().unwrap()
}

#[tokio::test]
async fn a_connection_of_an_earlier_run_is_closed_too() {
    // After connect_by_token, reconnect, or any other call on it: also one that failed, or whose answer was lost.
    for step in 0..8 {
        let b = bench();
        let account = second_run(&b).await;
        match step {
            0 => drop(account.connect_by_token().await.unwrap()),
            1 => drop(account.reconnect(false).await.unwrap()),
            2 => drop(account.account_summary().await.unwrap()),
            3 => drop(trade(&account, "PositionClose").await.unwrap()),
            4 => drop(account.on_account().next().await.unwrap().unwrap()),
            5 => {
                b.fake.state().fail_reads = 99;
                refused(account.symbols().await);
            }
            6 => {
                b.fake.state().trade_failure = Some(StatusCode::Unavailable);
                lost(trade(&account, "OrderSend").await);
            }
            _ => {
                // Dropped while it is on its way.
                b.fake.state().trade_delay = Duration::from_secs(1);
                let order = trade(&account, "OrderSend");
                tokio::select! {
                    _ = order => panic!("not dropped"),
                    () = b.fake.started.notified() => {}
                }
            }
        }
        assert_eq!(account.connection_ids().len(), usize::from(step < 2));
        assert!(account.disconnect_all().await.is_empty());
        assert_eq!(b.fake.state().closed, [GUID], "{step}");
        // It is closed now, so nothing more is sent.
        assert!(account.disconnect_all().await.is_empty());
        drop(account.disconnect_guard());
        assert_eq!(b.fake.state().closed.len(), 1, "{step}");
    }
    // The guard does it too.
    let b = bench();
    let account = second_run(&b).await;
    account.connect_by_token().await.unwrap();
    drop(account.disconnect_guard());
    assert_eq!(b.fake.state().closed, [GUID]);
    // Used again after the disconnect: closed again.
    let b = bench();
    let account = second_run(&b).await;
    account.account_summary().await.unwrap();
    assert!(account.disconnect_all().await.is_empty());
    account.account_summary().await.unwrap();
    assert!(account.disconnect_all().await.is_empty());
    assert_eq!(b.fake.state().closed, [GUID, GUID]);
    // A refused Connect uses nothing: the id may belong to another program.
    let b = bench();
    let account = second_run(&b).await;
    b.fake.state().connect_refusals = 1;
    refused(account.connect_with_grant("42", "grant-1").await);
    assert!(account.disconnect_all().await.is_empty());
    assert_eq!(b.fake.state().count("Disconnect"), 0);
    // An id nobody used is left alone.
    let b = bench();
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    let account = builder.id(GUID).build().unwrap();
    assert!(account.disconnect_all().await.is_empty());
    drop(account.disconnect_guard());
    assert!(b.fake.state().calls().is_empty());
}

#[tokio::test]
async fn connecting_the_same_account_after_connect_by_token_is_no_reuse() {
    for by_token in [true, false] {
        let b = bench();
        let account = second_run(&b).await;
        if by_token {
            account.connect_by_token().await.unwrap();
        }
        let mut events = account.on_account();
        events.next().await.unwrap().unwrap();
        let sugar = TradeLockerSugar::from(account.clone());
        b.fake.state().trade_failure = Some(StatusCode::Unavailable);
        let e = lost(sugar.buy_market("EURUSD", 1).await);
        account.connect_with_grant("42", "grant-1").await.unwrap();
        let found = sugar.service().resolve_outcome(&e).await.unwrap().unwrap();
        assert_eq!(found.state(), CommandState::Completed, "{by_token}");
        events.next().await.unwrap().unwrap();
        assert_eq!(events.reconnects(), 0);
    }
    // Another account is one.
    let b = bench();
    let account = second_run(&b).await;
    account.connect_by_token().await.unwrap();
    let copy = account.at_connection(GUID);
    use_again(&account, "43").await;
    let e = trade(&copy, "OrderSend").await.unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
    // Also when another program closed it, so that only connect_by_token told the account.
    let b = bench();
    let account = second_run(&b).await;
    account.connect_by_token().await.unwrap();
    let copy = account.at_connection(GUID);
    second_run(&b).await.disconnect().await.unwrap();
    account.connect_with_grant("43", "grant-1").await.unwrap();
    let e = trade(&copy, "OrderSend").await.unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
    // Also when the first account was never known, but the connection was closed in between.
    let b = bench();
    let account = second_run(&b).await;
    let copy = account.at_connection(GUID);
    use_again(&account, "43").await;
    let e = trade(&copy, "OrderSend").await.unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
    // Also when another program did it, and connect_by_token tells.
    let b = bench();
    let account = reusable(&b).await;
    let copy = account.at_connection(GUID);
    let other = reusable(&b).await;
    use_again(&other, "43").await;
    account.connect_by_token().await.unwrap();
    let e = trade(&copy, "OrderSend").await.unwrap_err();
    assert_eq!(e.code(), "CONNECTION_REUSED");
}

#[tokio::test]
async fn all_connections_are_closed_at_the_same_time() {
    let b = bench();
    sign_in(&b.account).await;
    for _ in 0..4 {
        b.account.connect("43").await.unwrap();
    }
    b.fake.state().disconnect_delay = Duration::from_millis(500);
    let start = std::time::Instant::now();
    drop(b.account.disconnect_guard());
    assert!(start.elapsed() < Duration::from_millis(1500));
    assert_eq!(b.fake.state().closed.len(), 5);
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn the_same_request_id_on_two_connections_is_not_mixed_up() {
    let b = bench();
    sign_in(&b.account).await;
    let mut order = cancel();
    order.client_request_id = "signal-0001".into();
    let first = b.account.order_cancel(order.clone()).await.unwrap();
    b.account.connect("43").await.unwrap();
    let second = b.account.order_cancel(order.clone()).await.unwrap();
    assert_ne!(first.connection_id, second.connection_id);
    for sent in [&first, &second] {
        let found = b.service.wait_for_result(sent).await.unwrap();
        assert_eq!(found.connection_id, sent.connection_id);
        let asked = b.fake.state().header("GetCommand", "id").unwrap();
        assert_eq!(asked, sent.connection_id);
    }
    // A plain command does not know where it was sent: never guess.
    b.fake.state().forget_calls();
    let plain: Command = first.clone().into();
    let e = refused(b.service.wait_for_result(&plain).await);
    assert_eq!(e.code, "AMBIGUOUS_REQUEST_ID");
    assert_eq!(e.client_request_id.as_deref(), Some("signal-0001"));
    let nowhere = TradeOutcomeUnknown::new("OrderCancel", "signal-0001", "");
    let e = refused(b.service.resolve_outcome(&nowhere).await);
    assert_eq!(e.code, "AMBIGUOUS_REQUEST_ID");
    assert!(b.fake.state().calls().is_empty());
    let place =
        metarpc_tradelocker::Unresolved::from(&plain).at_connection(first.connection_id.as_str());
    let found = b.service.wait_for_result(place).await.unwrap();
    assert_eq!(found.connection_id, first.connection_id);
    // The same id twice on one connection is fine.
    b.account.order_cancel(order).await.unwrap();
    b.service.wait_for_result(&second).await.unwrap();
}

// -------------------------------------------------------------------- stopping

#[tokio::test]
async fn a_loop_that_is_stopped_sends_no_further_trade() {
    let b = bench();
    b.service.symbol("EURUSD").await.unwrap();
    b.fake.state().trade_delay = Duration::from_millis(300);
    let sugar = b.sugar.clone();
    let task = tokio::spawn(async move {
        loop {
            sugar.close_all(None).await.unwrap();
            sugar.buy_market("EURUSD", 1).await.unwrap();
        }
    });
    b.fake.started.notified().await;
    b.fake.started.notified().await; // the second close is on its way
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(b.fake.state().count("OrderSend"), 0);
    assert_eq!(b.fake.state().count("PositionClose"), 2);
    // Nothing is lost: the first close with its answer, the second as unknown.
    let sent = b.account.sent_trades();
    assert_eq!(sent.len(), 2);
    let answer = sent[0].answer.as_ref().unwrap();
    assert_eq!(answer.client_request_id, sent[0].client_request_id);
    assert!(sent[1].answer.is_none());
    let dropped = b.account.take_dropped_trades();
    assert_eq!(dropped[0].client_request_id, sent[1].client_request_id);
}

#[tokio::test]
async fn closing_the_account_stops_close_all() {
    let b = bench();
    b.fake.state().trade_delay = Duration::from_millis(300);
    let task = tokio::spawn(b.sugar.close_all(None));
    b.fake.started.notified().await;
    b.account.close();
    let results = task.await.unwrap().unwrap();
    assert!(matches!(results[0].outcome, CloseOutcome::Answered(_)));
    assert!(matches!(
        &results[1].outcome,
        CloseOutcome::Failed(Error::Closed)
    ));
    assert!(matches!(results[2].outcome, CloseOutcome::NotAttempted));
    assert_eq!(b.fake.state().count("PositionClose"), 1);
}

#[tokio::test]
async fn closing_the_account_keeps_the_request_id_of_a_sent_order() {
    let b = bench();
    b.service.symbol("EURUSD").await.unwrap();
    b.fake.state().command_state = CommandState::Submitted;
    let task = tokio::spawn(b.sugar.buy_market_and_wait("EURUSD", 1));
    b.fake.started.notified().await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    b.account.close();
    let Err(Error::TradeOutcomeUnknown(e)) = task.await.unwrap() else {
        panic!("no TradeOutcomeUnknown")
    };
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    assert_eq!(e.client_request_id, sent.client_request_id);
    assert!(e.source().is_some());
    let result = b.service.resolve_outcome(&e).await;
    assert!(matches!(result, Err(Error::TradeOutcomeUnknown(_))));
    let result = b.service.wait_for_result(&e).await;
    assert!(matches!(result, Err(Error::TradeOutcomeUnknown(_))));
    assert!(b.account.take_dropped_trades().is_empty());
}

#[tokio::test]
async fn an_error_after_the_order_was_sent_keeps_its_request_id() {
    let b = bench();
    // The position that appears has a number nobody can read.
    b.fake.state().trade_position_id = "n1";
    b.fake.state().new_positions = vec![fake::position("n1", "7", "buy", "many")];
    let e = b.sugar.buy_market_and_wait("EURUSD", 1).await.unwrap_err();
    let Error::TradeOutcomeUnknown(e) = e else {
        panic!("{e:?}")
    };
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    assert_eq!(e.client_request_id, sent.client_request_id);
}

#[tokio::test]
async fn dropping_buy_and_wait_after_the_order_was_sent_keeps_its_request_id() {
    let b = bench();
    b.fake.state().command_state = CommandState::Submitted;
    let limit = Duration::from_millis(1500);
    let order = b.sugar.buy_market_and_wait("EURUSD", 1);
    assert!(tokio::time::timeout(limit, order).await.is_err());
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    let dropped = b.account.take_dropped_trades();
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].client_request_id, sent.client_request_id);
    assert_eq!(b.fake.state().count("OrderSend"), 1);
}

// -------------------------------------------------------------------- stopped after an unclear answer, without timers

const NOT_FINAL: [CommandState; 4] = [
    CommandState::Accepted,
    CommandState::Dispatching,
    CommandState::Submitted,
    CommandState::ExecutionUnknown,
];
const FINAL: [CommandState; 3] = [
    CommandState::Completed,
    CommandState::Rejected,
    CommandState::ExpiredBeforeDispatch,
];

fn hold() -> Arc<tokio::sync::Notify> {
    Arc::new(tokio::sync::Notify::new())
}

/// The request ids of the trades that nobody waits for any more.
fn unknown(b: &Bench) -> Vec<String> {
    let dropped = b.account.take_dropped_trades();
    let mut ids: Vec<String> = dropped.into_iter().map(|t| t.client_request_id).collect();
    ids.sort();
    ids
}

/// The request ids of the trades that were sent.
fn sent(b: &Bench) -> Vec<String> {
    let sent = b.account.sent_trades();
    sent.into_iter().map(|t| t.client_request_id).collect()
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

/// Runs a call until the service has reached the place where the test holds it, and drops it there.
async fn drop_when_held<T>(b: &Bench, call: impl std::future::Future<Output = T>) {
    tokio::select! {
        biased;
        () = b.fake.started.notified() => {}
        _ = call => panic!("it was not held"),
    }
}

/// Runs a call until this many trades are sent, and drops it before the last one can have arrived.
async fn drop_before_it_leaves<T>(
    b: &Bench,
    trades: usize,
    call: impl std::future::Future<Output = T>,
) {
    let mut call = Box::pin(call);
    while b.account.sent_trades().len() < trades {
        assert!(futures_util::poll!(&mut call).is_pending());
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn close_all_that_is_stopped_before_the_first_close_is_no_unknown_trade() {
    let b = bench();
    drop(b.sugar.close_all(None)); // never started
    assert!(b.fake.state().calls().is_empty());
    b.fake.state().hold_reads.insert("OpenedOrders", hold());
    drop_when_held(&b, b.sugar.close_all(None)).await;
    assert!(unknown(&b).is_empty() && sent(&b).is_empty());
    assert_eq!(b.fake.state().count("PositionClose"), 0);
}

#[tokio::test]
async fn a_close_that_is_cut_is_unknown_wherever_it_was() {
    // Before it leaves.
    for first in [1, 2] {
        let b = bench();
        drop_before_it_leaves(&b, first, b.sugar.close_all(None)).await;
        let all = sent(&b);
        assert_eq!(all.len(), first);
        assert!(unknown(&b).contains(&all[first - 1]));
    }
    // At the server, and with the answer on its way: the first, one between, the last.
    for place in 0..3 {
        for at_the_server in [true, false] {
            let b = bench();
            b.fake.state().trade_state = CommandState::Completed;
            let here = match at_the_server {
                true => fake::Hold::AtTheServer(hold()),
                false => fake::Hold::AnswerOnItsWay(hold()),
            };
            let mut holds = std::collections::VecDeque::from(vec![fake::Hold::Nowhere; place]);
            holds.push_back(here);
            b.fake.state().hold_trades = holds;
            drop_when_held(&b, b.sugar.close_all(None)).await;
            let all = sent(&b);
            assert_eq!(all.len(), place + 1);
            assert_eq!(unknown(&b), all[place..], "{place} {at_the_server}"); // the others are final
                                                                              // All results so far are there.
            let answers = b
                .account
                .sent_trades()
                .into_iter()
                .map(|t| t.answer.is_some());
            let answers: Vec<bool> = answers.collect();
            assert_eq!(answers[..place], vec![true; place]);
            assert!(!answers[place]);
        }
    }
}

#[tokio::test]
async fn close_all_that_is_stopped_after_an_answer_that_is_not_final_reports_it_as_unknown() {
    for state in NOT_FINAL.into_iter().chain(FINAL) {
        // Between the closes: the second one is at the server.
        let b = bench();
        b.fake.state().trade_states = [state].into();
        b.fake.state().trade_state = CommandState::Completed;
        b.fake.state().hold_trades = [fake::Hold::Nowhere, fake::Hold::AtTheServer(hold())].into();
        if state == CommandState::ExecutionUnknown {
            // It ends by itself, and says everything.
            let results = b.sugar.close_all(None).await.unwrap();
            let CloseOutcome::Answered(first) = &results[0].outcome else {
                panic!("{:?}", results[0]);
            };
            assert_eq!(first.state(), state);
            assert_eq!(first.client_request_id, results[0].client_request_id);
            assert!(matches!(results[1].outcome, CloseOutcome::NotAttempted));
            assert_eq!(b.fake.state().count("PositionClose"), 1);
            assert!(unknown(&b).is_empty()); // the caller has it
            continue;
        }
        drop_when_held(&b, b.sugar.close_all(None)).await;
        let all = sent(&b);
        assert_eq!(all.len(), 2);
        let wanted = match NOT_FINAL.contains(&state) {
            true => sorted(all.clone()),
            false => all[1..].to_vec(),
        };
        let lost = b.account.take_dropped_trades();
        for lost in &lost {
            assert_eq!(lost.operation, "PositionClose");
            assert_eq!(lost.connection_id, b.account.id());
        }
        let ids = lost.into_iter().map(|t| t.client_request_id).collect();
        assert_eq!(sorted(ids), wanted, "{state:?}");
        let answer = b.account.sent_trades().remove(0).answer.unwrap();
        assert_eq!(answer.state(), state);
        // The task that runs it is aborted: the same.
        let b = bench();
        b.fake.state().trade_states = [state].into();
        b.fake.state().hold_trades = [fake::Hold::Nowhere, fake::Hold::AtTheServer(hold())].into();
        let task = tokio::spawn(b.sugar.close_all(None));
        b.fake.started.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            unknown(&b).len(),
            1 + usize::from(NOT_FINAL.contains(&state)),
            "{state:?}"
        );
        // After the last: the caller has all results.
        let b = bench();
        b.fake.state().trade_state = state;
        let results = b.sugar.close_all(None).await.unwrap();
        let ids: Vec<String> = results.into_iter().map(|r| r.client_request_id).collect();
        assert_eq!(ids, sent(&b));
        assert!(unknown(&b).is_empty());
    }
    // The answer was lost: it ends by itself, and says everything.
    let b = bench();
    b.fake.state().trade_script = [Some((StatusCode::Unavailable, "lost"))].into();
    let results = b.sugar.close_all(None).await.unwrap();
    let CloseOutcome::Failed(Error::TradeOutcomeUnknown(e)) = &results[0].outcome else {
        panic!("{:?}", results[0]);
    };
    assert_eq!(sent(&b), [e.client_request_id.as_str()]);
}

#[tokio::test]
async fn close_all_of_a_closed_account_never_calls_a_sent_close_stopped() {
    // Before anything: the plain error.
    let b = bench();
    b.account.close();
    let e = b.sugar.close_all(None).await.unwrap_err();
    assert!(matches!(e, Error::Closed), "{e:?}");
    // While it reads the positions: still nothing was sent.
    let b = bench();
    let read = hold();
    b.fake
        .state()
        .hold_reads
        .insert("OpenedOrders", read.clone());
    let task = tokio::spawn(b.sugar.close_all(None));
    b.fake.started.notified().await;
    b.account.close();
    read.notify_one();
    let results = task.await.unwrap().unwrap();
    assert!(matches!(
        &results[0].outcome,
        CloseOutcome::Failed(Error::Closed)
    ));
    assert!(results.iter().all(|r| r.client_request_id.is_empty()));
    assert!(sent(&b).is_empty() && unknown(&b).is_empty());
    // During the first close: it finishes, and its answer is in the results with its request id.
    for state in NOT_FINAL.into_iter().chain(FINAL) {
        for lost in [false, true] {
            let b = bench();
            let close = hold();
            b.fake.state().trade_state = state;
            b.fake.state().hold_trades = [fake::Hold::AtTheServer(close.clone())].into();
            if lost {
                b.fake.state().trade_script = [Some((StatusCode::Unavailable, "lost"))].into();
            }
            let task = tokio::spawn(b.sugar.close_all(None));
            b.fake.started.notified().await;
            b.account.close();
            close.notify_one();
            let results = task.await.unwrap().unwrap();
            assert_eq!(sent(&b), [results[0].client_request_id.as_str()]);
            match &results[0].outcome {
                CloseOutcome::Answered(command) if !lost => assert_eq!(command.state(), state),
                CloseOutcome::Failed(Error::TradeOutcomeUnknown(e)) if lost => {
                    assert_eq!(e.client_request_id, results[0].client_request_id);
                }
                other => panic!("{other:?}"),
            }
            assert_eq!(results[1].client_request_id, "");
            assert_eq!(b.fake.state().count("PositionClose"), 1);
        }
    }
}

#[tokio::test]
async fn a_market_order_that_is_stopped_after_an_unclear_answer_is_unknown() {
    // Before it is sent: nothing.
    for read in ["Symbols", "OpenedOrders"] {
        let b = bench();
        b.fake.state().hold_reads.insert(read, hold());
        drop_when_held(&b, b.sugar.buy_market_and_wait("EURUSD", 1)).await;
        if read == "Symbols" {
            drop_when_held(&b, b.sugar.buy_market("EURUSD", 1)).await;
        } else {
            drop_when_held(&b, b.sugar.close("p1")).await;
        }
        assert!(sent(&b).is_empty() && unknown(&b).is_empty());
    }
    // During it.
    for helper in 0..3 {
        for place in 0..3 {
            let b = bench();
            let call: std::pin::Pin<Box<dyn std::future::Future<Output = ()>>> = match helper {
                0 => Box::pin(futures_util::FutureExt::map(
                    b.sugar.buy_market("EURUSD", 1),
                    drop,
                )),
                1 => Box::pin(futures_util::FutureExt::map(
                    b.sugar.buy_market_and_wait("EURUSD", 1),
                    drop,
                )),
                _ => Box::pin(futures_util::FutureExt::map(b.sugar.close("p1"), drop)),
            };
            match place {
                0 => drop_before_it_leaves(&b, 1, call).await,
                1 => {
                    b.fake.state().hold_trades = [fake::Hold::AtTheServer(hold())].into();
                    drop_when_held(&b, call).await;
                }
                _ => {
                    b.fake.state().hold_trades = [fake::Hold::AnswerOnItsWay(hold())].into();
                    drop_when_held(&b, call).await;
                }
            }
            assert_eq!(sent(&b).len(), 1);
            assert_eq!(unknown(&b), sent(&b), "{helper} {place}");
        }
    }
    // After an answer that is not final, while it asks for the result: dropped, or the account is closed.
    for state in NOT_FINAL {
        for closed in [false, true] {
            let b = bench();
            let question = hold();
            b.fake.state().trade_state = state;
            b.fake.state().command_state = state;
            b.fake.state().hold_trades = [fake::Hold::Nowhere].into();
            b.fake
                .state()
                .hold_reads
                .insert("GetCommand", question.clone());
            if !closed {
                drop_when_held(&b, b.sugar.buy_market_and_wait("EURUSD", 1)).await;
                assert_eq!(unknown(&b), sent(&b), "{state:?}");
                continue;
            }
            let task = tokio::spawn(b.sugar.buy_market_and_wait("EURUSD", 1));
            b.fake.started.notified().await;
            b.account.close();
            question.notify_one();
            let e = task.await.unwrap().unwrap_err();
            let Error::TradeOutcomeUnknown(e) = e else {
                panic!("{e:?}");
            };
            assert_eq!([e.client_request_id], sent(&b)[..], "{state:?}");
        }
    }
    // The account is closed before anything is sent: the plain error.
    let b = bench();
    let options = OrderOptions::default();
    let order = b
        .service
        .prepare_order("EURUSD", Side::Buy, 1, options)
        .await
        .unwrap();
    b.account.close();
    let e = order.send_and_wait().await.unwrap_err();
    assert!(matches!(e, Error::Closed), "{e:?}");
    for e in [
        b.sugar.buy_market("EURUSD", 1).await.unwrap_err(),
        b.sugar.buy_market_and_wait("EURUSD", 1).await.unwrap_err(),
        b.sugar.close_units("p1", 1).await.unwrap_err(),
    ] {
        assert!(matches!(e, Error::Closed), "{e:?}");
    }
    assert!(sent(&b).is_empty() && unknown(&b).is_empty());
}

// -------------------------------------------------------------------- netting

#[tokio::test]
async fn an_order_can_change_an_older_position() {
    let b = bench();
    let position = |side, quantity| vec![fake::position("p1", "7", side, quantity)];
    b.fake.state().trade_position_id = "p1";
    // It added 500 to 1000.50.
    b.fake.state().new_positions = position("buy", "1500.50");
    let fill = b.sugar.buy_market_and_wait("EURUSD", 500).await.unwrap();
    assert!(fill.existed_before);
    assert_eq!(fill.filled, Some(d("500")));
    assert_eq!(fill.quantity().unwrap(), Some(d("1500.50")));
    // It went against it: nobody can tell how much was filled.
    b.fake.state().new_positions = position("buy", "1000");
    let fill = b.sugar.sell_market_and_wait("EURUSD", 500).await.unwrap();
    assert!(fill.existed_before);
    assert_eq!(fill.filled, None);
    // It grew, but this order was a sell: something else did that.
    b.fake.state().new_positions = position("buy", "1200");
    let fill = b.sugar.sell_market_and_wait("EURUSD", 500).await.unwrap();
    assert!(fill.existed_before);
    assert_eq!(fill.filled, None);
    // It turned it around.
    b.fake.state().new_positions = position("sell", "300");
    let fill = b.sugar.sell_market_and_wait("EURUSD", 1300).await.unwrap();
    assert!(fill.existed_before);
    assert_eq!(fill.filled, None);
    // Something else added to it as well: more than this order could.
    b.fake.state().new_positions = position("sell", "1300");
    let fill = b.sugar.sell_market_and_wait("EURUSD", 500).await.unwrap();
    assert!(fill.position.is_some() && fill.existed_before);
    assert_eq!(fill.filled, None);
    // Without an id nobody can tell, also when only one has changed and by exactly this much.
    b.fake.state().trade_position_id = "";
    b.fake.state().new_positions = position("sell", "1700");
    let fill = b.sugar.sell_market_and_wait("EURUSD", 400).await.unwrap();
    assert_eq!((fill.position, fill.filled), (None, None));
    assert_eq!(fill.candidates[0].id, "p1");
    assert!(fill.older_changed.is_empty());
}

#[tokio::test]
async fn an_older_position_that_is_gone_or_smaller_is_reported() {
    let b = bench(); // it has p1, a buy of 1000.50
    b.fake.state().trade_position_id = "";
    let after = |quantity| vec![fake::position("p1", "7", "buy", quantity)];
    b.fake.state().new_positions = after("400.50");
    let fill = b.sugar.sell_market_and_wait("EURUSD", 600).await.unwrap();
    assert_eq!((fill.position, fill.filled), (None, None));
    assert_eq!(
        fill.older_changed[0].quantity.as_ref().unwrap().value,
        "1000.50"
    );
    // Gone.
    b.fake.state().new_positions = after("0");
    let fill = b.sugar.sell_market_and_wait("EURUSD", 400).await.unwrap();
    assert_eq!((fill.position, fill.filled), (None, None));
    assert_eq!(
        fill.older_changed[0].quantity.as_ref().unwrap().value,
        "400.50"
    );
    assert!(fill.candidates.is_empty());
    // With an id too: this order turned it around.
    b.fake.state().new_positions = after("100");
    b.sugar.buy_market_and_wait("EURUSD", 100).await.unwrap();
    b.fake.state().trade_position_id = "n9";
    let other = fake::position("q9", "8", "buy", "1");
    b.fake.state().positions.push(other);
    let turned = fake::position("n9", "7", "sell", "50");
    let gone = fake::position("p1", "7", "buy", "0");
    let other_gone = fake::position("q9", "8", "buy", "0");
    b.fake.state().new_positions = vec![gone, turned, other_gone];
    let fill = b.sugar.sell_market_and_wait("EURUSD", 150).await.unwrap();
    assert_eq!(fill.position.unwrap().id, "n9");
    assert_eq!(fill.older_changed.len(), 1); // not q9: another symbol
    assert_eq!(fill.older_changed[0].id, "p1");
}

#[tokio::test]
async fn a_position_of_another_trade_is_never_adopted() {
    let b = bench();
    let new = |id, quantity| vec![fake::position(id, "7", "buy", quantity)];
    // The broker filled nothing. Meanwhile another program bought, also exactly as much.
    b.fake.state().trade_position_id = "";
    for (id, quantity) in [("x1", "5000"), ("x2", "1000")] {
        b.fake.state().new_positions = new(id, quantity);
        let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
        assert_eq!((fill.position, fill.filled), (None, None));
        assert!(!fill.existed_before);
        assert_eq!(fill.candidates[0].id, id);
    }
    // Rejected: it never gets a position, whatever the command says.
    b.fake.state().trade_position_id = "x1";
    b.fake.state().trade_state = CommandState::Rejected;
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!((fill.position, fill.filled), (None, None));
    assert!(fill.candidates.is_empty());
    // With its id, but larger than ordered: nobody can tell.
    b.fake.state().trade_state = CommandState::Completed;
    b.fake.state().trade_position_id = "x3";
    b.fake.state().new_positions = new("x3", "6000");
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!(fill.position.unwrap().id, "x3");
    assert_eq!(fill.filled, None);
    // The position that the command confirms counts as its id.
    b.fake.state().trade_position_id = "";
    b.fake.state().confirmed_position = new("x4", "900").pop();
    b.fake.state().new_positions = [new("x4", "900"), new("x5", "900")].concat();
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!(fill.position.unwrap().id, "x4");
    assert_eq!(fill.filled, Some(d("900")));
    assert!(fill.candidates.is_empty());
}

// -------------------------------------------------------------------- runtimes

#[test]
fn an_account_works_in_several_runtimes() {
    let (fake, server) = fake::start();
    let account = account_at(&server.address);
    let sugar = TradeLockerSugar::from(account.clone());
    let run = |work: &dyn Fn(&tokio::runtime::Runtime)| {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        work(&runtime);
    };
    run(&|r| r.block_on(sign_in(&account)));
    run(&|r| {
        r.block_on(sugar.buy_market("EURUSD", 1)).unwrap();
    });
    run(&|r| {
        r.block_on(account.account_summary()).unwrap();
    });
    run(&|r| assert!(r.block_on(account.disconnect_all()).is_empty()));
    assert_eq!(fake.state().count("OrderSend"), 1);
    assert_eq!(fake.state().count("Disconnect"), 1);
}

#[test]
fn without_a_runtime_nothing_is_sent() {
    let (fake, server) = fake::start();
    let account = account_at(&server.address);
    let sugar = TradeLockerSugar::from(account.clone());
    let failed = |work: std::pin::Pin<Box<dyn std::future::Future<Output = Error>>>| {
        futures_util::FutureExt::now_or_never(work).expect("it waited")
    };
    let (a, s) = (account.clone(), sugar.clone());
    let all = [
        failed(Box::pin(
            async move { a.account_summary().await.unwrap_err() },
        )),
        failed(Box::pin(async move {
            s.buy_market("EURUSD", 1).await.unwrap_err()
        })),
        {
            let a = account.clone();
            failed(Box::pin(async move {
                a.order_cancel(cancel()).await.unwrap_err()
            }))
        },
        {
            let a = account.clone();
            failed(Box::pin(async move { a.connect("42").await.unwrap_err() }))
        },
        {
            let a = account.clone();
            failed(Box::pin(async move {
                a.disconnect_from("x").await.unwrap_err()
            }))
        },
        {
            let s = sugar.clone();
            failed(Box::pin(async move {
                s.service().resolve_outcome(&stored()).await.unwrap_err()
            }))
        },
        {
            let a = account.clone();
            failed(Box::pin(async move {
                a.on_account().next().await.unwrap().unwrap_err()
            }))
        },
    ];
    for error in all {
        assert!(matches!(error, Error::NoRuntime), "{error:?}");
    }
    assert!(fake.state().calls().is_empty());
    assert!(account.connection_ids().is_empty());
    assert!(account.sent_trades().is_empty());
}

#[tokio::test]
async fn an_id_of_the_caller_is_sent_on_connect_but_never_on_authenticate() {
    let b = bench();
    let builder = TradeLockerAccount::builder().api_key("key-1").id(GUID);
    let account = builder.grpc_server(&b.server.address).build().unwrap();
    assert_eq!(account.id(), GUID);
    for _ in 0..2 {
        let request = AuthenticationRequest::default();
        account.authenticate(request).await.unwrap();
        account.connect("42").await.unwrap();
        let s = b.fake.state();
        assert_eq!(s.header("Authenticate", "id"), None);
        assert_eq!(s.header("Connect", "id").unwrap(), GUID);
    }
}

#[tokio::test]
async fn a_refused_connect_keeps_the_reason_and_is_not_retried() {
    let b = bench();
    let e = refused(b.account.connect_with_grant("42", "wrong").await);
    assert_eq!(e.code, "GRANT_NOT_FOUND");
    assert_eq!(e.status_code, StatusCode::NotFound);
    assert_eq!(e.message, "GRANT_NOT_FOUND: sign in again");
    assert_eq!(b.fake.state().count("Connect"), 1);
    assert_eq!((b.account.id(), b.account.grant_id()), Default::default());
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn a_connect_without_a_connection_is_an_error() {
    let b = bench();
    b.fake.state().no_connection = true;
    let e = refused(b.account.connect_with_grant("42", "grant-1").await);
    assert_eq!(e.code, "INTERNAL");
    assert_eq!(b.account.id(), "");
}

#[tokio::test]
async fn sign_in_and_connection_calls_are_sent_once() {
    let b = bench();
    b.fake.state().fail_all = Some(StatusCode::Unavailable);
    let request = AuthenticationRequest::default();
    let codes = [
        refused(b.account.authenticate(request).await),
        refused(b.account.connect("42").await),
        refused(b.account.reconnect(true).await),
        refused(b.account.disconnect().await),
    ];
    for (name, e) in ["Authenticate", "Connect", "Reconnect", "Disconnect"]
        .iter()
        .zip(codes)
    {
        assert_eq!(e.code, "SERVICE_STARTING", "{name}");
        assert_eq!(b.fake.state().count(name), 1, "{name}");
    }
}

#[tokio::test]
async fn the_settings_are_checked() {
    let account = TradeLockerAccount::new("k").unwrap();
    assert_eq!(account.grpc_server(), "tl.mrpc.pro:443");
    assert_eq!(account.call_timeout(), Duration::from_secs(30));
    let builder = TradeLockerAccount::builder;
    assert!(is_invalid(builder().id("not-a-guid").build()));
    assert!(is_invalid(builder().grpc_server("user@h:1").build()));
    assert!(is_invalid(
        builder().grpc_server("http://example.com").build()
    ));
    for bad in [
        Duration::ZERO,
        Duration::from_nanos(1),
        Duration::from_secs(86_401),
        Duration::MAX,
    ] {
        assert!(is_invalid(builder().stream_silence(bad).build()));
        assert!(is_invalid(builder().call_timeout(bad).build()));
    }
    assert!(is_invalid(builder().call_timeout(Duration::ZERO).build()));
    assert!(is_invalid(builder().api_key("a\nb").build()));
}

#[tokio::test]
async fn a_closed_account_is_not_opened_again() {
    let b = bench();
    b.account.symbols().await.unwrap();
    b.account.close();
    assert!(matches!(b.account.symbols().await, Err(Error::Closed)));
    for operation in TRADES {
        let result = trade(&b.account, operation).await;
        assert!(matches!(result, Err(Error::Closed)), "{operation}");
    }
    assert!(b.account.on_account().next().await.is_none());
    assert_eq!(
        b.fake.state().calls(),
        HashMap::from([("Symbols".to_string(), 1)])
    );
    assert!(b.account.take_dropped_trades().is_empty());
}

#[tokio::test]
async fn debug_output_holds_no_secrets() {
    let builder = TradeLockerAccount::builder().api_key("secret-key").id(GUID);
    let account = builder.clone().build().unwrap();
    let request = AuthenticationRequest {
        access_token: "secret-token".into(),
        password: "secret-password".into(),
        email: "me@secret".into(),
        ..Default::default()
    };
    let service = TradeLockerService::new(account.clone());
    let guid = GUID.to_string();
    let data = ConnectionData {
        id: guid.clone(),
        ..Default::default()
    };
    let repaired = ReconnectData {
        id: guid.clone(),
        ..Default::default()
    };
    let signed_in = AuthenticationReply {
        grant_id: "secret-grant".into(),
        ..Default::default()
    };
    let connect = ConnectRequest {
        grant_id: "secret-grant".into(),
        account_id: "a \"quote\"".into(),
    };
    assert!(format!("{connect:?}").contains(r#"a \"quote\""#));
    let lost = TradeOutcomeUnknown::new("OrderSend", "request-1", GUID);
    let pending = metarpc_tradelocker::Unresolved::from(&lost);
    let events = account.on_account();
    for text in [
        format!("{data:?} {data:#?}"),
        format!(
            "{:?}",
            ConnectionReply {
                data: Some(data.clone())
            }
        ),
        format!(
            "{:?}",
            ReconnectReply {
                data: Some(repaired)
            }
        ),
        format!("{signed_in:?} {connect:?}"),
        format!("{lost:?} {lost:#?} {lost} {pending:?}"),
        format!("{:?}", Error::from(lost.clone())),
        format!("{events:?} {:?}", events.stopper()),
        format!("{:?}", account.disconnect_guard()),
        format!("{builder:?}"),
        format!("{account:?}"),
        format!("{service:?}"),
        format!("{:?}", TradeLockerSugar::new(service.clone())),
        format!("{request:?}"),
    ] {
        assert!(!text.contains("secret") && !text.contains(GUID), "{text}");
    }
}

#[tokio::test]
async fn debug_output_of_answers_and_errors_holds_no_connection_id() {
    let b = bench();
    sign_in(&b.account).await;
    let id = b.account.id();
    let sent = b.sugar.buy_market("EURUSD", 1).await.unwrap();
    let results = b.sugar.close_all(None).await.unwrap();
    b.fake.state().trade_failure = Some(StatusCode::PermissionDenied);
    let e = trade(&b.account, "OrderCancel").await.unwrap_err();
    assert_eq!(e.connection_id(), Some(&*id));
    b.fake.state().fail_all = Some(StatusCode::Unavailable);
    let failed = b.account.disconnect_all().await;
    assert_eq!(failed[0].connection_id, id);
    let all = format!(
        "{sent:?} {results:?} {e:?} {e} {failed:?} {:?}",
        b.account.sent_trades()
    );
    assert!(!all.contains(&id) && !all.contains("key-1"), "{all}");
    assert_eq!(sent.connection_id, id);
}

// -------------------------------------------------------------------- reads

#[tokio::test]
async fn reads_are_retried_twice_at_most() {
    let b = bench();
    b.fake.state().fail_reads = 2;
    let symbols = b.account.symbols().await.unwrap();
    assert_eq!(symbols.instruments.len(), 2);
    assert_eq!(b.fake.state().count("Symbols"), 3);
    b.fake.state().fail_reads = 5;
    b.fake.state().forget_calls();
    assert_eq!(refused(b.account.symbols().await).code, "SERVICE_STARTING");
    assert_eq!(b.fake.state().count("Symbols"), 3);
}

#[tokio::test]
async fn a_read_is_retried_on_unavailable_only() {
    let b = bench();
    for status in [
        StatusCode::Internal,
        StatusCode::Unknown,
        StatusCode::DeadlineExceeded,
        StatusCode::ResourceExhausted,
        StatusCode::Cancelled,
    ] {
        b.fake.state().fail_all = Some(status);
        b.fake.state().forget_calls();
        assert_eq!(refused(b.account.symbols().await).status_code, status);
        assert_eq!(b.fake.state().count("Symbols"), 1, "{status:?}");
    }
}

#[tokio::test]
async fn a_read_is_retried_when_the_connection_breaks() {
    for wire in [
        fake::Wire::Refused,
        fake::Wire::Cut,
        fake::Wire::GoAway,
        fake::Wire::BadGateway,
    ] {
        let (seen, server) = fake::start_wire(wire);
        let e = refused(account_at(&server.address).symbols().await);
        assert_eq!(e.status_code, StatusCode::Unavailable, "{wire:?}");
        assert_eq!(seen.lock().unwrap().len(), 3, "{wire:?}");
    }
}

#[tokio::test]
async fn a_redirect_is_not_followed() {
    let (seen, server) = fake::start_wire(fake::Wire::Redirect);
    let account = account_at(&server.address);
    assert_eq!(refused(account.symbols().await).code, "HTTP_307");
    sign_in_refused(&account).await;
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert!(seen[1].ends_with("/Authenticate"));
}

async fn sign_in_refused(account: &TradeLockerAccount) {
    let request = AuthenticationRequest::default();
    let e = refused(account.authenticate(request).await);
    assert_eq!(e.code, "HTTP_307");
}

#[tokio::test]
async fn a_detail_of_one_token_is_the_code() {
    let b = bench();
    for (code, detail) in [
        (StatusCode::FailedPrecondition, "REAUTHENTICATION_REQUIRED"),
        (StatusCode::FailedPrecondition, "RATE_LIMITED"),
        (StatusCode::FailedPrecondition, "HTTP_401"),
    ] {
        b.fake.state().summary_failure = Some((code, detail));
        let e = refused(b.account.account_summary().await);
        assert_eq!((&*e.code, e.status_code), (detail, code));
    }
}

#[tokio::test]
async fn the_time_limit_of_a_read_counts_its_retries() {
    let b = bench();
    b.fake.state().fail_reads = 99;
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    let limit = Duration::from_millis(650);
    let account = builder.call_timeout(limit).build().unwrap();
    let _ = account.get_capabilities().await; // opens the channel
    refused(account.symbols().await);
    // The second wait would end after the limit.
    assert_eq!(b.fake.state().count("Symbols"), 2);
}

#[tokio::test]
async fn a_read_ends_within_its_time_limit() {
    // A server that accepts connections and never answers.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let builder = TradeLockerAccount::builder().grpc_server(&address);
    let limit = Duration::from_millis(500);
    let account = builder.call_timeout(limit).build().unwrap();
    for _ in 0..3 {
        let start = std::time::Instant::now();
        let e = refused(account.account_summary().await);
        assert_eq!(e.status_code, StatusCode::DeadlineExceeded);
        assert!(start.elapsed() < Duration::from_secs(3));
    }
    // After a timeout the next call tries a new link.
    listener.set_nonblocking(true).unwrap();
    let mut links = 0;
    while listener.accept().is_ok() {
        links += 1;
    }
    assert_eq!(links, 3);
}

#[tokio::test]
async fn a_service_that_cannot_be_reached_is_unavailable() {
    let (_, server) = fake::start();
    let account = account_at(&server.address);
    drop(server);
    assert_eq!(refused(account.symbols().await).code, "UNAVAILABLE");
}

#[tokio::test]
async fn every_read_reaches_its_method() {
    let b = bench();
    let a = &b.account;
    let history = HistoryRequest {
        from_ms: 1,
        to_ms: 2,
        ..Default::default()
    };
    let margin = RequiredMarginRequest {
        symbol_id: "7".into(),
        side: "buy".into(),
        quantity: Some(dec(1)),
    };
    sign_in(a).await;
    let connection = a.connect_by_token().await.unwrap().data.unwrap();
    assert_eq!(connection.id, a.id());
    let repaired = a.reconnect(true).await.unwrap().data.unwrap();
    assert!(repaired.link_was_recreated);
    let checked = a.reconnect(false).await.unwrap().data.unwrap();
    assert!(!checked.link_was_recreated);
    let sent: ReconnectRequest = b.fake.state().request("Reconnect");
    assert_eq!(sent.force_reconnection, None);
    assert_eq!(a.get_capabilities().await.unwrap().provider, "fake");
    assert_eq!(a.history(history).await.unwrap().deals[0].id, "d1");
    let sent: HistoryRequest = b.fake.state().request("History");
    assert_eq!((sent.from_ms, sent.to_ms), (1, 2));
    let entries = a.journal().await.unwrap().entries;
    assert_eq!(entries[0].kind, "connection");
    assert_eq!(a.symbol_info("7").await.unwrap().id, "7");
    assert_eq!(a.quote("7").await.unwrap().symbol_id, "7");
    assert_eq!(a.required_margin(margin).await.unwrap().currency, "USD");
    let bars = BarsRequest {
        symbol_id: "7".into(),
        period: "M1".into(),
        ..Default::default()
    };
    assert_eq!(a.bars(bars).await.unwrap().bars[0].timestamp_ms, 1);
    a.disconnect().await.unwrap();
    assert_eq!(b.fake.state().count("Disconnect"), 1);
}

#[tokio::test]
async fn the_helpers_ask_for_as_much_as_is_allowed() {
    let b = bench();
    b.service.history(1, 2).await.unwrap();
    let sent: HistoryRequest = b.fake.state().request("History");
    assert_eq!((sent.from_ms, sent.to_ms, sent.limit), (1, 2, 1000));
    b.service.bars("EURUSD", "H1", 1, 2).await.unwrap();
    let sent: BarsRequest = b.fake.state().request("Bars");
    assert_eq!((&*sent.symbol_id, &*sent.period), ("7", "H1"));
    assert_eq!((sent.from_ms, sent.to_ms, sent.limit), (1, 2, 1000));
}

#[tokio::test]
async fn a_missing_price_is_none_and_symbols_are_read_once() {
    let b = bench();
    let quote = b.service.quote("eurusd").await.unwrap();
    let expected = BidAsk {
        bid: Some(d("1.10001")),
        ask: None,
    };
    assert_eq!(quote, expected);
    b.service.quote("7").await.unwrap();
    b.service.clone().quote("EURUSD").await.unwrap();
    assert_eq!(b.fake.state().count("Symbols"), 1);
}

#[tokio::test]
async fn a_failed_symbol_list_is_asked_for_again() {
    let b = bench();
    b.fake.state().fail_reads = 3;
    let e = refused(b.service.symbol("EURUSD").await);
    assert_eq!(e.code, "SERVICE_STARTING");
    assert_eq!(b.service.symbol("EURUSD").await.unwrap().id, "7");
}

#[tokio::test]
async fn positions_can_be_filtered_by_symbol() {
    let b = bench();
    assert_eq!(b.service.positions(None).await.unwrap().len(), 3);
    let found = b.service.positions(Some("EURUSD")).await.unwrap();
    let ids: Vec<&str> = found.iter().map(|p| &*p.id).collect();
    assert_eq!(ids, ["p1", "p9"]);
    let e = refused(b.service.positions(Some("NOPE")).await);
    assert_eq!(e.code, "SYMBOL_NOT_FOUND");
}

// -------------------------------------------------------------------- trades

#[tokio::test]
async fn a_trade_that_lost_its_answer_is_never_sent_again() {
    let b = bench();
    for status in LOST {
        b.fake.state().trade_failure = Some(status);
        b.fake.state().forget_calls();
        let e = lost(b.sugar.buy_market("EURUSD", 1000).await);
        assert_eq!(b.fake.state().count("OrderSend"), 1, "{status:?}");
        assert_eq!(e.operation, "OrderSend");
        assert_eq!(e.status_code, status);
        assert!(e.source().is_some());
        let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
        assert_eq!(e.client_request_id, sent.client_request_id);
        assert_eq!(e.client_request_id.len(), 32);
        let hex = |c: char| c.is_ascii_hexdigit() && !c.is_uppercase();
        assert!(e.client_request_id.chars().all(hex));
        let found = b.service.resolve_outcome(&e).await.unwrap().unwrap();
        assert_eq!(found.state(), CommandState::Completed);
        assert_eq!(found.client_request_id, e.client_request_id);
        assert_eq!(found.operation, "OrderSend");
        assert_eq!(b.fake.state().count("OrderSend"), 1, "{status:?}");
        assert_eq!(Error::from(e).code(), "TRADE_OUTCOME_UNKNOWN");
    }
    assert!(b.account.take_dropped_trades().is_empty());
}

#[tokio::test]
async fn none_of_the_five_trading_calls_is_ever_sent_again() {
    let b = bench();
    for operation in TRADES {
        for status in LOST {
            b.fake.state().trade_failure = Some(status);
            b.fake.state().forget_calls();
            let e = lost(trade(&b.account, operation).await);
            assert_eq!((&*e.operation, e.status_code), (operation, status));
            let only = HashMap::from([(operation.to_string(), 1)]);
            assert_eq!(b.fake.state().calls(), only, "{status:?}");
        }
    }
}

#[tokio::test]
async fn nothing_below_the_sdk_sends_a_trade_again() {
    for wire in [
        fake::Wire::Refused,
        fake::Wire::Calm,
        fake::Wire::GoAway,
        fake::Wire::Cut,
        fake::Wire::NoMessage,
        fake::Wire::NoStatus,
        fake::Wire::Garbage,
        fake::Wire::BadGateway,
        fake::Wire::Forbidden,
        fake::Wire::Redirect,
        fake::Wire::Insecure,
        fake::Wire::GoAwayCalm,
        fake::Wire::Unauthorized,
        fake::Wire::NotFound,
        fake::Wire::BigHeaders,
    ] {
        for operation in TRADES {
            let (seen, server) = fake::start_wire(wire);
            let account = account_at(&server.address);
            let e = lost(trade(&account, operation).await);
            assert_eq!(e.operation, operation, "{wire:?}");
            assert!(e.client_request_id.len() == 32 && e.source().is_some());
            // Enough time for a second try to show up.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let path = format!("/tradelocker_api.v1.TradingHelper/{operation}");
            assert_eq!(*seen.lock().unwrap(), [path], "{wire:?}");
        }
    }
}

#[tokio::test]
async fn a_trade_that_timed_out_is_never_sent_again() {
    let b = bench();
    b.fake.state().trade_delay = Duration::from_secs(5);
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    let limit = Duration::from_millis(700);
    let account = builder.call_timeout(limit).build().unwrap();
    let _ = account.get_capabilities().await; // opens the channel
    for operation in TRADES {
        let e = lost(trade(&account, operation).await);
        assert_eq!(e.status_code, StatusCode::DeadlineExceeded);
        assert_eq!(b.fake.state().count(operation), 1);
    }
    assert!(account.take_dropped_trades().is_empty());
}

#[tokio::test]
async fn a_dropped_trade_keeps_its_request_id() {
    let b = bench();
    b.fake.state().trade_delay = Duration::from_secs(5);
    for operation in TRADES {
        let account = b.account.clone();
        let task = tokio::spawn(async move { trade(&account, operation).await });
        b.fake.started.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let dropped = b.account.take_dropped_trades();
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].operation, operation);
        assert_eq!(dropped[0].status_code, StatusCode::Cancelled);
        assert_eq!(dropped[0].client_request_id.len(), 32);
        assert!(b.account.take_dropped_trades().is_empty());
        b.fake.state().trade_failure = None;
        let found = b.service.resolve_outcome(&dropped[0]).await.unwrap();
        let found = found.unwrap();
        assert_eq!(found.client_request_id, dropped[0].client_request_id);
        assert_eq!(b.fake.state().count(operation), 1);
    }
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    let last: GetCommandRequest = b.fake.state().request("GetCommand");
    assert_ne!(sent.client_request_id, last.client_request_id);
}

#[tokio::test]
async fn a_timeout_around_a_trade_keeps_its_request_id() {
    let b = bench();
    b.service.symbol("EURUSD").await.unwrap();
    b.fake.state().trade_delay = Duration::from_secs(5);
    let limit = Duration::from_millis(500);
    let trade = b.sugar.buy_market("EURUSD", 1);
    assert!(tokio::time::timeout(limit, trade).await.is_err());
    let dropped = b.account.take_dropped_trades();
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].client_request_id, sent.client_request_id);
    assert_eq!(b.fake.state().count("OrderSend"), 1);
}

#[tokio::test]
async fn a_trade_that_was_never_started_is_not_kept() {
    let b = bench();
    drop(b.sugar.buy_market("EURUSD", 1));
    drop(trade(&b.account, "OrderCancel"));
    assert!(b.account.take_dropped_trades().is_empty());
    assert!(b.fake.state().calls().is_empty());
}

#[tokio::test]
async fn the_caller_can_choose_the_request_id_up_front() {
    let b = bench();
    let id = metarpc_tradelocker::new_request_id();
    let request = CancelOrderRequest {
        client_request_id: id.clone(),
        order_id: "o1".into(),
    };
    b.account.order_cancel(request).await.unwrap();
    let sent: CancelOrderRequest = b.fake.state().request("OrderCancel");
    assert_eq!(sent.client_request_id, id);
    let stored = TradeOutcomeUnknown::new("OrderCancel", id.as_str(), "");
    let found = b.service.resolve_outcome(&stored).await.unwrap().unwrap();
    assert_eq!(found.client_request_id, id);
}

#[tokio::test]
async fn a_trade_is_not_sent_again_when_the_server_goes_away() {
    let b = bench();
    b.fake.state().trade_delay = Duration::from_secs(5);
    let account = b.account.clone();
    let task = tokio::spawn(async move { trade(&account, "PositionClose").await });
    b.fake.started.notified().await;
    drop(b.server);
    let e = lost(task.await.unwrap());
    assert_eq!(e.status_code, StatusCode::Unavailable);
    assert_eq!(b.fake.state().count("PositionClose"), 1);
}

#[tokio::test]
async fn an_unknown_execution_is_not_reported_as_finished() {
    let b = bench();
    b.fake.state().trade_failure = Some(StatusCode::Unavailable);
    b.fake.state().command_state = CommandState::ExecutionUnknown;
    let e = lost(b.sugar.buy_market("EURUSD", 1).await);
    let found = b.service.resolve_outcome_with(&e, SOME).await;
    let found = found.unwrap().unwrap();
    assert_eq!(found.state(), CommandState::ExecutionUnknown);
    assert!(b.fake.state().count("GetCommand") >= 3);
}

#[tokio::test]
async fn resolve_outcome_waits_for_a_late_record_and_returns_none_without_one() {
    let b = bench();
    b.fake.state().command_missing = 2;
    let found = b.service.resolve_outcome_with(&stored(), SOME).await;
    let state = found.unwrap().unwrap().state();
    assert_eq!(state, CommandState::Completed);
    b.fake.state().command_missing = 99;
    let found = b.service.resolve_outcome_with(&stored(), SOME).await;
    assert_eq!(found.unwrap(), None);
    assert_eq!(b.fake.state().count("OrderSend"), 0);
}

#[tokio::test]
async fn resolve_outcome_does_not_hide_other_errors() {
    let b = bench();
    b.fake.state().command_missing = 1;
    b.fake.state().command_missing_reason = "TERMINAL_INSTANCE_NOT_FOUND: no connection";
    // The question is refused, not the order: the order is as unknown as before.
    let e = still_lost(b.service.resolve_outcome(&stored()).await);
    assert_eq!(e.client_request_id, "request-1");
    assert_eq!(cause(&e).code(), "TERMINAL_INSTANCE_NOT_FOUND");
    b.fake.state().fail_all = Some(StatusCode::PermissionDenied);
    let e = still_lost(b.service.resolve_outcome(&stored()).await);
    assert_eq!(e.status_code, StatusCode::PermissionDenied);
    assert_eq!(e.operation, "OrderSend");
    let sent = trade_that_is_unknown(&b).await;
    let e = still_lost(b.service.wait_for_result(&sent).await);
    assert_eq!(e.client_request_id, sent.client_request_id);
}

async fn trade_that_is_unknown(b: &Bench) -> SentCommand {
    b.fake.state().fail_all = None;
    let sent = b.sugar.buy_market("EURUSD", 1).await.unwrap();
    b.fake.state().fail_all = Some(StatusCode::PermissionDenied);
    sent
}

fn still_lost<T: std::fmt::Debug>(result: Result<T, Error>) -> TradeOutcomeUnknown {
    match result {
        Err(Error::TradeOutcomeUnknown(lost)) => lost,
        other => panic!("expected TradeOutcomeUnknown, got {other:?}"),
    }
}

/// The error of this SDK that is the cause.
fn cause(lost: &TradeOutcomeUnknown) -> &Error {
    lost.source().unwrap().downcast_ref().unwrap()
}

#[tokio::test]
async fn an_error_made_up_by_the_network_never_settles_a_lost_order() {
    let all = MADE_UP.map(|wire| async move {
        let (seen, server) = fake::start_wire(wire);
        let service = TradeLockerService::new(account_at(&server.address));
        let lost = TradeOutcomeUnknown::new("OrderSend", "request-1", "");
        let start = std::time::Instant::now();
        let e = still_lost(service.resolve_outcome_with(&lost, SOME).await);
        assert_eq!(e.client_request_id, "request-1", "{wire:?}");
        // It went on asking.
        assert!(start.elapsed() > Duration::from_millis(1000), "{wire:?}");
        assert!(seen.lock().unwrap().len() > 1, "{wire:?}");
    });
    futures_util::future::join_all(all).await;
}

#[tokio::test]
async fn an_error_made_up_by_the_network_does_not_make_connect_forget_its_id() {
    for wire in MADE_UP {
        let (seen, server) = fake::start_wire(wire);
        let account = account_at(&server.address);
        let e = account.connect_with_grant("42", "grant-1").await;
        let tried = e.unwrap_err().connection_id().unwrap().to_string();
        assert_eq!(
            account.connection_ids(),
            std::slice::from_ref(&tried),
            "{wire:?}"
        );
        let e = account.connect_with_grant("42", "grant-1").await;
        assert_eq!(e.unwrap_err().connection_id(), Some(&*tried), "{wire:?}");
        assert_eq!(seen.lock().unwrap().len(), 2, "{wire:?}");
    }
}

#[tokio::test]
async fn a_connection_id_with_a_line_break_is_refused_at_once() {
    let b = bench();
    let lost = TradeOutcomeUnknown::new("OrderSend", "request-1", format!("{GUID}\n"));
    let start = std::time::Instant::now();
    assert!(is_invalid(b.service.resolve_outcome(&lost).await));
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(b.fake.state().calls().is_empty());
}

#[tokio::test]
async fn resolve_outcome_keeps_asking_while_the_service_is_away() {
    let b = bench();
    sign_in(&b.account).await;
    b.fake.state().trade_failure = Some(StatusCode::Unavailable);
    let e = lost(b.sugar.buy_market("EURUSD", 1).await);
    b.fake.state().command_failures = [
        (StatusCode::Unavailable, "SERVICE_STARTING: wait"),
        (StatusCode::Unavailable, "SERVICE_STARTING: wait"),
        (StatusCode::Unavailable, "SERVICE_STARTING: wait"),
        (StatusCode::DeadlineExceeded, ""),
        (StatusCode::FailedPrecondition, "RATE_LIMITED"),
        (StatusCode::ResourceExhausted, "AUTHORITY_BUSY: wait"),
    ]
    .into();
    let found = b.service.resolve_outcome(&e).await.unwrap().unwrap();
    assert_eq!(found.state(), CommandState::Completed);
    assert_eq!(b.fake.state().count("GetCommand"), 7);
    // It never reaches the service: the original error, with everything in it.
    b.fake.state().fail_all = Some(StatusCode::Unavailable);
    let again = b.service.resolve_outcome_with(&e, SOME).await.unwrap_err();
    let Error::TradeOutcomeUnknown(again) = again else {
        panic!("{again:?}")
    };
    assert_eq!(again.client_request_id, e.client_request_id);
    assert_eq!(again.connection_id, b.account.id());
    assert_eq!(again.status_code, e.status_code);
    assert_eq!(b.fake.state().count("OrderSend"), 1);
}

#[tokio::test]
async fn resolve_outcome_asks_the_connection_the_trade_was_sent_on() {
    let b = bench();
    sign_in(&b.account).await;
    let old = b.account.id();
    b.fake.state().trade_failure = Some(StatusCode::Unavailable);
    let e = lost(b.sugar.buy_market("EURUSD", 1).await);
    assert_eq!(e.connection_id, old);
    b.account.connect("42").await.unwrap();
    assert_ne!(b.account.id(), old);
    let found = b.service.resolve_outcome(&e).await.unwrap().unwrap();
    assert_eq!(found.state(), CommandState::Completed);
    assert_eq!(b.fake.state().header("GetCommand", "id").unwrap(), old);
    // GetCommand on a connection of your choice.
    let (operation, id) = (e.operation.as_str(), e.client_request_id.as_str());
    let here = b.account.get_command(operation, id).await;
    assert_eq!(refused(here).message, "Command not found.");
    let there = b.account.at_connection(old).get_command(operation, id);
    there.await.unwrap();
}

#[tokio::test]
async fn waiting_goes_on_until_there_is_a_final_state() {
    let b = bench();
    for last in [
        CommandState::Completed,
        CommandState::Rejected,
        CommandState::ExpiredBeforeDispatch,
    ] {
        b.fake.state().forget_calls();
        b.fake.state().command_states = [
            CommandState::Accepted,
            CommandState::Dispatching,
            CommandState::ExecutionUnknown,
            CommandState::Submitted,
            last,
        ]
        .into();
        let sent = b.sugar.buy_market("EURUSD", 1).await.unwrap();
        assert_eq!(sent.state(), CommandState::Submitted);
        let found = b.service.wait_for_result(&sent).await.unwrap();
        assert_eq!(found.state(), last);
        assert_eq!(b.fake.state().count("GetCommand"), 5);
        // A final command is not asked about.
        let same = b.service.wait_for_result(&found).await.unwrap();
        assert_eq!(same, found);
        assert_eq!(b.fake.state().count("GetCommand"), 5);
        assert_eq!(b.fake.state().count("OrderSend"), 1);
    }
}

#[tokio::test]
async fn waiting_never_claims_success() {
    let b = bench();
    b.fake.state().command_state = CommandState::Submitted;
    let sent = b.sugar.buy_market("EURUSD", 1).await.unwrap();
    let found = b.service.wait_for_result_with(&sent, SOME).await.unwrap();
    assert_eq!(found.state(), CommandState::Submitted);
    // The service is away all the time: the last known answer.
    b.fake.state().fail_all = Some(StatusCode::Unavailable);
    let found = b.service.wait_for_result_with(&sent, SOME).await.unwrap();
    assert_eq!(found, sent);
    let found = b.service.resolve_outcome_with(&sent, SOME).await.unwrap();
    assert_eq!(found, Some(sent));
}

#[tokio::test]
async fn waiting_for_a_resting_order_stops_when_the_broker_has_it() {
    let b = bench();
    b.fake.state().command_state = CommandState::Submitted;
    let sent = b.sugar.buy_limit("EURUSD", 1, d("1.1"), None, None).await;
    let sent = sent.unwrap();
    let found = b.service.wait_for_result(&sent).await.unwrap();
    assert_eq!(found.state(), CommandState::Submitted);
    assert_eq!(b.fake.state().count("GetCommand"), 0);
    // Also after a lost answer.
    b.fake.state().trade_failure = Some(StatusCode::Unavailable);
    let e = lost(b.sugar.sell_stop("EURUSD", 1, d("1.1"), None, None).await);
    let found = b.service.resolve_outcome(&e).await.unwrap().unwrap();
    assert_eq!(found.state(), CommandState::Submitted);
    assert_eq!(b.fake.state().count("GetCommand"), 1);
}

#[tokio::test]
async fn waiting_stays_on_the_connection_of_the_command() {
    let b = bench();
    sign_in(&b.account).await;
    let old = b.account.id();
    let sent = b.sugar.buy_market("EURUSD", 1).await.unwrap();
    b.account.connect("43").await.unwrap();
    let found = b.service.wait_for_result(&sent).await.unwrap();
    assert_eq!(found.state(), CommandState::Completed);
    assert_eq!(b.fake.state().header("GetCommand", "id").unwrap(), old);
}

#[tokio::test]
async fn buy_and_wait_finds_the_position_and_its_real_size() {
    let b = bench();
    let new = |id| fake::position(id, "7", "buy", "500");
    // By its id, which comes with the result.
    b.fake.state().trade_position_id = "";
    b.fake.state().command_position_id = "n1";
    b.fake.state().new_positions = vec![new("n1"), new("n2")];
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!(fill.command.state(), CommandState::Completed);
    assert_eq!(fill.position.as_ref().unwrap().id, "n1");
    assert_eq!(fill.quantity().unwrap(), Some(d("500"))); // not 1000
                                                          // Without an id: the new ones of this symbol and side are only candidates.
    b.fake.state().command_position_id = "";
    let other = fake::position("n4", "8", "buy", "9");
    let sold = fake::position("n5", "7", "sell", "9");
    b.fake.state().new_positions = vec![other, sold, new("n3")];
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!(fill.position, None);
    let ids: Vec<&str> = fill.candidates.iter().map(|p| p.id.as_str()).collect();
    assert_eq!(ids, ["n3"]);
    assert_eq!(b.fake.state().count("OrderSend"), 2);
}

#[tokio::test]
async fn buy_and_wait_says_when_there_is_no_position() {
    let b = bench();
    b.fake.state().trade_position_id = "";
    // Completed, but the broker filled nothing.
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!(fill.command.state(), CommandState::Completed);
    assert_eq!(fill.position, None);
    assert_eq!(fill.quantity().unwrap(), None);
    // Two new positions: nobody can say which one it is.
    let new = |id| fake::position(id, "7", "buy", "500");
    b.fake.state().new_positions = vec![new("n1"), new("n2")];
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!(fill.position, None);
    b.fake.state().trade_state = CommandState::Rejected;
    let fill = b.sugar.buy_market_and_wait("EURUSD", 1000).await.unwrap();
    assert_eq!(fill.position, None);
    b.fake.state().trade_failure = Some(StatusCode::Unavailable);
    let e = b
        .sugar
        .buy_market_and_wait("EURUSD", 1000)
        .await
        .unwrap_err();
    assert!(matches!(e, Error::TradeOutcomeUnknown(_)));
}

// -------------------------------------------------------------------- one operation, one connection

#[tokio::test]
async fn symbols_belong_to_their_connection() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    let symbol_id = || {
        b.fake
            .state()
            .request::<PlaceOrderRequest>("OrderSend")
            .symbol_id
    };
    b.sugar.buy_market("EURUSD", 1).await.unwrap();
    assert_eq!(symbol_id(), "7");
    b.account.connect("43").await.unwrap();
    b.sugar.buy_market("EURUSD", 1).await.unwrap();
    assert_eq!(symbol_id(), "41");
    let connection = b.fake.state().header("OrderSend", "id").unwrap();
    assert_eq!(connection, b.account.id());
    // The first one is still right, and its list is not read again.
    b.sugar
        .at_connection(first.as_str())
        .buy_market("XAUUSD", 1)
        .await
        .unwrap();
    assert_eq!(symbol_id(), "8");
    assert_eq!(b.fake.state().header("OrderSend", "id").unwrap(), first);
    assert_eq!(b.fake.state().count("Symbols"), 2);
}

#[tokio::test]
async fn an_operation_stays_on_its_connection() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    // Prepared, but not started yet.
    let order = b.sugar.buy_market("EURUSD", 1);
    let close = b.sugar.close("p1");
    let protect = b.sugar.protect("p1", Some(d("1")), None);
    let raw = b.account.order_cancel(cancel());
    let all = b.sugar.close_all(None);
    let read = b.account.account_summary();
    let wait = b.sugar.buy_market_and_wait("EURUSD", 1);
    b.account.connect("43").await.unwrap();
    order.await.unwrap();
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    assert_eq!(sent.symbol_id, "7");
    close.await.unwrap();
    protect.await.unwrap();
    raw.await.unwrap();
    all.await.unwrap();
    wait.await.unwrap();
    assert_eq!(read.await.unwrap().account_id, "42");
    let s = b.fake.state();
    for name in [
        "Symbols",
        "OrderSend",
        "OpenedOrders",
        "PositionClose",
        "PositionModify",
        "OrderCancel",
        "GetCommand",
    ] {
        assert_eq!(s.header(name, "id").unwrap(), first, "{name}");
    }
}

#[tokio::test]
async fn a_slow_lookup_does_not_move_an_order() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    b.fake.state().symbols_delay = Duration::from_millis(300);
    let order = tokio::spawn(b.sugar.buy_market("EURUSD", 1));
    tokio::time::sleep(Duration::from_millis(100)).await;
    b.account.connect("43").await.unwrap();
    order.await.unwrap().unwrap();
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    assert_eq!(sent.symbol_id, "7");
    assert_eq!(b.fake.state().header("OrderSend", "id").unwrap(), first);
}

#[tokio::test]
async fn a_retried_read_stays_on_its_connection() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    b.fake.state().fail_reads = 2;
    let read = tokio::spawn(b.account.symbols());
    tokio::time::sleep(Duration::from_millis(100)).await;
    b.account.connect("43").await.unwrap();
    read.await.unwrap().unwrap();
    assert_eq!(b.fake.state().count("Symbols"), 3);
    assert_eq!(b.fake.state().header("Symbols", "id").unwrap(), first);
}

#[tokio::test]
async fn a_stream_stays_on_its_connection() {
    let b = bench();
    sign_in(&b.account).await;
    let first = b.account.id();
    let mut events = b.account.on_account();
    let mut quotes = b.account.on_quotes(["7"]);
    b.account.connect("43").await.unwrap();
    for _ in 0..2 {
        let event = events.next().await.unwrap().unwrap();
        assert_eq!(event.account.unwrap().account_id, "42");
    }
    b.fake.state().end_streams = 1;
    for _ in 0..2 {
        quotes.next().await.unwrap().unwrap();
        assert_eq!(b.fake.state().header("OnQuotes", "id").unwrap(), first);
    }
    assert_eq!(quotes.reconnects(), 1);
}

#[tokio::test]
async fn an_empty_symbol_list_is_not_kept() {
    let b = bench();
    let full = b.fake.state().symbols.remove("42").unwrap();
    let e = refused(b.service.symbol("EURUSD").await);
    assert_eq!(e.code, "SYMBOL_NOT_FOUND");
    b.fake.state().symbols.insert("42".into(), full);
    assert_eq!(b.service.symbol("EURUSD").await.unwrap().id, "7");
}

#[tokio::test]
async fn a_missing_symbol_is_looked_up_once_more() {
    let b = bench();
    b.service.symbol("EURUSD").await.unwrap();
    b.fake
        .state()
        .symbols
        .get_mut("42")
        .unwrap()
        .push(("9", "NEW"));
    assert_eq!(b.service.symbol("NEW").await.unwrap().id, "9");
    assert_eq!(b.fake.state().count("Symbols"), 2);
    let e = refused(b.service.symbol("NOPE").await);
    assert_eq!(e.code, "SYMBOL_NOT_FOUND");
    assert_eq!(b.fake.state().count("Symbols"), 3);
}

#[tokio::test]
async fn a_symbol_name_is_never_guessed() {
    let b = bench();
    let list = vec![
        ("1", "Dup"),
        ("2", "DUP"),
        ("3", "One"),
        ("4", "3"),
        ("5", "Same"),
        ("6", "Same"),
    ];
    b.fake.state().symbols.insert("42".into(), list);
    for (name, id) in [
        ("Dup", "1"),
        ("DUP", "2"),
        ("one", "3"),
        ("ONE", "3"),
        ("1", "1"),
    ] {
        assert_eq!(b.service.symbol(name).await.unwrap().id, id, "{name}");
    }
    assert_eq!(b.service.symbol("3").await.unwrap().id, "4"); // a name wins over an id
    for name in ["dup", "dUP", "Same", "same"] {
        let e = refused(b.sugar.buy_market(name, 1).await);
        assert_eq!(e.code, "SYMBOL_AMBIGUOUS", "{name}");
        assert!(e.client_request_id.is_some());
    }
    assert_eq!(b.fake.state().count("OrderSend"), 0);
}

#[tokio::test]
async fn every_error_of_a_trade_names_its_request_id() {
    let b = bench();
    b.fake.state().trade_failure = Some(StatusCode::PermissionDenied);
    for operation in TRADES {
        let e = refused(trade(&b.account, operation).await);
        let sent = b.account.sent_trades().pop().unwrap();
        assert_eq!(sent.operation, operation);
        assert_eq!(e.client_request_id.unwrap(), sent.client_request_id);
    }
    b.fake.state().fail_reads = 99;
    let e = b.sugar.buy_market("EURUSD", 1).await.unwrap_err();
    assert_eq!(e.client_request_id().unwrap().len(), 32);
    let e = b.sugar.close("gone").await.unwrap_err();
    assert_eq!(e.client_request_id().unwrap().len(), 32);
}

#[tokio::test]
async fn sent_trades_are_remembered() {
    let b = bench();
    sign_in(&b.account).await;
    b.sugar.buy_market("EURUSD", 1).await.unwrap();
    b.fake.state().trade_failure = Some(StatusCode::Unavailable);
    lost(b.sugar.buy_limit("EURUSD", 1, d("1"), None, None).await);
    let sent = b.account.sent_trades();
    assert_eq!(sent.len(), 2);
    assert!(!sent[0].resting && sent[1].resting);
    assert!(sent.iter().all(|t| t.connection_id == b.account.id()));
    let last: PlaceOrderRequest = b.fake.state().request("OrderSend");
    assert_eq!(sent[1].client_request_id, last.client_request_id);
}

#[tokio::test]
async fn a_refused_trade_is_an_ordinary_error() {
    let b = bench();
    b.fake.state().trade_failure = Some(StatusCode::PermissionDenied);
    b.fake.state().trade_detail = "API_KEY_READ_ONLY: no trading";
    let e = refused(b.sugar.sell_market("EURUSD", 1).await);
    assert_eq!(e.code, "API_KEY_READ_ONLY");
    assert_eq!(b.fake.state().count("OrderSend"), 1);
}

#[tokio::test]
async fn orders_carry_exact_decimals_and_the_callers_request_id() {
    let b = bench();
    let options = OrderOptions {
        price: Some(d("1.00001")),
        stop_loss: Some(d("0.00001")),
        client_request_id: Some("my-request-1".into()),
        ..Default::default()
    };
    let (side, kind) = (Side::Buy, OrderType::Limit);
    let order = b.service.order("eurusd", side, kind, d("1000.5"), options);
    order.await.unwrap();
    let sent: PlaceOrderRequest = b.fake.state().request("OrderSend");
    let expected = PlaceOrderRequest {
        client_request_id: "my-request-1".into(),
        symbol_id: "7".into(),
        side: "buy".into(),
        r#type: "limit".into(),
        quantity: Some(DecimalValue {
            value: "1000.5".into(),
        }),
        price: Some(DecimalValue {
            value: "1.00001".into(),
        }),
        stop_loss: Some(DecimalValue {
            value: "0.00001".into(),
        }),
        take_profit: None,
    };
    assert_eq!(sent, expected);
}

#[tokio::test]
async fn bad_orders_are_refused_before_anything_is_sent() {
    let b = bench();
    let order = |kind, quantity: Decimal, id: Option<&str>| {
        let options = OrderOptions {
            client_request_id: id.map(Into::into),
            ..Default::default()
        };
        let service = b.service.clone();
        async move {
            service
                .order("EURUSD", Side::Buy, kind, quantity, options)
                .await
        }
    };
    let (market, one) = (OrderType::Market, Decimal::ONE);
    assert!(is_invalid(order(OrderType::Limit, one, None).await));
    assert!(is_invalid(order(OrderType::Stop, one, None).await));
    assert!(is_invalid(order(market, Decimal::ZERO, None).await));
    assert!(is_invalid(order(market, d("-1"), None).await));
    for id in ["short", "has spaces in it", "", &"x".repeat(101)] {
        assert!(is_invalid(order(market, one, Some(id)).await), "{id}");
    }
    assert!("long".parse::<Side>().is_err() && "BUY".parse::<Side>().is_err());
    assert!("later".parse::<OrderType>().is_err());
    for side in [Side::Buy, Side::Sell] {
        assert_eq!(side.to_string().parse::<Side>().unwrap(), side);
    }
    for kind in [OrderType::Market, OrderType::Limit, OrderType::Stop] {
        assert_eq!(kind.to_string().parse::<OrderType>().unwrap(), kind);
    }
    let options = OrderOptions::default();
    let unknown = b.service.order("NOPE", Side::Buy, market, 1, options);
    assert_eq!(refused(unknown.await).code, "SYMBOL_NOT_FOUND");
    assert_eq!(b.fake.state().count("OrderSend"), 0);
}

#[tokio::test]
async fn bad_values_are_refused_before_anything_is_sent() {
    let b = bench();
    let (s, a, price) = (&b.sugar, &b.account, d("1.1"));
    let options = OrderOptions {
        price: Some(price),
        ..Default::default()
    };
    b.service.symbol("EURUSD").await.unwrap();
    b.fake.state().forget_calls();
    let (side, kind) = (Side::Buy, OrderType::Market);
    let with_price = b.service.order("EURUSD", side, kind, 1, options);
    assert!(is_invalid(with_price.await));
    for bad in [Decimal::ZERO, d("-1")] {
        let limit = s.buy_limit("EURUSD", 1, bad, None, None);
        assert!(is_invalid(limit.await));
        let limit = s.sell_stop("EURUSD", 1, price, Some(bad), None);
        assert!(is_invalid(limit.await));
        let limit = s.sell_limit("EURUSD", 1, price, None, Some(bad));
        assert!(is_invalid(limit.await));
        assert!(is_invalid(s.close_units("p1", bad).await));
        assert!(is_invalid(s.protect("p1", Some(bad), None).await));
        assert!(is_invalid(s.protect("p1", None, Some(bad)).await));
    }
    for empty in ["", " "] {
        assert!(is_invalid(s.close(empty).await));
        assert!(is_invalid(s.close_units(empty, price).await));
        assert!(is_invalid(s.protect(empty, Some(price), None).await));
        assert!(is_invalid(s.clear_protection(empty, true, true).await));
        assert!(is_invalid(a.symbol_info(empty).await));
        assert!(is_invalid(a.quote(empty).await));
        assert!(is_invalid(a.connect(empty).await));
        assert!(is_invalid(a.get_command(empty, "request-1").await));
        assert!(is_invalid(a.get_command("OrderSend", empty).await));
        let mut order = market();
        order.symbol_id = empty.into();
        assert!(is_invalid(a.order_send(order).await));
        let mut order = cancel();
        order.order_id = empty.into();
        assert!(is_invalid(a.order_cancel(order).await));
        let mut order = modify();
        order.order_id = empty.into();
        assert!(is_invalid(a.order_modify(order).await));
        let mut position = close();
        position.position_id = empty.into();
        assert!(is_invalid(a.position_close(position).await));
        let mut position = protect();
        position.position_id = empty.into();
        assert!(is_invalid(a.position_modify(position).await));
    }
    assert!(is_invalid(s.protect("p1", None, None).await));
    assert!(is_invalid(s.clear_protection("p1", false, false).await));
    let mut no_quantity = close();
    no_quantity.quantity = None;
    assert!(is_invalid(a.position_close(no_quantity).await));
    let mut order = market();
    order.quantity = None;
    assert!(is_invalid(a.order_send(order).await));
    let mut order = market();
    order.price = Some(dec(1));
    assert!(is_invalid(a.order_send(order).await));
    let mut order = market();
    order.side = "long".into();
    assert!(is_invalid(a.order_send(order).await));
    let mut order = market();
    order.r#type = "later".into();
    assert!(is_invalid(a.order_send(order).await));
    let mut order = market();
    order.r#type = "stop".into();
    assert!(is_invalid(a.order_send(order).await));
    assert!(b.fake.state().calls().is_empty());
}

#[tokio::test]
async fn a_quote_stream_takes_1_to_20_symbols() {
    let b = bench();
    let many = |count: usize| (0..count).map(|i| i.to_string());
    for mut events in [
        b.account.on_quotes(many(0)),
        b.account.on_quotes(many(21)),
        b.account.on_quotes(["7", ""]),
    ] {
        let limit = Duration::from_secs(5);
        let event = tokio::time::timeout(limit, events.next()).await;
        assert!(is_invalid(event.expect("it was sent").unwrap()));
        assert!(events.next().await.is_none());
    }
    assert!(b.fake.state().calls().is_empty());
    let mut events = b.account.on_quotes(many(20));
    events.next().await.unwrap().unwrap();
}

#[tokio::test]
#[allow(clippy::field_reassign_with_default)]
async fn bad_numbers_in_raw_requests_are_refused_before_anything_is_sent() {
    let b = bench();
    let bad_numbers = [
        "", "NaN", "1e5", "1,5", "Infinity", " 1", "+1", "0x1", "1.", "0", "-1", "0.00", "-0",
    ];
    for bad in bad_numbers {
        let value = Some(DecimalValue { value: bad.into() });
        let change = Some(ProtectionChange {
            change: value.clone().map(protection_change::Change::Value),
        });
        let mut send = market();
        send.r#type = "limit".into();
        send.price = value.clone();
        assert!(is_invalid(b.account.order_send(send).await), "{bad}");
        let mut order = modify();
        order.stop_loss = change.clone();
        assert!(is_invalid(b.account.order_modify(order).await), "{bad}");
        let mut part = close();
        part.quantity = value.clone();
        assert!(is_invalid(b.account.position_close(part).await), "{bad}");
        let mut position = protect();
        position.take_profit = change;
        assert!(is_invalid(b.account.position_modify(position).await));
        let margin = RequiredMarginRequest {
            symbol_id: "7".into(),
            side: "buy".into(),
            quantity: value,
        };
        assert!(is_invalid(b.account.required_margin(margin).await));
    }
    assert!(b.fake.state().calls().is_empty());
}

#[tokio::test]
async fn protection_can_be_cleared() {
    let b = bench();
    let clear = Some(ProtectionChange {
        change: Some(protection_change::Change::Clear(true)),
    });
    for (stop_loss, take_profit) in [(true, false), (false, true), (true, true)] {
        let cleared = b.sugar.clear_protection("p1", stop_loss, take_profit);
        cleared.await.unwrap();
        let sent: ModifyPositionRequest = b.fake.state().request("PositionModify");
        assert_eq!(sent.position_id, "p1");
        assert_eq!(sent.stop_loss, clear.clone().filter(|_| stop_loss));
        assert_eq!(sent.take_profit, clear.clone().filter(|_| take_profit));
    }
}

#[tokio::test]
async fn every_trade_gets_a_request_id_of_its_own() {
    let b = bench();
    let request = cancel();
    b.account.order_cancel(request.clone()).await.unwrap();
    let first: CancelOrderRequest = b.fake.state().request("OrderCancel");
    b.account.order_cancel(request).await.unwrap();
    let second: CancelOrderRequest = b.fake.state().request("OrderCancel");
    assert_ne!(first.client_request_id, second.client_request_id);
    assert_eq!(b.fake.state().count("OrderCancel"), 2);
}

#[tokio::test]
async fn sugar_sends_what_its_name_says() {
    let b = bench();
    let (s, price, sl, tp) = (&b.sugar, d("1.1"), Some(d("1.05")), Some(d("1.15")));
    let check = |side: &str, kind: &str| {
        let o: PlaceOrderRequest = b.fake.state().request("OrderSend");
        assert_eq!((&*o.side, &*o.r#type, &*o.symbol_id), (side, kind, "7"));
        assert_eq!(o.price.is_some(), kind != "market");
        assert_eq!(o.stop_loss.is_some(), kind != "market");
        assert_eq!(o.take_profit.is_some(), kind != "market");
        if let (Some(sl), Some(tp)) = (o.stop_loss, o.take_profit) {
            assert_eq!((&*sl.value, &*tp.value), ("1.05", "1.15"));
        }
    };
    s.buy_market("EURUSD", 1).await.unwrap();
    check("buy", "market");
    s.sell_market("EURUSD", 1).await.unwrap();
    check("sell", "market");
    s.buy_limit("EURUSD", 1, price, sl, tp).await.unwrap();
    check("buy", "limit");
    s.sell_limit("EURUSD", 1, price, sl, tp).await.unwrap();
    check("sell", "limit");
    s.buy_stop("EURUSD", 1, price, sl, tp).await.unwrap();
    check("buy", "stop");
    s.sell_stop("EURUSD", 1, price, sl, tp).await.unwrap();
    check("sell", "stop");
}

#[tokio::test]
async fn protect_and_close_send_only_what_was_given() {
    let b = bench();
    b.sugar.protect("p1", None, Some(d("1.2"))).await.unwrap();
    let sent: ModifyPositionRequest = b.fake.state().request("PositionModify");
    assert_eq!((&*sent.position_id, sent.stop_loss), ("p1", None));
    let change = sent.take_profit.unwrap().change.unwrap();
    let expected = DecimalValue {
        value: "1.2".into(),
    };
    assert_eq!(change, protection_change::Change::Value(expected));
    assert_eq!(b.fake.state().count("OpenedOrders"), 0);
    b.sugar.close_units("p1", d("500")).await.unwrap();
    let sent: ClosePositionRequest = b.fake.state().request("PositionClose");
    assert_eq!(sent.quantity.unwrap().value, "500");
    assert_eq!(b.fake.state().count("OpenedOrders"), 0);
}

#[tokio::test]
async fn close_without_units_sends_the_quantity_of_the_position() {
    let b = bench();
    b.sugar.close("p1").await.unwrap();
    let sent: ClosePositionRequest = b.fake.state().request("PositionClose");
    assert_eq!(sent.position_id, "p1");
    assert_eq!(sent.quantity.unwrap().value, "1000.50"); // the text as it is
    let e = refused(b.sugar.close("gone").await);
    assert_eq!(e.code, "POSITION_NOT_FOUND");
    assert_eq!(e.status_code, StatusCode::NotFound);
    assert_eq!(b.fake.state().count("PositionClose"), 1);
}

#[tokio::test]
async fn close_all_reports_every_position() {
    let b = bench();
    let results = b.sugar.close_all(None).await.unwrap();
    let ids: Vec<&str> = results.iter().map(|r| &*r.position_id).collect();
    assert_eq!(ids, ["p1", "p2", "p9"]);
    assert!(results.iter().all(|r| r.client_request_id.len() == 32));
    assert_eq!(b.sugar.close_all(Some("EURUSD")).await.unwrap().len(), 2);
    let sent: ClosePositionRequest = b.fake.state().request("PositionClose");
    assert_eq!(sent.position_id, "p9");
    assert_eq!(sent.quantity.unwrap().value, "3000");
    assert_eq!(b.fake.state().count("PositionClose"), 5);
    b.fake.state().trade_state = CommandState::Rejected;
    let rejected = |r: &metarpc_tradelocker::CloseResult| match &r.outcome {
        CloseOutcome::Answered(c) => c.state() == CommandState::Rejected,
        _ => false,
    };
    let results = b.sugar.close_all(None).await.unwrap();
    assert!(results.iter().all(rejected));
    assert_eq!(b.fake.state().count("PositionClose"), 8);
    b.fake.state().fail_all = Some(StatusCode::PermissionDenied);
    refused(b.sugar.close_all(None).await); // the positions cannot be read
    assert_eq!(b.fake.state().count("PositionClose"), 8);
}

#[tokio::test]
async fn close_all_loses_nothing() {
    let b = bench();
    // The second is refused: the others are closed, and all three are reported.
    let no = (StatusCode::FailedPrecondition, "POSITION_LOCKED: no");
    b.fake.state().trade_script = [None, Some(no), None].into();
    let results = b.sugar.close_all(None).await.unwrap();
    assert_eq!(results.len(), 3);
    assert!(matches!(results[0].outcome, CloseOutcome::Answered(_)));
    let CloseOutcome::Failed(Error::Api(e)) = &results[1].outcome else {
        panic!("{:?}", results[1])
    };
    assert_eq!(e.code, "POSITION_LOCKED");
    let id = e.client_request_id.as_deref();
    assert_eq!(id, Some(&*results[1].client_request_id));
    assert!(matches!(results[2].outcome, CloseOutcome::Answered(_)));
    // The second is unknown: it stops there, and says what was not attempted.
    b.fake.state().forget_calls();
    let gone = (StatusCode::Unavailable, "");
    b.fake.state().trade_script = [None, Some(gone), None].into();
    let results = b.sugar.close_all(None).await.unwrap();
    assert_eq!(b.fake.state().count("PositionClose"), 2);
    let CloseOutcome::Failed(Error::TradeOutcomeUnknown(e)) = &results[1].outcome else {
        panic!("{:?}", results[1])
    };
    assert_eq!(e.client_request_id, results[1].client_request_id);
    assert!(matches!(results[2].outcome, CloseOutcome::NotAttempted));
    assert_eq!(results[2].client_request_id, "");
    // An answer EXECUTION_UNKNOWN stops it too.
    b.fake.state().forget_calls();
    b.fake.state().trade_script.clear();
    b.fake.state().trade_state = CommandState::ExecutionUnknown;
    let results = b.sugar.close_all(None).await.unwrap();
    assert_eq!(
        (results.len(), b.fake.state().count("PositionClose")),
        (3, 1)
    );
    // A position without a size is not guessed.
    b.fake.state().positions[0].quantity = None;
    b.fake.state().trade_state = CommandState::Completed;
    let results = b.sugar.close_all(None).await.unwrap();
    assert!(matches!(
        &results[0].outcome,
        CloseOutcome::Failed(Error::InvalidArgument(_))
    ));
    assert_eq!(results[0].client_request_id, "");
    assert!(matches!(results[2].outcome, CloseOutcome::Answered(_)));
}

// -------------------------------------------------------------------- streams

#[tokio::test]
async fn a_stream_reconnects_when_the_service_is_briefly_away() {
    let b = bench();
    b.fake.state().fail_streams = 1;
    let told: Arc<Mutex<Vec<String>>> = Arc::default();
    let hook = told.clone();
    let events = b.account.on_quotes(["7"]);
    let mut events = events.on_reconnect(move |e| hook.lock().unwrap().push(e.reason.code.clone()));
    for _ in 0..2 {
        let event = events.next().await.unwrap().unwrap();
        assert_eq!(event.sequence, 1);
        assert_eq!(event.quote.unwrap().symbol_id, "7");
    }
    assert_eq!(b.fake.state().count("OnQuotes"), 2);
    assert_eq!(*told.lock().unwrap(), ["SERVICE_STARTING"]);
    assert_eq!(events.reconnects(), 1);
}

#[tokio::test]
async fn a_stream_that_ends_normally_subscribes_again() {
    let b = bench();
    b.fake.state().end_streams = 2;
    let told: Arc<Mutex<Vec<(String, StatusCode)>>> = Arc::default();
    let hook = told.clone();
    let events = b.account.on_quotes(["7"]);
    let mut events = events.on_reconnect(move |e| {
        assert_eq!(e.stream, "OnQuotes");
        let reason = &e.reason;
        hook.lock()
            .unwrap()
            .push((reason.code.clone(), reason.status_code));
    });
    let start = std::time::Instant::now();
    for _ in 0..3 {
        events.next().await.unwrap().unwrap();
    }
    assert!(start.elapsed() >= Duration::from_millis(1000)); // twice the first wait
    let ended = ("STREAM_ENDED".to_string(), StatusCode::Ok);
    assert_eq!(*told.lock().unwrap(), [ended.clone(), ended]);
    assert_eq!(b.fake.state().count("OnQuotes"), 3);
    assert_eq!(events.reconnects(), 2);
}

#[tokio::test]
async fn a_stream_that_ended_stops_when_the_connection_is_gone() {
    let b = bench();
    b.fake.state().end_streams = 1;
    let mut events = b.account.on_quotes(["7"]);
    events.next().await.unwrap().unwrap();
    b.fake.state().fail_all = Some(StatusCode::NotFound);
    let e = refused(events.next().await.unwrap());
    assert_eq!(e.status_code, StatusCode::NotFound);
    assert!(events.next().await.is_none());
}

#[tokio::test]
async fn a_stream_reconnects_when_the_connection_breaks() {
    let (seen, server) = fake::start_wire(fake::Wire::Cut);
    let account = account_at(&server.address);
    let mut events = account.on_account();
    let two_tries = Duration::from_millis(1200);
    let waited = tokio::time::timeout(two_tries, events.next()).await;
    assert!(waited.is_err());
    assert_eq!(events.reconnects(), 2);
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_stream_stops_on_a_real_error() {
    let b = bench();
    let mut events = b.account.on_trade();
    let e = refused(events.next().await.unwrap());
    assert_eq!(e.code, "INSUFFICIENT_FUNDS");
    assert!(events.next().await.is_none());
    assert_eq!(b.fake.state().count("OnTrade"), 1);
    // With a reason these are answers of the service.
    for status in [StatusCode::Internal, StatusCode::Unknown] {
        b.fake.state().fail_all = Some(status);
        let mut events = b.account.on_account();
        assert_eq!(refused(events.next().await.unwrap()).status_code, status);
        assert!(events.next().await.is_none());
    }
    assert_eq!(b.fake.state().count("OnAccount"), 2);
    b.fake.state().fail_all = None;
    let reason = (StatusCode::FailedPrecondition, "REAUTHENTICATION_REQUIRED");
    b.fake.state().stream_failures.push_back(reason);
    let mut events = b.account.on_account();
    let e = refused(events.next().await.unwrap());
    assert_eq!(e.code, "REAUTHENTICATION_REQUIRED");
    assert!(events.next().await.is_none());
}

#[tokio::test]
async fn a_stream_goes_on_after_a_passing_problem() {
    let b = bench();
    b.fake.state().stream_failures = [
        (StatusCode::FailedPrecondition, "RATE_LIMITED"),
        (
            StatusCode::ResourceExhausted,
            "Trade consumer is too slow; resynchronize.",
        ),
        (StatusCode::Internal, "stream was reset"),
    ]
    .into();
    let mut events = b.account.on_account();
    events.next().await.unwrap().unwrap();
    assert_eq!(events.reconnects(), 3);
    assert_eq!(b.fake.state().count("OnAccount"), 4);
}

#[tokio::test]
async fn the_wait_between_subscriptions_grows_until_an_event_arrives() {
    let b = bench();
    let away = (StatusCode::Unavailable, "");
    b.fake.state().stream_failures = [away, away].into();
    let mut events = b.account.on_quotes(["7"]);
    let start = std::time::Instant::now();
    b.fake.state().end_streams = 1;
    events.next().await.unwrap().unwrap(); // after 0.5 + 1 s
    assert!(start.elapsed() >= Duration::from_millis(1500));
    let start = std::time::Instant::now();
    events.next().await.unwrap().unwrap(); // after 0.5 s again
    assert!((450..950).contains(&start.elapsed().as_millis()));
}

#[tokio::test]
async fn a_callback_that_panics_does_not_end_the_stream() {
    let b = bench();
    b.fake.state().end_streams = 2;
    let events = b.account.on_quotes(["7"]);
    let mut events = events.on_reconnect(|_| panic!("a mistake of the caller"));
    for _ in 0..3 {
        events.next().await.unwrap().unwrap();
    }
    assert_eq!(events.reconnects(), 2);
}

#[tokio::test]
async fn a_silent_stream_subscribes_again() {
    let b = bench();
    b.fake.state().silent_streams = 2;
    let builder = TradeLockerAccount::builder().grpc_server(&b.server.address);
    let silence = Duration::from_millis(400);
    let account = builder.stream_silence(silence).build().unwrap();
    let told: Arc<Mutex<Vec<String>>> = Arc::default();
    let hook = told.clone();
    let events = account.on_quotes(["7"]);
    let mut events = events.on_reconnect(move |e| hook.lock().unwrap().push(e.reason.code.clone()));
    let limit = Duration::from_secs(6);
    let event = tokio::time::timeout(limit, events.next()).await;
    event.expect("it was not noticed").unwrap().unwrap();
    assert_eq!(*told.lock().unwrap(), ["STREAM_SILENT", "STREAM_SILENT"]);
    assert_eq!(b.fake.state().count("OnQuotes"), 3);
}

#[tokio::test]
async fn a_stream_that_is_given_up_while_it_waits_ends_quietly() {
    let b = bench();
    let away = (StatusCode::Unavailable, "");
    b.fake.state().stream_failures = [away; 9].into();
    let mut events = b.account.on_account();
    let account = b.account.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        account.close();
    });
    assert!(events.next().await.is_none());
}

#[tokio::test]
async fn a_stream_that_ends_without_a_status_subscribes_again() {
    let (seen, server) = fake::start_wire(fake::Wire::NoStatus);
    let mut events = account_at(&server.address).on_account();
    events.next().await.unwrap().unwrap();
    events.next().await.unwrap().unwrap();
    assert_eq!(events.reconnects(), 1);
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_stream_can_be_stopped_by_the_caller() {
    use futures_util::{StreamExt, TryStreamExt};
    let b = bench();
    let events: Vec<StreamEvent> = b.account.on_account().take(3).try_collect().await.unwrap();
    assert!(events.windows(2).all(|e| e[0].sequence < e[1].sequence));
    assert_eq!(b.fake.state().count("OnAccount"), 1);
    let mut endless = b.account.on_account();
    let limit = Duration::from_millis(300);
    let read = async { while endless.next().await.is_some() {} };
    assert!(tokio::time::timeout(limit, read).await.is_err());
}

#[tokio::test]
async fn no_event_is_lost_when_waiting_for_it_is_given_up() {
    let b = bench();
    let burst = vec![("7", "1.1"), ("8", "2.1"), ("9", "3.1")];
    b.fake.state().quote_burst = burst;
    let mut events = b.account.on_quotes(["7", "8", "9"]);
    let mut seen = Vec::new();
    while seen.len() < 3 {
        let wait = tokio::time::timeout(Duration::from_micros(50), events.next());
        if let Ok(Some(event)) = wait.await {
            seen.push(event.unwrap().quote.unwrap().symbol_id);
        }
    }
    assert_eq!(seen, ["7", "8", "9"]);
    assert_eq!(b.fake.state().count("OnQuotes"), 1);
}

#[tokio::test]
async fn a_slow_reader_gets_the_newest_events() {
    let b = bench();
    let burst: Vec<_> = (0..200)
        .flat_map(|_| [("7", "1.0"), ("8", "2.0")])
        .collect();
    b.fake.state().quote_burst = burst;
    b.fake
        .state()
        .quote_burst
        .extend([("7", "1.5"), ("8", "2.5"), ("8", "2.6")]);
    let mut events = b.account.on_quotes(["7", "8"]);
    let first = events.next().await.unwrap().unwrap().quote.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await; // a slow loop
    let mut last = HashMap::from([(first.symbol_id, first.bid.unwrap().value)]);
    let mut read = 0;
    let limit = Duration::from_millis(300);
    while let Ok(Some(event)) = tokio::time::timeout(limit, events.next()).await {
        let quote = event.unwrap().quote.unwrap();
        last.insert(quote.symbol_id, quote.bid.unwrap().value);
        read += 1;
    }
    assert_eq!((&*last["7"], &*last["8"]), ("1.5", "2.6"));
    assert!(read < 50, "{read} old prices were handed out");
    // The last symbol of a batch is not as old as the reading before it.
    let round = |price| ["1", "2", "3"].map(|symbol| (symbol, price));
    b.fake.state().quote_burst = round("1.0").to_vec();
    b.fake.state().quote_rounds = (2..60).flat_map(|_| round("9.9")).collect();
    let mut events = b.account.on_quotes(["1", "2", "3"]);
    let mut symbols = Vec::new();
    for turn in 0..4 {
        let quote = events.next().await.unwrap().unwrap().quote.unwrap();
        assert!(turn == 0 || quote.bid.unwrap().value == "9.9", "{turn}");
        symbols.push(quote.symbol_id);
        tokio::time::sleep(Duration::from_millis(300)).await; // a slow loop
    }
    assert_eq!(symbols, ["1", "2", "3", "1"]); // and no symbol is left out
                                               // The newest list, and the end of the subscription is noticed after it.
    b.fake.state().account_burst = 500;
    let mut events = b.account.on_account();
    let mut sequences = Vec::new();
    while events.reconnects() == 0 {
        sequences.push(events.next().await.unwrap().unwrap().sequence);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        sequences.contains(&500) && sequences.len() < 20,
        "{sequences:?}"
    );
    assert_eq!(b.fake.state().count("OnAccount"), 2);
}

#[tokio::test]
async fn a_stopper_ends_a_stream_quietly_from_anywhere() {
    let b = bench();
    for _ in 0..20 {
        let mut events = b.account.on_account();
        let stopper = events.stopper();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            stopper.stop();
            stopper.stop();
        });
        let read = async {
            while let Some(event) = events.next().await {
                event.unwrap();
            }
        };
        let limit = Duration::from_secs(5);
        tokio::time::timeout(limit, read).await.unwrap();
        assert!(events.next().await.is_none());
    }
    // Also before the first event, and while it waits to subscribe again.
    let mut events = b.account.on_account();
    events.stopper().stop();
    assert!(events.next().await.is_none());
    let away = (StatusCode::Unavailable, "");
    b.fake.state().stream_failures = [away; 9].into();
    let mut events = b.account.on_account();
    let stopper = events.stopper();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        stopper.stop();
    });
    assert!(events.next().await.is_none());
    b.account.symbols().await.unwrap(); // the account goes on
}

#[tokio::test]
async fn closing_the_account_ends_its_streams() {
    let b = bench();
    let mut events = b.account.on_account();
    events.next().await.unwrap().unwrap();
    let account = b.account.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        account.close();
    });
    let read = async { while events.next().await.is_some() {} };
    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, read).await.unwrap();
    assert!(b.account.on_account().next().await.is_none());
    assert_eq!(b.fake.state().count("OnAccount"), 1);
}

#[tokio::test]
async fn streams_and_calls_can_move_to_other_tasks() {
    fn movable<T: Send + 'static>(value: T) -> T {
        value
    }
    let b = bench();
    movable(b.account.on_trade());
    let sugar = b.sugar.clone();
    let task = movable(async move { sugar.buy_market("EURUSD", 1).await });
    tokio::spawn(task).await.unwrap().unwrap();
}

// -------------------------------------------------------------------- values

#[test]
fn decimals_are_exact() {
    for (given, expected) in [
        (d("1000.50"), "1000.5"),
        (Decimal::from_scientific("1E+3").unwrap(), "1000"),
        (Decimal::from_scientific("1E-8").unwrap(), "0.00000001"),
        (d("0.00001"), "0.00001"),
        (Decimal::from(1000), "1000"),
        (d("-0.0"), "0"),
        (d("-5.10"), "-5.1"),
        (
            d("12345678901234567890123456.78"),
            "12345678901234567890123456.78",
        ),
    ] {
        assert_eq!(dec(given).value, expected);
    }
    assert_eq!(dec(1000_u64).value, "1000");
}

#[test]
fn a_missing_value_is_none_not_zero() {
    let value = |text: &str| to_decimal(&Some(DecimalValue { value: text.into() }));
    assert_eq!(to_decimal(&None).unwrap(), None);
    let empty = AccountSummaryReply::default();
    assert_eq!(to_decimal(&empty.equity).unwrap(), None);
    assert_eq!(value("").unwrap(), None);
    assert_eq!(value("0").unwrap(), Some(Decimal::ZERO));
    for bad in ["abc", "NaN", "1e5", "1_000", "+1"] {
        assert!(is_invalid(value(bad)), "{bad}");
    }
    // More digits than a Decimal can hold: an error, never a rounded number.
    for long in [
        "1234567890123456789012345678901.23",
        "0.12345678901234567890123456789012345",
    ] {
        assert!(is_invalid(value(long)), "{long}");
    }
}

// -------------------------------------------------------------------- the examples run from start to end

#[tokio::test]
async fn example_quickstart() {
    let b = bench();
    sign_in(&b.account).await;
    quickstart::run(&b.account, &quickstart::common::Stop::by_hand())
        .await
        .unwrap();
    assert_eq!(b.fake.state().count("AccountSummary"), 1);
    assert_eq!(b.fake.state().count("Quote"), 1);
}

#[tokio::test]
async fn example_streaming() {
    let b = bench();
    sign_in(&b.account).await;
    let limit = Duration::from_millis(500);
    let stop = streaming::common::Stop::by_hand();
    streaming::stream(&b.account, &stop, limit).await.unwrap();
    assert_eq!(b.fake.state().count("OnQuotes"), 1);
}

#[tokio::test]
async fn example_low_level() {
    let b = bench();
    sign_in(&b.account).await;
    low_level::run(&b.account, &low_level::common::Stop::by_hand())
        .await
        .unwrap();
    assert_eq!(b.fake.state().count("Journal"), 1);
    assert_eq!(b.fake.state().count("OrderSend"), 0);
}

/// Runs the trading example and returns whether it succeeded and what it said. `stop` is set when the call `at` arrives.
async fn run_trading(b: &Bench, at: Option<&'static str>) -> (bool, Vec<String>) {
    let said = Mutex::new(Vec::new());
    let stop = trading::common::Stop::by_hand();
    let say = |line: String| said.lock().unwrap().push(line);
    let work = trading::run(&b.account, &stop, &say);
    let watch = async {
        while let Some(call) = at {
            if b.fake.state().count(call) > 0 {
                stop.now();
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let ok = tokio::join!(work, watch).0.is_ok();
    (ok, said.into_inner().unwrap())
}

fn warned(said: &[String]) -> bool {
    said.iter().any(|line| line.starts_with("WARNING"))
}

/// A fake broker that opens position n1 and closes it.
fn one_new_position(b: &Bench) {
    let mut s = b.fake.state();
    s.positions.clear();
    s.trade_state = CommandState::Completed;
    s.trade_position_id = "n1";
    s.new_positions = vec![fake::position("n1", "7", "buy", "1000")];
    s.close_works = true;
}

#[tokio::test]
async fn example_trading_closes_what_it_opened() {
    let b = bench();
    one_new_position(&b);
    let (ok, said) = run_trading(&b, None).await;
    assert!(ok && !warned(&said), "{said:?}");
    let sent: ClosePositionRequest = b.fake.state().request("PositionClose");
    assert_eq!(sent.position_id, "n1");
    assert_eq!(sent.quantity.unwrap().value, "1000");
    for call in ["OrderSend", "PositionModify", "PositionClose"] {
        assert_eq!(b.fake.state().count(call), 1, "{call}");
    }
}

#[tokio::test]
async fn example_trading_does_not_touch_an_older_position() {
    let b = bench();
    let (ok, said) = run_trading(&b, None).await;
    assert!(!ok && !warned(&said), "{said:?}");
    assert_eq!(b.fake.state().count("OrderSend"), 0);
    // One that appears in between, and is changed by the order.
    let b = bench();
    one_new_position(&b);
    b.fake.state().trade_position_id = "p1";
    b.fake.state().positions = vec![fake::position("p1", "8", "buy", "10000")];
    b.fake.state().new_positions = vec![fake::position("p1", "8", "buy", "11000")];
    let (ok, said) = run_trading(&b, None).await;
    assert!(!ok && warned(&said), "{said:?}");
    assert_eq!(b.fake.state().count("PositionModify"), 0);
    assert_eq!(b.fake.state().count("PositionClose"), 0);
}

#[tokio::test]
async fn example_trading_warns_on_every_way_out() {
    // The close is refused, lost, or does not close; the positions cannot be read.
    let refused = Some((StatusCode::FailedPrecondition, "POSITION_LOCKED"));
    let lost = Some((StatusCode::Unavailable, ""));
    for (script, works, warns) in [
        (vec![None, None, refused], true, true),
        (vec![None, None, lost], false, true),
        (vec![None, None, lost], true, false), // it was closed all the same
        (vec![None, None, None], false, true),
        (vec![None, refused, None], true, false), // no stop loss: closed all the same
        (vec![None, lost, None], true, false),
        (vec![lost], true, true),
        (vec![refused], true, false), // the buy was refused: nothing is open
    ] {
        let b = bench();
        one_new_position(&b);
        b.fake.state().close_works = works;
        b.fake.state().trade_script = script.clone().into();
        let (_, said) = run_trading(&b, None).await;
        assert_eq!(warned(&said), warns, "{script:?} {said:?}");
        assert!(b.fake.state().count("PositionClose") <= 1);
        assert_eq!(b.fake.state().count("OrderSend"), 1);
    }
    // Nothing was filled.
    let b = bench();
    one_new_position(&b);
    b.fake.state().new_positions.clear();
    b.fake.state().trade_position_id = "";
    let (ok, said) = run_trading(&b, None).await;
    assert!(!ok && warned(&said), "{said:?}");
    assert_eq!(b.fake.state().count("PositionClose"), 0);
    // Rejected: nothing is open.
    let b = bench();
    one_new_position(&b);
    b.fake.state().trade_state = CommandState::Rejected;
    let (ok, said) = run_trading(&b, None).await;
    assert!(ok && !warned(&said), "{said:?}");
}

#[tokio::test]
async fn example_trading_warns_when_it_panics() {
    use futures_util::FutureExt;
    let b = bench();
    one_new_position(&b);
    let said = Mutex::new(Vec::new());
    let say = |line: String| {
        let now = line.starts_with("stop loss");
        said.lock().unwrap().push(line);
        assert!(!now, "a mistake");
    };
    let stop = trading::common::Stop::by_hand();
    let work = trading::run(&b.account, &stop, &say);
    let result = std::panic::AssertUnwindSafe(work).catch_unwind().await;
    assert!(result.is_err());
    assert!(warned(
        &said.into_inner().unwrap_or_else(|e| e.into_inner())
    ));
}

#[tokio::test]
async fn example_trading_stopped_while_protecting_closes_first() {
    let b = bench();
    one_new_position(&b);
    b.fake.state().trade_delay = Duration::from_millis(300);
    let (ok, said) = run_trading(&b, Some("PositionModify")).await;
    assert!(ok && !warned(&said), "{said:?}");
    assert!(said
        .iter()
        .any(|line| line.contains("Closing the position first")));
    assert_eq!(b.fake.state().count("PositionClose"), 1);
}

#[tokio::test]
async fn example_trading_stopped_before_the_buy_sends_nothing() {
    let b = bench();
    one_new_position(&b);
    let stop = trading::common::Stop::by_hand();
    stop.now();
    let result = trading::run(&b.account, &stop, &|_| {}).await;
    assert!(result.is_err());
    assert!(b.fake.state().calls().is_empty());
    // Also while it reads what it needs for the buy.
    for call in ["Symbols", "OpenedOrders"] {
        let b = bench();
        one_new_position(&b);
        b.fake.state().symbols_delay = Duration::from_millis(300);
        b.fake.state().positions_delay = Duration::from_millis(300);
        let (ok, said) = run_trading(&b, Some(call)).await;
        assert!(!ok && !warned(&said), "{said:?}");
        assert_eq!(b.fake.state().count("OrderSend"), 0, "{call}");
    }
}

#[tokio::test]
async fn a_prepared_order_reads_nothing_more_before_it_is_sent() {
    let b = bench();
    let options = OrderOptions::default;
    let order = b
        .service
        .prepare_order("EURUSD", Side::Buy, 1000, options());
    let order = order.await.unwrap();
    assert_eq!((order.symbol_id(), order.positions().len()), ("7", 3));
    assert_eq!(b.fake.state().count("OrderSend"), 0);
    b.fake.state().forget_calls();
    b.fake.state().trade_failure = Some(StatusCode::PermissionDenied);
    let e = order.send_and_wait().await.unwrap_err();
    assert!(e.client_request_id().is_some());
    let only = HashMap::from([("OrderSend".to_string(), 1)]);
    assert_eq!(b.fake.state().calls(), only);
    // Dropping it sends nothing.
    let order = b
        .service
        .prepare_order("EURUSD", Side::Buy, 1000, options());
    drop(order.await.unwrap());
    assert_eq!(b.fake.state().count("OrderSend"), 1);
}

/// Runs itself as a child whose output nobody reads.
#[test]
fn examples_print_to_a_broken_pipe_without_a_panic() {
    use std::io::BufRead;
    if std::env::var("BROKEN_PIPE_CHILD").is_ok() {
        trading::common::say("ready");
        for _ in 0..50 {
            trading::common::say("a line");
            trading::common::complain("a line");
            std::thread::sleep(Duration::from_millis(10));
        }
        std::process::exit(7);
    }
    let name = "examples_print_to_a_broken_pipe_without_a_panic";
    let piped = std::process::Stdio::piped;
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact", "--nocapture", "--test-threads=1"])
        .env("BROKEN_PIPE_CHILD", "1")
        .stdout(piped())
        .stderr(piped())
        .spawn()
        .unwrap();
    // The test harness of the child prints too, so wait until it has finished with that.
    let mut lines = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(lines.any(|line| line.unwrap().ends_with("ready")));
    drop((lines, child.stderr.take()));
    assert_eq!(child.wait().unwrap().code(), Some(7));
}

/// What the examples need to sign in.
fn example_settings() {
    for name in ["EMAIL", "PASSWORD", "SERVER"] {
        std::env::set_var(format!("TRADELOCKER_{name}"), "x");
    }
    std::env::set_var("TRADELOCKER_ACCOUNT_NUMBER", "1042");
}

/// Runs the trading example as its main does. The window is closed when this call has arrived. Returns how long it took after that.
async fn close_the_window(b: &Bench, at: &str) -> Duration {
    example_settings();
    let stop = trading::common::Stop::by_hand();
    let run = async |account: &TradeLockerAccount, stop: &trading::common::Stop| {
        trading::run(account, stop, &|_| {}).await
    };
    let work = Box::pin(trading::common::connected(&b.account, &stop, run));
    let watch = async {
        while b.fake.state().count(at) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        stop.window_closed();
        std::time::Instant::now()
    };
    let (result, closed) = tokio::join!(work, watch);
    assert!(!(at == "OrderSend" && result.is_ok()));
    closed.elapsed()
}

#[tokio::test]
async fn a_closed_window_leaves_time_to_close_and_disconnect() {
    let b = bench();
    one_new_position(&b);
    b.fake.state().trade_delay = Duration::from_millis(400);
    let took = close_the_window(&b, "PositionModify").await;
    assert!(took < Duration::from_secs(4), "{took:?}");
    assert_eq!(b.fake.state().count("PositionClose"), 1);
    assert!(b.fake.state().count("Disconnect") >= 1);
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn after_a_closed_window_nothing_happens_before_the_warnings() {
    let b = bench();
    example_settings();
    let stop = trading::common::Stop::by_hand();
    stop.window_closed();
    // Nobody has printed them yet.
    assert!(!stop.is_set());
    let waiting = tokio::time::timeout(Duration::from_millis(50), stop.wait()).await;
    assert!(waiting.is_err());
    // `connected` prints them and stops then.
    let forever = async |_: &TradeLockerAccount, stop: &trading::common::Stop| {
        stop.wait().await;
        Ok(())
    };
    let work = trading::common::connected(&b.account, &stop, forever);
    let _ = tokio::time::timeout(Duration::from_secs(10), work)
        .await
        .unwrap();
    assert!(stop.is_set());
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn after_a_closed_window_a_close_that_waits_behind_a_trade_is_not_overtaken() {
    // The trade before it goes on at the broker, whatever happens to its caller.
    let b = bench();
    one_new_position(&b);
    b.fake.state().modify_is_busy = Duration::from_millis(1500);
    let took = close_the_window(&b, "PositionModify").await;
    assert!(took < Duration::from_secs(4), "{took:?}");
    assert_eq!(
        b.fake.state().order[..3],
        ["connect", "close", "disconnect"]
    );
    assert!(b.fake.state().positions.is_empty());
    assert!(b.account.connection_ids().is_empty());
    // Too slow: the disconnect leaves 2 seconds after the close, and everything ends in time.
    let b = bench();
    one_new_position(&b);
    b.fake.state().modify_is_busy = Duration::from_secs(6);
    let fake = b.fake.clone();
    let disconnected = tokio::spawn(async move {
        while fake.state().count("PositionClose") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let sent = std::time::Instant::now();
        while fake.state().count("Disconnect") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        sent.elapsed()
    });
    let took = close_the_window(&b, "PositionModify").await;
    assert!(took < Duration::from_millis(4700), "{took:?}");
    let waited = disconnected.await.unwrap();
    let wanted = Duration::from_millis(1800)..Duration::from_millis(3000);
    assert!(wanted.contains(&waited), "{waited:?}");
    assert!(b.account.connection_ids().is_empty());
}

#[tokio::test]
async fn after_a_closed_window_everything_is_sent_in_time_also_when_the_service_is_slow() {
    for at in ["PositionModify", "OrderSend"] {
        let b = bench();
        one_new_position(&b);
        // From now on every trade takes longer than Windows waits.
        let slow = b.fake.clone();
        let watch = tokio::spawn(async move {
            while slow.state().count(at) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            slow.state().trade_delay = Duration::from_secs(8);
        });
        if at == "OrderSend" {
            b.fake.state().trade_delay = Duration::from_secs(8);
        }
        let took = close_the_window(&b, at).await;
        watch.abort();
        assert!(took < Duration::from_millis(4700), "{at} {took:?}");
        let closes = u32::from(at == "PositionModify");
        assert_eq!(b.fake.state().count("PositionClose"), closes, "{at}");
        assert!(b.fake.state().count("Disconnect") >= 1, "{at}");
        assert!(b.account.connection_ids().is_empty(), "{at}");
    }
}

#[tokio::test]
async fn the_trading_example_touches_no_position_of_another_program() {
    // The broker fills nothing, and another program buys. The answer is there, or lost.
    for lost in [false, true] {
        let b = bench();
        one_new_position(&b);
        b.fake.state().trade_position_id = "";
        b.fake.state().command_position_id = "";
        if lost {
            b.fake
                .state()
                .trade_script
                .push_back(Some((StatusCode::Unavailable, "lost")));
        }
        let (ok, said) = run_trading(&b, None).await;
        assert!(!ok && warned(&said), "{said:?}");
        assert_eq!(b.fake.state().count("OrderSend"), 1);
        assert_eq!(b.fake.state().count("PositionModify"), 0);
        assert_eq!(b.fake.state().count("PositionClose"), 0);
    }
}

#[tokio::test]
async fn examples_always_disconnect() {
    example_settings();
    let stop = quickstart::common::Stop::by_hand;
    let b = bench();
    quickstart::common::connected(&b.account, &stop(), quickstart::run)
        .await
        .unwrap();
    assert_eq!(b.fake.state().closed.len(), 1);
    // After an error.
    let failing =
        async |_: &TradeLockerAccount, _: &quickstart::common::Stop| Err("a mistake".into());
    let result = quickstart::common::connected(&b.account, &stop(), failing).await;
    assert_eq!(result.unwrap_err().to_string(), "a mistake");
    assert_eq!(b.fake.state().closed.len(), 2);
    // After a lost Connect.
    b.fake.state().connect_failures = 1;
    assert!(
        quickstart::common::connected(&b.account, &stop(), quickstart::run)
            .await
            .is_err()
    );
    assert_eq!(b.fake.state().closed.len(), 3);
    // Stopped before and after the sign-in.
    let stopped = stop();
    stopped.now();
    b.fake.state().forget_calls();
    assert!(
        quickstart::common::connected(&b.account, &stopped, quickstart::run)
            .await
            .is_err()
    );
    assert!(b.fake.state().calls().is_empty());
    // A panic.
    let broken = async |_: &TradeLockerAccount, _: &quickstart::common::Stop| panic!("a mistake");
    let no_stop = stop();
    let work = quickstart::common::connected(&b.account, &no_stop, broken);
    let result = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(work));
    assert!(result.await.is_err());
    assert_eq!(b.fake.state().closed.len(), 4);
    assert!(b.account.connection_ids().is_empty());
}
