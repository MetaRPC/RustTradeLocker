//! What the libraries below write to a log at their most talkative level. A file of its own, because a log belongs to the whole process.

use std::sync::{Arc, Mutex};

use metarpc_tradelocker::TradeLockerAccount;
use metarpc_tradelocker::TradeLockerSugar;

#[allow(dead_code)]
mod fake;

/// The messages, where the generated server code looks for them.
mod pb {
    pub use metarpc_tradelocker::proto::*;
}

/// The generated server side.
#[allow(dead_code, clippy::all)]
mod server {
    include!("stubs/tradelocker_server.rs");
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, part: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(part);
        Ok(part.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn the_log_of_the_libraries_holds_no_secrets() {
    let log = Log::default();
    let writer = log.clone();
    // Not what the fake service logs: only what is sent by this side.
    tracing_subscriber::fmt()
        .with_max_level(tracing_subscriber::filter::LevelFilter::TRACE)
        .with_ansi(false)
        .with_thread_ids(true)
        .with_writer(move || writer.clone())
        .init();
    let here = format!("{:0>2?}", std::thread::current().id()); // as the log writes it
    let (_fake, server) = fake::start();
    let builder = TradeLockerAccount::builder().api_key("secret-key-1");
    let account = builder.grpc_server(&server.address).build().unwrap();
    let signed = account.authenticate_with_password("me@secret", "secret-password", "SERVER");
    signed.await.unwrap();
    account.connect("42").await.unwrap();
    let sugar = TradeLockerSugar::from(account.clone());
    sugar.buy_market("EURUSD", 1).await.unwrap();
    account.on_account().next().await.unwrap().unwrap();
    let id = account.id();
    account.disconnect().await.unwrap();
    let text = String::from_utf8_lossy(&log.0.lock().unwrap()).to_string();
    let mine: Vec<&str> = text.lines().filter(|line| line.contains(&here)).collect();
    assert!(mine.len() > 50, "there is no log: {}", mine.len());
    for secret in ["secret", &id, "grant-1"] {
        let found: Vec<&&str> = mine.iter().filter(|line| line.contains(secret)).collect();
        assert!(found.is_empty(), "{found:?}");
    }
}
