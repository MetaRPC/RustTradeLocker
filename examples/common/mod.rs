//! Shared by the examples: signs in, lets you choose a DEMO account, connects it, runs one example, disconnects.
//!
//! An open connection is billed until it is disconnected. So this disconnects after an error and after Ctrl+C (or SIGTERM) too.
//!
//! Settings come from environment variables:
//!   MRPC_API_KEY              your key from https://mrpc.pro/my (without it the trial key TRIAL is used)
//!   TRADELOCKER_EMAIL         your TradeLocker sign-in
//!   TRADELOCKER_PASSWORD
//!   TRADELOCKER_SERVER        the broker server name
//!   TRADELOCKER_ACCOUNT_NUMBER    the demo account to use; without it you are asked

use std::error::Error;
use std::future::Future;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use metarpc_tradelocker::proto::ProviderAccount;
use metarpc_tradelocker::TradeLockerAccount;
use tokio::sync::watch;

/// Windows ends a program about 5 seconds after its window was closed. The clean-up must be over before.
const AFTER_WINDOW_CLOSED: Duration = Duration::from_secs(4);
/// The close of the position goes first. The disconnect waits for its answer, but not longer than this: a disconnect that overtakes a close,
/// which can wait behind another trade, makes the service refuse the close.
const WAIT_FOR_ANSWER: Duration = Duration::from_secs(2);
/// The disconnect is sent at this time at the latest, whatever became of the close.
const LAST_DISCONNECT: Duration = Duration::from_millis(3400);

pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// Prints a line. `println!` panics when nobody reads the output any more (`| head`, a closed terminal), and the clean-up must go on.
pub fn say(line: impl AsRef<str>) {
    let line = line.as_ref();
    let mut out = std::io::stdout();
    if writeln!(out, "{line}").and_then(|()| out.flush()).is_err() {
        complain(line);
    }
}

/// Prints a line to stderr. Like [`say`], it never panics.
pub fn complain(line: impl AsRef<str>) {
    let _ = writeln!(std::io::stderr(), "{}", line.as_ref());
}

/// How far the order that closes the position is.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Closing {
    NotSent,
    Sent,
    /// Answered, or there is nothing to close.
    Over,
}

/// Tells an example to stop. Cloning it is cheap.
#[derive(Clone)]
pub struct Stop(Arc<Inner>);

struct Inner {
    stop: watch::Sender<bool>,
    /// The window is closed: there are only a few seconds left.
    window_closed: watch::Sender<bool>,
    /// What may be open at the broker, for the warning.
    open: Mutex<Option<String>>,
    close: watch::Sender<Closing>,
}

impl Stop {
    /// Nothing sets this one but [`Stop::now`] and [`Stop::window_closed`].
    pub fn by_hand() -> Self {
        Stop(Arc::new(Inner {
            stop: watch::Sender::new(false),
            window_closed: watch::Sender::new(false),
            open: Mutex::new(None),
            close: watch::Sender::new(Closing::NotSent),
        }))
    }

    /// Set by Ctrl+C, by SIGTERM and SIGHUP (Unix: the terminal closes), by Ctrl+Break and by closing the window (Windows, which then
    /// leaves about 5 seconds). It listens until the program ends, so a second Ctrl+C does not kill the clean-up.
    pub fn on_signals() -> Self {
        let stop = Stop::by_hand();
        let on_signal = stop.clone();
        tokio::spawn(async move {
            loop {
                let Ok(window_closed) = signal().await else {
                    return;
                };
                if window_closed {
                    on_signal.window_closed(); // it prints the warnings first
                    continue;
                }
                complain("Stopping. Please wait for the clean-up.");
                on_signal.now();
            }
        });
        stop
    }

    /// Stops.
    pub fn now(&self) {
        self.0.stop.send_replace(true);
    }

    /// Only a few seconds are left. [`connected`] first prints the warnings and stops everything after that.
    pub fn window_closed(&self) {
        self.0.window_closed.send_replace(true);
    }

    pub fn is_set(&self) -> bool {
        *self.0.stop.borrow()
    }

    /// Waits until it is set.
    pub async fn wait(&self) {
        let _ = self.0.stop.subscribe().wait_for(|set| *set).await;
    }

    async fn no_window(&self) {
        let mut closed = self.0.window_closed.subscribe();
        let _ = closed.wait_for(|closed| *closed).await;
    }

    /// What may be open at the broker from now on, for the warning. `None` means nothing.
    pub fn may_be_open(&self, what: Option<String>) {
        *self.open() = what;
    }

    fn open(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.0.open.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The order that closes the position is sent now.
    pub fn close_is_sent(&self) {
        self.0.close.send_replace(Closing::Sent);
    }

    /// The close is answered, or there is nothing to close.
    pub fn close_is_over(&self) {
        self.0.close.send_replace(Closing::Over);
    }

    /// Waits until a disconnect cannot hurt the close any more, or must not wait longer.
    async fn close_comes_first(&self) {
        let mut close = self.0.close.subscribe();
        let wait = async {
            let _ = close.wait_for(|close| *close >= Closing::Sent).await;
            let answer = close.wait_for(|close| *close == Closing::Over);
            let _ = tokio::time::timeout(WAIT_FOR_ANSWER, answer).await;
        };
        let _ = tokio::time::timeout(LAST_DISCONNECT, wait).await;
    }

    /// Does the work unless it is told to stop first. The work is dropped then.
    pub async fn or<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            _ = self.wait() => None,
            result = work => Some(result),
        }
    }
}

/// Waits for a signal. `true` means that the window was closed and only seconds are left (Windows).
#[cfg(unix)]
async fn signal() -> std::io::Result<bool> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hang_up = signal(SignalKind::hangup())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result.map(|()| false),
        _ = terminate.recv() => Ok(false),
        _ = hang_up.recv() => Ok(false),
    }
}

/// Waits for a signal. `true` means that the window was closed and only seconds are left.
#[cfg(windows)]
async fn signal() -> std::io::Result<bool> {
    use tokio::signal::windows::{ctrl_break, ctrl_close};
    let (mut brk, mut close) = (ctrl_break()?, ctrl_close()?);
    tokio::select! {
        result = tokio::signal::ctrl_c() => result.map(|()| false),
        _ = brk.recv() => Ok(false),
        _ = close.recv() => Ok(true),
    }
}

async fn sign_in(account: &TradeLockerAccount) -> Result<()> {
    let wanted = |name: &str| setting(name).ok_or(format!("Set the environment variable {name}."));
    let email = wanted("TRADELOCKER_EMAIL")?;
    let password = wanted("TRADELOCKER_PASSWORD")?;
    let server = wanted("TRADELOCKER_SERVER")?;
    account
        .authenticate_with_password(email, password, server)
        .await?;
    Ok(())
}

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn show(account: &ProviderAccount) -> String {
    let kind = if account.live { "LIVE" } else { "demo" };
    let a = account;
    format!("{} {} {} {kind}", a.account_number, a.name, a.currency)
}

/// Shows the accounts and returns the demo account you choose.
async fn choose(accounts: Vec<ProviderAccount>) -> Result<ProviderAccount> {
    if accounts.is_empty() {
        return Err("This sign-in has no accounts.".into());
    }
    for account in &accounts {
        say(show(account));
    }
    let wanted = match setting("TRADELOCKER_ACCOUNT_NUMBER") {
        Some(number) => number,
        None => {
            say("Account number to use:");
            let read = || -> std::io::Result<String> {
                let mut line = String::new();
                std::io::stdin().read_line(&mut line)?;
                Ok(line.trim().to_string())
            };
            tokio::task::spawn_blocking(read).await??
        }
    };
    let found = accounts.into_iter().find(|a| a.account_number == wanted);
    match found {
        None => Err("That is not one of the accounts above.".into()),
        Some(account) if account.live => Err("The examples use demo accounts only.".into()),
        Some(account) => Ok(account),
    }
}

async fn sign_in_and_choose(account: &TradeLockerAccount) -> Result<ProviderAccount> {
    sign_in(account).await?;
    choose(account.accounts()).await
}

/// Connects the account you choose, runs one example and disconnects, whatever happens.
pub async fn connected(
    account: &TradeLockerAccount,
    stop: &Stop,
    run: impl AsyncFnOnce(&TradeLockerAccount, &Stop) -> Result<()>,
) -> Result<()> {
    // Disconnects also when this task panics or is aborted.
    let guard = account.disconnect_guard();
    let work = async {
        let result: Result<()> = match stop.or(sign_in_and_choose(account)).await {
            None => Err("Stopped before anything was connected.".into()),
            Some(Err(error)) => Err(error),
            // A connect is never broken off: its answer names the connection to close.
            Some(Ok(chosen)) => match account.connect(chosen.account_id).await {
                Err(error) => Err(error.into()),
                Ok(_) if stop.is_set() => Err("Stopped.".into()),
                Ok(_) => run(account, stop).await,
            },
        };
        stop.close_is_over(); // nothing more will be closed
                              // Also when the answer of connect was lost: that connection may be open and billed.
        for failed in guard.finish().await {
            let id = &failed.connection_id;
            let error = &failed.error;
            complain(format!(
                "WARNING: connection {id} may still be open and billed: {error}"
            ));
        }
        result
    };
    let mut work = Box::pin(work);
    tokio::select! {
        result = &mut work => return result,
        () = stop.no_window() => {}
    }
    // Only seconds are left. First say what may stay open, then send the close, then disconnect.
    let warning = stop.open().clone();
    if let Some(what) = &warning {
        complain(format!("WARNING: {what}. Check your account."));
    }
    for id in account.connection_ids() {
        complain(format!(
            "WARNING: connection {id} may still be open and billed."
        ));
    }
    stop.now();
    let disconnect = async {
        if warning.is_some() {
            stop.close_comes_first().await;
        }
        account.disconnect_all().await
    };
    let both = async { tokio::join!(&mut work, disconnect).0 };
    match tokio::time::timeout(AFTER_WINDOW_CLOSED, both).await {
        Ok(result) => result,
        Err(_) => {
            std::mem::forget(work); // dropping it would wait for the disconnect again
            Err("There was no time to wait for the answers: see the warnings above.".into())
        }
    }
}

/// What every example's `main` does.
pub async fn start(run: impl AsyncFnOnce(&TradeLockerAccount, &Stop) -> Result<()>) {
    let stop = Stop::on_signals();
    let result = match TradeLockerAccount::from_env() {
        Ok(account) => connected(&account, &stop, run).await,
        Err(error) => Err(error.into()),
    };
    let code = match result {
        Ok(()) => 0,
        Err(error) => {
            complain(error.to_string());
            1
        }
    };
    // Everything is disconnected. A question that still waits for your keyboard must not hold the program.
    std::process::exit(code);
}
