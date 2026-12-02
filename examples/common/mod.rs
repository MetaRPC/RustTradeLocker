//! Shared by the examples: signs in, lets you choose a DEMO account, connects it, runs one example, disconnects.
//!
//! An open connection is billed until it is disconnected, so this disconnects also after an error.
//!
//! Settings come from environment variables:
//!   MRPC_API_KEY              your key from https://mrpc.pro/my (without it the trial key TRIAL is used)
//!   TRADELOCKER_EMAIL         your TradeLocker sign-in
//!   TRADELOCKER_PASSWORD
//!   TRADELOCKER_SERVER        the broker server name
//!   TRADELOCKER_ACCOUNT_NUMBER    the demo account to use; without it you are asked

use std::error::Error;
use std::process::ExitCode;

use metarpc_tradelocker::proto::ProviderAccount;
use metarpc_tradelocker::TradeLockerAccount;

pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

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
pub fn choose(accounts: Vec<ProviderAccount>) -> Result<ProviderAccount> {
    if accounts.is_empty() {
        return Err("This sign-in has no accounts.".into());
    }
    for account in &accounts {
        println!("{}", show(account));
    }
    let wanted = match setting("TRADELOCKER_ACCOUNT_NUMBER") {
        Some(number) => number,
        None => {
            println!("Account number to use:");
            let mut line = String::new();
            std::io::stdin().read_line(&mut line)?;
            line.trim().to_string()
        }
    };
    let found = accounts.into_iter().find(|a| a.account_number == wanted);
    match found {
        None => Err("That is not one of the accounts above.".into()),
        Some(account) if account.live => Err("The examples use demo accounts only.".into()),
        Some(account) => Ok(account),
    }
}

/// Connects the account you choose, runs one example and disconnects, whatever happens.
pub async fn connected(
    account: &TradeLockerAccount,
    run: impl AsyncFnOnce(&TradeLockerAccount) -> Result<()>,
) -> Result<()> {
    sign_in(account).await?;
    let chosen = choose(account.accounts())?;
    let result = match account.connect(chosen.account_id).await {
        Ok(_) => run(account).await,
        Err(error) => Err(error.into()),
    };
    // Also when the answer of connect was lost: that connection may be open and billed.
    if let Err(error) = account.disconnect_all().await {
        eprintln!("Not disconnected, so still billed: {error}");
    }
    result
}

/// What every example's `main` does.
pub async fn start(run: impl AsyncFnOnce(&TradeLockerAccount) -> Result<()>) -> ExitCode {
    let result = match TradeLockerAccount::from_env() {
        Ok(account) => connected(&account, run).await,
        Err(error) => Err(error.into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
