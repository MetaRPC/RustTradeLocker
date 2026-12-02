# RustTradeLocker SDK: Rust SDK for the MetaRPC TradeLocker API

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Read accounts, stream prices and trade on TradeLocker from Rust. You talk to the MetaRPC cloud over gRPC, so you run no trading terminal.

> **Demo accounts only for now.** The production service currently accepts TradeLocker demo accounts, not live ones.

> **An open connection costs money until you disconnect it.** The first hour is the minimum. Ending your program or calling `close()` does
> not stop it. Always call `disconnect()`, also after an error. `account.connection_ids()` lists what is still open, and
> `account.disconnect_all()` closes it. Open positions stay at the broker.

> **Without a key you get a trial.** It lasts about 15 minutes, with 3 connections per sign-in, and the service chooses the connection
> ids. Never trade unattended with it.

## Install

Rust 1.88 or newer. The crate is not on crates.io. Add it from this repository:

```toml
[dependencies]
metarpc-tradelocker = { git = "https://github.com/MetaRPC/RustTradeLocker.git" }
tokio = { version = "1", features = ["full"] }
```

You need a C compiler, because the TLS library `ring` has some C code: `gcc` or `clang` on Linux and macOS, the MSVC build tools or
MinGW-w64 on Windows. You do not need `protoc`.

## Quick start

```rust
use metarpc_tradelocker::{to_decimal, TradeLockerAccount};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::main]
async fn main() -> Result<()> {
    // Get your API key at https://mrpc.pro/my
    let account = TradeLockerAccount::new("your_mrpc_api_key")?;
    let result = read_account(&account).await;
    account.disconnect_all().await?; // also after an error: an open connection costs money
    result
}

async fn read_account(account: &TradeLockerAccount) -> Result<()> {
    account
        .authenticate_with_password("you@example.com", "your_password", "YOUR-SERVER")
        .await?;

    // Show the accounts and let the user choose one
    let accounts = account.accounts();
    for a in &accounts {
        let kind = if a.live { "LIVE" } else { "demo" };
        println!("{} {} {} {kind}", a.account_number, a.name, a.currency);
    }
    println!("Account number to use:");
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    let chosen = accounts.iter().find(|a| a.account_number == line.trim());
    let chosen = chosen.ok_or("that is not one of the accounts above")?;
    if chosen.live {
        return Err("demo accounts only".into());
    }
    account.connect(chosen.account_id.as_str()).await?;

    let summary = account.account_summary().await?;
    println!("{:?} {}", to_decimal(&summary.balance)?, summary.currency);
    Ok(())
}
```

Keep passwords and keys out of your source files. The examples read them from environment variables.

## Examples

```bash
git clone https://github.com/MetaRPC/RustTradeLocker.git
cd RustTradeLocker
cargo run --example quickstart
```

| File | What it does |
| :-- | :-- |
| [quickstart.rs](examples/quickstart.rs) | reads the account and one price |
| [streaming.rs](examples/streaming.rs) | prints live prices for 30 seconds |
| [low_level.rs](examples/low_level.rs) | raw requests and replies |
| [trading.rs](examples/trading.rs) | opens, protects and closes a small position, demo accounts only |

They ask which account to use, refuse live accounts, and always disconnect. They read `MRPC_API_KEY` and
`TRADELOCKER_EMAIL`, `TRADELOCKER_PASSWORD`, `TRADELOCKER_SERVER`.

## Three layers

| Type | Use it for |
| :-- | :-- |
| `TradeLockerAccount` | every API call, one method each |
| `TradeLockerService` | `Decimal` values, symbol names, waiting for results |
| `TradeLockerSugar` | one-line trading: `buy_market_and_wait`, `protect`, `close` |

## Good to know

- **Quantities are units, not lots.** One standard lot of EURUSD is 100000 units.
- **A missing value means "not available", never zero.** `to_decimal` then returns `None`.
- **Numbers are `Decimal` or integers.** A float does not compile.
- **A trading call is sent exactly once.** If its answer is lost you get `Error::TradeOutcomeUnknown`. Call `resolve_outcome` and check your positions. Do not send the order again blindly.
- **A trade you drop is remembered.** A timeout or an aborted task drops the future, and then it cannot return an error. Ask `account.take_dropped_trades()`.
- **The first answer is often `SUBMITTED`.** The result is not known yet. `wait_for_result` asks until there is one.
- **`COMPLETED` means the processing finished, not that everything was filled.** `buy_market_and_wait` gives you the real position.
- A command can also come back as `EXECUTION_UNKNOWN`. It is neither success nor failure.
- A refused trade is not an error. It comes back as a command with the state `REJECTED` and an `error_code`.
- **Every call stays on the connection that was in use when you made it.** Connecting another account never moves an order or a stream.
- Reads are retried up to twice when the service is briefly unavailable. Streams reconnect by themselves, also when the service ends them for an update.
- The code of an error, `error.code()`, is a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`.

More in [docs](docs/index.md).

## Tests

```bash
cargo test
```

The tests use a fake service inside the test process. They send nothing to the network.

## Links

- REST console: https://tl.mrpc.pro/apiui
- Portal and API keys: https://mrpc.pro/my

## License

[MIT](LICENSE)
