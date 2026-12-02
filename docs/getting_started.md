# Getting started

## Install

Rust 1.88 or newer. The crate is not on crates.io. Add it from the repository:

```bash
cargo new my-bot
cd my-bot
cargo add metarpc-tradelocker --git https://github.com/MetaRPC/RustTradeLocker.git
cargo add tokio --features full
```

You need a C compiler for the TLS library `ring`. You do not need `protoc`.

On Windows you can use the MSVC toolchain, or the GNU toolchain (`x86_64-pc-windows-gnu`) with MinGW-w64 on `PATH`.

## API key and trial

Get a key at [mrpc.pro/my](https://mrpc.pro/my). Pass it to `new`, or set the environment variable `MRPC_API_KEY`.

```rust
let account = TradeLockerAccount::new("your_mrpc_api_key")?;
let account = TradeLockerAccount::from_env()?;
```

Without a key the SDK sends `TRIAL`, and `account.is_trial()` is true. In the trial:

* a connection closes by itself after about 15 minutes, while your positions stay open at the broker;
* you get 3 connections per sign-in, and a limited number of starts per broker account and day;
* the service chooses the connection ids, so an `id` of your own is ignored;
* anyone who knows the connection id can use the connection. Keep it private.

Never trade unattended with the trial.

`TradeLockerAccount::builder()` has the other settings: `grpc_server`, `id`, `call_timeout` and `stream_silence`.
A server without TLS (`http://`) is accepted only on `localhost`, `127.0.0.1` and `[::1]`.

## Sign in

```rust
account.authenticate_with_password(email, password, server).await?;
```

The password is sent once and the SDK does not keep it.

To connect on a later run without signing in again, store the grant id (it is a secret):

```rust
let grant_id = account.grant_id(); // store this
account.connect_with_grant(account_id, grant_id).await?;
```

## Choose an account and connect

`account.accounts()` lists the accounts of this sign-in. It can be empty. Show the number, the name and whether it is live, and let the
user choose one.

```rust
for a in account.accounts() {
    println!("{} {} live: {}", a.account_number, a.name, a.live);
}
let wanted = "1001"; // what the user typed
let accounts = account.accounts();
let chosen = accounts.iter().find(|a| a.account_number == wanted && !a.live);
let chosen = chosen.ok_or("no such demo account")?;
account.connect(chosen.account_id.as_str()).await?;
```

`connect` fills `account.id()`, the connection id. Keep it private.
Give the builder a GUID of your own as `id` to use the same connection id on every run.
`connect` and the sign-in calls are never repeated by the SDK.

## First read

```rust
let summary = account.account_summary().await?;
println!("{:?} {}", to_decimal(&summary.balance)?, summary.currency);
account.disconnect().await?;
```

## Always disconnect

```rust
let guard = account.disconnect_guard();
// ... your work ...
for failed in guard.finish().await {
    eprintln!("still open and billed: {} {}", failed.connection_id, failed.error);
}
```

| What happens | What you need |
| :-- | :-- |
| normal end, or an error | `guard.finish()` or `disconnect_all()` |
| panic, aborted task, runtime shut down | the guard: dropping it disconnects everything at once, blocks the thread for about 10 seconds at most (longer while a connect is still unclear), and warns on stderr when something stays open |
| Ctrl+C, SIGTERM, SIGHUP (the terminal closes) | catch it with `tokio::signal`. Without that the process ends and nothing is closed |
| a broken output pipe (`| head`) | `println!` panics then. Write with `writeln!` and ignore the error, so that your clean-up goes on |
| `panic = "abort"`, a guard in a `static` | nothing helps: do not do this |
| `kill -9`, power cut, `std::process::exit` | nothing helps. Disconnect on the next start: store the connection id, or use a fixed GUID |

`disconnect_all()` tries every connection of `connection_ids()` and the one in use, all at the same time. It counts one that is already gone as
closed, and returns the ones that failed.
A disconnect takes 10 seconds at most. Once it has started, dropping its future does not take it back.

The same goes for `connect`: once it is sent, dropping its future (`select!`, `timeout`, an aborted task) does not stop it, because the
connection may be open already. A disconnect waits for a running connect of the same id, at most until the time limit of that connect. When a
connect got no clear answer, the connection can still open a little later. So `TERMINAL_INSTANCE_NOT_FOUND` counts as closed only when it
has stayed the answer for 5 seconds. Until then the id stays in `connection_ids()`.

## Runtimes

Every call needs a tokio runtime with timer and network, as `#[tokio::main]` makes it. Without one you get `Error::NoRuntime` and nothing is
sent. In a program without async code use one runtime:

```rust
let runtime = tokio::runtime::Runtime::new()?;
let summary = runtime.block_on(account.account_summary())?;
```

Several runtimes, one after another or at the same time, work too. Do not call `block_on` inside async code: tokio panics.

## Limits

| Call | Limit |
| :-- | :-- |
| `history`, `bars` | `limit` is required, 1 to 1000; at most 31 days per call. `has_more` means there is more: ask again with a later start |
| `service.history`, `service.bars` | the same, with the limit 1000 |
| `history` | TradeLocker usually returns only the current session of the broker. Look at `coverage`. The profit of a deal is usually missing |
| `on_quotes` | 1 to 20 symbols |
| request ids | 8 to 100 characters of `A-Z a-z 0-9 _ -` |
