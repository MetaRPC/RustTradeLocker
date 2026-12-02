# TradeLockerSugar

The top layer: one line per trade. Quantities are units, not lots.

```rust
let sugar = TradeLockerSugar::from(account.clone());
let fill = sugar.buy_market_and_wait("EURUSD", 1000).await?;
match &fill.position {
    Some(position) => println!("{} units are really there", fill.quantity()?.unwrap_or_default()),
    None => println!("no position was found: check your open positions"),
}
```

| Method | What it does |
| :-- | :-- |
| `buy_market_and_wait`, `sell_market_and_wait` | `(symbol, units)`: the order, its result and the real position |
| `buy_market`, `sell_market` | `(symbol, units)`: only the first answer |
| `buy_limit`, `sell_limit`, `buy_stop`, `sell_stop` | `(symbol, units, price, stop_loss, take_profit)` |
| `protect(position_id, stop_loss, take_profit)` | `None` leaves a value as it is |
| `clear_protection(position_id, stop_loss, take_profit)` | removes the ones that are `true` |
| `close(position_id, units)` | closes a position, or part of it; with `None` it first reads the size of the position |
| `close_all(symbol)` | closes positions one after another and reports each of them |

A refused trade is not an error. It comes back as a command with the state `REJECTED` and an `error_code`.

The position of `buy_market_and_wait` is found by its id, or else by comparing the positions before and after. If the position existed
before (netting account), its size is the sum. If several new positions appear at once, it says `None`, because nobody can tell which one
is yours.

## close_all

```rust
for result in sugar.close_all(None).await? {
    match &result.outcome {
        CloseOutcome::Answered(command) => println!("{}: {}", result.position_id, command.state().as_str_name()),
        CloseOutcome::Failed(error) => println!("{}: {error}", result.position_id),
        CloseOutcome::NotAttempted => println!("{}: not attempted", result.position_id),
    }
}
```

It stops after a close whose outcome is unknown. Every result has its request id, so nothing is lost. `Answered` is not always the end:
wait with `wait_for_result` while the state is `SUBMITTED`.
