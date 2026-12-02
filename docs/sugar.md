# TradeLockerSugar

The top layer: one line per trade. Quantities are units, not lots.

```rust
let sugar = TradeLockerSugar::from(account.clone());
let fill = sugar.buy_market_and_wait("EURUSD", 1000).await?;
match &fill.position {
    Some(position) => println!("{} has {:?} units, {:?} of them new", position.id, fill.quantity()?, fill.filled),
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
| `close_units(position_id, units)` | closes so many units of a position |
| `close(position_id)` | closes ALL units of a position; it first reads the size |
| `close_all(symbol)` | closes positions one after another and reports each of them |

A refused trade is not an error. It comes back as a command with the state `REJECTED` and an `error_code`.

The position of `buy_market_and_wait` is the one that the command names. When it names none, `fill.position` and `fill.filled` are `None`,
and `fill.candidates` holds the positions of this symbol that are new or have changed. They can belong to another trade, also when the size is
the same, so never close one of them without looking.

## Netting accounts

A netting account keeps one position per symbol, so an order changes the one you already have.

| Field | Meaning |
| :-- | :-- |
| `fill.position` | the position as it is now |
| `fill.existed_before` | it was there before this order. Do not change its stop loss |
| `fill.filled` | the units this order added. `None`: nobody can tell, for example when the order went against the position, or when more was added than it ordered |
| `fill.older_changed` | older positions of this symbol that are gone, smaller or turned around now. Nobody can tell whether this order did that |
| `fill.quantity()` | the whole size, with the older units |

Close only what you bought, and only when you know how much that is. `close` and `close_all` close everything, also older units.

```rust
let fill = sugar.buy_market_and_wait("EURUSD", 1000).await?;
if let (Some(position), Some(units)) = (&fill.position, fill.filled) {
    sugar.close_units(&position.id, units).await?;
} else {
    println!("nobody can tell what this order did: check the account");
}
```

After an error in the helper you get `TradeOutcomeUnknown` with the request id. If you drop it, the trade is in `take_dropped_trades()`.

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
wait with `wait_for_result(&**command)` while the state is `SUBMITTED`. If you drop it half way, nothing more is sent; the closes it sent
are in `account.sent_trades()` with their answers. The ones without a final answer are also in `account.take_dropped_trades()`.
