# Trading safely

## The whole flow

Send the order, wait for the result, find the position, protect it, close it. Use the position you found, never the one you expect.

```rust
let fill = sugar.buy_market_and_wait("EURUSD", 1000).await?;
let Some(position) = &fill.position else {
    println!("{}: the command names no position. One may be open: check!", fill.command.state().as_str_name());
    return Ok(());
};
let units = fill.filled.filter(|_| !fill.existed_before).ok_or("the order changed an older position: do not touch it")?;
let command = sugar.protect(&position.id, Some(Decimal::new(105, 2)), None).await?;
service.wait_for_result(&command).await?;
let command = sugar.close_units(&position.id, units).await?; // only what this order bought
service.wait_for_result(&command).await?;
```

Look at `service.positions(Some("EURUSD"))` before you buy: if there is a position already, a netting account adds to it.
If the stop loss is refused, still close. Never send a close again whose outcome is unknown. The trading example does all of this, and it
prints `WARNING: position <id> may still be open` on every way out until the position is confirmed closed.

TradeLocker also accepts the stop loss together with the order, so the position is never without one:

```rust
let options = OrderOptions { stop_loss: Some(Decimal::new(105, 2)), ..Default::default() };
let fill = service.order_and_wait("EURUSD", Side::Buy, 1000, options).await?;
```

## Command states

| State | Final | Meaning |
| :-- | :-- | :-- |
| `ACCEPTED`, `DISPATCHING` | no | the service has it and is sending it to the broker |
| `SUBMITTED` | no | the broker has it, the result is not known yet. A limit or stop order stays here while it waits |
| `COMPLETED` | yes | the processing finished. **It does not mean "filled":** the order can be filled, filled in part, or cancelled by the broker. Look at the position |
| `REJECTED` | yes | refused, see `error_code`; this is an answer, not an error |
| `EXPIRED_BEFORE_DISPATCH` | yes | never sent to the broker |
| `EXECUTION_UNKNOWN` | no | nobody knows; neither success nor failure. Ask again, and check the open positions |

`wait_for_result` asks for at most 45 seconds and returns the last answer. Look at its state: it can still be one that is not final.

!!! note
    TradeLocker always answers `SUBMITTED`, and an order without a position id. Always wait for the result.

## Sent exactly once

The five trading calls are `order_send`, `order_cancel`, `order_modify`, `position_close` and `position_modify`.
**The SDK sends each of them exactly once.** Sending an order twice could open two positions.
The gRPC library below it, tonic, has no retries either, and redirects are never followed.

## When the answer is lost

The network can fail after the order was sent. Then nobody knows yet whether it was executed. The SDK returns `Error::TradeOutcomeUnknown`:

```rust
match sugar.buy_market("EURUSD", 1000).await {
    Err(Error::TradeOutcomeUnknown(lost)) => {
        // Only reads, never sends the order again
        match service.resolve_outcome(&lost).await? {
            Some(command) => println!("{}", command.state().as_str_name()),
            None => println!("no record: check the open positions before you decide anything"),
        }
    }
    result => {
        result?;
    }
}
```

`lost.operation`, `lost.client_request_id` and `lost.connection_id` name the trade. `resolve_outcome` asks the connection the trade was
sent on, also after another `connect`. It keeps asking for 45 seconds while the service is away or something on the way answers instead of
it. If it cannot reach the service, or the service refuses the question, it returns `TradeOutcomeUnknown` again: the question failed, not the
trade. It also takes a command, for example one in the state `EXECUTION_UNKNOWN`.

You get this error unless the service really refused the trade: after the statuses `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `UNKNOWN`, `INTERNAL`
and `CANCELLED`, after any break of the connection, after an answer that cannot be read, and after an error page of a proxy.

## When you drop a trade

In Rust you can drop a future at any time: `tokio::time::timeout`, `select!`, an aborted task. A dropped future cannot return an error.
The order may still be on its way. So the account remembers it:

```rust
let limit = std::time::Duration::from_secs(5);
if tokio::time::timeout(limit, sugar.buy_market("EURUSD", 1000)).await.is_err() {
    for lost in account.take_dropped_trades() {
        let found = service.resolve_outcome(&lost).await?;
        println!("{} {}: {found:?}", lost.operation, lost.client_request_id);
    }
}
```

They are kept in memory until you take them. A better way to limit the time is `call_timeout` on the builder: it returns the error.
`account.sent_trades()` lists the trades this object sent, with their answers.

Stopping always wins: after you drop a future or abort a task, the SDK sends nothing more. `buy_market_and_wait` reads the symbol and the
positions before it sends. If you want to look at your stop flag right before the send, use `prepare_order` and then `send_and_wait`.

If your program may stop in the middle of a trade, choose the request id first and store it with the connection id:

```rust
let (id, connection_id) = (new_request_id(), account.id()); // store both before you send
let options = OrderOptions { client_request_id: Some(id.clone()), ..Default::default() };
service.order("EURUSD", Side::Buy, OrderType::Market, 1000, options).await?;

// After a restart:
let lost = TradeOutcomeUnknown::new("OrderSend", id, connection_id);
let found = service.resolve_outcome(&lost).await?;
```

## Request ids

Every trade carries a `client_request_id` of 8 to 100 characters (`A-Z a-z 0-9 _ -`). The SDK makes one when you give none. The service
recognises a request it already has only on the same connection id. An answer (`SentCommand`) knows its connection. A plain `Command` does
not: if you used one request id on several connections, you get `AMBIGUOUS_REQUEST_ID` and say which one with
`Unresolved::from(&command).at_connection(id)`. Every error of a trading call names it: `error.client_request_id()`.
