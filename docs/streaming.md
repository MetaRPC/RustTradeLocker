# Streaming

```rust
let mut events = account
    .on_quotes([symbol.id])
    .on_reconnect(|lost| println!("{} reconnects: {}", lost.stream, lost.reason.code));
while let Some(event) = events.next().await {
    if let Some(quote) = event?.quote {
        println!("{:?} {:?}", to_decimal(&quote.bid)?, to_decimal(&quote.ask)?);
    }
}
```

* `on_quotes(symbol_ids)`: prices of 1 to 20 symbols
* `on_trade()`: positions and orders. Every event is the full list. **It is repeated also when nothing changed** (about ten times a second
  on TradeLocker, about once a second on cTrader). Compare it with the one before.
* `on_account()`: account figures, at least once a second

An `EventStream` is also a `futures::Stream`, so you can use `StreamExt`.

## Subscribing again

The stream opens again by itself:

* when the service is briefly unavailable or busy (`UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `RATE_LIMITED`, `AUTHORITY_BUSY`);
* when the service asks for it (`..._RESYNCHRONIZE`, `ACCOUNT_RESYNCHRONIZATION_REQUIRED`);
* when the service ends it, which it does each time it is updated (`STREAM_ENDED`);
* when the connection breaks, or the link is dead (a ping is not answered for 10 seconds);
* when no event came for 45 seconds (`STREAM_SILENT`).

The wait is 0.5 seconds at first and 10 seconds at most. It is short again only after an event arrived. Event sequence numbers then start again.

`on_reconnect` is called first, with the name of the stream and the reason. It runs inside the task that reads the stream, so it must not
block. If it panics, the panic is caught and the stream goes on. `reconnects()` counts.

A stream stays on the connection it was made on. If that connection is closed, it ends with `TERMINAL_INSTANCE_NOT_FOUND`.
Any other error is also returned once and ends the stream.

## Stopping

Drop the stream, or call `account.close()` from anywhere. Both are quiet: there is no error.
