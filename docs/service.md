# TradeLockerService

The middle layer: `Decimal` values and symbol names.

```rust
let service = TradeLockerService::new(account.clone());
println!("{:?} {:?}", service.balance().await?, service.equity().await?);
let quote = service.quote("EURUSD").await?;
println!("{:?} {:?}", quote.bid, quote.ask);
let positions = service.positions(Some("EURUSD")).await?;
```

| Method | What it does |
| :-- | :-- |
| `balance()`, `equity()` | `Decimal`, or `None` when not available |
| `symbol(name_or_id)` | finds an instrument |
| `quote(symbol)` | bid and ask |
| `positions(symbol)` | open positions, all (`None`) or of one symbol |
| `history(from_ms, to_ms)`, `bars(symbol, period, from_ms, to_ms)` | at most 31 days and 1000 entries; see `has_more` |
| `order(symbol, side, type, quantity, options)` | places an order, sent exactly once |
| `order_and_wait(symbol, side, quantity, options)` | a market order, its result and its position |
| `prepare_order(symbol, side, quantity, options)` | reads what the order needs and sends nothing; `send_and_wait()` then sends it at once |
| `wait_for_result(&command)` | asks until the command has a final state, at most 45 seconds |
| `resolve_outcome(&lost)` | asks what became of a trade whose answer was lost, or of a command |
| `at_connection(connection_id)` | a copy that always uses one connection |

`side` is `Side::Buy` or `Side::Sell`. `type` is `OrderType::Market`, `Limit` or `Stop`. `quantity` is in units.
`options` holds the price, stop loss, take profit and request id:

```rust
let options = OrderOptions { price: Some(Decimal::new(105, 2)), ..Default::default() };
service.order("EURUSD", Side::Buy, OrderType::Limit, 1000, options).await?;
```

## Symbol names

The exact name comes first, then a name in any case, then the id. If several names fit in any case you get `SYMBOL_AMBIGUOUS` and nothing
is sent. The list is kept for one connection until the next connect or disconnect of it. It is read once more when a symbol is not in it.
