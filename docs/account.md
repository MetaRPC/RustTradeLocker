# TradeLockerAccount

The low layer. One method per API call. Messages are in `metarpc_tradelocker::proto`.

| Method | What it does |
| :-- | :-- |
| `authenticate_with_password(email, password, server)` | signs in |
| `authenticate(request)` | the raw sign-in call |
| `connect(account_id)` | opens one account; billed until you disconnect |
| `connect_with_grant(account_id, grant_id)` | opens one account of an earlier sign-in |
| `connect_by_token()` | checks the connection |
| `reconnect(force)` | repairs the broker link |
| `disconnect()` | closes the connection in use |
| `disconnect_from(connection_id)` | closes one connection |
| `disconnect_all()` | closes everything this object opened, and returns what it could not close |
| `disconnect_guard()` | disconnects when it is dropped, see [Always disconnect](getting_started.md#always-disconnect) |
| `connection_ids()` | what this object opened and did not close |
| `at_connection(connection_id)` | a copy that always uses one connection |
| `close()` | closes the network channel and ends the streams; does **not** disconnect |
| `get_capabilities()` | what the service supports; needs no connection |
| `account_summary()` | balance, equity, margin, profit |
| `opened_orders()` | open positions and pending orders |
| `history(request)` | deals, at most 31 days, `limit` 1 to 1000 |
| `journal()` | recent events and commands |
| `symbols()` | all instruments |
| `symbol_info(symbol_id)` | one instrument |
| `quote(symbol_id)` | bid and ask |
| `required_margin(request)` | TradeLocker answers `REQUIRED_MARGIN_UNSUPPORTED` |
| `bars(request)` | price bars: M1 M5 M15 M30 H1 H4 D1 W1 MN1; at most 31 days, `limit` 1 to 1000 |
| `get_command(operation, client_request_id)` | stored state of a trading command |
| `order_send(request)` | places an order |
| `order_cancel(request)` | cancels a pending order |
| `order_modify(request)` | changes a pending order |
| `position_close(request)` | closes a position or part of it; needs a quantity |
| `position_modify(request)` | changes stop loss or take profit |
| `take_dropped_trades()` | trades whose futures were dropped on their way |
| `sent_trades()` | every trade this object sent, with its request id and connection |
| `on_quotes(symbol_ids)` | stream of prices, 1 to 20 symbols |
| `on_trade()` | stream of positions and orders |
| `on_account()` | stream of account figures |

Reads are tried up to three times when the service is briefly unavailable (status `UNAVAILABLE`), within the call timeout.
Nothing else is repeated. Redirects are never followed.

An account is cheap to clone; the clones share one state.

Printing any object with `{:?}` never shows the API key, tokens, the grant or a whole connection id.

## Connections

One account object can open several connections, one after another. Calls use the newest one.

* Connecting again does **not** close the earlier connection. It stays billed and stays in `connection_ids()`.
* Every call, every retry and every stream stays on the connection that was in use when you made the call. A later `connect` never
  moves an order that is being prepared, or a running stream.
* Each `connect` gets a new GUID from the SDK. When the answer of `connect` is lost, calling it again for the same account uses the same
  GUID, so you do not open a second connection.
* Symbol ids belong to one connection. Another account can have other ids.
* After a restart with a fixed GUID, `connect_by_token()` tells the SDK which account is behind it, and adds it to `connection_ids()`.
  `disconnect_all()` closes it as soon as any call or stream was sent with it, also when that call failed.
* Every spelling of a GUID (upper case, no dashes) means the same connection. The SDK uses lower case with dashes, as the service does.
  Request ids are different: there `A` and `a` are two ids.
* Printing an object of this SDK with `{:?}`, `{:#?}`, `dbg!` or the `?` of `tracing` hides the key, the password, the tokens and the grant, and
  shortens the connection id. **Not hidden** are fields you print yourself: `account.id()`, `account.api_key()`, `data.id`, `sent.connection_id`,
  `failed.connection_id`, `request.password`, and the protobuf bytes of a message. The messages have no `serde` support, so a JSON library
  cannot print them by accident.
* When a connect is refused, its id is forgotten only if this call made it. An error made up by the network is never a refusal. An id from a lost `connect` stays in `connection_ids()`.
  The error names the id it tried: `error.connection_id()`.
* If you use your own GUID for one account, disconnect, and then use it for another account, everything from before ends with
  `CONNECTION_REUSED`, from the moment the new `connect` is sent, also when its answer is late or lost. Nothing is sent to the wrong account.
  The SDK can see this only inside one account object and its clones.

```rust
account.connect("1").await?;
let first = account.id();
account.connect("2").await?;
let summary = account.at_connection(first.as_str()).account_summary().await?; // account 1
account.disconnect_from(first).await?;
account.disconnect().await?;
```

## Numbers

Money, prices and quantities are decimal text on the wire.

```rust
let price = dec(Decimal::new(110001, 5)); // 1.10001; a float does not compile
let balance = to_decimal(&summary.balance)?; // None means "not available", never zero
```

A `Decimal` holds 28 digits. A longer number in a reply is an error, never a rounded number; its exact text is in `value`.

Quantities are units, not lots.
