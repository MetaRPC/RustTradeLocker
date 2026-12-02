# RustTradeLocker

Rust SDK for the MetaRPC TradeLocker API. It reads accounts, streams prices and trades over gRPC, so you run no trading terminal.

!!! warning "Demo accounts only for now"
    The production service currently accepts TradeLocker demo accounts, not live ones.

!!! danger "An open connection costs money until you disconnect it"
    The first hour is the minimum. Ending your program, dropping the account object or calling `close()` does not stop it.
    Always call `disconnect_all()`, also after an error and after Ctrl+C. Open positions stay at the broker.

The endpoint is `tl.mrpc.pro:443` (gRPC over TLS).

| Page | What you find there |
| :-- | :-- |
| [Getting started](getting_started.md) | install, sign in, first read, trial, limits |
| [TradeLockerAccount](account.md) | one method per API call, connections |
| [TradeLockerService](service.md) | `Decimal` values, symbol names, waiting for results |
| [TradeLockerSugar](sugar.md) | one-line trading |
| [Trading safely](trading_safety.md) | the whole flow, every state, lost answers |
| [Streaming](streaming.md) | live prices, positions and account figures |
| [Errors](errors.md) | `Error` and its codes |
