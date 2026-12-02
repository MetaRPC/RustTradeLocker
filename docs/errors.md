# Errors

Every call returns `Result<_, Error>`.

| Error | Meaning |
| :-- | :-- |
| `Error::Api` | the service refused the call, or could not be reached; holds `code`, `status_code`, `message`, `client_request_id`, `connection_id` |
| `Error::TradeOutcomeUnknown` | a trade lost its answer, see [Trading safely](trading_safety.md) |
| `Error::InvalidArgument` | a wrong argument, refused before anything was sent, or a number in a reply that cannot be read |
| `Error::Closed` | you closed the account object; nothing was sent |
| `Error::NoRuntime` | you called it outside a tokio runtime; nothing was sent |

`error.code()` is a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`, or the gRPC status name when there is no reason.

| Code | What to do |
| :-- | :-- |
| `TRADE_OUTCOME_UNKNOWN` | call `resolve_outcome`, check your positions |
| `TERMINAL_INSTANCE_NOT_FOUND` | the connection is not known, closed or expired: connect again |
| `SYMBOL_NOT_FOUND` | the symbol name is not one of `symbols()` |
| `SYMBOL_AMBIGUOUS` | several names fit: use the exact name or the id |
| `POSITION_NOT_FOUND` | no open position has this id; nothing was sent |
| `API_KEY_INVALID`, `API_KEY_REQUIRED`, `CONTRACTOR_NOT_FOUND` | check your key |
| `API_KEY_READ_ONLY` | this key may only read |
| `INSUFFICIENT_FUNDS` | top up your MetaRPC balance |
| `GRANT_NOT_FOUND` | sign in again |
| `REAUTHENTICATION_REQUIRED`, `HTTP_401`, `HTTP_403`, `CH_ACCESS_TOKEN_INVALID`, `OA_AUTH_TOKEN_EXPIRED` | the broker sign-in has expired: sign in again |
| `CONNECTION_ID_IN_USE` | the id belongs to another account or owner: use another GUID |
| `CONNECTION_REUSED` | the connection id now belongs to another account; nothing was sent |
| `AMBIGUOUS_REQUEST_ID` | this request id was used on several connections: say which one |
| `CONNECTION_ID_INVALID` | the id is not a GUID |
| `SESSION_LIMIT_REACHED`, `GRANT_LIMIT_REACHED` | too many open connections or sign-ins: disconnect what you do not need |
| `TRIAL_EXPIRED` | the trial of this sign-in is over |
| `TRIAL_ACCOUNT_LIMIT`, `TRIAL_RATE_LIMITED`, `TRIAL_CAPACITY_REACHED` | no more trial starts now: wait, or use a key |
| `RATE_LIMITED`, `AUTHORITY_BUSY` | too many requests: wait a little |
| `PROVIDER_UNAVAILABLE`, `AUTHORITY_UNAVAILABLE`, `SERVICE_STARTING` | try again in a moment |
| `REQUIRED_MARGIN_UNSUPPORTED` | TradeLocker cannot tell the margin |
| `HTTP_307`, `HTTP_502` and so on | something between you and the service answered |
| `STREAM_ENDED`, `STREAM_SILENT` | only in `on_reconnect`: the stream opens again by itself |
