//! Rust SDK for the MetaRPC TradeLocker API: accounts, quotes, history, streaming and trading over gRPC.
//!
//! **Demo accounts only for now.**
//!
//! **An open connection is billed until `disconnect`.** The first hour is the minimum. Ending the program does not stop it.
//!
//! Source layout:
//! - [`proto`]: the generated messages and gRPC clients (committed under `package/`, no `protoc` needed);
//! - [`tradelocker`]: the three layers, [`TradeLockerAccount`] (low), [`TradeLockerService`] (middle), [`TradeLockerSugar`] (top);
//! - [`helpers`]: errors, exact decimals and streams.
//!
//! Quantities are units, not lots. A missing value means "not available", never zero. A trading call is sent exactly once:
//! see [`TradeOutcomeUnknown`].

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod helpers;
pub mod proto;
pub mod tradelocker;

pub use helpers::error::{ApiException, Error, Result, TradeOutcomeUnknown};
pub use helpers::stream::{EventStream, Reconnect, StreamStopper};
pub use helpers::values::{dec, to_decimal};
pub use tradelocker::account::{
    new_request_id, DisconnectGuard, FailedDisconnect, SentCommand, SentTrade, TradeLockerAccount,
    TradeLockerAccountBuilder,
};
pub use tradelocker::service::{
    BidAsk, Fill, OrderOptions, OrderType, PreparedOrder, Side, TradeLockerService, Unresolved,
    WAIT_FOR_RESULT,
};
pub use tradelocker::sugar::{CloseOutcome, CloseResult, TradeLockerSugar};

/// The decimal type of this crate.
pub use rust_decimal::Decimal;
/// The gRPC status codes.
pub use tonic::Code as StatusCode;
