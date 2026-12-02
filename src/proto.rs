//! The generated messages and gRPC clients. They are committed under `package/`, so building this crate needs no `protoc`.
#![allow(clippy::all, missing_docs, rustdoc::all)]

include!("../package/tradelocker_api.rs");

// The generated text would show passwords, tokens, grants and connection ids.
use crate::helpers::error::masked;
use std::fmt::{Debug, Formatter, Result as FmtResult};

impl Debug for AuthenticationRequest {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str("AuthenticationRequest { .. }")
    }
}

impl Debug for AuthenticationReply {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("AuthenticationReply")
            .field("accounts", &self.accounts)
            .finish_non_exhaustive()
    }
}

impl Debug for ConnectRequest {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("ConnectRequest")
            .field("account_id", &self.account_id)
            .finish_non_exhaustive()
    }
}

impl Debug for ConnectionData {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("ConnectionData")
            .field("id", &masked(&self.id))
            .field("account_id", &self.account_id)
            .field("environment", &self.environment)
            .field("created_ms", &self.created_ms)
            .field("expires_ms", &self.expires_ms)
            .finish()
    }
}

impl Debug for ReconnectData {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("ReconnectData")
            .field("id", &masked(&self.id))
            .field("account_id", &self.account_id)
            .field("environment", &self.environment)
            .field("link_was_alive", &self.link_was_alive)
            .field("link_was_recreated", &self.link_was_recreated)
            .field("throttled", &self.throttled)
            .field("retry_after_ms", &self.retry_after_ms)
            .field("actions", &self.actions)
            .finish_non_exhaustive()
    }
}
