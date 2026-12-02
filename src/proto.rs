//! The generated messages and gRPC clients. They are committed under `package/`, so building this crate needs no `protoc`.
#![allow(clippy::all, missing_docs, rustdoc::all)]

include!("../package/tradelocker_api.rs");

/// The generated text would show passwords and tokens.
impl std::fmt::Debug for AuthenticationRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthenticationRequest { .. }")
    }
}
