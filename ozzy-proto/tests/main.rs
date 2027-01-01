//! Tests of the public interface of the application protocol, as one program.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

mod append;
mod envelope;
mod handshake;
mod nack;
mod reader;
mod stream;
