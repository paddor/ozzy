//! Tests of the public interface of the state machine, as one program.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

mod retention;
mod seek;
mod snapshot;
mod state;
