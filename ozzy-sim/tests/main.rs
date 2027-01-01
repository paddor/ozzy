//! Simulations of the state machine and the replication protocol, without an
//! actor or a broker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "simulation test support"
)]

mod canonical_state;
mod driver_liveness;
mod lifecycle;
mod replication;
