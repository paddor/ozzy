//! Tests of the public interface of the replication protocol, as one program.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

mod configuration_record;
mod driver;
mod driver_rest;
mod fixture;
mod flow;
mod flow_probe;
mod flow_transmit;
mod lost_state;
mod normal;
mod view_change;
mod wire;
mod wire_election;
mod wire_flow;
mod wire_recovery;
mod wire_transfer;
