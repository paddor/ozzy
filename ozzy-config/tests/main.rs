//! Tests of the public interface of the deployment configuration, as one program.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

mod config;
mod dedup;
mod delay;
mod logs;

/// The example deployment of one broker.
const SINGLE: &str = include_str!("fixtures/single.toml");
