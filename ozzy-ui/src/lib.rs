//! Ozzy admin console. The core turns admin replies and key presses into
//! screens. It has no I/O and reads no clock, so a terminal and a browser
//! frontend drive the same [`App`].
//!
//! The `terminal` feature adds [`client`], [`commands`], [`reading`], and two binaries:
//! `ozzy-tui`, a crossterm frontend that polls the brokers' admin endpoints,
//! and `ozzy-admin`, which runs one command.
#![warn(missing_docs)]
#![forbid(unsafe_code)]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        reason = "product code is linted without cfg(test)"
    )
)]

mod app;
#[cfg(feature = "terminal")]
pub mod client;
mod cluster;
#[cfg(feature = "terminal")]
pub mod commands;
#[cfg(feature = "terminal")]
pub mod connect;
mod counters;
mod devices;
mod facts;
mod format;
mod health;
mod history;
mod leaders;
#[cfg(feature = "terminal")]
mod metrics;
mod model;
#[cfg(feature = "terminal")]
pub mod reading;
mod records;
mod rows;
mod table;
mod topic;
mod units;
mod view;

pub use app::{Action, App, Key, Mouse, Screen};
pub use health::{Problem, Severity};
pub use records::{Page, Record, Span, Start};

#[cfg(test)]
mod tests;
