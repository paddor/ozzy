//! Ozzy admin console. The core turns admin replies and key presses into
//! screens. It has no I/O and reads no clock, so a terminal and a browser
//! frontend drive the same [`App`].
//!
//! The `terminal` feature adds [`client`], [`commands`], and two binaries:
//! `ozzy-tui`, a crossterm frontend that polls one broker's admin endpoint,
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
#[cfg(feature = "terminal")]
pub mod commands;
#[cfg(feature = "terminal")]
pub mod connect;
mod facts;
mod format;
mod model;
mod topic;
mod view;

pub use app::{Action, App, Key, Mouse, Screen};

#[cfg(test)]
mod tests;
