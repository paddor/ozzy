#![doc = "Sans-I/O application protocol and shared message types for Ozzy."]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(clippy::indexing_slicing, clippy::arithmetic_side_effects)]
#![cfg_attr(
    test,
    allow(
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "product code is linted without cfg(test)"
    )
)]

pub mod access;
pub mod admin;
pub mod append;
pub mod beat;
pub mod clock;
pub mod data;
pub mod directory;
mod envelope;
pub mod group;
pub mod handshake;
pub mod layout;
pub mod nack;
pub mod producer;
pub mod progress;
pub mod reader;
mod types;
mod utc;
mod wire;

pub use envelope::{
    ENVELOPE_BYTES, Envelope, EnvelopeError, EnvelopeLimits, Frames, Opcode, Packet, VERSION,
    decode_packet, refuse_hello,
};
pub use types::*;
pub use utc::utc;

/// What a program of this release prints for `--version`: the release, which is
/// [`RELEASE`], and the protocol [`VERSION`].
pub fn version_text() -> &'static str {
    static TEXT: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| format!("{RELEASE} (protocol {VERSION})"));
    &TEXT
}

/// The Ozzy release. All its crates have the same number.
pub const RELEASE: &str = env!("CARGO_PKG_VERSION");
