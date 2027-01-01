//! Tests of the public interface of the segment files, as one program.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

mod checkpoint;
mod codec;
mod index;
mod index_file;
mod metadata;
