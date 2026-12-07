//! JNI lifecycle and FFM scalar adapters to the existing Rust SDK.
#![deny(unsafe_code)]
#![warn(missing_docs)]
mod execution;

/// Java threads copy record payloads and the SDK owner frees them after
/// confirmation. glibc frees across threads under the owning arena's lock;
/// mimalloc returns them to the owning thread without one.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;
mod ffi;
mod group;
mod input;
mod state;
#[cfg(test)]
mod tests;
mod values;
