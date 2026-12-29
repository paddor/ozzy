//! Shared reader cursor outcomes, bounded delivery storage, and response payloads.

use bytes::Bytes;
pub(crate) use ozzy_core::reader::ReadOutcome as ReadState;
pub(crate) use ozzy_core::reader::ReadScheduler;
use ozzy_proto::nack::{RetryClass, code};

pub(crate) fn reader_frame(
    payload: crate::replicated::payload::Lease,
    shared: Option<Bytes>,
) -> Bytes {
    crate::profiling::count(
        if shared.is_some() {
            crate::profiling::Event::SharedReaderBytes
        } else {
            crate::profiling::Event::CopiedReaderBytes
        },
        shared.as_ref().map_or(payload.body.len(), Bytes::len) as u64,
    );
    match shared {
        Some(bytes) => payload.freeze_shared(bytes),
        None => payload.freeze(),
    }
}

mod delivery;
pub(crate) use delivery::Delivery;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Failure {
    pub(crate) code: u16,
    pub(crate) retry: RetryClass,
    detail: [u8; 16],
    size: usize,
}

impl Failure {
    pub(crate) fn detail(&self) -> &[u8] {
        &self.detail[..self.size]
    }

    pub(crate) fn new(code: u16) -> Self {
        Self {
            code,
            retry: match code {
                code::STALE_AUTHORITY | code::NOT_ADMITTED => RetryClass::AfterAuthorityRefresh,
                code::CAPACITY => RetryClass::AfterBackoff,
                code::UNCERTAIN => RetryClass::UnknownOutcome,
                _ => RetryClass::Permanent,
            },
            detail: [0; 16],
            size: 0,
        }
    }

    pub(crate) fn position(code: u16, position: u64) -> Self {
        let mut failure = Self::new(code);
        failure.detail[..8].copy_from_slice(&position.to_be_bytes());
        failure.size = 8;
        failure
    }

    pub(crate) fn record_too_large(bytes: usize, parts: usize) -> Self {
        let mut failure = Self::position(code::READ_BOUNDS, bytes as u64);
        failure.detail[8..].copy_from_slice(&(parts as u64).to_be_bytes());
        failure.size = 16;
        failure
    }
    pub(crate) fn ambiguous(first: u64, last: u64) -> Self {
        let mut failure = Self::position(code::RECORD_AMBIGUOUS, first);
        failure.detail[8..].copy_from_slice(&last.to_be_bytes());
        failure.size = 16;
        failure
    }
}
