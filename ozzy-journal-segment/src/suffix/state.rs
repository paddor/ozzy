//! What a suffix installation knows of the journal it changes.

use crate::{
    CurrentReference, DecodeLimits, Manifest, OperationLimits, SegmentHeader, WriterPosition,
};

#[derive(Clone, Copy)]
pub(crate) struct Source<'a> {
    pub(crate) manifest: &'a Manifest,
    pub(crate) current: CurrentReference,
    pub(crate) header: &'a SegmentHeader,
    /// Must equal `durable` before an installation starts.
    pub(crate) written: WriterPosition,
    pub(crate) durable: WriterPosition,
    /// No failed or canceled mutation fences the journal.
    pub(crate) healthy: bool,
    pub(crate) decode: DecodeLimits,
    pub(crate) operations: OperationLimits,
    pub(crate) max_segments: usize,
}
