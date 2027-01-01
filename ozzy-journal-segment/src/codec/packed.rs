use ozzy_journal::operation::OperationHeader;

use super::Digest;

/// What the entry header of an operation needs to know of it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PackedOperation {
    pub(crate) header: OperationHeader,
    pub(crate) body_bytes: usize,
    pub(crate) body_digest: Digest,
}
