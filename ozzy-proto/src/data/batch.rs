//! Group-owned records, borrowed without per-record owners.

use bytes::Bytes;

use super::OwnedRecord;
use crate::MessageId;

/// Payloads borrowed from either ordinary records or received frames.
#[derive(Debug, Clone, Copy)]
pub enum PayloadRef<'a> {
    /// Existing multipart owners.
    Parts(&'a [Bytes]),
    /// Descriptors and payload borrowed directly from a received frame.
    Encoded(super::EncodedParts<'a>),
}
impl<'a> PayloadRef<'a> {
    /// Opaque payload bytes. Encoded groups use their existing range bounds.
    pub fn payload_bytes(self) -> usize {
        match self {
            Self::Parts(p) => p.iter().map(Bytes::len).sum(),
            Self::Encoded(p) => p.payload_bytes(),
        }
    }
    /// Exact part count; empty payloads still count as one part.
    pub fn len(self) -> usize {
        match self {
            Self::Parts(p) => p.len(),
            Self::Encoded(p) => p.len(),
        }
    }
    /// Whether the record has no parts.
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }
    /// Borrow each part without constructing shared owners.
    pub fn iter(self) -> impl ExactSizeIterator<Item = &'a [u8]> + DoubleEndedIterator + Clone {
        match self {
            Self::Parts(p) => PayloadIter::Parts(p.iter()),
            Self::Encoded(p) => PayloadIter::Encoded(p.iter()),
        }
    }
    /// Materialize at an API that requires independently owned records.
    pub fn to_owned(self) -> super::RecordPayload {
        match self {
            Self::Parts(p) => p.iter().cloned().collect(),
            Self::Encoded(p) => p.iter().map(Bytes::copy_from_slice).collect(),
        }
    }
}
impl PartialEq for PayloadRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}
impl Eq for PayloadRef<'_> {}

#[derive(Clone)]
enum PayloadIter<'a> {
    Parts(std::slice::Iter<'a, Bytes>),
    Encoded(super::Parts<'a>),
}

impl<'a> Iterator for PayloadIter<'a> {
    type Item = &'a [u8];
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Parts(p) => p.next().map(Bytes::as_ref),
            Self::Encoded(p) => p.next(),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = match self {
            Self::Parts(p) => p.len(),
            Self::Encoded(p) => p.len(),
        };
        (n, Some(n))
    }
}
impl DoubleEndedIterator for PayloadIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Parts(p) => p.next_back().map(Bytes::as_ref),
            Self::Encoded(p) => p.next_back(),
        }
    }
}
impl ExactSizeIterator for PayloadIter<'_> {}

/// One borrowed record with no reference count or allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchRecord<'a> {
    /// Payload representation.
    pub encoding: super::Encoding,
    /// Exact application record identity.
    pub message_id: MessageId,
    /// Opaque parts, preserving empty boundaries.
    pub payload: PayloadRef<'a>,
}
impl BatchRecord<'_> {
    /// Materialize only at an independently owned record API boundary.
    pub fn to_owned(self) -> OwnedRecord {
        OwnedRecord {
            encoding: self.encoding,
            message_id: self.message_id,
            payload: self.payload.to_owned(),
        }
    }
}

/// Records owned once per append.
#[derive(Debug, Clone)]
pub enum RecordBatch {
    /// General multipart records, retaining their original payload owners.
    General(Vec<OwnedRecord>),
    /// Indexed received frames, shared once for the complete batch.
    Encoded(super::IndexedRecords),
}
impl Default for RecordBatch {
    fn default() -> Self {
        Self::General(Vec::new())
    }
}
impl From<Vec<OwnedRecord>> for RecordBatch {
    fn from(records: Vec<OwnedRecord>) -> Self {
        Self::General(records)
    }
}
impl RecordBatch {
    /// General records, unless the group borrows a received frame; never
    /// materializes a table.
    pub fn general(&self) -> Option<&[OwnedRecord]> {
        match self {
            Self::General(r) => Some(r),
            Self::Encoded(_) => None,
        }
    }

    /// Number of records.
    pub fn len(&self) -> usize {
        match self {
            Self::General(r) => r.len(),
            Self::Encoded(r) => r.len(),
        }
    }
    /// Whether this group is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Borrow one record without materializing a payload owner.
    pub fn get(&self, index: usize) -> Option<BatchRecord<'_>> {
        match self {
            Self::General(r) => r.get(index).map(|r| BatchRecord {
                encoding: r.encoding,
                message_id: r.message_id,
                payload: PayloadRef::Parts(&r.payload),
            }),
            Self::Encoded(r) => r.get(index),
        }
    }
    /// Borrow records in order.
    pub fn iter(&self) -> BatchIter<'_> {
        BatchIter {
            records: self,
            indices: 0..self.len(),
        }
    }
    /// Consume general records unchanged, copying received ones.
    pub fn into_owned(self) -> Vec<OwnedRecord> {
        match self {
            Self::General(r) => r,
            Self::Encoded(r) => r.into_owned(),
        }
    }
}
impl PartialEq for RecordBatch {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}
impl Eq for RecordBatch {}
impl<'a> IntoIterator for &'a RecordBatch {
    type Item = BatchRecord<'a>;
    type IntoIter = BatchIter<'a>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Linear, allocation-free group cursor.
#[derive(Debug, Clone)]
pub struct BatchIter<'a> {
    records: &'a RecordBatch,
    indices: std::ops::Range<usize>,
}
impl<'a> Iterator for BatchIter<'a> {
    type Item = BatchRecord<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        self.records.get(self.indices.next()?)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.indices.size_hint()
    }
}
impl DoubleEndedIterator for BatchIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.records.get(self.indices.next_back()?)
    }
}
impl ExactSizeIterator for BatchIter<'_> {}
impl std::iter::FusedIterator for BatchIter<'_> {}
