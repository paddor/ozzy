//! Borrow record descriptors directly from admitted native batches.

use bytes::Bytes;
use ozzy_proto::MessageId;
use ozzy_proto::data::{BatchIter, OwnedRecord, PayloadRef, RecordBatch};
use std::ops::Range;

use super::{AppendRecord, OperationCodecError};

/// Canonical append records, either described individually or borrowed from
/// a native input slice. Both representations have identical canonical bytes.
#[derive(Debug, Clone)]
pub struct AppendRecordList<'a>(pub(super) Storage<'a>);

#[derive(Debug, Clone)]
pub(super) enum Storage<'a> {
    Batch(BatchSlice<'a>),
    Described(Vec<AppendRecord<'a>>),
    Borrowed(&'a [OwnedRecord]),
    Owned(Vec<OwnedRecord>),
}

#[derive(Debug, Clone)]
pub(super) struct BatchSlice<'a> {
    batch: &'a RecordBatch,
    range: Range<usize>,
}
type SliceIter<'a> = std::iter::Take<std::iter::Skip<BatchIter<'a>>>;
impl<'a> BatchSlice<'a> {
    fn iter(&self) -> SliceIter<'a> {
        self.batch
            .iter()
            .skip(self.range.start)
            .take(self.range.len())
    }
}
fn check_range(batch: &RecordBatch, range: &Range<usize>) -> Result<(), OperationCodecError> {
    if range.start <= range.end && range.end <= batch.len() {
        Ok(())
    } else {
        Err(OperationCodecError::RecordRange)
    }
}

impl<'a> AppendRecordList<'a> {
    /// Original descriptor and payload run when the input uses shared wire
    /// storage. A partial selection uses its constant-time position table.
    pub(super) fn encoded_slice(&self) -> Option<ozzy_proto::data::Records<'_>> {
        let Storage::Batch(BatchSlice {
            batch: RecordBatch::Encoded(records),
            range,
        }) = &self.0
        else {
            return None;
        };
        records.range(range.clone())
    }

    /// Borrow a range of group-owned records, including packed tiny payloads.
    pub fn batch(batch: &'a RecordBatch, range: Range<usize>) -> Result<Self, OperationCodecError> {
        check_range(batch, &range)?;
        Ok(Self(Storage::Batch(BatchSlice { batch, range })))
    }

    /// Borrow an existing input vector without allocating record descriptors.
    pub fn borrowed(records: &'a [OwnedRecord]) -> Self {
        Self(Storage::Borrowed(records))
    }

    /// Number of logical records in this list.
    pub fn len(&self) -> usize {
        match &self.0 {
            Storage::Described(records) => records.len(),
            Storage::Owned(records) => records.len(),
            Storage::Borrowed(records) => records.len(),
            Storage::Batch(slice) => slice.range.len(),
        }
    }

    /// Whether the logical record list is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Access explicitly described records, without silently materializing
    /// borrowed input. Intended for callers constructing canonical operations.
    pub fn described(&self) -> Option<&[AppendRecord<'a>]> {
        match &self.0 {
            Storage::Described(records) => Some(records),
            Storage::Borrowed(_) | Storage::Batch(_) | Storage::Owned(_) => None,
        }
    }

    /// Iterate borrowed records without materializing a new descriptor table.
    pub fn iter(&self) -> RecordIter<'_, 'a> {
        RecordIter(match &self.0 {
            Storage::Batch(slice) => Iter::Batch(slice.iter()),
            Storage::Described(records) => Iter::Described(records.iter()),
            Storage::Borrowed(records) => Iter::Owned(records.iter()),
            Storage::Owned(records) => Iter::Owned(records.iter()),
        })
    }

    /// Borrow the record at this zero-based list position.
    pub fn get(&self, index: usize) -> Option<RecordRef<'_>> {
        match &self.0 {
            Storage::Batch(BatchSlice { batch, range }) => (index < range.len())
                .then(|| batch.get(range.start + index))?
                .map(RecordRef::batch),
            Storage::Described(records) => records.get(index).map(RecordRef::described),
            Storage::Borrowed(records) => records.get(index).map(RecordRef::owned),
            Storage::Owned(records) => records.get(index).map(RecordRef::owned),
        }
    }

    pub(super) fn owned(records: Vec<OwnedRecord>) -> Self {
        Self(Storage::Owned(records))
    }
}

impl<'a> From<Vec<AppendRecord<'a>>> for AppendRecordList<'a> {
    fn from(records: Vec<AppendRecord<'a>>) -> Self {
        Self(Storage::Described(records))
    }
}

impl<'a> FromIterator<AppendRecord<'a>> for AppendRecordList<'a> {
    fn from_iter<T: IntoIterator<Item = AppendRecord<'a>>>(records: T) -> Self {
        Self::from(records.into_iter().collect::<Vec<_>>())
    }
}

impl PartialEq for AppendRecordList<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self.iter().zip(other.iter()).all(|(a, b)| {
                a.encoding == b.encoding
                    && a.message_id == b.message_id
                    && a.parts.iter().eq(b.parts.iter())
            })
    }
}

impl Eq for AppendRecordList<'_> {}

impl<'a, 'data> IntoIterator for &'a AppendRecordList<'data> {
    type Item = RecordRef<'a>;
    type IntoIter = RecordIter<'a, 'data>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// A record view without payload ownership or per-record scratch storage.
#[derive(Debug, Clone, Copy)]
pub struct RecordRef<'a> {
    /// Payload representation, preserved through persistence and replay.
    pub encoding: ozzy_proto::data::Encoding,
    /// Application record identity preserved through retry and replay.
    pub message_id: MessageId,
    /// Opaque payload parts in record order.
    pub parts: RecordParts<'a>,
}

impl<'a> RecordRef<'a> {
    fn batch(record: ozzy_proto::data::BatchRecord<'a>) -> Self {
        Self {
            encoding: record.encoding,
            message_id: record.message_id,
            parts: match record.payload {
                PayloadRef::Parts(p) => RecordParts::Owned(p),
                PayloadRef::Encoded(p) => RecordParts::Encoded(p),
            },
        }
    }

    #[inline]
    fn described(record: &'a AppendRecord<'_>) -> Self {
        Self {
            encoding: record.encoding,
            message_id: record.message_id,
            parts: RecordParts::Described(&record.parts),
        }
    }

    #[inline]
    fn owned(record: &'a OwnedRecord) -> Self {
        Self {
            encoding: record.encoding,
            message_id: record.message_id,
            parts: RecordParts::Owned(&record.payload),
        }
    }
}

/// Borrowed multipart descriptors; no allocation even for many parts.
#[derive(Debug, Clone, Copy)]
pub enum RecordParts<'a> {
    /// Borrowed slices from an explicitly described record.
    Described(&'a [&'a [u8]]),
    /// Borrowed views of reference-counted owned payload parts.
    Owned(&'a [Bytes]),
    /// Multipart views decoded lazily from a validated wire descriptor.
    Encoded(ozzy_proto::data::EncodedParts<'a>),
}

impl<'a> RecordParts<'a> {
    /// Number of logical parts in this payload view.
    pub fn len(self) -> usize {
        match self {
            Self::Described(parts) => parts.len(),
            Self::Owned(parts) => parts.len(),
            Self::Encoded(parts) => parts.len(),
        }
    }

    /// Whether this payload view has no parts.
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Iterate borrowed payload parts in record order.
    pub fn iter(self) -> impl ExactSizeIterator<Item = &'a [u8]> + Clone {
        match self {
            Self::Described(p) => PartIter::Described(p.iter()),
            Self::Owned(p) => PartIter::Owned(p.iter()),
            Self::Encoded(p) => PartIter::Encoded(p.iter()),
        }
    }
}

#[derive(Clone)]
enum PartIter<'a> {
    Described(std::slice::Iter<'a, &'a [u8]>),
    Owned(std::slice::Iter<'a, Bytes>),
    Encoded(ozzy_proto::data::Parts<'a>),
}

impl<'a> Iterator for PartIter<'a> {
    type Item = &'a [u8];
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Described(p) => p.next().copied(),
            Self::Owned(p) => p.next().map(Bytes::as_ref),
            Self::Encoded(p) => p.next(),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = match self {
            Self::Described(p) => p.len(),
            Self::Owned(p) => p.len(),
            Self::Encoded(p) => p.len(),
        };
        (n, Some(n))
    }
}
impl ExactSizeIterator for PartIter<'_> {}

/// Iteration over the borrowed records of one list.
#[derive(Debug, Clone)]
pub struct RecordIter<'a, 'data>(Iter<'a, 'data>);

#[derive(Debug, Clone)]
enum Iter<'a, 'data> {
    Batch(SliceIter<'data>),
    Described(std::slice::Iter<'a, AppendRecord<'data>>),
    Owned(std::slice::Iter<'a, OwnedRecord>),
}

impl<'a, 'data: 'a> Iterator for RecordIter<'a, 'data> {
    type Item = RecordRef<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            Iter::Batch(records) => records.next().map(RecordRef::batch),
            Iter::Described(records) => records.next().map(RecordRef::described),
            Iter::Owned(records) => records.next().map(RecordRef::owned),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            Iter::Batch(records) => records.size_hint(),
            Iter::Described(records) => records.size_hint(),
            Iter::Owned(records) => records.size_hint(),
        }
    }
}

impl<'a, 'data: 'a> ExactSizeIterator for RecordIter<'a, 'data> {}
impl<'a, 'data: 'a> std::iter::FusedIterator for RecordIter<'a, 'data> {}
