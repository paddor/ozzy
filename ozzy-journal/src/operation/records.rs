//! Records of one APPEND batch, borrowed or decoded from a compressed payload.

use bytes::Bytes;
use ozzy_proto::MessageId;
use ozzy_proto::data::OwnedRecord;

use super::AppendRecord;

/// Canonical append records: slices of the caller's bytes, or records decoded
/// from a compressed payload. Both have identical canonical bytes.
#[derive(Debug, Clone)]
pub struct AppendRecordList<'a>(pub(super) Storage<'a>);

#[derive(Debug, Clone)]
pub(super) enum Storage<'a> {
    Described(Vec<AppendRecord<'a>>),
    Owned(Vec<OwnedRecord>),
}

impl<'a> AppendRecordList<'a> {
    /// Number of logical records in this list.
    pub fn len(&self) -> usize {
        match &self.0 {
            Storage::Described(records) => records.len(),
            Storage::Owned(records) => records.len(),
        }
    }

    /// Whether the logical record list is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Iterate borrowed records without materializing a new descriptor table.
    pub fn iter(&self) -> RecordIter<'_, 'a> {
        RecordIter(match &self.0 {
            Storage::Described(records) => Iter::Described(records.iter()),
            Storage::Owned(records) => Iter::Owned(records.iter()),
        })
    }

    /// Borrow the record at this zero-based list position.
    pub fn get(&self, index: usize) -> Option<RecordRef<'_>> {
        match &self.0 {
            Storage::Described(records) => records.get(index).map(RecordRef::described),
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
}

impl<'a> RecordParts<'a> {
    /// Number of logical parts in this payload view.
    pub fn len(self) -> usize {
        match self {
            Self::Described(parts) => parts.len(),
            Self::Owned(parts) => parts.len(),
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
        }
    }
}

#[derive(Clone)]
enum PartIter<'a> {
    Described(std::slice::Iter<'a, &'a [u8]>),
    Owned(std::slice::Iter<'a, Bytes>),
}

impl<'a> Iterator for PartIter<'a> {
    type Item = &'a [u8];
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Described(p) => p.next().copied(),
            Self::Owned(p) => p.next().map(Bytes::as_ref),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = match self {
            Self::Described(p) => p.len(),
            Self::Owned(p) => p.len(),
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
    Described(std::slice::Iter<'a, AppendRecord<'data>>),
    Owned(std::slice::Iter<'a, OwnedRecord>),
}

impl<'a, 'data: 'a> Iterator for RecordIter<'a, 'data> {
    type Item = RecordRef<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            Iter::Described(records) => records.next().map(RecordRef::described),
            Iter::Owned(records) => records.next().map(RecordRef::owned),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            Iter::Described(records) => records.size_hint(),
            Iter::Owned(records) => records.size_hint(),
        }
    }
}

impl<'a, 'data: 'a> ExactSizeIterator for RecordIter<'a, 'data> {}
impl<'a, 'data: 'a> std::iter::FusedIterator for RecordIter<'a, 'data> {}
