//! Small application inputs stay inline; large owned buffers remain reusable.

use bytes::Bytes;
use omq_tokio::message::{MAX_INLINE_PAYLOAD, Payload};
use ozzy_proto::MessageId;
use smallvec::SmallVec;

/// One application record, independent of transport or broker grouping.
///
/// The payload is opaque to Ozzy: one part, or several whose boundaries the
/// reader gets back. All parts together may have the writer's
/// `max_record_bytes`, 1 MiB by default, or less if the brokers take less.
///
/// Single payloads up to 62 bytes are stored in transport form at once, so
/// admission moves them without another copy; up to 128 bytes stay inline
/// through SDK intake and grouping.
/// Larger single buffers remain shared until admission can reuse their unique
/// storage. Several parts are copied into one payload at once.
#[derive(Debug, Clone)]
pub struct RecordInput {
    /// Stable application identity, unchanged by transport retries. Must not be
    /// zero. A partition of a topic with deduplication stores only the first
    /// record of an ID within its window, so give a record that may be sent
    /// again the same ID, and the same partition or key.
    pub message_id: MessageId,
    body: InputBody,
    /// Unless it has exactly one part: how long each is. They are in the body
    /// one after the other.
    lengths: Option<Lengths>,
    due_millis: Option<u64>,
}

/// Part lengths, in place for the few parts that most records have.
pub(super) type Lengths = SmallVec<[u32; 4]>;

#[derive(Debug, Clone)]
enum InputBody {
    /// Already the queued entry's payload: one copy, made by the caller.
    Packed(Payload),
    Inline(InlineBody),
    Single(Bytes),
    Shared(Bytes),
}

#[derive(Debug, Clone)]
pub(super) struct InlineBody {
    bytes: [u8; RecordInput::INLINE_BYTES],
    len: u8,
}

impl InlineBody {
    pub(super) fn empty() -> Self {
        Self {
            bytes: [0; RecordInput::INLINE_BYTES],
            len: 0,
        }
    }
    pub(super) fn from_slice(bytes: &[u8]) -> Self {
        if let Ok(bytes) = <&[u8; RecordInput::INLINE_BYTES]>::try_from(bytes) {
            return Self {
                bytes: *bytes,
                len: RecordInput::INLINE_BYTES as u8,
            };
        }
        let mut body = Self::empty();
        body.bytes[..bytes.len()].copy_from_slice(bytes);
        body.len = bytes.len() as u8;
        body
    }
    pub(super) fn as_slice(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }
    /// Concatenate parts of together at most `INLINE_BYTES`.
    fn concat(parts: &[&[u8]]) -> Self {
        let mut body = Self::empty();
        let mut end = 0;
        for part in parts {
            body.bytes[end..end + part.len()].copy_from_slice(part);
            end += part.len();
        }
        body.len = end as u8;
        body
    }
}

impl RecordInput {
    /// Selected shared SDK owners charge normalized backing, never arbitrary
    /// caller allocations hidden behind a short immutable byte view.
    pub(super) fn detach_shared(&mut self) {
        if let InputBody::Shared(bytes) = &mut self.body {
            self.body = Self::single(self.message_id, std::mem::take(bytes)).body;
        }
    }
    /// Largest single payload held directly inside an application input.
    pub const INLINE_BYTES: usize = 128;

    /// A record of one part.
    const fn one(message_id: MessageId, body: InputBody) -> Self {
        Self {
            message_id,
            body,
            lengths: None,
            due_millis: None,
        }
    }

    /// One part. Small payloads are detached into inline storage immediately.
    pub fn single(message_id: MessageId, bytes: Bytes) -> Self {
        if bytes.len() <= Self::INLINE_BYTES {
            return Self::copy_from_slice(message_id, &bytes);
        }
        Self::one(message_id, InputBody::Single(bytes))
    }

    /// Copy one part, without a heap allocation for payloads up to 128 bytes.
    /// A larger copy is its exact-size transport payload at once, so
    /// admission takes it without converting it again.
    pub fn copy_from_slice(message_id: MessageId, bytes: &[u8]) -> Self {
        let body = if bytes.len() <= MAX_INLINE_PAYLOAD {
            InputBody::Packed(Payload::from_slice(bytes))
        } else if bytes.len() <= Self::INLINE_BYTES {
            InputBody::Inline(InlineBody::from_slice(bytes))
        } else {
            InputBody::Packed(Payload::from_bytes(Bytes::copy_from_slice(bytes)))
        };
        Self::one(message_id, body)
    }

    /// Copy one part like [`Self::copy_from_slice`], into a slice of a reused
    /// pool buffer instead of an allocation of its own.
    pub(crate) fn copy_pooled(
        message_id: MessageId,
        bytes: &[u8],
        pool: &mut super::buffer_pool::BufferPool,
    ) -> Self {
        if bytes.len() <= Self::INLINE_BYTES {
            return Self::copy_from_slice(message_id, bytes);
        }
        Self::one(
            message_id,
            InputBody::Packed(Payload::from_bytes(pool.copy(&[bytes], bytes.len()))),
        )
    }

    /// Copy several parts like [`Self::copy_pooled`], into one payload.
    pub(crate) fn copy_parts_pooled(
        message_id: MessageId,
        parts: &[&[u8]],
        pool: &mut super::buffer_pool::BufferPool,
    ) -> Self {
        match parts {
            [part] => Self::copy_pooled(message_id, part, pool),
            parts => Self::join(message_id, parts, |bytes| pool.copy(parts, bytes)),
        }
    }

    /// One payload of these parts, of which `copy` makes the one that is too
    /// large to stay inline.
    fn join(message_id: MessageId, parts: &[&[u8]], copy: impl FnOnce(usize) -> Bytes) -> Self {
        let bytes = parts.iter().map(|part| part.len()).sum();
        let body = if bytes <= MAX_INLINE_PAYLOAD {
            InputBody::Packed(Payload::from_slice(InlineBody::concat(parts).as_slice()))
        } else if bytes <= Self::INLINE_BYTES {
            InputBody::Inline(InlineBody::concat(parts))
        } else {
            InputBody::Packed(Payload::from_bytes(copy(bytes)))
        };
        // No writer takes a record with a part of 4 GiB, so a shorter length
        // for one only has to stay within the body.
        let lengths = (parts.iter()).map(|part| u32::try_from(part.len()).unwrap_or(u32::MAX));
        Self {
            lengths: Some(lengths.collect()),
            ..Self::one(message_id, body)
        }
    }

    /// One shared part, kept in the supplied backing allocation until its
    /// admission, even if it is small. Admission then copies a payload of up
    /// to 128 bytes, and one whose allocation has another user: a record in
    /// flight is charged by its own size, not by that of the buffer behind it.
    pub fn shared(message_id: MessageId, bytes: Bytes) -> Self {
        Self::one(message_id, InputBody::Shared(bytes))
    }

    /// Copy these parts into one payload, which keeps their order and
    /// boundaries. An empty collection is rejected by writer admission; a single
    /// empty part is a valid record and still uses capacity.
    pub fn multipart(message_id: MessageId, parts: impl IntoIterator<Item = Bytes>) -> Self {
        let mut parts: SmallVec<[Bytes; 4]> = parts.into_iter().collect();
        if parts.len() == 1
            && let Some(part) = parts.pop()
        {
            return Self::single(message_id, part);
        }
        let parts: SmallVec<[&[u8]; 4]> = parts.iter().map(Bytes::as_ref).collect();
        Self::join(message_id, &parts, |bytes| concat(&parts, bytes))
    }

    /// Hold this record until `due_millis`, an absolute Unix time in
    /// milliseconds. Readers see it only once due. The topic must enable
    /// delay; the receipt offset is then the record's schedule sequence. A due
    /// time past the topic's maximum delay fails the send.
    #[must_use]
    pub fn with_due_millis(mut self, due_millis: u64) -> Self {
        self.due_millis = Some(due_millis);
        self
    }

    /// The absolute Unix due time in milliseconds of a scheduled record.
    pub const fn due_millis(&self) -> Option<u64> {
        self.due_millis
    }

    /// Borrow opaque parts in their original order, without materializing a table.
    #[inline]
    pub fn parts(&self) -> impl ExactSizeIterator<Item = &[u8]> + Clone {
        match &self.lengths {
            None => Parts::Single(Some(self.bytes())),
            Some(lengths) => Parts::Joined(self.bytes(), lengths.iter()),
        }
    }

    fn bytes(&self) -> &[u8] {
        match &self.body {
            InputBody::Packed(payload) => payload.as_slice(),
            InputBody::Inline(body) => body.as_slice(),
            InputBody::Single(body) | InputBody::Shared(body) => body,
        }
    }

    /// Part count and total payload bytes.
    #[inline]
    pub(super) fn shape(&self) -> (usize, usize) {
        let parts = self.lengths.as_ref().map_or(1, SmallVec::len);
        (parts, self.bytes().len())
    }

    /// Move the part lengths out, `None` for one part. Called before the body is
    /// taken, as they say where its parts are.
    pub(super) fn take_lengths(&mut self) -> Option<Lengths> {
        self.lengths.take()
    }

    /// Move the caller's inline bytes into SDK intake without transport packing.
    pub(super) fn take_inline(&mut self) -> Option<InlineBody> {
        let InputBody::Inline(body) = &mut self.body else {
            return None;
        };
        let taken = body.clone();
        // Only the visible length needs clearing; the copied bytes remain
        // initialized, and the input exposes no payload after admission.
        body.len = 0;
        Some(taken)
    }

    /// Move the payload out, leaving an empty body. Called only after
    /// validation and successful capacity admission. Dropping caller-owned
    /// storage here can return other slots to this writer; admission holds no
    /// shared lock while running its destructor.
    pub(super) fn take_payload(&mut self) -> Payload {
        match std::mem::replace(&mut self.body, InputBody::Inline(InlineBody::empty())) {
            InputBody::Packed(payload) => payload,
            InputBody::Inline(body) => Payload::from_slice(body.as_slice()),
            InputBody::Shared(body) => Payload::from_bytes(body),
            // Single inputs are larger than inline. Shared or custom-backed
            // slices are copied; unique storage is reused and trimmed so a
            // small slice cannot retain an unbounded backing allocation.
            InputBody::Single(body) => {
                let mut bytes = Vec::from(body);
                bytes.shrink_to_fit();
                Payload::from_bytes(Bytes::from(bytes))
            }
        }
    }
}

/// Parts of `bytes` in total, one after the other.
pub(super) fn concat(parts: &[&[u8]], bytes: usize) -> Bytes {
    let mut body = Vec::with_capacity(bytes);
    for part in parts {
        body.extend_from_slice(part);
    }
    Bytes::from(body)
}

#[derive(Clone)]
enum Parts<'a> {
    Single(Option<&'a [u8]>),
    /// What is left of the body, and the lengths of the parts in it.
    Joined(&'a [u8], std::slice::Iter<'a, u32>),
}

impl<'a> Iterator for Parts<'a> {
    type Item = &'a [u8];
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(bytes) => bytes.take(),
            Self::Joined(rest, lengths) => {
                let (part, others) = rest.split_at(*lengths.next()? as usize);
                *rest = others;
                Some(part)
            }
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let size = match self {
            Self::Single(bytes) => usize::from(bytes.is_some()),
            Self::Joined(_, lengths) => lengths.len(),
        };
        (size, Some(size))
    }
}
impl ExactSizeIterator for Parts<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_shared_writer_detaches_foreign_backing_without_changing_parts() {
        for size in [0, 2, 63, 128, 129, 256] {
            let owner = Bytes::from(vec![7; 1024 * 1024]);
            let pointer = owner.as_ptr();
            let mut record =
                RecordInput::shared(MessageId::from_bytes([1; 16]), owner.slice(..size));
            record.detach_shared();
            let payload = record.take_payload();
            assert_eq!(payload.as_slice(), vec![7; size]);
            if size != 0 {
                assert_ne!(payload.as_slice().as_ptr(), pointer);
            }
        }
    }

    #[test]
    fn tiny_payloads_stay_inline_and_inputs_fit_within_256_bytes() {
        assert!(std::mem::size_of::<RecordInput>() <= 256);
        for size in [0, 1, 55, 62, 63, 128] {
            let input = RecordInput::copy_from_slice(MessageId::new(), &vec![7; size]);
            let packed = size <= omq_tokio::message::MAX_INLINE_PAYLOAD;
            assert_eq!(matches!(input.body, InputBody::Packed(_)), packed);
            assert_eq!(matches!(input.body, InputBody::Inline(_)), !packed);
            let copied = input.clone();
            assert_eq!(copied.parts().next().unwrap(), vec![7; size]);
            let mut input = RecordInput::single(MessageId::new(), Bytes::from(vec![7; size]));
            assert_eq!(matches!(input.body, InputBody::Packed(_)), packed);
            let payload = input.take_payload();
            assert_eq!(payload.as_slice(), vec![7; size]);
            assert_eq!(input.parts().next().unwrap(), b"");
        }
    }

    #[test]
    fn larger_copies_are_transport_payloads() {
        for size in [129, 1000, 65536] {
            let mut input = RecordInput::copy_from_slice(MessageId::new(), &vec![7; size]);
            assert!(matches!(input.body, InputBody::Packed(_)));
            assert_eq!(input.shape(), (1, size));
            assert_eq!(input.clone().parts().next().unwrap(), vec![7; size]);
            let payload = input.take_payload();
            assert_eq!(payload.as_slice(), vec![7; size]);
            assert_eq!(input.parts().next().unwrap(), b"");
        }
    }

    #[test]
    fn multipart_shapes_preserve_empty_parts_across_inline_and_heap_packing() {
        for size in [0, 8, 128, 1024] {
            for count in [1, 2, 4, 17] {
                let mut input = RecordInput::multipart(
                    MessageId::new(),
                    (0..count)
                        .map(|i| Bytes::from(vec![i as u8; if i % 2 == 0 { size } else { 0 }])),
                );
                let expected: Vec<u8> = input.parts().flatten().copied().collect();
                assert_eq!(input.parts().len(), count);
                assert_eq!(input.take_lengths().is_none(), count == 1);
                assert_eq!(input.take_payload().as_slice(), expected);
                assert_eq!(input.parts().flatten().count(), 0);
            }
        }
    }

    #[test]
    fn copied_parts_share_a_reused_buffer_and_keep_their_boundaries() {
        let mut pool = super::super::buffer_pool::BufferPool::new(None);
        let id = MessageId::new();
        let parts: [&[u8]; 4] = [&[1; 200], &[], &[2; 7], &[3]];
        let first = RecordInput::copy_parts_pooled(id, &parts, &mut pool);
        let second = RecordInput::copy_parts_pooled(id, &parts, &mut pool);
        for input in [&first, &second] {
            assert!(input.parts().eq(parts));
            assert_eq!(input.shape(), (4, 208));
        }
        let after = first.bytes().as_ptr().wrapping_add(208);
        assert_eq!(second.bytes().as_ptr(), after);
        // Small ones stay inline, one part has no lengths, and none is none.
        for parts in [&[&[4_u8; 9][..], &[5; 60]][..], &[&[6; 300]], &[]] {
            let input = RecordInput::copy_parts_pooled(id, parts, &mut pool);
            assert!(input.parts().eq(parts.iter().copied()));
            assert_eq!(input.lengths.is_none(), parts.len() == 1);
        }
    }

    #[test]
    fn explicitly_shared_small_payload_keeps_its_backing() {
        let bytes = Bytes::from_static(b"same payload");
        let pointer = bytes.as_ptr();
        let mut input = RecordInput::shared(MessageId::new(), bytes);
        let payload = input.take_payload();
        assert_eq!(payload.as_slice(), b"same payload");
        assert_eq!(payload.as_slice().as_ptr(), pointer);
    }
}
