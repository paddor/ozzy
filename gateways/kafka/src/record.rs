//! How a Kafka record is kept as an Ozzy record.
//!
//! Three parts: the value, the key, and a trailer with what Kafka adds to
//! them. Part 0 is the plain value, so a native Ozzy reader can use it as
//! it is. The trailer starts with [`MAGIC`], so a reader can tell a
//! record the gateway wrote from one a native producer wrote.

use crate::api::sentinel;
use crate::batch::{Header, Producer, Record};
use crate::transactions::order::after;
use crate::wire::{Reader, Writer};
use ozzy::MessageId;

/// Starts every trailer: `OZK` and the layout's version.
pub const MAGIC: [u8; 4] = [b'O', b'Z', b'K', 1];

/// Trailer flag: the value is null, not empty.
const NULL_VALUE: i8 = 1;
/// Trailer flag: the key is null, not empty.
const NULL_KEY: i8 = 2;

/// The parts of the Ozzy record that keeps `record`: value, key, and the
/// `trailer` that [`trailer`] wrote for it.
pub fn parts<'a>(record: &Record<'a>, trailer: &'a [u8]) -> [&'a [u8]; 3] {
    [
        record.value.unwrap_or_default(),
        record.key.unwrap_or_default(),
        trailer,
    ]
}

/// Write the trailer of the Ozzy record that keeps `record` to the end of `out`.
pub fn trailer(record: &Record<'_>, out: &mut Vec<u8>) {
    let mut writer = Writer::new(out);
    writer.raw(&MAGIC);
    let null = |part: Option<&[u8]>, flag| if part.is_none() { flag } else { 0 };
    writer.i8(null(record.value, NULL_VALUE) | null(record.key, NULL_KEY));
    writer.i64(record.timestamp);
    writer.count(Some(record.headers.len()), true);
    for (name, value) in &record.headers {
        writer.count(Some(name.len()), true);
        writer.raw(name);
        writer.count(value.map(<[u8]>::len), true);
        writer.raw(value.unwrap_or_default());
    }
}

/// Read back what [`parts`] gave. `None` for any other record: a native
/// producer's, or one whose trailer is not whole.
pub fn stored<P: AsRef<[u8]>>(parts: &[P]) -> Option<Record<'_>> {
    let [value, key, trailer] = parts else {
        return None;
    };
    let (value, key, trailer) = (value.as_ref(), key.as_ref(), trailer.as_ref());
    let mut reader = Reader::new(trailer.strip_prefix(&MAGIC)?);
    let flags = reader.i8().ok()?;
    let timestamp = reader.i64().ok()?;
    let count = reader.count(true, 2).ok()??;
    let mut headers: Vec<Header<'_>> = Vec::with_capacity(count);
    for _ in 0..count {
        let name = reader.nullable_bytes(true).ok()??;
        headers.push((name, reader.nullable_bytes(true).ok()?));
    }
    (reader.remaining() == 0).then_some(Record {
        timestamp,
        key: (flags & NULL_KEY == 0).then_some(key),
        value: (flags & NULL_VALUE == 0).then_some(value),
        headers,
    })
}

/// The Kafka record that `parts` serve: what [`parts`] gave, or for a
/// native producer's record, its parts joined into `joined` as the value,
/// with no key, time, or headers.
pub fn served<'a, P: AsRef<[u8]>>(parts: &'a [P], joined: &'a mut Vec<u8>) -> Record<'a> {
    if let Some(record) = stored(parts) {
        return record;
    }
    joined.clear();
    for part in parts {
        joined.extend_from_slice(part.as_ref());
    }
    let joined: &'a Vec<u8> = joined;
    Record {
        timestamp: sentinel::NO_TIMESTAMP,
        key: None,
        value: Some(joined),
        headers: Vec::new(),
    }
}

/// The message ID of record `index` of an idempotent producer's batch.
///
/// A retried batch gets the same IDs, through any gateway and across
/// restarts, so a topic with deduplication keeps one copy.
pub fn message_id(producer: Producer, index: usize) -> MessageId {
    let sequence = after(producer.sequence, index);
    let mut id = [0; 16];
    // Never zero, and apart from the IDs native producers make.
    id[..2].copy_from_slice(&[b'K', 1]);
    id[2..4].copy_from_slice(&producer.epoch.to_be_bytes());
    id[4..12].copy_from_slice(&producer.id.to_be_bytes());
    id[12..].copy_from_slice(&sequence.to_be_bytes());
    MessageId::from_bytes(id)
}

/// The sequence of the record with message ID `id`, if [`message_id`] made that
/// for this `producer` and `epoch`.
pub fn sequence(id: MessageId, producer: i64, epoch: i16) -> Option<i32> {
    let sequence = <[u8; 4]>::try_from(&id.as_bytes()[12..]).ok()?;
    let sequence = i32::from_be_bytes(sequence);
    let producer = Producer {
        id: producer,
        epoch,
        sequence,
    };
    (message_id(producer, 0) == id).then_some(sequence)
}

/// What [`parts`] gives for `record`, to keep.
#[cfg(test)]
pub fn owned_parts(record: &Record<'_>) -> [bytes::Bytes; 3] {
    let mut added = Vec::new();
    trailer(record, &mut added);
    parts(record, &added).map(bytes::Bytes::copy_from_slice)
}

#[cfg(test)]
mod tests;
