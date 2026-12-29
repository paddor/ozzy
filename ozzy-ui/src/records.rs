//! Records of one partition, as the console asks for them and shows them.

use ozzy_proto::{MessageId, data::RecordPayload};
use std::fmt::Write;

/// Characters of a record on its line.
pub(crate) const ROOM: usize = 200;

/// Where to start reading.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// At this offset, or at the first one retention left.
    Offset(u64),
    /// As many records before the end as the [`Span`] counts.
    Newest,
    /// At the first record the broker took at this Unix time in milliseconds
    /// or later.
    Since(u64),
}

/// Records to read: at most `count` from `from` on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    /// Topic name.
    pub topic: String,
    /// Partition number.
    pub partition: u32,
    /// The first record.
    pub from: Start,
    /// Most records to read.
    pub count: usize,
}

impl Span {
    /// At most `count` records of `partition`, as in `orders/0`.
    pub(crate) fn of(partition: &str, from: Start, count: usize) -> Option<Self> {
        let (topic, number) = partition.rsplit_once('/')?;
        Some(Self {
            topic: topic.to_owned(),
            partition: number.parse().ok()?,
            from,
            count,
        })
    }
}

/// One record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// Its offset in the partition.
    pub offset: u64,
    /// The ID its writer gave it.
    pub id: MessageId,
    /// What its writer wrote.
    pub payload: RecordPayload,
}

/// What was read of a [`Span`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// The offset reading started at.
    pub start: u64,
    /// The offset the partition's next record gets, as of this read.
    pub end: u64,
    /// The records, in order.
    pub records: Vec<Record>,
}

impl Record {
    /// Bytes of all its parts.
    pub(crate) fn bytes(&self) -> u64 {
        self.payload.iter().map(|part| part.len() as u64).sum()
    }

    /// When its writer made it, in Unix milliseconds, if its ID says so.
    pub(crate) fn made(&self) -> Option<u64> {
        let id = self.id.as_bytes();
        // UUID version 7. The IDs of Kafka producers start with `K`.
        let timed = id[0] < b'K' && id[6] >> 4 == 7 && id[8] >> 6 == 2;
        let ms = id[..6]
            .iter()
            .fold(0, |ms, &byte| ms << 8 | u64::from(byte));
        timed.then_some(ms)
    }

    /// All its parts on one line, cut after about `room` characters.
    pub(crate) fn line(&self, room: usize) -> String {
        let mut line = String::new();
        for (index, part) in self.payload.iter().enumerate() {
            if index > 0 {
                line.push_str(" | ");
            }
            let left = room.saturating_sub(line.len());
            let shown = Shown::of(part, left);
            line.push_str(&shown.text.replace(['\n', '\r', '\t'], " "));
            if shown.cut {
                line.push_str("...");
                break;
            }
        }
        line
    }
}

/// A part of a record as a person can read it: its text, or its bytes in hex
/// after `0x`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Shown {
    pub(crate) text: String,
    /// The part goes on.
    pub(crate) cut: bool,
}

impl Shown {
    /// The start of `part` that fits about `room` characters.
    pub(crate) fn of(part: &[u8], room: usize) -> Self {
        if let Some(text) = text(part) {
            let end = text.char_indices().nth(room).map(|(end, _)| end);
            return Self {
                text: text[..end.unwrap_or(text.len())].to_owned(),
                cut: end.is_some(),
            };
        }
        let bytes = &part[..part.len().min(room / 2)];
        Self {
            text: format!("0x{}", hex(bytes)),
            cut: bytes.len() < part.len(),
        }
    }
}

/// `part`, when it is text without control characters other than line breaks
/// and tabs. A terminal would act on others.
pub(crate) fn text(part: &[u8]) -> Option<&str> {
    let control = |char: char| char.is_control() && !matches!(char, '\n' | '\r' | '\t');
    let text = std::str::from_utf8(part).ok()?;
    (!text.contains(control)).then_some(text)
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(parts: &[&[u8]]) -> Record {
        Record {
            offset: 7,
            id: MessageId::from_bytes([1; 16]),
            payload: parts.iter().map(|part| part.to_vec().into()).collect(),
        }
    }

    #[test]
    fn an_id_with_a_time_tells_when_the_record_was_made() {
        let made = |id| {
            let id = MessageId::from_bytes(u128::to_be_bytes(id));
            let record = Record { id, ..record(&[]) };
            record.made()
        };
        let timed = 0x01a2_a4f2_dde4_7480_b1d4_0e3e_e939_1fad;
        assert_eq!(made(timed), Some(0x01a2_a4f2_dde4));
        assert_eq!(made(timed | 0x4b << 120), None);
        assert_eq!(made(7), None);
    }

    #[test]
    fn parts_show_as_text_or_as_bytes_and_stay_on_a_line() {
        let mixed = record(&[b"{\n\t\"id\": 5}", b"", &[0, 255]]);
        assert_eq!(mixed.line(80), "{  \"id\": 5} |  | 0x00ff");
        assert_eq!(mixed.bytes(), 13);
        assert_eq!(record(&[b"abcdef"]).line(4), "abcd...");
        assert_eq!(record(&[&[1, 2, 3, 4]]).line(5), "0x0102...");
        // The cut falls between characters, not inside one.
        let umlauts = "\u{fc}\u{fc}\u{fc}";
        assert_eq!(record(&[umlauts.as_bytes()]).line(2), "\u{fc}\u{fc}...");
        // An escape sequence would change the operator's terminal.
        assert_eq!(text(b"\x1b[2J"), None);
        assert_eq!(record(&[b"\x1b[2J"]).line(80), "0x1b5b324a");
    }
}
