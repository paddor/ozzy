//! Copies of what small transactions staged.
//!
//! A gateway reads all that is staged anyway. With a copy at hand, the commit
//! of a small transaction does not have to read it from the topic again, which
//! would take longer than everything else that a commit does.

use super::SMALL;
use crate::coordinator::OVERHEAD;
use bytes::Bytes;
use std::{cell::Cell, rc::Rc};

/// Bytes that all held transactions may take together.
#[derive(Debug)]
pub struct Room(Cell<usize>);

impl Room {
    /// Room for `bytes`.
    pub fn new(bytes: usize) -> Rc<Self> {
        Rc::new(Self(Cell::new(bytes)))
    }

    /// The bytes that are free.
    #[cfg(test)]
    pub const fn free(&self) -> usize {
        self.0.get()
    }
}

/// What one transaction staged, as it was read.
#[derive(Debug)]
pub struct Held {
    room: Rc<Room>,
    bytes: usize,
    records: Vec<Vec<Bytes>>,
}

impl Held {
    /// Nothing yet, with bytes from `room` for what comes.
    pub const fn new(room: Rc<Room>) -> Self {
        Self {
            room,
            bytes: 0,
            records: Vec::new(),
        }
    }

    /// Copy the parts of a record. `false` if there is no room for them, so the
    /// rest is of no use.
    pub fn keep(&mut self, parts: &[Bytes]) -> bool {
        let length: usize = parts.iter().map(Bytes::len).sum();
        let bytes = length + OVERHEAD as usize;
        let free = self.room.0.get();
        if bytes > free || self.bytes + bytes > SMALL {
            return false;
        }
        self.room.0.set(free - bytes);
        self.bytes += bytes;
        // What was read shares a larger buffer, which the reader needs back.
        let mut copy = Vec::with_capacity(length);
        for part in parts {
            copy.extend_from_slice(part);
        }
        let mut copy = Bytes::from(copy);
        let parts = parts.iter().map(|part| copy.split_to(part.len()));
        self.records.push(parts.collect());
        true
    }

    /// The parts of each record.
    pub fn records(&self) -> &[Vec<Bytes>] {
        &self.records
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.room.0.set(self.room.0.get() + self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_take_room_until_they_are_dropped() {
        let room = Room::new(3000);
        let mut held = Held::new(room.clone());
        let read = Bytes::from(vec![7; 2000]);
        let parts = [read.slice(..500), Bytes::new(), read.slice(500..1000)];
        assert!(held.keep(&parts));
        assert_eq!(held.records(), [parts.to_vec()]);
        let whole = read.as_ptr_range();
        let copied = held.records()[0].iter();
        for part in copied.filter(|part| !part.is_empty()) {
            assert!(!whole.contains(&part.as_ptr()), "it shares what was read");
        }
        let mut other = Held::new(room.clone());
        assert!(other.keep(&parts));
        assert!(!other.keep(&parts), "the room is taken");
        drop(held);
        assert!(other.keep(&parts));
        drop(other);
        assert_eq!(room.free(), 3000);
    }

    #[test]
    fn one_transaction_does_not_take_all_the_room() {
        let mut held = Held::new(Room::new(usize::MAX));
        let part = [Bytes::from(vec![7; 100_000])];
        assert!(held.keep(&part) && held.keep(&part));
        assert!(!held.keep(&part));
    }
}
