//! The batches of idempotent producers that a connection may take.
//!
//! A producer sends more batches before it hears of the first. If a later one
//! is stored, it may take that as proof that those before it were too: librdkafka
//! then reports them as delivered, even if they were refused. So whatever comes
//! behind a batch that was refused, or whose writer failed, has to be refused as
//! well, until the producer has heard of it and sends all of them again, in
//! order. A Kafka broker does so with the sequences it has stored.

use crate::batch::Producer;
use crate::transactions::order::distance;
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::hash::BuildHasher;
use std::rc::Rc;

/// Requests that may be on their way behind one: Kafka clients let idempotent
/// producers have five without an answer.
const BEHIND: u64 = 4;

/// A partition of a topic, whose name is hashed. Two that are taken for one only
/// have a producer send again.
type Place = (u64, i32);

/// What a connection's Produce requests came to.
#[derive(Debug, Default)]
pub struct Sequences(RefCell<Sent>);

#[derive(Debug, Default)]
struct Sent {
    /// The number of the last request.
    request: u64,
    /// The batches that are not confirmed.
    batches: HashMap<Place, Vec<Unconfirmed>>,
    /// The request and the place of those that nobody waits for any more,
    /// the oldest request first.
    over: VecDeque<(u64, Place)>,
}

#[derive(Debug, Clone, Copy)]
struct Unconfirmed {
    request: u64,
    producer: Producer,
    /// The writer that has it, if one does. What a writer took is stored in
    /// order, up to where it fails.
    writer: Option<u64>,
}

/// A batch of an idempotent producer.
#[derive(Debug)]
pub struct Numbered {
    sequences: Rc<Sequences>,
    place: Place,
    producer: Producer,
    request: u64,
}

impl Sequences {
    /// Another Produce request came.
    pub fn next_request(&self) {
        let sent = &mut *self.0.borrow_mut();
        sent.request += 1;
        while let Some((request, place)) = sent.over.front().copied()
            && request + BEHIND < sent.request
        {
            sent.over.pop_front();
            sent.drop(place, |batch| batch.request == request);
        }
    }

    /// The batch of the last request for partition `index` of `topic`, whose
    /// first record `producer` numbered.
    pub fn batch(self: &Rc<Self>, topic: &str, index: i32, producer: Producer) -> Numbered {
        let sent = self.0.borrow();
        Numbered {
            sequences: self.clone(),
            place: (sent.batches.hasher().hash_one(topic), index),
            producer,
            request: sent.request,
        }
    }
}

impl Sent {
    fn drop(&mut self, place: Place, gone: impl Fn(&Unconfirmed) -> bool) {
        if let Some(batches) = self.batches.get_mut(&place) {
            batches.retain(|batch| !gone(batch));
            if batches.is_empty() {
                self.batches.remove(&place);
            }
        }
    }
}

impl Numbered {
    /// Whether `writer` may take it: every batch before it is confirmed, or
    /// that writer has it too.
    pub fn follows(&self, writer: u64) -> bool {
        let sent = self.sequences.0.borrow();
        let own = self.producer;
        let missing = |batch: &Unconfirmed| {
            let before = batch.producer;
            (before.id, before.epoch) == (own.id, own.epoch)
                && distance(before.sequence, own.sequence).is_some_and(|behind| behind > 0)
                && batch.writer != Some(writer)
        };
        !(sent.batches.get(&self.place)).is_some_and(|batches| batches.iter().any(missing))
    }

    /// The writer with this number took it.
    pub fn taken(&self, writer: u64) {
        self.put(Some(writer));
    }

    /// It was refused, or its writer failed.
    pub fn refused(&self) {
        self.put(None);
        self.unheard();
    }

    /// Nobody waits any longer for the writer that took it.
    pub fn unheard(&self) {
        let sent = &mut *self.sequences.0.borrow_mut();
        let later = |(request, _): &(u64, Place)| *request <= self.request;
        let at = sent.over.partition_point(later);
        sent.over.insert(at, (self.request, self.place));
    }

    /// It was stored.
    pub fn confirmed(&self) {
        let sent = &mut *self.sequences.0.borrow_mut();
        sent.drop(self.place, |batch| batch.request == self.request);
    }

    /// Put it in place of itself, if it came before.
    fn put(&self, writer: Option<u64>) {
        let sent = &mut *self.sequences.0.borrow_mut();
        let batches = sent.batches.entry(self.place).or_default();
        batches.retain(|batch| batch.producer != self.producer);
        batches.push(Unconfirmed {
            request: self.request,
            producer: self.producer,
            writer,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WRITER: u64 = 1;

    fn next(sequences: &Rc<Sequences>, sequence: i32) -> Numbered {
        let producer = Producer {
            id: 7,
            epoch: 0,
            sequence,
        };
        sequences.next_request();
        sequences.batch("orders", 0, producer)
    }

    #[test]
    fn nothing_goes_past_a_refused_batch_until_that_comes_again() {
        let sequences = Rc::default();
        let first = next(&sequences, i32::MAX);
        first.refused();
        for sequence in [0, 1, 2] {
            let behind = next(&sequences, sequence);
            assert!(!behind.follows(WRITER));
            behind.refused();
        }
        for sequence in [i32::MAX, 0, 1, 2, 3] {
            let again = next(&sequences, sequence);
            assert!(again.follows(WRITER), "{sequence}");
            again.taken(WRITER);
        }
    }

    #[test]
    fn a_batch_follows_those_its_writer_has_and_those_confirmed() {
        let sequences = Rc::default();
        let (first, second) = (next(&sequences, 0), next(&sequences, 5));
        first.taken(WRITER);
        assert!(second.follows(WRITER) && !second.follows(WRITER + 1));
        second.taken(WRITER);
        let third = next(&sequences, 9);
        first.confirmed();
        assert!(!third.follows(WRITER + 1), "the second may be lost");
        second.confirmed();
        assert!(third.follows(WRITER + 1));
        assert!(sequences.0.borrow().batches.is_empty());
    }

    #[test]
    fn what_a_producer_sent_elsewhere_holds_nothing_back_for_long() {
        let sequences = Rc::default();
        next(&sequences, 0).refused();
        let given_up = next(&sequences, 1);
        given_up.taken(WRITER);
        given_up.unheard();
        for sequence in 2..5 {
            assert!(!next(&sequences, sequence).follows(WRITER + 1));
        }
        assert!(!next(&sequences, 5).follows(WRITER + 1));
        assert!(next(&sequences, 6).follows(WRITER + 1));
        let sent = sequences.0.borrow();
        assert!(sent.batches.is_empty() && sent.over.is_empty());
    }

    #[test]
    fn producers_and_partitions_do_not_wait_for_each_other() {
        let sequences = Rc::default();
        let refused = next(&sequences, 0);
        refused.refused();
        let producer = Producer {
            sequence: 3,
            ..refused.producer
        };
        let newer = Producer {
            epoch: 1,
            ..producer
        };
        assert!(!sequences.batch("orders", 0, producer).follows(WRITER));
        for (topic, index, producer) in [
            ("orders", 1, producer),
            ("audit", 0, producer),
            ("orders", 0, newer),
        ] {
            assert!(sequences.batch(topic, index, producer).follows(WRITER));
        }
    }
}
