//! The order of an idempotent producer's records in one partition.
//!
//! A producer numbers the records of each partition, and sends a batch again
//! when it hears nothing of it. So staged records may come twice and out of
//! order, and their sequences say what they were meant to be.

use std::collections::BTreeMap;

/// How far sequence `to` is behind `from`, or `None` if it is before it. Kafka
/// sequences wrap from the largest `i32` to zero.
pub fn distance(from: i32, to: i32) -> Option<u32> {
    let distance = (i64::from(to) - i64::from(from)).rem_euclid(1 << 31);
    // Neither is ever half of all sequences ahead of the other.
    u32::try_from(distance).ok().filter(|far| *far < 1 << 30)
}

/// The sequence `count` records after `sequence`.
pub fn after(sequence: i32, count: usize) -> i32 {
    let count = i64::try_from(count).unwrap_or(i64::MAX);
    let sequence = i64::from(sequence).saturating_add(count);
    i32::try_from(sequence.rem_euclid(1 << 31)).unwrap_or(0)
}

/// The records of one partition from its first sequence up to its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    /// The sequence of its first record.
    pub first: i32,
    /// The sequence after its last.
    pub end: i32,
}

impl Span {
    /// The span of one record.
    pub fn one(sequence: i32) -> Self {
        Self {
            first: sequence,
            end: after(sequence, 1),
        }
    }

    /// Take the record `sequence` in.
    pub fn extend(&mut self, sequence: i32) {
        if distance(self.first, sequence).is_none() {
            self.first = sequence;
        }
        if distance(self.end, sequence).is_some() {
            self.end = after(sequence, 1);
        }
    }
}

/// Puts the records of a span in order, each once.
#[derive(Debug)]
pub struct Order<T> {
    span: Span,
    /// How many of the span's records came out.
    next: u32,
    /// Records that came before their turn, by their distance from the first.
    early: BTreeMap<u32, T>,
}

impl<T> Order<T> {
    /// Nothing of `span` came yet.
    pub const fn new(span: Span) -> Self {
        Self {
            span,
            next: 0,
            early: BTreeMap::new(),
        }
    }

    /// Take the record with `sequence`, and give those whose turn it is to
    /// `ready`. One that came before, or is not of the span, is dropped.
    pub fn take(&mut self, sequence: i32, record: T, mut ready: impl FnMut(T)) {
        let Some(place) = distance(self.span.first, sequence) else {
            return;
        };
        if place < self.next {
            return;
        }
        if place > self.next {
            self.early.entry(place).or_insert(record);
            return;
        }
        self.next += 1;
        ready(record);
        self.catch_up(ready);
    }

    /// Give the next records that came early, though some before them are
    /// missing.
    pub fn skip(&mut self, ready: impl FnMut(T)) {
        if let Some((place, _)) = self.early.first_key_value() {
            self.next = *place;
            self.catch_up(ready);
        }
    }

    fn catch_up(&mut self, mut ready: impl FnMut(T)) {
        while let Some(early) = self.early.remove(&self.next) {
            self.next += 1;
            ready(early);
        }
    }

    /// Records that wait for one before them.
    pub fn waiting(&self) -> usize {
        self.early.len()
    }

    /// Whether every record of the span came out.
    pub fn whole(&self) -> bool {
        distance(self.span.first, self.span.end) == Some(self.next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What comes out of `span` when `sequences` come in this order, and how
    /// many wait at the end.
    fn ordered(span: Span, sequences: &[i32]) -> (Vec<i32>, usize) {
        let (mut order, mut out) = (Order::new(span), Vec::new());
        for sequence in sequences {
            order.take(*sequence, *sequence, |record| out.push(record));
        }
        (out, order.waiting())
    }

    fn span(sequences: &[i32]) -> Span {
        let mut span = Span::one(sequences[0]);
        for sequence in sequences {
            span.extend(*sequence);
        }
        span
    }

    #[test]
    fn a_span_covers_what_came_in_any_order_and_across_the_wrap() {
        assert_eq!(span(&[4]), Span { first: 4, end: 5 });
        assert_eq!(span(&[4, 6, 2, 5, 3, 4]), Span { first: 2, end: 7 });
        let last = i32::MAX;
        assert_eq!(
            span(&[0, last, 1]),
            Span {
                first: last,
                end: 2
            }
        );
        assert_eq!(
            span(&[last]),
            Span {
                first: last,
                end: 0
            }
        );
    }

    #[test]
    fn records_come_out_once_and_in_order() {
        let all = span(&[3, 8]);
        assert_eq!(ordered(all, &[3, 4, 5]), (vec![3, 4, 5], 0));
        assert_eq!(ordered(all, &[5, 4, 3, 6]), (vec![3, 4, 5, 6], 0));
        assert_eq!(ordered(all, &[3, 4, 3, 4, 5, 5]), (vec![3, 4, 5], 0));
        assert_eq!(ordered(all, &[2, 3]), (vec![3], 0), "one of before");
        assert_eq!(ordered(all, &[3, 6, 6, 7]), (vec![3], 2), "5 is missing");
        let last = i32::MAX;
        let wrapped = span(&[last, 0]);
        assert_eq!(ordered(wrapped, &[0, last]), (vec![last, 0], 0));
    }

    #[test]
    fn a_missing_record_can_be_skipped() {
        let mut order = Order::new(span(&[1, 6]));
        let mut out = Vec::new();
        for sequence in [1, 3, 6, 4] {
            order.take(sequence, sequence, |record| out.push(record));
        }
        assert!(!order.whole());
        order.skip(|record| out.push(record));
        assert_eq!((order.waiting(), out.as_slice()), (1, &[1, 3, 4][..]));
        order.take(2, 2, |record| out.push(record));
        order.skip(|record| out.push(record));
        assert_eq!((order.waiting(), out.as_slice()), (0, &[1, 3, 4, 6][..]));
        assert!(order.whole());
    }
}
