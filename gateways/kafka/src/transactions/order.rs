//! The order of an idempotent producer's records in one partition.
//!
//! A producer numbers the records of each partition, and sends a batch again
//! when it hears nothing of it. So staged records may come again, and their
//! sequences tell. None comes before those ahead of it: see
//! [`Sequences`](crate::sequences::Sequences).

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

/// The records of one partition, from its first sequence up to its end.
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequences_go_on_with_zero_after_the_largest() {
        let last = i32::MAX;
        assert_eq!((after(4, 3), after(last, 1), after(last, 3)), (7, 0, 2));
        assert_eq!((distance(4, 7), distance(last, 2)), (Some(3), Some(3)));
        assert_eq!((distance(7, 4), distance(2, last)), (None, None));
        assert_eq!(distance(last, last), Some(0));
        let span = Span::one(last);
        assert_eq!((span.first, span.end), (last, 0));
    }
}
